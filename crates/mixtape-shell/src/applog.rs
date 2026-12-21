//! The app's own long log: everything the core, the playback service and the page note, in
//! files in the app's private storage (`files/logs`), beside Android's log, which forgets within
//! hours. Rotates at 25 MB and keeps four files, about a week of daily use.
//!
//! Fetch with `adb shell run-as <package> cat files/logs/mixtape.log`.

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;

const MAX_BYTES: u64 = 25 * 1024 * 1024;
const KEEP: usize = 4;

struct FileLog {
    dir: PathBuf,
    file: Option<File>,
    size: u64,
}

impl FileLog {
    fn path(&self, n: usize) -> PathBuf {
        if n == 0 { self.dir.join("mixtape.log") } else { self.dir.join(format!("mixtape.{n}.log")) }
    }

    fn open(&mut self) {
        let path = self.path(0);
        self.file = OpenOptions::new().create(true).append(true).open(&path).ok();
        self.size = std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0);
    }

    fn write(&mut self, line: &str) {
        if self.file.is_none() {
            self.open();
        }
        if self.size + line.len() as u64 > MAX_BYTES {
            self.file = None;
            for n in (0..KEEP - 1).rev() {
                let _ = std::fs::rename(self.path(n), self.path(n + 1));
            }
            self.open();
        }
        if let Some(file) = self.file.as_mut() {
            if file.write_all(line.as_bytes()).is_ok() {
                self.size += line.len() as u64;
            }
        }
    }
}

struct AppLogger {
    #[cfg(target_os = "android")]
    android: android_logger::AndroidLogger,
    file: Mutex<FileLog>,
    player: SyncSender<(String, String)>,
}

impl log::Log for AppLogger {
    fn enabled(&self, metadata: &log::Metadata) -> bool {
        metadata.level() <= log::Level::Info
            || (metadata.level() == log::Level::Debug && metadata.target() == PLAYER)
    }

    fn log(&self, record: &log::Record) {
        if !self.enabled(record.metadata()) {
            return;
        }
        if record.level() == log::Level::Debug {
            // On the audio thread: hand it over, never wait. A full queue drops the line.
            let _ = self.player.try_send((timestamp(), record.args().to_string()));
            return;
        }
        #[cfg(target_os = "android")]
        self.android.log(record);
        let line = format!("{} {} {}: {}\n", timestamp(), record.level(), short(record.target()), record.args());
        self.file.lock().write(&line);
    }

    fn flush(&self) {
        if let Some(file) = self.file.lock().file.as_mut() {
            let _ = file.flush();
        }
    }
}

static LOGGER: OnceLock<AppLogger> = OnceLock::new();

/// sendspin-rs's output. What it notes on the way to the loudspeaker (corrections, the output
/// delay) shows how well the phone keeps time with the other speakers, but only at debug level
/// and from the audio thread.
const PLAYER: &str = "sendspin::audio::synced_player";
/// Lines of the output kept per minute; more would only repeat themselves.
const PLAYER_LINES: u32 = 40;
/// Comes with every jitter of the output delay: counted instead of written.
const SHIFTED: &str = "Output timeline shifted";
/// Android asks for audio in bursts, so this comes many times a second: counted as well.
const GAP: &str = "Audio callback gap";

/// The output's lines of one minute.
#[derive(Default)]
struct PlayerMinute {
    lines: u32,
    left_out: u32,
    shifts: u32,
    gaps: u32,
    delay_min: f64,
    delay_max: f64,
}

impl PlayerMinute {
    /// The line to write now, if any.
    fn take(&mut self, message: String) -> Option<String> {
        if message.starts_with(SHIFTED) {
            for delay in shifted_delays(&message) {
                if self.shifts == 0 && self.delay_max == 0.0 {
                    self.delay_min = delay;
                }
                self.delay_min = self.delay_min.min(delay);
                self.delay_max = self.delay_max.max(delay);
            }
            self.shifts += 1;
            return None;
        }
        if message.starts_with(GAP) {
            self.gaps += 1;
            return None;
        }
        self.lines += 1;
        if self.lines > PLAYER_LINES {
            self.left_out += 1;
            return None;
        }
        Some(message)
    }

    fn summary(&self) -> Option<String> {
        (self.shifts > 0 || self.gaps > 0 || self.left_out > 0).then(|| {
            format!(
                "output delay jumped {}x, between {:.1} and {:.1} ms; {} callback gaps; {} more lines left out",
                self.shifts, self.delay_min, self.delay_max, self.gaps, self.left_out
            )
        })
    }
}

/// The two delays in "Output timeline shifted: playback_delta 40.1ms -> 52.3ms, …".
fn shifted_delays(message: &str) -> impl Iterator<Item = f64> + '_ {
    message
        .split([' ', ','])
        .filter_map(|word| word.strip_suffix("ms"))
        .filter_map(|number| number.parse().ok())
        .take(2)
}

fn write_player_lines(lines: Receiver<(String, String)>) {
    let write = |at: &str, message: &str| {
        if let Some(logger) = LOGGER.get() {
            logger.file.lock().write(&format!("{at} DEBUG synced_player: {message}\n"));
        }
    };
    let mut minute = PlayerMinute::default();
    let mut since = Instant::now();
    loop {
        match lines.recv_timeout(Duration::from_secs(60)) {
            Ok((at, message)) => {
                if let Some(message) = minute.take(message) {
                    write(&at, &message);
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return,
        }
        if since.elapsed() >= Duration::from_secs(60) {
            if let Some(summary) = minute.summary() {
                write(&timestamp(), &summary);
            }
            minute = PlayerMinute::default();
            since = Instant::now();
        }
    }
}

/// Log to Android's log and into `dir`, once per process.
pub fn init(dir: PathBuf) {
    let _ = std::fs::create_dir_all(&dir);
    let (player, player_lines) = sync_channel(256);
    let logger = LOGGER.get_or_init(|| AppLogger {
        player,
        #[cfg(target_os = "android")]
        android: android_logger::AndroidLogger::new(
            android_logger::Config::default()
                .with_max_level(log::LevelFilter::Info)
                .with_tag("MixtapeCore"),
        ),
        file: Mutex::new(FileLog { dir, file: None, size: 0 }),
    });
    if log::set_logger(logger).is_ok() {
        log::set_max_level(log::LevelFilter::Debug);
        let _ = std::thread::Builder::new()
            .name("player-log".into())
            .spawn(move || write_player_lines(player_lines));
        log::info!("log started (app {})", env!("CARGO_PKG_VERSION"));
    }
}

/// A line from the service or the page, into the same log.
pub fn note(source: &str, message: &str) {
    log::info!(target: source, "{message}");
}

/// The module path without the crate prefixes: `core`, `remote`, `session`, `service` …
fn short(target: &str) -> &str {
    target
        .rsplit("::")
        .next()
        .map(|last| if last == "mixtape_core" { "core" } else { last })
        .unwrap_or(target)
}

/// UTC with milliseconds, like 2026-12-10T07:12:03.123Z.
fn timestamp() -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = now.as_secs() as i64;
    let (days, rest) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Civil date from days since 1970 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rest / 3600,
        rest % 3600 / 60,
        rest % 60,
        now.subsec_millis()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jitter_is_counted_and_floods_are_cut() {
        let mut minute = PlayerMinute::default();
        assert!(minute.summary().is_none());
        for (a, b) in [(40.1, 52.3), (52.3, 38.0)] {
            let line = format!(
                "{SHIFTED}: playback_delta {a:.1}ms -> {b:.1}ms, callback=7, playback_reset_generation=X(1)"
            );
            assert!(minute.take(line).is_none());
        }
        for _ in 0..500 {
            assert!(minute.take(format!("{GAP}: 48.0ms since previous")).is_none());
        }
        for _ in 0..PLAYER_LINES {
            assert!(minute.take("Sync correction engaged".into()).is_some());
        }
        assert!(minute.take("Sync correction engaged".into()).is_none());
        assert_eq!(
            minute.summary().unwrap(),
            "output delay jumped 2x, between 38.0 and 52.3 ms; 500 callback gaps; 1 more lines left out"
        );
    }
}
