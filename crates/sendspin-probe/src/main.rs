//! Stage 0 probe for the Mixtape App.
//!
//! Connects to Music Assistant as a Sendspin player that announces a large buffer, then
//! reports once per second how far ahead of the playhead the received audio reaches, how
//! much data arrived, and every stream start/end and metadata change. Nothing is played;
//! the audio is only counted (and optionally written to disk for inspection).
//!
//! Usage:
//!   sendspin-probe [--server ws://HOST:8927/sendspin] [--name NAME] [--buffer-mb N]
//!                  [--codec flac|pcm|opus] [--data-dir DIR] [--dump DIR]

use std::error::Error;
use std::fs::File;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use sendspin::audio::{PlayerEvent, PlayerSession};
use sendspin::protocol::messages::{
    AudioFormatSpec, Message, PlayerState, PlayerStateCommand, PlayerV1Support,
};
use sendspin::sync::ClockSync;
use sendspin::{FileStore, ProtocolClientBuilder};

struct Args {
    server: String,
    name: String,
    buffer_mb: usize,
    codec: String,
    data_dir: PathBuf,
    dump: Option<PathBuf>,
}

fn parse_args() -> Result<Args, String> {
    let home = std::env::var("HOME").map_err(|_| "HOME not set")?;
    let mut args = Args {
        server: "ws://homeassistant.local:8927/sendspin".into(),
        name: "Mixtape App Probe".into(),
        buffer_mb: 512,
        codec: "flac".into(),
        data_dir: PathBuf::from(home).join(".local/share/cloudless/mixtape-app/probe"),
        dump: None,
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut value = || it.next().ok_or(format!("missing value for {flag}"));
        match flag.as_str() {
            "--server" => args.server = value()?,
            "--name" => args.name = value()?,
            "--buffer-mb" => {
                args.buffer_mb = value()?.parse().map_err(|e| format!("--buffer-mb: {e}"))?
            }
            "--codec" => args.codec = value()?,
            "--data-dir" => args.data_dir = value()?.into(),
            "--dump" => args.dump = Some(value()?.into()),
            "-h" | "--help" => {
                println!(
                    "sendspin-probe [--server URL] [--name NAME] [--buffer-mb N] \
                     [--codec flac|pcm|opus] [--data-dir DIR] [--dump DIR]"
                );
                std::process::exit(0);
            }
            other => return Err(format!("unknown argument {other}")),
        }
    }
    Ok(args)
}

fn formats(codec: &str) -> Vec<AudioFormatSpec> {
    let spec = |codec: &str, bit_depth| AudioFormatSpec {
        codec: codec.into(),
        channels: 2,
        sample_rate: 48_000,
        bit_depth,
    };
    // The preferred codec first; PCM 16 bit stays as a fallback the server must support.
    let mut list = match codec {
        "pcm" => vec![spec("pcm", 16)],
        "opus" => vec![spec("opus", 16)],
        _ => vec![spec("flac", 24), spec("flac", 16)],
    };
    if codec != "pcm" {
        list.push(spec("pcm", 16));
    }
    list
}

/// Shared counters, updated by the audio task and read by the reporter.
#[derive(Default)]
struct Stats {
    chunks: u64,
    bytes: u64,
    /// Server timestamp (µs) of the newest chunk received.
    newest_ts: Option<i64>,
    /// Server timestamp (µs) of the first chunk of the current stream.
    stream_first_ts: Option<i64>,
    max_lead_s: f64,
}

fn server_now(clock: &Arc<Mutex<ClockSync>>) -> Option<i64> {
    let clock = clock.lock();
    let local = clock.clock().now_micros();
    clock.client_to_server_micros(local)
}

fn ts() -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs() % 86_400;
    format!(
        "{:02}:{:02}:{:02}.{:03}",
        secs / 3600,
        secs / 60 % 60,
        secs % 60,
        now.subsec_millis()
    )
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("warn")).init();
    let args = parse_args()?;
    std::fs::create_dir_all(&args.data_dir)?;
    if let Some(dir) = &args.dump {
        std::fs::create_dir_all(dir)?;
    }

    println!(
        "{} connecting to {} as \"{}\", buffer {} MB, codec {}",
        ts(),
        args.server,
        args.name,
        args.buffer_mb,
        args.codec
    );
    let client = ProtocolClientBuilder::builder()
        .persistence(Arc::new(FileStore::new(args.data_dir.clone())))
        .unpaired_access(true)
        .name(args.name.clone())
        .metadata()
        .player_v1_support(PlayerV1Support {
            supported_formats: formats(&args.codec),
            buffer_capacity: u32::try_from(args.buffer_mb * 1024 * 1024)?,
            supported_commands: vec!["volume".into(), "mute".into()],
        })
        .initial_player_state(PlayerState {
            volume: Some(100),
            muted: Some(false),
            static_delay_ms: Some(0),
            required_lead_time_ms: Some(500),
            min_buffer_ms: Some(500),
            supported_commands: Some(vec![PlayerStateCommand::SetStaticDelay]),
        })
        .build()
        .connect(&args.server)
        .await?;

    let conn = client.split();
    println!(
        "{} connected, server \"{}\" ({})",
        ts(),
        conn.server_hello.name,
        conn.server_id
    );
    drop(conn.artwork);
    drop(conn.visualizer);
    let clock = conn.clock_sync.clone();
    let stats = Arc::new(Mutex::new(Stats::default()));
    let mut messages = conn.messages;
    let mut session: PlayerSession = conn.player.attach_empty();
    let _guard = conn.guard;

    // Reporter: one line per second while audio is arriving.
    {
        let stats = stats.clone();
        let clock = clock.clone();
        tokio::spawn(async move {
            let started = Instant::now();
            let mut last_bytes = 0u64;
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            loop {
                tick.tick().await;
                let mut s = stats.lock();
                if s.bytes == last_bytes {
                    continue;
                }
                let rate_kbps = (s.bytes - last_bytes) as f64 * 8.0 / 1000.0;
                last_bytes = s.bytes;
                let now = server_now(&clock);
                let lead = match (s.newest_ts, now) {
                    (Some(newest), Some(now)) => (newest - now) as f64 / 1e6,
                    _ => f64::NAN,
                };
                if lead > s.max_lead_s {
                    s.max_lead_s = lead;
                }
                let in_stream = match (s.newest_ts, s.stream_first_ts) {
                    (Some(newest), Some(first)) => (newest - first) as f64 / 1e6,
                    _ => f64::NAN,
                };
                println!(
                    "{} t+{:>5.0}s  lead {:>7.1}s (max {:>7.1}s)  received {:>7.1}s of stream  \
                     {:>8.2} MB total  {:>8.0} kbit/s  chunks {}",
                    ts(),
                    started.elapsed().as_secs_f64(),
                    lead,
                    s.max_lead_s,
                    in_stream,
                    s.bytes as f64 / 1_048_576.0,
                    rate_kbps,
                    s.chunks
                );
            }
        });
    }

    // Protocol messages: metadata changes mark track boundaries.
    tokio::spawn(async move {
        while let Some(msg) = messages.recv().await {
            match msg {
                Message::ServerState(state) => {
                    if let Some(m) = state.metadata {
                        println!(
                            "{} METADATA ts={} title={:?} artist={:?} album={:?} progress={:?}",
                            ts(),
                            m.timestamp,
                            m.title,
                            m.artist,
                            m.album,
                            m.progress
                        );
                    }
                }
                other => println!("{} MESSAGE {:?}", ts(), other),
            }
        }
        println!("{} message stream closed", ts());
    });

    // Player events.
    let mut dump: Option<File> = None;
    let mut stream_no = 0u32;
    while let Some(event) = session.recv().await {
        match event {
            PlayerEvent::Start(config) => {
                stream_no += 1;
                println!(
                    "{} STREAM START #{stream_no}: {:?} (server now {:?})",
                    ts(),
                    config,
                    server_now(&clock)
                );
                stats.lock().stream_first_ts = None;
                dump = match &args.dump {
                    Some(dir) => Some(File::create(dir.join(format!("stream-{stream_no}.bin")))?),
                    None => None,
                };
            }
            PlayerEvent::Audio(work) => {
                let mut s = stats.lock();
                s.chunks += 1;
                s.bytes += work.data().len() as u64;
                s.newest_ts = Some(s.newest_ts.map_or(work.timestamp(), |n| n.max(work.timestamp())));
                if s.stream_first_ts.is_none() {
                    s.stream_first_ts = Some(work.timestamp());
                }
                if let Some(f) = dump.as_mut() {
                    // Raw chunk payloads: timestamp (8 bytes BE), length (4 bytes BE), data.
                    f.write_all(&work.timestamp().to_be_bytes())?;
                    f.write_all(&(work.data().len() as u32).to_be_bytes())?;
                    f.write_all(work.data())?;
                }
                // The work is dropped uncommitted: nothing is played.
            }
            PlayerEvent::Clear => println!("{} STREAM CLEAR", ts()),
            PlayerEvent::End => {
                println!("{} STREAM END", ts());
                dump = None;
            }
            PlayerEvent::OutputLost(error) => println!("{} OUTPUT LOST {error}", ts()),
        }
    }
    println!("{} player session closed", ts());
    Ok(())
}
