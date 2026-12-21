//! Mixtape on a rooted LG television: a service that plays (Sendspin over the television's
//! PulseAudio) and serves the page with the card to a web app on the television.
//!
//! The television only plays the stream, without a Vorrat: it stays in its network. In standby it
//! sleeps with everything on it; after waking, the connections are built up again.

mod pair;
mod pulse;
mod web;

use std::path::{Path, PathBuf};
use std::time::Duration;

use mixtape_shell::{applog, card, session};

const DEFAULT_PORT: u16 = 8399;
const DEFAULT_NAME: &str = "Fernseher";
/// Where webOS keeps the socket of its PulseAudio.
const PULSE_SOCKET: &str = "/tmp/var/run/pulse/native";
/// 50 ms at 48 kHz: volume and pause are heard at once, and a busy television does not run dry.
const BUFFER_FRAMES: u32 = 2400;

struct Options {
    data_dir: PathBuf,
    name: String,
    port: u16,
}

fn options() -> Result<Options, String> {
    let mut options = Options {
        data_dir: PathBuf::from("/var/lib/mixtape-tv"),
        name: DEFAULT_NAME.into(),
        port: DEFAULT_PORT,
    };
    let mut arguments = std::env::args().skip(1);
    while let Some(argument) = arguments.next() {
        let value = arguments.next().ok_or_else(|| format!("{argument} needs a value"))?;
        match argument.as_str() {
            "--data" => options.data_dir = value.into(),
            "--name" => options.name = value,
            "--port" => options.port = value.parse().map_err(|_| format!("no port: {value}"))?,
            _ => return Err(format!("unknown option {argument}")),
        }
    }
    Ok(options)
}

fn main() {
    let options = match options() {
        Ok(options) => options,
        Err(e) => {
            eprintln!("{e}\nmixtape-tv [--data DIR] [--name NAME] [--port PORT]");
            std::process::exit(2);
        }
    };
    if let Err(e) = run(options) {
        log::error!("{e}");
        eprintln!("{e}");
        std::process::exit(1);
    }
}

fn run(options: Options) -> Result<(), String> {
    let Options { data_dir, name, port } = options;
    private_dir(&data_dir).map_err(|e| format!("{}: {e}", data_dir.display()))?;
    applog::init(data_dir.join("logs"));
    // The port first: it also makes sure that the service runs only once.
    card::use_legacy();
    card::set_dir(data_dir.join("card"));
    web::start(port)?;
    if Path::new(PULSE_SOCKET).exists() {
        let socket = data_dir.join("pulse.sock");
        pulse::start(&socket, PULSE_SOCKET.into()).map_err(|e| format!("{}: {e}", socket.display()))?;
        // SAFETY: the threads so far (web, log) neither read nor write the environment.
        unsafe { std::env::set_var("PULSE_SERVER", format!("unix:{}", socket.display())) };
    }
    session::init(data_dir.clone(), name.clone());
    mixtape_core::start(mixtape_core::Config {
        endpoints: session::endpoints(),
        name,
        data_dir: data_dir.join("sendspin"),
        buffer_mb: 16,
        output: mixtape_core::Output {
            software_volume: true,
            buffer_frames: Some(BUFFER_FRAMES),
            vorrat: false,
        },
    });
    watch_sleep()
}

/// The directory holds the access to Home Assistant: for this service alone.
fn private_dir(dir: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::create_dir_all(dir)?;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
}

/// After standby the connections are dead without anyone noticing: build them up again.
fn watch_sleep() -> ! {
    let mut slept = mixtape_core::slept_micros();
    loop {
        std::thread::sleep(Duration::from_secs(2));
        let now = mixtape_core::slept_micros();
        if now > slept + 3_000_000 {
            log::info!("awake after {} s of standby", (now - slept) / 1_000_000);
            session::network_changed();
            mixtape_core::network_changed();
        }
        slept = now;
    }
}
