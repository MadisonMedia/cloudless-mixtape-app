//! Mixtape App core.
//!
//! A process-wide singleton that owns the Sendspin connection to Music Assistant and the
//! audio output. It is started by the Android playback service (or the desktop shell) and
//! lives independently of any UI; the UI only reads [`status`] and sends [`command`]s.

use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use sendspin::audio::decode::{Decoder, StreamDecoder};
use sendspin::audio::{
    AudioBuffer, AudioFormat, CommitRejected, InstallRejected, PlayerEvent, PlayerSession,
    PlayerStatus, SyncedPlayer, SyncedPlayerConfig,
};
use sendspin::protocol::client::Controller;
use sendspin::protocol::messages::{
    AudioFormatSpec, Message, PlaybackState, PlayerState, PlayerStateCommand, PlayerV1Support,
};
use sendspin::sync::ClockSync;
use sendspin::{FileStore, ProtocolClientBuilder};
use serde::Serialize;
use tokio::sync::mpsc;

type SharedClock = Arc<Mutex<ClockSync>>;
type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Start parameters.
#[derive(Debug, Clone)]
pub struct Config {
    /// Sendspin endpoint, e.g. `ws://homeassistant.local:8927/sendspin`.
    pub server_url: String,
    /// Player name shown in Music Assistant.
    pub name: String,
    /// Directory for the persistent Sendspin identity.
    pub data_dir: PathBuf,
    /// Buffer size announced to the server.
    pub buffer_mb: u32,
}

/// Commands from the UI or the system media controls.
#[derive(Debug, Clone, Copy)]
pub enum Command {
    Play,
    Pause,
    Next,
    Previous,
}

/// Snapshot of the core state, serialised for the UI and the media session.
#[derive(Debug, Clone, Default, Serialize)]
pub struct Status {
    pub connected: bool,
    pub server: Option<String>,
    pub playing: bool,
    pub title: Option<String>,
    pub artist: Option<String>,
    pub album: Option<String>,
    pub artwork_url: Option<String>,
    pub duration_ms: i64,
    pub position_ms: i64,
    pub codec: Option<String>,
    pub lead_s: f64,
    pub received_mb: f64,
    pub connects: u32,
    pub last_error: Option<String>,
}

#[derive(Default)]
struct Inner {
    status: Status,
    /// Track progress as reported, with the local time it was received.
    progress: Option<(i64, i32, Instant)>,
    newest_chunk_ts: Option<i64>,
    clock: Option<SharedClock>,
}

struct Core {
    inner: Arc<Mutex<Inner>>,
    commands: mpsc::UnboundedSender<Command>,
}

static CORE: OnceLock<Core> = OnceLock::new();

/// Start the core once per process. Returns `false` if it was already running.
pub fn start(config: Config) -> bool {
    let mut started = false;
    CORE.get_or_init(|| {
        started = true;
        let inner = Arc::new(Mutex::new(Inner::default()));
        let (tx, rx) = mpsc::unbounded_channel();
        let thread_inner = inner.clone();
        std::thread::Builder::new()
            .name("mixtape-core".into())
            .spawn(move || run(config, thread_inner, rx))
            .expect("spawn core thread");
        Core { inner, commands: tx }
    });
    started
}

/// Whether [`start`] has been called in this process.
pub fn is_running() -> bool {
    CORE.get().is_some()
}

/// Current state; the position is extrapolated from the last progress report.
pub fn status() -> Status {
    let Some(core) = CORE.get() else {
        return Status::default();
    };
    let inner = core.inner.lock();
    let mut status = inner.status.clone();
    if let Some((progress, speed, at)) = inner.progress {
        let elapsed = at.elapsed().as_millis() as i64 * i64::from(speed) / 1000;
        status.position_ms = (progress + elapsed).min(status.duration_ms.max(progress));
    }
    if let (Some(newest), Some(clock)) = (inner.newest_chunk_ts, inner.clock.as_ref()) {
        let clock = clock.lock();
        if let Some(now) = clock.client_to_server_micros(clock.clock().now_micros()) {
            status.lead_s = ((newest - now) as f64 / 1e6).max(0.0);
        }
    }
    status
}

/// Current state as JSON.
pub fn status_json() -> String {
    serde_json::to_string(&status()).unwrap_or_else(|_| "{}".into())
}

/// Queue a command; ignored if the core is not running.
pub fn command(command: Command) {
    if let Some(core) = CORE.get() {
        let _ = core.commands.send(command);
    }
}

fn run(config: Config, inner: Arc<Mutex<Inner>>, commands: mpsc::UnboundedReceiver<Command>) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .thread_name("mixtape-rt")
        .build()
        .expect("tokio runtime");
    runtime.block_on(supervise(config, inner, commands));
}

/// Keep a connection up, reconnecting after failures.
async fn supervise(
    config: Config,
    inner: Arc<Mutex<Inner>>,
    mut commands: mpsc::UnboundedReceiver<Command>,
) {
    log::info!("core running, data dir {:?}", config.data_dir);
    if let Err(e) = std::fs::create_dir_all(&config.data_dir) {
        log::error!("cannot create data dir {:?}: {e}", config.data_dir);
    }
    loop {
        let result = connect_and_play(&config, &inner, &mut commands).await;
        {
            let mut i = inner.lock();
            i.status.connected = false;
            i.status.playing = false;
            i.progress = None;
            i.newest_chunk_ts = None;
            if let Err(e) = &result {
                i.status.last_error = Some(e.to_string());
            }
        }
        match result {
            Ok(()) => log::info!("connection closed, reconnecting"),
            Err(e) => log::warn!("connection failed: {e}, reconnecting"),
        }
        tokio::time::sleep(Duration::from_secs(3)).await;
    }
}

async fn connect_and_play(
    config: &Config,
    inner: &Arc<Mutex<Inner>>,
    commands: &mut mpsc::UnboundedReceiver<Command>,
) -> Result<(), BoxError> {
    let spec = |codec: &str, bit_depth| AudioFormatSpec {
        codec: codec.into(),
        channels: 2,
        sample_rate: 48_000,
        bit_depth,
    };
    let client = ProtocolClientBuilder::builder()
        .persistence(Arc::new(FileStore::new(config.data_dir.clone())))
        .unpaired_access(true)
        .name(config.name.clone())
        .metadata()
        .controller()
        .player_v1_support(PlayerV1Support {
            supported_formats: vec![spec("flac", 24), spec("flac", 16), spec("pcm", 16)],
            buffer_capacity: config.buffer_mb.saturating_mul(1024 * 1024),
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
        .build();
    log::info!("connecting to {}", config.server_url);
    let client = tokio::time::timeout(Duration::from_secs(20), client.connect(&config.server_url))
        .await
        .map_err(|_| "connect timed out after 20 s")??;

    let conn = client.split();
    log::info!("connected to {}", conn.server_hello.name);
    {
        let mut i = inner.lock();
        i.status.connected = true;
        i.status.connects += 1;
        i.status.last_error = None;
        i.status.server = Some(conn.server_hello.name.clone());
        i.clock = Some(conn.clock_sync.clone());
    }
    drop(conn.artwork);
    drop(conn.visualizer);
    let clock = conn.clock_sync.clone();
    let controller = conn.controller.clone();
    let mut messages = conn.messages;
    let mut session: PlayerSession = conn.player.attach_empty();
    let _guard = conn.guard;

    let message_inner = inner.clone();
    let message_task = tokio::spawn(async move {
        while let Some(msg) = messages.recv().await {
            handle_message(&message_inner, msg);
        }
    });

    let mut output: Option<SyncedPlayer> = None;
    let result = tokio::select! {
        r = receive_audio(&mut session, clock, &mut output, inner) => r,
        () = forward_commands(commands, &controller) => Ok(()),
    };
    message_task.abort();
    session.shutdown().await;
    drop(output);
    result
}

fn handle_message(inner: &Arc<Mutex<Inner>>, msg: Message) {
    let mut i = inner.lock();
    match msg {
        Message::ServerState(state) => {
            if let Some(m) = state.metadata {
                i.status.title = m.title;
                i.status.artist = m.artist;
                i.status.album = m.album;
                i.status.artwork_url = m.artwork_url;
                match m.progress {
                    Some(p) => {
                        i.status.duration_ms = p.track_duration;
                        i.progress = Some((p.track_progress, p.playback_speed, Instant::now()));
                    }
                    None => i.progress = None,
                }
            }
        }
        Message::GroupUpdate(group) => {
            if let Some(state) = group.playback_state {
                i.status.playing = matches!(state, PlaybackState::Playing);
            }
        }
        _ => {}
    }
}

async fn forward_commands(commands: &mut mpsc::UnboundedReceiver<Command>, controller: &Controller) {
    while let Some(cmd) = commands.recv().await {
        let result = match cmd {
            Command::Play => controller.play().await,
            Command::Pause => controller.pause().await,
            Command::Next => controller.next().await,
            Command::Previous => controller.previous().await,
        };
        if let Err(e) = result {
            log::warn!("command {cmd:?} failed: {e}");
        }
    }
    // The sender lives in the static core and is never dropped.
    std::future::pending::<()>().await;
}

fn install_output(
    session: &mut PlayerSession,
    format: &AudioFormat,
    clock: &SharedClock,
    output: &mut Option<SyncedPlayer>,
) -> Result<(), BoxError> {
    if let Err(error) = session.release_output() {
        log::warn!("failed to clear the previous audio output: {error}");
    }
    drop(output.take());
    let player = SyncedPlayer::new(format.clone(), Arc::clone(clock), SyncedPlayerConfig::new())
        .map_err(|e| format!("audio output: {e}"))?;
    match session
        .begin_output_install()
        .and_then(|permit| permit.install(player.control()))
    {
        Ok(()) => *output = Some(player),
        Err(InstallRejected::Closed) => {}
        Err(error) => return Err(format!("install output: {error}").into()),
    }
    Ok(())
}

async fn receive_audio(
    session: &mut PlayerSession,
    clock: SharedClock,
    output: &mut Option<SyncedPlayer>,
    inner: &Arc<Mutex<Inner>>,
) -> Result<(), BoxError> {
    let mut decoder: Option<StreamDecoder> = None;
    let mut received: u64 = 0;
    while let Some(event) = session.recv().await {
        match event {
            PlayerEvent::OutputLost(error) => {
                log::warn!("audio output lost, reopening: {error}");
                drop(output.take());
                if let Some(state) = decoder.as_ref() {
                    install_output(session, state.format(), &clock, output)?;
                }
            }
            PlayerEvent::Start(config) => {
                log::info!("stream start: {config:?}");
                inner.lock().status.codec = Some(format!(
                    "{} {} Hz {} bit",
                    config.codec, config.sample_rate, config.bit_depth
                ));
                let state = StreamDecoder::new(&config).map_err(|e| format!("decoder: {e}"))?;
                let reusable = output.as_ref().is_some_and(|player| {
                    player.format().sample_rate == state.format().sample_rate
                        && player.format().channels == state.format().channels
                });
                if !reusable {
                    install_output(session, state.format(), &clock, output)?;
                }
                decoder = Some(state);
            }
            PlayerEvent::Audio(work) => {
                received += work.data().len() as u64;
                {
                    let mut i = inner.lock();
                    i.newest_chunk_ts = Some(
                        i.newest_chunk_ts
                            .map_or(work.timestamp(), |n| n.max(work.timestamp())),
                    );
                    i.status.received_mb = received as f64 / 1_048_576.0;
                }
                let Some(state) = decoder.as_ref() else {
                    continue;
                };
                let samples = state.decode(work.data()).map_err(|e| format!("decode: {e}"))?;
                let buffer = AudioBuffer {
                    timestamp: work.timestamp(),
                    samples,
                    format: state.format().clone(),
                };
                if let Err(CommitRejected::Output(error)) = work.commit(buffer) {
                    log::warn!("audio output rejected a buffer: {error}");
                }
            }
            PlayerEvent::Clear => {
                inner.lock().newest_chunk_ts = None;
            }
            PlayerEvent::End => {
                session.release_output()?;
                drop(output.take());
                decoder = None;
                let mut i = inner.lock();
                i.newest_chunk_ts = None;
                i.status.codec = None;
            }
        }
    }
    if *session.status().borrow() == PlayerStatus::Closed {
        Ok(())
    } else {
        Err("player event stream ended while still open".into())
    }
}
