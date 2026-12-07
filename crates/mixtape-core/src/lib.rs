//! Mixtape App core.
//!
//! A process-wide singleton that owns the Sendspin connection to Music Assistant and the
//! audio output. It is started by the Android playback service (or the desktop shell) and
//! lives independently of any UI; the UI only reads [`status`] and sends [`command`]s.
//!
//! The audio output outlives a single connection: when the connection drops, the audio
//! already received (up to the server's send-ahead, 30 s with Music Assistant) keeps
//! playing while the core reconnects, trying each configured endpoint in turn.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use sendspin::audio::decode::{Decoder, StreamDecoder};
use sendspin::audio::{
    AudioBuffer, AudioFormat, CommitRejected, InstallRejected, OutputError, PlaybackControl,
    PlayerEvent, PlayerOutput, PlayerSession, PlayerStatus, SyncedPlayer, SyncedPlayerConfig,
};
use sendspin::protocol::client::{Controller, ProtocolClient};
use sendspin::protocol::messages::{
    AudioFormatSpec, Message, PlaybackState, PlayerState, PlayerStateCommand, PlayerV1Support,
};
use sendspin::sync::ClockSync;
use sendspin::{FileStore, ProtocolClientBuilder};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message as WsMessage;

type SharedClock = Arc<Mutex<ClockSync>>;
type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// One way to reach the Sendspin server.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Endpoint {
    /// `ws://host:8927/sendspin` (direct) or `wss://host/sendspin` (Music Assistant's proxy).
    pub url: String,
    /// Music Assistant token; required for the proxy, which expects it as the first message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
}

/// Start parameters.
#[derive(Debug, Clone)]
pub struct Config {
    /// Endpoints tried in order; the first one that works is used.
    pub endpoints: Vec<Endpoint>,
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
    pub endpoint: Option<String>,
    pub server: Option<String>,
    pub playing: bool,
    pub title: Option<String>,
    pub artist: Option<String>,
    pub album: Option<String>,
    pub artwork_url: Option<String>,
    pub duration_ms: i64,
    pub position_ms: i64,
    pub codec: Option<String>,
    /// Seconds of audio received but not yet played.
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

/// Current state; position and buffer are extrapolated to now.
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
    // TLS for the wss:// proxy endpoint; ring keeps the Android build free of C++/cmake.
    // (Deprecated only in favour of aws-lc-rs for post-quantum key exchange.)
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .thread_name("mixtape-rt")
        .build()
        .expect("tokio runtime");
    runtime.block_on(supervise(config, inner, commands));
}

/// Audio output that survives a connection: owned by the supervisor, installed into each
/// connection's player session through [`HoldOutput`].
struct Playback {
    player: Option<SyncedPlayer>,
}

/// Forwards to the synced player, but lets buffered audio play out when the connection
/// drops.
///
/// sendspin-rs clears the output both on a server `stream/clear` (seek, skip, pause) and
/// when the session closes because the connection ended; only in the latter case is the
/// output dropped right after the clear. So a clear is deferred briefly: if the output is
/// dropped meanwhile, the clear is skipped and the buffer keeps playing; otherwise it is
/// applied after [`CLEAR_DELAY`] or before the next commit, whichever comes first.
struct HoldOutput {
    inner: Arc<PlaybackControl>,
    state: Arc<HoldState>,
    runtime: tokio::runtime::Handle,
}

#[derive(Default)]
struct HoldState {
    pending_clear: AtomicBool,
    dropped: AtomicBool,
}

const CLEAR_DELAY: Duration = Duration::from_millis(150);

impl HoldOutput {
    fn apply_pending_clear(&self) -> Result<(), OutputError> {
        if self.state.pending_clear.swap(false, Ordering::SeqCst) {
            self.inner.clear()?;
        }
        Ok(())
    }
}

impl Drop for HoldOutput {
    fn drop(&mut self) {
        self.state.dropped.store(true, Ordering::SeqCst);
        if self.state.pending_clear.load(Ordering::SeqCst) {
            log::info!("connection closed: keeping buffered audio");
        }
    }
}

impl PlayerOutput for HoldOutput {
    fn commit(&self, buffer: AudioBuffer) -> Result<(), OutputError> {
        self.apply_pending_clear()?;
        self.inner.commit(buffer)
    }
    fn clear(&self) -> Result<(), OutputError> {
        self.state.pending_clear.store(true, Ordering::SeqCst);
        let inner = self.inner.clone();
        let state = self.state.clone();
        self.runtime.spawn(async move {
            tokio::time::sleep(CLEAR_DELAY).await;
            if !state.dropped.load(Ordering::SeqCst) && state.pending_clear.swap(false, Ordering::SeqCst) {
                let _ = inner.clear();
            }
        });
        Ok(())
    }
    fn set_volume(&self, volume: u8) -> Result<(), OutputError> {
        self.inner.set_volume(volume)
    }
    fn set_mute(&self, muted: bool) -> Result<(), OutputError> {
        self.inner.set_mute(muted)
    }
    fn set_static_delay(&self, delay_ms: u16) -> Result<(), OutputError> {
        self.inner.set_static_delay(delay_ms)
    }
}

/// Keep a connection up, reconnecting after failures and rotating through the endpoints.
async fn supervise(
    config: Config,
    inner: Arc<Mutex<Inner>>,
    mut commands: mpsc::UnboundedReceiver<Command>,
) {
    log::info!("core running, data dir {:?}", config.data_dir);
    if let Err(e) = std::fs::create_dir_all(&config.data_dir) {
        log::error!("cannot create data dir {:?}: {e}", config.data_dir);
    }
    if config.endpoints.is_empty() {
        log::error!("no endpoints configured");
        return;
    }
    let mut playback = Playback { player: None };
    let mut index = 0usize;
    loop {
        let endpoint = config.endpoints[index % config.endpoints.len()].clone();
        let result = connect_and_play(&config, &endpoint, &inner, &mut commands, &mut playback).await;
        {
            let mut i = inner.lock();
            i.status.connected = false;
            i.status.endpoint = None;
            if let Err(e) = &result {
                i.status.last_error = Some(format!("{}: {e}", endpoint.url));
            }
            // Keep `newest_chunk_ts` and the clock: the UI shows the remaining buffer.
        }
        match &result {
            Ok(()) => log::info!("connection to {} closed, reconnecting", endpoint.url),
            Err(e) => {
                log::warn!("connection to {} failed: {e}", endpoint.url);
                index += 1;
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

fn builder(config: &Config) -> ProtocolClientBuilder {
    let spec = |codec: &str, bit_depth| AudioFormatSpec {
        codec: codec.into(),
        channels: 2,
        sample_rate: 48_000,
        bit_depth,
    };
    ProtocolClientBuilder::builder()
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
        .build()
}

/// Open the Sendspin session, authenticating first when going through MA's proxy.
async fn open(config: &Config, endpoint: &Endpoint) -> Result<ProtocolClient, BoxError> {
    let Some(token) = &endpoint.token else {
        return Ok(builder(config).connect(endpoint.url.as_str()).await?);
    };
    let (mut ws, _) = tokio_tungstenite::connect_async(endpoint.url.as_str()).await?;
    let auth = serde_json::json!({ "type": "auth", "token": token });
    ws.send(WsMessage::Text(auth.to_string().into())).await?;
    let reply = tokio::time::timeout(Duration::from_secs(10), ws.next())
        .await
        .map_err(|_| "no reply to auth")?
        .ok_or("proxy closed during auth")??;
    match reply {
        WsMessage::Text(text) if text.contains("auth_ok") => {}
        WsMessage::Close(frame) => return Err(format!("proxy refused auth: {frame:?}").into()),
        other => return Err(format!("unexpected auth reply: {other:?}").into()),
    }
    Ok(builder(config).accept(ws).await?)
}

async fn connect_and_play(
    config: &Config,
    endpoint: &Endpoint,
    inner: &Arc<Mutex<Inner>>,
    commands: &mut mpsc::UnboundedReceiver<Command>,
    playback: &mut Playback,
) -> Result<(), BoxError> {
    // Local endpoints fail fast; the remote one may need a moment on mobile data.
    let limit = if endpoint.token.is_some() { 20 } else { 5 };
    log::info!("connecting to {}", endpoint.url);
    let client = tokio::time::timeout(Duration::from_secs(limit), open(config, endpoint))
        .await
        .map_err(|_| format!("connect timed out after {limit} s"))??;

    let conn = client.split();
    log::info!("connected to {} via {}", conn.server_hello.name, endpoint.url);
    {
        let mut i = inner.lock();
        i.status.connected = true;
        i.status.connects += 1;
        i.status.last_error = None;
        i.status.endpoint = Some(endpoint.url.clone());
        i.status.server = Some(conn.server_hello.name.clone());
    }
    drop(conn.artwork);
    drop(conn.visualizer);
    let clock = conn.clock_sync.clone();
    let controller = conn.controller.clone();
    let mut messages = conn.messages;
    let mut session: PlayerSession<HoldOutput> = conn.player.attach_empty();
    let _guard = conn.guard;

    let message_inner = inner.clone();
    let message_task = tokio::spawn(async move {
        while let Some(msg) = messages.recv().await {
            handle_message(&message_inner, msg);
        }
    });

    let result = tokio::select! {
        r = receive_audio(&mut session, clock, playback, inner) => r,
        () = forward_commands(commands, &controller) => Ok(()),
    };
    message_task.abort();
    // The closing session drops its output; HoldOutput keeps the buffered audio playing.
    session.shutdown().await;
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

/// Install the output for a stream. A new synced player is created for each connection's
/// first stream (it is bound to that connection's clock); within a connection it is reused
/// when the format allows, keeping buffered audio.
fn install_output(
    session: &mut PlayerSession<HoldOutput>,
    format: &AudioFormat,
    clock: &SharedClock,
    playback: &mut Playback,
    fresh: bool,
) -> Result<(), BoxError> {
    if let Err(error) = session.release_output() {
        log::warn!("failed to clear the previous audio output: {error}");
    }
    let reusable = !fresh
        && playback.player.as_ref().is_some_and(|p| {
            p.format().sample_rate == format.sample_rate && p.format().channels == format.channels
        });
    if !reusable {
        // Dropping the old player ends whatever was still buffered from a lost connection.
        drop(playback.player.take());
        let player = SyncedPlayer::new(format.clone(), Arc::clone(clock), SyncedPlayerConfig::new())
            .map_err(|e| format!("audio output: {e}"))?;
        playback.player = Some(player);
    }
    let control = playback.player.as_ref().expect("player present").control();
    let output = HoldOutput {
        inner: Arc::new(control),
        state: Arc::new(HoldState::default()),
        runtime: tokio::runtime::Handle::current(),
    };
    match session.begin_output_install().and_then(|permit| permit.install(output)) {
        Ok(()) | Err(InstallRejected::Closed) => Ok(()),
        Err(error) => Err(format!("install output: {error}").into()),
    }
}

async fn receive_audio(
    session: &mut PlayerSession<HoldOutput>,
    clock: SharedClock,
    playback: &mut Playback,
    inner: &Arc<Mutex<Inner>>,
) -> Result<(), BoxError> {
    let mut decoder: Option<StreamDecoder> = None;
    let mut received: u64 = 0;
    let mut first_stream = true;
    while let Some(event) = session.recv().await {
        match event {
            PlayerEvent::OutputLost(error) => {
                log::warn!("audio output lost, reopening: {error}");
                drop(playback.player.take());
                if let Some(state) = decoder.as_ref() {
                    install_output(session, state.format(), &clock, playback, true)?;
                }
            }
            PlayerEvent::Start(config) => {
                log::info!("stream start: {config:?}");
                inner.lock().status.codec = Some(format!(
                    "{} {} Hz {} bit",
                    config.codec, config.sample_rate, config.bit_depth
                ));
                let state = StreamDecoder::new(&config).map_err(|e| format!("decoder: {e}"))?;
                install_output(session, state.format(), &clock, playback, first_stream)?;
                if first_stream {
                    // From now on buffer and position refer to this connection's clock.
                    let mut i = inner.lock();
                    i.clock = Some(clock.clone());
                    i.newest_chunk_ts = None;
                }
                first_stream = false;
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
                drop(playback.player.take());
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
