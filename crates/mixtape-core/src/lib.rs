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
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use sendspin::audio::decode::{Decoder, StreamDecoder};
use sendspin::audio::{
    AudioBuffer, AudioFormat, CommitRejected, ControlUpdate, InstallRejected, OutputError,
    PlaybackControl, PlayerEvent, PlayerOutput, PlayerSession, PlayerStatus, SyncedPlayer,
    SyncedPlayerConfig,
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

mod boot_clock;
mod local;
pub use boot_clock::slept_micros;
pub use local::{DEFAULT_BUFFER_MINUTES, buffer_minutes, set_buffer_minutes};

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
    /// Endpoints tried in order; the first one that works is used. Empty until signed in;
    /// [`set_endpoints`] replaces them later.
    pub endpoints: Vec<Endpoint>,
    /// Player name shown in Music Assistant.
    pub name: String,
    /// Directory for the persistent Sendspin identity.
    pub data_dir: PathBuf,
    /// Buffer size announced to the server.
    pub buffer_mb: u32,
    pub output: Output,
}

/// How this device plays; the default is a phone's way.
#[derive(Debug, Clone)]
pub struct Output {
    /// The volume is a gain on the player's own audio, not the device's volume: the television
    /// has one volume for everything it shows. Kept in the data directory.
    pub software_volume: bool,
    /// Frames the output asks for at a time; `None` leaves it to the audio system.
    pub buffer_frames: Option<u32>,
    /// Play the queue from the Vorrat when alone; without it only the stream plays.
    pub vorrat: bool,
}

impl Default for Output {
    fn default() -> Self {
        Self { software_volume: false, buffer_frames: None, vorrat: true }
    }
}

/// Commands from the UI or the system media controls.
#[derive(Debug, Clone, Copy)]
pub enum Command {
    Play,
    Pause,
    Next,
    Previous,
    /// The device's own volume changed (hardware keys, another output): tell Music Assistant.
    SetVolume(u8),
}

// The volume is the device's own (on Android the media volume), not a software gain on top:
// Music Assistant's volume commands go to the device ([`Status::volume`]) and the device's
// changes go back to Music Assistant ([`set_device_volume`]). The software gain stays at 100.
static DEVICE_VOLUME: AtomicU8 = AtomicU8::new(50);
/// The volume is a gain on the player's own audio ([`Output::software_volume`]).
static SOFTWARE_VOLUME: AtomicBool = AtomicBool::new(false);
const VOLUME_FILE: &str = "volume";
/// Quiet at first: the device's own volume, which the gain comes on top of, may be all the way up.
const FIRST_SOFTWARE_VOLUME: u8 = 15;
/// [`Output::buffer_frames`]; 0 leaves it to the audio system.
static BUFFER_FRAMES: AtomicU32 = AtomicU32::new(0);
/// Mute as Music Assistant asked for it.
static SERVER_MUTED: AtomicBool = AtomicBool::new(false);
/// The device's own silence (audio focus, headphones unplugged in a group). Music Assistant
/// does not hear about it: the rest of the group plays on.
static LOCAL_MUTED: AtomicBool = AtomicBool::new(false);
/// Control handles of the audio players that may be sounding (the current one and one that
/// drains the previous connection's buffer), for muting without the connection.
static CONTROLS: Mutex<Vec<PlaybackControl>> = Mutex::new(Vec::new());
/// Whether the host wants the core connected. On Android the playback service sets it; without
/// the service Android cuts the network and freezes the process, so the core lets go then.
static ACTIVE: AtomicBool = AtomicBool::new(true);

fn apply_mute() {
    let muted = SERVER_MUTED.load(Ordering::SeqCst) || LOCAL_MUTED.load(Ordering::SeqCst);
    for control in CONTROLS.lock().iter() {
        let _ = control.set_mute(muted);
    }
}

/// The gain for the player's own audio: full unless the volume is a software gain.
fn gain() -> u8 {
    if SOFTWARE_VOLUME.load(Ordering::SeqCst) { DEVICE_VOLUME.load(Ordering::SeqCst) } else { 100 }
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
    /// The volume Music Assistant wants (0-100); the device follows when `volume_seq` moves.
    pub volume: u8,
    pub volume_seq: u32,
    pub muted: bool,
    pub local_muted: bool,
    /// The app plays the queue itself from its Vorrat (alone, Mixtape fork).
    pub local: bool,
    /// Tracks in the Vorrat and their length in minutes.
    pub stored_tracks: usize,
    pub stored_minutes: f64,
    /// The buffer setting in minutes.
    pub buffer_minutes: u32,
    /// How long the phone stays connected after a pause, in minutes; 0 means always.
    pub pause_minutes: u32,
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
    data_dir: PathBuf,
    inner: Arc<Mutex<Inner>>,
    commands: mpsc::UnboundedSender<(Command, Instant)>,
    reconnect: Arc<tokio::sync::Notify>,
    endpoints: Arc<Mutex<Vec<Endpoint>>>,
}

/// A command pressed while the connection is down is dropped after this long, instead of
/// acting minutes later when the connection is back. (The volume is sent on connecting anyway.)
const COMMAND_EXPIRES: Duration = Duration::from_secs(5);

static CORE: OnceLock<Core> = OnceLock::new();

/// After a pause the phone stays connected (and ready as a speaker) this many minutes by
/// default. The choices the card offers; 0 means it stays connected.
pub const DEFAULT_PAUSE_MINUTES: u32 = 30;
pub const PAUSE_CHOICES: [u32; 5] = [5, 15, 30, 60, 0];
static PAUSE_MINUTES: AtomicU32 = AtomicU32::new(DEFAULT_PAUSE_MINUTES);
const PAUSE_FILE: &str = "pause_minutes";

/// How long the phone stays connected after a pause, in minutes; 0 means always.
pub fn pause_minutes() -> u32 {
    PAUSE_MINUTES.load(Ordering::SeqCst)
}

/// Change the time the phone stays connected after a pause; kept in the data directory.
/// A value outside the choices is ignored.
pub fn set_pause_minutes(minutes: u32) {
    if !PAUSE_CHOICES.contains(&minutes) {
        log::warn!("pause setting {minutes} ignored");
        return;
    }
    PAUSE_MINUTES.store(minutes, Ordering::SeqCst);
    if let Some(core) = CORE.get() {
        if let Err(e) = std::fs::write(core.data_dir.join(PAUSE_FILE), minutes.to_string()) {
            log::warn!("pause setting not kept: {e}");
        }
    }
}

/// Start the core once per process. Returns `false` if it was already running.
pub fn start(config: Config) -> bool {
    let mut started = false;
    CORE.get_or_init(|| {
        started = true;
        let inner = Arc::new(Mutex::new(Inner::default()));
        let (tx, rx) = mpsc::unbounded_channel();
        let thread_inner = inner.clone();
        let reconnect = Arc::new(tokio::sync::Notify::new());
        let thread_reconnect = reconnect.clone();
        let endpoints = Arc::new(Mutex::new(config.endpoints.clone()));
        let thread_endpoints = endpoints.clone();
        let data_dir = config.data_dir.clone();
        if let Some(minutes) = std::fs::read_to_string(data_dir.join(PAUSE_FILE))
            .ok()
            .and_then(|s| s.trim().parse::<u32>().ok())
            .filter(|m| PAUSE_CHOICES.contains(m))
        {
            PAUSE_MINUTES.store(minutes, Ordering::SeqCst);
        }
        BUFFER_FRAMES.store(config.output.buffer_frames.unwrap_or(0), Ordering::SeqCst);
        if config.output.software_volume {
            SOFTWARE_VOLUME.store(true, Ordering::SeqCst);
            let kept = std::fs::read_to_string(data_dir.join(VOLUME_FILE))
                .ok()
                .and_then(|s| s.trim().parse::<u8>().ok());
            DEVICE_VOLUME.store(kept.unwrap_or(FIRST_SOFTWARE_VOLUME).min(100), Ordering::SeqCst);
        }
        std::thread::Builder::new()
            .name("mixtape-core".into())
            .spawn(move || run(config, thread_inner, rx, thread_reconnect, thread_endpoints))
            .expect("spawn core thread");
        Core {
            data_dir,
            inner,
            commands: tx,
            reconnect,
            endpoints,
        }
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
    status.volume = DEVICE_VOLUME.load(Ordering::SeqCst);
    status.muted = SERVER_MUTED.load(Ordering::SeqCst);
    status.local_muted = LOCAL_MUTED.load(Ordering::SeqCst);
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
    drop(inner);
    status.buffer_minutes = local::buffer_minutes();
    status.pause_minutes = pause_minutes();
    if let Some(l) = local::status() {
        status.local = true;
        status.playing = l.playing;
        status.position_ms = l.position_ms;
        status.duration_ms = l.duration_ms;
        status.stored_tracks = l.stored;
        status.stored_minutes = l.stored_minutes;
        // Music Assistant's metadata follows the reports; without the server it is stale
        if !l.connected || status.title.is_none() {
            status.title = l.title;
            status.artist = l.artist;
            status.album = l.album;
            status.artwork_url = None;
        }
    } else if local::had_player_last() {
        status.playing = false;
    }
    status
}

/// Whether the Sendspin connection is up.
fn status_connected() -> bool {
    CORE.get().is_some_and(|core| core.inner.lock().status.connected)
}


/// The id Music Assistant knows this player by: the public half of the key sendspin-rs keeps
/// in the data directory, URL-safe base64. None until the core connected once and made the key.
pub fn sendspin_id() -> Option<String> {
    use base64::Engine as _;
    static ID: OnceLock<String> = OnceLock::new();
    if let Some(id) = ID.get() {
        return Some(id.clone());
    }
    let core = CORE.get()?;
    let private: [u8; 32] = std::fs::read(core.data_dir.join("keypair")).ok()?.try_into().ok()?;
    let public = curve25519_dalek::MontgomeryPoint::mul_base_clamped(private).to_bytes();
    Some(ID.get_or_init(|| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(public)).clone())
}

/// Current state as JSON.
pub fn status_json() -> String {
    serde_json::to_string(&status()).unwrap_or_else(|_| "{}".into())
}

/// The device's default network changed (e.g. Wi-Fi lost, mobile data took over): the
/// current connection is bound to the old network and may hang silently, so reconnect now.
pub fn network_changed() {
    if let Some(core) = CORE.get() {
        log::info!("network changed, reconnecting");
        core.reconnect.notify_one();
        local::network_changed();
    }
}

/// Replace the endpoints (after signing in, a renewed token or signing out) and reconnect.
/// An empty list leaves the core idle until endpoints come.
pub fn set_endpoints(endpoints: Vec<Endpoint>) {
    if let Some(core) = CORE.get() {
        log::info!("{} endpoints set, reconnecting", endpoints.len());
        *core.endpoints.lock() = endpoints;
        core.reconnect.notify_one();
    }
}

/// The device's volume (0-100), from the device itself. Reported to Music Assistant now if
/// connected, otherwise when connecting.
pub fn set_device_volume(volume: u8) {
    let volume = volume.min(100);
    if DEVICE_VOLUME.swap(volume, Ordering::SeqCst) != volume {
        command(Command::SetVolume(volume));
    }
}

/// Connect and play (true), or let go of the connection and the buffered audio (false).
pub fn set_active(active: bool) {
    if ACTIVE.swap(active, Ordering::SeqCst) != active {
        log::info!("core {}", if active { "active" } else { "inactive: letting go" });
        if !active {
            local::release();
        }
        if let Some(core) = CORE.get() {
            core.reconnect.notify_one();
        }
    }
}

/// Silence the device without telling Music Assistant, or end that silence.
pub fn set_local_mute(muted: bool) {
    if LOCAL_MUTED.swap(muted, Ordering::SeqCst) != muted {
        log::info!("local mute {}", if muted { "on" } else { "off" });
        apply_mute();
    }
}

/// Queue a command; ignored if the core is not running.
pub fn command(command: Command) {
    if local::command(command) {
        return;
    }
    if let Some(core) = CORE.get() {
        let _ = core.commands.send((command, Instant::now()));
    }
}

fn run(
    config: Config,
    inner: Arc<Mutex<Inner>>,
    commands: mpsc::UnboundedReceiver<(Command, Instant)>,
    reconnect: Arc<tokio::sync::Notify>,
    endpoints: Arc<Mutex<Vec<Endpoint>>>,
) {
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
    if config.output.vorrat {
        local::start(config.data_dir.clone(), endpoints.clone(), runtime.handle());
    }
    runtime.block_on(supervise(config, inner, commands, reconnect, endpoints));
}

/// Audio output that survives a connection: owned by the supervisor, installed into each
/// connection's player session through [`HoldOutput`].
struct Playback {
    player: Option<SyncedPlayer>,
    /// The previous connection's player, still playing its buffer until the new player's
    /// first audio is due (then dropped), so a reconnect has no gap.
    draining: Option<Draining>,
    /// While the connection is down: when the held buffer has played out.
    held_until: Option<Instant>,
    /// Commands pressed while connecting, for the connection once it is up.
    pending: Vec<(Command, Instant)>,
}

impl Playback {
    fn holding(&self) -> bool {
        self.player.is_some() || self.draining.is_some()
    }
}

/// Longest the buffer can last (Music Assistant sends about 30 s ahead).
const MAX_HELD: Duration = Duration::from_secs(40);

/// While no connection is up: let the buffered audio play out, then close the output and
/// report stopped. A pause stops the buffer at once. Without this the output stays open on
/// an empty buffer (clicks on Android) and the phone keeps showing playing.
async fn offline_guard(
    inner: &Arc<Mutex<Inner>>,
    commands: &mut mpsc::UnboundedReceiver<(Command, Instant)>,
    playback: &mut Playback,
) -> std::convert::Infallible {
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    loop {
        tokio::select! {
            _ = tick.tick() => {
                if !playback.holding() {
                    continue;
                }
                let until = *playback.held_until.get_or_insert_with(|| held_until(&inner.lock()));
                if Instant::now() >= until {
                    log::info!("no connection: the buffer played out, output closed");
                    stop_held(inner, playback);
                }
            }
            Some((cmd, at)) = commands.recv() => {
                if matches!(cmd, Command::Pause) && playback.holding() {
                    log::info!("pause without a connection: buffer stopped");
                    stop_held(inner, playback);
                }
                // still for Music Assistant if the connection is back in time
                playback.pending.retain(|(_, at)| at.elapsed() <= COMMAND_EXPIRES);
                playback.pending.push((cmd, at));
            }
        }
    }
}

/// When the newest received audio is due, as a local time.
fn held_until(inner: &Inner) -> Instant {
    let due = inner.newest_chunk_ts.zip(inner.clock.as_ref()).and_then(|(newest, clock)| {
        clock.lock().server_to_local_instant(newest)
    });
    let now = Instant::now();
    match due {
        Some(t) => t.min(now + MAX_HELD),
        // nothing (known) left to play
        None if inner.newest_chunk_ts.is_none() => now,
        None => now + MAX_HELD,
    }
}

fn stop_held(inner: &Arc<Mutex<Inner>>, playback: &mut Playback) {
    playback.player = None;
    playback.draining = None;
    playback.held_until = None;
    CONTROLS.lock().clear();
    let mut i = inner.lock();
    i.newest_chunk_ts = None;
    i.status.playing = false;
    i.status.codec = None;
}

struct Draining {
    /// Held only to keep it playing; dropping it stops the old buffer.
    _player: SyncedPlayer,
    /// Local time the new connection's first audio plays; set when it arrives.
    until: Option<Instant>,
    since: Instant,
}

impl Playback {
    /// Drop the draining player once the new audio has taken over (or after a safety limit).
    fn finish_draining(&mut self) {
        if let Some(d) = &self.draining {
            // Hand over exactly when the new audio is due. Music Assistant resumes the stream
            // where the old connection left off (often 15+ s ahead), so the old buffer has to
            // bridge that. Only if no new audio arrives at all is it given up after a while.
            let due = match d.until {
                Some(t) => Instant::now() >= t,
                None => d.since.elapsed() > Duration::from_secs(30),
            };
            if due {
                log::info!("handover to the new connection complete");
                self.draining = None;
            }
        }
    }
}

/// Error marking a deliberate reconnect after a network change.
#[derive(Debug)]
struct NetworkChanged;
impl std::fmt::Display for NetworkChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("network changed")
    }
}
impl std::error::Error for NetworkChanged {}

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
    core: Arc<Mutex<Inner>>,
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
        // The device takes the volume over (see `DEVICE_VOLUME`), unless it is a software gain.
        let volume = volume.min(100);
        if SOFTWARE_VOLUME.load(Ordering::SeqCst) {
            self.inner.set_volume(volume)?;
            if let Some(core) = CORE.get() {
                if let Err(e) = std::fs::write(core.data_dir.join(VOLUME_FILE), volume.to_string()) {
                    log::warn!("volume not kept: {e}");
                }
            }
        }
        if DEVICE_VOLUME.swap(volume, Ordering::SeqCst) != volume {
            log::info!("volume {volume} from Music Assistant");
            let mut core = self.core.lock();
            core.status.volume_seq = core.status.volume_seq.wrapping_add(1);
        }
        Ok(())
    }
    fn set_mute(&self, muted: bool) -> Result<(), OutputError> {
        SERVER_MUTED.store(muted, Ordering::SeqCst);
        let local = LOCAL_MUTED.load(Ordering::SeqCst);
        self.inner.set_mute(muted || local)
    }
    fn set_static_delay(&self, delay_ms: u16) -> Result<(), OutputError> {
        self.inner.set_static_delay(delay_ms)
    }
}

/// Keep a connection up, reconnecting after failures and rotating through the endpoints.
async fn supervise(
    config: Config,
    inner: Arc<Mutex<Inner>>,
    mut commands: mpsc::UnboundedReceiver<(Command, Instant)>,
    reconnect: Arc<tokio::sync::Notify>,
    endpoints: Arc<Mutex<Vec<Endpoint>>>,
) {
    log::info!("core running, data dir {:?}", config.data_dir);
    if let Err(e) = std::fs::create_dir_all(&config.data_dir) {
        log::error!("cannot create data dir {:?}: {e}", config.data_dir);
    }
    let mut playback = Playback {
        player: None,
        draining: None,
        held_until: None,
        pending: Vec::new(),
    };
    let mut index = 0usize;
    let mut failures = 0u32;
    loop {
        if !ACTIVE.load(Ordering::SeqCst) {
            // Nothing may keep sounding from a connection that is gone for good.
            playback.player = None;
            playback.draining = None;
            CONTROLS.lock().clear();
            {
                let mut i = inner.lock();
                i.newest_chunk_ts = None;
                i.status.playing = false;
                i.status.codec = None;
            }
            loop {
                tokio::select! {
                    () = reconnect.notified() => if ACTIVE.load(Ordering::SeqCst) { break },
                    command = commands.recv() => if command.is_none() { return },
                }
            }
            index = 0;
            failures = 0;
            continue;
        }
        let current = endpoints.lock().clone();
        if current.is_empty() {
            // Not signed in (yet): wait for endpoints. Commands meanwhile have nothing to act on.
            log::info!("no endpoints, waiting");
            loop {
                tokio::select! {
                    () = reconnect.notified() => break,
                    command = commands.recv() => if command.is_none() { return },
                }
            }
            index = 0;
            continue;
        }
        let endpoint = current[index % current.len()].clone();
        let result =
            connect_and_play(&config, &endpoint, &inner, &mut commands, &mut playback, &reconnect)
                .await;
        {
            let mut i = inner.lock();
            i.status.connected = false;
            i.status.endpoint = None;
            if let Err(e) = &result {
                i.status.last_error = Some(format!("{}: {e}", endpoint.url));
            }
            // Keep `newest_chunk_ts` and the clock: the UI shows the remaining buffer.
        }
        if result.is_err() {
            // the control connection most likely hangs on the same dead network
            local::network_changed();
        }
        match &result {
            Ok(()) => {
                failures = 0;
                log::info!("connection to {} closed, reconnecting", endpoint.url);
            }
            Err(e) if e.downcast_ref::<NetworkChanged>().is_some() => {
                // Start over with the first endpoint (the one that works on any network), at
                // once: Music Assistant keeps streaming into the dead connection until we are
                // back, and that audio is lost.
                log::info!("network changed, reconnecting from the first endpoint");
                index = 0;
                continue;
            }
            Err(e) => {
                failures = failures.saturating_add(1);
                if failures <= 3 || failures % 30 == 0 {
                    log::warn!("connection to {} failed ({failures}x): {e}", endpoint.url);
                }
                index += 1;
            }
        }
        // Short pause before retrying, longer after many failures in a row (no network). A
        // network change cuts it short and starts over with the first endpoint (right after
        // Wi-Fi is lost, mobile data may not be up yet).
        let pause = Duration::from_secs(u64::from(failures.saturating_sub(5)).clamp(1, 15));
        tokio::select! {
            () = tokio::time::sleep(pause) => {}
            () = reconnect.notified() => {
                log::info!("network changed while reconnecting");
                index = 0;
            }
            never = offline_guard(&inner, &mut commands, &mut playback) => match never {},
        }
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
            volume: Some(DEVICE_VOLUME.load(Ordering::SeqCst)),
            muted: Some(SERVER_MUTED.load(Ordering::SeqCst)),
            static_delay_ms: Some(0),
            required_lead_time_ms: Some(500),
            min_buffer_ms: Some(500),
            supported_commands: Some(vec![PlayerStateCommand::SetStaticDelay]),
        })
        .build()
        .clock(Arc::new(boot_clock::BootClock))
}

/// Open the Sendspin session, authenticating first when going through MA's proxy.
async fn open(config: &Config, endpoint: &Endpoint) -> Result<ProtocolClient, BoxError> {
    let Some(token) = &endpoint.token else {
        return Ok(builder(config).connect(endpoint.url.as_str()).await?);
    };
    let (mut ws, _) = tokio_tungstenite::connect_async(endpoint.url.as_str()).await?;
    // The client id binds the token to this player, for the Mixtape fork's song route and
    // control connection. Unknown before the very first connection made the key.
    let mut auth = serde_json::json!({ "type": "auth", "token": token });
    if let Some(id) = sendspin_id() {
        auth["client_id"] = id.into();
    }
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
    commands: &mut mpsc::UnboundedReceiver<(Command, Instant)>,
    playback: &mut Playback,
    reconnect: &tokio::sync::Notify,
) -> Result<(), BoxError> {
    // Local endpoints fail fast; the remote one may need a moment on mobile data.
    let limit = if endpoint.token.is_some() { 20 } else { 5 };
    log::info!("connecting to {}", endpoint.url);
    let opening = tokio::time::timeout(Duration::from_secs(limit), open(config, endpoint));
    let client = tokio::select! {
        opened = opening => opened.map_err(|_| format!("connect timed out after {limit} s"))??,
        never = offline_guard(inner, commands, playback) => match never {},
    };
    playback.held_until = None;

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
    let watch_clock = conn.clock_sync.clone();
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
        r = receive_audio(&mut session, clock, playback, inner, commands, &controller) => r,
        () = reconnect.notified() => Err(Box::new(NetworkChanged) as BoxError),
        e = watchdog(inner, &watch_clock) => Err(e),
    };
    message_task.abort();
    local::stream_ended();
    // The closing session drops its output; HoldOutput keeps the buffered audio playing.
    session.shutdown().await;
    result
}

/// sendspin-rs runs a clock-sync burst every 4 s and the clock counts as stale 5 s after
/// the last answer. Stale on two checks this far apart means about two bursts went
/// unanswered: the connection is dead even if the socket has not noticed yet.
const STALE_CHECK: Duration = Duration::from_secs(3);

async fn watchdog(inner: &Arc<Mutex<Inner>>, clock: &SharedClock) -> BoxError {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut n: u64 = 0;
    let mut synced_once = false;
    let mut stale_since: Option<Instant> = None;
    let mut sync_log = SyncLog::new();
    loop {
        tick.tick().await;
        n += 1;
        if n % 5 == 0 {
            let s = status();
            log::info!(
                "status: connected={} playing={} lead={:.1}s via {:?}",
                s.connected, s.playing, s.lead_s, s.endpoint
            );
        }
        let streaming = inner.lock().status.codec.is_some();
        sync_log.tick(streaming, clock);
        let stale = clock.lock().is_stale();
        if !stale {
            synced_once = true;
            stale_since = None;
            continue;
        }
        if !synced_once {
            continue;
        }
        let since = *stale_since.get_or_insert_with(Instant::now);
        if since.elapsed() >= STALE_CHECK {
            return "clock sync unanswered, connection dead".into();
        }
    }
}

/// Once a minute while a stream runs, how well the clock follows the server: the round trip
/// (an uneven one shifts the clock by up to half of it) and how far the offset moved. What the
/// output does with it comes from sendspin-rs itself, see the app's log.
struct SyncLog {
    ticks: u32,
    rtt_min: i64,
    rtt_max: i64,
    offset: Option<i64>,
    slept: i64,
}

impl SyncLog {
    const EVERY: u32 = 60;

    fn new() -> Self {
        Self { ticks: 0, rtt_min: i64::MAX, rtt_max: 0, offset: None, slept: boot_clock::slept_micros() }
    }

    /// Called every second.
    fn tick(&mut self, streaming: bool, clock: &SharedClock) {
        if !streaming {
            self.ticks = 0;
            self.rtt_min = i64::MAX;
            self.rtt_max = 0;
            return;
        }
        let (rtt, offset, settled) = {
            let clock = clock.lock();
            let now = clock.clock().now_micros();
            (clock.rtt_micros(), clock.client_to_server_micros(now).map(|s| s - now), clock.is_settled())
        };
        if let Some(rtt) = rtt {
            self.rtt_min = self.rtt_min.min(rtt);
            self.rtt_max = self.rtt_max.max(rtt);
        }
        // The first line at once: a stream that starts off is the interesting case.
        if self.ticks % Self::EVERY == 0 {
            if let Some(offset) = offset {
                let slept = boot_clock::slept_micros();
                log::info!(
                    "sync: rtt {:.1} to {:.1} ms, offset moved {:+.2} ms, settled={settled}, slept {:.1} s since the last line",
                    self.rtt_min.min(self.rtt_max) as f64 / 1e3,
                    self.rtt_max as f64 / 1e3,
                    self.offset.map_or(0, |last| offset - last) as f64 / 1e3,
                    (slept - self.slept) as f64 / 1e6,
                );
                self.offset = Some(offset);
                self.slept = slept;
                self.rtt_min = i64::MAX;
                self.rtt_max = 0;
            }
        }
        self.ticks += 1;
    }
}

fn handle_message(inner: &Arc<Mutex<Inner>>, msg: Message) {
    let mut i = inner.lock();
    match msg {
        Message::ServerState(state) => {
            if let Some(m) = state.metadata {
                if m.title.is_some() && m.title != i.status.title {
                    log::info!(
                        "now: {} – {}",
                        m.title.as_deref().unwrap_or("?"),
                        m.artist.as_deref().unwrap_or("?")
                    );
                }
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
                let playing = matches!(state, PlaybackState::Playing);
                if playing != i.status.playing {
                    log::info!("Music Assistant: {}", if playing { "playing" } else { "stopped" });
                }
                i.status.playing = playing;
            }
        }
        _ => {}
    }
}

async fn run_command(cmd: Command, session: &PlayerSession<HoldOutput>, controller: &Controller) {
    let result = match cmd {
        Command::Play => controller.play().await,
        Command::Pause => controller.pause().await,
        Command::Next => controller.next().await,
        Command::Previous => controller.previous().await,
        // Through the session: the reporter tells Music Assistant, the output hears it too.
        Command::SetVolume(volume) => {
            if let Err(e) = session.update_controls(ControlUpdate {
                volume: Some(volume),
                ..ControlUpdate::default()
            }) {
                log::warn!("volume {volume} not taken: {e}");
            }
            Ok(())
        }
    };
    if let Err(e) = result {
        log::warn!("command {cmd:?} failed: {e}");
    }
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
    core: &Arc<Mutex<Inner>>,
) -> Result<(), BoxError> {
    if let Err(error) = session.release_output() {
        log::warn!("failed to clear the previous audio output: {error}");
    }
    let reusable = !fresh
        && playback.player.as_ref().is_some_and(|p| {
            p.format().sample_rate == format.sample_rate && p.format().channels == format.channels
        });
    if !reusable {
        if let Some(old) = playback.player.take() {
            if fresh {
                // Keep the lost connection's buffer playing until the new audio is due.
                playback.draining = Some(Draining {
                    _player: old,
                    until: None,
                    since: Instant::now(),
                });
            }
        }
        let mut settings = SyncedPlayerConfig::new();
        settings.volume = gain();
        settings.buffer_size = Some(BUFFER_FRAMES.load(Ordering::SeqCst)).filter(|frames| *frames > 0);
        let player = SyncedPlayer::new(format.clone(), Arc::clone(clock), settings)
            .map_err(|e| format!("audio output: {e}"))?;
        let control = player.control();
        let _ = control.set_volume(gain());
        let _ = control.set_mute(SERVER_MUTED.load(Ordering::SeqCst) || LOCAL_MUTED.load(Ordering::SeqCst));
        {
            // The current player and at most one draining the previous connection's buffer.
            let mut controls = CONTROLS.lock();
            controls.push(control);
            let excess = controls.len().saturating_sub(2);
            controls.drain(..excess);
        }
        playback.player = Some(player);
    }
    let control = playback.player.as_ref().expect("player present").control();
    let output = HoldOutput {
        inner: Arc::new(control),
        state: Arc::new(HoldState::default()),
        runtime: tokio::runtime::Handle::current(),
        core: core.clone(),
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
    commands: &mut mpsc::UnboundedReceiver<(Command, Instant)>,
    controller: &Controller,
) -> Result<(), BoxError> {
    let mut decoder: Option<StreamDecoder> = None;
    let mut received: u64 = 0;
    let mut first_stream = true;
    for (cmd, at) in std::mem::take(&mut playback.pending) {
        if at.elapsed() > COMMAND_EXPIRES {
            log::info!("command {cmd:?} dropped: pressed while the connection was down");
        } else {
            run_command(cmd, session, controller).await;
        }
    }
    loop {
        let event = tokio::select! {
            event = session.recv() => event,
            Some((cmd, at)) = commands.recv() => {
                if at.elapsed() > COMMAND_EXPIRES {
                    log::info!("command {cmd:?} dropped: pressed while the connection was down");
                } else {
                    run_command(cmd, session, controller).await;
                }
                continue;
            }
        };
        let Some(event) = event else { break };
        match event {
            PlayerEvent::OutputLost(error) => {
                log::warn!("audio output lost, reopening: {error}");
                drop(playback.player.take());
                if let Some(state) = decoder.as_ref() {
                    install_output(session, state.format(), &clock, playback, true, inner)?;
                }
            }
            PlayerEvent::Start(config) => {
                log::info!("stream start: {config:?}");
                local::stream_started();
                inner.lock().status.codec = Some(format!(
                    "{} {} Hz {} bit",
                    config.codec, config.sample_rate, config.bit_depth
                ));
                let state = StreamDecoder::new(&config).map_err(|e| format!("decoder: {e}"))?;
                install_output(session, state.format(), &clock, playback, first_stream, inner)?;
                if first_stream {
                    let old = status();
                    if playback.draining.is_some() {
                        log::info!("reconnected with {:.1} s of the old buffer left", old.lead_s);
                    }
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
                if let Some(d) = playback.draining.as_mut() {
                    if d.until.is_none() {
                        d.until = clock.lock().server_to_local_instant(work.timestamp());
                        if let Some(t) = d.until {
                            log::info!(
                                "new audio starts in {} ms; old buffer plays until then",
                                t.saturating_duration_since(Instant::now()).as_millis()
                            );
                        }
                    }
                }
                playback.finish_draining();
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
                log::info!("stream cleared (seek, skip or pause)");
                inner.lock().newest_chunk_ts = None;
            }
            PlayerEvent::End => {
                log::info!("stream ended");
                local::stream_ended();
                session.release_output()?;
                drop(playback.player.take());
                playback.draining = None;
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
