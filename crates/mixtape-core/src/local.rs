//! Local playback: while the phone plays alone, the app plays the queue itself.
//!
//! Music Assistant (the Mixtape fork) keeps leading the queue but sends no stream. It tells
//! the app over a control connection (`/mixtape/control`) which item to play from where, and
//! which items come next (the window). The app keeps those items in RAM (the Vorrat), as
//! many as fill the buffer setting in minutes, plays them gaplessly and reports item,
//! position and playing back. Without a network it keeps playing from the Vorrat and skips
//! within it; the report after reconnecting lets the server continue there.
//!
//! Tracks of streaming services stay in RAM only and are gone when the process ends.
//!
//! What plays while the control connection is down, Music Assistant does not hear about. The
//! app notes those plays (with when listening began) in its data directory and hands them to
//! the server with the next connection, which puts them into the playlog at their time.

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use parking_lot::{Condvar, Mutex};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Notify, mpsc};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

use crate::{Endpoint, LOCAL_MUTED, SERVER_MUTED};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

const SAMPLE_RATE: u32 = 48_000;
const CHANNELS: usize = 2;
/// Decoded audio kept ahead of the playhead.
const DECODE_AHEAD: Duration = Duration::from_secs(2);
/// How often the position is reported while playing (Music Assistant extrapolates between).
const REPORT_EVERY: Duration = Duration::from_secs(15);
/// The app pings the control connection this often; the server answers every ping. (The
/// server's own heartbeat is no help: it pings only while the app is silent.)
const CONTROL_PING: Duration = Duration::from_secs(15);
/// Without any message for this long, the control connection counts as dead.
const CONTROL_SILENCE: Duration = Duration::from_secs(45);
/// Attempts at one item before it counts as not fetchable.
const ITEM_ATTEMPTS: u32 = 4;
/// Offline, the engine waits this long for an item missing in the Vorrat, then skips it.
const OFFLINE_SKIP_AFTER: Duration = Duration::from_secs(10);
/// A command not known to have reached the server when its connection turns out dead is carried out
/// offline, if it is at most this old.
const COMMAND_STILL_MEANT: Duration = Duration::from_secs(50);
/// Packets decoded again, without output, when playback moves to a fresh copy of a track,
/// so the decoder settles on the new copy.
const SETTLE_PACKETS: usize = 4;
/// The buffer setting's default, in minutes.
pub const DEFAULT_BUFFER_MINUTES: u32 = 30;
/// The buffer setting's largest value; the server's window (20 items) limits the Vorrat anyway.
pub const MAX_BUFFER_MINUTES: u32 = 240;

/// Minutes of music kept ahead in the Vorrat.
static BUFFER_MINUTES: AtomicU32 = AtomicU32::new(DEFAULT_BUFFER_MINUTES);
static STATE: OnceLock<Local> = OnceLock::new();

/// One item of the queue the server may hand out.
#[derive(Debug, Clone, Deserialize)]
struct WindowItem {
    queue_item_id: String,
    #[serde(default)]
    uri: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    artist: Option<String>,
    #[serde(default)]
    album: Option<String>,
    #[serde(default)]
    duration: Option<f64>,
    #[serde(default)]
    fetchable: bool,
}

/// A track in the Vorrat: its Opus packets and how loud to play it. It is in the Vorrat as
/// soon as its first packets arrive and grows while the rest loads, so it plays at once.
struct Track {
    packets: Mutex<Vec<Vec<u8>>>,
    pre_skip: usize,
    gain: f32,
    duration_s: f64,
    /// All packets are there.
    complete: AtomicBool,
}

impl Track {
    fn len(&self) -> usize {
        self.packets.lock().len()
    }

    fn packet(&self, index: usize) -> Option<Vec<u8>> {
        self.packets.lock().get(index).cloned()
    }

    /// Samples per channel in a packet, without copying it.
    fn samples_of(&self, index: usize) -> Option<usize> {
        self.packets.lock().get(index).map(|p| packet_samples(p))
    }

    fn is_complete(&self) -> bool {
        self.complete.load(Ordering::SeqCst)
    }
}

/// A play Music Assistant did not hear about, kept until the server has taken it over.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct OfflinePlay {
    id: String,
    queue_item_id: String,
    uri: String,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    artist: Option<String>,
    /// When listening began, UTC seconds.
    played_at: u64,
    seconds_played: u64,
    fully_played: bool,
}

/// The item the speaker plays and how much of it was heard, to note it as a play.
struct Heard {
    item: String,
    uri: Option<String>,
    title: Option<String>,
    artist: Option<String>,
    duration_s: f64,
    started_at: u64,
    last_pos: f64,
    heard_s: f64,
}

const OFFLINE_PLAYS_FILE: &str = "offline_plays.json";
/// Plays are kept at most this many; the oldest go first.
const OFFLINE_PLAYS_KEPT: usize = 2000;
/// Shorter plays are not noted, like Music Assistant's own reports.
const MIN_SECONDS_PLAYED: f64 = 5.0;

/// What the engine plays right now.
#[derive(Debug, Clone, PartialEq)]
enum Mode {
    Stopped,
    Playing,
    /// The current item is not in the Vorrat yet (or the next one, at a track change).
    Waiting,
}

/// A track boundary in the decoded audio: from `frame` on, `item` plays from `start_s`.
struct Mark {
    frame: u64,
    item: String,
    start_s: f64,
    duration_s: f64,
}

/// Audio shared with the output callback.
#[derive(Default)]
struct Pcm {
    samples: VecDeque<f32>,
    /// Frames handed to the output since the last reset.
    played: u64,
    /// Frames queued since the last reset.
    queued: u64,
    marks: VecDeque<Mark>,
    /// The last track's end is queued; once played, playback ends.
    end_queued: bool,
}

struct Shared {
    window: Vec<WindowItem>,
    current_item_id: Option<String>,
    store: HashMap<String, Arc<Track>>,
    /// The phone plays alone (no stream needed); from the server, kept while offline.
    alone: bool,
    /// The server can do local playback, and the control connection is up.
    connected: bool,
    /// Local playback owns the player (the server sent `play`, or the app went on offline).
    active: bool,
    mode: Mode,
    /// Item and position the engine is to start (a new play or skip).
    start: Option<(String, f64)>,
    /// Where the last stop left the item, to resume exactly.
    paused_at: Option<(String, f64)>,
    last_cmd_id: u64,
    /// A state report is due.
    report: bool,
    last_report: Option<Instant>,
    http_base: Option<String>,
    token: Option<String>,
    /// Failed fetches in a row, of any item; many pause fetching for a while.
    fetch_failures: u32,
    fetch_paused_until: Option<Instant>,
    /// Failed fetches per item; at [`ITEM_ATTEMPTS`] the item is left out.
    item_failures: HashMap<String, u32>,
    /// The item the app asked the server to skip, because it cannot be fetched.
    skip_sent: Option<String>,
    /// Since when the engine waits for an item that is not in the Vorrat.
    waiting_since: Option<Instant>,
    /// A command sent to the server and not known to have arrived (no pong, no answer), with when.
    unanswered: Option<(crate::Command, Instant)>,
    /// Sendspin stream is playing (in a group, or until the app takes over).
    streaming: bool,
    /// Local playback had the player last; no stream has started since. What Sendspin says
    /// about playing is then out of date (see [`had_player_last`]).
    had_player: bool,
    take_over_sent: Option<String>,
    /// The item being fetched right now.
    fetching: Option<String>,
    /// Item, playing and command of the last report, to log only changes.
    last_reported: Option<(String, bool, u64)>,
    /// What the speaker plays now, for the plays noted while offline.
    heard: Option<Heard>,
    /// Plays the server has not taken over yet.
    offline_plays: Vec<OfflinePlay>,
    /// The server takes plays from an offline time and plays items as a stream on request.
    server_offline_plays: bool,
    server_play_item: bool,
}

struct Local {
    shared: Mutex<Shared>,
    pcm: Arc<Mutex<Pcm>>,
    wake_engine: Condvar,
    engine_lock: Mutex<()>,
    wake_control: Notify,
    wake_fetch: Notify,
    /// A start needs another item first: the running fetch is given up.
    cancel_fetch: Notify,
    reconnect: Notify,
    outgoing: Mutex<Option<mpsc::UnboundedSender<String>>>,
    data_dir: PathBuf,
}

/// Start local playback support once per process.
pub(crate) fn start(data_dir: PathBuf, endpoints: Arc<Mutex<Vec<Endpoint>>>, runtime: &tokio::runtime::Handle) {
    if STATE.get().is_some() {
        return;
    }
    if let Some(minutes) = std::fs::read_to_string(data_dir.join("buffer_minutes"))
        .ok()
        .and_then(|s| s.trim().parse::<u32>().ok())
    {
        BUFFER_MINUTES.store(minutes.clamp(1, MAX_BUFFER_MINUTES), Ordering::SeqCst);
    }
    let local = Local {
        shared: Mutex::new(Shared {
            window: Vec::new(),
            current_item_id: None,
            store: HashMap::new(),
            alone: false,
            connected: false,
            active: false,
            mode: Mode::Stopped,
            start: None,
            paused_at: None,
            last_cmd_id: 0,
            report: false,
            last_report: None,
            http_base: None,
            token: None,
            fetch_failures: 0,
            fetch_paused_until: None,
            item_failures: HashMap::new(),
            skip_sent: None,
            waiting_since: None,
            unanswered: None,
            streaming: false,
            had_player: false,
            take_over_sent: None,
            fetching: None,
            last_reported: None,
            heard: None,
            offline_plays: load_offline_plays(&data_dir),
            server_offline_plays: false,
            server_play_item: false,
        }),
        pcm: Arc::new(Mutex::new(Pcm::default())),
        wake_engine: Condvar::new(),
        engine_lock: Mutex::new(()),
        wake_control: Notify::new(),
        wake_fetch: Notify::new(),
        cancel_fetch: Notify::new(),
        reconnect: Notify::new(),
        outgoing: Mutex::new(None),
        data_dir,
    };
    if STATE.set(local).is_err() {
        return;
    }
    std::thread::Builder::new()
        .name("mixtape-local".into())
        .spawn(engine)
        .expect("spawn local engine");
    runtime.spawn(control(endpoints));
    runtime.spawn(fetcher());
}

fn state() -> Option<&'static Local> {
    STATE.get()
}

/// The buffer setting in minutes.
pub fn buffer_minutes() -> u32 {
    BUFFER_MINUTES.load(Ordering::SeqCst)
}

/// Change the buffer setting; kept in the data directory.
pub fn set_buffer_minutes(minutes: u32) {
    let minutes = minutes.clamp(1, MAX_BUFFER_MINUTES);
    BUFFER_MINUTES.store(minutes, Ordering::SeqCst);
    if let Some(local) = state() {
        let _ = std::fs::write(local.data_dir.join("buffer_minutes"), minutes.to_string());
        local.wake_fetch.notify_one();
    }
}

/// The network changed: reconnect the control connection at once.
pub(crate) fn network_changed() {
    if let Some(local) = state() {
        local.reconnect.notify_one();
        // a transfer on the old network may hang without noticing
        if local.shared.lock().fetching.is_some() {
            local.cancel_fetch.notify_waiters();
        }
    }
}

/// The Sendspin stream started (the phone is in a group): local playback ends.
pub(crate) fn stream_started() {
    let Some(local) = state() else { return };
    let mut s = local.shared.lock();
    s.streaming = true;
    s.had_player = false;
    if s.active {
        log::info!("local: the stream takes over");
        s.active = false;
        s.mode = Mode::Stopped;
        s.start = None;
        drop(s);
        local.wake_engine.notify_all();
    }
}

/// The Sendspin stream ended.
pub(crate) fn stream_ended() {
    if let Some(local) = state() {
        local.shared.lock().streaming = false;
    }
}

/// Whether local playback was the last to play. When the app takes over from a stream, the
/// server ends the stream but leaves its Sendspin group on "playing". After a pause that
/// would count again: the phone would seem to play on, keep the audio focus, and start by
/// itself (or stay quiet) after another app was heard.
pub(crate) fn had_player_last() -> bool {
    state().is_some_and(|local| local.shared.lock().had_player)
}

/// The host lets go of playback (Android stopped the service): stop at once.
pub(crate) fn release() {
    let Some(local) = state() else { return };
    let mut s = local.shared.lock();
    if s.mode != Mode::Stopped {
        s.paused_at = where_now(&s, &local.pcm);
    }
    s.mode = Mode::Stopped;
    s.start = None;
    // Music Assistant must not count on a phone that no longer plays
    s.report = s.active;
    drop(s);
    local.wake_engine.notify_all();
    local.wake_control.notify_one();
}

/// Local playback as the status shows it: playing, item name, position and duration.
pub(crate) struct LocalStatus {
    pub playing: bool,
    /// The server is reachable: its metadata is current.
    pub connected: bool,
    pub title: Option<String>,
    pub artist: Option<String>,
    pub album: Option<String>,
    pub position_ms: i64,
    pub duration_ms: i64,
    pub stored: usize,
    pub stored_minutes: f64,
}

/// The local state, if local playback owns the player.
pub(crate) fn status() -> Option<LocalStatus> {
    let local = state()?;
    let s = local.shared.lock();
    let stored = s.store.len();
    let stored_minutes = s.store.values().map(|t| t.duration_s).sum::<f64>() / 60.0;
    if !s.active {
        return None;
    }
    let (item, pos, duration) = match current_position(&local.pcm) {
        Some(p) => p,
        None => {
            let (item, pos) = s.start.clone().or_else(|| s.paused_at.clone())?;
            let duration = s.window.iter().find(|w| w.queue_item_id == item).and_then(|w| w.duration);
            (item, pos, duration.unwrap_or(0.0))
        }
    };
    let entry = s.window.iter().find(|w| w.queue_item_id == item);
    Some(LocalStatus {
        playing: s.mode != Mode::Stopped,
        connected: s.connected,
        title: entry.and_then(|w| w.title.clone().or_else(|| w.name.clone())),
        artist: entry.and_then(|w| w.artist.clone()),
        album: entry.and_then(|w| w.album.clone()),
        position_ms: (pos * 1000.0) as i64,
        duration_ms: (duration * 1000.0) as i64,
        stored,
        stored_minutes,
    })
}

/// Handle a command from the phone's controls if local playback owns the player.
pub(crate) fn command(cmd: crate::Command) -> bool {
    let Some(local) = state() else { return false };
    let mut s = local.shared.lock();
    if !s.active {
        return false;
    }
    let name = match cmd {
        crate::Command::Play => "play",
        crate::Command::Pause => "pause",
        crate::Command::Next => "next",
        crate::Command::Previous => "previous",
        crate::Command::SetVolume(_) => return false,
    };
    if s.connected && send(local, json!({"type": "command", "command": name})) {
        // Music Assistant leads: it answers with play or stop. A pause sounds at once, also
        // when the connection is dead and nobody answers.
        if matches!(cmd, crate::Command::Pause) {
            s.paused_at = where_now(&s, &local.pcm);
            s.mode = Mode::Stopped;
            s.start = None;
            drop(s);
            local.wake_engine.notify_all();
        } else {
            s.unanswered = Some((cmd, Instant::now()));
        }
        return true;
    }
    // offline: act on the Vorrat, report when back
    act_offline(&mut s, &local.pcm, cmd);
    drop(s);
    local.wake_engine.notify_all();
    true
}

/// Carry a command out on the Vorrat alone, without the server.
fn act_offline(s: &mut Shared, pcm: &Mutex<Pcm>, cmd: crate::Command) {
    let position = current_position(pcm);
    match cmd {
        crate::Command::Pause => {
            s.paused_at = where_now(s, pcm);
            s.mode = Mode::Stopped;
            s.start = None;
        }
        crate::Command::Play => {
            if s.mode == Mode::Stopped {
                s.start = s.paused_at.take().or_else(|| s.current_item_id.clone().map(|i| (i, 0.0)));
            }
        }
        crate::Command::Next | crate::Command::Previous => {
            let current = s
                .start
                .as_ref()
                .map(|(item, _)| item.clone())
                .or_else(|| position.as_ref().map(|(item, _, _)| item.clone()))
                .or_else(|| s.current_item_id.clone());
            let index = current.and_then(|c| s.window.iter().position(|w| w.queue_item_id == c));
            // without a network only what is in the Vorrat can play
            let stored = |i: usize| s.store.get(&s.window[i].queue_item_id).is_some_and(|t| t.is_complete());
            let target = match (cmd, index) {
                (crate::Command::Next, Some(i)) => (i + 1..s.window.len()).find(|&j| stored(j)),
                (crate::Command::Previous, Some(i)) => {
                    let restart = position.as_ref().is_some_and(|(_, pos, _)| *pos > 5.0) || i == 0;
                    if restart { Some(i) } else { (0..i).rev().find(|&j| stored(j)) }
                }
                _ => None,
            }
            .map(|i| (s.window[i].queue_item_id.clone(), 0.0));
            if let Some(target) = target {
                s.paused_at = None;
                s.start = Some(target);
            }
        }
        crate::Command::SetVolume(_) => {}
    }
    s.report = true;
}

/// Item, position and duration of what the output plays right now.
fn current_position(pcm: &Mutex<Pcm>) -> Option<(String, f64, f64)> {
    let pcm = pcm.lock();
    let played = pcm.played;
    let mark = pcm.marks.iter().rev().find(|m| m.frame <= played)?;
    let pos = mark.start_s + (played - mark.frame) as f64 / f64::from(SAMPLE_RATE);
    let pos = if mark.duration_s > 0.0 { pos.min(mark.duration_s) } else { pos };
    Some((mark.item.clone(), pos, mark.duration_s))
}

/// Item and position the player is at: a start the engine has not taken up yet goes before
/// what the output still plays.
fn where_now(s: &Shared, pcm: &Mutex<Pcm>) -> Option<(String, f64)> {
    s.start
        .clone()
        .or_else(|| current_position(pcm).map(|(item, pos, _)| (item, pos)))
}

fn send(local: &Local, message: Value) -> bool {
    match local.outgoing.lock().as_ref() {
        Some(tx) => tx.send(message.to_string()).is_ok(),
        None => false,
    }
}

// ---------------------------------------------------------------------------------------
// Control connection

/// `wss://host/sendspin` → `https://host`, `ws://host:8095/sendspin` → `http://host:8095`.
fn http_base(endpoint: &str) -> Option<String> {
    let base = endpoint.strip_suffix("/sendspin")?;
    if let Some(rest) = base.strip_prefix("wss://") {
        Some(format!("https://{rest}"))
    } else {
        base.strip_prefix("ws://").map(|rest| format!("http://{rest}"))
    }
}

async fn control(endpoints: Arc<Mutex<Vec<Endpoint>>>) {
    let mut index = 0usize;
    let mut failures = 0u32;
    loop {
        let candidates: Vec<(String, String)> = endpoints
            .lock()
            .iter()
            .filter_map(|e| Some((http_base(&e.url)?, e.token.clone()?)))
            .collect();
        // after the Sendspin connection: its proxy login binds the token to this player
        let sendspin_up = crate::status_connected() && crate::sendspin_id().is_some();
        if candidates.is_empty() || !crate::ACTIVE.load(Ordering::SeqCst) || !sendspin_up {
            tokio::select! {
                () = tokio::time::sleep(Duration::from_secs(1)) => {}
                () = state().unwrap().reconnect.notified() => {}
            }
            continue;
        }
        let (base, token) = candidates[index % candidates.len()].clone();
        let result = run_control(&base, &token).await;
        {
            let local = state().unwrap();
            let mut s = local.shared.lock();
            s.connected = false;
            *local.outgoing.lock() = None;
            // a command sent into a connection that was already dead: carry it out here
            if let Some((cmd, at)) = s.unanswered.take() {
                if s.active && at.elapsed() <= COMMAND_STILL_MEANT {
                    log::info!("local: {cmd:?} not answered, carried out offline");
                    act_offline(&mut s, &local.pcm, cmd);
                    local.wake_engine.notify_all();
                }
            }
            drop(s);
        }
        match result {
            Ok(()) => failures = 0,
            Err(e) => {
                failures = failures.saturating_add(1);
                if failures <= 3 || failures % 30 == 0 {
                    log::warn!("local: control connection via {base} failed ({failures}x): {e}");
                }
                index += 1;
            }
        }
        let pause = Duration::from_secs(u64::from(failures.saturating_sub(3)).clamp(1, 15));
        tokio::select! {
            () = tokio::time::sleep(pause) => {}
            () = state().unwrap().reconnect.notified() => index = 0,
        }
    }
}

async fn run_control(base: &str, token: &str) -> Result<(), BoxError> {
    let local = state().unwrap();
    let ws_url = format!("{}/mixtape/control", base.replacen("http", "ws", 1));
    let mut request = ws_url.as_str().into_client_request()?;
    request
        .headers_mut()
        .insert("Authorization", format!("Bearer {token}").parse()?);
    let (ws, _) = tokio::time::timeout(Duration::from_secs(20), tokio_tungstenite::connect_async(request))
        .await
        .map_err(|_| "connect timed out")??;
    let (mut sink, mut stream) = ws.split();
    let hello = json!({"type": "hello", "protocol": 1, "local": true, "sendspin_id": crate::sendspin_id()});
    sink.send(WsMessage::Text(hello.to_string().into())).await?;
    let first = tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .map_err(|_| "no hello_ok")?
        .ok_or("closed before hello_ok")??;
    let hello: Value = match first {
        WsMessage::Text(text) => serde_json::from_str(&text)?,
        other => return Err(format!("unexpected reply {other:?}").into()),
    };
    if hello["type"] != "hello_ok" {
        return Err(format!("unexpected reply {hello}").into());
    }
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    {
        let mut s = local.shared.lock();
        s.connected = true;
        s.alone = hello["alone"].as_bool().unwrap_or(false);
        s.server_offline_plays = hello["offline_plays"].as_bool() == Some(true);
        s.server_play_item = hello["play_item"].as_bool() == Some(true);
        s.http_base = Some(base.to_string());
        s.token = Some(token.to_string());
        s.fetch_failures = 0;
        s.fetch_paused_until = None;
        s.item_failures.clear();
        // tell the server where the app is, so it can continue there
        s.report = s.active;
        *local.outgoing.lock() = Some(tx);
        // what played offline goes to Music Assistant first
        if s.server_offline_plays && !s.offline_plays.is_empty() {
            log::info!("local: handing over {} plays from an offline time", s.offline_plays.len());
            send(local, json!({"type": "played", "plays": s.offline_plays}));
        }
    }
    log::info!("local: control connection via {base}");
    local.wake_fetch.notify_one();
    local.wake_control.notify_one();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut last_message = Instant::now();
    let mut last_ping = Instant::now();
    // a ping carries when it was sent; its pong proves the server got everything sent before
    let connected_at = Instant::now();
    loop {
        tokio::select! {
            msg = stream.next() => {
                let Some(msg) = msg else { return Ok(()) };
                last_message = Instant::now();
                match msg? {
                    WsMessage::Text(text) => {
                        if let Ok(value) = serde_json::from_str::<Value>(&text) {
                            handle_server_message(local, value);
                        }
                    }
                    WsMessage::Pong(data) => {
                        if let Ok(nanos) = <[u8; 8]>::try_from(data.as_ref()) {
                            let sent = connected_at + Duration::from_nanos(u64::from_be_bytes(nanos));
                            let mut s = local.shared.lock();
                            if s.unanswered.as_ref().is_some_and(|(_, at)| *at <= sent) {
                                // it arrived: Music Assistant decides, nothing to carry out here
                                s.unanswered = None;
                            }
                        }
                    }
                    WsMessage::Close(_) => return Ok(()),
                    _ => {}
                }
            }
            Some(out) = rx.recv() => {
                sink.send(WsMessage::Text(out.into())).await?;
                // a command: the pong soon tells whether it arrived
                while let Ok(out) = rx.try_recv() {
                    sink.send(WsMessage::Text(out.into())).await?;
                }
                last_ping = Instant::now();
                let nanos = connected_at.elapsed().as_nanos() as u64;
                sink.send(WsMessage::Ping(nanos.to_be_bytes().to_vec().into())).await?;
            }
            _ = tick.tick() => {
                // a connection on a network that is gone may never notice by itself
                if last_message.elapsed() > CONTROL_SILENCE {
                    return Err("control connection silent".into());
                }
                if last_ping.elapsed() >= CONTROL_PING {
                    // what waits to go out goes before the ping
                    while let Ok(out) = rx.try_recv() {
                        sink.send(WsMessage::Text(out.into())).await?;
                    }
                    last_ping = Instant::now();
                    let nanos = connected_at.elapsed().as_nanos() as u64;
                    sink.send(WsMessage::Ping(nanos.to_be_bytes().to_vec().into())).await?;
                }
                if let Some(report) = due_report(local) {
                    sink.send(WsMessage::Text(report.to_string().into())).await?;
                }
            }
            () = local.wake_control.notified() => {
                if let Some(report) = due_report(local) {
                    sink.send(WsMessage::Text(report.to_string().into())).await?;
                }
            }
            () = local.reconnect.notified() => return Err("network changed".into()),
        }
    }
}

/// A state report, if one is due (a change, or the periodic one while playing).
fn due_report(local: &Local) -> Option<Value> {
    let mut s = local.shared.lock();
    if !s.active {
        s.report = false;
        return None;
    }
    let periodic = s.mode == Mode::Playing && s.last_report.is_none_or(|t| t.elapsed() >= REPORT_EVERY);
    if !s.report && !periodic {
        return None;
    }
    // a start not yet taken up by the engine goes before what the output still plays
    let (item, pos) = match (s.start.clone(), current_position(&local.pcm)) {
        (Some(start), _) => start,
        (None, Some((item, pos, _))) if s.mode != Mode::Stopped => (item, pos),
        _ => s.paused_at.clone()?,
    };
    s.report = false;
    s.last_report = Some(Instant::now());
    // a start the engine has not taken up yet plays already, as far as the server knows
    let playing = s.mode != Mode::Stopped || s.start.is_some();
    let key = (item.clone(), playing, s.last_cmd_id);
    if s.last_reported.as_ref() != Some(&key) {
        log::info!(
            "local: report {item} at {pos:.1} s, {}, command {}",
            if playing { "playing" } else { "stopped" },
            s.last_cmd_id
        );
        s.last_reported = Some(key);
    }
    Some(json!({
        "type": "state",
        "queue_item_id": item,
        "position_ms": (pos * 1000.0) as i64,
        "state": if playing { "playing" } else { "stopped" },
        "cmd_id": s.last_cmd_id,
    }))
}

fn handle_server_message(local: &Local, msg: Value) {
    let mut s = local.shared.lock();
    match msg["type"].as_str() {
        Some("play") => {
            s.unanswered = None;
            let item = msg["queue_item_id"].as_str().unwrap_or_default().to_string();
            let mut pos = msg["position_ms"].as_f64().unwrap_or(0.0) / 1000.0;
            s.last_cmd_id = msg["cmd_id"].as_u64().unwrap_or(s.last_cmd_id);
            // the server continues where the app plays already: nothing to restart
            let playing_it = s.mode != Mode::Stopped
                && current_position(&local.pcm).is_some_and(|(current, _, _)| current == item);
            if msg["adopt"].as_bool() == Some(true) && playing_it {
                log::info!("local: the server continues with {item} (command {})", s.last_cmd_id);
                s.active = true;
                s.had_player = true;
                s.report = true;
                drop(s);
                local.wake_control.notify_one();
                return;
            }
            // the server resumes in whole seconds; continue where the app stopped exactly
            if let Some((paused_item, paused_pos)) = s.paused_at.take() {
                if paused_item == item && (paused_pos - pos).abs() < 2.0 {
                    pos = paused_pos;
                }
            }
            log::info!("local: play {item} from {pos:.1} s");
            s.active = true;
            s.had_player = true;
            s.current_item_id = Some(item.clone());
            if !s.store.contains_key(&item) && s.fetching.as_ref().is_some_and(|f| *f != item) {
                local.cancel_fetch.notify_waiters();
            }
            s.start = Some((item, pos));
            s.report = true;
            s.take_over_sent = None;
        }
        Some("stop") => {
            s.unanswered = None;
            s.last_cmd_id = msg["cmd_id"].as_u64().unwrap_or(s.last_cmd_id);
            log::info!("local: stop");
            if s.active {
                if let Some(at) = where_now(&s, &local.pcm) {
                    s.paused_at = Some(at);
                }
            }
            s.active = false;
            s.mode = Mode::Stopped;
            s.start = None;
        }
        Some("window") => {
            if let Ok(items) = serde_json::from_value::<Vec<WindowItem>>(msg["items"].clone()) {
                s.window = items;
            }
            let current = msg["current_item_id"].as_str().map(str::to_string);
            let changed = current != s.current_item_id;
            if !s.active || s.current_item_id.is_none() {
                s.current_item_id = current;
            }
            // alone again while the stream plays: take over at a track change, once the
            // new item is in the Vorrat
            if changed && s.streaming && s.alone && !s.active {
                let elapsed = msg["elapsed_ms"].as_i64().unwrap_or(0);
                try_take_over(local, &mut s, elapsed);
            }
            drop(s);
            local.wake_fetch.notify_one();
            local.wake_engine.notify_all();
            return;
        }
        Some("played_ok") => {
            let ids: Vec<&str> =
                msg["ids"].as_array().map(|a| a.iter().filter_map(Value::as_str).collect()).unwrap_or_default();
            let before = s.offline_plays.len();
            s.offline_plays.retain(|p| !ids.contains(&p.id.as_str()));
            log::info!("local: the server took {} plays over", before - s.offline_plays.len());
            save_offline_plays(&local.data_dir, &s.offline_plays);
            return;
        }
        Some("mode") => {
            s.alone = msg["alone"].as_bool().unwrap_or(false);
            log::info!("local: {}", if s.alone { "alone" } else { "in a group" });
            drop(s);
            local.wake_fetch.notify_one();
            return;
        }
        _ => return,
    }
    drop(s);
    local.wake_engine.notify_all();
    local.wake_fetch.notify_one();
    local.wake_control.notify_one();
}

/// Ask the server to end the stream and let the app continue the current item from its file.
fn try_take_over(local: &Local, s: &mut Shared, position: i64) {
    let Some(item) = s.current_item_id.clone() else { return };
    if !s.store.contains_key(&item) || s.take_over_sent.as_deref() == Some(item.as_str()) {
        return;
    }
    let position = position.max(0);
    log::info!("local: taking over {item} at {position} ms");
    s.take_over_sent = Some(item.clone());
    // the server answers with nothing: the queue just continues; play from the file now
    s.active = true;
    s.had_player = true;
    s.start = Some((item.clone(), position as f64 / 1000.0));
    s.report = true;
    send(
        local,
        json!({"type": "command", "command": "take_over", "queue_item_id": item, "position_ms": position}),
    );
}

// ---------------------------------------------------------------------------------------
// Vorrat

/// The items the Vorrat should hold: the current one and the following ones up to the
/// buffer setting, at least the current and the next.
fn wanted(s: &Shared) -> Vec<String> {
    let Some(current) = s.current_item_id.as_ref() else { return Vec::new() };
    let Some(start) = s.window.iter().position(|w| &w.queue_item_id == current) else {
        return Vec::new();
    };
    let limit = f64::from(BUFFER_MINUTES.load(Ordering::SeqCst)) * 60.0;
    let mut ahead = 0.0;
    let mut out = Vec::new();
    for (i, item) in s.window[start..].iter().enumerate() {
        if i >= 2 && ahead >= limit {
            break;
        }
        if item.fetchable {
            out.push(item.queue_item_id.clone());
        }
        if i >= 1 {
            ahead += item.duration.unwrap_or(240.0);
        }
    }
    out
}

async fn fetcher() {
    let local = state().unwrap();
    // "busy" answers in a row: the server still ends a transfer given up a moment ago
    let mut busy = 0u32;
    loop {
        let job = {
            let mut s = local.shared.lock();
            resolve_waiting(local, &mut s);
            // in a group the stream plays: nothing comes twice. Alone with the stream
            // still running, the current and the next item are fetched for the take-over.
            let wanted = if s.alone && s.connected {
                let mut w = wanted(&s);
                if s.streaming && !s.active {
                    w.truncate(2);
                }
                w
            } else {
                Vec::new()
            };
            // RAM only, and only what is still to come
            if s.connected {
                let keep: Vec<String> = s.window.iter().map(|w| w.queue_item_id.clone()).collect();
                s.store.retain(|id, _| keep.contains(id));
                s.item_failures.retain(|id, _| keep.contains(id));
            }
            if s.fetch_paused_until.is_some_and(|t| Instant::now() >= t) {
                s.fetch_paused_until = None;
            }
            let missing = wanted.into_iter().find(|id| {
                !s.store.contains_key(id) && s.item_failures.get(id).copied().unwrap_or(0) < ITEM_ATTEMPTS
            });
            match (missing, s.http_base.clone(), s.token.clone()) {
                (Some(id), Some(base), Some(token)) if s.fetch_paused_until.is_none() => Some((id, base, token)),
                _ => None,
            }
        };
        let Some((id, base, token)) = job else {
            tokio::select! {
                () = local.wake_fetch.notified() => {}
                () = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
            continue;
        };
        let started = Instant::now();
        // listening before the fetch is announced, so no cancel is missed; and only cancels
        // meant for this fetch count (no permit is left for the next one)
        let cancelled = local.cancel_fetch.notified();
        tokio::pin!(cancelled);
        cancelled.as_mut().enable();
        local.shared.lock().fetching = Some(id.clone());
        let mut loaded: Option<Arc<Track>> = None;
        let result = tokio::select! {
            r = fetch_track(local, &base, &token, &id, &mut loaded) => Some(r),
            () = &mut cancelled => None,
        };
        let complete = loaded.as_ref().is_some_and(|t| t.is_complete());
        {
            let mut s = local.shared.lock();
            s.fetching = None;
            if !complete {
                // a part only: it is fetched anew; an engine playing it waits for that
                if let Some(track) = &loaded {
                    if s.store.get(&id).is_some_and(|t| Arc::ptr_eq(t, track)) {
                        s.store.remove(&id);
                    }
                }
            }
        }
        let error = match result {
            None => {
                log::info!("local: fetching {id} given up for a start");
                continue;
            }
            Some(Ok(())) if complete => {
                let track = loaded.expect("complete track");
                log::info!(
                    "local: fetched {id} ({:.1} min, {} packets) in {:.1} s",
                    track.duration_s / 60.0,
                    track.len(),
                    started.elapsed().as_secs_f64()
                );
                busy = 0;
                let mut s = local.shared.lock();
                s.fetch_failures = 0;
                s.item_failures.remove(&id);
                drop(s);
                local.wake_engine.notify_all();
                continue;
            }
            Some(Ok(())) => "incomplete".to_string(),
            Some(Err(e)) => e.to_string(),
        };
        if error.contains(" 429 ") {
            busy = busy.saturating_add(1);
            let wait = (300u64 << busy.min(5)).min(5_000);
            tokio::time::sleep(Duration::from_millis(wait)).await;
            continue;
        }
        log::warn!("local: fetching {id} failed: {error}");
        {
            let mut s = local.shared.lock();
            let attempts = s.item_failures.entry(id.clone()).or_insert(0);
            *attempts += 1;
            if *attempts >= ITEM_ATTEMPTS {
                log::warn!("local: {id} left out after {ITEM_ATTEMPTS} attempts");
            }
            s.fetch_failures += 1;
            if s.fetch_failures >= 5 {
                log::warn!("local: {} fetches failed in a row, pausing", s.fetch_failures);
                s.fetch_failures = 0;
                s.fetch_paused_until = Some(Instant::now() + Duration::from_secs(10));
            }
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

/// The engine waits for an item that does not come. Online, one that cannot be fetched is
/// skipped by the server; offline, the next item in the Vorrat plays after a while.
fn resolve_waiting(local: &Local, s: &mut Shared) {
    if s.mode != Mode::Waiting {
        return;
    }
    let Some((item, _)) = s.start.clone() else { return };
    if s.store.contains_key(&item) {
        return;
    }
    if s.connected {
        if s.skip_sent.as_deref() == Some(item.as_str()) {
            return;
        }
        let fetchable = s.window.iter().find(|w| w.queue_item_id == item).is_none_or(|w| w.fetchable);
        if !fetchable {
            // a radio station or the like: the queue starts it, and the server streams it
            log::info!("local: {item} is no file, the stream plays it");
            s.skip_sent = Some(item.clone());
            let message = if s.server_play_item {
                json!({"type": "command", "command": "play_item", "queue_item_id": item})
            } else {
                // older servers: a take-over at the start lets the queue play it as a stream
                json!({"type": "command", "command": "take_over", "queue_item_id": item, "position_ms": 0})
            };
            send(local, message);
        } else if s.item_failures.get(&item).copied().unwrap_or(0) >= ITEM_ATTEMPTS {
            log::warn!("local: {item} cannot be fetched, asking for the next item");
            s.skip_sent = Some(item);
            send(local, json!({"type": "command", "command": "next"}));
        }
        return;
    }
    if !s.waiting_since.is_some_and(|t| t.elapsed() >= OFFLINE_SKIP_AFTER) {
        return;
    }
    let Some(index) = s.window.iter().position(|w| w.queue_item_id == item) else { return };
    let next = s.window[index + 1..]
        .iter()
        .find(|w| s.store.get(&w.queue_item_id).is_some_and(|t| t.is_complete()))
        .map(|w| w.queue_item_id.clone());
    if let Some(next) = next {
        log::info!("local: offline, {item} is not in the Vorrat: on with {next}");
        s.start = Some((next, 0.0));
        s.waiting_since = None;
        s.report = true;
        local.wake_engine.notify_all();
    }
}

/// Fetch a track into the Vorrat while it arrives. It is added there with its first audio
/// and is complete when this returns Ok.
async fn fetch_track(
    local: &'static Local,
    base: &str,
    token: &str,
    item: &str,
    loaded: &mut Option<Arc<Track>>,
) -> Result<(), BoxError> {
    let url = format!("{base}/mixtape/queue_item?queue_item_id={item}&format=opus");
    let mut gain = 1.0f32;
    let mut duration_s = 0.0f64;
    let mut ogg = OggReader::default();
    let mut pending: Vec<Vec<u8>> = Vec::new();
    let mut since_wake = 0usize;
    http_get(&url, token, &mut |event| {
        match event {
            HttpEvent::Headers(headers) => {
                let header = |name: &str| {
                    headers
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case(name))
                        .map(|(_, v)| v.as_str())
                };
                duration_s = header("X-Mixtape-Duration")
                    .and_then(|v| v.parse::<f64>().ok())
                    .unwrap_or(0.0);
                let normalize = header("X-Mixtape-Normalization") == Some("enabled")
                    && header("X-Mixtape-Source-Normalized") != Some("true");
                let loudness = header("X-Mixtape-Loudness").and_then(|v| v.parse::<f64>().ok());
                let target = header("X-Mixtape-Target-Loudness")
                    .and_then(|v| v.parse::<f64>().ok())
                    .unwrap_or(-17.0);
                let gain_db = match (normalize, loudness) {
                    (true, Some(loudness)) => (target - loudness).clamp(-20.0, 10.0),
                    _ => 0.0,
                };
                gain = 10f64.powf(gain_db / 20.0) as f32;
            }
            HttpEvent::Body(data) => {
                ogg.push(data, &mut pending)?;
                if loaded.is_none() {
                    let Some(pre_skip) = ogg.pre_skip else { return Ok(()) };
                    let track = Arc::new(Track {
                        packets: Mutex::new(Vec::new()),
                        pre_skip,
                        gain,
                        duration_s,
                        complete: AtomicBool::new(false),
                    });
                    local.shared.lock().store.insert(item.to_string(), track.clone());
                    *loaded = Some(track);
                }
                if let Some(track) = loaded.as_ref() {
                    if !pending.is_empty() {
                        since_wake += pending.len();
                        track.packets.lock().append(&mut pending);
                        // about every second of audio, and at once for the first
                        if since_wake >= 50 || track.len() == since_wake {
                            since_wake = 0;
                            local.wake_engine.notify_all();
                        }
                    }
                }
            }
        }
        Ok(())
    })
    .await?;
    let track = loaded.as_ref().ok_or("not an Opus stream")?;
    track.complete.store(true, Ordering::SeqCst);
    local.wake_engine.notify_all();
    Ok(())
}

/// Splits an Ogg Opus stream into its audio packets while it arrives.
#[derive(Default)]
struct OggReader {
    buf: Vec<u8>,
    partial: Vec<u8>,
    /// Packets seen so far, the two headers included.
    packets_seen: usize,
    /// From the OpusHead header, once it is there.
    pre_skip: Option<usize>,
}

impl OggReader {
    /// Take more bytes; complete audio packets go to `out`.
    fn push(&mut self, data: &[u8], out: &mut Vec<Vec<u8>>) -> Result<(), BoxError> {
        self.buf.extend_from_slice(data);
        let mut pos = 0usize;
        loop {
            if pos + 27 > self.buf.len() {
                break;
            }
            if &self.buf[pos..pos + 4] != b"OggS" {
                return Err("not an Ogg stream".into());
            }
            let segments = self.buf[pos + 26] as usize;
            let table_end = pos + 27 + segments;
            if table_end > self.buf.len() {
                break;
            }
            let body: usize = self.buf[pos + 27..table_end].iter().map(|&l| l as usize).sum();
            if table_end + body > self.buf.len() {
                break;
            }
            let mut offset = table_end;
            for i in 0..segments {
                let lace = self.buf[pos + 27 + i] as usize;
                self.partial.extend_from_slice(&self.buf[offset..offset + lace]);
                offset += lace;
                if lace < 255 {
                    let packet = std::mem::take(&mut self.partial);
                    self.packets_seen += 1;
                    match self.packets_seen {
                        1 => {
                            if !packet.starts_with(b"OpusHead") {
                                return Err("not an Opus stream".into());
                            }
                            self.pre_skip = Some(
                                packet.get(10..12).map_or(0, |b| u16::from_le_bytes([b[0], b[1]]) as usize),
                            );
                        }
                        // OpusTags carries no audio
                        2 => {}
                        _ => out.push(packet),
                    }
                }
            }
            pos = offset;
        }
        self.buf.drain(..pos);
        Ok(())
    }
}

enum HttpEvent<'a> {
    Headers(&'a [(String, String)]),
    Body(&'a [u8]),
}

type HttpSink<'a> = dyn FnMut(HttpEvent<'_>) -> Result<(), BoxError> + Send + 'a;

/// A minimal HTTP/1.1 GET with a bearer token, over TLS for https. Hands the headers and
/// then the body to `sink` while it arrives; Ok once the body is complete.
async fn http_get(url: &str, token: &str, sink: &mut HttpSink<'_>) -> Result<(), BoxError> {
    let (tls, rest) = if let Some(rest) = url.strip_prefix("https://") {
        (true, rest)
    } else if let Some(rest) = url.strip_prefix("http://") {
        (false, rest)
    } else {
        return Err("unsupported url".into());
    };
    let (authority, path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, "/"),
    };
    let (host, port) = match authority.rsplit_once(':') {
        Some((h, p)) => (h, p.parse::<u16>()?),
        None => (authority, if tls { 443 } else { 80 }),
    };
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {authority}\r\nAuthorization: Bearer {token}\r\nAccept-Encoding: identity\r\nConnection: close\r\n\r\n"
    );
    let connect = async {
        let tcp = tokio::net::TcpStream::connect((host, port)).await?;
        if !tls {
            return Ok::<_, BoxError>((Some(tcp), None));
        }
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let config = rustls::ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
        let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
        let name = rustls::pki_types::ServerName::try_from(host.to_string())?;
        Ok((None, Some(connector.connect(name, tcp).await?)))
    };
    // DNS, TCP and the TLS handshake together: a dead network can stall any of them
    let (plain, secure) = tokio::time::timeout(Duration::from_secs(20), connect)
        .await
        .map_err(|_| "connect timed out")??;
    match (plain, secure) {
        (_, Some(stream)) => exchange(stream, request, sink).await,
        (Some(stream), None) => exchange(stream, request, sink).await,
        (None, None) => Err("no connection".into()),
    }
}

/// Without data for this long, a transfer counts as stalled.
const READ_TIMEOUT: Duration = Duration::from_secs(20);

async fn exchange<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    request: String,
    sink: &mut HttpSink<'_>,
) -> Result<(), BoxError> {
    stream.write_all(request.as_bytes()).await?;
    let mut head: Vec<u8> = Vec::new();
    let mut body: Option<Body> = None;
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = match tokio::time::timeout(READ_TIMEOUT, stream.read(&mut buf))
            .await
            .map_err(|_| "transfer stalled")?
        {
            Ok(n) => n,
            // servers may close TLS without close_notify after a Connection: close response
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => 0,
            Err(e) => return Err(e.into()),
        };
        if n == 0 {
            return match body {
                Some(Body::Raw { .. }) => Ok(()),
                Some(Body::Chunked(_)) => Err("transfer ended early".into()),
                None => Err("no HTTP header".into()),
            };
        }
        let data = &buf[..n];
        if body.is_none() {
            head.extend_from_slice(data);
            let Some(split) = head.windows(4).position(|w| w == b"\r\n\r\n") else {
                if head.len() > 64 * 1024 {
                    return Err("HTTP header too long".into());
                }
                continue;
            };
            let text = std::str::from_utf8(&head[..split])?;
            let mut lines = text.split("\r\n");
            let status_line = lines.next().unwrap_or_default().to_string();
            let status: u16 = status_line.split(' ').nth(1).unwrap_or("0").parse().unwrap_or(0);
            let headers: Vec<(String, String)> = lines
                .filter_map(|l| l.split_once(':').map(|(k, v)| (k.trim().to_string(), v.trim().to_string())))
                .collect();
            if status != 200 {
                return Err(format!("HTTP {status_line}").into());
            }
            let chunked = headers.iter().any(|(k, v)| {
                k.eq_ignore_ascii_case("transfer-encoding") && v.to_ascii_lowercase().contains("chunked")
            });
            sink(HttpEvent::Headers(&headers))?;
            body = Some(if chunked { Body::Chunked(Dechunker::default()) } else { Body::Raw });
            let rest = head[split + 4..].to_vec();
            head.clear();
            if feed(body.as_mut().unwrap(), &rest, sink)? {
                return Ok(());
            }
            continue;
        }
        if feed(body.as_mut().unwrap(), data, sink)? {
            return Ok(());
        }
    }
}

enum Body {
    Raw,
    Chunked(Dechunker),
}

/// Pass body bytes on; returns whether the body is complete.
fn feed(body: &mut Body, data: &[u8], sink: &mut HttpSink<'_>) -> Result<bool, BoxError> {
    match body {
        Body::Raw => {
            if !data.is_empty() {
                sink(HttpEvent::Body(data))?;
            }
            Ok(false)
        }
        Body::Chunked(d) => {
            let mut out = Vec::new();
            let done = d.push(data, &mut out)?;
            if !out.is_empty() {
                sink(HttpEvent::Body(&out))?;
            }
            Ok(done)
        }
    }
}

/// Decodes HTTP chunked transfer encoding while it arrives.
#[derive(Default)]
struct Dechunker {
    line: Vec<u8>,
    /// Data bytes left in the current chunk, then its CRLF.
    remaining: usize,
    crlf: usize,
    done: bool,
}

impl Dechunker {
    /// Take more bytes; the data goes to `out`. Returns whether the last chunk was seen.
    fn push(&mut self, mut data: &[u8], out: &mut Vec<u8>) -> Result<bool, BoxError> {
        while !data.is_empty() && !self.done {
            if self.remaining > 0 {
                let n = self.remaining.min(data.len());
                out.extend_from_slice(&data[..n]);
                self.remaining -= n;
                data = &data[n..];
                if self.remaining == 0 {
                    self.crlf = 2;
                }
                continue;
            }
            if self.crlf > 0 {
                self.crlf -= 1;
                data = &data[1..];
                continue;
            }
            // the size line
            let byte = data[0];
            data = &data[1..];
            if byte != b'\n' {
                self.line.push(byte);
                if self.line.len() > 1024 {
                    return Err("bad chunk".into());
                }
                continue;
            }
            let text = std::str::from_utf8(&self.line)?.trim_end_matches('\r').to_string();
            self.line.clear();
            let size = usize::from_str_radix(text.split(';').next().unwrap_or("").trim(), 16)
                .map_err(|_| "bad chunk")?;
            if size == 0 {
                self.done = true;
            } else {
                self.remaining = size;
            }
        }
        Ok(self.done)
    }
}

// ---------------------------------------------------------------------------------------
// Engine

/// Decoding position within the Vorrat.
struct Decoding {
    item: String,
    track: Arc<Track>,
    decoder: opus_rs::OpusDecoder,
    next_packet: usize,
    /// Samples (per channel) still to drop: the pre-skip and up to the start position.
    skip: usize,
}

fn engine() {
    let local = state().unwrap();
    let mut output: Option<Output> = None;
    let mut decoding: Option<Decoding> = None;
    let mut last_item: Option<String> = None;
    loop {
        // what to do. A start is taken up under the lock, so a stop or another start that
        // arrives meanwhile is never overwritten.
        let mode = {
            let mut s = local.shared.lock();
            match s.start.take() {
                Some((item, pos)) => {
                    reset_pcm(&local.pcm);
                    let track = s.store.get(&item).cloned();
                    match track {
                        Some(track) => {
                            decoding = Some(begin(&item, track, pos, 0, &local.pcm));
                            s.mode = Mode::Playing;
                            s.waiting_since = None;
                            // the sound starts now: the server's clock follows from here
                            s.report = true;
                            drop(s);
                        }
                        None => {
                            // wait for the fetcher; keep the start for then
                            decoding = None;
                            s.start = Some((item, pos));
                            s.mode = Mode::Waiting;
                            s.waiting_since.get_or_insert_with(Instant::now);
                            drop(s);
                            local.wake_fetch.notify_one();
                            wait(local, Duration::from_millis(300));
                        }
                    }
                    local.wake_control.notify_one();
                    continue;
                }
                None => {
                    if s.mode == Mode::Stopped {
                        s.waiting_since = None;
                    }
                    s.mode.clone()
                }
            }
        };
        if mode == Mode::Stopped {
            if output.take().is_some() {
                log::info!("local: output closed");
            }
            reset_pcm(&local.pcm);
            decoding = None;
            last_item = None;
            wait(local, Duration::from_secs(1));
            continue;
        }
        if mode == Mode::Waiting {
            wait(local, Duration::from_millis(300));
            continue;
        }
        // playing
        if output.as_ref().is_some_and(Output::is_lost) {
            // e.g. headphones that came or went: go on through the device used now
            log::warn!("local: output lost, reopening");
            output = None;
        }
        if output.is_none() {
            match Output::open(local.pcm.clone()) {
                Ok(o) => output = Some(o),
                Err(e) => {
                    log::warn!("local: no audio output: {e}");
                    wait(local, Duration::from_secs(1));
                    continue;
                }
            }
        }
        // marks of tracks played out are no longer needed
        {
            let mut pcm = local.pcm.lock();
            let played = pcm.played;
            while pcm.marks.len() > 1 && pcm.marks[1].frame <= played {
                pcm.marks.pop_front();
            }
        }
        // report track changes as they reach the speaker
        if let Some((item, pos, _)) = current_position(&local.pcm) {
            note_heard(local, &item, pos);
            if last_item.as_deref() != Some(item.as_str()) {
                if last_item.is_some() {
                    log::info!("local: now {item}");
                }
                last_item = Some(item.clone());
                let mut s = local.shared.lock();
                s.current_item_id = Some(item);
                s.report = true;
                drop(s);
                local.wake_control.notify_one();
                local.wake_fetch.notify_one();
            }
        }
        // the end of the queue played out
        {
            let pcm = local.pcm.lock();
            if pcm.end_queued && pcm.samples.is_empty() {
                drop(pcm);
                log::info!("local: end of the queue");
                let mut s = local.shared.lock();
                if let Some(done) = s.heard.take() {
                    finish_heard(local, &mut s, done);
                }
                // the report tells Music Assistant the queue has played out
                s.paused_at = current_position(&local.pcm).map(|(item, pos, _)| (item, pos));
                s.mode = Mode::Stopped;
                s.report = true;
                drop(s);
                local.wake_control.notify_one();
                continue;
            }
        }
        let queued_s = local.pcm.lock().samples.len() as f64 / (CHANNELS as f64 * f64::from(SAMPLE_RATE));
        if queued_s >= DECODE_AHEAD.as_secs_f64() || decoding.is_none() && local.pcm.lock().end_queued {
            wait(local, Duration::from_millis(100));
            continue;
        }
        match decoding.as_mut() {
            Some(d) if d.next_packet < d.track.len() => decode_some(d, &local.pcm),
            Some(d) if !d.track.is_complete() => {
                // still loading: play on as it comes. A transfer that broke off is
                // fetched anew; continue in the new copy at the same packet.
                let fresh = local.shared.lock().store.get(&d.item).cloned();
                if let Some(fresh) = fresh {
                    if !Arc::ptr_eq(&fresh, &d.track) {
                        // The new copy may be encoded a little differently: a fresh decoder
                        // decodes the last packets again without output and goes on from there.
                        let back = SETTLE_PACKETS.min(d.next_packet);
                        let again: usize = (d.next_packet - back..d.next_packet)
                            .map(|i| fresh.samples_of(i).or_else(|| d.track.samples_of(i)).unwrap_or(0))
                            .sum();
                        d.next_packet -= back;
                        d.skip += again;
                        d.decoder = opus_rs::OpusDecoder::new(SAMPLE_RATE as i32, CHANNELS).expect("opus decoder");
                        d.track = fresh;
                    }
                }
                wait(local, Duration::from_millis(50));
            }
            Some(d) => {
                // the track ends: continue with the next item, gaplessly
                let next = {
                    let s = local.shared.lock();
                    let index = s.window.iter().position(|w| w.queue_item_id == d.item);
                    match index.and_then(|i| s.window.get(i + 1)) {
                        Some(w) => Some((w.queue_item_id.clone(), s.store.get(&w.queue_item_id).cloned())),
                        None => None,
                    }
                };
                match next {
                    Some((item, Some(track))) => {
                        let frame = local.pcm.lock().queued;
                        decoding = Some(begin(&item, track, 0.0, frame, &local.pcm));
                    }
                    Some((_item, None)) => {
                        // not in the Vorrat (yet): play out what is queued, then wait
                        if local.pcm.lock().samples.is_empty() {
                            let mut s = local.shared.lock();
                            if let Some(item) = next_item_after(&s, &d.item) {
                                s.start = Some((item, 0.0));
                            }
                            drop(s);
                            decoding = None;
                        } else {
                            wait(local, Duration::from_millis(200));
                        }
                    }
                    None => {
                        local.pcm.lock().end_queued = true;
                        decoding = None;
                    }
                }
            }
            None => wait(local, Duration::from_millis(100)),
        }
    }
}

/// Follow what the speaker plays. When another item begins, the one before ends as a play;
/// it is noted if the server did not hear about it (no control connection).
fn note_heard(local: &Local, item: &str, pos: f64) {
    let mut s = local.shared.lock();
    if let Some(heard) = s.heard.as_mut().filter(|h| h.item == item) {
        // steady progress counts; a seek does not
        let step = pos - heard.last_pos;
        if step > 0.0 && step < 2.0 {
            heard.heard_s += step;
        }
        heard.last_pos = pos;
        return;
    }
    let info = s.window.iter().find(|w| w.queue_item_id == item);
    let next = Heard {
        item: item.to_string(),
        uri: info.and_then(|w| w.uri.clone()),
        title: info.and_then(|w| w.title.clone().or_else(|| w.name.clone())),
        artist: info.and_then(|w| w.artist.clone()),
        duration_s: info.and_then(|w| w.duration).unwrap_or(0.0),
        started_at: unix_now(),
        last_pos: pos,
        heard_s: 0.0,
    };
    if let Some(done) = s.heard.replace(next) {
        finish_heard(local, &mut s, done);
    }
}

/// A play ended: keep it if Music Assistant did not follow it.
fn finish_heard(local: &Local, s: &mut Shared, done: Heard) {
    if s.connected || done.heard_s < MIN_SECONDS_PLAYED {
        return;
    }
    let Some(uri) = done.uri else { return };
    // like Music Assistant: 90 % heard, or played to its end
    let fully_played = done.duration_s > 0.0
        && (done.heard_s >= 0.9 * done.duration_s || done.last_pos >= done.duration_s - 10.0);
    log::info!("local: offline play of {} noted ({:.0} s)", done.item, done.heard_s);
    s.offline_plays.push(OfflinePlay {
        id: format!("{}-{}", done.started_at, done.item),
        queue_item_id: done.item,
        uri,
        title: done.title,
        artist: done.artist,
        played_at: done.started_at,
        seconds_played: done.heard_s as u64,
        fully_played,
    });
    let excess = s.offline_plays.len().saturating_sub(OFFLINE_PLAYS_KEPT);
    s.offline_plays.drain(..excess);
    save_offline_plays(&local.data_dir, &s.offline_plays);
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default()
}

fn load_offline_plays(data_dir: &std::path::Path) -> Vec<OfflinePlay> {
    std::fs::read_to_string(data_dir.join(OFFLINE_PLAYS_FILE))
        .ok()
        .and_then(|text| serde_json::from_str(&text).ok())
        .unwrap_or_default()
}

/// Written beside and swapped, so a broken write never loses the plays kept before.
fn save_offline_plays(data_dir: &std::path::Path, plays: &[OfflinePlay]) {
    let path = data_dir.join(OFFLINE_PLAYS_FILE);
    let staged = data_dir.join(format!("{OFFLINE_PLAYS_FILE}.new"));
    let result = serde_json::to_vec(plays)
        .map_err(std::io::Error::other)
        .and_then(|bytes| std::fs::write(&staged, bytes))
        .and_then(|()| std::fs::rename(&staged, &path));
    if let Err(e) = result {
        log::warn!("local: offline plays not kept: {e}");
    }
}

fn next_item_after(s: &Shared, item: &str) -> Option<String> {
    let index = s.window.iter().position(|w| w.queue_item_id == item)?;
    s.window.get(index + 1).map(|w| w.queue_item_id.clone())
}

fn wait(local: &Local, timeout: Duration) {
    let mut guard = local.engine_lock.lock();
    local.wake_engine.wait_for(&mut guard, timeout);
}

fn reset_pcm(pcm: &Mutex<Pcm>) {
    let mut pcm = pcm.lock();
    pcm.samples.clear();
    pcm.played = 0;
    pcm.queued = 0;
    pcm.marks.clear();
    pcm.end_queued = false;
}

fn begin(item: &str, track: Arc<Track>, pos: f64, frame: u64, pcm: &Mutex<Pcm>) -> Decoding {
    let start = (pos.max(0.0) * f64::from(SAMPLE_RATE)) as usize;
    pcm.lock().marks.push_back(Mark {
        frame,
        item: item.to_string(),
        start_s: pos.max(0.0),
        duration_s: track.duration_s,
    });
    let mut decoding = Decoding {
        item: item.to_string(),
        decoder: opus_rs::OpusDecoder::new(SAMPLE_RATE as i32, CHANNELS).expect("opus decoder"),
        next_packet: 0,
        skip: track.pre_skip + start,
        track,
    };
    // skip whole packets well before the start without decoding them; the decoder
    // settles on the last few before it
    if start > 0 {
        let mut samples = 0usize;
        let target = decoding.skip.saturating_sub(SAMPLE_RATE as usize / 4);
        while let Some(n) = decoding.track.samples_of(decoding.next_packet) {
            if samples + n > target {
                break;
            }
            samples += n;
            decoding.next_packet += 1;
        }
        decoding.skip -= samples;
    }
    decoding
}

/// Samples per channel in an Opus packet at 48 kHz, from its TOC byte.
fn packet_samples(packet: &[u8]) -> usize {
    let Some(&toc) = packet.first() else { return 0 };
    let config = (toc >> 3) as usize;
    let frame = match config {
        0..=11 => [480, 960, 1920, 2880][config & 3],
        12..=15 => [480, 960][config & 1],
        _ => [120, 240, 480, 960][config & 3],
    };
    let frames = match toc & 3 {
        0 => 1,
        1 | 2 => 2,
        _ => packet.get(1).map_or(1, |b| (b & 0x3f) as usize),
    };
    frame * frames
}

/// Decode about half a second into the output queue.
fn decode_some(d: &mut Decoding, pcm: &Mutex<Pcm>) {
    let mut out = vec![0f32; 5760 * CHANNELS];
    let mut produced: Vec<f32> = Vec::with_capacity(SAMPLE_RATE as usize);
    while produced.len() < SAMPLE_RATE as usize {
        let Some(packet) = d.track.packet(d.next_packet) else { break };
        d.next_packet += 1;
        let n = match d.decoder.decode(&packet, 5760, &mut out) {
            Ok(n) => n,
            Err(e) => {
                log::warn!("local: opus decode: {e}");
                continue;
            }
        };
        let mut frames = &out[..n * CHANNELS];
        if d.skip > 0 {
            let drop_frames = d.skip.min(n);
            d.skip -= drop_frames;
            frames = &frames[drop_frames * CHANNELS..];
        }
        produced.extend(frames.iter().map(|s| (s * d.track.gain).clamp(-1.0, 1.0)));
    }
    let mut pcm = pcm.lock();
    pcm.queued += (produced.len() / CHANNELS) as u64;
    pcm.samples.extend(produced);
}

/// The audio output; the stream lives on its own thread (it is not `Send` everywhere).
struct Output {
    stop: Arc<AtomicBool>,
    /// The stream broke off and stays silent; a new one is needed.
    lost: Arc<AtomicBool>,
}

impl Output {
    fn open(pcm: Arc<Mutex<Pcm>>) -> Result<Self, BoxError> {
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = stop.clone();
        let lost = Arc::new(AtomicBool::new(false));
        let thread_lost = lost.clone();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<(), String>>();
        std::thread::Builder::new()
            .name("mixtape-local-out".into())
            .spawn(move || {
                let stream = match open_stream(pcm, thread_lost) {
                    Ok(s) => {
                        let _ = ready_tx.send(Ok(()));
                        s
                    }
                    Err(e) => {
                        let _ = ready_tx.send(Err(e.to_string()));
                        return;
                    }
                };
                while !thread_stop.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(50));
                }
                drop(stream);
            })?;
        ready_rx
            .recv_timeout(Duration::from_secs(5))
            .map_err(|_| "audio output did not start")??;
        log::info!("local: output open");
        Ok(Self { stop, lost })
    }

    fn is_lost(&self) -> bool {
        self.lost.load(Ordering::SeqCst)
    }
}

impl Drop for Output {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

static UNDERRUNS: AtomicU64 = AtomicU64::new(0);

fn open_stream(pcm: Arc<Mutex<Pcm>>, lost: Arc<AtomicBool>) -> Result<cpal::Stream, BoxError> {
    use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
    use cpal::{Sample, SampleFormat};

    let device = cpal::default_host()
        .default_output_device()
        .ok_or("no output device")?;
    let supported = device.default_output_config()?;
    let mut config = supported.config();
    config.channels = CHANNELS as u16;
    config.sample_rate = cpal::SampleRate::from(SAMPLE_RATE);

    macro_rules! build {
        ($sample:ty) => {{
            let pcm = pcm.clone();
            let lost = lost.clone();
            device.build_output_stream(
                config,
                move |data: &mut [$sample], _: &cpal::OutputCallbackInfo| {
                    let muted = SERVER_MUTED.load(Ordering::Relaxed) || LOCAL_MUTED.load(Ordering::Relaxed);
                    let mut pcm = pcm.lock();
                    let available = pcm.samples.len().min(data.len());
                    for (i, dst) in data.iter_mut().enumerate() {
                        let sample = if i < available {
                            pcm.samples.pop_front().unwrap_or(0.0)
                        } else {
                            0.0
                        };
                        *dst = <$sample>::from_sample(if muted { 0.0 } else { sample });
                    }
                    if available < data.len() && !pcm.end_queued {
                        UNDERRUNS.fetch_add(1, Ordering::Relaxed);
                    }
                    pcm.played += (available / CHANNELS) as u64;
                },
                move |e| {
                    use cpal::ErrorKind::{DeviceChanged, RealtimeDenied, Xrun};
                    // after these the stream plays on
                    if !matches!(e.kind(), DeviceChanged | RealtimeDenied | Xrun) {
                        log::warn!("local: output error: {e}");
                        lost.store(true, Ordering::SeqCst);
                    }
                },
                None,
            )?
        }};
    }
    let stream = match supported.sample_format() {
        SampleFormat::F32 => build!(f32),
        SampleFormat::I16 => build!(i16),
        SampleFormat::I32 => build!(i32),
        SampleFormat::U16 => build!(u16),
        other => return Err(format!("unsupported sample format {other:?}").into()),
    };
    stream.play()?;
    Ok(stream)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn http_base_from_endpoint() {
        assert_eq!(http_base("wss://music.example/sendspin").as_deref(), Some("https://music.example"));
        assert_eq!(http_base("ws://10.0.0.2:8095/sendspin").as_deref(), Some("http://10.0.0.2:8095"));
        assert_eq!(http_base("ws://10.0.0.2:8927/other"), None);
    }

    #[test]
    fn dechunks_in_pieces() {
        let data = b"3\r\nabc\r\n2;x\r\nde\r\n0\r\n\r\n";
        for split in 0..data.len() {
            let mut d = Dechunker::default();
            let mut out = Vec::new();
            let first = d.push(&data[..split], &mut out).unwrap();
            let done = first || d.push(&data[split..], &mut out).unwrap();
            assert!(done);
            assert_eq!(out, b"abcde");
        }
    }

    #[test]
    fn ogg_in_pieces() {
        // an Ogg page with OpusHead, one with OpusTags, one with two audio packets
        fn page(packets: &[&[u8]]) -> Vec<u8> {
            let mut table = Vec::new();
            for p in packets {
                let mut n = p.len();
                while n >= 255 {
                    table.push(255u8);
                    n -= 255;
                }
                table.push(n as u8);
            }
            let mut out = b"OggS".to_vec();
            out.extend_from_slice(&[0u8; 22]);
            out.push(table.len() as u8);
            out.extend_from_slice(&table);
            for p in packets {
                out.extend_from_slice(p);
            }
            out
        }
        let mut head = b"OpusHead".to_vec();
        head.extend_from_slice(&[1, 2, 0x38, 0x01, 0, 0, 0, 0, 0, 0, 0]);
        let long = vec![7u8; 300];
        let mut data = page(&[&head]);
        data.extend(page(&[b"OpusTags"]));
        data.extend(page(&[&[1, 2, 3], &long]));
        for split in 0..data.len() {
            let mut r = OggReader::default();
            let mut out = Vec::new();
            r.push(&data[..split], &mut out).unwrap();
            r.push(&data[split..], &mut out).unwrap();
            assert_eq!(r.pre_skip, Some(312));
            assert_eq!(out, vec![vec![1, 2, 3], long.clone()]);
        }
    }

    #[test]
    fn packet_sample_counts() {
        // CELT fullband 20 ms, one frame
        assert_eq!(packet_samples(&[31 << 3]), 960);
        // two frames
        assert_eq!(packet_samples(&[(31 << 3) | 1]), 1920);
    }
}
