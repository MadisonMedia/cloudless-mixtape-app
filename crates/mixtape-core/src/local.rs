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

use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use parking_lot::{Condvar, Mutex};
use serde::Deserialize;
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
/// The buffer setting's default, in minutes.
pub const DEFAULT_BUFFER_MINUTES: u32 = 30;

/// Minutes of music kept ahead in the Vorrat.
static BUFFER_MINUTES: AtomicU32 = AtomicU32::new(DEFAULT_BUFFER_MINUTES);
static STATE: OnceLock<Local> = OnceLock::new();

/// One item of the queue the server may hand out.
#[derive(Debug, Clone, Deserialize)]
struct WindowItem {
    queue_item_id: String,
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

/// A track in the Vorrat: its Opus packets and how loud to play it.
struct Track {
    packets: Vec<Vec<u8>>,
    pre_skip: usize,
    gain: f32,
    duration_s: f64,
}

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
    fetch_failures: u32,
    /// Sendspin stream is playing (in a group, or until the app takes over).
    streaming: bool,
    take_over_sent: Option<String>,
    /// The item being fetched right now.
    fetching: Option<String>,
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
        BUFFER_MINUTES.store(minutes.max(1), Ordering::SeqCst);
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
            streaming: false,
            take_over_sent: None,
            fetching: None,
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
    let minutes = minutes.max(1);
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
            local.cancel_fetch.notify_one();
        }
    }
}

/// The Sendspin stream started (the phone is in a group): local playback ends.
pub(crate) fn stream_started() {
    let Some(local) = state() else { return };
    let mut s = local.shared.lock();
    s.streaming = true;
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

/// The host lets go of playback (Android stopped the service): stop at once.
pub(crate) fn release() {
    let Some(local) = state() else { return };
    let mut s = local.shared.lock();
    if s.mode != Mode::Stopped {
        s.paused_at = current_position(&local.pcm).map(|(item, pos, _)| (item, pos));
    }
    s.mode = Mode::Stopped;
    s.start = None;
    drop(s);
    local.wake_engine.notify_all();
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
        // Music Assistant leads: it answers with play or stop
        return true;
    }
    // offline: act on the Vorrat, report when back
    let position = current_position(&local.pcm);
    match cmd {
        crate::Command::Pause => {
            s.paused_at = position.map(|(item, pos, _)| (item, pos)).or_else(|| s.start.clone());
            s.mode = Mode::Stopped;
            s.start = None;
        }
        crate::Command::Play => {
            if s.mode == Mode::Stopped {
                s.start = s.paused_at.take().or_else(|| s.current_item_id.clone().map(|i| (i, 0.0)));
            }
        }
        crate::Command::Next | crate::Command::Previous => {
            let current = position
                .as_ref()
                .map(|(item, _, _)| item.clone())
                .or_else(|| s.current_item_id.clone());
            let index = current.and_then(|c| s.window.iter().position(|w| w.queue_item_id == c));
            // without a network only what is in the Vorrat can play
            let stored = |i: usize| s.store.contains_key(&s.window[i].queue_item_id);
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
    drop(s);
    local.wake_engine.notify_all();
    true
}

/// Item, position and duration of what the output plays right now.
fn current_position(pcm: &Mutex<Pcm>) -> Option<(String, f64, f64)> {
    let pcm = pcm.lock();
    let played = pcm.played;
    let mark = pcm.marks.iter().rev().find(|m| m.frame <= played)?;
    let pos = mark.start_s + (played - mark.frame) as f64 / f64::from(SAMPLE_RATE);
    Some((mark.item.clone(), pos.min(mark.duration_s.max(pos)), mark.duration_s))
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
        s.http_base = Some(base.to_string());
        s.token = Some(token.to_string());
        s.fetch_failures = 0;
        // tell the server where the app is, so it can continue there
        s.report = s.active;
        *local.outgoing.lock() = Some(tx);
    }
    log::info!("local: control connection via {base}");
    local.wake_fetch.notify_one();
    local.wake_control.notify_one();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            msg = stream.next() => {
                let Some(msg) = msg else { return Ok(()) };
                match msg? {
                    WsMessage::Text(text) => {
                        if let Ok(value) = serde_json::from_str::<Value>(&text) {
                            handle_server_message(local, value);
                        }
                    }
                    WsMessage::Close(_) => return Ok(()),
                    _ => {}
                }
            }
            Some(out) = rx.recv() => sink.send(WsMessage::Text(out.into())).await?,
            _ = tick.tick() => {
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
    let (item, pos) = match current_position(&local.pcm) {
        Some((item, pos, _)) if s.mode != Mode::Stopped => (item, pos),
        _ => s.start.clone().or_else(|| s.paused_at.clone())?,
    };
    s.report = false;
    s.last_report = Some(Instant::now());
    let playing = s.mode != Mode::Stopped;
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
            let item = msg["queue_item_id"].as_str().unwrap_or_default().to_string();
            let mut pos = msg["position_ms"].as_f64().unwrap_or(0.0) / 1000.0;
            s.last_cmd_id = msg["cmd_id"].as_u64().unwrap_or(s.last_cmd_id);
            // the server resumes in whole seconds; continue where the app stopped exactly
            if let Some((paused_item, paused_pos)) = s.paused_at.take() {
                if paused_item == item && (paused_pos - pos).abs() < 2.0 {
                    pos = paused_pos;
                }
            }
            log::info!("local: play {item} from {pos:.1} s");
            s.active = true;
            s.current_item_id = Some(item.clone());
            if !s.store.contains_key(&item) && s.fetching.as_ref().is_some_and(|f| *f != item) {
                local.cancel_fetch.notify_one();
            }
            s.start = Some((item, pos));
            s.report = true;
            s.take_over_sent = None;
        }
        Some("stop") => {
            s.last_cmd_id = msg["cmd_id"].as_u64().unwrap_or(s.last_cmd_id);
            log::info!("local: stop");
            if s.active {
                s.paused_at = current_position(&local.pcm)
                    .map(|(item, pos, _)| (item, pos))
                    .or_else(|| s.start.clone());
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
    loop {
        let job = {
            let mut s = local.shared.lock();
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
            }
            let missing = wanted.into_iter().find(|id| !s.store.contains_key(id));
            match (missing, s.http_base.clone(), s.token.clone()) {
                (Some(id), Some(base), Some(token)) if s.fetch_failures < 5 => Some((id, base, token)),
                _ => None,
            }
        };
        let Some((id, base, token)) = job else {
            tokio::select! {
                () = local.wake_fetch.notified() => {}
                () = tokio::time::sleep(Duration::from_secs(10)) => {
                    local.shared.lock().fetch_failures = 0;
                }
            }
            continue;
        };
        let started = Instant::now();
        local.shared.lock().fetching = Some(id.clone());
        let result = tokio::select! {
            r = fetch_track(&base, &token, &id) => Some(r),
            () = local.cancel_fetch.notified() => None,
        };
        local.shared.lock().fetching = None;
        let Some(result) = result else {
            log::info!("local: fetching {id} given up for a start");
            continue;
        };
        match result {
            Ok(track) => {
                log::info!(
                    "local: fetched {id} ({:.1} min, {} packets) in {:.1} s",
                    track.duration_s / 60.0,
                    track.packets.len(),
                    started.elapsed().as_secs_f64()
                );
                let mut s = local.shared.lock();
                s.fetch_failures = 0;
                s.store.insert(id.clone(), Arc::new(track));
                drop(s);
                local.wake_engine.notify_all();
            }
            Err(e) if e.to_string().contains(" 429 ") => {
                // the server still ends a transfer given up a moment ago
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
            Err(e) => {
                log::warn!("local: fetching {id} failed: {e}");
                local.shared.lock().fetch_failures += 1;
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    }
}

async fn fetch_track(base: &str, token: &str, item: &str) -> Result<Track, BoxError> {
    let url = format!("{base}/mixtape/queue_item?queue_item_id={item}&format=opus");
    let (headers, body) = http_get(&url, token).await?;
    let header = |name: &str| {
        headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    };
    let (packets, pre_skip, samples) = parse_ogg_opus(&body)?;
    let duration_s = header("X-Mixtape-Duration")
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|d| *d > 0.0)
        .unwrap_or(samples as f64 / f64::from(SAMPLE_RATE));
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
    Ok(Track {
        packets,
        pre_skip,
        gain: 10f64.powf(gain_db / 20.0) as f32,
        duration_s,
    })
}

/// Split an Ogg Opus file into its audio packets; returns them, the pre-skip and the
/// number of samples (from the last granule position).
fn parse_ogg_opus(data: &[u8]) -> Result<(Vec<Vec<u8>>, usize, u64), BoxError> {
    let mut packets = Vec::new();
    let mut partial: Vec<u8> = Vec::new();
    let mut pos = 0usize;
    let mut granule = 0u64;
    while pos + 27 <= data.len() {
        if &data[pos..pos + 4] != b"OggS" {
            return Err("not an Ogg stream".into());
        }
        let page_granule = u64::from_le_bytes(data[pos + 6..pos + 14].try_into()?);
        let segments = data[pos + 26] as usize;
        let table_end = pos + 27 + segments;
        if table_end > data.len() {
            break;
        }
        let table = &data[pos + 27..table_end];
        let mut offset = table_end;
        for &lace in table {
            let end = offset + lace as usize;
            if end > data.len() {
                return Err("truncated Ogg page".into());
            }
            partial.extend_from_slice(&data[offset..end]);
            offset = end;
            if lace < 255 {
                packets.push(std::mem::take(&mut partial));
            }
        }
        if page_granule != u64::MAX {
            granule = page_granule;
        }
        pos = offset;
    }
    if packets.len() < 2 || !packets[0].starts_with(b"OpusHead") {
        return Err("not an Opus stream".into());
    }
    let head = &packets[0];
    let pre_skip = head.get(10..12).map_or(0, |b| u16::from_le_bytes([b[0], b[1]]) as usize);
    // OpusHead and OpusTags carry no audio
    let audio = packets.split_off(2);
    Ok((audio, pre_skip, granule.saturating_sub(pre_skip as u64)))
}

/// A minimal HTTP/1.1 GET with a bearer token, over TLS for https.
async fn http_get(url: &str, token: &str) -> Result<(Vec<(String, String)>, Vec<u8>), BoxError> {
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
    let tcp = tokio::time::timeout(Duration::from_secs(20), tokio::net::TcpStream::connect((host, port)))
        .await
        .map_err(|_| "connect timed out")??;
    let response = if tls {
        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let config = rustls::ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
        let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
        let name = rustls::pki_types::ServerName::try_from(host.to_string())?;
        let stream = connector.connect(name, tcp).await?;
        exchange(stream, request).await?
    } else {
        exchange(tcp, request).await?
    };
    let split = response
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or("no HTTP header")?;
    let head = std::str::from_utf8(&response[..split])?;
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or_default();
    let status: u16 = status_line.split(' ').nth(1).unwrap_or("0").parse().unwrap_or(0);
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':').map(|(k, v)| (k.trim().to_string(), v.trim().to_string())))
        .collect();
    if status != 200 {
        return Err(format!("HTTP {status_line}").into());
    }
    let mut body = response[split + 4..].to_vec();
    let chunked = headers
        .iter()
        .any(|(k, v)| k.eq_ignore_ascii_case("transfer-encoding") && v.to_ascii_lowercase().contains("chunked"));
    if chunked {
        body = dechunk(&body)?;
    }
    Ok((headers, body))
}

async fn exchange<S: AsyncRead + AsyncWrite + Unpin>(mut stream: S, request: String) -> Result<Vec<u8>, BoxError> {
    stream.write_all(request.as_bytes()).await?;
    let mut response = Vec::new();
    // a whole track arrives in seconds; a stalled transfer is given up
    tokio::time::timeout(Duration::from_secs(120), stream.read_to_end(&mut response))
        .await
        .map_err(|_| "transfer timed out")?
        .or_else(|e| {
            // servers may close TLS without close_notify after a Connection: close response
            if e.kind() == std::io::ErrorKind::UnexpectedEof && !response.is_empty() {
                Ok(0)
            } else {
                Err(e)
            }
        })?;
    Ok(response)
}

fn dechunk(data: &[u8]) -> Result<Vec<u8>, BoxError> {
    let mut out = Vec::with_capacity(data.len());
    let mut pos = 0;
    loop {
        let line_end = data[pos..]
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or("bad chunk")?
            + pos;
        let size_text = std::str::from_utf8(&data[pos..line_end])?;
        let size = usize::from_str_radix(size_text.split(';').next().unwrap_or("0").trim(), 16)?;
        pos = line_end + 2;
        if size == 0 {
            return Ok(out);
        }
        let end = pos + size;
        if end > data.len() {
            return Err("truncated chunk".into());
        }
        out.extend_from_slice(&data[pos..end]);
        pos = end + 2;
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
        // what to do
        let (mode, start) = {
            let mut s = local.shared.lock();
            (s.mode.clone(), s.start.take())
        };
        if let Some((item, pos)) = start {
            reset_pcm(&local.pcm);
            decoding = None;
            let track = local.shared.lock().store.get(&item).cloned();
            match track {
                Some(track) => {
                    decoding = Some(begin(&item, track, pos, 0, &local.pcm));
                    let mut s = local.shared.lock();
                    s.mode = Mode::Playing;
                    // the sound starts now: the server's clock follows from here
                    s.report = true;
                }
                None => {
                    // wait for the fetcher; keep the start for then
                    {
                        let mut s = local.shared.lock();
                        s.start = Some((item, pos));
                        s.mode = Mode::Waiting;
                    }
                    local.wake_fetch.notify_one();
                    wait(local, Duration::from_millis(300));
                }
            }
            local.wake_control.notify_one();
            continue;
        }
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
        // report track changes as they reach the speaker
        if let Some((item, _, _)) = current_position(&local.pcm) {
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
                s.paused_at = None;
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
            Some(d) if d.next_packet < d.track.packets.len() => decode_some(d, &local.pcm),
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
        while decoding.next_packet < decoding.track.packets.len() {
            let n = packet_samples(&decoding.track.packets[decoding.next_packet]);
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
    while produced.len() < SAMPLE_RATE as usize && d.next_packet < d.track.packets.len() {
        let packet = &d.track.packets[d.next_packet];
        d.next_packet += 1;
        let n = match d.decoder.decode(packet, 5760, &mut out) {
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
}

impl Output {
    fn open(pcm: Arc<Mutex<Pcm>>) -> Result<Self, BoxError> {
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = stop.clone();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<(), String>>();
        std::thread::Builder::new()
            .name("mixtape-local-out".into())
            .spawn(move || {
                let stream = match open_stream(pcm) {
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
        Ok(Self { stop })
    }
}

impl Drop for Output {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

static UNDERRUNS: AtomicU64 = AtomicU64::new(0);

fn open_stream(pcm: Arc<Mutex<Pcm>>) -> Result<cpal::Stream, BoxError> {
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
                |e| log::warn!("local: output error: {e}"),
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
    fn dechunks() {
        assert_eq!(dechunk(b"3\r\nabc\r\n2;x\r\nde\r\n0\r\n\r\n").unwrap(), b"abcde");
    }

    #[test]
    fn packet_sample_counts() {
        // CELT fullband 20 ms, one frame
        assert_eq!(packet_samples(&[31 << 3]), 960);
        // two frames
        assert_eq!(packet_samples(&[(31 << 3) | 1]), 1920);
    }
}
