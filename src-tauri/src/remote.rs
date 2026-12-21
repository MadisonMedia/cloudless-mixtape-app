//! The speakers that play elsewhere in the house, for the phone's media controls (goal 11).
//!
//! One websocket connection to Home Assistant, held while the playback service runs. It follows
//! Mixtape's snapshot (`cloudless_mixtape/subscribe`: which players there are, what they play,
//! for whom) and the states of those media players (cover, volume, groups). From both comes the
//! list of speakers that play or pause, without the phone itself and its group, which the
//! phone's own media session covers. Commands go back as Home Assistant services, like in the
//! card.

use std::collections::HashMap;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use serde_json::{Map, Value, json};
use tokio::sync::{Notify, mpsc};
use tokio_tungstenite::tungstenite::Message as WsMessage;

static ACTIVE: AtomicBool = AtomicBool::new(false);
/// The network changed: the connection may hang on the old one.
static RECONNECT: AtomicBool = AtomicBool::new(false);
static REMOTES: Mutex<String> = Mutex::new(String::new());

struct Handle {
    commands: mpsc::UnboundedSender<Value>,
    wake: Notify,
}

static HANDLE: OnceLock<Handle> = OnceLock::new();

/// Follow the house while the playback service runs (true), or let the connection go (false).
pub fn set_active(active: bool) {
    let handle = HANDLE.get_or_init(|| {
        let (tx, rx) = mpsc::unbounded_channel();
        std::thread::Builder::new()
            .name("mixtape-remote".into())
            .spawn(move || run(rx))
            .expect("spawn remote thread");
        Handle { commands: tx, wake: Notify::new() }
    });
    if ACTIVE.swap(active, Ordering::SeqCst) != active {
        log::info!("remote speakers {}", if active { "followed" } else { "no longer followed" });
        if !active {
            REMOTES.lock().clear();
        }
        handle.wake.notify_one();
    }
}

/// The device's network changed: connect anew at once.
#[cfg_attr(not(target_os = "android"), allow(dead_code))]
pub fn network_changed() {
    if let Some(handle) = HANDLE.get() {
        RECONNECT.store(true, Ordering::SeqCst);
        handle.wake.notify_one();
    }
}

/// The speakers to show, as JSON (array; empty while unknown).
pub fn remotes_json() -> String {
    let remotes = REMOTES.lock();
    if remotes.is_empty() { "[]".into() } else { remotes.clone() }
}

/// `action`: play, pause, next, previous, volume (`value` 0..1).
pub fn command(entity_id: &str, action: &str, value: f64) {
    let (service, data) = match action {
        "play" => ("media_play", json!({})),
        "pause" => ("media_pause", json!({})),
        "next" => ("media_next_track", json!({})),
        "previous" => ("media_previous_track", json!({})),
        "volume" => ("volume_set", json!({ "volume_level": value.clamp(0.0, 1.0) })),
        _ => return,
    };
    let mut data = data;
    data["entity_id"] = json!(entity_id);
    if let Some(handle) = HANDLE.get() {
        let _ = handle.commands.send(json!({
            "type": "call_service",
            "domain": "media_player",
            "service": service,
            "service_data": data,
        }));
    }
}

fn run(mut commands: mpsc::UnboundedReceiver<Value>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("remote runtime");
    runtime.block_on(async move {
        let mut failures = 0u32;
        loop {
            let handle = HANDLE.get().expect("handle set before the thread starts");
            if !ACTIVE.load(Ordering::SeqCst) {
                // Commands meanwhile have nobody to go to.
                while commands.try_recv().is_ok() {}
                handle.wake.notified().await;
                continue;
            }
            match follow(&mut commands, &handle.wake).await {
                Ok(()) => failures = 0,
                Err(e) => {
                    failures = failures.saturating_add(1);
                    if failures <= 3 || failures % 20 == 0 {
                        log::warn!("remote speakers: {e} ({failures}x)");
                    }
                }
            }
            REMOTES.lock().clear();
            let pause = Duration::from_secs(u64::from(failures).clamp(1, 30));
            tokio::select! {
                () = tokio::time::sleep(pause) => {}
                () = handle.wake.notified() => {}
            }
        }
    });
}

#[derive(Default)]
struct House {
    base: String,
    own_entity: Option<String>,
    own_profile: Option<String>,
    players: Vec<Value>,
    states: HashMap<String, (String, Map<String, Value>)>,
}

const ID_OWN: u64 = 1;
const ID_SNAPSHOT: u64 = 2;

/// One connection: until it breaks or the service ends (Ok).
async fn follow(commands: &mut mpsc::UnboundedReceiver<Value>, wake: &Notify) -> Result<(), String> {
    RECONNECT.store(false, Ordering::SeqCst);
    let (base, token) = tokio::task::spawn_blocking(crate::session::access)
        .await
        .map_err(|e| e.to_string())??;
    let url = format!(
        "{}/api/websocket",
        base.replacen("https://", "wss://", 1).replacen("http://", "ws://", 1)
    );
    let (mut ws, _) = tokio::time::timeout(Duration::from_secs(20), tokio_tungstenite::connect_async(url.as_str()))
        .await
        .map_err(|_| "Home Assistant answers not".to_string())?
        .map_err(|e| e.to_string())?;
    receive(&mut ws).await?; // auth_required
    send(&mut ws, json!({ "type": "auth", "access_token": token })).await?;
    if receive(&mut ws).await?["type"] != "auth_ok" {
        return Err("Home Assistant refused the access".into());
    }
    let ask_own = |id: u64| {
        mixtape_core::sendspin_id()
            .map(|own| json!({ "id": id, "type": "cloudless_mixtape/app/player", "sendspin_id": own }))
    };
    // The question for the phone's own player that waits for its answer.
    let mut own_asked = None;
    if let Some(question) = ask_own(ID_OWN) {
        send(&mut ws, question).await?;
        own_asked = Some(ID_OWN);
    }
    send(&mut ws, json!({ "id": ID_SNAPSHOT, "type": "cloudless_mixtape/subscribe" })).await?;
    log::info!("remote speakers: following via {base}");

    let mut house = House { base, ..House::default() };
    let mut next_id = 10u64;
    let mut entities_sub: Option<(u64, Vec<String>)> = None;
    let mut ping = tokio::time::interval(Duration::from_secs(30));
    ping.tick().await;
    // Home Assistant answers every ping: silence this long means a dead connection, which on a
    // network that went away may never fail by itself
    let mut last_message = std::time::Instant::now();
    loop {
        if !ACTIVE.load(Ordering::SeqCst) {
            let _ = ws.close(None).await;
            return Ok(());
        }
        if RECONNECT.swap(false, Ordering::SeqCst) {
            return Ok(());
        }
        tokio::select! {
            message = receive(&mut ws) => {
                let message = message?;
                last_message = std::time::Instant::now();
                let id = message["id"].as_u64();
                match (message["type"].as_str(), id) {
                    (Some("result"), Some(answered)) if own_asked == Some(answered) => {
                        own_asked = None;
                        house.own_entity = message["result"]["entity_id"].as_str().map(str::to_string);
                        if house.own_entity.is_some() {
                            publish(&house);
                        }
                    }
                    (Some("event"), Some(ID_SNAPSHOT)) => {
                        let snapshot = &message["event"];
                        house.players = snapshot["players"].as_array().cloned().unwrap_or_default();
                        house.own_profile = snapshot["profile"]["name"].as_str().map(str::to_string);
                        // Follow the states of exactly the players Mixtape knows.
                        let mut wanted: Vec<String> = house
                            .players
                            .iter()
                            .filter_map(|p| p["entity_id"].as_str().map(str::to_string))
                            .collect();
                        wanted.sort();
                        if entities_sub.as_ref().map(|(_, ids)| ids) != Some(&wanted) {
                            if let Some((old, _)) = entities_sub.take() {
                                next_id += 1;
                                send(&mut ws, json!({ "id": next_id, "type": "unsubscribe_events", "subscription": old })).await?;
                            }
                            if !wanted.is_empty() {
                                next_id += 1;
                                send(&mut ws, json!({ "id": next_id, "type": "subscribe_entities", "entity_ids": wanted })).await?;
                                entities_sub = Some((next_id, wanted));
                            }
                            house.states.clear();
                        }
                        // After a restart Music Assistant knows the phone a little later than
                        // the others; until then the phone would show up as a speaker elsewhere.
                        if house.own_entity.is_none() && own_asked.is_none() {
                            next_id += 1;
                            if let Some(question) = ask_own(next_id) {
                                send(&mut ws, question).await?;
                                own_asked = Some(next_id);
                            }
                        }
                        publish(&house);
                    }
                    (Some("event"), Some(sub)) if entities_sub.as_ref().is_some_and(|(id, _)| *id == sub) => {
                        merge_states(&mut house.states, &message["event"]);
                        publish(&house);
                    }
                    // Home Assistant is up before Mixtape is: without the snapshot this
                    // connection would stay silent for good, so try again on a new one.
                    (Some("result"), Some(ID_SNAPSHOT)) if message["success"] == false => {
                        let _ = ws.close(None).await;
                        return Err(format!("Mixtape does not answer yet: {}", message["error"]["message"]));
                    }
                    (Some("result"), _) if message["success"] == false => {
                        log::warn!("remote speakers: {} failed: {}", id.unwrap_or(0), message["error"]);
                    }
                    _ => {}
                }
            }
            Some(mut command) = commands.recv() => {
                next_id += 1;
                command["id"] = json!(next_id);
                send(&mut ws, command).await?;
            }
            _ = ping.tick() => {
                if last_message.elapsed() > Duration::from_secs(75) {
                    return Err("Home Assistant silent, reconnecting".into());
                }
                next_id += 1;
                send(&mut ws, json!({ "id": next_id, "type": "ping" })).await?;
            }
            () = wake.notified() => {}
        }
    }
}

/// Home Assistant's compressed state events: `a` adds, `c` changes (`+` set, `-` drop), `r` removes.
fn merge_states(states: &mut HashMap<String, (String, Map<String, Value>)>, event: &Value) {
    if let Some(added) = event["a"].as_object() {
        for (id, entry) in added {
            let state = entry["s"].as_str().unwrap_or_default().to_string();
            let attrs = entry["a"].as_object().cloned().unwrap_or_default();
            states.insert(id.clone(), (state, attrs));
        }
    }
    if let Some(changed) = event["c"].as_object() {
        for (id, change) in changed {
            let Some((state, attrs)) = states.get_mut(id) else { continue };
            if let Some(new) = change["+"]["s"].as_str() {
                *state = new.to_string();
            }
            if let Some(set) = change["+"]["a"].as_object() {
                for (key, value) in set {
                    attrs.insert(key.clone(), value.clone());
                }
            }
            if let Some(dropped) = change["-"]["a"].as_array() {
                for key in dropped.iter().filter_map(Value::as_str) {
                    attrs.remove(key);
                }
            }
        }
    }
    if let Some(removed) = event["r"].as_array() {
        for id in removed.iter().filter_map(Value::as_str) {
            states.remove(id);
        }
    }
}

fn publish(house: &House) {
    *REMOTES.lock() = Value::Array(remotes(house)).to_string();
}

/// The speakers to show: playing or paused, a group once (its leader), the phone's own group never.
fn remotes(house: &House) -> Vec<Value> {
    let members_of = |attrs: &Map<String, Value>| -> Vec<String> {
        attrs
            .get("group_members")
            .and_then(Value::as_array)
            .map(|list| list.iter().filter_map(|m| m.as_str().map(str::to_string)).collect())
            .unwrap_or_default()
    };
    let own = house.own_entity.as_deref();
    let name_of = |id: &str| -> String {
        house
            .states
            .get(id)
            .and_then(|(_, attrs)| attrs.get("friendly_name").and_then(Value::as_str))
            .map(str::to_string)
            .or_else(|| {
                house
                    .players
                    .iter()
                    .find(|p| p["entity_id"].as_str() == Some(id))
                    .and_then(|p| p["name"].as_str().map(str::to_string))
            })
            .unwrap_or_else(|| id.to_string())
    };
    let mut out = Vec::new();
    for player in &house.players {
        let Some(id) = player["entity_id"].as_str() else { continue };
        if Some(id) == own {
            continue;
        }
        let Some((state, attrs)) = house.states.get(id) else { continue };
        if state != "playing" && state != "paused" {
            continue;
        }
        let members = members_of(attrs);
        if members.len() > 1 && members[0] != id {
            continue; // a member: its leader stands for the group
        }
        if own.is_some_and(|own| members.iter().any(|m| m == own)) {
            continue; // the phone plays along: its own controls cover the group
        }
        let speaker = if members.len() > 1 {
            members.iter().map(|m| name_of(m)).collect::<Vec<_>>().join(" + ")
        } else {
            name_of(id)
        };
        let song = &player["song"];
        let title = song["title"]
            .as_str()
            .or_else(|| attrs.get("media_title").and_then(Value::as_str))
            .unwrap_or_default();
        let artist = song["artists"]
            .as_array()
            .map(|list| list.iter().filter_map(Value::as_str).collect::<Vec<_>>().join(", "))
            .filter(|s| !s.is_empty())
            .or_else(|| attrs.get("media_artist").and_then(Value::as_str).map(str::to_string))
            .unwrap_or_default();
        let album = song["album"]
            .as_str()
            .or_else(|| attrs.get("media_album_name").and_then(Value::as_str))
            .unwrap_or_default();
        let picture = attrs
            .get("entity_picture")
            .and_then(Value::as_str)
            .map(|p| if p.starts_with('/') { format!("{}{p}", house.base) } else { p.to_string() });
        let profile = player["profile"]["name"].as_str();
        // Whom it plays for, unless it is the own profile.
        let for_whom = profile.filter(|p| Some(*p) != house.own_profile.as_deref());
        out.push(json!({
            "entity_id": id,
            "speaker": speaker,
            "profile": for_whom,
            "playing": state == "playing",
            "title": title,
            "artist": artist,
            "album": album,
            "picture": picture,
            "volume": attrs.get("volume_level").and_then(Value::as_f64),
            "duration": attrs.get("media_duration").and_then(Value::as_f64),
            "position": attrs.get("media_position").and_then(Value::as_f64),
            "position_at": attrs.get("media_position_updated_at").and_then(Value::as_str),
        }));
    }
    out
}

async fn send<S>(ws: &mut S, message: Value) -> Result<(), String>
where
    S: SinkExt<WsMessage> + Unpin,
    S::Error: std::fmt::Display,
{
    ws.send(WsMessage::Text(message.to_string().into()))
        .await
        .map_err(|e| e.to_string())
}

async fn receive<S>(ws: &mut S) -> Result<Value, String>
where
    S: StreamExt<Item = Result<WsMessage, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    loop {
        match ws.next().await {
            Some(Ok(WsMessage::Text(text))) => return serde_json::from_str(&text).map_err(|e| e.to_string()),
            Some(Ok(WsMessage::Close(_))) | None => return Err("Home Assistant closed the connection".into()),
            Some(Ok(_)) => {}
            Some(Err(e)) => return Err(e.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn house() -> House {
        let mut house = House {
            base: "https://ha.example".into(),
            own_entity: Some("media_player.phone".into()),
            own_profile: Some("Matt".into()),
            ..House::default()
        };
        house.players = vec![
            json!({ "entity_id": "media_player.living", "name": "Living", "song": { "title": "Song", "artists": ["A", "B"], "album": "Al" }, "profile": { "name": "Anna" } }),
            json!({ "entity_id": "media_player.kitchen", "name": "Kitchen", "song": null, "profile": { "name": "Matt" } }),
            json!({ "entity_id": "media_player.office", "name": "Office", "song": null, "profile": { "name": "Matt" } }),
            json!({ "entity_id": "media_player.phone", "name": "Phone", "song": null, "profile": { "name": "Matt" } }),
            json!({ "entity_id": "media_player.bath", "name": "Bath", "song": null, "profile": { "name": "Matt" } }),
        ];
        merge_states(
            &mut house.states,
            &json!({ "a": {
                "media_player.living": { "s": "playing", "a": { "friendly_name": "Wohnzimmer", "entity_picture": "/api/x", "group_members": ["media_player.living", "media_player.kitchen"] } },
                "media_player.kitchen": { "s": "playing", "a": { "friendly_name": "Küche", "group_members": ["media_player.living", "media_player.kitchen"] } },
                "media_player.office": { "s": "paused", "a": { "friendly_name": "Büro", "group_members": ["media_player.office", "media_player.phone"] } },
                "media_player.phone": { "s": "playing", "a": {} },
                "media_player.bath": { "s": "idle", "a": {} },
            } }),
        );
        house
    }

    #[test]
    fn a_group_shows_once_and_the_phones_group_never() {
        let list = remotes(&house());
        assert_eq!(list.len(), 1);
        let living = &list[0];
        assert_eq!(living["speaker"], "Wohnzimmer + Küche");
        assert_eq!(living["profile"], "Anna");
        assert_eq!(living["artist"], "A, B");
        assert_eq!(living["picture"], "https://ha.example/api/x");
    }

    #[test]
    fn changes_merge_into_the_states() {
        let mut house = house();
        merge_states(
            &mut house.states,
            &json!({ "c": { "media_player.bath": { "+": { "s": "playing", "a": { "friendly_name": "Bad" } } } } }),
        );
        let list = remotes(&house);
        let bath = list.iter().find(|r| r["entity_id"] == "media_player.bath").expect("bath plays");
        assert_eq!(bath["speaker"], "Bad");
        assert_eq!(bath["profile"], Value::Null); // own profile is not repeated
        merge_states(&mut house.states, &json!({ "r": ["media_player.bath"] }));
        assert!(remotes(&house).iter().all(|r| r["entity_id"] != "media_player.bath"));
    }
}
