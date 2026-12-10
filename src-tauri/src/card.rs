//! The Mixtape card, as Home Assistant serves it, with a copy on the phone.
//!
//! The card belongs to the Mixtape integration: its version always fits Mixtape's commands. So
//! the app takes it from Home Assistant, like a browser does, and keeps a copy for the next start
//! and for times without a connection. The page loads the copy at once through the app's own
//! address scheme (`mixtape://`, on Android `http://mixtape.localhost`) and asks for a newer one
//! in the background. The version is the hash Mixtape puts into the card's address (`?v=`), so the
//! card itself notices when Mixtape has a newer one and offers to reload.
//!
//! Before the first copy, the card that came with the app serves.

use std::borrow::Cow;
use std::path::PathBuf;
use std::sync::OnceLock;

use serde_json::{Value, json};

const CARD_PATH: &str = "/cloudless_mixtape_static/cloudless-mixtape-card.js";
const MAX_BYTES: u64 = 8 * 1024 * 1024;

static DIR: OnceLock<PathBuf> = OnceLock::new();

pub fn set_dir(dir: PathBuf) {
    let _ = std::fs::create_dir_all(&dir);
    let _ = DIR.set(dir);
}

fn dir() -> Option<&'static PathBuf> {
    DIR.get()
}

/// The version of the kept copy, if there is one.
pub fn version() -> Option<String> {
    let dir = dir()?;
    if !dir.join("card.js").exists() {
        return None;
    }
    std::fs::read_to_string(dir.join("version")).ok().map(|v| v.trim().to_string()).filter(|v| !v.is_empty())
}

/// Fetch the card from Home Assistant and keep it if it is another one. Blocking.
pub fn refresh() -> Result<Value, String> {
    let dir = dir().ok_or("no place for the card")?;
    let (base, _) = crate::session::access()?;
    let code = crate::session::http_get(&format!("{base}{CARD_PATH}"), MAX_BYTES)?;
    if code.len() < 1000 {
        return Err("Home Assistant sent no card".into());
    }
    let digest = ring::digest::digest(&ring::digest::SHA256, &code);
    let new: String = digest.as_ref().iter().map(|b| format!("{b:02x}")).collect::<String>()[..10].to_string();
    let old = version();
    if old.as_deref() == Some(new.as_str()) {
        return Ok(json!({ "version": new, "changed": false }));
    }
    // Write beside and swap, so a broken download never replaces a working copy.
    let staged = dir.join("card.js.new");
    std::fs::write(&staged, &code).map_err(|e| e.to_string())?;
    std::fs::rename(&staged, dir.join("card.js")).map_err(|e| e.to_string())?;
    std::fs::write(dir.join("version"), &new).map_err(|e| e.to_string())?;
    log::info!("card {new} from Home Assistant kept (was {})", old.as_deref().unwrap_or("the one in the app"));
    Ok(json!({ "version": new, "changed": true }))
}

/// The app's own address scheme: `/card.js` is the kept card.
pub fn serve(request: &tauri::http::Request<Vec<u8>>) -> tauri::http::Response<Cow<'static, [u8]>> {
    let builder = tauri::http::Response::builder()
        .header("Access-Control-Allow-Origin", "*")
        .header("Cache-Control", "no-store");
    let found = (request.uri().path() == "/card.js")
        .then(|| dir().and_then(|dir| std::fs::read(dir.join("card.js")).ok()))
        .flatten();
    match found {
        Some(code) => builder
            .status(200)
            .header("Content-Type", "text/javascript")
            .body(Cow::Owned(code))
            .expect("response"),
        None => builder.status(404).body(Cow::Borrowed(&b""[..])).expect("response"),
    }
}
