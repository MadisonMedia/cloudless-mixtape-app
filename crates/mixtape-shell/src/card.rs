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

use std::path::PathBuf;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::{Value, json};

const CARD_PATH: &str = "/cloudless_mixtape_static/cloudless-mixtape-card.js";
/// The card for old web engines (the television's Chrome 68). It starts with a comment naming
/// the version of the card it was built with, which is the one Mixtape compares.
const LEGACY_CARD_PATH: &str = "/cloudless_mixtape_static/cloudless-mixtape-card-legacy.js";
const LEGACY_MARK: &[u8] = b"/*mixtape-card ";
const MAX_BYTES: u64 = 8 * 1024 * 1024;

static DIR: OnceLock<PathBuf> = OnceLock::new();
static LEGACY: AtomicBool = AtomicBool::new(false);

pub fn set_dir(dir: PathBuf) {
    let _ = std::fs::create_dir_all(&dir);
    let _ = DIR.set(dir);
}

/// This device's web engine needs the card for old engines.
pub fn use_legacy() {
    LEGACY.store(true, Ordering::SeqCst);
}

/// The version of a card's code: named in the one for old engines, otherwise its hash.
pub fn version_of(code: &[u8]) -> Option<String> {
    if LEGACY.load(Ordering::SeqCst) {
        let named = code.strip_prefix(LEGACY_MARK)?.get(..10)?;
        return named.iter().all(u8::is_ascii_hexdigit).then(|| String::from_utf8_lossy(named).into_owned());
    }
    let digest = ring::digest::digest(&ring::digest::SHA256, code);
    Some(digest.as_ref().iter().take(5).map(|b| format!("{b:02x}")).collect())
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
    let path = if LEGACY.load(Ordering::SeqCst) { LEGACY_CARD_PATH } else { CARD_PATH };
    let code = crate::session::http_get(&format!("{base}{path}"), MAX_BYTES)?;
    if code.len() < 1000 {
        return Err("Home Assistant sent no card".into());
    }
    let new = version_of(&code).ok_or("Home Assistant sent a card without its version")?;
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

/// The kept card's code, if there is one.
pub fn kept() -> Option<Vec<u8>> {
    std::fs::read(dir()?.join("card.js")).ok()
}
