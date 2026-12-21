//! What every shell of the Mixtape App shares around the core (`mixtape-core`): signing in with
//! Home Assistant, the card kept from Home Assistant, and the app's own log. The shells are the
//! Tauri app (`src-tauri`) and the service on the television (`mixtape-tv`).

pub mod applog;
pub mod card;
pub mod session;
