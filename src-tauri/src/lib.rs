//! Mixtape App shell: the Tauri UI and, on Android, the JNI entry points used by the
//! playback service. The core runs independently of the UI (see `mixtape-core`).

#[cfg(target_os = "android")]
mod android;

mod remote;

use std::borrow::Cow;
use std::sync::Mutex;

use mixtape_shell::{applog, card, session};

/// The app page to go back to after Home Assistant's login page.
static RETURN_URL: Mutex<Option<tauri::Url>> = Mutex::new(None);

#[tauri::command]
fn session_status() -> String {
    session::status_json()
}

/// A fresh Home Assistant access token for the card's websocket connection.
#[tauri::command]
async fn ha_access() -> Result<String, String> {
    tauri::async_runtime::spawn_blocking(session::access_json)
        .await
        .map_err(|e| e.to_string())?
}

/// Open Home Assistant's login page in this WebView.
#[tauri::command]
async fn login_start(webview: tauri::Webview, url: String) -> Result<(), String> {
    let authorize = tauri::async_runtime::spawn_blocking(move || session::begin_login(&url))
        .await
        .map_err(|e| e.to_string())??;
    let target = tauri::Url::parse(&authorize).map_err(|e| e.to_string())?;
    *RETURN_URL.lock().unwrap() = webview.url().ok();
    webview.navigate(target).map_err(|e| e.to_string())
}

#[tauri::command]
async fn logout() -> Result<(), String> {
    tauri::async_runtime::spawn_blocking(session::logout)
        .await
        .map_err(|e| e.to_string())?
}

/// Back to the app page, which shows how the login went.
fn return_to_app<R: tauri::Runtime>(webview: &tauri::Webview<R>) {
    if let Some(url) = RETURN_URL.lock().unwrap().clone() {
        if let Err(e) = webview.navigate(url) {
            log::error!("cannot return to the app page: {e}");
        }
    }
}

/// Catches Home Assistant's redirect after the login before the WebView loads it.
fn login_plugin<R: tauri::Runtime>() -> tauri::plugin::TauriPlugin<R> {
    tauri::plugin::Builder::new("mixtape-login")
        .on_navigation(|webview, url| match session::catch_redirect(url.as_str()) {
            None => true,
            Some(Ok(code)) => {
                let webview = webview.clone();
                std::thread::spawn(move || {
                    if let Err(e) = session::finish_login(&code) {
                        log::warn!("login failed: {e}");
                    }
                    return_to_app(&webview);
                });
                false
            }
            Some(Err(e)) => {
                session::cancel_login(Some(e));
                return_to_app(webview);
                false
            }
        })
        .build()
}

/// The version of the card kept on the phone (null: the one in the app).
#[tauri::command]
fn card_version() -> Option<String> {
    card::version()
}

/// The app's own address scheme: `/card.js` is the kept card.
fn serve_card(request: &tauri::http::Request<Vec<u8>>) -> tauri::http::Response<Cow<'static, [u8]>> {
    let builder = tauri::http::Response::builder()
        .header("Access-Control-Allow-Origin", "*")
        .header("Cache-Control", "no-store");
    match (request.uri().path() == "/card.js").then(card::kept).flatten() {
        Some(code) => builder
            .status(200)
            .header("Content-Type", "text/javascript")
            .body(Cow::Owned(code))
            .expect("response"),
        None => builder.status(404).body(Cow::Borrowed(&b""[..])).expect("response"),
    }
}

/// Ask Home Assistant for its card and keep it if it is newer.
#[tauri::command]
async fn card_refresh() -> Result<String, String> {
    tauri::async_runtime::spawn_blocking(card::refresh)
        .await
        .map_err(|e| e.to_string())?
        .map(|v| v.to_string())
}

/// A line from the page into the app's own log.
#[tauri::command]
fn app_log(message: String) {
    applog::note("page", &message);
}

#[tauri::command]
fn core_status() -> String {
    mixtape_core::status_json()
}

#[tauri::command]
fn core_command(command: String) -> Result<(), String> {
    let cmd = match command.as_str() {
        "play" => mixtape_core::Command::Play,
        "pause" => mixtape_core::Command::Pause,
        "next" => mixtape_core::Command::Next,
        "previous" => mixtape_core::Command::Previous,
        other => return Err(format!("unknown command {other}")),
    };
    mixtape_core::command(cmd);
    Ok(())
}

/// The Puffer setting from the card, in minutes.
#[tauri::command]
fn buffer_set(minutes: u32) {
    mixtape_core::set_buffer_minutes(minutes);
}

/// A picture from Home Assistant (cover, image proxy), as bytes for the page to show and read.
/// The page cannot fetch it itself: Home Assistant allows no requests from the app's origin.
#[tauri::command]
async fn image_fetch(url: String) -> Result<tauri::ipc::Response, String> {
    const MAX_BYTES: u64 = 8 * 1024 * 1024;
    let bytes = tauri::async_runtime::spawn_blocking(move || session::ha_get(&url, MAX_BYTES))
        .await
        .map_err(|e| e.to_string())??;
    Ok(tauri::ipc::Response::new(bytes))
}

/// The setting from the card: minutes the phone stays connected after a pause, 0 for always.
#[tauri::command]
fn pause_set(minutes: u32) {
    mixtape_core::set_pause_minutes(minutes);
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(login_plugin())
        .register_uri_scheme_protocol("mixtape", |_ctx, request| serve_card(&request))
        .setup(|_app| {
            {
                use tauri::Manager;
                match _app.path().app_data_dir() {
                    Ok(dir) => card::set_dir(dir.join("card")),
                    Err(e) => log::error!("no place for the card: {e}"),
                }
            }
            // On Android the playback service starts the core; on desktop the shell does.
            #[cfg(not(target_os = "android"))]
            {
                let data_dir = std::env::var_os("HOME")
                    .map(std::path::PathBuf::from)
                    .unwrap_or_default()
                    .join(".local/share/cloudless/mixtape-app/desktop");
                let host = std::fs::read_to_string("/etc/hostname").unwrap_or_default();
                session::init(data_dir.clone(), host.trim().to_string());
                mixtape_core::start(mixtape_core::Config {
                    endpoints: session::endpoints(),
                    name: "Mixtape App (Desktop)".into(),
                    data_dir,
                    buffer_mb: 64,
                    output: mixtape_core::Output::default(),
                });
            }
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            core_status,
            core_command,
            buffer_set,
            pause_set,
            image_fetch,
            app_log,
            card_version,
            card_refresh,
            session_status,
            ha_access,
            login_start,
            logout
        ])
        .build(tauri::generate_context!())
        .expect("error while building tauri application")
        .run(|_app, event| match event {
            // Keep the process (and the playback service) alive when the last window closes.
            tauri::RunEvent::ExitRequested { api, code, .. } => {
                if code.is_none() && cfg!(target_os = "android") {
                    api.prevent_exit();
                }
            }
            // The app was opened again while the service kept the process alive:
            // attach a fresh window to the new activity, otherwise it stays blank.
            #[cfg(target_os = "android")]
            tauri::RunEvent::ActivityRequested { activity_id, .. } => {
                let label = format!("main-{activity_id}");
                if let Err(e) = tauri::WebviewWindowBuilder::new(
                    _app,
                    label,
                    tauri::WebviewUrl::App("index.html".into()),
                )
                .activity_id(activity_id)
                .build()
                {
                    log::error!("cannot attach window to activity {activity_id}: {e}");
                }
            }
            _ => {}
        });
}
