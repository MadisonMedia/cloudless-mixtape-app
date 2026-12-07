//! Mixtape App shell: the Tauri UI and, on Android, the JNI entry points used by the
//! playback service. The core runs independently of the UI (see `mixtape-core`).

#[cfg(target_os = "android")]
mod android;

/// Default server for the stage 0 prototype.
pub const DEFAULT_SERVER: &str = "ws://homeassistant.local:8927/sendspin";

/// Endpoints for the prototype: `dev.json` (`{"endpoints":[{"url":…,"token":…}]}`, pushed
/// to the device, never part of the repo or the APK) or just the LAN default.
pub fn endpoints_from(path: &std::path::Path) -> Vec<mixtape_core::Endpoint> {
    #[derive(serde::Deserialize)]
    struct DevConfig {
        endpoints: Vec<mixtape_core::Endpoint>,
    }
    match std::fs::read_to_string(path).map(|text| serde_json::from_str::<DevConfig>(&text)) {
        Ok(Ok(config)) if !config.endpoints.is_empty() => {
            log::info!("{} endpoints from {}", config.endpoints.len(), path.display());
            config.endpoints
        }
        Ok(Err(e)) => {
            log::error!("invalid {}: {e}", path.display());
            vec![mixtape_core::Endpoint { url: DEFAULT_SERVER.into(), token: None }]
        }
        _ => vec![mixtape_core::Endpoint { url: DEFAULT_SERVER.into(), token: None }],
    }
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

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .setup(|_app| {
            // On Android the playback service starts the core; on desktop the shell does.
            #[cfg(not(target_os = "android"))]
            {
                let data_dir = std::env::var_os("HOME")
                    .map(std::path::PathBuf::from)
                    .unwrap_or_default()
                    .join(".local/share/cloudless/mixtape-app/desktop");
                mixtape_core::start(mixtape_core::Config {
                    endpoints: endpoints_from(&data_dir.join("dev.json")),
                    name: "Mixtape App (Desktop)".into(),
                    data_dir,
                    buffer_mb: 64,
                });
            }
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![core_status, core_command])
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
