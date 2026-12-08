//! JNI entry points for `PlaybackService` (Kotlin). They let the service start and query
//! the core without a running Activity or WebView.

use jni::JNIEnv;
use jni::objects::{JClass, JString};
use jni::sys::{jint, jstring};

fn init_logging() {
    android_logger::init_once(
        android_logger::Config::default()
            .with_max_level(log::LevelFilter::Info)
            .with_tag("MixtapeCore"),
    );
}

/// `PlaybackService.nativeStart(filesDir: String, name: String, device: String): Boolean`
#[unsafe(no_mangle)]
pub extern "system" fn Java_de_madisonmedia_cloudless_mixtape_dev_PlaybackService_nativeStart(
    mut env: JNIEnv,
    _class: JClass,
    files_dir: JString,
    name: JString,
    device: JString,
) -> jni::sys::jboolean {
    init_logging();
    let files_dir: String = env.get_string(&files_dir).map(Into::into).unwrap_or_default();
    let name: String = env.get_string(&name).map(Into::into).unwrap_or_default();
    let device: String = env.get_string(&device).map(Into::into).unwrap_or_default();
    // cpal needs the Android context; Tauri sets it when the Activity is created.
    if std::panic::catch_unwind(ndk_context::android_context).is_err() {
        log::error!("android context not initialised; start the app before the service");
        return 0;
    }
    let files_dir = std::path::PathBuf::from(files_dir);
    crate::session::init(files_dir.clone(), device);
    let started = mixtape_core::start(mixtape_core::Config {
        endpoints: crate::session::endpoints(),
        name,
        data_dir: files_dir.join("sendspin"),
        buffer_mb: 64,
    });
    log::info!("core start requested, newly started: {started}");
    1
}

/// `PlaybackService.nativeStatus(): String` (JSON)
#[unsafe(no_mangle)]
pub extern "system" fn Java_de_madisonmedia_cloudless_mixtape_dev_PlaybackService_nativeStatus(
    env: JNIEnv,
    _class: JClass,
) -> jstring {
    env.new_string(mixtape_core::status_json())
        .map(|s| s.into_raw())
        .unwrap_or(std::ptr::null_mut())
}

/// `PlaybackService.nativeCommand(cmd: Int)`: 0 play, 1 pause, 2 next, 3 previous
#[unsafe(no_mangle)]
pub extern "system" fn Java_de_madisonmedia_cloudless_mixtape_dev_PlaybackService_nativeCommand(
    _env: JNIEnv,
    _class: JClass,
    cmd: jint,
) {
    let cmd = match cmd {
        0 => mixtape_core::Command::Play,
        1 => mixtape_core::Command::Pause,
        2 => mixtape_core::Command::Next,
        3 => mixtape_core::Command::Previous,
        _ => return,
    };
    mixtape_core::command(cmd);
}

/// `PlaybackService.nativeNetworkChanged()`: the default network changed.
#[unsafe(no_mangle)]
pub extern "system" fn Java_de_madisonmedia_cloudless_mixtape_dev_PlaybackService_nativeNetworkChanged(
    _env: JNIEnv,
    _class: JClass,
) {
    mixtape_core::network_changed();
}
