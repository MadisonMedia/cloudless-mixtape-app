//! JNI entry points for `PlaybackService` (Kotlin). They let the service start and query
//! the core without a running Activity or WebView.

use std::sync::atomic::{AtomicBool, Ordering};

use jni::JNIEnv;
use jni::objects::{JClass, JObject, JString};
use jni::sys::{jboolean, jint, jstring};

/// Whether the service set the Android context itself, because it started without the app
/// (media button after the process ended). Tauri sets it again when the app opens.
static OWN_CONTEXT: AtomicBool = AtomicBool::new(false);


/// `PlaybackService.nativeStart(context: Context, filesDir: String, name: String, device: String): Boolean`
#[unsafe(no_mangle)]
pub extern "system" fn Java_de_madisonmedia_cloudless_mixtape_dev_PlaybackService_nativeStart(
    mut env: JNIEnv,
    _class: JClass,
    context: JObject,
    files_dir: JString,
    name: JString,
    device: JString,
) -> jboolean {
    let files_dir: String = env.get_string(&files_dir).map(Into::into).unwrap_or_default();
    crate::applog::init(std::path::PathBuf::from(&files_dir).join("logs"));
    let name: String = env.get_string(&name).map(Into::into).unwrap_or_default();
    let device: String = env.get_string(&device).map(Into::into).unwrap_or_default();
    // cpal needs the Android context. Tauri sets it when the app opens; started without the
    // app, the service sets the application context itself (released again in `nativeAppOpening`).
    if std::panic::catch_unwind(ndk_context::android_context).is_err() {
        let Ok(vm) = env.get_java_vm() else {
            log::error!("no Java VM");
            return 0;
        };
        let Ok(context) = env.new_global_ref(context) else {
            log::error!("no global reference to the context");
            return 0;
        };
        let raw = context.as_obj().as_raw();
        // The reference lives as long as the process; ndk-context only keeps the pointer.
        std::mem::forget(context);
        unsafe { ndk_context::initialize_android_context(vm.get_java_vm_pointer().cast(), raw.cast()) };
        OWN_CONTEXT.store(true, Ordering::SeqCst);
        log::info!("started without the app: own android context");
    }
    let files_dir = std::path::PathBuf::from(files_dir);
    crate::session::init(files_dir.clone(), device);
    let started = mixtape_core::start(mixtape_core::Config {
        endpoints: crate::session::endpoints(),
        name,
        data_dir: files_dir.join("sendspin"),
        buffer_mb: 64,
        output: mixtape_core::Output::default(),
    });
    log::info!("core start requested, newly started: {started}");
    mixtape_core::set_active(true);
    crate::remote::set_active(true);
    1
}

/// `PlaybackService.nativeStop()`: the service ends; without it the core must let go.
#[unsafe(no_mangle)]
pub extern "system" fn Java_de_madisonmedia_cloudless_mixtape_dev_PlaybackService_nativeStop(
    _env: JNIEnv,
    _class: JClass,
) {
    mixtape_core::set_active(false);
    crate::remote::set_active(false);
}

/// `PlaybackService.nativeRemotes(): String`: the other speakers that play, as JSON.
#[unsafe(no_mangle)]
pub extern "system" fn Java_de_madisonmedia_cloudless_mixtape_dev_PlaybackService_nativeRemotes(
    env: JNIEnv,
    _class: JClass,
) -> jstring {
    env.new_string(crate::remote::remotes_json())
        .map(|s| s.into_raw())
        .unwrap_or(std::ptr::null_mut())
}

/// `PlaybackService.nativeRemoteCommand(entityId: String, action: String, value: Double)`
#[unsafe(no_mangle)]
pub extern "system" fn Java_de_madisonmedia_cloudless_mixtape_dev_PlaybackService_nativeRemoteCommand(
    mut env: JNIEnv,
    _class: JClass,
    entity_id: JString,
    action: JString,
    value: jni::sys::jdouble,
) {
    let entity_id: String = env.get_string(&entity_id).map(Into::into).unwrap_or_default();
    let action: String = env.get_string(&action).map(Into::into).unwrap_or_default();
    crate::remote::command(&entity_id, &action, value);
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
    crate::session::network_changed();
    crate::remote::network_changed();
}

/// `MainActivity.nativeAppOpening()`, before Tauri's own setup: Tauri sets the Android context
/// once per process and insists on being first. If the service set it, hand it back.
#[unsafe(no_mangle)]
pub extern "system" fn Java_de_madisonmedia_cloudless_mixtape_dev_MainActivity_nativeAppOpening(
    _env: JNIEnv,
    _class: JClass,
) {
    if OWN_CONTEXT.swap(false, Ordering::SeqCst) {
        log::info!("app opens: handing the android context to Tauri");
        unsafe { ndk_context::release_android_context() };
    }
}

/// `PlaybackService.nativeSetVolume(percent: Int)`: the media volume changed on the device.
#[unsafe(no_mangle)]
pub extern "system" fn Java_de_madisonmedia_cloudless_mixtape_dev_PlaybackService_nativeSetVolume(
    _env: JNIEnv,
    _class: JClass,
    percent: jint,
) {
    mixtape_core::set_device_volume(percent.clamp(0, 100) as u8);
}

/// `PlaybackService.nativeLocalMute(muted: Boolean)`: silence only this phone.
#[unsafe(no_mangle)]
pub extern "system" fn Java_de_madisonmedia_cloudless_mixtape_dev_PlaybackService_nativeLocalMute(
    _env: JNIEnv,
    _class: JClass,
    muted: jboolean,
) {
    mixtape_core::set_local_mute(muted != 0);
}

/// `PlaybackService.nativeGrouped(): Int`: 1 in a group, 0 alone, -1 unknown. Blocks up to a
/// few seconds (asks Mixtape); call it off the main thread.
#[unsafe(no_mangle)]
pub extern "system" fn Java_de_madisonmedia_cloudless_mixtape_dev_PlaybackService_nativeGrouped(
    _env: JNIEnv,
    _class: JClass,
) -> jint {
    match crate::session::grouped() {
        Some(true) => 1,
        Some(false) => 0,
        None => -1,
    }
}

/// `MainActivity.nativeControl(entityId: String)`: a speaker was tapped in the media controls.
#[unsafe(no_mangle)]
pub extern "system" fn Java_de_madisonmedia_cloudless_mixtape_dev_MainActivity_nativeControl(
    mut env: JNIEnv,
    _class: JClass,
    entity_id: JString,
) {
    if let Ok(entity_id) = env.get_string(&entity_id) {
        crate::session::request_control(entity_id.into());
    }
}

/// `PlaybackService.nativeLog(message: String)` and `MainActivity.nativeLog`: into the app's own log.
#[unsafe(no_mangle)]
pub extern "system" fn Java_de_madisonmedia_cloudless_mixtape_dev_PlaybackService_nativeLog(
    mut env: JNIEnv,
    _class: JClass,
    message: JString,
) {
    if let Ok(message) = env.get_string(&message) {
        crate::applog::note("service", &String::from(message));
    }
}
