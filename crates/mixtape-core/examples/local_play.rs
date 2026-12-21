//! Runs the core on the desktop against a Music Assistant (the Mixtape fork) and prints its
//! status every two seconds, for trying local playback without the phone.
//!
//! Commands on stdin, one per line: play, pause, next, previous.
//!
//! Usage: MA_URL=http://127.0.0.1:28095 MA_TOKEN=... cargo run --example local_play [DATA_DIR]

fn main() {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let base = std::env::var("MA_URL").expect("MA_URL");
    let token = std::env::var("MA_TOKEN").expect("MA_TOKEN");
    let url = format!("{}/sendspin", base.replacen("http", "ws", 1));
    let data_dir = std::env::args()
        .nth(1)
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("mixtape-local-play"));
    mixtape_core::start(mixtape_core::Config {
        endpoints: vec![mixtape_core::Endpoint { url, token: Some(token) }],
        name: "Mixtape Local Test".into(),
        data_dir,
        buffer_mb: 64,
        output: mixtape_core::Output::default(),
    });
    // commands as the phone's media controls send them: play, pause, next, previous
    std::thread::spawn(|| {
        for line in std::io::stdin().lines().map_while(Result::ok) {
            let cmd = match line.trim() {
                "play" => mixtape_core::Command::Play,
                "pause" => mixtape_core::Command::Pause,
                "next" => mixtape_core::Command::Next,
                "previous" => mixtape_core::Command::Previous,
                _ => continue,
            };
            mixtape_core::command(cmd);
        }
    });
    loop {
        std::thread::sleep(std::time::Duration::from_secs(2));
        let s = mixtape_core::status();
        println!(
            "STATUS connected={} local={} playing={} pos={:.1}/{:.1}s title={:?} stored={} ({:.1} min) codec={:?}",
            s.connected,
            s.local,
            s.playing,
            s.position_ms as f64 / 1000.0,
            s.duration_ms as f64 / 1000.0,
            s.title,
            s.stored_tracks,
            s.stored_minutes,
            s.codec
        );
    }
}
