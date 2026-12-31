<img src="src-tauri/icons/icon.png" alt="Mixtape logo: two cassettes" width="120">

# Cloudless Mixtape App

The Android app for [Cloudless Mixtape](https://github.com/MadisonMedia/cloudless-mixtape). It shows the Mixtape card and turns the phone into a [Music Assistant](https://www.music-assistant.io) player.

[Deutsche Version](README.de.md)

> **In development.** There is no release and no APK yet. The app is built and tested on one phone at a time and changes often.

## What it does

- **The Mixtape card as an app.** The card comes from your Home Assistant, so new versions of the card arrive without a new app. The app keeps a copy and starts without a connection.
- **The phone as a speaker.** It plays as a Sendspin player of Music Assistant, alone or in a group with other speakers.
- **System media controls.** The notification, the lock screen and headphone buttons control the phone. Other speakers that are playing appear there too and can be controlled from the phone.
- **Keeps playing without a connection.** When the phone plays alone, it holds the next songs in memory and plays on when the network goes away. This part needs the [Cloudless Mixtape Server](https://github.com/MadisonMedia/cloudless-mixtape-server).

## Requirements

- Home Assistant with the Cloudless Mixtape integration
- Music Assistant
- Android 8 or later

## Building

The app is made with [Tauri 2](https://tauri.app): the card runs in a WebView, playback runs in a Rust core (`crates/mixtape-core`). You need Rust, Node.js, the Android SDK and NDK, and the Tauri CLI.

```sh
app/build.sh                      # builds the page and copies the card bundle from ../integration
cd src-tauri
cargo tauri android build --debug --apk --target aarch64
```

## License

MIT, see [LICENSE](LICENSE).
