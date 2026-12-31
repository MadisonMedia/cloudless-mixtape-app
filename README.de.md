<img src="src-tauri/icons/icon.png" alt="Mixtape-Logo: zwei Kassetten" width="120">

# Cloudless Mixtape App

Die Android-App zu [Cloudless Mixtape](https://github.com/MadisonMedia/cloudless-mixtape). Sie zeigt die Mixtape-Card und macht das Handy zu einem Player von [Music Assistant](https://www.music-assistant.io).

[English version](README.md)

> **In Entwicklung.** Es gibt noch kein Release und keine APK. Die App wird auf einem Handy gebaut und getestet und ändert sich oft.

## Was sie kann

- **Die Mixtape-Card als App.** Die Card kommt von deinem Home Assistant, neue Versionen der Card kommen also ohne neue App. Die App behält eine Kopie und startet auch ohne Verbindung.
- **Das Handy als Lautsprecher.** Es spielt als Sendspin-Player von Music Assistant, allein oder in einer Gruppe mit anderen Lautsprechern.
- **Mediensteuerung des Systems.** Benachrichtigung, Sperrbildschirm und Kopfhörertasten steuern das Handy. Andere Lautsprecher, die gerade spielen, erscheinen dort ebenfalls und lassen sich vom Handy aus steuern.
- **Spielt ohne Verbindung weiter.** Spielt das Handy allein, hält es die nächsten Songs im Speicher und spielt weiter, wenn das Netz weg ist. Dafür braucht es den [Cloudless Mixtape Server](https://github.com/MadisonMedia/cloudless-mixtape-server).

## Voraussetzungen

- Home Assistant mit der Integration Cloudless Mixtape
- Music Assistant
- Android 8 oder neuer

## Bauen

Die App entsteht mit [Tauri 2](https://tauri.app): Die Card läuft in einem WebView, die Wiedergabe in einem Kern in Rust (`crates/mixtape-core`). Nötig sind Rust, Node.js, Android SDK und NDK sowie die Tauri-CLI.

```sh
app/build.sh                      # baut die Seite und kopiert das Card-Bündel aus ../integration
cd src-tauri
cargo tauri android build --debug --apk --target aarch64
```

## Lizenz

MIT, siehe [LICENSE](LICENSE).
