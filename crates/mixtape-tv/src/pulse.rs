//! The way to the television's PulseAudio.
//!
//! LG changed the protocol of its PulseAudio (webOS 5, version 9.0): the command that creates a
//! playback stream carries one more boolean at its end. A client without it is thrown out. LG's
//! own `pacat` sends `false` there. So the audio library talks to a socket of this service, which
//! passes everything on and adds the field to that one command.

use std::io::{self, Read, Write};
use std::net::Shutdown;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};

const HEADER: usize = 20;
/// The channel of commands; audio goes over the streams' own channels.
const COMMANDS: u32 = u32::MAX;
const CREATE_PLAYBACK_STREAM: u32 = 3;
/// Tags in PulseAudio's messages: an unsigned number, and `false`.
const TAG_U32: u8 = b'L';
const TAG_FALSE: u8 = b'0';
/// PulseAudio's own limit for one message.
const MAX_FRAME: usize = 16 * 1024 * 1024;

/// Listen on `socket` and pass everything on to the television's `server`.
pub fn start(socket: &Path, server: PathBuf) -> io::Result<()> {
    let _ = std::fs::remove_file(socket);
    let listener = UnixListener::bind(socket)?;
    std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o600))?;
    std::thread::Builder::new().name("pulse".into()).spawn(move || {
        for client in listener.incoming().flatten() {
            if let Err(e) = connect(client, &server) {
                log::warn!("no way to the television's sound server: {e}");
            }
        }
    })?;
    Ok(())
}

fn connect(client: UnixStream, server: &Path) -> io::Result<()> {
    let upstream = UnixStream::connect(server)?;
    let (mut from_server, mut to_client) = (upstream.try_clone()?, client.try_clone()?);
    std::thread::Builder::new().name("pulse-in".into()).spawn(move || {
        let _ = io::copy(&mut from_server, &mut to_client);
        let _ = to_client.shutdown(Shutdown::Both);
    })?;
    std::thread::Builder::new().name("pulse-out".into()).spawn(move || {
        let (mut client, mut upstream) = (client, upstream);
        let _ = forward(&mut client, &mut upstream);
        let _ = upstream.shutdown(Shutdown::Both);
        let _ = client.shutdown(Shutdown::Both);
    })?;
    Ok(())
}

/// Pass the client's messages on, one by one.
fn forward(from: &mut impl Read, to: &mut impl Write) -> io::Result<()> {
    let mut frame = Vec::new();
    loop {
        frame.resize(HEADER, 0);
        from.read_exact(&mut frame)?;
        let length = number(&frame, 0) as usize;
        if length > MAX_FRAME {
            return Err(io::Error::other("message too long"));
        }
        frame.resize(HEADER + length, 0);
        from.read_exact(&mut frame[HEADER..])?;
        add_field(&mut frame);
        to.write_all(&frame)?;
    }
}

/// Add LG's field if this is the command that creates a playback stream.
fn add_field(frame: &mut Vec<u8>) {
    let creates = number(frame, 4) == COMMANDS
        && frame.len() >= HEADER + 5
        && frame[HEADER] == TAG_U32
        && number(frame, HEADER + 1) == CREATE_PLAYBACK_STREAM;
    if creates {
        frame.push(TAG_FALSE);
        let length = (frame.len() - HEADER) as u32;
        frame[..4].copy_from_slice(&length.to_be_bytes());
    }
}

fn number(bytes: &[u8], at: usize) -> u32 {
    u32::from_be_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]])
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(channel: u32, payload: &[u8]) -> Vec<u8> {
        let mut frame = (payload.len() as u32).to_be_bytes().to_vec();
        frame.extend(channel.to_be_bytes());
        frame.extend([0; 12]);
        frame.extend(payload);
        frame
    }

    fn command(number: u32) -> Vec<u8> {
        let mut payload = vec![TAG_U32];
        payload.extend(number.to_be_bytes());
        payload.extend(b"L\0\0\0\x07rest");
        frame(COMMANDS, &payload)
    }

    #[test]
    fn only_creating_a_stream_gets_the_field() {
        // audio that happens to look like the command stays as it is
        let mut audio_payload = vec![TAG_U32];
        audio_payload.extend(CREATE_PLAYBACK_STREAM.to_be_bytes());
        let (auth, audio, create) = (command(8), frame(0, &audio_payload), command(CREATE_PLAYBACK_STREAM));
        let sent = [auth.clone(), audio.clone(), create.clone(), auth.clone()].concat();
        let mut out = Vec::new();
        // the end of the client's messages ends the loop
        assert!(forward(&mut sent.as_slice(), &mut out).is_err());
        let mut changed = create;
        changed.push(TAG_FALSE);
        let length = (changed.len() - HEADER) as u32;
        changed[..4].copy_from_slice(&length.to_be_bytes());
        assert_eq!(out, [auth.clone(), audio, changed, auth].concat());
    }
}
