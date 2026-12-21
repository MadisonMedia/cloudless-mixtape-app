//! The page with the card, and its commands: what Tauri does in the app, over HTTP on the
//! television itself.
//!
//! Only the television reaches it (127.0.0.1). Pages from the internet that are open in one of
//! its browsers must not get at the commands, because they hand out the access to Home Assistant:
//! a command needs a header that another origin may only send after asking, which is never
//! answered, and the `Host` has to be this service, against names that point to 127.0.0.1.

use std::io::Cursor;
use std::sync::Arc;

use mixtape_shell::{applog, card, session};

use crate::pair;
use serde_json::{Value, json};
use tiny_http::{Header, Method, Request, Response, Server};

type Reply = Response<Cursor<Vec<u8>>>;

const PAGE: &[u8] = include_bytes!("../ui/index.html");
/// Built by `app/build.sh`.
const SCRIPT: &[u8] = include_bytes!("../../../ui/tv/app.js");
const CARD: &[u8] = include_bytes!("../../../ui/tv/card.js");

const HTML: &str = "text/html; charset=utf-8";
const JAVASCRIPT: &str = "text/javascript; charset=utf-8";
const JSON: &str = "application/json";
/// The card waits for at most a few answers at once (pictures, the status).
const WORKERS: usize = 6;
const MAX_ARGUMENTS: u64 = 64 * 1024;
const MAX_PICTURE: u64 = 8 * 1024 * 1024;

/// Serve the page on this port of the television.
pub fn start(port: u16) -> Result<(), String> {
    let server = Arc::new(Server::http(("127.0.0.1", port)).map_err(|e| format!("port {port}: {e}"))?);
    let origin = format!("http://127.0.0.1:{port}");
    for n in 0..WORKERS {
        let (server, origin) = (server.clone(), origin.clone());
        std::thread::Builder::new()
            .name(format!("web-{n}"))
            .spawn(move || {
                while let Ok(mut request) = server.recv() {
                    let reply = answer(&mut request, &origin);
                    let _ = request.respond(reply);
                }
            })
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

fn header<'a>(request: &'a Request, name: &str) -> Option<&'a str> {
    request
        .headers()
        .iter()
        .find(|h| h.field.as_str().as_str().eq_ignore_ascii_case(name))
        .map(|h| h.value.as_str())
}

fn reply(status: u16, kind: &str, body: Vec<u8>) -> Reply {
    Response::from_data(body)
        .with_status_code(status)
        .with_header(Header::from_bytes("Content-Type", kind).expect("header"))
        .with_header(Header::from_bytes("Cache-Control", "no-store").expect("header"))
}

fn answer(request: &mut Request, origin: &str) -> Reply {
    let host = origin.trim_start_matches("http://");
    if header(request, "Host") != Some(host) {
        return reply(403, "text/plain", b"not here".to_vec());
    }
    let address = request.url().to_string();
    let path = address.split('?').next().unwrap_or_default();
    match (request.method(), path) {
        (Method::Get, "/") => reply(200, HTML, PAGE.to_vec()),
        (Method::Get, "/app.js") => reply(200, JAVASCRIPT, SCRIPT.to_vec()),
        (Method::Get, "/cloudless-mixtape-card.js") => reply(200, JAVASCRIPT, CARD.to_vec()),
        (Method::Get, "/card.js") => reply(200, JAVASCRIPT, card::kept().unwrap_or_else(|| CARD.to_vec())),
        (Method::Get, "/auth") => {
            finish_login(&format!("{origin}{address}"));
            reply(303, "text/plain", Vec::new())
                .with_header(Header::from_bytes("Location", "/").expect("header"))
        }
        (Method::Post, path) if path.starts_with("/invoke/") => {
            if header(request, "X-Mixtape").is_none() {
                return reply(403, "text/plain", b"not here".to_vec());
            }
            let command = path["/invoke/".len()..].to_string();
            let mut body = Vec::new();
            use std::io::Read as _;
            let read = request.as_reader().take(MAX_ARGUMENTS).read_to_end(&mut body);
            let arguments = serde_json::from_slice::<Value>(&body).unwrap_or(Value::Null);
            match read.map_err(|e| e.to_string()).and_then(|_| invoke(&command, &arguments, origin)) {
                Ok(Answer::Json(value)) => reply(200, JSON, value.to_string().into_bytes()),
                Ok(Answer::Bytes(bytes)) => reply(200, "application/octet-stream", bytes),
                Err(e) => reply(500, "text/plain; charset=utf-8", e.into_bytes()),
            }
        }
        _ => reply(404, "text/plain", Vec::new()),
    }
}

/// Home Assistant sent the browser back after its login page.
fn finish_login(address: &str) {
    match session::catch_redirect(address) {
        Some(Ok(code)) => {
            // The page shows how it goes on.
            std::thread::spawn(move || {
                if let Err(e) = session::finish_login(&code) {
                    log::warn!("login failed: {e}");
                }
            });
        }
        Some(Err(e)) => session::cancel_login(Some(e)),
        None => {}
    }
}

enum Answer {
    Json(Value),
    Bytes(Vec<u8>),
}

/// The commands of the page, as in the app (`src-tauri/src/lib.rs`).
fn invoke(command: &str, arguments: &Value, origin: &str) -> Result<Answer, String> {
    let text = |key: &str| arguments[key].as_str().unwrap_or_default().to_string();
    let done = Ok(Answer::Json(Value::Null));
    match command {
        "session_status" => {
            let mut status: Value = serde_json::from_str(&session::status_json()).unwrap_or_default();
            status["stream_only"] = true.into();
            Ok(Answer::Json(status.to_string().into()))
        }
        "ha_access" => session::access_json().map(|access| Answer::Json(access.into())),
        "login_start" => session::begin_login_from(&text("url"), Some(origin)).map(|url| Answer::Json(url.into())),
        "pair_start" => pair::start().map(|(url, code)| Answer::Json(json!({ "url": url, "code": code }))),
        "logout" => session::logout().and(done),
        "card_version" => Ok(Answer::Json(json!(card::version().or_else(|| card::version_of(CARD))))),
        "card_refresh" => card::refresh().map(|answer| Answer::Json(answer.to_string().into())),
        "app_log" => {
            applog::note("page", &text("message"));
            done
        }
        "image_fetch" => session::ha_get(&text("url"), MAX_PICTURE).map(Answer::Bytes),
        "core_status" => Ok(Answer::Json(mixtape_core::status_json().into())),
        other => Err(format!("unknown command {other}")),
    }
}
