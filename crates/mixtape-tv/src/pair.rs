//! Signing in with a phone: the television shows a code to scan, the phone signs in on Home
//! Assistant's own page, and Home Assistant sends it back here with the code for the television.
//!
//! For that the service listens in the home network, only while the television shows the sign-in,
//! for ten minutes at most, and until someone has signed in. The scanned address holds a one-time
//! key; without it nothing answers. Only Home Assistant's redirect comes without the key, and
//! that one carries the state of the login that is under way (`session::catch_redirect`).

use std::io::Cursor;
use std::net::{IpAddr, UdpSocket};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mixtape_shell::session;
use qrcodegen::{QrCode, QrCodeEcc};
use tiny_http::{Header, Method, Response, Server};

const PORT: u16 = 8398;
const OPEN_FOR: Duration = Duration::from_secs(600);

struct Pairing {
    server: Arc<Server>,
    url: String,
    until: Instant,
}

static PAIRING: Mutex<Option<Pairing>> = Mutex::new(None);

/// Open the way for a phone. Returns the address to scan and the code for it as an SVG path (one
/// unit per module, with its size). While one is open, the same again.
pub fn start() -> Result<(String, serde_json::Value), String> {
    let mut pairing = PAIRING.lock().unwrap_or_else(|e| e.into_inner());
    if pairing.as_ref().is_none_or(|p| p.until <= Instant::now()) {
        let ip = own_address().ok_or("Der Fernseher ist nicht im Netz")?;
        let host = format!("{ip}:{PORT}");
        let server = Arc::new(Server::http(&host).map_err(|e| format!("{host}: {e}"))?);
        let key = uuid::Uuid::new_v4().simple().to_string();
        let open = Pairing { server: server.clone(), url: format!("http://{host}/{key}"), until: Instant::now() + OPEN_FOR };
        let until = open.until;
        std::thread::Builder::new()
            .name("pair".into())
            .spawn(move || serve(&server, &host, &key, until))
            .map_err(|e| e.to_string())?;
        *pairing = Some(open);
    }
    let url = pairing.as_ref().map(|p| p.url.clone()).unwrap_or_default();
    Ok((url.clone(), code(&url)?))
}

/// Answer the phone until someone has signed in or the time is up, then stop listening.
fn serve(server: &Arc<Server>, host: &str, key: &str, until: Instant) {
    log::info!("sign-in with a phone open");
    let mut done = false;
    while !done {
        let Some(left) = until.checked_duration_since(Instant::now()) else { break };
        let Ok(Some(request)) = server.recv_timeout(left.min(Duration::from_secs(5))) else { continue };
        let own = request.headers().iter().any(|h| h.field.equiv("Host") && h.value.as_str() == host);
        let address = request.url().to_string();
        let reply = if own && *request.method() == Method::Get { answer(host, key, &address, &mut done) } else { nothing() };
        let _ = request.respond(reply);
    }
    let mut pairing = PAIRING.lock().unwrap_or_else(|e| e.into_inner());
    if pairing.as_ref().is_some_and(|p| Arc::ptr_eq(&p.server, server)) {
        *pairing = None;
    }
    log::info!("sign-in with a phone closed");
}

type Reply = Response<Cursor<Vec<u8>>>;

fn answer(host: &str, key: &str, address: &str, done: &mut bool) -> Reply {
    let origin = format!("http://{host}");
    let (path, query) = address.split_once('?').unwrap_or((address, ""));
    if path == "/auth" {
        let result = match session::catch_redirect(&format!("{origin}{address}")) {
            Some(Ok(code)) => session::finish_login(&code),
            Some(Err(e)) => Err(e),
            None => return nothing(),
        };
        return match result {
            Ok(()) => {
                *done = true;
                page("<h1>Fertig</h1><p>Der Fernseher ist angemeldet. Du kannst diese Seite schließen.</p>")
            }
            Err(e) => page(&format!("<h1>Das hat nicht geklappt</h1><p>{}</p><p>Scanne den Code noch einmal.</p>", escape(&e))),
        };
    }
    if path != format!("/{key}") {
        return nothing();
    }
    // The address Home Assistant was reached at before, or the one the person just typed
    let typed = url::form_urlencoded::parse(query.as_bytes()).find(|(name, _)| name == "url").map(|(_, value)| value.into_owned());
    let known = typed.or_else(|| {
        let status: serde_json::Value = serde_json::from_str(&session::status_json()).ok()?;
        status["ha_url"].as_str().map(str::to_string)
    });
    let error = match &known {
        None => None,
        Some(home) => match session::begin_login_from(home, Some(&origin)) {
            Ok(login) => {
                return Response::from_data(Vec::new())
                    .with_status_code(303)
                    .with_header(header("Location", &login))
                    .with_header(header("Referrer-Policy", "no-referrer"));
            }
            Err(e) => Some(e),
        },
    };
    page(&format!(
        "<h1>Fernseher anmelden</h1>{}<form><label for=\"url\">Adresse von Home Assistant</label>\
         <input id=\"url\" name=\"url\" type=\"url\" required placeholder=\"https://homeassistant.local:8123\" value=\"{}\">\
         <button>Weiter</button></form>",
        error.map(|e| format!("<p class=\"error\">{}</p>", escape(&e))).unwrap_or_default(),
        escape(&known.unwrap_or_default()),
    ))
}

fn header(name: &str, value: &str) -> Header {
    Header::from_bytes(name, value).expect("header")
}

fn nothing() -> Reply {
    Response::from_data(Vec::new()).with_status_code(404)
}

fn page(body: &str) -> Reply {
    let html = format!(
        "<!DOCTYPE html><html lang=\"de\"><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\
         <title>Mixtape</title><style>body{{margin:0;padding:2rem 1.5rem;background:#101014;color:#eee;font:1.1rem/1.5 system-ui,sans-serif}}\
         input{{display:block;box-sizing:border-box;width:100%;margin:.4rem 0 1rem;padding:.8rem;font:inherit;background:#222;color:#eee;border:1px solid #444;border-radius:8px}}\
         button{{padding:.8rem 1.4rem;font:inherit;border:0;border-radius:8px;background:#3a6df0;color:#fff}}.error{{color:#ff8a80}}</style>{body}</html>"
    );
    Response::from_data(html.into_bytes())
        .with_header(header("Content-Type", "text/html; charset=utf-8"))
        .with_header(header("Cache-Control", "no-store"))
        .with_header(header("Referrer-Policy", "no-referrer"))
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;").replace('"', "&quot;")
}

/// The television's address in the home network: the one it would send from. Nothing is sent.
fn own_address() -> Option<IpAddr> {
    let socket = UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect("192.0.2.1:9").ok()?;
    socket.local_addr().ok().map(|a| a.ip()).filter(|ip| !ip.is_loopback() && !ip.is_unspecified())
}

fn code(text: &str) -> Result<serde_json::Value, String> {
    let code = QrCode::encode_text(text, QrCodeEcc::Medium).map_err(|e| e.to_string())?;
    let mut path = String::new();
    for y in 0..code.size() {
        for x in 0..code.size() {
            if code.get_module(x, y) {
                path.push_str(&format!("M{x} {y}h1v1h-1z"));
            }
        }
    }
    Ok(serde_json::json!({ "size": code.size(), "path": path }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nothing_answers_without_the_key() {
        let mut done = false;
        for address in ["/", "/wrong", "/key2", "/auth?code=a&state=b", "/key/x"] {
            assert_eq!(answer("127.0.0.1:1", "key", address, &mut done).status_code().0, 404, "{address}");
        }
        assert!(!done);
        assert_eq!(answer("127.0.0.1:1", "key", "/key", &mut done).status_code().0, 200);
    }

    #[test]
    fn text_cannot_leave_its_place() {
        assert_eq!(escape("\"><script>"), "&quot;&gt;&lt;script&gt;");
    }
}
