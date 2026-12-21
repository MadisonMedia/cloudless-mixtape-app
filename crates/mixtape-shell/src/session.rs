//! Signing in with Home Assistant, and the Music Assistant access Mixtape hands out.
//!
//! The person signs in on Home Assistant's own login page inside the app's WebView. Its
//! `client_id` and redirect address live on the Home Assistant host itself, so Home Assistant
//! accepts them without fetching anything and no public web page is needed. The WebView catches
//! the redirect before it loads ([`catch_redirect`]); the code in it is exchanged for tokens
//! here. With those, Mixtape (`cloudless_mixtape/app/register`) hands out a Music Assistant
//! token for this device's Sendspin player, which is renewed before it runs out.
//!
//! Everything lives in `session.json` in the app's private files, which Android keeps out of
//! backups (`allowBackup="false"`).

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message as WsMessage;

const CLIENT_PATH: &str = "/cloudless_mixtape_app/";
const REDIRECT_PATH: &str = "/cloudless_mixtape_app/auth";
/// How often the session checks whether the Music Assistant token is due for renewal.
const MAINTAIN_EVERY: Duration = Duration::from_secs(6 * 3600);

type Error = String;

#[derive(Clone, Default, Serialize, Deserialize)]
struct Stored {
    device_id: String,
    #[serde(default)]
    ha: Option<HaAuth>,
    #[serde(default)]
    ma: Option<MaAccess>,
    /// The Home Assistant address of a login that Home Assistant blocked, offered for the new one.
    #[serde(default)]
    last_url: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
struct HaAuth {
    /// The address the person signed in with; the client id lives on that host.
    url: String,
    client_id: String,
    refresh_token: String,
    #[serde(default)]
    access_token: Option<String>,
    /// Unix seconds.
    #[serde(default)]
    access_expires: u64,
    /// The address that answered the last refresh; the access token is used there.
    #[serde(default)]
    access_url: Option<String>,
    /// Home Assistant's own internal and external address, from `get_config`.
    #[serde(default)]
    urls: Vec<String>,
    #[serde(default)]
    user: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
struct MaAccess {
    token: String,
    #[serde(default)]
    expires_at: Option<u64>,
    #[serde(default)]
    renew_after: Option<u64>,
    endpoints: Vec<String>,
}

/// A login that waits for Home Assistant's redirect.
struct Pending {
    url: String,
    client_id: String,
    /// Where Home Assistant sends the page afterwards.
    redirect: String,
    /// Proves to Home Assistant that the code comes back to where it was asked for (PKCE); the
    /// app's own WebView does without, so it works with older Home Assistants too.
    verifier: Option<String>,
    state: String,
}

struct Session {
    path: PathBuf,
    device_name: String,
    stored: Mutex<Stored>,
    pending: Mutex<Option<Pending>>,
    busy: Mutex<Option<&'static str>>,
    last_error: Mutex<Option<String>>,
}

static SESSION: OnceLock<Session> = OnceLock::new();

/// The network changed: the address that answered last may be out of reach now (the internal
/// one after leaving home), so the next access looks again which one answers.
static RECHECK_ADDRESS: AtomicBool = AtomicBool::new(false);

/// The device's network changed.
#[cfg_attr(not(target_os = "android"), allow(dead_code))]
pub fn network_changed() {
    RECHECK_ADDRESS.store(true, Ordering::SeqCst);
}

/// A speaker tapped in the phone's media controls, with a number that grows each tap.
static CONTROL: Mutex<Option<(String, u64)>> = Mutex::new(None);

/// The card should control this speaker (tapped in the media controls).
pub fn request_control(entity_id: String) {
    let mut control = CONTROL.lock();
    let seq = control.as_ref().map_or(1, |(_, seq)| seq + 1);
    *control = Some((entity_id, seq));
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default()
}

fn new_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

/// Load the session from `dir` once per process. The device name goes into the token's name
/// in Music Assistant, so the person can tell devices apart.
pub fn init(dir: PathBuf, device_name: String) {
    SESSION.get_or_init(|| {
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let path = dir.join("session.json");
        let mut stored: Stored = std::fs::read_to_string(&path)
            .ok()
            .and_then(|text| serde_json::from_str(&text).ok())
            .unwrap_or_default();
        let fresh = stored.device_id.is_empty();
        if fresh {
            stored.device_id = new_id();
        }
        let session = Session {
            path,
            device_name,
            stored: Mutex::new(stored),
            pending: Mutex::new(None),
            busy: Mutex::new(None),
            last_error: Mutex::new(None),
        };
        if fresh {
            session.save();
        }
        std::thread::Builder::new()
            .name("mixtape-session".into())
            .spawn(|| {
                loop {
                    if let Some(session) = SESSION.get() {
                        session.maintain();
                    }
                    std::thread::sleep(MAINTAIN_EVERY);
                }
            })
            .expect("spawn session thread");
        session
    });
}

fn session() -> Result<&'static Session, Error> {
    SESSION.get().ok_or_else(|| "Sitzung noch nicht bereit".to_string())
}

/// The Sendspin endpoints from the Music Assistant access, empty when signed out.
pub fn endpoints() -> Vec<mixtape_core::Endpoint> {
    let Some(session) = SESSION.get() else {
        return Vec::new();
    };
    session.endpoints()
}

/// What the UI shows: signed in or not, as whom, and what is going on.
pub fn status_json() -> String {
    let Some(session) = SESSION.get() else {
        return json!({ "ready": false }).to_string();
    };
    let stored = session.stored.lock().clone();
    let core = mixtape_core::status();
    let stored_minutes = core.local.then_some(core.stored_minutes);
    json!({
        "ready": true,
        "signed_in": stored.ha.is_some() && stored.ma.is_some(),
        "ha_url": stored.ha.as_ref().map(|ha| ha.url.clone()).or(stored.last_url.clone()),
        "ha_urls": stored.ha.as_ref().map(|ha| ha.urls.clone()),
        "user": stored.ha.as_ref().and_then(|ha| ha.user.clone()),
        "ma_expires_at": stored.ma.as_ref().and_then(|ma| ma.expires_at),
        "endpoints": stored.ma.as_ref().map(|ma| ma.endpoints.clone()),
        "device_name": session.device_name,
        "sendspin_id": mixtape_core::sendspin_id(),
        "buffer_minutes": mixtape_core::buffer_minutes(),
        "pause_minutes": mixtape_core::pause_minutes(),
        "stored_minutes": stored_minutes,
        "control": CONTROL.lock().as_ref().map(|(entity_id, seq)| json!({ "entity_id": entity_id, "seq": seq })),
        "busy": *session.busy.lock(),
        "error": session.last_error.lock().clone(),
    })
    .to_string()
}

/// Whether this phone plays together with other speakers right now: Some(true) in a group,
/// Some(false) alone, None when Mixtape cannot tell (not signed in, unreachable, unknown player).
/// Asked when something interrupts the music: alone the music pauses, in a group only the
/// phone goes quiet.
pub fn grouped() -> Option<bool> {
    let session = SESSION.get()?;
    let sendspin_id = mixtape_core::sendspin_id()?;
    let (base, token) = session.access_token().ok()?;
    let answers = ha_ws_within(
        &base,
        &token,
        vec![json!({ "type": "cloudless_mixtape/app/player", "sendspin_id": sendspin_id })],
        Duration::from_secs(5),
    )
    .map_err(|e| log::warn!("group of this phone unknown: {e}"))
    .ok()?;
    let answer = answers.first()?;
    if answer.is_null() {
        return None;
    }
    let members = answer["group_members"].as_array().map_or(0, Vec::len);
    Some(members > 1)
}

/// The Home Assistant address to use and a valid access token, refreshed when needed.
pub fn access() -> Result<(String, String), Error> {
    session()?.access_token()
}

/// A valid Home Assistant access token for the card's own connection, with the address to
/// use and when it runs out (Unix seconds). The refresh token never leaves the core.
pub fn access_json() -> Result<String, Error> {
    let session = session()?;
    let (url, token) = session.access_token()?;
    let expires = session.stored.lock().ha.as_ref().map(|ha| ha.access_expires).unwrap_or_default();
    Ok(json!({ "url": url, "access_token": token, "expires": expires }).to_string())
}

/// Check the address and remember a login. Returns the address of Home Assistant's login page.
pub fn begin_login(address: &str) -> Result<String, Error> {
    begin_login_from(address, None)
}

/// Like [`begin_login`], for a page this device serves itself: `own` is that page's origin on
/// the device (`http://127.0.0.1:…`), and Home Assistant sends the browser back to `own` + `/auth`.
/// Home Assistant accepts a client on the device itself, or on an address of the home network,
/// without fetching anything. The code travels through a browser and maybe the home network, so
/// it is of no use without the verifier, which stays here.
pub fn begin_login_from(address: &str, own: Option<&str>) -> Result<String, Error> {
    let session = session()?;
    let url = normalize(address)?;
    session.set_busy(Some("Home Assistant wird gesucht"));
    let checked = check_home_assistant(&url);
    session.set_busy(None);
    if let Err(e) = checked {
        session.fail(e.clone());
        return Err(e);
    }
    let (client_id, redirect) = match own {
        Some(own) => (format!("{own}/"), format!("{own}/auth")),
        None => (format!("{url}{CLIENT_PATH}"), format!("{url}{REDIRECT_PATH}")),
    };
    let state = new_id();
    let mut authorize = format!(
        "{url}/auth/authorize?response_type=code&client_id={}&redirect_uri={}&state={state}",
        encode(&client_id),
        encode(&redirect),
    );
    let verifier = own.map(|_| format!("{}{}", new_id(), new_id()));
    if let Some(verifier) = &verifier {
        authorize.push_str(&format!("&code_challenge={}&code_challenge_method=S256", challenge(verifier)));
    }
    *session.pending.lock() = Some(Pending {
        url,
        client_id,
        redirect,
        verifier,
        state,
    });
    *session.last_error.lock() = None;
    Ok(authorize)
}

/// Whether a navigation is Home Assistant's redirect after the login. Then it returns the code,
/// and the WebView must not load the address.
pub fn catch_redirect(address: &str) -> Option<Result<String, Error>> {
    let session = SESSION.get()?;
    let pending = session.pending.lock();
    let pending = pending.as_ref()?;
    let rest = address.strip_prefix(pending.redirect.as_str())?;
    let query = rest.strip_prefix('?').unwrap_or("");
    let params: Vec<(String, String)> = url::form_urlencoded::parse(query.as_bytes())
        .into_owned()
        .collect();
    let get = |key: &str| params.iter().find(|(k, _)| k == key).map(|(_, v)| v.clone());
    if get("state").as_deref() != Some(pending.state.as_str()) {
        return Some(Err("Antwort von Home Assistant passt nicht zur Anmeldung".into()));
    }
    Some(get("code").ok_or_else(|| "Home Assistant hat keinen Code geschickt".to_string()))
}

/// Exchange the code, ask Home Assistant who signed in and where it lives, and get the Music
/// Assistant access from Mixtape. Blocks; run it off the UI thread.
pub fn finish_login(code: &str) -> Result<(), Error> {
    let session = session()?;
    let result = session.finish_login(code);
    session.set_busy(None);
    if let Err(e) = &result {
        session.fail(e.clone());
    }
    result
}

/// A login that ended without a redirect (error page, back button) is forgotten.
pub fn cancel_login(reason: Option<String>) {
    if let Some(session) = SESSION.get() {
        *session.pending.lock() = None;
        if let Some(reason) = reason {
            session.fail(reason);
        }
    }
}

/// Sign out: Mixtape stops the Music Assistant token, Home Assistant the refresh token.
/// Locally everything is forgotten even when the server cannot be reached.
pub fn logout() -> Result<(), Error> {
    let session = session()?;
    session.set_busy(Some("Abmelden"));
    let device_id = session.stored.lock().device_id.clone();
    if let Ok((base, token)) = session.access_token() {
        let _ = ha_ws(
            &base,
            &token,
            vec![json!({ "type": "cloudless_mixtape/app/unregister", "device_id": device_id })],
        );
    }
    let ha = session.stored.lock().ha.clone();
    if let Some(ha) = ha {
        for base in candidates(&ha) {
            let revoked = agent()
                .post(&format!("{base}/auth/revoke"))
                .send_form([("token", ha.refresh_token.as_str())]);
            if revoked.is_ok() {
                break;
            }
        }
    }
    {
        let mut stored = session.stored.lock();
        stored.ha = None;
        stored.ma = None;
    }
    session.save();
    mixtape_core::set_endpoints(Vec::new());
    session.set_busy(None);
    Ok(())
}

impl Session {
    fn save(&self) {
        let text = serde_json::to_string_pretty(&*self.stored.lock()).unwrap_or_default();
        if let Some(dir) = self.path.parent() {
            let _ = std::fs::create_dir_all(dir);
        }
        let tmp = self.path.with_extension("json.tmp");
        if let Err(e) = std::fs::write(&tmp, text).and_then(|()| std::fs::rename(&tmp, &self.path)) {
            log::error!("cannot write {}: {e}", self.path.display());
        }
    }

    fn set_busy(&self, what: Option<&'static str>) {
        *self.busy.lock() = what;
    }

    fn fail(&self, error: String) {
        log::warn!("session: {error}");
        *self.last_error.lock() = Some(error);
    }

    fn endpoints(&self) -> Vec<mixtape_core::Endpoint> {
        let stored = self.stored.lock();
        let Some(ma) = &stored.ma else {
            return Vec::new();
        };
        ma.endpoints
            .iter()
            .map(|url| mixtape_core::Endpoint {
                url: url.clone(),
                token: Some(ma.token.clone()),
            })
            .collect()
    }

    fn finish_login(&self, code: &str) -> Result<(), Error> {
        let Some(pending) = self.pending.lock().take() else {
            return Err("Keine Anmeldung offen".into());
        };
        self.set_busy(Some("Anmeldung wird abgeschlossen"));
        let mut form = vec![
            ("grant_type", "authorization_code"),
            ("code", code),
            ("client_id", pending.client_id.as_str()),
        ];
        if let Some(verifier) = &pending.verifier {
            form.push(("code_verifier", verifier));
        }
        let reply = token_request(&pending.url, &form)?;
        let refresh_token = reply["refresh_token"]
            .as_str()
            .ok_or("Home Assistant hat kein Erneuerungstoken geschickt")?
            .to_string();
        let access_token = reply["access_token"].as_str().unwrap_or_default().to_string();
        let expires = now() + reply["expires_in"].as_u64().unwrap_or(1800);

        self.set_busy(Some("Mixtape wird gefragt"));
        let answers = ha_ws(
            &pending.url,
            &access_token,
            vec![json!({ "type": "get_config" }), json!({ "type": "auth/current_user" })],
        )?;
        let mut urls = Vec::new();
        for key in ["internal_url", "external_url"] {
            if let Some(url) = answers[0][key].as_str().and_then(|u| normalize(u).ok()) {
                if url != pending.url && !urls.contains(&url) {
                    urls.push(url);
                }
            }
        }
        let user = answers[1]["name"].as_str().map(str::to_string);
        self.stored.lock().last_url = None;
        self.stored.lock().ha = Some(HaAuth {
            url: pending.url,
            client_id: pending.client_id,
            refresh_token,
            access_token: Some(access_token),
            access_expires: expires,
            access_url: None,
            urls,
            user,
        });
        self.save();
        self.register()
    }

    /// A valid Home Assistant access token and the address that answered, refreshed when needed.
    fn access_token(&self) -> Result<(String, String), Error> {
        let ha = self.stored.lock().ha.clone().ok_or("Nicht angemeldet")?;
        if let Some(token) = &ha.access_token {
            if ha.access_expires > now() + 60 {
                let mut base = ha.access_url.clone().unwrap_or_else(|| ha.url.clone());
                if RECHECK_ADDRESS.swap(false, Ordering::SeqCst) {
                    match reachable(&ha, token) {
                        Some(found) => {
                            if found != base {
                                log::info!("Home Assistant now via {found}");
                                if let Some(stored) = self.stored.lock().ha.as_mut() {
                                    stored.access_url = Some(found.clone());
                                }
                                self.save();
                            }
                            base = found;
                        }
                        // nothing answers yet (the new network may not be up): look again next time
                        None => RECHECK_ADDRESS.store(true, Ordering::SeqCst),
                    }
                }
                return Ok((base, token.clone()));
            }
        }
        let mut last = String::from("Home Assistant nicht erreichbar");
        for base in candidates(&ha) {
            match token_request(
                &base,
                &[
                    ("grant_type", "refresh_token"),
                    ("refresh_token", &ha.refresh_token),
                    ("client_id", &ha.client_id),
                ],
            ) {
                Ok(reply) => {
                    let token = reply["access_token"]
                        .as_str()
                        .ok_or("Home Assistant hat kein Zugangstoken geschickt")?
                        .to_string();
                    let expires = now() + reply["expires_in"].as_u64().unwrap_or(1800);
                    if let Some(stored) = self.stored.lock().ha.as_mut() {
                        stored.access_token = Some(token.clone());
                        stored.access_expires = expires;
                        stored.access_url = Some(base.clone());
                    }
                    self.save();
                    return Ok((base, token));
                }
                // Home Assistant blocked the login (revoked in the profile, user removed): the
                // person has to sign in again. The music keeps its own Music Assistant access
                // until then; a new login replaces it.
                Err(TokenError::Refused(e)) => {
                    {
                        let mut stored = self.stored.lock();
                        if let Some(ha) = stored.ha.take() {
                            stored.last_url = Some(ha.url);
                        }
                    }
                    self.save();
                    self.fail(e.clone());
                    return Err(e);
                }
                Err(TokenError::Unreachable(e)) => last = e,
            }
        }
        Err(last)
    }

    /// Get a (new) Music Assistant token from Mixtape and hand the endpoints to the core.
    fn register(&self) -> Result<(), Error> {
        let (base, token) = self.access_token()?;
        let device_id = self.stored.lock().device_id.clone();
        let answers = ha_ws(
            &base,
            &token,
            vec![json!({
                "type": "cloudless_mixtape/app/register",
                "device_id": device_id,
                "name": self.device_name,
            })],
        )?;
        let reply = &answers[0];
        let ma = MaAccess {
            token: reply["token"]
                .as_str()
                .ok_or("Mixtape hat kein Token geschickt")?
                .to_string(),
            expires_at: reply["expires_at"].as_u64(),
            renew_after: reply["renew_after"].as_u64(),
            endpoints: reply["endpoints"]
                .as_array()
                .map(|list| list.iter().filter_map(|e| e.as_str().map(str::to_string)).collect())
                .unwrap_or_default(),
        };
        if ma.endpoints.is_empty() {
            return Err("Mixtape kennt keine Adresse von Music Assistant".into());
        }
        self.stored.lock().ma = Some(ma);
        self.save();
        *self.last_error.lock() = None;
        log::info!("Music Assistant access from Mixtape received");
        mixtape_core::set_endpoints(self.endpoints());
        Ok(())
    }

    /// Renew the Music Assistant token when it is due. Failing is fine: it is tried again later
    /// and the old token still works for weeks.
    fn maintain(&self) {
        let due = {
            let stored = self.stored.lock();
            stored.ha.is_some()
                && match &stored.ma {
                    None => true,
                    Some(ma) => ma.renew_after.is_some_and(|t| now() >= t),
                }
        };
        if due {
            log::info!("renewing the Music Assistant access");
            if let Err(e) = self.register() {
                log::warn!("renewal failed, trying again later: {e}");
            }
        }
    }
}

/// `https://host[:port]` without path; `http://` only when written out.
fn normalize(address: &str) -> Result<String, Error> {
    let address = address.trim();
    let with_scheme = if address.contains("://") {
        address.to_string()
    } else {
        format!("https://{address}")
    };
    let parsed = url::Url::parse(&with_scheme).map_err(|_| format!("Ungültige Adresse: {address}"))?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err(format!("Ungültige Adresse: {address}"));
    }
    Ok(parsed.origin().ascii_serialization())
}

/// The PKCE challenge for a verifier (S256).
fn challenge(verifier: &str) -> String {
    use base64::Engine as _;
    let digest = ring::digest::digest(&ring::digest::SHA256, verifier.as_bytes());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(digest)
}

fn encode(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

/// The addresses to try: the one signed in with first, then Home Assistant's own.
fn candidates(ha: &HaAuth) -> Vec<String> {
    let mut list = vec![ha.url.clone()];
    for url in &ha.urls {
        if !list.contains(url) {
            list.push(url.clone());
        }
    }
    list
}

/// The first of the addresses that answers with this access token, in the usual order.
fn reachable(ha: &HaAuth, token: &str) -> Option<String> {
    candidates(ha).into_iter().find(|base| {
        agent()
            .get(&format!("{base}/api/"))
            .header("Authorization", &format!("Bearer {token}"))
            .config()
            .timeout_global(Some(Duration::from_secs(4)))
            .build()
            .call()
            .is_ok_and(|response| response.status().is_success())
    })
}

/// A GET from Home Assistant with the person's token, e.g. a cover from its image proxy, which
/// the page cannot fetch itself (no CORS for the app's origin). An address from the path on uses
/// the current Home Assistant address. Other hosts are refused: the token stays with HA.
pub fn ha_get(address: &str, limit: u64) -> Result<Vec<u8>, Error> {
    let session = session()?;
    let (base, token) = session.access_token()?;
    let address = if address.starts_with('/') { format!("{base}{address}") } else { address.to_string() };
    let target = url::Url::parse(&address).map_err(|e| format!("{address}: {e}"))?;
    let own = session.stored.lock().ha.as_ref().map(candidates).unwrap_or_default();
    if !own.iter().any(|b| url::Url::parse(b).is_ok_and(|b| b.origin() == target.origin())) {
        return Err(format!("{} is not Home Assistant", target.origin().ascii_serialization()));
    }
    let mut response = agent()
        .get(target.as_str())
        .header("Authorization", &format!("Bearer {token}"))
        .call()
        .map_err(|e| format!("{}: {e}", target.path()))?;
    if !response.status().is_success() {
        return Err(format!("{}: {}", target.path(), response.status()));
    }
    response
        .body_mut()
        .with_config()
        .limit(limit)
        .read_to_vec()
        .map_err(|e| format!("{}: {e}", target.path()))
}

/// A plain GET, e.g. for the card Home Assistant serves; at most `limit` bytes.
pub fn http_get(url: &str, limit: u64) -> Result<Vec<u8>, Error> {
    let mut response = agent().get(url).call().map_err(|e| format!("{url}: {e}"))?;
    if !response.status().is_success() {
        return Err(format!("{url}: {}", response.status()));
    }
    response
        .body_mut()
        .with_config()
        .limit(limit)
        .read_to_vec()
        .map_err(|e| format!("{url}: {e}"))
}

#[allow(deprecated)] // ring has no post-quantum key exchange; aws-lc-rs would need C++ and cmake
fn agent() -> ureq::Agent {
    static AGENT: OnceLock<ureq::Agent> = OnceLock::new();
    AGENT
        .get_or_init(|| {
            let tls = ureq::tls::TlsConfig::builder()
                .provider(ureq::tls::TlsProvider::Rustls)
                .root_certs(ureq::tls::RootCerts::WebPki)
                .unversioned_rustls_crypto_provider(Arc::new(rustls::crypto::ring::default_provider()))
                .build();
            ureq::Agent::config_builder()
                .timeout_global(Some(Duration::from_secs(10)))
                .http_status_as_error(false)
                .tls_config(tls)
                .build()
                .into()
        })
        .clone()
}

/// Whether a Home Assistant answers at the address.
fn check_home_assistant(url: &str) -> Result<(), Error> {
    let mut response = agent()
        .get(&format!("{url}/auth/providers"))
        .call()
        .map_err(|e| format!("{url} ist nicht erreichbar: {e}"))?;
    let body: Value = response.body_mut().read_json().unwrap_or(Value::Null);
    let looks_right = response.status().is_success()
        && (body.is_array() || body.get("providers").is_some_and(Value::is_array));
    if looks_right {
        Ok(())
    } else {
        Err(format!("Unter {url} antwortet kein Home Assistant"))
    }
}

enum TokenError {
    Unreachable(String),
    Refused(String),
}

impl From<TokenError> for String {
    fn from(error: TokenError) -> Self {
        match error {
            TokenError::Unreachable(e) | TokenError::Refused(e) => e,
        }
    }
}

fn token_request(base: &str, form: &[(&str, &str)]) -> Result<Value, TokenError> {
    let mut response = agent()
        .post(&format!("{base}/auth/token"))
        .send_form(form.iter().copied())
        .map_err(|e| TokenError::Unreachable(format!("{base} ist nicht erreichbar: {e}")))?;
    let status = response.status();
    let body: Value = response.body_mut().read_json().unwrap_or(Value::Null);
    if status.is_success() {
        Ok(body)
    } else if body["error"] == "invalid_grant" || status.as_u16() == 401 {
        // Only Home Assistant's own answer counts as blocked; a proxy's 403 or 404 does not.
        Err(TokenError::Refused(
            "Home Assistant hat die Anmeldung dieses Geräts gesperrt. Bitte melde dich neu an.".into(),
        ))
    } else if status.is_client_error() {
        let reason = body["error_description"].as_str().or(body["error"].as_str()).unwrap_or("abgelehnt");
        Err(TokenError::Unreachable(format!("{base} lehnt ab ({status}: {reason})")))
    } else {
        Err(TokenError::Unreachable(format!("{base} antwortet mit {status}")))
    }
}

/// Send commands over Home Assistant's websocket, one after the other, and return their results.
fn ha_ws(base: &str, token: &str, commands: Vec<Value>) -> Result<Vec<Value>, Error> {
    ha_ws_within(base, token, commands, Duration::from_secs(20))
}

fn ha_ws_within(base: &str, token: &str, commands: Vec<Value>, limit: Duration) -> Result<Vec<Value>, Error> {
    let url = format!(
        "{}/api/websocket",
        base.replacen("https://", "wss://", 1).replacen("http://", "ws://", 1)
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| e.to_string())?;
    runtime.block_on(async move {
        let run = async {
            let (mut ws, _) = tokio_tungstenite::connect_async(url.as_str())
                .await
                .map_err(|e| format!("{base} ist nicht erreichbar: {e}"))?;
            receive_text(&mut ws).await?; // auth_required
            let auth = json!({ "type": "auth", "access_token": token });
            ws.send(WsMessage::Text(auth.to_string().into()))
                .await
                .map_err(|e| e.to_string())?;
            let mut results = Vec::new();
            let reply = receive_text(&mut ws).await?;
            if reply["type"] != "auth_ok" {
                return Err("Home Assistant hat den Zugang abgelehnt".to_string());
            }
            for (index, mut command) in commands.into_iter().enumerate() {
                let id = index as u64 + 1;
                command["id"] = json!(id);
                ws.send(WsMessage::Text(command.to_string().into()))
                    .await
                    .map_err(|e| e.to_string())?;
                loop {
                    let reply = receive_text(&mut ws).await?;
                    if reply["id"].as_u64() != Some(id) || reply["type"] != "result" {
                        continue;
                    }
                    if reply["success"] == true {
                        results.push(reply["result"].clone());
                        break;
                    }
                    let message = reply["error"]["message"].as_str().unwrap_or("Fehler");
                    let code = reply["error"]["code"].as_str().unwrap_or("");
                    return Err(if code == "unknown_command" {
                        "Mixtape auf dem Home Assistant ist zu alt für die App".to_string()
                    } else {
                        format!("{}: {message}", command["type"].as_str().unwrap_or("?"))
                    });
                }
            }
            let _ = ws.close(None).await;
            Ok(results)
        };
        tokio::time::timeout(limit, run)
            .await
            .map_err(|_| format!("{base} antwortet nicht"))?
    })
}

async fn receive_text<S>(ws: &mut S) -> Result<Value, Error>
where
    S: StreamExt<Item = Result<WsMessage, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    loop {
        match ws.next().await {
            Some(Ok(WsMessage::Text(text))) => {
                return serde_json::from_str(&text).map_err(|e| e.to_string());
            }
            Some(Ok(WsMessage::Close(_))) | None => {
                return Err("Home Assistant hat die Verbindung geschlossen".into());
            }
            Some(Ok(_)) => {}
            Some(Err(e)) => return Err(e.to_string()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn challenge_as_in_the_standard() {
        // RFC 7636, appendix B
        assert_eq!(
            challenge("dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        );
    }

    #[test]
    fn addresses_are_normalized() {
        assert_eq!(normalize("home.example.org").unwrap(), "https://home.example.org");
        assert_eq!(normalize(" https://home.example.org/lovelace/0 ").unwrap(), "https://home.example.org");
        assert_eq!(normalize("http://192.168.1.2:8123/").unwrap(), "http://192.168.1.2:8123");
        assert!(normalize("ftp://x").is_err());
        assert!(normalize("").is_err());
    }
}
