// The app page: the sign-in with Home Assistant, afterwards the Mixtape card as a page of its own.

import { Cache } from "./cache";
import { type Access, type AppHass, HassHost, type LocalState } from "./hass";

declare global {
  interface Window {
    __TAURI__?: { core: { invoke<T>(command: string, args?: Record<string, unknown>): Promise<T> } };
    /** Where the kept card is, if not at the app's own address scheme (the television). */
    MIXTAPE_CARD_ORIGIN?: string;
  }
}

interface SessionStatus {
  ready: boolean;
  signed_in?: boolean;
  ha_url?: string | null;
  user?: string | null;
  busy?: string | null;
  error?: string | null;
  device_name?: string;
  sendspin_id?: string | null;
  control?: { entity_id: string; seq: number } | null;
  buffer_minutes?: number;
  pause_minutes?: number;
  stored_minutes?: number | null;
  /** The device only plays the stream (the television): no Puffer, no letting go after a pause. */
  stream_only?: boolean;
}

/** What the card gets beside `hass` inside the app; see `MixtapeApp` in the card. */
interface MixtapeApp {
  sendspin_id: string | null;
  device_name: string;
  user: string | null;
  ha_url: string;
  sign_out(): Promise<void>;
  control: { entity_id: string; seq: number } | null;
  /** No connection to Home Assistant: the card shows what the phone keeps. */
  offline: boolean;
  /** Changes made without a connection that Mixtape does not have yet. */
  pending: number;
  /** Grows when kept data turned out outdated: the card shows the open view anew. */
  fresh: number;
  /** The Puffer: minutes of music kept ahead when the phone plays alone. */
  buffer_minutes?: number;
  /** Minutes in the Vorrat while the phone plays alone. */
  stored_minutes?: number;
  set_buffer_minutes?(minutes: number): Promise<void>;
  /** Minutes the phone stays connected after a pause; 0 means always. */
  pause_minutes?: number;
  set_pause_minutes?(minutes: number): Promise<void>;
  /** A picture from Home Assistant as an address of this page (blob:), readable in a canvas. */
  image_src(url: string): Promise<string>;
}

/** The card element, as the Mixtape bundle defines it. */
type Panel = HTMLElement & { hass?: AppHass & { mixtape_app?: MixtapeApp }; narrow?: boolean };

const invoke = window.__TAURI__?.core.invoke;
const $ = <T extends HTMLElement = HTMLElement>(id: string) => document.getElementById(id) as T;

let working = false;
let connecting = false;
let host: HassHost | undefined;
let panel: Panel | undefined;
let hass: AppHass | undefined;
let app: Omit<MixtapeApp, keyof LocalState> | undefined;
let local: LocalState = { offline: false, pending: 0, fresh: 0 };
let account = "";

/** Into the app's own long log. */
export function note(message: string): void {
  void invoke?.("app_log", { message }).catch(() => undefined);
}

/**
 * The card, as Home Assistant serves it: the copy kept on the phone at once, through the app's
 * own address scheme, or the one that came with the app before the first copy. A newer one is
 * fetched in the background; the card notices it and offers to reload.
 */
let cardLoading: Promise<void> | undefined;

function loadCard(): Promise<void> {
  cardLoading ??= (async () => {
    let version: string | null = null;
    try {
      version = await invoke!<string | null>("card_version");
    } catch {
      // The one in the app then.
    }
    const origin = window.MIXTAPE_CARD_ORIGIN ?? (navigator.userAgent.includes("Android") ? "http://mixtape.localhost" : "mixtape://localhost");
    const bundled: string = "./cloudless-mixtape-card.js?v=app";
    const kept = version ? `${origin}/card.js?v=${version}` : null;
    try {
      await import(kept ?? bundled);
      note(`card ${version ?? "from the app"} loaded`);
    } catch (err) {
      note(`kept card ${version} failed (${err}), the one in the app instead`);
      await import(bundled);
    }
    void invoke!<string>("card_refresh").then(
      (answer) => note(`card from Home Assistant: ${answer}`),
      (err) => note(`card from Home Assistant not fetched: ${err}`),
    );
  })();
  return cardLoading;
}

async function status(): Promise<SessionStatus> {
  return JSON.parse(await invoke!<string>("session_status"));
}

async function access(): Promise<Access> {
  return JSON.parse(await invoke!<string>("ha_access"));
}

function show(view: "signin" | "card" | "none"): void {
  $("signin").hidden = view !== "signin";
  $("card").hidden = view !== "card";
  document.body.classList.toggle("with-card", view === "card");
}

async function refresh(): Promise<void> {
  if (!invoke) {
    $("error").textContent = "Tauri-Brücke fehlt";
    return;
  }
  let s: SessionStatus;
  try {
    s = await status();
  } catch (err) {
    $("error").textContent = String(err);
    return;
  }
  if (!s.ready) {
    $("busy").textContent = "Startet …";
    return;
  }
  $("busy").textContent = s.busy ? `${s.busy} …` : "";
  if (s.signed_in) {
    updateApp(s);
    account = `${s.ha_url ?? ""}|${s.user ?? ""}`;
    if (!host && !connecting) void startCard();
    if (host) $("error").textContent = "";
  } else {
    stopCard();
    show("signin");
    const url = $<HTMLInputElement>("url");
    if (!url.value && s.ha_url) url.value = s.ha_url;
    $("error").textContent = s.error ?? "";
  }
  $<HTMLButtonElement>("go").disabled = working || !!s.busy;
}

async function startCard(): Promise<void> {
  connecting = true;
  $("busy").textContent = "Verbinde mit Home Assistant …";
  try {
    await loadCard();
    const next = new HassHost(await Cache.open(account), access, (fresh, state) => {
      hass = fresh;
      if (state.offline !== local.offline) note(state.offline ? "offline: showing kept data" : "online");
      if (state.pending !== local.pending) note(`${state.pending} changes waiting`);
      local = state;
      if (!panel) {
        panel = document.createElement("cloudless-mixtape-panel") as Panel;
        panel.narrow = false;
        $("card").replaceChildren(panel);
      }
      publish();
    });
    host = next;
    try {
      await next.start();
    } catch (err) {
      next.stop();
      host = undefined;
      throw err;
    }
    $("busy").textContent = "";
    $("error").textContent = "";
    $("retry").hidden = true;
    show("card");
  } catch (err) {
    // Unreachable or refused; the page offers to sign out and tries again by itself.
    $("busy").textContent = "";
    $("error").textContent = `Keine Verbindung zu Home Assistant: ${describe(err)}`;
    note(`no connection to Home Assistant and nothing kept: ${describe(err)}`);
    $("retry").hidden = false;
    setTimeout(() => (connecting = false), 10_000);
    return;
  }
  connecting = false;
}

/** The app's part of `hass`; a new object only when something in it changed. */
function updateApp(s: SessionStatus): void {
  const next = {
    sendspin_id: s.sendspin_id ?? null,
    device_name: s.device_name ?? "",
    user: s.user ?? null,
    ha_url: s.ha_url ?? "",
    buffer_minutes: s.stream_only ? undefined : s.buffer_minutes,
    pause_minutes: s.stream_only ? undefined : s.pause_minutes,
    // whole minutes, so the card is not redrawn for every second fetched
    stored_minutes: s.stored_minutes ? Math.round(s.stored_minutes) : undefined,
  };
  const control = s.control ?? null;
  const same =
    app &&
    Object.entries(next).every(([key, value]) => app![key as keyof typeof next] === value) &&
    app.control?.seq === control?.seq;
  if (same) return;
  const settings = s.stream_only ? {} : { set_buffer_minutes: setBufferMinutes, set_pause_minutes: setPauseMinutes };
  app = { ...next, ...settings, control, sign_out: signOut, image_src: imageSrc };
  publish();
}

function publish(): void {
  if (panel && hass && app) panel.hass = { ...hass, mixtape_app: { ...app, ...local } };
}

async function setBufferMinutes(minutes: number): Promise<void> {
  await invoke!("buffer_set", { minutes });
  note(`buffer set to ${minutes} minutes`);
}

/**
 * Pictures from Home Assistant, fetched by the app with the person's token: the page itself may
 * not ask Home Assistant (no CORS for the app's origin), and a picture shown straight from there
 * cannot be read in a canvas (the card's accent colour). The newest ones stay in memory.
 */
const IMAGES_KEPT = 60;
const images = new Map<string, Promise<string>>();

function imageSrc(url: string): Promise<string> {
  const kept = images.get(url);
  if (kept) {
    // newest last
    images.delete(url);
    images.set(url, kept);
    return kept;
  }
  const loading = invoke!<ArrayBuffer>("image_fetch", { url }).then((bytes) => URL.createObjectURL(new Blob([bytes])));
  images.set(url, loading);
  loading.catch(() => images.delete(url));
  while (images.size > IMAGES_KEPT) {
    const [oldest, src] = images.entries().next().value!;
    images.delete(oldest);
    void src.then(URL.revokeObjectURL, () => undefined);
  }
  return loading;
}

async function setPauseMinutes(minutes: number): Promise<void> {
  await invoke!("pause_set", { minutes });
  note(`connection after a pause set to ${minutes ? `${minutes} minutes` : "always"}`);
}

async function signOut(): Promise<void> {
  working = true;
  try {
    stopCard();
    await invoke!("logout");
    // Nothing of the account stays on the phone.
    await Cache.forget();
  } catch (err) {
    $("error").textContent = String(err);
  } finally {
    working = false;
    void refresh();
  }
}

function stopCard(): void {
  host?.stop();
  host = undefined;
  panel = undefined;
  hass = undefined;
  app = undefined;
  $("card").replaceChildren();
}

function describe(err: unknown): string {
  // home-assistant-js-websocket rejects with numeric codes.
  if (err === 1) return "nicht erreichbar";
  if (err === 2) return "Anmeldung abgelehnt";
  return err instanceof Error ? err.message : String(err);
}

$("go").addEventListener("click", async () => {
  working = true;
  $("error").textContent = "";
  try {
    await invoke!("login_start", { url: $<HTMLInputElement>("url").value });
  } catch (err) {
    $("error").textContent = String(err);
  } finally {
    working = false;
  }
});
$("url").addEventListener("keydown", (e) => {
  if (e.key === "Enter") $("go").click();
});
$("out").addEventListener("click", () => void signOut());

show("none");
setInterval(refresh, 1000);
void refresh();
