// A stand-in for Home Assistant's `hass` object, enough for the Mixtape card, that also works
// without a connection.
//
// The card normally lives in Home Assistant's frontend, which hands it `hass`. In the app this
// builds the same pieces on a websocket connection of its own, with the library Home
// Assistant's frontend uses. The access token comes from the Rust core, which keeps the refresh
// token to itself.
//
// Local first: what Mixtape answered once is kept on the phone and shown at once the next time,
// while a fresh answer loads in the background; when it differs, the card hears `fresh` and
// shows it. Without a connection the kept answers serve, and changes (ratings, tags, presets,
// playlists …) wait with their time until Mixtape can take them (`cloudless_mixtape/app/replay`).

import {
  Auth,
  type AuthData,
  type Connection,
  type HassEntities,
  callService,
  createConnection,
  getUser,
  subscribeEntities,
} from "home-assistant-js-websocket";

import { Cache, keyOf } from "./cache";

export interface AppHass {
  states: HassEntities;
  entities: Record<string, { device_id?: string | null; area_id?: string | null }>;
  devices: Record<string, { area_id?: string | null; model?: string | null; manufacturer?: string | null; name?: string | null }>;
  areas: Record<string, { name: string }>;
  language: string;
  user?: { id: string; name: string; is_admin: boolean; is_owner: boolean };
  connection: AppConnection;
  callWS<T>(message: Record<string, unknown>): Promise<T>;
  callService(domain: string, service: string, data?: Record<string, unknown>): Promise<unknown>;
  hassUrl(path?: string): string;
}

/** What the card hears beside `hass` about the connection and the kept data. */
export interface LocalState {
  offline: boolean;
  /** Changes made without a connection, not yet with Mixtape. */
  pending: number;
  /** Grows whenever a kept answer turned out outdated; the card shows the open view anew. */
  fresh: number;
}

export interface Access {
  url: string;
  access_token: string;
  /** Unix seconds. */
  expires: number;
}

/** Asks the core for a valid access token; it refreshes it when needed. */
export type AccessSource = () => Promise<Access>;

// Answers kept on the phone. Everything about the library, tags, presets and settings; not what
// only makes sense live (statistics, previews, queues, imports).
// Not the lyrics: they are asked for by player, so a kept answer would be the song before.
const READS = new Set(
  [
    "accounts",
    "app/player",
    "changes",
    "discover",
    "follow/list",
    "follow/settings",
    "follow/state",
    "former",
    "genres",
    "groups",
    "library/list",
    "library/open",
    "library/playlists",
    "library/recent",
    "library/search",
    "library_mode",
    "open_items",
    "profiles",
    "sources",
    "tags",
    "tags/state",
    "title",
    "unavailable",
    "unlinked",
  ].map((type) => `cloudless_mixtape/${type}`),
);

// Changes that may wait without a connection. Creating something new (tags, presets, playlists,
// follows) needs Mixtape's answer and stays online.
const LOCAL_WRITES = new Set(
  [
    "favorite",
    "former/delete",
    "former/restore",
    "follow/remove",
    "library/add",
    "library/add_to_playlist",
    "library/remove",
    "library/remove_from_playlist",
    "lyrics/offset",
    "playlists/change",
    "playlists/delete",
    "presets/delete",
    "presets/save",
    "rate",
    "settings/set",
    "tags/delete",
    "tags/save",
    "tags/set",
  ].map((type) => `cloudless_mixtape/${type}`),
);

/** Kept answers count as current this long; after that the next look fetches anew in the background. */
const FRESH_MS = 15_000;
const SNAPSHOT = "cloudless_mixtape/subscribe";

class OfflineError extends Error {
  code = "offline";
  constructor() {
    super("Keine Verbindung zu Home Assistant");
  }
}

/** Home Assistant's `Auth`, with the refresh done by the core instead of the browser. */
class CoreAuth extends Auth {
  constructor(
    access: Access,
    private readonly source: AccessSource,
  ) {
    super(toData(access));
  }

  /**
   * Asked before every (re)connect. Always "expired": the core hands out its valid token without
   * a round trip, and with it the address that answers now, e.g. the external one after the
   * phone left the home network.
   */
  override get expired(): boolean {
    return true;
  }

  override async refreshAccessToken(): Promise<void> {
    this.data = toData(await this.source());
  }

  override async revoke(): Promise<void> {
    // Signing out goes through the core, which revokes the refresh token.
  }
}

function toData(access: Access): AuthData {
  const expiresIn = Math.max(0, access.expires - Date.now() / 1000);
  return {
    hassUrl: access.url,
    clientId: null,
    // `Auth.expired` compares with this in milliseconds; a minute early, like the core.
    expires: (access.expires - 60) * 1000,
    refresh_token: "",
    access_token: access.access_token,
    expires_in: Math.round(expiresIn),
  };
}

interface Subscription {
  callback: (message: unknown) => void;
  message: Record<string, unknown>;
  unsubscribe?: () => void;
  closed: boolean;
}

/**
 * The connection the card sees. It stays the same object while the real one comes and goes, so
 * the card's subscriptions carry over; without a connection Mixtape's snapshot comes from the
 * phone.
 */
export class AppConnection {
  private real?: Connection;
  private subs = new Set<Subscription>();

  constructor(private readonly host: HassHost) {}

  get connected(): boolean {
    return !!this.real?.connected;
  }

  attach(real: Connection): void {
    this.real = real;
    for (const sub of this.subs) void this.subscribeReal(sub).catch((err) => console.warn("Mixtape: subscription", sub.message.type, err));
  }

  async subscribeMessage<T>(callback: (message: T) => void, message: Record<string, unknown>): Promise<() => void> {
    const sub: Subscription = { callback: callback as (message: unknown) => void, message, closed: false };
    // Without a connection only Mixtape's snapshot is there (kept); anything else fails and must
    // not come back to life on the next connection.
    if (!this.real && message.type !== SNAPSHOT) throw new OfflineError();
    this.subs.add(sub);
    if (this.real) {
      try {
        await this.subscribeReal(sub);
      } catch (err) {
        this.subs.delete(sub);
        throw err;
      }
    } else void this.host.keptSnapshot().then((snapshot) => snapshot && !sub.closed && sub.callback(snapshot));
    return () => {
      sub.closed = true;
      this.subs.delete(sub);
      sub.unsubscribe?.();
    };
  }

  private async subscribeReal(sub: Subscription): Promise<void> {
    sub.unsubscribe?.();
    const keep = sub.message.type === SNAPSHOT;
    sub.unsubscribe = await this.real!.subscribeMessage((message: unknown) => {
      if (keep) this.host.keepSnapshot(message);
      if (!sub.closed) sub.callback(message);
    }, sub.message as never);
  }
}

interface DisplayEntity {
  ei: string;
  di?: string;
  ai?: string;
}

interface DeviceEntry {
  id: string;
  area_id: string | null;
  model: string | null;
  manufacturer: string | null;
  name: string | null;
  name_by_user: string | null;
}

interface AreaEntry {
  area_id: string;
  name: string;
}

interface Kept {
  states: HassEntities;
  registries: Pick<AppHass, "entities" | "devices" | "areas">;
  language: string;
  user?: AppHass["user"];
  url: string;
}

const REGISTRY_EVENTS = ["entity_registry_updated", "device_registry_updated", "area_registry_updated"];
const RETRY_MS = 10_000;
/** The connection is pinged this often; without an answer in time it is built anew. A connection
 * on a network that is gone (Wi-Fi left) may otherwise hang without ever closing. */
const PING_MS = 30_000;
const PONG_MS = 10_000;

/**
 * Builds `hass` for the card and calls `onChange` with a new object whenever something the card
 * looks at changes, like the frontend does. Starts from what the phone keeps when Home Assistant
 * cannot be reached, and connects as soon as it can.
 */
export class HassHost {
  readonly connection = new AppConnection(this);
  local: LocalState = { offline: false, pending: 0, fresh: 0 };

  private real?: Connection;
  private states: HassEntities = {};
  private registries: Pick<AppHass, "entities" | "devices" | "areas"> = { entities: {}, devices: {}, areas: {} };
  private language = navigator.language.split("-")[0] || "en";
  private user?: AppHass["user"];
  private url = "";
  private snapshot: unknown;
  private retry?: ReturnType<typeof setTimeout>;
  private keepTimer?: ReturnType<typeof setTimeout>;
  private pinger?: ReturnType<typeof setInterval>;
  private stopped = false;
  private replaying = false;

  constructor(
    private readonly cache: Cache,
    private readonly source: AccessSource,
    private readonly onChange: (hass: AppHass, local: LocalState) => void,
  ) {}

  /** Resolves once there is something to show: live, or what the phone keeps. Rejects when neither. */
  async start(): Promise<void> {
    this.local.pending = (await this.cache.pending()).length;
    try {
      await this.connect();
    } catch (err) {
      const kept = await this.cache.getMeta<Kept>("hass");
      if (!kept) throw err;
      Object.assign(this, { states: kept.states, registries: kept.registries, language: kept.language, user: kept.user, url: kept.url });
      this.setOffline(true);
      this.scheduleRetry();
    }
  }

  stop(): void {
    this.stopped = true;
    clearTimeout(this.retry);
    clearTimeout(this.keepTimer);
    clearInterval(this.pinger);
    this.real?.close();
  }

  /** Ping the live connection now and then; a silent one is built anew. */
  private watch(real: Connection): void {
    clearInterval(this.pinger);
    this.pinger = setInterval(() => {
      if (this.stopped || this.real !== real || !real.connected) return;
      const timeout = new Promise<never>((_, reject) => setTimeout(() => reject(new Error("no pong")), PONG_MS));
      Promise.race([real.ping(), timeout]).catch(() => {
        if (this.stopped || this.real !== real) return;
        console.warn("Mixtape: Home Assistant silent, connecting anew");
        real.reconnect(true);
      });
    }, PING_MS);
  }

  private scheduleRetry(): void {
    clearTimeout(this.retry);
    if (this.stopped) return;
    this.retry = setTimeout(() => {
      this.connect().catch(() => this.scheduleRetry());
    }, RETRY_MS);
  }

  private async connect(): Promise<void> {
    const auth = new CoreAuth(await this.source(), this.source);
    const real = await createConnection({ auth });
    if (this.stopped) {
      real.close();
      return;
    }
    try {
      await this.setUp(real, auth);
    } catch (err) {
      // Half set up: let this one go, the next attempt opens a new one.
      if (this.real === real) this.real = undefined;
      real.close();
      throw err;
    }
  }

  private async setUp(real: Connection, auth: CoreAuth): Promise<void> {
    this.real = real;
    this.url = auth.data.hassUrl;

    real.addEventListener("disconnected", () => this.setOffline(true));
    real.addEventListener("ready", async () => {
      // the address may have changed with the network (see CoreAuth.expired)
      this.url = auth.data.hassUrl;
      this.setOffline(false);
      this.language = await loadLanguage(real);
      this.user = (await getUser(real).catch(() => undefined)) ?? this.user;
      await this.loadRegistries().catch((err) => console.warn("registries", err));
      void this.replay();
    });

    this.language = await loadLanguage(real);
    this.user = await getUser(real).catch(() => this.user);

    // Registry changes come in bursts; one reload after the last one is enough.
    let reload: ReturnType<typeof setTimeout> | undefined;
    for (const event of REGISTRY_EVENTS) {
      await real.subscribeEvents(() => {
        clearTimeout(reload);
        reload = setTimeout(() => this.loadRegistries().catch((err) => console.warn("registries", err)), 500);
      }, event);
    }
    await this.loadRegistries();
    await new Promise<void>((resolve) => {
      subscribeEntities(real, (entities) => {
        this.states = entities;
        this.publish();
        resolve();
      });
    });
    this.connection.attach(real);
    this.watch(real);
    this.setOffline(false);
    void this.replay();
  }

  private setOffline(offline: boolean): void {
    if (this.local.offline === offline) return;
    this.local = { ...this.local, offline };
    this.publish();
  }

  private async loadRegistries(): Promise<void> {
    const real = this.real!;
    const [display, devices, areas] = await Promise.all([
      real.sendMessagePromise<{ entities: DisplayEntity[] }>({ type: "config/entity_registry/list_for_display" }),
      real.sendMessagePromise<DeviceEntry[]>({ type: "config/device_registry/list" }),
      real.sendMessagePromise<AreaEntry[]>({ type: "config/area_registry/list" }),
    ]);
    this.registries = {
      entities: Object.fromEntries(display.entities.map((e) => [e.ei, { device_id: e.di ?? null, area_id: e.ai ?? null }])),
      devices: Object.fromEntries(
        devices.map((d) => [d.id, { area_id: d.area_id, model: d.model, manufacturer: d.manufacturer, name: d.name_by_user ?? d.name }]),
      ),
      areas: Object.fromEntries(areas.map((a) => [a.area_id, { name: a.name }])),
    };
    this.publish();
  }

  private publish(): void {
    const hass: AppHass = {
      states: this.states,
      ...this.registries,
      language: this.language,
      user: this.user,
      connection: this.connection,
      callWS: <T>(message: Record<string, unknown>) => this.callWS(message) as Promise<T>,
      callService: (domain, service, data) => {
        if (!this.online) return Promise.reject(new OfflineError());
        return callService(this.real!, domain, service, data);
      },
      hassUrl: (path = "") => this.url.replace(/\/$/, "") + path,
    };
    this.onChange(hass, this.local);
    if (!this.local.offline) this.keepSoon();
  }

  /** What the card needs to start without a connection, kept now and then. */
  private keepSoon(): void {
    if (this.keepTimer) return;
    this.keepTimer = setTimeout(() => {
      this.keepTimer = undefined;
      const players = Object.fromEntries(Object.entries(this.states).filter(([id]) => id.startsWith("media_player.")));
      const entities = Object.fromEntries(Object.entries(this.registries.entities).filter(([id]) => id.startsWith("media_player.")));
      const kept: Kept = {
        states: players,
        registries: { ...this.registries, entities },
        language: this.language,
        user: this.user,
        url: this.url,
      };
      void this.cache.putMeta("hass", kept);
    }, 20_000);
  }

  keepSnapshot(snapshot: unknown): void {
    this.snapshot = snapshot;
    void this.cache.putMeta("snapshot", snapshot);
  }

  async keptSnapshot(): Promise<unknown> {
    return this.snapshot ?? (await this.cache.getMeta("snapshot"));
  }

  private get online(): boolean {
    return !!this.real?.connected;
  }

  private send<T>(message: Record<string, unknown>): Promise<T> {
    return this.real!.sendMessagePromise<T>(message as never);
  }

  // ------------------------------------------------------------------ Mixtape's commands

  private async callWS(message: Record<string, unknown>): Promise<unknown> {
    const type = String(message.type ?? "");
    if (READS.has(type)) return this.read(message);
    if (LOCAL_WRITES.has(type)) return this.write(message);
    if (!this.online) throw new OfflineError();
    return this.send(message);
  }

  private async read(message: Record<string, unknown>): Promise<unknown> {
    const key = keyOf(message);
    const kept = await this.cache.get(key);
    if (!this.online) {
      if (kept) return kept.result;
      if (message.type === "cloudless_mixtape/library/search") return this.searchKept(String(message.query ?? ""), Number(message.limit ?? 8));
      throw new OfflineError();
    }
    if (kept) {
      if (Date.now() - kept.at > FRESH_MS) void this.revalidate(message, key, kept.result);
      return kept.result;
    }
    const result = await this.send(message);
    void this.cache.put(key, result);
    return result;
  }

  private async revalidate(message: Record<string, unknown>, key: string, old: unknown): Promise<void> {
    try {
      const result = await this.send(message);
      await this.cache.put(key, result);
      if (JSON.stringify(result) !== JSON.stringify(old)) this.bumpFresh();
    } catch {
      // The kept answer stays; the next look tries again.
    }
  }

  private bumpFresh(): void {
    this.local = { ...this.local, fresh: this.local.fresh + 1 };
    this.publish();
  }

  private async write(message: Record<string, unknown>): Promise<unknown> {
    const resolved = await this.resolveTarget(message);
    // The phone shows the change at once, also in what it keeps.
    void this.patchKept(resolved);
    if (this.online) {
      try {
        return await this.send(resolved);
      } catch (err) {
        if (this.online) throw err;
        // The connection went during the call: it waits like any change without a connection.
      }
    }
    await this.cache.enqueue({ at: Math.floor(Date.now() / 1000), message: resolved });
    this.local = { ...this.local, pending: this.local.pending + 1 };
    this.publish();
    return null;
  }

  /** A change for "the song on this player" names the song itself, so it can wait. */
  private async resolveTarget(message: Record<string, unknown>): Promise<Record<string, unknown>> {
    if (!("player_id" in message) || "song_id" in message || "uri" in message) return message;
    if (this.online) return message;
    const snapshot = (await this.keptSnapshot()) as { players?: { player_id: string; song?: { song_id: number | null; uri: string } | null }[] } | undefined;
    const song = snapshot?.players?.find((player) => player.player_id === message.player_id)?.song;
    if (!song) throw new OfflineError();
    const { player_id: _player, ...rest } = message;
    return song.song_id ? { ...rest, song_id: song.song_id } : { ...rest, uri: song.uri };
  }

  /** Ratings, hearts and tags show in every kept answer and in the kept snapshot right away. */
  private async patchKept(message: Record<string, unknown>): Promise<void> {
    const patcher = songPatcher(message);
    if (!patcher) return;
    await this.cache.patchAll(patcher);
    const snapshot = await this.keptSnapshot();
    if (snapshot && patcher(snapshot)) await this.cache.putMeta("snapshot", snapshot);
  }

  /** Changes made without a connection go to Mixtape, oldest first. */
  private async replay(): Promise<void> {
    if (this.replaying || !this.online) return;
    this.replaying = true;
    try {
      const pending = await this.cache.pending();
      if (!pending.length) return;
      const result = await this.send<{ applied?: number; skipped?: number }>({
        type: "cloudless_mixtape/app/replay",
        changes: pending.map((entry) => ({ at: entry.at, message: entry.message })),
      });
      await this.cache.dequeue(pending.map((entry) => entry.seq!));
      console.info("Mixtape: changes handed over", result);
      this.local = { ...this.local, pending: Math.max(0, this.local.pending - pending.length) };
      this.bumpFresh();
    } catch (err) {
      console.warn("Mixtape: changes wait", err);
    } finally {
      this.replaying = false;
    }
  }

  /** Without a connection a new search looks through everything the phone has seen. */
  private async searchKept(query: string, limit: number): Promise<Record<string, unknown[]>> {
    const words = query.toLocaleLowerCase().split(/\s+/).filter(Boolean);
    const found: Record<string, Map<string, Record<string, unknown>>> = {
      track: new Map(),
      album: new Map(),
      artist: new Map(),
      playlist: new Map(),
    };
    const visit = (value: unknown): void => {
      if (Array.isArray(value)) return value.forEach(visit);
      if (!value || typeof value !== "object") return;
      const item = value as Record<string, unknown>;
      const type = item.media_type as string | undefined;
      if (type && type in found && typeof item.uri === "string" && typeof item.title === "string") {
        const text = [item.title, ...((item.artists as string[]) ?? []), item.album ?? ""].join(" ").toLocaleLowerCase();
        if (words.every((word) => text.includes(word)) && found[type].size < limit) found[type].set(item.uri, item);
      }
      Object.values(item).forEach(visit);
    };
    (await this.cache.all()).forEach(visit);
    return Object.fromEntries(Object.entries(found).map(([type, items]) => [type, [...items.values()]]));
  }
}

/** A function that writes a rating, heart or tags into every song it finds; true if it changed one. */
function songPatcher(message: Record<string, unknown>): ((value: unknown) => boolean) | null {
  const type = message.type;
  const ids = new Set<number>([message.song_id, ...((message.song_ids as number[]) ?? [])].filter((id): id is number => typeof id === "number"));
  const uris = new Set<string>([message.uri, ...((message.uris as string[]) ?? [])].filter((uri): uri is string => typeof uri === "string"));
  let apply: ((song: Record<string, unknown>) => void) | null = null;
  if (type === "cloudless_mixtape/rate") apply = (song) => (song.rating = message.rating);
  else if (type === "cloudless_mixtape/favorite") apply = (song) => (song.favorite = message.favorite);
  else if (type === "cloudless_mixtape/tags/set") {
    const add = (message.add as number[]) ?? [];
    const remove = new Set((message.remove as number[]) ?? []);
    apply = (song) => (song.tags = [...new Set([...((song.tags as number[]) ?? []).filter((id) => !remove.has(id)), ...add])]);
  }
  if (!apply || (!ids.size && !uris.size)) return null;
  const change = apply;
  const walk = (value: unknown): boolean => {
    if (Array.isArray(value)) return value.map(walk).some(Boolean);
    if (!value || typeof value !== "object") return false;
    const item = value as Record<string, unknown>;
    let changed = false;
    const isSong = (typeof item.song_id === "number" && ids.has(item.song_id)) || (typeof item.uri === "string" && uris.has(item.uri));
    if (isSong && ("rating" in item || "favorite" in item || "tags" in item || "title" in item)) {
      change(item);
      changed = true;
    }
    for (const child of Object.values(item)) if (typeof child === "object" && child !== null && walk(child)) changed = true;
    return changed;
  };
  return walk;
}

/** The language the person chose in their Home Assistant profile, otherwise the phone's, like the frontend. */
async function loadLanguage(connection: Connection): Promise<string> {
  try {
    const data = await connection.sendMessagePromise<{ value?: { language?: string } | null }>({
      type: "frontend/get_user_data",
      key: "language",
    });
    if (data.value?.language) return data.value.language;
  } catch {
    // Not every Home Assistant knows user data; fall through.
  }
  return navigator.language.split("-")[0] || "en";
}
