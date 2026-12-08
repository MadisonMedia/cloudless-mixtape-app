// A small stand-in for Home Assistant's `hass` object, enough for the Mixtape card.
//
// The card normally lives in Home Assistant's frontend, which hands it `hass`. In the app there
// is no frontend: this builds the same pieces on a websocket connection of its own, with the
// library Home Assistant's frontend uses. The access token comes from the Rust core, which keeps
// the refresh token to itself.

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

export interface AppHass {
  states: HassEntities;
  entities: Record<string, { device_id?: string | null; area_id?: string | null }>;
  devices: Record<string, { area_id?: string | null; model?: string | null; manufacturer?: string | null; name?: string | null }>;
  areas: Record<string, { name: string }>;
  language: string;
  user?: { id: string; name: string; is_admin: boolean; is_owner: boolean };
  connection: Connection;
  callWS<T>(message: Record<string, unknown>): Promise<T>;
  callService(domain: string, service: string, data?: Record<string, unknown>): Promise<unknown>;
  hassUrl(path?: string): string;
}

export interface Access {
  url: string;
  access_token: string;
  /** Unix seconds. */
  expires: number;
}

/** Asks the core for a valid access token; it refreshes it when needed. */
export type AccessSource = () => Promise<Access>;

/** Home Assistant's `Auth`, with the refresh done by the core instead of the browser. */
class CoreAuth extends Auth {
  constructor(
    access: Access,
    private readonly source: AccessSource,
  ) {
    super(toData(access));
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

const REGISTRY_EVENTS = ["entity_registry_updated", "device_registry_updated", "area_registry_updated"];

/**
 * Connects to Home Assistant and calls `onChange` with a new `hass` object whenever something the
 * card looks at changes, like the frontend does. Resolves once the first full object is there.
 */
export async function connectHass(source: AccessSource, onChange: (hass: AppHass) => void): Promise<Connection> {
  const auth = new CoreAuth(await source(), source);
  const connection = await createConnection({ auth });

  const base = {
    connection,
    callWS: <T>(message: Record<string, unknown>) => connection.sendMessagePromise<T>(message as never),
    callService: (domain: string, service: string, data?: Record<string, unknown>) =>
      callService(connection, domain, service, data),
    hassUrl: (path = "") => auth.data.hassUrl.replace(/\/$/, "") + path,
  };

  let hass: AppHass | undefined;
  let states: HassEntities | undefined;
  let registries: Pick<AppHass, "entities" | "devices" | "areas"> | undefined;
  let language = await loadLanguage(connection);
  let user = await getUser(connection).catch(() => undefined);

  const publish = () => {
    if (!states || !registries) return;
    hass = { ...base, ...registries, states, language, user };
    onChange(hass);
  };

  const loadRegistries = async () => {
    const [display, devices, areas] = await Promise.all([
      connection.sendMessagePromise<{ entities: DisplayEntity[] }>({ type: "config/entity_registry/list_for_display" }),
      connection.sendMessagePromise<DeviceEntry[]>({ type: "config/device_registry/list" }),
      connection.sendMessagePromise<AreaEntry[]>({ type: "config/area_registry/list" }),
    ]);
    registries = {
      entities: Object.fromEntries(display.entities.map((e) => [e.ei, { device_id: e.di ?? null, area_id: e.ai ?? null }])),
      devices: Object.fromEntries(
        devices.map((d) => [
          d.id,
          { area_id: d.area_id, model: d.model, manufacturer: d.manufacturer, name: d.name_by_user ?? d.name },
        ]),
      ),
      areas: Object.fromEntries(areas.map((a) => [a.area_id, { name: a.name }])),
    };
    publish();
  };

  // Registry changes come in bursts; one reload after the last one is enough.
  let reload: ReturnType<typeof setTimeout> | undefined;
  for (const event of REGISTRY_EVENTS) {
    await connection.subscribeEvents(() => {
      clearTimeout(reload);
      reload = setTimeout(() => loadRegistries().catch((err) => console.warn("registries", err)), 500);
    }, event);
  }

  // After a reconnect the subscriptions come back by themselves; user and language may have
  // changed meanwhile, the registries too.
  connection.addEventListener("ready", async () => {
    language = await loadLanguage(connection);
    user = (await getUser(connection).catch(() => undefined)) ?? user;
    await loadRegistries().catch((err) => console.warn("registries", err));
  });

  const first = new Promise<void>((resolve) => {
    subscribeEntities(connection, (entities) => {
      states = entities;
      publish();
      resolve();
    });
  });
  await loadRegistries();
  await first;
  return connection;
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
