// What the app keeps on the phone: Mixtape's answers, changes made without a connection, and
// the last known state of the house. In the WebView's IndexedDB, one set per account.

const DB_NAME = "mixtape-app";
const DB_VERSION = 1;

export interface Cached {
  /** When it was fetched, milliseconds. */
  at: number;
  result: unknown;
}

export interface Pending {
  seq?: number;
  /** When the person made the change, unix seconds. */
  at: number;
  message: Record<string, unknown>;
}

function request<T>(req: IDBRequest<T>): Promise<T> {
  return new Promise((resolve, reject) => {
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error);
  });
}

function done(tx: IDBTransaction): Promise<void> {
  return new Promise((resolve, reject) => {
    tx.oncomplete = () => resolve();
    tx.onerror = () => reject(tx.error);
    tx.onabort = () => reject(tx.error);
  });
}

export class Cache {
  private constructor(
    private readonly db: IDBDatabase,
    private readonly account: string,
  ) {}

  static async open(account: string): Promise<Cache> {
    const req = indexedDB.open(DB_NAME, DB_VERSION);
    req.onupgradeneeded = () => {
      const db = req.result;
      db.createObjectStore("responses");
      db.createObjectStore("meta");
      db.createObjectStore("queue", { keyPath: "seq", autoIncrement: true });
    };
    return new Cache(await request(req), account);
  }

  private key(key: string): string {
    return `${this.account}|${key}`;
  }

  async get(key: string): Promise<Cached | undefined> {
    const tx = this.db.transaction("responses", "readonly");
    return request(tx.objectStore("responses").get(this.key(key)));
  }

  async put(key: string, result: unknown): Promise<void> {
    const tx = this.db.transaction("responses", "readwrite");
    tx.objectStore("responses").put({ at: Date.now(), result } satisfies Cached, this.key(key));
    await done(tx);
  }

  /** Change every kept answer of this account in place, e.g. a new rating everywhere it shows. */
  async patchAll(patch: (value: unknown) => boolean): Promise<void> {
    const tx = this.db.transaction("responses", "readwrite");
    const store = tx.objectStore("responses");
    const prefix = `${this.account}|`;
    const range = IDBKeyRange.bound(prefix, `${prefix}￿`);
    await new Promise<void>((resolve, reject) => {
      const cursorReq = store.openCursor(range);
      cursorReq.onerror = () => reject(cursorReq.error);
      cursorReq.onsuccess = () => {
        const cursor = cursorReq.result;
        if (!cursor) return resolve();
        const value = cursor.value as Cached;
        if (patch(value.result)) cursor.update(value);
        cursor.continue();
      };
    });
    await done(tx);
  }

  /** Every kept answer of this account, for searching without a connection. */
  async all(): Promise<unknown[]> {
    const tx = this.db.transaction("responses", "readonly");
    const prefix = `${this.account}|`;
    const values = await request(tx.objectStore("responses").getAll(IDBKeyRange.bound(prefix, `${prefix}￿`)));
    return (values as Cached[]).map((value) => value.result);
  }

  async getMeta<T>(name: string): Promise<T | undefined> {
    const tx = this.db.transaction("meta", "readonly");
    return request(tx.objectStore("meta").get(this.key(name)));
  }

  async putMeta(name: string, value: unknown): Promise<void> {
    const tx = this.db.transaction("meta", "readwrite");
    tx.objectStore("meta").put(value, this.key(name));
    await done(tx);
  }

  async enqueue(entry: Pending): Promise<void> {
    const tx = this.db.transaction("queue", "readwrite");
    tx.objectStore("queue").add({ ...entry, account: this.account });
    await done(tx);
  }

  async pending(): Promise<Pending[]> {
    const tx = this.db.transaction("queue", "readonly");
    const all = (await request(tx.objectStore("queue").getAll())) as (Pending & { account: string })[];
    return all.filter((entry) => entry.account === this.account);
  }

  async dequeue(seqs: number[]): Promise<void> {
    const tx = this.db.transaction("queue", "readwrite");
    for (const seq of seqs) tx.objectStore("queue").delete(seq);
    await done(tx);
  }

  /** Signing out: nothing of the account stays on the phone. */
  static async forget(): Promise<void> {
    await request(indexedDB.deleteDatabase(DB_NAME)).catch(() => undefined);
  }
}

/** The same message always gives the same key, whatever the order of its fields. */
export function keyOf(message: Record<string, unknown>): string {
  const { id: _id, ...rest } = message;
  return stable(rest);
}

function stable(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(stable).join(",")}]`;
  if (value && typeof value === "object") {
    const entries = Object.entries(value as Record<string, unknown>)
      .filter(([, v]) => v !== undefined)
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    return `{${entries.map(([k, v]) => `${JSON.stringify(k)}:${stable(v)}`).join(",")}}`;
  }
  return JSON.stringify(value);
}
