import net from 'node:net';

export interface ReachLeaseEntry {
  serverRoutingToken: string; // 32 lowercase hex chars
  gwId: string;
  leaseTagHex: string; // first 24 lowercase hex chars
  hopDistance: number;
  issuedAt: number;
  expiresAt: number;
}

export interface LeaseUpsertResult {
  accepted: boolean;
  reason?: string;
  leases: ReachLeaseEntry[];
}

export interface LeaseStore {
  init(): Promise<void>;
  upsertLease(entry: ReachLeaseEntry, nowSec: number): Promise<LeaseUpsertResult>;
  getActiveLeases(serverRoutingToken: string, nowSec: number): Promise<ReachLeaseEntry[]>;
  removeBridgeLease(
    serverRoutingToken: string,
    gwId: string,
    nowSec: number,
    cooldownSec?: number,
  ): Promise<void>;
  bindTags(serverRoutingToken: string, destTags: string[], ttlSec: number, nowSec: number): Promise<void>;
  resolveTokensByTag(destTagHex: string, nowSec: number): Promise<string[]>;
  registerPubKey(serverRoutingToken: string, ed25519PubHex: string): Promise<void>;
  getPubKey(serverRoutingToken: string): Promise<string | null>;
  pruneExpired(nowSec: number): Promise<void>;
  ping(): Promise<boolean>;
  close(): Promise<void>;
}

interface CooldownEntry {
  blockedUpToIssuedAt: number;
  cooldownUntilSec: number;
}

interface TagBindingEntry {
  expiresAtSec: number;
}

function mergeTopTwoLeases(
  existing: ReachLeaseEntry[],
  incoming: ReachLeaseEntry,
  nowSec: number,
): ReachLeaseEntry[] {
  const active = existing.filter((l) => l.expiresAt > nowSec && l.gwId !== incoming.gwId);
  active.push(incoming);
  active.sort((a, b) => {
    if (a.hopDistance !== b.hopDistance) return a.hopDistance - b.hopDistance;
    return b.issuedAt - a.issuedAt;
  });
  return active.slice(0, 2);
}

/**
 * Deterministic in-memory Reachability Lease + 48h rotating TagBinding store
 * matching RedisLeaseStore SETEX TTL and top-2 bridge selection semantics.
 */
export class InMemoryLeaseStore implements LeaseStore {
  private readonly leasesByToken = new Map<string, ReachLeaseEntry[]>();
  private readonly lastIssuedByTokenGw = new Map<string, number>();
  private readonly cooldownByTokenGw = new Map<string, CooldownEntry>();
  private readonly tagBindings = new Map<string, Map<string, TagBindingEntry>>();
  private readonly pubKeysByToken = new Map<string, string>();

  constructor(private readonly maxLeaseTtlSec: number = 600) {}

  async init(): Promise<void> {}

  async upsertLease(entry: ReachLeaseEntry, nowSec: number): Promise<LeaseUpsertResult> {
    const token = entry.serverRoutingToken.trim().toLowerCase();
    const pairKey = `${token}:${entry.gwId}`;

    const cooldown = this.cooldownByTokenGw.get(pairKey);
    if (cooldown) {
      if (cooldown.cooldownUntilSec > nowSec && entry.issuedAt <= cooldown.blockedUpToIssuedAt) {
        return {
          accepted: false,
          reason: 'Stale lease blocked by REACH_FAILED cooldown',
          leases: await this.getActiveLeases(token, nowSec),
        };
      }
      if (cooldown.cooldownUntilSec <= nowSec) {
        this.cooldownByTokenGw.delete(pairKey);
      }
    }

    const prevIssued = this.lastIssuedByTokenGw.get(pairKey);
    if (prevIssued !== undefined && entry.issuedAt <= prevIssued) {
      return {
        accepted: false,
        reason: 'Replayed or stale REACH_LEASE issued_at',
        leases: await this.getActiveLeases(token, nowSec),
      };
    }

    const clampedExpiresAt = Math.min(entry.expiresAt, nowSec + this.maxLeaseTtlSec);
    if (clampedExpiresAt <= nowSec) {
      return {
        accepted: false,
        reason: 'REACH_LEASE already expired',
        leases: await this.getActiveLeases(token, nowSec),
      };
    }

    const normalized: ReachLeaseEntry = {
      ...entry,
      serverRoutingToken: token,
      leaseTagHex: entry.leaseTagHex.toLowerCase(),
      expiresAt: clampedExpiresAt,
    };

    const current = (this.leasesByToken.get(token) ?? []).filter((l) => l.expiresAt > nowSec);
    const updated = mergeTopTwoLeases(current, normalized, nowSec);
    this.leasesByToken.set(token, updated);
    this.lastIssuedByTokenGw.set(pairKey, normalized.issuedAt);
    return { accepted: true, leases: updated };
  }

  async getActiveLeases(serverRoutingToken: string, nowSec: number): Promise<ReachLeaseEntry[]> {
    const token = serverRoutingToken.trim().toLowerCase();
    const current = this.leasesByToken.get(token);
    if (!current) return [];
    const active = current.filter((l) => l.expiresAt > nowSec);
    if (active.length === 0) {
      this.leasesByToken.delete(token);
      return [];
    }
    if (active.length !== current.length) {
      this.leasesByToken.set(token, active);
    }
    return [...active];
  }

  async removeBridgeLease(
    serverRoutingToken: string,
    gwId: string,
    nowSec: number,
    cooldownSec: number = 60,
  ): Promise<void> {
    const token = serverRoutingToken.trim().toLowerCase();
    const pairKey = `${token}:${gwId}`;
    const current = this.leasesByToken.get(token) ?? [];
    const removed = current.find((l) => l.gwId === gwId);
    const next = current.filter((l) => l.gwId !== gwId && l.expiresAt > nowSec);
    if (next.length === 0) {
      this.leasesByToken.delete(token);
    } else {
      this.leasesByToken.set(token, next);
    }
    const blockedIssued = removed?.issuedAt ?? this.lastIssuedByTokenGw.get(pairKey) ?? nowSec;
    this.cooldownByTokenGw.set(pairKey, {
      blockedUpToIssuedAt: blockedIssued,
      cooldownUntilSec: nowSec + cooldownSec,
    });
  }

  async bindTags(serverRoutingToken: string, destTags: string[], ttlSec: number, nowSec: number): Promise<void> {
    const token = serverRoutingToken.trim().toLowerCase();
    const expiresAtSec = nowSec + Math.max(60, ttlSec);
    for (const raw of destTags.slice(0, 4096)) {
      const tag = raw.trim().toLowerCase();
      if (!/^[0-9a-f]{24}$/.test(tag)) continue;
      let byToken = this.tagBindings.get(tag);
      if (!byToken) {
        byToken = new Map();
        this.tagBindings.set(tag, byToken);
      }
      byToken.set(token, { expiresAtSec });
    }
  }

  async resolveTokensByTag(destTagHex: string, nowSec: number): Promise<string[]> {
    const tag = destTagHex.trim().toLowerCase();
    const byToken = this.tagBindings.get(tag);
    if (!byToken) return [];
    const out: string[] = [];
    for (const [token, entry] of byToken.entries()) {
      if (entry.expiresAtSec <= nowSec) {
        byToken.delete(token);
      } else {
        out.push(token);
      }
    }
    if (byToken.size === 0) {
      this.tagBindings.delete(tag);
    }
    return out;
  }

  async registerPubKey(serverRoutingToken: string, ed25519PubHex: string): Promise<void> {
    this.pubKeysByToken.set(serverRoutingToken.trim().toLowerCase(), ed25519PubHex.trim().toLowerCase());
  }

  async getPubKey(serverRoutingToken: string): Promise<string | null> {
    return this.pubKeysByToken.get(serverRoutingToken.trim().toLowerCase()) ?? null;
  }

  async pruneExpired(nowSec: number): Promise<void> {
    for (const [token, leases] of this.leasesByToken.entries()) {
      const active = leases.filter((l) => l.expiresAt > nowSec);
      if (active.length === 0) this.leasesByToken.delete(token);
      else this.leasesByToken.set(token, active);
    }
    for (const [k, cd] of this.cooldownByTokenGw.entries()) {
      if (cd.cooldownUntilSec <= nowSec) this.cooldownByTokenGw.delete(k);
    }
    for (const [tag, byToken] of this.tagBindings.entries()) {
      for (const [token, entry] of byToken.entries()) {
        if (entry.expiresAtSec <= nowSec) byToken.delete(token);
      }
      if (byToken.size === 0) this.tagBindings.delete(tag);
    }
  }

  async ping(): Promise<boolean> {
    return true;
  }

  async close(): Promise<void> {
    this.leasesByToken.clear();
    this.lastIssuedByTokenGw.clear();
    this.cooldownByTokenGw.clear();
    this.tagBindings.clear();
    this.pubKeysByToken.clear();
  }
}

export interface RedisCommandClient {
  get(key: string): Promise<string | null>;
  setex(key: string, seconds: number, value: string): Promise<void>;
  del(key: string): Promise<void>;
  ping?(): Promise<string>;
  quit(): Promise<void>;
}

/**
 * Zero-dependency RESP2 TCP Redis client supporting AUTH, SELECT, GET, SETEX, DEL, QUIT
 * for redis:7-alpine deployments without requiring external npm Redis drivers.
 */
export class MinimalRespClient implements RedisCommandClient {
  private socket: net.Socket | null = null;
  private buffer = Buffer.alloc(0);
  private pending: Array<{ resolve: (v: string | null) => void; reject: (e: Error) => void }> = [];
  private connectPromise: Promise<void> | null = null;

  constructor(
    private readonly redisUrl: string,
    private readonly commandTimeoutMs: number = 2_000,
  ) {}

  private async ensureConnected(): Promise<net.Socket> {
    if (this.socket && !this.socket.destroyed) return this.socket;
    if (this.connectPromise) {
      await this.connectPromise;
      if (this.socket && !this.socket.destroyed) return this.socket;
    }
    const parsed = new URL(this.redisUrl);
    const host = parsed.hostname || '127.0.0.1';
    const port = Number(parsed.port || 6379);
    const password = parsed.password ? decodeURIComponent(parsed.password) : '';
    const dbIndex = parsed.pathname && parsed.pathname.length > 1 ? Number(parsed.pathname.slice(1)) : 0;

    let settled = false;
    this.buffer = Buffer.alloc(0);
    this.connectPromise = new Promise<void>((resolve, reject) => {
      let connectTimer: NodeJS.Timeout | undefined;
      const failConnect = (err: Error, sock?: net.Socket) => {
        if (connectTimer) {
          clearTimeout(connectTimer);
          connectTimer = undefined;
        }
        if (this.socket === sock) this.socket = null;
        this.connectPromise = null;
        this.buffer = Buffer.alloc(0);
        const waiters = this.pending.splice(0);
        waiters.forEach((w) => w.reject(err));
        if (sock && !sock.destroyed) sock.destroy();
        if (!settled) {
          settled = true;
          reject(err);
        }
      };

      const sock = net.createConnection({ host, port }, async () => {
        try {
          if (password) await this.sendRaw(sock, ['AUTH', password]);
          if (dbIndex > 0) await this.sendRaw(sock, ['SELECT', String(dbIndex)]);
          if (connectTimer) {
            clearTimeout(connectTimer);
            connectTimer = undefined;
          }
          this.socket = sock;
          this.connectPromise = null;
          if (!settled) {
            settled = true;
            resolve();
          }
        } catch (err) {
          failConnect(err as Error, sock);
        }
      });
      connectTimer = setTimeout(() => {
        failConnect(new Error('Redis connect timeout'), sock);
      }, this.commandTimeoutMs);
      sock.on('data', (chunk: Buffer) => this.onData(chunk));
      sock.on('error', (err) => {
        failConnect(err, sock);
      });
      sock.on('close', () => {
        if (connectTimer) {
          clearTimeout(connectTimer);
          connectTimer = undefined;
        }
        const waiters = this.pending.splice(0);
        waiters.forEach((w) => w.reject(new Error('Redis connection closed')));
        if (this.socket === sock) this.socket = null;
        this.connectPromise = null;
        this.buffer = Buffer.alloc(0);
        if (!settled) {
          settled = true;
          reject(new Error('Redis connection closed'));
        }
      });
    });

    await this.connectPromise;
    if (!this.socket || this.socket.destroyed) {
      throw new Error('Redis socket unavailable after connect');
    }
    return this.socket;
  }

  private onData(chunk: Buffer): void {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    while (this.pending.length > 0) {
      const parsed = this.tryParseReply();
      if (!parsed) break;
      const waiter = this.pending.shift()!;
      if (parsed.error) waiter.reject(new Error(parsed.error));
      else waiter.resolve(parsed.value);
    }
  }

  private tryParseReply(): { value: string | null; error?: string } | null {
    const crlf = this.buffer.indexOf('\r\n');
    if (crlf === -1) return null;
    const prefix = String.fromCharCode(this.buffer[0]);
    const header = this.buffer.subarray(1, crlf).toString('utf8');

    if (prefix === '+' || prefix === ':') {
      this.buffer = this.buffer.subarray(crlf + 2);
      return { value: header };
    }
    if (prefix === '-') {
      this.buffer = this.buffer.subarray(crlf + 2);
      return { value: null, error: header };
    }
    if (prefix === '$') {
      const len = Number(header);
      if (!Number.isInteger(len) || len < -1) {
        this.buffer = Buffer.alloc(0);
        return { value: null, error: `Invalid RESP bulk length: ${header}` };
      }
      if (len === -1) {
        this.buffer = this.buffer.subarray(crlf + 2);
        return { value: null };
      }
      const total = crlf + 2 + len + 2;
      if (this.buffer.length < total) return null;
      const value = this.buffer.subarray(crlf + 2, crlf + 2 + len).toString('utf8');
      this.buffer = this.buffer.subarray(total);
      return { value };
    }
    this.buffer = Buffer.alloc(0);
    return { value: null, error: `Unsupported RESP reply prefix: ${prefix}` };
  }

  private sendRaw(sock: net.Socket, args: string[]): Promise<string | null> {
    if (sock.destroyed) {
      return Promise.reject(new Error('Redis connection closed'));
    }
    const parts: string[] = [`*${args.length}\r\n`];
    for (const arg of args) {
      const bLen = Buffer.byteLength(arg, 'utf8');
      parts.push(`$${bLen}\r\n${arg}\r\n`);
    }
    return new Promise<string | null>((resolve, reject) => {
      let cmdTimer: NodeJS.Timeout | undefined;
      const entry = {
        resolve: (v: string | null) => {
          if (cmdTimer) clearTimeout(cmdTimer);
          resolve(v);
        },
        reject: (e: Error) => {
          if (cmdTimer) clearTimeout(cmdTimer);
          reject(e);
        },
      };
      this.pending.push(entry);
      cmdTimer = setTimeout(() => {
        const idx = this.pending.indexOf(entry);
        if (idx !== -1) this.pending.splice(idx, 1);
        sock.destroy(new Error('Redis command timeout'));
        reject(new Error('Redis command timeout'));
      }, this.commandTimeoutMs);
      try {
        sock.write(parts.join(''));
      } catch (err) {
        if (cmdTimer) clearTimeout(cmdTimer);
        const idx = this.pending.indexOf(entry);
        if (idx !== -1) this.pending.splice(idx, 1);
        reject(err as Error);
      }
    });
  }

  private async exec(args: string[]): Promise<string | null> {
    const sock = await this.ensureConnected();
    return this.sendRaw(sock, args);
  }

  async get(key: string): Promise<string | null> {
    return this.exec(['GET', key]);
  }

  async setex(key: string, seconds: number, value: string): Promise<void> {
    await this.exec(['SETEX', key, String(Math.max(1, Math.floor(seconds))), value]);
  }

  async del(key: string): Promise<void> {
    await this.exec(['DEL', key]);
  }

  async ping(): Promise<string> {
    return (await this.exec(['PING'])) ?? 'PONG';
  }

  async quit(): Promise<void> {
    const sock = this.socket;
    if (sock && !sock.destroyed) {
      await Promise.race([
        this.exec(['QUIT']).catch(() => {}),
        new Promise<void>((resolve) => setTimeout(resolve, 250)),
      ]);
      sock.destroy();
    }
    this.socket = null;
    this.connectPromise = null;
    this.buffer = Buffer.alloc(0);
  }
}

/**
 * Redis-backed LeaseStore persisting `SETEX lease:<token> 600 <top-2-json>`
 * and 48h `tag:<dest_tag>` / `pubkey:<token>` mappings.
 */
export class RedisLeaseStore implements LeaseStore {
  private readonly client: RedisCommandClient;
  private readonly keyLocks = new Map<string, Promise<void>>();

  constructor(
    redisUrlOrClient: string | RedisCommandClient,
    private readonly maxLeaseTtlSec: number = 600,
  ) {
    this.client =
      typeof redisUrlOrClient === 'string' ? new MinimalRespClient(redisUrlOrClient) : redisUrlOrClient;
  }

  async init(): Promise<void> {
    // Connection established lazily on first command or verified in production health checks.
  }

  async ping(): Promise<boolean> {
    if (!this.client.ping) return true;
    try {
      const pong = await this.client.ping();
      return pong.trim().toUpperCase() === 'PONG';
    } catch {
      return false;
    }
  }

  private async withKeyLock<T>(lockKey: string, fn: () => Promise<T>): Promise<T> {
    const prev = this.keyLocks.get(lockKey) ?? Promise.resolve();
    let release!: () => void;
    const gate = new Promise<void>((res) => {
      release = res;
    });
    this.keyLocks.set(lockKey, gate);
    try {
      await prev.catch(() => {});
      return await fn();
    } finally {
      if (this.keyLocks.get(lockKey) === gate) {
        this.keyLocks.delete(lockKey);
      }
      release();
    }
  }

  private safeParseJson<T>(raw: string | null, fallback: T): T {
    if (!raw) return fallback;
    try {
      const parsed = JSON.parse(raw) as T;
      return parsed ?? fallback;
    } catch {
      return fallback;
    }
  }

  async upsertLease(entry: ReachLeaseEntry, nowSec: number): Promise<LeaseUpsertResult> {
    const token = entry.serverRoutingToken.trim().toLowerCase();
    return this.withKeyLock(`lease:${token}`, async () => {
      const cooldownRaw = await this.client.get(`lease_cd:${token}:${entry.gwId}`);
      if (cooldownRaw) {
        const cd = this.safeParseJson<CooldownEntry | null>(cooldownRaw, null);
        if (cd && cd.cooldownUntilSec > nowSec && entry.issuedAt <= cd.blockedUpToIssuedAt) {
          return {
            accepted: false,
            reason: 'Stale lease blocked by REACH_FAILED cooldown',
            leases: await this.getActiveLeases(token, nowSec),
          };
        }
      }

      const lastIssuedRaw = await this.client.get(`lease_seq:${token}:${entry.gwId}`);
      if (lastIssuedRaw !== null && Number.isFinite(Number(lastIssuedRaw)) && entry.issuedAt <= Number(lastIssuedRaw)) {
        return {
          accepted: false,
          reason: 'Replayed or stale REACH_LEASE issued_at',
          leases: await this.getActiveLeases(token, nowSec),
        };
      }

      const clampedExpiresAt = Math.min(entry.expiresAt, nowSec + this.maxLeaseTtlSec);
      if (clampedExpiresAt <= nowSec) {
        return {
          accepted: false,
          reason: 'REACH_LEASE already expired',
          leases: await this.getActiveLeases(token, nowSec),
        };
      }

      const normalized: ReachLeaseEntry = {
        ...entry,
        serverRoutingToken: token,
        leaseTagHex: entry.leaseTagHex.toLowerCase(),
        expiresAt: clampedExpiresAt,
      };

      const existing = await this.getActiveLeases(token, nowSec);
      const updated = mergeTopTwoLeases(existing, normalized, nowSec);
      const maxExp = Math.max(...updated.map((l) => l.expiresAt));
      const ttl = Math.max(1, Math.min(this.maxLeaseTtlSec, maxExp - nowSec));

      await this.client.setex(`lease:${token}`, ttl, JSON.stringify(updated));
      await this.client.setex(`lease_seq:${token}:${entry.gwId}`, this.maxLeaseTtlSec, String(normalized.issuedAt));
      return { accepted: true, leases: updated };
    });
  }

  async getActiveLeases(serverRoutingToken: string, nowSec: number): Promise<ReachLeaseEntry[]> {
    const token = serverRoutingToken.trim().toLowerCase();
    const raw = await this.client.get(`lease:${token}`);
    const parsed = this.safeParseJson<ReachLeaseEntry[]>(raw, []);
    if (!Array.isArray(parsed)) return [];
    return parsed.filter((l) => l && typeof l.expiresAt === 'number' && l.expiresAt > nowSec);
  }

  async removeBridgeLease(
    serverRoutingToken: string,
    gwId: string,
    nowSec: number,
    cooldownSec: number = 60,
  ): Promise<void> {
    const token = serverRoutingToken.trim().toLowerCase();
    await this.withKeyLock(`lease:${token}`, async () => {
      const current = await this.getActiveLeases(token, nowSec);
      const removed = current.find((l) => l.gwId === gwId);
      const next = current.filter((l) => l.gwId !== gwId);
      if (next.length === 0) {
        await this.client.del(`lease:${token}`);
      } else {
        const maxExp = Math.max(...next.map((l) => l.expiresAt));
        await this.client.setex(`lease:${token}`, Math.max(1, maxExp - nowSec), JSON.stringify(next));
      }
      const seqRaw = await this.client.get(`lease_seq:${token}:${gwId}`);
      const blockedIssued = removed?.issuedAt ?? (seqRaw && Number.isFinite(Number(seqRaw)) ? Number(seqRaw) : nowSec);
      const cd: CooldownEntry = {
        blockedUpToIssuedAt: blockedIssued,
        cooldownUntilSec: nowSec + cooldownSec,
      };
      await this.client.setex(`lease_cd:${token}:${gwId}`, Math.max(1, cooldownSec), JSON.stringify(cd));
    });
  }

  async bindTags(serverRoutingToken: string, destTags: string[], ttlSec: number, nowSec: number): Promise<void> {
    const token = serverRoutingToken.trim().toLowerCase();
    const expiresAtSec = nowSec + Math.max(60, ttlSec);
    for (const raw of destTags.slice(0, 4096)) {
      const tag = raw.trim().toLowerCase();
      if (!/^[0-9a-f]{24}$/.test(tag)) continue;
      const key = `tag:${tag}`;
      await this.withKeyLock(key, async () => {
        const existingRaw = await this.client.get(key);
        const parsed = this.safeParseJson<Record<string, number>>(existingRaw, {});
        const map: Record<string, number> =
          parsed && typeof parsed === 'object' && !Array.isArray(parsed) ? { ...parsed } : {};
        for (const [k, exp] of Object.entries(map)) {
          if (typeof exp !== 'number' || exp <= nowSec) delete map[k];
        }
        map[token] = expiresAtSec;
        await this.client.setex(key, Math.max(60, ttlSec), JSON.stringify(map));
      });
    }
  }

  async resolveTokensByTag(destTagHex: string, nowSec: number): Promise<string[]> {
    const raw = await this.client.get(`tag:${destTagHex.trim().toLowerCase()}`);
    const parsed = this.safeParseJson<Record<string, number>>(raw, {});
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return [];
    return Object.entries(parsed)
      .filter(([, exp]) => typeof exp === 'number' && exp > nowSec)
      .map(([tok]) => tok);
  }

  async registerPubKey(serverRoutingToken: string, ed25519PubHex: string): Promise<void> {
    await this.client.setex(
      `pubkey:${serverRoutingToken.trim().toLowerCase()}`,
      30 * 86400,
      ed25519PubHex.trim().toLowerCase(),
    );
  }

  async getPubKey(serverRoutingToken: string): Promise<string | null> {
    return this.client.get(`pubkey:${serverRoutingToken.trim().toLowerCase()}`);
  }

  async pruneExpired(): Promise<void> {
    // Redis native SETEX TTL automatically reaps expired lease, tag, and cooldown keys.
  }

  async close(): Promise<void> {
    await this.client.quit();
  }
}
