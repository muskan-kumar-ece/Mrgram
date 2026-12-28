import { blake3 } from '@noble/hashes/blake3';
import { FastifyInstance } from 'fastify';
import { Pool } from 'pg';
import {
  buildDirectoryRegisterPayload,
  bytesToHex,
  deriveServerRoutingToken,
  hexToBytes,
  verifyEd25519,
} from '../protocol/crypto.js';
import { SocketManager } from '../ws/SocketManager.js';

export interface DirectoryEntry {
  serverRoutingToken: string;
  uid: string;
  handle: string;
  displayName: string;
  ed25519Pub: string;
  x25519Pub: string;
  updatedAt: number;
}

export interface DirectoryStore {
  init(): Promise<void>;
  upsert(entry: DirectoryEntry): Promise<void>;
  findByHandle(handle: string): Promise<DirectoryEntry | null>;
  findByToken(token: string): Promise<DirectoryEntry | null>;
  listSince(sinceSec: number, limit: number): Promise<DirectoryEntry[]>;
}

export class InMemoryDirectoryStore implements DirectoryStore {
  private readonly byToken = new Map<string, DirectoryEntry>();
  private readonly tokenByHandle = new Map<string, string>();

  async init(): Promise<void> {}

  async upsert(entry: DirectoryEntry): Promise<void> {
    const existing = this.byToken.get(entry.serverRoutingToken);
    if (existing && existing.handle !== entry.handle) {
      this.tokenByHandle.delete(existing.handle);
    }
    const handleOwner = this.tokenByHandle.get(entry.handle);
    if (handleOwner && handleOwner !== entry.serverRoutingToken) {
      throw new Error('Handle already registered by another identity');
    }
    this.byToken.set(entry.serverRoutingToken, entry);
    this.tokenByHandle.set(entry.handle, entry.serverRoutingToken);
  }

  async findByHandle(handle: string): Promise<DirectoryEntry | null> {
    const norm = handle.trim().replace(/^@+/, '').toLowerCase();
    const token = this.tokenByHandle.get(norm);
    return token ? (this.byToken.get(token) ?? null) : null;
  }

  async findByToken(token: string): Promise<DirectoryEntry | null> {
    return this.byToken.get(token.trim().toLowerCase()) ?? null;
  }

  async listSince(sinceSec: number, limit: number): Promise<DirectoryEntry[]> {
    const boundedLimit = Math.max(1, Math.min(500, Math.floor(limit)));
    return Array.from(this.byToken.values())
      .filter((e) => e.updatedAt >= sinceSec)
      .sort((a, b) => b.updatedAt - a.updatedAt)
      .slice(0, boundedLimit);
  }
}

export class PostgresDirectoryStore implements DirectoryStore {
  constructor(private readonly pool: Pool) {}

  async init(): Promise<void> {
    await this.pool.query(`
      CREATE TABLE IF NOT EXISTS directory_entries (
        server_routing_token TEXT PRIMARY KEY,
        uid TEXT NOT NULL,
        handle TEXT UNIQUE,
        display_name TEXT NOT NULL,
        ed25519_pub TEXT NOT NULL,
        x25519_pub TEXT NOT NULL,
        updated_at BIGINT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_directory_handle ON directory_entries (handle);
    `);
  }

  async upsert(entry: DirectoryEntry): Promise<void> {
    await this.pool.query(
      `INSERT INTO directory_entries (server_routing_token, uid, handle, display_name, ed25519_pub, x25519_pub, updated_at)
       VALUES ($1, $2, $3, $4, $5, $6, $7)
       ON CONFLICT (server_routing_token) DO UPDATE SET
         uid = EXCLUDED.uid,
         handle = EXCLUDED.handle,
         display_name = EXCLUDED.display_name,
         ed25519_pub = EXCLUDED.ed25519_pub,
         x25519_pub = EXCLUDED.x25519_pub,
         updated_at = EXCLUDED.updated_at`,
      [
        entry.serverRoutingToken,
        entry.uid,
        entry.handle,
        entry.displayName,
        entry.ed25519Pub,
        entry.x25519Pub,
        entry.updatedAt,
      ],
    );
  }

  async findByHandle(handle: string): Promise<DirectoryEntry | null> {
    const norm = handle.trim().replace(/^@+/, '').toLowerCase();
    const res = await this.pool.query(
      `SELECT server_routing_token, uid, handle, display_name, ed25519_pub, x25519_pub, updated_at
       FROM directory_entries WHERE handle = $1 LIMIT 1`,
      [norm],
    );
    return res.rows[0] ? this.mapRow(res.rows[0]) : null;
  }

  async findByToken(token: string): Promise<DirectoryEntry | null> {
    const res = await this.pool.query(
      `SELECT server_routing_token, uid, handle, display_name, ed25519_pub, x25519_pub, updated_at
       FROM directory_entries WHERE server_routing_token = $1 LIMIT 1`,
      [token.trim().toLowerCase()],
    );
    return res.rows[0] ? this.mapRow(res.rows[0]) : null;
  }

  async listSince(sinceSec: number, limit: number): Promise<DirectoryEntry[]> {
    const boundedLimit = Math.max(1, Math.min(500, Math.floor(limit)));
    const res = await this.pool.query(
      `SELECT server_routing_token, uid, handle, display_name, ed25519_pub, x25519_pub, updated_at
       FROM directory_entries
       WHERE updated_at >= $1
       ORDER BY updated_at DESC
       LIMIT $2`,
      [Math.max(0, Math.floor(sinceSec)), boundedLimit],
    );
    return res.rows.map((row) => this.mapRow(row));
  }

  private mapRow(row: Record<string, unknown>): DirectoryEntry {
    return {
      serverRoutingToken: String(row.server_routing_token),
      uid: String(row.uid),
      handle: String(row.handle),
      displayName: String(row.display_name),
      ed25519Pub: String(row.ed25519_pub),
      x25519Pub: String(row.x25519_pub),
      updatedAt: Number(row.updated_at),
    };
  }
}

interface RegisterBody {
  uid: string;
  serverRoutingToken: string;
  handle: string;
  displayName: string;
  ed25519Pub: string;
  x25519Pub: string;
  sig: string;
}

export function registerDirectoryRoutes(
  app: FastifyInstance,
  directoryStore: DirectoryStore,
  socketManager: SocketManager,
): void {
  app.get('/health', async () => ({
    ok: true,
    protocolVersion: 1,
    ...socketManager.stats(),
  }));

  app.post<{ Body: RegisterBody }>('/api/v1/directory/register', async (req, reply) => {
    const body = req.body;
    if (!body || !body.handle || !body.ed25519Pub || !body.x25519Pub || !body.sig) {
      return reply.code(400).send({ error: 'Missing required registration fields' });
    }

    const handle = body.handle.trim().replace(/^@+/, '').toLowerCase();
    if (!/^[a-z0-9_]{2,32}$/.test(handle)) {
      return reply.code(400).send({ error: 'Handle must match [a-z0-9_]{2,32}' });
    }
    const displayName = String(body.displayName ?? '')
      .replace(/[\u0000-\u001F\u007F\u061C\u200E\u200F\u202A-\u202E\u2066-\u2069]/g, '')
      .trim()
      .replace(/\s+/g, ' ')
      .slice(0, 32);
    if (displayName.length < 2) {
      return reply.code(400).send({ error: 'Display name must be 2–32 characters' });
    }

    let edPub: Uint8Array;
    let xPub: Uint8Array;
    let sig: Uint8Array;
    try {
      edPub = hexToBytes(body.ed25519Pub);
      xPub = hexToBytes(body.x25519Pub);
      sig = hexToBytes(body.sig);
    } catch {
      return reply.code(400).send({ error: 'Invalid hex key or signature encoding' });
    }
    if (edPub.length !== 32 || xPub.length !== 32 || sig.length !== 64) {
      return reply.code(400).send({ error: 'Invalid key or signature length' });
    }

    const expectedUid = bytesToHex(blake3(edPub, { dkLen: 16 }));
    if (body.uid?.trim().toLowerCase() !== expectedUid) {
      return reply.code(400).send({ error: 'uid does not match Ed25519 public key' });
    }

    const expectedToken = bytesToHex(deriveServerRoutingToken(edPub));
    if (body.serverRoutingToken?.toLowerCase() !== expectedToken) {
      return reply.code(400).send({ error: 'serverRoutingToken mismatch' });
    }

    const payload = buildDirectoryRegisterPayload(expectedToken, handle, bytesToHex(xPub));
    if (!verifyEd25519(edPub, payload, sig)) {
      return reply.code(401).send({ error: 'Invalid Ed25519 directory registration signature' });
    }

    try {
      const entry: DirectoryEntry = {
        serverRoutingToken: expectedToken,
        uid: expectedUid,
        handle,
        displayName,
        ed25519Pub: bytesToHex(edPub),
        x25519Pub: bytesToHex(xPub),
        updatedAt: Math.floor(Date.now() / 1000),
      };
      await directoryStore.upsert(entry);
      return reply.code(200).send({ ok: true, entry });
    } catch (err) {
      const pgCode = (err as { code?: string }).code;
      if (pgCode === '23505') {
        return reply.code(409).send({ error: 'Handle already registered by another identity' });
      }
      return reply.code(409).send({ error: (err as Error).message });
    }
  });

  app.get<{ Querystring: { handle?: string; token?: string } }>(
    '/api/v1/directory/lookup',
    async (req, reply) => {
      const { handle, token } = req.query;
      if (!handle && !token) {
        return reply.code(400).send({ error: 'Specify handle or token query parameter' });
      }
      const found = handle
        ? await directoryStore.findByHandle(handle)
        : await directoryStore.findByToken(token!);
      if (!found) {
        return reply.code(404).send({ error: 'User not found in directory' });
      }
      return reply.code(200).send({ entry: found });
    },
  );

  app.get<{ Querystring: { since?: string; limit?: string } }>(
    '/api/v1/directory/sync',
    async (req, reply) => {
      const sinceRaw = Number(req.query.since ?? 0);
      const limitRaw = Number(req.query.limit ?? 200);
      const sinceSec = Number.isFinite(sinceRaw) && sinceRaw >= 0 ? Math.floor(sinceRaw) : 0;
      const limit = Number.isFinite(limitRaw) && limitRaw > 0 ? Math.min(500, Math.floor(limitRaw)) : 200;
      const entries = await directoryStore.listSince(sinceSec, limit);
      return reply.code(200).send({
        entries,
        syncedAt: Math.floor(Date.now() / 1000),
      });
    },
  );
}
