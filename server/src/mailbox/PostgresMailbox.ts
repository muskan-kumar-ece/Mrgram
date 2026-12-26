import { Pool } from 'pg';

export interface MailboxEntry {
  msgId: string;
  destTag: string;
  serverRoutingToken?: string;
  packetBytes: Uint8Array;
  expiresAt: number;
  createdAt: number;
}

export interface MailboxStore {
  init(): Promise<void>;
  enqueue(entry: MailboxEntry): Promise<boolean>;
  drainByDestTags(destTags: string[], nowSec: number): Promise<MailboxEntry[]>;
  deleteByMsgId(msgId: string): Promise<boolean>;
  pruneExpired(nowSec: number): Promise<number>;
  count(): Promise<number>;
  close(): Promise<void>;
}

export class InMemoryMailboxStore implements MailboxStore {
  private readonly rows = new Map<string, MailboxEntry>();

  async init(): Promise<void> {}

  async enqueue(entry: MailboxEntry): Promise<boolean> {
    if (this.rows.has(entry.msgId)) return false;
    this.rows.set(entry.msgId, {
      ...entry,
      packetBytes: new Uint8Array(entry.packetBytes),
    });
    return true;
  }

  async drainByDestTags(destTags: string[], nowSec: number): Promise<MailboxEntry[]> {
    if (destTags.length === 0) return [];
    const tagSet = new Set(destTags);
    const out: MailboxEntry[] = [];
    for (const [msgId, entry] of this.rows.entries()) {
      if (entry.expiresAt < nowSec) {
        this.rows.delete(msgId);
        continue;
      }
      if (tagSet.has(entry.destTag)) {
        out.push(entry);
        this.rows.delete(msgId);
      }
    }
    out.sort((a, b) => a.createdAt - b.createdAt);
    return out;
  }

  async deleteByMsgId(msgId: string): Promise<boolean> {
    return this.rows.delete(msgId.toLowerCase());
  }

  async pruneExpired(nowSec: number): Promise<number> {
    let removed = 0;
    for (const [msgId, entry] of this.rows.entries()) {
      if (entry.expiresAt < nowSec) {
        this.rows.delete(msgId);
        removed++;
      }
    }
    return removed;
  }

  async count(): Promise<number> {
    return this.rows.size;
  }

  async close(): Promise<void> {
    this.rows.clear();
  }
}

export class PostgresMailbox implements MailboxStore {
  constructor(private readonly pool: Pool) {}

  async init(): Promise<void> {
    await this.pool.query(`
      CREATE TABLE IF NOT EXISTS mailbox_queue (
        msg_id TEXT PRIMARY KEY,
        dest_tag TEXT NOT NULL,
        server_routing_token TEXT,
        opaque_e2ee_blob BYTEA NOT NULL,
        expires_at BIGINT NOT NULL,
        created_at BIGINT NOT NULL
      );
      CREATE INDEX IF NOT EXISTS idx_mailbox_dest_tag ON mailbox_queue (dest_tag);
      CREATE INDEX IF NOT EXISTS idx_mailbox_expires_at ON mailbox_queue (expires_at);
    `);
  }

  async enqueue(entry: MailboxEntry): Promise<boolean> {
    const res = await this.pool.query(
      `INSERT INTO mailbox_queue (msg_id, dest_tag, server_routing_token, opaque_e2ee_blob, expires_at, created_at)
       VALUES ($1, $2, $3, $4, $5, $6)
       ON CONFLICT (msg_id) DO NOTHING`,
      [
        entry.msgId,
        entry.destTag,
        entry.serverRoutingToken ?? null,
        Buffer.from(entry.packetBytes),
        entry.expiresAt,
        entry.createdAt,
      ],
    );
    return (res.rowCount ?? 0) > 0;
  }

  async drainByDestTags(destTags: string[], nowSec: number): Promise<MailboxEntry[]> {
    if (destTags.length === 0) return [];
    const res = await this.pool.query(
      `DELETE FROM mailbox_queue
       WHERE dest_tag = ANY($1::text[]) AND expires_at >= $2
       RETURNING msg_id, dest_tag, server_routing_token, opaque_e2ee_blob, expires_at, created_at`,
      [destTags, nowSec],
    );
    return res.rows
      .map((row) => ({
        msgId: String(row.msg_id),
        destTag: String(row.dest_tag),
        serverRoutingToken: row.server_routing_token ? String(row.server_routing_token) : undefined,
        packetBytes: new Uint8Array(row.opaque_e2ee_blob as Buffer),
        expiresAt: Number(row.expires_at),
        createdAt: Number(row.created_at),
      }))
      .sort((a, b) => a.createdAt - b.createdAt);
  }

  async deleteByMsgId(msgId: string): Promise<boolean> {
    const res = await this.pool.query(`DELETE FROM mailbox_queue WHERE msg_id = $1`, [msgId.toLowerCase()]);
    return (res.rowCount ?? 0) > 0;
  }

  async pruneExpired(nowSec: number): Promise<number> {
    const res = await this.pool.query(`DELETE FROM mailbox_queue WHERE expires_at < $1`, [nowSec]);
    return res.rowCount ?? 0;
  }

  async count(): Promise<number> {
    const res = await this.pool.query(`SELECT COUNT(*)::int AS cnt FROM mailbox_queue`);
    return Number(res.rows[0]?.cnt ?? 0);
  }

  async close(): Promise<void> {
    await this.pool.end();
  }
}
