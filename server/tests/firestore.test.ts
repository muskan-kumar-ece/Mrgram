import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Firestore } from '@google-cloud/firestore';
import { FcmNotifier } from '../src/push/FcmNotifier.js';
import {
  FirestoreDirectoryStore,
  FirestoreFcmTokenStore,
  FirestoreLeaseStore,
  FirestoreMailboxStore,
} from '../src/storage/FirestoreStores.js';

type DocMap = Map<string, Record<string, unknown>>;

function createMockFirestore(): Firestore {
  const collections = new Map<string, DocMap>();

  const getColMap = (name: string): DocMap => {
    let col = collections.get(name);
    if (!col) {
      col = new Map();
      collections.set(name, col);
    }
    return col;
  };

  const makeDocRef = (colName: string, docId: string) => ({
    id: docId,
    path: `${colName}/${docId}`,
    async get() {
      const data = getColMap(colName).get(docId);
      return {
        id: docId,
        exists: data !== undefined,
        ref: makeDocRef(colName, docId),
        data: () => (data ? structuredClone(data) : undefined),
      };
    },
    async create(data: Record<string, unknown>) {
      const col = getColMap(colName);
      if (col.has(docId)) {
        const err = new Error('ALREADY_EXISTS') as Error & { code: number };
        err.code = 6;
        throw err;
      }
      col.set(docId, structuredClone(data));
    },
    async set(data: Record<string, unknown>, opts?: { merge?: boolean }) {
      const col = getColMap(colName);
      if (opts?.merge && col.has(docId)) {
        const existing = col.get(docId)!;
        const merged = { ...existing };
        for (const [k, v] of Object.entries(data)) {
          if (
            v &&
            typeof v === 'object' &&
            !Array.isArray(v) &&
            existing[k] &&
            typeof existing[k] === 'object' &&
            !Array.isArray(existing[k])
          ) {
            merged[k] = {
              ...(existing[k] as Record<string, unknown>),
              ...(v as Record<string, unknown>),
            };
          } else {
            merged[k] = structuredClone(v);
          }
        }
        col.set(docId, merged);
      } else {
        col.set(docId, structuredClone(data));
      }
    },
    async delete() {
      getColMap(colName).delete(docId);
    },
  });

  type Filter = { field: string; op: string; value: unknown };

  const makeQuery = (colName: string, filters: Filter[] = [], maxLimit?: number) => ({
    where(field: string, op: string, value: unknown) {
      return makeQuery(colName, [...filters, { field, op, value }], maxLimit);
    },
    limit(n: number) {
      return makeQuery(colName, filters, n);
    },
    count() {
      return {
        async get() {
          const snap = await makeQuery(colName, filters, maxLimit).get();
          return { data: () => ({ count: snap.size }) };
        },
      };
    },
    async get() {
      const col = getColMap(colName);
      const matched: Array<{
        id: string;
        exists: boolean;
        ref: ReturnType<typeof makeDocRef>;
        data: () => Record<string, unknown>;
      }> = [];
      for (const [id, raw] of col.entries()) {
        const ok = filters.every((f) => {
          const val = raw[f.field];
          if (f.op === '==') return val === f.value;
          if (f.op === '>=') return typeof val === 'number' && val >= (f.value as number);
          if (f.op === '<') return typeof val === 'number' && val < (f.value as number);
          if (f.op === 'in') return Array.isArray(f.value) && f.value.includes(val);
          return false;
        });
        if (ok) {
          matched.push({
            id,
            exists: true,
            ref: makeDocRef(colName, id),
            data: () => structuredClone(raw),
          });
          if (maxLimit !== undefined && matched.length >= maxLimit) break;
        }
      }
      return {
        empty: matched.length === 0,
        size: matched.length,
        docs: matched,
      };
    },
  });

  return {
    collection(name: string) {
      return {
        doc: (id: string) => makeDocRef(name, id),
        ...makeQuery(name),
      };
    },
    batch() {
      const ops: Array<() => Promise<void>> = [];
      return {
        delete(ref: ReturnType<typeof makeDocRef>) {
          ops.push(() => ref.delete());
        },
        set(ref: ReturnType<typeof makeDocRef>, data: Record<string, unknown>, opts?: { merge?: boolean }) {
          ops.push(() => ref.set(data, opts));
        },
        async commit() {
          for (const op of ops) await op();
        },
      };
    },
    async runTransaction<T>(fn: (tx: unknown) => Promise<T>): Promise<T> {
      const tx = {
        get: (target: { get: () => Promise<unknown> }) => target.get(),
        set: (ref: ReturnType<typeof makeDocRef>, data: Record<string, unknown>, opts?: { merge?: boolean }) => {
          void ref.set(data, opts);
        },
      };
      return fn(tx);
    },
  } as unknown as Firestore;
}

describe('FirestoreStores & FcmNotifier Metadata Auth', () => {
  afterEach(() => {
    vi.unstubAllGlobals();
  });

  it('FirestoreMailboxStore enqueues, deduplicates, drains sorted, and prunes expired', async () => {
    const store = new FirestoreMailboxStore(createMockFirestore());
    await store.init();

    expect(
      await store.enqueue({
        msgId: 'msg-1',
        destTag: 'tag-a',
        packetBytes: new Uint8Array([1, 2, 3]),
        expiresAt: 2000,
        createdAt: 20,
      }),
    ).toBe(true);
    expect(
      await store.enqueue({
        msgId: 'msg-1',
        destTag: 'tag-a',
        packetBytes: new Uint8Array([1, 2, 3]),
        expiresAt: 2000,
        createdAt: 20,
      }),
    ).toBe(false);
    expect(
      await store.enqueue({
        msgId: 'msg-2',
        destTag: 'tag-a',
        packetBytes: new Uint8Array([4, 5]),
        expiresAt: 2000,
        createdAt: 10,
      }),
    ).toBe(true);
    expect(
      await store.enqueue({
        msgId: 'msg-expired',
        destTag: 'tag-a',
        packetBytes: new Uint8Array([9]),
        expiresAt: 500,
        createdAt: 5,
      }),
    ).toBe(true);

    expect(await store.count()).toBe(3);

    const drained = await store.drainByDestTags(['tag-a'], 1000);
    expect(drained.map((d) => d.msgId)).toEqual(['msg-2', 'msg-1']);
    expect(await store.count()).toBe(0);
  });

  it('FirestoreDirectoryStore enforces unique handles and paginates listSince', async () => {
    const store = new FirestoreDirectoryStore(createMockFirestore());
    await store.upsert({
      serverRoutingToken: 'tok-b',
      uid: 'uid-b',
      handle: 'bob',
      displayName: 'Bob',
      ed25519Pub: 'eb',
      x25519Pub: 'xb',
      sig: 'sb',
      updatedAt: 200,
    });
    await store.upsert({
      serverRoutingToken: 'tok-a',
      uid: 'uid-a',
      handle: 'alice',
      displayName: 'Alice',
      ed25519Pub: 'ea',
      x25519Pub: 'xa',
      sig: 'sa',
      updatedAt: 100,
    });

    await expect(
      store.upsert({
        serverRoutingToken: 'tok-c',
        uid: 'uid-c',
        handle: 'alice',
        displayName: 'Impostor',
        ed25519Pub: 'ec',
        x25519Pub: 'xc',
        sig: 'sc',
        updatedAt: 300,
      }),
    ).rejects.toThrow('Handle already registered by another identity');

    expect((await store.findByHandle('@Alice'))?.serverRoutingToken).toBe('tok-a');
    expect((await store.findByToken('TOK-B'))?.handle).toBe('bob');

    const page1 = await store.listSince(100, 1);
    expect(page1.map((e) => e.serverRoutingToken)).toEqual(['tok-a']);
    const page2 = await store.listSince(100, 5, 'tok-a');
    expect(page2.map((e) => e.serverRoutingToken)).toEqual(['tok-b']);
  });

  it('FirestoreLeaseStore merges top-2 leases, enforces cooldowns, and binds tags', async () => {
    const store = new FirestoreLeaseStore(createMockFirestore(), 600);
    await store.upsertLease(
      { serverRoutingToken: 'tok-1', gwId: 'gw-3', leaseTagHex: 'lt3', hopDistance: 3, issuedAt: 10, expiresAt: 500 },
      100,
    );
    await store.upsertLease(
      { serverRoutingToken: 'tok-1', gwId: 'gw-1', leaseTagHex: 'lt1', hopDistance: 1, issuedAt: 11, expiresAt: 500 },
      100,
    );
    const res = await store.upsertLease(
      { serverRoutingToken: 'tok-1', gwId: 'gw-2', leaseTagHex: 'lt2', hopDistance: 2, issuedAt: 12, expiresAt: 500 },
      100,
    );
    expect(res.accepted).toBe(true);
    expect(res.leases.map((l) => l.gwId)).toEqual(['gw-1', 'gw-2']);

    await store.removeBridgeLease('tok-1', 'gw-1', 110, 30);
    const blocked = await store.upsertLease(
      { serverRoutingToken: 'tok-1', gwId: 'gw-1', leaseTagHex: 'lt1', hopDistance: 1, issuedAt: 11, expiresAt: 500 },
      120,
    );
    expect(blocked.accepted).toBe(false);

    await store.bindTags('tok-1', ['tag-x'], 60, 100);
    expect(await store.resolveTokensByTag('tag-x', 120)).toEqual(['tok-1']);
    expect(await store.resolveTokensByTag('tag-x', 200)).toEqual([]);

    await store.registerPubKey('tok-1', 'ABCD');
    expect(await store.getPubKey('tok-1')).toBe('abcd');
    expect(await store.ping()).toBe(true);
  });

  it('FirestoreFcmTokenStore and FcmNotifier cache metadata server OAuth2 tokens', async () => {
    const tokenStore = new FirestoreFcmTokenStore(createMockFirestore());
    await tokenStore.upsertToken('tok-1', 'fcm-device-1', 100);
    expect(await tokenStore.getToken('tok-1')).toBe('fcm-device-1');

    const fetchMock = vi.fn(async (input: string | URL) => {
      const url = String(input);
      if (url.startsWith('http://metadata.google.internal')) {
        return new Response(JSON.stringify({ access_token: 'meta-oauth-tok', expires_in: 3600 }), {
          status: 200,
        });
      }
      return new Response(JSON.stringify({ name: 'projects/p/messages/1' }), { status: 200 });
    });
    vi.stubGlobal('fetch', fetchMock);

    const notifier = new FcmNotifier('bold-device-q3zd3', undefined, tokenStore, 2_000);
    expect(await notifier.notifyMailboxPending('tok-1', 'dest-1')).toBe(true);
    expect(await notifier.notifyMailboxPending('tok-1', 'dest-2')).toBe(true);

    const metadataCalls = fetchMock.mock.calls.filter(([u]) =>
      String(u).startsWith('http://metadata.google.internal'),
    );
    const fcmCalls = fetchMock.mock.calls.filter(([u]) =>
      String(u).startsWith('https://fcm.googleapis.com'),
    );
    expect(metadataCalls).toHaveLength(1);
    expect(fcmCalls).toHaveLength(2);
  });

  it('accepts REGISTER_FCM over WebSocket after AUTH_OK', async () => {
    const { ed25519 } = await import('@noble/curves/ed25519');
    const { WebSocket } = await import('ws');
    const crypto = await import('../src/protocol/crypto.js');
    const { createRelayServer } = await import('../src/index.js');

    const srv = await createRelayServer({ host: '127.0.0.1', port: 0 });
    const addr = await srv.start();
    const port = Number(new URL(addr).port);

    try {
      const priv = ed25519.utils.randomPrivateKey();
      const pub = ed25519.getPublicKey(priv);
      const token = crypto.bytesToHex(crypto.deriveServerRoutingToken(pub));

      const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
      const ack = await new Promise<{ type: string; ok: boolean }>((resolve, reject) => {
        ws.on('message', (d) => {
          const m = JSON.parse(d.toString()) as { type: string; nonce?: string; ok?: boolean };
          if (m.type === 'AUTH_CHALLENGE' && m.nonce) {
            const sig = crypto.bytesToHex(
              ed25519.sign(crypto.buildWsAuthPayload(m.nonce, token, ''), priv),
            );
            ws.send(
              JSON.stringify({
                type: 'AUTH_RESPONSE',
                serverRoutingToken: token,
                ed25519Pub: crypto.bytesToHex(pub),
                nonce: m.nonce,
                bridgeActive: false,
                sig,
              }),
            );
          } else if (m.type === 'AUTH_OK') {
            ws.send(JSON.stringify({ type: 'REGISTER_FCM', fcmToken: 'late-fcm-token-123' }));
          } else if (m.type === 'REGISTER_FCM_ACK') {
            resolve({ type: m.type, ok: Boolean(m.ok) });
          }
        });
        ws.on('error', reject);
      });

      expect(ack).toEqual({ type: 'REGISTER_FCM_ACK', ok: true });
      ws.close();
    } finally {
      await srv.close();
    }
  });
});
