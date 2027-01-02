import { Firestore } from '@google-cloud/firestore';
import { LeaseStore, LeaseUpsertResult, ReachLeaseEntry } from '../leases/RedisLeaseStore.js';
import { MailboxEntry, MailboxStore } from '../mailbox/PostgresMailbox.js';
import { FcmTokenStore } from '../push/FcmNotifier.js';
import { DirectoryEntry, DirectoryStore } from '../routes/DirectoryRoutes.js';

interface CooldownEntry {
  blockedUpToIssuedAt: number;
  cooldownUntilSec: number;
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

export class FirestoreMailboxStore implements MailboxStore {
  private readonly col;

  constructor(private readonly db: Firestore) {
    this.col = db.collection('mrgram_mailbox');
  }

  async init(): Promise<void> {}

  async enqueue(entry: MailboxEntry): Promise<boolean> {
    const id = entry.msgId.trim().toLowerCase();
    const docRef = this.col.doc(id);
    try {
      await docRef.create({
        msgId: id,
        destTag: entry.destTag.trim().toLowerCase(),
        serverRoutingToken: entry.serverRoutingToken ?? null,
        packetBase64: Buffer.from(entry.packetBytes).toString('base64'),
        expiresAt: entry.expiresAt,
        createdAt: entry.createdAt,
      });
      return true;
    } catch (err: unknown) {
      const code = (err as { code?: number | string })?.code;
      if (code === 6 || code === 'ALREADY_EXISTS') {
        return false;
      }
      throw err;
    }
  }

  async drainByDestTags(destTags: string[], nowSec: number): Promise<MailboxEntry[]> {
    if (destTags.length === 0) return [];
    const normTags = [...new Set(destTags.map((t) => t.trim().toLowerCase()).filter(Boolean))];
    const out: MailboxEntry[] = [];
    const toDelete: FirebaseFirestore.DocumentReference[] = [];

    for (let i = 0; i < normTags.length; i += 30) {
      const chunk = normTags.slice(i, i + 30);
      const snap = await this.col.where('destTag', 'in', chunk).get();
      for (const doc of snap.docs) {
        const d = doc.data();
        toDelete.push(doc.ref);
        if (typeof d.expiresAt === 'number' && d.expiresAt >= nowSec) {
          out.push({
            msgId: String(d.msgId),
            destTag: String(d.destTag),
            serverRoutingToken: typeof d.serverRoutingToken === 'string' ? d.serverRoutingToken : undefined,
            packetBytes: new Uint8Array(Buffer.from(String(d.packetBase64), 'base64')),
            expiresAt: Number(d.expiresAt),
            createdAt: Number(d.createdAt),
          });
        }
      }
    }

    if (toDelete.length > 0) {
      const batch = this.db.batch();
      for (const ref of toDelete) {
        batch.delete(ref);
      }
      await batch.commit();
    }

    out.sort((a, b) => a.createdAt - b.createdAt);
    return out;
  }

  async deleteByMsgId(msgId: string): Promise<boolean> {
    const id = msgId.trim().toLowerCase();
    const ref = this.col.doc(id);
    const snap = await ref.get();
    if (!snap.exists) return false;
    await ref.delete();
    return true;
  }

  async pruneExpired(nowSec: number): Promise<number> {
    const snap = await this.col.where('expiresAt', '<', nowSec).limit(200).get();
    if (snap.empty) return 0;
    const batch = this.db.batch();
    for (const doc of snap.docs) {
      batch.delete(doc.ref);
    }
    await batch.commit();
    return snap.size;
  }

  async count(): Promise<number> {
    const agg = await this.col.count().get();
    return agg.data().count;
  }

  async close(): Promise<void> {}
}

export class FirestoreDirectoryStore implements DirectoryStore {
  private readonly col;

  constructor(private readonly db: Firestore) {
    this.col = db.collection('mrgram_directory');
  }

  async init(): Promise<void> {}

  async upsert(entry: DirectoryEntry): Promise<void> {
    const token = entry.serverRoutingToken.trim().toLowerCase();
    const handle = entry.handle.trim().replace(/^@+/, '').toLowerCase();

    await this.db.runTransaction(async (tx) => {
      const existingHandleSnap = await tx.get(this.col.where('handle', '==', handle).limit(1));
      for (const doc of existingHandleSnap.docs) {
        if (doc.id !== token) {
          throw new Error('Handle already registered by another identity');
        }
      }
      tx.set(this.col.doc(token), {
        serverRoutingToken: token,
        uid: entry.uid,
        handle,
        displayName: entry.displayName,
        ed25519Pub: entry.ed25519Pub,
        x25519Pub: entry.x25519Pub,
        sig: entry.sig,
        updatedAt: entry.updatedAt,
      });
    });
  }

  async findByHandle(handle: string): Promise<DirectoryEntry | null> {
    const norm = handle.trim().replace(/^@+/, '').toLowerCase();
    const snap = await this.col.where('handle', '==', norm).limit(1).get();
    if (snap.empty) return null;
    return snap.docs[0].data() as DirectoryEntry;
  }

  async findByToken(token: string): Promise<DirectoryEntry | null> {
    const norm = token.trim().toLowerCase();
    const snap = await this.col.doc(norm).get();
    return snap.exists ? (snap.data() as DirectoryEntry) : null;
  }

  async listSince(sinceSec: number, limit: number, afterToken?: string): Promise<DirectoryEntry[]> {
    const snap =
      sinceSec > 0
        ? await this.col.where('updatedAt', '>=', sinceSec).get()
        : await this.col.get();

    const rows = snap.docs.map((d) => d.data() as DirectoryEntry);
    rows.sort((a, b) => {
      if (a.updatedAt !== b.updatedAt) return a.updatedAt - b.updatedAt;
      return a.serverRoutingToken.localeCompare(b.serverRoutingToken);
    });

    const filtered =
      afterToken && sinceSec > 0
        ? rows.filter(
            (r) =>
              r.updatedAt > sinceSec ||
              (r.updatedAt === sinceSec && r.serverRoutingToken > afterToken.trim().toLowerCase()),
          )
        : afterToken
          ? rows.filter((r) => r.serverRoutingToken > afterToken.trim().toLowerCase())
          : rows;

    return filtered.slice(0, Math.max(1, limit));
  }
}

export class FirestoreFcmTokenStore implements FcmTokenStore {
  private readonly col;

  constructor(db: Firestore) {
    this.col = db.collection('mrgram_fcm_tokens');
  }

  async init(): Promise<void> {}

  async upsertToken(serverRoutingToken: string, fcmToken: string, nowSec: number): Promise<void> {
    const token = serverRoutingToken.trim().toLowerCase();
    await this.col.doc(token).set({
      serverRoutingToken: token,
      fcmToken,
      updatedAt: nowSec,
    });
  }

  async getToken(serverRoutingToken: string): Promise<string | undefined> {
    const snap = await this.col.doc(serverRoutingToken.trim().toLowerCase()).get();
    const val = snap.data()?.fcmToken;
    return typeof val === 'string' && val.length > 0 ? val : undefined;
  }

  async deleteToken(serverRoutingToken: string): Promise<boolean> {
    const ref = this.col.doc(serverRoutingToken.trim().toLowerCase());
    const snap = await ref.get();
    if (!snap.exists) return false;
    await ref.delete();
    return true;
  }
}

export class FirestoreLeaseStore implements LeaseStore {
  private readonly leasesCol;
  private readonly tagsCol;

  constructor(
    private readonly db: Firestore,
    private readonly defaultLeaseTtlSec = 600,
  ) {
    this.leasesCol = db.collection('mrgram_leases');
    this.tagsCol = db.collection('mrgram_tag_bindings');
  }

  async init(): Promise<void> {}

  async upsertLease(entry: ReachLeaseEntry, nowSec: number): Promise<LeaseUpsertResult> {
    if (entry.expiresAt <= nowSec) {
      return { accepted: false, reason: 'Lease already expired', leases: [] };
    }
    const token = entry.serverRoutingToken.trim().toLowerCase();
    const ref = this.leasesCol.doc(token);

    return this.db.runTransaction(async (tx) => {
      const snap = await tx.get(ref);
      const data = snap.data() ?? {};
      const cooldowns = (data.cooldowns as Record<string, CooldownEntry> | undefined) ?? {};
      const cd = cooldowns[entry.gwId];
      if (cd && nowSec < cd.cooldownUntilSec && entry.issuedAt <= cd.blockedUpToIssuedAt) {
        const active = ((data.leases as ReachLeaseEntry[] | undefined) ?? []).filter(
          (l) => l.expiresAt > nowSec,
        );
        return {
          accepted: false,
          reason: 'Bridge lease in withdraw cooldown',
          leases: active,
        };
      }

      const existing = (data.leases as ReachLeaseEntry[] | undefined) ?? [];
      const merged = mergeTopTwoLeases(existing, { ...entry, serverRoutingToken: token }, nowSec);
      tx.set(
        ref,
        {
          leases: merged,
          cooldowns,
          updatedAt: nowSec,
        },
        { merge: true },
      );
      return { accepted: true, leases: merged };
    });
  }

  async getActiveLeases(serverRoutingToken: string, nowSec: number): Promise<ReachLeaseEntry[]> {
    const token = serverRoutingToken.trim().toLowerCase();
    const snap = await this.leasesCol.doc(token).get();
    if (!snap.exists) return [];
    const leases = (snap.data()?.leases as ReachLeaseEntry[] | undefined) ?? [];
    return leases.filter((l) => l.expiresAt > nowSec);
  }

  async removeBridgeLease(
    serverRoutingToken: string,
    gwId: string,
    nowSec: number,
    cooldownSec = 30,
  ): Promise<void> {
    const token = serverRoutingToken.trim().toLowerCase();
    const ref = this.leasesCol.doc(token);

    await this.db.runTransaction(async (tx) => {
      const snap = await tx.get(ref);
      if (!snap.exists) return;
      const data = snap.data() ?? {};
      const existing = (data.leases as ReachLeaseEntry[] | undefined) ?? [];
      const removed = existing.find((l) => l.gwId === gwId);
      const next = existing.filter((l) => l.gwId !== gwId && l.expiresAt > nowSec);
      const cooldowns = (data.cooldowns as Record<string, CooldownEntry> | undefined) ?? {};
      if (removed) {
        cooldowns[gwId] = {
          blockedUpToIssuedAt: removed.issuedAt,
          cooldownUntilSec: nowSec + cooldownSec,
        };
      }
      tx.set(ref, { leases: next, cooldowns, updatedAt: nowSec }, { merge: true });
    });
  }

  async bindTags(
    serverRoutingToken: string,
    destTags: string[],
    ttlSec: number,
    nowSec: number,
  ): Promise<void> {
    const token = serverRoutingToken.trim().toLowerCase();
    const expiresAt = nowSec + Math.max(1, ttlSec || this.defaultLeaseTtlSec);
    const normTags = [...new Set(destTags.map((t) => t.trim().toLowerCase()).filter(Boolean))];
    if (normTags.length === 0) return;

    await Promise.all(
      normTags.map((tag) =>
        this.tagsCol.doc(tag).set(
          {
            tokens: { [token]: expiresAt },
            updatedAt: nowSec,
          },
          { merge: true },
        ),
      ),
    );
  }

  async resolveTokensByTag(destTagHex: string, nowSec: number): Promise<string[]> {
    const tag = destTagHex.trim().toLowerCase();
    const snap = await this.tagsCol.doc(tag).get();
    if (!snap.exists) return [];
    const tokens = (snap.data()?.tokens as Record<string, number> | undefined) ?? {};
    return Object.entries(tokens)
      .filter(([, exp]) => typeof exp === 'number' && exp > nowSec)
      .map(([tok]) => tok);
  }

  async registerPubKey(serverRoutingToken: string, ed25519PubHex: string): Promise<void> {
    const token = serverRoutingToken.trim().toLowerCase();
    await this.leasesCol.doc(token).set(
      { pubKey: ed25519PubHex.trim().toLowerCase() },
      { merge: true },
    );
  }

  async getPubKey(serverRoutingToken: string): Promise<string | null> {
    const snap = await this.leasesCol.doc(serverRoutingToken.trim().toLowerCase()).get();
    const val = snap.data()?.pubKey;
    return typeof val === 'string' && val.length > 0 ? val : null;
  }

  async pruneExpired(nowSec: number): Promise<void> {
    const snap = await this.leasesCol.where('updatedAt', '<', nowSec - this.defaultLeaseTtlSec).limit(100).get();
    if (snap.empty) return;
    const batch = this.db.batch();
    for (const doc of snap.docs) {
      const data = doc.data();
      const active = ((data.leases as ReachLeaseEntry[] | undefined) ?? []).filter(
        (l) => l.expiresAt > nowSec,
      );
      if (active.length === 0 && !data.pubKey) {
        batch.delete(doc.ref);
      } else if (active.length !== ((data.leases as ReachLeaseEntry[] | undefined) ?? []).length) {
        batch.set(doc.ref, { leases: active }, { merge: true });
      }
    }
    await batch.commit();
  }

  async ping(): Promise<boolean> {
    try {
      await this.db.collection('mrgram_health').doc('ping').get();
      return true;
    } catch {
      return false;
    }
  }

  async close(): Promise<void> {}
}
