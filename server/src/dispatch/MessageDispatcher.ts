import {
  decodeMrGramPacket,
  decodeReachLease,
  encodeReachLeaseUnsigned,
  MrGramPacket,
  PacketType,
} from '../protocol/cbor.js';
import { bytesToHex, hexToBytes, verifyEd25519 } from '../protocol/crypto.js';
import { InMemoryLeaseStore, LeaseStore, ReachLeaseEntry } from '../leases/RedisLeaseStore.js';
import { MailboxStore } from '../mailbox/PostgresMailbox.js';
import { PushNotifier } from '../push/FcmNotifier.js';
import { DirectoryStore } from '../routes/DirectoryRoutes.js';
import { ClientSession, SocketManager } from '../ws/SocketManager.js';

export interface PacketUpPayload {
  type: 'PACKET_UP';
  packetB64: string;
  targetTokenHex?: string;
  relayedViaBridge?: boolean;
}

export interface ReachFailedWsPayload {
  type: 'REACH_FAILED';
  msgId: string;
  gwId?: string;
  destTag?: string;
  reason?: string;
}

export interface DispatchOutcome {
  ok: boolean;
  error?: string;
  msgIdHex?: string;
  packetIdHex?: string;
  deliveredToSocket?: boolean;
  storedInMailbox?: boolean;
  routeReason?: 'DIRECT_WS' | 'RETURN_ACK' | 'LEASE_REGISTERED' | 'BRIDGE_DELIVER' | 'MAILBOX';
  viaGwId?: string;
}

interface PendingBridgeDelivery {
  msgIdHex: string;
  destTagHex: string;
  targetToken: string;
  rawBytes: Uint8Array;
  createdAt: number;
  expiresAt: number;
  activeLease: ReachLeaseEntry;
  remainingLeases: ReachLeaseEntry[];
  timer: ReturnType<typeof setTimeout>;
}

export class MessageDispatcher {
  private readonly maxMailboxTtlSec: number;
  private readonly leaseStore: LeaseStore;
  private readonly directoryStore?: DirectoryStore;
  private readonly bridgeDeliverTimeoutMs: number;
  private readonly pendingDeliveries = new Map<string, PendingBridgeDelivery>();

  constructor(
    private readonly socketManager: SocketManager,
    private readonly mailboxStore: MailboxStore,
    private readonly pushNotifier: PushNotifier,
    maxMailboxTtlSec: number = 72 * 3600,
    leaseStore: LeaseStore = new InMemoryLeaseStore(),
    directoryStore?: DirectoryStore,
    bridgeDeliverTimeoutMs: number = 15_000,
  ) {
    this.maxMailboxTtlSec = maxMailboxTtlSec;
    this.leaseStore = leaseStore;
    this.directoryStore = directoryStore;
    this.bridgeDeliverTimeoutMs = bridgeDeliverTimeoutMs;
  }

  async handlePacketUp(
    sender: ClientSession,
    msg: PacketUpPayload,
    nowSec: number = Math.floor(Date.now() / 1000),
  ): Promise<DispatchOutcome> {
    if (!sender.authenticated) {
      return { ok: false, error: 'Unauthenticated WebSocket session' };
    }
    if (!msg.packetB64 || typeof msg.packetB64 !== 'string') {
      return { ok: false, error: 'Missing packetB64' };
    }

    let rawBytes: Uint8Array;
    try {
      rawBytes = Buffer.from(msg.packetB64, 'base64url');
    } catch {
      return { ok: false, error: 'Invalid base64url packet encoding' };
    }
    if (rawBytes.length === 0 || rawBytes.length > 40 * 1024) {
      return { ok: false, error: 'Packet size out of bounds' };
    }

    let pkt: MrGramPacket;
    try {
      pkt = decodeMrGramPacket(rawBytes);
    } catch (err) {
      return { ok: false, error: `Invalid CBOR packet: ${(err as Error).message}` };
    }

    if (pkt.type === PacketType.GW_BEACON) {
      return { ok: false, error: 'GW_BEACON is BLE-local and cannot be uploaded' };
    }
    if (pkt.type === PacketType.BLOOM_REQ || pkt.type === PacketType.BLOOM_RES) {
      return { ok: false, error: 'BLOOM_REQ/BLOOM_RES are BLE-local DTN sync frames and cannot be uploaded' };
    }
    if (pkt.type === PacketType.FILE_CHUNK) {
      return { ok: false, error: 'FILE_CHUNK is P2P/local only and cannot be uploaded over WebSocket' };
    }
    if (pkt.payload_ciphertext.length > 32 * 1024) {
      return { ok: false, error: 'Payload exceeds 32 KB limit' };
    }
    if (pkt.expires_at < nowSec) {
      return { ok: false, error: 'Packet expired' };
    }

    const msgIdHex = bytesToHex(pkt.msg_id);
    const packetIdHex = bytesToHex(pkt.packet_id);
    const destTagHex = bytesToHex(pkt.dest_tag);

    // Handle signed REACH_LEASE upload from Bridge G2
    if (pkt.type === PacketType.REACH_LEASE) {
      return this.handleReachLeaseUp(sender, pkt, msgIdHex, packetIdHex, destTagHex, nowSec);
    }

    if (sender.bridgeActive && sender.gwId && pkt.type !== PacketType.ACK) {
      this.socketManager.recordOriginBridge(msgIdHex, sender.gwId, nowSec, sender.id);
    }

    if (pkt.type === PacketType.ACK) {
      this.cancelPendingBridgeDelivery(msgIdHex);
      await this.mailboxStore.deleteByMsgId(msgIdHex);
    }

    const packetB64 = Buffer.from(rawBytes).toString('base64url');

    // 1. Direct online WebSocket subscribers matching rotating 12-byte dest_tag
    const subscribers = this.socketManager
      .getSubscribersForTag(destTagHex)
      .filter((s) => s.id !== sender.id);

    if (subscribers.length > 0) {
      let pushed = false;
      for (const sub of subscribers) {
        if (
          this.socketManager.sendJson(sub, {
            type: 'PACKET_DOWN',
            packetB64,
            destTag: destTagHex,
            msgId: msgIdHex,
            reason: 'DIRECT_WS',
          })
        ) {
          pushed = true;
        }
      }
      if (pushed) {
        this.socketManager.sendJson(sender, {
          type: 'UPLOAD_ACK',
          msgId: msgIdHex,
          packetId: packetIdHex,
          stage: 'AT_SERVER',
          deliveredToSocket: true,
        });
        return {
          ok: true,
          msgIdHex,
          packetIdHex,
          deliveredToSocket: true,
          storedInMailbox: false,
          routeReason: 'DIRECT_WS',
        };
      }
    }

    // 2. Scenario 2/3 Return ACK routing: push DELIVERY_ACK back down origin Bridge WSS
    if (pkt.type === PacketType.ACK) {
      const originBridge = this.socketManager.getOriginBridgeSocket(msgIdHex, nowSec);
      if (originBridge && originBridge.id !== sender.id) {
        const sent = this.socketManager.sendJson(originBridge, {
          type: 'PACKET_DOWN',
          packetB64,
          destTag: destTagHex,
          msgId: msgIdHex,
          reason: 'RETURN_ACK',
        });
        if (sent) {
          this.socketManager.sendJson(sender, {
            type: 'UPLOAD_ACK',
            msgId: msgIdHex,
            packetId: packetIdHex,
            stage: 'AT_SERVER',
            deliveredToSocket: true,
          });
          return {
            ok: true,
            msgIdHex,
            packetIdHex,
            deliveredToSocket: true,
            storedInMailbox: false,
            routeReason: 'RETURN_ACK',
          };
        }
      }
    }

    // 3. Step 5 Dual-Bridge lookup via RedisLeaseStore (offline Target D reachable behind Bridge G2)
    if (
      pkt.type === PacketType.MSG ||
      pkt.type === PacketType.SOS_FLARE ||
      pkt.type === PacketType.ACK ||
      pkt.type === PacketType.FILE_OFFER ||
      pkt.type === PacketType.FILE_ACCEPT ||
      pkt.type === PacketType.FILE_RESUME
    ) {
      const existingPending = this.pendingDeliveries.get(msgIdHex);
      if (existingPending) {
        this.socketManager.sendJson(sender, {
          type: 'UPLOAD_ACK',
          msgId: msgIdHex,
          packetId: packetIdHex,
          stage: 'AT_SERVER',
          deliveredToSocket: true,
        });
        return {
          ok: true,
          msgIdHex,
          packetIdHex,
          deliveredToSocket: true,
          storedInMailbox: false,
          routeReason: 'BRIDGE_DELIVER',
          viaGwId: existingPending.activeLease.gwId,
        };
      }

      const candidateTokens = msg.targetTokenHex?.trim()
        ? [msg.targetTokenHex.trim().toLowerCase()]
        : await this.leaseStore.resolveTokensByTag(destTagHex, nowSec);

      const liveLeases: ReachLeaseEntry[] = [];
      const seenGwIds = new Set<string>();
      for (const token of candidateTokens) {
        const active = await this.leaseStore.getActiveLeases(token, nowSec);
        for (const lease of active) {
          if (sender.gwId && lease.gwId === sender.gwId) continue;
          if (seenGwIds.has(lease.gwId)) continue;
          if (this.socketManager.getActiveBridgeSession(lease.gwId)) {
            seenGwIds.add(lease.gwId);
            liveLeases.push(lease);
          }
        }
      }

      if (liveLeases.length > 0) {
        liveLeases.sort((a, b) => a.hopDistance - b.hopDistance || b.issuedAt - a.issuedAt);
        const primary = liveLeases[0];
        const dispatched = this.dispatchToBridgeLease(
          msgIdHex,
          destTagHex,
          primary.serverRoutingToken,
          rawBytes,
          pkt.created_at,
          pkt.expires_at,
          primary,
          liveLeases.slice(1),
        );
        if (dispatched) {
          this.socketManager.sendJson(sender, {
            type: 'UPLOAD_ACK',
            msgId: msgIdHex,
            packetId: packetIdHex,
            stage: 'AT_SERVER',
            deliveredToSocket: true,
          });
          return {
            ok: true,
            msgIdHex,
            packetIdHex,
            deliveredToSocket: true,
            storedInMailbox: false,
            routeReason: 'BRIDGE_DELIVER',
            viaGwId: primary.gwId,
          };
        }
      }
    }

    // 4. Fallback: Store opaque E2EE packet in Postgres mailbox (<= 72h TTL) + silent FCM wakeup
    const explicitToken = msg.targetTokenHex?.trim().toLowerCase() || undefined;
    const resolvedTokens = explicitToken ? [explicitToken] : await this.leaseStore.resolveTokensByTag(destTagHex, nowSec);
    const wakeToken = explicitToken ?? resolvedTokens[0];
    await this.enqueueMailbox(msgIdHex, destTagHex, wakeToken, rawBytes, pkt.created_at, pkt.expires_at, nowSec);

    this.socketManager.sendJson(sender, {
      type: 'UPLOAD_ACK',
      msgId: msgIdHex,
      packetId: packetIdHex,
      stage: 'AT_SERVER',
      deliveredToSocket: false,
    });
    return {
      ok: true,
      msgIdHex,
      packetIdHex,
      deliveredToSocket: false,
      storedInMailbox: true,
      routeReason: 'MAILBOX',
    };
  }

  private async handleReachLeaseUp(
    sender: ClientSession,
    pkt: MrGramPacket,
    msgIdHex: string,
    packetIdHex: string,
    destTagHex: string,
    nowSec: number,
  ): Promise<DispatchOutcome> {
    if (!sender.bridgeActive || !sender.gwId) {
      return { ok: false, error: 'REACH_LEASE upload requires an active Bridge session' };
    }

    let lease;
    try {
      lease = decodeReachLease(pkt.payload_ciphertext);
    } catch (err) {
      return { ok: false, error: `Invalid REACH_LEASE payload: ${(err as Error).message}` };
    }

    if (lease.gw_id !== sender.gwId) {
      return { ok: false, error: 'REACH_LEASE gw_id does not match authenticated Bridge session' };
    }
    if (lease.hop_distance < 0 || lease.hop_distance > 7) {
      return { ok: false, error: 'REACH_LEASE hop_distance out of bounds (0..7)' };
    }
    const tokenHex = bytesToHex(lease.server_routing_token);
    const expectedLeaseTag = bytesToHex(lease.server_routing_token.subarray(0, 12));
    if (destTagHex !== expectedLeaseTag) {
      return { ok: false, error: 'REACH_LEASE dest_tag does not match server_routing_token prefix' };
    }

    const lifetimeSec = lease.expires_at - lease.issued_at;
    if (lifetimeSec < 60 || lifetimeSec > 600) {
      return { ok: false, error: 'REACH_LEASE lifetime must be within 60..600 seconds' };
    }
    if (lease.issued_at > nowSec + 60 || lease.issued_at < nowSec - 600 || lease.expires_at <= nowSec) {
      return { ok: false, error: 'REACH_LEASE timestamps out of valid window' };
    }

    const knownPub =
      (await this.leaseStore.getPubKey(tokenHex)) ??
      (await this.directoryStore?.findByToken(tokenHex))?.ed25519Pub ??
      null;
    if (!knownPub) {
      return { ok: false, error: 'Unknown identity public key for REACH_LEASE' };
    }

    const unsignedBytes = encodeReachLeaseUnsigned({
      server_routing_token: lease.server_routing_token,
      gw_id: lease.gw_id,
      hop_distance: lease.hop_distance,
      issued_at: lease.issued_at,
      expires_at: lease.expires_at,
    });
    if (!verifyEd25519(hexToBytes(knownPub), unsignedBytes, lease.target_sig)) {
      return { ok: false, error: 'Invalid REACH_LEASE Ed25519 signature' };
    }

    const result = await this.leaseStore.upsertLease(
      {
        serverRoutingToken: tokenHex,
        gwId: lease.gw_id,
        leaseTagHex: expectedLeaseTag,
        hopDistance: lease.hop_distance,
        issuedAt: lease.issued_at,
        expiresAt: lease.expires_at,
      },
      nowSec,
    );
    if (!result.accepted) {
      return { ok: false, error: result.reason ?? 'REACH_LEASE rejected' };
    }

    this.socketManager.sendJson(sender, {
      type: 'UPLOAD_ACK',
      msgId: msgIdHex,
      packetId: packetIdHex,
      stage: 'LEASE_REGISTERED',
      deliveredToSocket: true,
    });
    return {
      ok: true,
      msgIdHex,
      packetIdHex,
      deliveredToSocket: true,
      storedInMailbox: false,
      routeReason: 'LEASE_REGISTERED',
      viaGwId: lease.gw_id,
    };
  }

  async handleReachFailed(
    sender: ClientSession,
    msg: ReachFailedWsPayload,
    nowSec: number = Math.floor(Date.now() / 1000),
  ): Promise<{ ok: boolean; error?: string; action?: 'RETRIED_BACKUP' | 'MAILBOX_FALLBACK' | 'CLEARED' }> {
    if (!sender.authenticated) {
      return { ok: false, error: 'Unauthenticated WebSocket session' };
    }
    const msgIdHex = String(msg.msgId ?? '').trim().toLowerCase();
    if (!/^[0-9a-f]{32}$/.test(msgIdHex)) {
      return { ok: false, error: 'Invalid msgId in REACH_FAILED' };
    }
    const reportedGwId = sender.gwId ?? String(msg.gwId ?? '').trim();
    if (sender.gwId && msg.gwId && msg.gwId !== sender.gwId) {
      return { ok: false, error: 'REACH_FAILED gwId mismatch' };
    }
    if (!reportedGwId) {
      return { ok: false, error: 'Missing gwId on REACH_FAILED' };
    }

    return this.failoverBridgeDelivery(msgIdHex, reportedGwId, nowSec);
  }

  async handleBridgeDisconnected(
    gwId: string,
    nowSec: number = Math.floor(Date.now() / 1000),
  ): Promise<void> {
    const affected: string[] = [];
    for (const [msgIdHex, pending] of this.pendingDeliveries.entries()) {
      if (pending.activeLease.gwId === gwId) {
        affected.push(msgIdHex);
      }
    }
    for (const msgIdHex of affected) {
      await this.failoverBridgeDelivery(msgIdHex, gwId, nowSec);
    }
  }

  private dispatchToBridgeLease(
    msgIdHex: string,
    destTagHex: string,
    targetToken: string,
    rawBytes: Uint8Array,
    createdAt: number,
    expiresAt: number,
    lease: ReachLeaseEntry,
    remainingLeases: ReachLeaseEntry[],
  ): boolean {
    if (this.pendingDeliveries.has(msgIdHex)) {
      return true;
    }
    const session = this.socketManager.getActiveBridgeSession(lease.gwId);
    if (!session) return false;

    const sent = this.socketManager.sendJson(session, {
      type: 'PACKET_DOWN',
      packetB64: Buffer.from(rawBytes).toString('base64url'),
      destTag: destTagHex,
      leaseTag: lease.leaseTagHex,
      msgId: msgIdHex,
      gwId: lease.gwId,
      hopDistance: lease.hopDistance,
      reason: 'BRIDGE_DELIVER',
    });
    if (!sent) return false;

    const timer = setTimeout(() => {
      void this.failoverBridgeDelivery(msgIdHex, lease.gwId, Math.floor(Date.now() / 1000)).catch((err) => {
        console.error(`[MessageDispatcher] failover timeout error for ${msgIdHex}:`, err);
      });
    }, this.bridgeDeliverTimeoutMs);
    timer.unref();

    this.pendingDeliveries.set(msgIdHex, {
      msgIdHex,
      destTagHex,
      targetToken,
      rawBytes,
      createdAt,
      expiresAt,
      activeLease: lease,
      remainingLeases,
      timer,
    });
    return true;
  }

  private async failoverBridgeDelivery(
    msgIdHex: string,
    failedGwId: string,
    nowSec: number,
  ): Promise<{ ok: boolean; action: 'RETRIED_BACKUP' | 'MAILBOX_FALLBACK' | 'CLEARED' }> {
    const pending = this.pendingDeliveries.get(msgIdHex);
    if (!pending) {
      return { ok: true, action: 'CLEARED' };
    }
    if (pending.activeLease.gwId !== failedGwId) {
      return { ok: true, action: 'CLEARED' };
    }

    clearTimeout(pending.timer);
    this.pendingDeliveries.delete(msgIdHex);
    try {
      await this.leaseStore.removeBridgeLease(pending.targetToken, failedGwId, nowSec, 60);
    } catch (err) {
      console.error(`[MessageDispatcher] removeBridgeLease failed for ${failedGwId}:`, err);
    }

    for (let i = 0; i < pending.remainingLeases.length; i++) {
      const candidate = pending.remainingLeases[i];
      if (candidate.expiresAt <= nowSec) continue;
      if (
        this.dispatchToBridgeLease(
          pending.msgIdHex,
          pending.destTagHex,
          pending.targetToken,
          pending.rawBytes,
          pending.createdAt,
          pending.expiresAt,
          candidate,
          pending.remainingLeases.slice(i + 1),
        )
      ) {
        return { ok: true, action: 'RETRIED_BACKUP' };
      }
    }

    try {
      await this.enqueueMailbox(
        pending.msgIdHex,
        pending.destTagHex,
        pending.targetToken,
        pending.rawBytes,
        pending.createdAt,
        pending.expiresAt,
        nowSec,
      );
      return { ok: true, action: 'MAILBOX_FALLBACK' };
    } catch (err) {
      console.error(`[MessageDispatcher] enqueueMailbox fallback failed for ${msgIdHex}:`, err);
      return { ok: false, action: 'MAILBOX_FALLBACK' };
    }
  }

  private async enqueueMailbox(
    msgIdHex: string,
    destTagHex: string,
    targetToken: string | undefined,
    rawBytes: Uint8Array,
    createdAt: number,
    expiresAt: number,
    nowSec: number,
  ): Promise<void> {
    const cappedExpiresAt = Math.min(expiresAt, nowSec + this.maxMailboxTtlSec);
    const inserted = await this.mailboxStore.enqueue({
      msgId: msgIdHex,
      destTag: destTagHex,
      serverRoutingToken: targetToken,
      packetBytes: rawBytes,
      expiresAt: cappedExpiresAt,
      createdAt,
    });
    if (inserted) {
      await this.pushNotifier.notifyMailboxPending(targetToken, destTagHex);
    }
  }

  private cancelPendingBridgeDelivery(msgIdHex: string): void {
    const pending = this.pendingDeliveries.get(msgIdHex);
    if (pending) {
      clearTimeout(pending.timer);
      this.pendingDeliveries.delete(msgIdHex);
    }
  }

  close(): void {
    for (const pending of this.pendingDeliveries.values()) {
      clearTimeout(pending.timer);
    }
    this.pendingDeliveries.clear();
  }
}
