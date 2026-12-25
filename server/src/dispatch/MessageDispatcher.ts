import {
  decodeMrGramPacket,
  MrGramPacket,
  PacketType,
} from '../protocol/cbor.js';
import { bytesToHex } from '../protocol/crypto.js';
import { MailboxStore } from '../mailbox/PostgresMailbox.js';
import { PushNotifier } from '../push/FcmNotifier.js';
import { ClientSession, SocketManager } from '../ws/SocketManager.js';

export interface PacketUpPayload {
  type: 'PACKET_UP';
  packetB64: string;
  targetTokenHex?: string;
  relayedViaBridge?: boolean;
}

export interface DispatchOutcome {
  ok: boolean;
  error?: string;
  msgIdHex?: string;
  packetIdHex?: string;
  deliveredToSocket?: boolean;
  storedInMailbox?: boolean;
  routeReason?: 'DIRECT_WS' | 'RETURN_ACK' | 'MAILBOX';
}

export class MessageDispatcher {
  private readonly maxMailboxTtlSec: number;

  constructor(
    private readonly socketManager: SocketManager,
    private readonly mailboxStore: MailboxStore,
    private readonly pushNotifier: PushNotifier,
    maxMailboxTtlSec: number = 72 * 3600,
  ) {
    this.maxMailboxTtlSec = maxMailboxTtlSec;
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
    if (pkt.payload_ciphertext.length > 32 * 1024) {
      return { ok: false, error: 'Payload exceeds 32 KB limit' };
    }
    if (pkt.expires_at < nowSec) {
      return { ok: false, error: 'Packet expired' };
    }

    const msgIdHex = bytesToHex(pkt.msg_id);
    const packetIdHex = bytesToHex(pkt.packet_id);
    const destTagHex = bytesToHex(pkt.dest_tag);

    if (sender.bridgeActive && sender.gwId && pkt.type !== PacketType.ACK) {
      this.socketManager.recordOriginBridge(msgIdHex, sender.gwId, nowSec);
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

    // 2. Scenario 2 Return ACK routing: push DELIVERY_ACK back down origin Bridge WSS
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

    // 3. (Step 5 hook: RedisLeaseStore dual-bridge BRIDGE_DELIVER lookup goes here)

    // 4. Fallback: Store opaque E2EE packet in Postgres mailbox (<= 72h TTL) + silent FCM wakeup
    const cappedExpiresAt = Math.min(pkt.expires_at, nowSec + this.maxMailboxTtlSec);
    await this.mailboxStore.enqueue({
      msgId: msgIdHex,
      destTag: destTagHex,
      serverRoutingToken: msg.targetTokenHex?.trim().toLowerCase() || undefined,
      packetBytes: rawBytes,
      expiresAt: cappedExpiresAt,
      createdAt: pkt.created_at,
    });
    await this.pushNotifier.notifyMailboxPending(
      msg.targetTokenHex?.trim().toLowerCase() || undefined,
      destTagHex,
    );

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
}
