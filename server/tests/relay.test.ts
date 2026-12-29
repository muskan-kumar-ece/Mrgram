import { randomBytes } from 'node:crypto';
import net from 'node:net';
import { afterEach, describe, expect, it, vi } from 'vitest';
import WebSocket from 'ws';
import { createRelayServer, RelayServerInstance } from '../src/index.js';
import { MessageDispatcher } from '../src/dispatch/MessageDispatcher.js';
import { MinimalRespClient, RedisCommandClient, RedisLeaseStore } from '../src/leases/RedisLeaseStore.js';
import { InMemoryMailboxStore } from '../src/mailbox/PostgresMailbox.js';
import { FcmNotifier, InMemoryFcmTokenStore, PostgresFcmTokenStore } from '../src/push/FcmNotifier.js';
import { SocketManager } from '../src/ws/SocketManager.js';
import {
  encodeMrGramPacket,
  encodePacketAad,
  encodeReachLease,
  encodeReachLeaseUnsigned,
  PacketType,
  RouteHint,
} from '../src/protocol/cbor.js';
import {
  buildDirectoryRegisterPayload,
  buildWsAuthPayload,
  bytesToHex,
  deriveDestTag,
  deriveIdentityFromMnemonic,
  deriveServerRoutingToken,
  deriveSharedRendezvousSecret,
  entropyToBip39Mnemonic,
  hexToBytes,
  openXChaCha20,
  sealXChaCha20,
  signEd25519,
  utf8ToBytes,
} from '../src/protocol/crypto.js';

interface WsQueue {
  ws: WebSocket;
  nextMsg(): Promise<Record<string, unknown>>;
  tryNextMsg(timeoutMs?: number): Promise<Record<string, unknown> | null>;
  close(): Promise<void>;
}

async function connectWs(url: string): Promise<WsQueue> {
  const ws = new WebSocket(url);
  const queue: Record<string, unknown>[] = [];
  const waiters: Array<(msg: Record<string, unknown>) => void> = [];

  ws.on('message', (data) => {
    const parsed = JSON.parse(data.toString()) as Record<string, unknown>;
    const waiter = waiters.shift();
    if (waiter) waiter(parsed);
    else queue.push(parsed);
  });

  await new Promise<void>((resolve, reject) => {
    ws.once('open', () => resolve());
    ws.once('error', (err) => reject(err));
  });

  return {
    ws,
    nextMsg() {
      const immediate = queue.shift();
      if (immediate) return Promise.resolve(immediate);
      return new Promise((resolve, reject) => {
        const waiter = (msg: Record<string, unknown>) => {
          clearTimeout(timer);
          resolve(msg);
        };
        const timer = setTimeout(() => {
          const idx = waiters.indexOf(waiter);
          if (idx !== -1) waiters.splice(idx, 1);
          reject(new Error('WS message timeout'));
        }, 4000);
        waiters.push(waiter);
      });
    },
    tryNextMsg(timeoutMs = 150) {
      const immediate = queue.shift();
      if (immediate) return Promise.resolve(immediate);
      return new Promise((resolve) => {
        const waiter = (msg: Record<string, unknown>) => {
          clearTimeout(timer);
          resolve(msg);
        };
        const timer = setTimeout(() => {
          const idx = waiters.indexOf(waiter);
          if (idx !== -1) waiters.splice(idx, 1);
          resolve(null);
        }, timeoutMs);
        waiters.push(waiter);
      });
    },
    async close() {
      if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
        await new Promise<void>((resolve) => {
          ws.once('close', () => resolve());
          ws.close();
        });
      }
    },
  };
}

async function authenticateClient(
  wsUrl: string,
  identity: ReturnType<typeof deriveIdentityFromMnemonic>,
  opts: { gwId?: string; bridgeActive?: boolean; fcmToken?: string } = {},
): Promise<WsQueue> {
  const conn = await connectWs(wsUrl);
  const challenge = await conn.nextMsg();
  expect(challenge.type).toBe('AUTH_CHALLENGE');
  const nonce = String(challenge.nonce);
  const tokenHex = bytesToHex(deriveServerRoutingToken(identity.ed25519Pub));
  const gwId = opts.gwId ?? '';
  const payload = buildWsAuthPayload(nonce, tokenHex, gwId);
  const sig = signEd25519(identity.ed25519Priv, payload);

  conn.ws.send(
    JSON.stringify({
      type: 'AUTH_RESPONSE',
      serverRoutingToken: tokenHex,
      ed25519Pub: bytesToHex(identity.ed25519Pub),
      nonce,
      gwId: gwId || undefined,
      bridgeActive: opts.bridgeActive ?? false,
      fcmToken: opts.fcmToken,
      sig: bytesToHex(sig),
    }),
  );

  const authOk = await conn.nextMsg();
  expect(authOk.type).toBe('AUTH_OK');
  return conn;
}

describe('MrGram Cloud Relay Server (Scenario 2)', () => {
  let server: RelayServerInstance | null = null;

  afterEach(async () => {
    if (server) {
      await server.close();
      server = null;
    }
  });

  it('routes Scenario 2 offline Bridge upload -> online Target -> return DELIVERY_ACK cleanly', async () => {
    server = await createRelayServer({
      host: '127.0.0.1',
      port: 0,
      mailboxTtlSec: 72 * 3600,
      originBridgeTtlSec: 900,
    });
    const addr = await server.start();
    const wsUrl = addr.replace(/^http/, 'ws') + '/ws';

    const aliceA = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('000102030405060708090a0b0c0d0e0f')));
    const bridgeC = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('101112131415161718191a1b1c1d1e1f')));
    const onlineD = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('202122232425262728292a2b2c2d2e2f')));

    const secretAD = deriveSharedRendezvousSecret(aliceA.x25519Priv, onlineD.x25519Pub, aliceA.uid, onlineD.uid);
    const nowSec = Math.floor(Date.now() / 1000);
    const destTagAD = deriveDestTag(secretAD, nowSec);

    const connC = await authenticateClient(wsUrl, bridgeC, { gwId: 'gw-bridge-c', bridgeActive: true });
    const connD = await authenticateClient(wsUrl, onlineD, { fcmToken: 'fcm-token-d' });

    connD.ws.send(JSON.stringify({ type: 'SUBSCRIBE_TAGS', destTags: [bytesToHex(destTagAD)] }));
    const subAck = await connD.nextMsg();
    expect(subAck.type).toBe('SUBSCRIBED');
    expect(subAck.count).toBe(1);

    // Presence query: D online, A offline
    const tokA = bytesToHex(deriveServerRoutingToken(aliceA.ed25519Pub));
    const tokD = bytesToHex(deriveServerRoutingToken(onlineD.ed25519Pub));
    connC.ws.send(JSON.stringify({ type: 'PRESENCE_QUERY', tokens: [tokA, tokD] }));
    const pres = await connC.nextMsg();
    expect(pres.type).toBe('PRESENCE_RESULT');
    expect((pres.online as Record<string, boolean>)[tokD]).toBe(true);
    expect((pres.online as Record<string, boolean>)[tokA]).toBe(false);

    // Offline A crafts E2EE MSG -> relayed by Bridge C -> uploaded to Server -> Online D
    const msgId = randomBytes(16);
    const pktId = randomBytes(16);
    const aad = encodePacketAad({ v: 1, type: PacketType.MSG, msg_id: msgId, dest_tag: destTagAD, created_at: nowSec });
    const sealed = sealXChaCha20(secretAD, randomBytes(24), utf8ToBytes('Bridge Scenario 2 works!'), aad);
    const msgBytes = encodeMrGramPacket({
      v: 1,
      type: PacketType.MSG,
      packet_id: pktId,
      msg_id: msgId,
      priority: 2,
      hop_count: 2,
      hop_limit: 5,
      created_at: nowSec,
      expires_at: nowSec + 3600,
      copies_left: 1,
      dest_tag: destTagAD,
      route_hint: RouteHint.GATEWAY_UP,
      pow_nonce: 0,
      payload_ciphertext: sealed,
    });

    connC.ws.send(
      JSON.stringify({
        type: 'PACKET_UP',
        packetB64: Buffer.from(msgBytes).toString('base64url'),
        targetTokenHex: tokD,
      }),
    );

    const uploadAckC = await connC.nextMsg();
    expect(uploadAckC.type).toBe('UPLOAD_ACK');
    expect(uploadAckC.stage).toBe('AT_SERVER');
    expect(uploadAckC.deliveredToSocket).toBe(true);

    const downOnD = await connD.nextMsg();
    expect(downOnD.type).toBe('PACKET_DOWN');
    expect(downOnD.reason).toBe('DIRECT_WS');
    const decodedMsg = Buffer.from(String(downOnD.packetB64), 'base64url');
    expect(bytesToHex(decodedMsg)).toBe(bytesToHex(msgBytes));
    const plaintext = Buffer.from(openXChaCha20(secretAD, sealed, aad)).toString('utf8');
    expect(plaintext).toBe('Bridge Scenario 2 works!');

    // Online D sends DELIVERY_ACK -> Server routes back to Bridge C
    const ackAad = encodePacketAad({ v: 1, type: PacketType.ACK, msg_id: msgId, dest_tag: destTagAD, created_at: nowSec });
    const ackBytes = encodeMrGramPacket({
      v: 1,
      type: PacketType.ACK,
      packet_id: randomBytes(16),
      msg_id: msgId,
      priority: 1,
      hop_count: 0,
      hop_limit: 7,
      created_at: nowSec,
      expires_at: nowSec + 3600,
      copies_left: 1,
      dest_tag: destTagAD,
      route_hint: RouteHint.GATEWAY_DOWN,
      pow_nonce: 0,
      payload_ciphertext: sealXChaCha20(secretAD, randomBytes(24), Uint8Array.from([4]), ackAad),
    });

    connD.ws.send(
      JSON.stringify({
        type: 'PACKET_UP',
        packetB64: Buffer.from(ackBytes).toString('base64url'),
      }),
    );

    const ackUploadReceipt = await connD.nextMsg();
    expect(ackUploadReceipt.type).toBe('UPLOAD_ACK');
    expect(ackUploadReceipt.deliveredToSocket).toBe(true);

    const returnAckOnC = await connC.nextMsg();
    expect(returnAckOnC.type).toBe('PACKET_DOWN');
    expect(returnAckOnC.reason).toBe('RETURN_ACK');
    expect(returnAckOnC.msgId).toBe(bytesToHex(msgId));

    // Offline D falls back to Mailbox + FCM wakeup, then drains on reconnect
    await connD.close();

    const offlineMsgId = randomBytes(16);
    const offlineBytes = encodeMrGramPacket({
      v: 1,
      type: PacketType.MSG,
      packet_id: randomBytes(16),
      msg_id: offlineMsgId,
      priority: 2,
      hop_count: 1,
      hop_limit: 6,
      created_at: nowSec,
      expires_at: nowSec + 3600,
      copies_left: 1,
      dest_tag: destTagAD,
      route_hint: RouteHint.GATEWAY_UP,
      pow_nonce: 0,
      payload_ciphertext: sealed,
    });
    connC.ws.send(
      JSON.stringify({
        type: 'PACKET_UP',
        packetB64: Buffer.from(offlineBytes).toString('base64url'),
        targetTokenHex: tokD,
      }),
    );

    const mailboxAck = await connC.nextMsg();
    expect(mailboxAck.type).toBe('UPLOAD_ACK');
    expect(mailboxAck.deliveredToSocket).toBe(false);
    expect(await server.mailboxStore.count()).toBe(1);
    expect(server.pushNotifier.recentEvents().some((e) => e.serverRoutingToken === tokD)).toBe(true);

    const connD2 = await authenticateClient(wsUrl, onlineD);
    connD2.ws.send(JSON.stringify({ type: 'SUBSCRIBE_TAGS', destTags: [bytesToHex(destTagAD)] }));
    const drained = await connD2.nextMsg();
    expect(drained.type).toBe('PACKET_DOWN');
    expect(drained.reason).toBe('MAILBOX_DRAIN');
    expect(drained.msgId).toBe(bytesToHex(offlineMsgId));
    const subAck2 = await connD2.nextMsg();
    expect(subAck2.drainedCount).toBe(1);
    expect(await server.mailboxStore.count()).toBe(0);

    await connC.close();
    await connD2.close();
  });

  it('rejects bad WS auth, expired/GW_BEACON uploads, and supports Directory register/lookup', async () => {
    server = await createRelayServer({
      host: '127.0.0.1',
      port: 0,
      mailboxTtlSec: 72 * 3600,
      originBridgeTtlSec: 900,
    });
    const addr = await server.start();
    const wsUrl = addr.replace(/^http/, 'ws') + '/ws';

    const alice = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('000102030405060708090a0b0c0d0e0f')));
    const bob = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('101112131415161718191a1b1c1d1e1f')));
    const tokAlice = bytesToHex(deriveServerRoutingToken(alice.ed25519Pub));

    // Tampered WS signature rejected
    const badConn = await connectWs(wsUrl);
    const ch = await badConn.nextMsg();
    badConn.ws.send(
      JSON.stringify({
        type: 'AUTH_RESPONSE',
        serverRoutingToken: tokAlice,
        ed25519Pub: bytesToHex(alice.ed25519Pub),
        nonce: ch.nonce,
        sig: bytesToHex(new Uint8Array(64)),
      }),
    );
    const authErr = await badConn.nextMsg();
    expect(authErr.type).toBe('AUTH_ERROR');
    await badConn.close();

    // Valid auth rejects expired & GW_BEACON packets
    const okConn = await authenticateClient(wsUrl, alice);
    const nowSec = Math.floor(Date.now() / 1000);
    const expiredBytes = encodeMrGramPacket({
      v: 1,
      type: PacketType.MSG,
      packet_id: randomBytes(16),
      msg_id: randomBytes(16),
      priority: 2,
      hop_count: 0,
      hop_limit: 7,
      created_at: nowSec - 100,
      expires_at: nowSec - 10,
      copies_left: 1,
      dest_tag: randomBytes(12),
      route_hint: RouteHint.GATEWAY_UP,
      pow_nonce: 0,
      payload_ciphertext: utf8ToBytes('old'),
    });
    okConn.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: Buffer.from(expiredBytes).toString('base64url') }));
    const errExpired = await okConn.nextMsg();
    expect(errExpired.type).toBe('ERROR');
    expect(String(errExpired.error)).toContain('expired');

    const beaconBytes = encodeMrGramPacket({
      v: 1,
      type: PacketType.GW_BEACON,
      packet_id: randomBytes(16),
      msg_id: randomBytes(16),
      priority: 1,
      hop_count: 0,
      hop_limit: 4,
      created_at: nowSec,
      expires_at: nowSec + 90,
      copies_left: 1,
      dest_tag: new Uint8Array(12),
      route_hint: RouteHint.LOCAL,
      pow_nonce: 0,
      payload_ciphertext: utf8ToBytes('beacon'),
    });
    okConn.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: Buffer.from(beaconBytes).toString('base64url') }));
    const errBeacon = await okConn.nextMsg();
    expect(errBeacon.type).toBe('ERROR');
    expect(String(errBeacon.error)).toContain('GW_BEACON');
    await okConn.close();

    // Directory register + lookup
    const dirPayload = buildDirectoryRegisterPayload(tokAlice, '@Alice_Camp', bytesToHex(alice.x25519Pub));
    const badReg = await server.app.inject({
      method: 'POST',
      url: '/api/v1/directory/register',
      payload: {
        uid: bytesToHex(alice.uid),
        serverRoutingToken: tokAlice,
        handle: '@Alice_Camp',
        displayName: 'Alice',
        ed25519Pub: bytesToHex(alice.ed25519Pub),
        x25519Pub: bytesToHex(alice.x25519Pub),
        sig: bytesToHex(signEd25519(bob.ed25519Priv, dirPayload)), // Wrong signer!
      },
    });
    expect(badReg.statusCode).toBe(401);

    const goodReg = await server.app.inject({
      method: 'POST',
      url: '/api/v1/directory/register',
      payload: {
        uid: bytesToHex(alice.uid),
        serverRoutingToken: tokAlice,
        handle: '@Alice_Camp',
        displayName: 'Alice',
        ed25519Pub: bytesToHex(alice.ed25519Pub),
        x25519Pub: bytesToHex(alice.x25519Pub),
        sig: bytesToHex(signEd25519(alice.ed25519Priv, dirPayload)),
      },
    });
    expect(goodReg.statusCode).toBe(200);

    const lookup = await server.app.inject({
      method: 'GET',
      url: '/api/v1/directory/lookup?handle=alice_camp',
    });
    expect(lookup.statusCode).toBe(200);
    const body = lookup.json() as { entry: { displayName: string; ed25519Pub: string } };
    expect(body.entry.displayName).toBe('Alice');
    expect(body.entry.ed25519Pub).toBe(bytesToHex(alice.ed25519Pub));
  });

  it('S4-H4: rejects spoofed UID, strips control/bidi chars from displayName, and rejects WS payloads > 128 KB', async () => {
    server = await createRelayServer({
      host: '127.0.0.1',
      port: 0,
      mailboxTtlSec: 72 * 3600,
      originBridgeTtlSec: 900,
    });
    const addr = await server.start();
    const wsUrl = addr.replace(/^http/, 'ws') + '/ws';

    const alice = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('000102030405060708090a0b0c0d0e0f')));
    const bob = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('101112131415161718191a1b1c1d1e1f')));
    const tokAlice = bytesToHex(deriveServerRoutingToken(alice.ed25519Pub));

    // 1) Spoofed uid (bob's uid paired with alice's ed25519Pub & valid alice signature) -> 400
    const dirPayload = buildDirectoryRegisterPayload(tokAlice, '@Alice_Clean', bytesToHex(alice.x25519Pub));
    const spoofedReg = await server.app.inject({
      method: 'POST',
      url: '/api/v1/directory/register',
      payload: {
        uid: bytesToHex(bob.uid),
        serverRoutingToken: tokAlice,
        handle: '@Alice_Clean',
        displayName: 'Alice',
        ed25519Pub: bytesToHex(alice.ed25519Pub),
        x25519Pub: bytesToHex(alice.x25519Pub),
        sig: bytesToHex(signEd25519(alice.ed25519Priv, dirPayload)),
      },
    });
    expect(spoofedReg.statusCode).toBe(400);

    // 2) Control & bidi override characters in displayName are stripped on register
    const dirtyReg = await server.app.inject({
      method: 'POST',
      url: '/api/v1/directory/register',
      payload: {
        uid: bytesToHex(alice.uid),
        serverRoutingToken: tokAlice,
        handle: '@Alice_Clean',
        displayName: 'Ali\u0000ce\u202E!\u0007\u200E',
        ed25519Pub: bytesToHex(alice.ed25519Pub),
        x25519Pub: bytesToHex(alice.x25519Pub),
        sig: bytesToHex(signEd25519(alice.ed25519Priv, dirPayload)),
      },
    });
    expect(dirtyReg.statusCode).toBe(200);

    const lookupClean = await server.app.inject({
      method: 'GET',
      url: '/api/v1/directory/lookup?handle=alice_clean',
    });
    expect(lookupClean.statusCode).toBe(200);
    const cleanBody = lookupClean.json() as { entry: { displayName: string } };
    expect(cleanBody.entry.displayName).toBe('Alice!');

    // 3) Oversized WS frame (> 128 KB) is rejected / closed cleanly
    const conn = await authenticateClient(wsUrl, alice);
    const closeInfo = new Promise<{ code: number }>((resolve) => {
      conn.ws.once('error', () => {
        // Expect close immediately following oversized frame error
      });
      conn.ws.once('close', (code) => resolve({ code }));
    });
    conn.ws.send(JSON.stringify({ type: 'PING', pad: 'x'.repeat(130 * 1024) }));
    const closed = await closeInfo;
    expect(closed.code).toBe(1009);
  });

  it('Step 5 Scenario 3: verifies REACH_LEASE, routes BRIDGE_DELIVER, prevents hijack/replay, and fails over via REACH_FAILED -> Mailbox', async () => {
    server = await createRelayServer({
      host: '127.0.0.1',
      port: 0,
      mailboxTtlSec: 72 * 3600,
      originBridgeTtlSec: 900,
      leaseTtlSec: 600,
      bridgeDeliverTimeoutMs: 5_000,
    });
    const addr = await server.start();
    const wsUrl = addr.replace(/^http/, 'ws') + '/ws';

    const senderA = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('000102030405060708090a0b0c0d0e0f')));
    const targetD = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('101112131415161718191a1b1c1d1e1f')));
    const g1Id = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('202122232425262728292a2b2c2d2e2f')));
    const g2Id = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('303132333435363738393a3b3c3d3e3f')));
    const g3Id = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('404142434445464748494a4b4c4d4e4f')));
    const evilId = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('505152535455565758595a5b5c5d5e5f')));

    const sharedAD = deriveSharedRendezvousSecret(senderA.x25519Priv, targetD.x25519Pub, senderA.uid, targetD.uid);
    const tokenD = deriveServerRoutingToken(targetD.ed25519Pub);
    const tokDHex = bytesToHex(tokenD);
    const leaseTagD = tokenD.subarray(0, 12);
    const nowSec = Math.floor(Date.now() / 1000);
    const destTagAD = deriveDestTag(sharedAD, nowSec);

    // 1) Target D goes online briefly to bind 48h rotating tags & register pubkey, then goes offline
    const preD = await authenticateClient(wsUrl, targetD, { fcmToken: 'fcm-target-d-step5' });
    preD.ws.send(JSON.stringify({ type: 'SUBSCRIBE_TAGS', destTags: [bytesToHex(destTagAD)] }));
    const subAck = await preD.nextMsg();
    expect(subAck.type).toBe('SUBSCRIBED');
    await preD.close();

    // Connect Bridges G1, G2, G3
    const connG1 = await authenticateClient(wsUrl, g1Id, { gwId: 'gw-zone-a', bridgeActive: true });
    const connG2 = await authenticateClient(wsUrl, g2Id, { gwId: 'gw-zone-b-1', bridgeActive: true });
    const connG3 = await authenticateClient(wsUrl, g3Id, { gwId: 'gw-zone-b-2', bridgeActive: true });

    // Anti-hijack: evil identity cannot claim active gwId 'gw-zone-b-1'
    const evilConn = await connectWs(wsUrl);
    const evilCh = await evilConn.nextMsg();
    const evilTok = bytesToHex(deriveServerRoutingToken(evilId.ed25519Pub));
    evilConn.ws.send(
      JSON.stringify({
        type: 'AUTH_RESPONSE',
        serverRoutingToken: evilTok,
        ed25519Pub: bytesToHex(evilId.ed25519Pub),
        nonce: evilCh.nonce,
        gwId: 'gw-zone-b-1',
        bridgeActive: true,
        sig: bytesToHex(signEd25519(evilId.ed25519Priv, buildWsAuthPayload(String(evilCh.nonce), evilTok, 'gw-zone-b-1'))),
      }),
    );
    const hijackErr = await evilConn.nextMsg();
    expect(hijackErr.type).toBe('AUTH_ERROR');
    await evilConn.close();

    const makeLeaseBytes = (
      signerPriv: Uint8Array,
      gwId: string,
      hopDistance: number,
      issuedAt: number,
      expiresAt: number,
    ) => {
      const unsigned = encodeReachLeaseUnsigned({
        server_routing_token: tokenD,
        gw_id: gwId,
        hop_distance: hopDistance,
        issued_at: issuedAt,
        expires_at: expiresAt,
      });
      const leaseBytes = encodeReachLease({
        server_routing_token: tokenD,
        gw_id: gwId,
        hop_distance: hopDistance,
        issued_at: issuedAt,
        expires_at: expiresAt,
        target_sig: signEd25519(signerPriv, unsigned),
      });
      return encodeMrGramPacket({
        v: 1,
        type: PacketType.REACH_LEASE,
        packet_id: randomBytes(16),
        msg_id: randomBytes(16),
        priority: 1,
        hop_count: hopDistance,
        hop_limit: 7,
        created_at: issuedAt,
        expires_at: expiresAt,
        copies_left: 1,
        dest_tag: leaseTagD,
        route_hint: RouteHint.GATEWAY_UP,
        pow_nonce: 0,
        payload_ciphertext: leaseBytes,
      });
    };

    // Forged signature rejected
    const forgedLease = makeLeaseBytes(evilId.ed25519Priv, 'gw-zone-b-1', 1, nowSec, nowSec + 600);
    connG2.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: Buffer.from(forgedLease).toString('base64url') }));
    const sigErr = await connG2.nextMsg();
    expect(sigErr.type).toBe('ERROR');
    expect(String(sigErr.error)).toContain('signature');

    // Register valid leases through G3 (hop=2) and G2 (hop=1) -> top-2 kept with G2 prioritized
    const leaseG3 = makeLeaseBytes(targetD.ed25519Priv, 'gw-zone-b-2', 2, nowSec, nowSec + 600);
    connG3.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: Buffer.from(leaseG3).toString('base64url') }));
    expect((await connG3.nextMsg()).stage).toBe('LEASE_REGISTERED');

    const leaseG2 = makeLeaseBytes(targetD.ed25519Priv, 'gw-zone-b-1', 1, nowSec, nowSec + 600);
    connG2.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: Buffer.from(leaseG2).toString('base64url') }));
    expect((await connG2.nextMsg()).stage).toBe('LEASE_REGISTERED');

    // Replaying identical stale issued_at rejected
    connG2.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: Buffer.from(leaseG2).toString('base64url') }));
    const replayErr = await connG2.nextMsg();
    expect(replayErr.type).toBe('ERROR');

    // 2) Scenario 3 Dual-Bridge delivery: G1 uploads MSG -> BRIDGE_DELIVER on G2 -> D returns ACK -> RETURN_ACK on G1
    const msgId = randomBytes(16);
    const aad = encodePacketAad({ v: 1, type: PacketType.MSG, msg_id: msgId, dest_tag: destTagAD, created_at: nowSec });
    const sealed = sealXChaCha20(sharedAD, randomBytes(24), utf8ToBytes('Dual-bridge ping'), aad);
    const pktUp = encodeMrGramPacket({
      v: 1,
      type: PacketType.MSG,
      packet_id: randomBytes(16),
      msg_id: msgId,
      priority: 2,
      hop_count: 1,
      hop_limit: 7,
      created_at: nowSec,
      expires_at: nowSec + 3600,
      copies_left: 1,
      dest_tag: destTagAD,
      route_hint: RouteHint.GATEWAY_UP,
      pow_nonce: 0,
      payload_ciphertext: sealed,
    });
    connG1.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: Buffer.from(pktUp).toString('base64url') }));
    const upAck = await connG1.nextMsg();
    expect(upAck.type).toBe('UPLOAD_ACK');
    expect(upAck.deliveredToSocket).toBe(true);

    const g2Down = await connG2.nextMsg();
    expect(g2Down.type).toBe('PACKET_DOWN');
    expect(g2Down.reason).toBe('BRIDGE_DELIVER');
    expect(g2Down.leaseTag).toBe(bytesToHex(leaseTagD));
    expect(g2Down.gwId).toBe('gw-zone-b-1');

    // G2 uploads Target D's return ACK -> RETURN_ACK reaches G1
    const ackBytes = encodeMrGramPacket({
      v: 1,
      type: PacketType.ACK,
      packet_id: randomBytes(16),
      msg_id: msgId,
      priority: 1,
      hop_count: 1,
      hop_limit: 7,
      created_at: nowSec,
      expires_at: nowSec + 3600,
      copies_left: 1,
      dest_tag: destTagAD,
      route_hint: RouteHint.GATEWAY_DOWN,
      pow_nonce: 0,
      payload_ciphertext: new Uint8Array([4]),
    });
    connG2.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: Buffer.from(ackBytes).toString('base64url') }));
    expect((await connG2.nextMsg()).type).toBe('UPLOAD_ACK');
    const returnAck = await connG1.nextMsg();
    expect(returnAck.type).toBe('PACKET_DOWN');
    expect(returnAck.reason).toBe('RETURN_ACK');
    expect(returnAck.msgId).toBe(bytesToHex(msgId));

    // 3) Dual-lease failover + REACH_FAILED -> Mailbox fallback
    const msgId2 = randomBytes(16);
    const pktUp2 = encodeMrGramPacket({
      v: 1,
      type: PacketType.MSG,
      packet_id: randomBytes(16),
      msg_id: msgId2,
      priority: 2,
      hop_count: 1,
      hop_limit: 7,
      created_at: nowSec,
      expires_at: nowSec + 3600,
      copies_left: 1,
      dest_tag: destTagAD,
      route_hint: RouteHint.GATEWAY_UP,
      pow_nonce: 0,
      payload_ciphertext: sealed,
    });
    connG1.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: Buffer.from(pktUp2).toString('base64url') }));
    expect((await connG1.nextMsg()).type).toBe('UPLOAD_ACK');
    expect((await connG2.nextMsg()).reason).toBe('BRIDGE_DELIVER');

    // G2 reports REACH_FAILED -> Server fails over to 2nd lease (gw-zone-b-2 = G3) without touching mailbox!
    connG2.ws.send(JSON.stringify({ type: 'REACH_FAILED', msgId: bytesToHex(msgId2), gwId: 'gw-zone-b-1', reason: 'TARGET_UNREACHABLE' }));
    const rfAck1 = await connG2.nextMsg();
    expect(rfAck1.action).toBe('RETRIED_BACKUP');
    expect(await server.mailboxStore.count()).toBe(0);

    const g3Down = await connG3.nextMsg();
    expect(g3Down.type).toBe('PACKET_DOWN');
    expect(g3Down.reason).toBe('BRIDGE_DELIVER');
    expect(g3Down.gwId).toBe('gw-zone-b-2');

    // G3 also reports REACH_FAILED -> falls back cleanly to Mailbox + FCM wakeup
    connG3.ws.send(JSON.stringify({ type: 'REACH_FAILED', msgId: bytesToHex(msgId2), gwId: 'gw-zone-b-2', reason: 'TARGET_UNREACHABLE' }));
    const rfAck2 = await connG3.nextMsg();
    expect(rfAck2.action).toBe('MAILBOX_FALLBACK');
    expect(await server.mailboxStore.count()).toBe(1);
    expect((await server.leaseStore.getActiveLeases(tokDHex, nowSec)).length).toBe(0);

    // D reconnects online & drains queued mailbox message
    const onlineD2 = await authenticateClient(wsUrl, targetD);
    onlineD2.ws.send(JSON.stringify({ type: 'SUBSCRIBE_TAGS', destTags: [bytesToHex(destTagAD)] }));
    const drained = await onlineD2.nextMsg();
    expect(drained.type).toBe('PACKET_DOWN');
    expect(drained.reason).toBe('MAILBOX_DRAIN');
    expect(drained.msgId).toBe(bytesToHex(msgId2));
    expect((await onlineD2.nextMsg()).drainedCount).toBe(1);
    expect(await server.mailboxStore.count()).toBe(0);

    await connG1.close();
    await connG2.close();
    await connG3.close();
    await onlineD2.close();
  });

  it('S5-H1 & S5-H3: handles ephemeral gwId rotation across origin/delivery bridges and deduplicates in-flight PACKET_UP retries', async () => {
    server = await createRelayServer({
      host: '127.0.0.1',
      port: 0,
      mailboxTtlSec: 72 * 3600,
      originBridgeTtlSec: 900,
      leaseTtlSec: 600,
      bridgeDeliverTimeoutMs: 5_000,
    });
    const addr = await server.start();
    const wsUrl = addr.replace(/^http/, 'ws') + '/ws';

    const senderA = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('000102030405060708090a0b0c0d0e0f')));
    const targetD = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('101112131415161718191a1b1c1d1e1f')));
    const g1Id = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('202122232425262728292a2b2c2d2e2f')));
    const g2Id = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('303132333435363738393a3b3c3d3e3f')));
    const g3Id = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('404142434445464748494a4b4c4d4e4f')));

    const sharedAD = deriveSharedRendezvousSecret(senderA.x25519Priv, targetD.x25519Pub, senderA.uid, targetD.uid);
    const tokenD = deriveServerRoutingToken(targetD.ed25519Pub);
    const leaseTagD = tokenD.subarray(0, 12);
    const nowSec = Math.floor(Date.now() / 1000);
    const destTagAD = deriveDestTag(sharedAD, nowSec);

    const preD = await authenticateClient(wsUrl, targetD);
    preD.ws.send(JSON.stringify({ type: 'SUBSCRIBE_TAGS', destTags: [bytesToHex(destTagAD)] }));
    expect((await preD.nextMsg()).type).toBe('SUBSCRIBED');
    await preD.close();

    const connG1 = await authenticateClient(wsUrl, g1Id, { gwId: 'gw-rot-a1', bridgeActive: true });
    const connG2 = await authenticateClient(wsUrl, g2Id, { gwId: 'gw-rot-b1', bridgeActive: true });
    const connG3 = await authenticateClient(wsUrl, g3Id, { gwId: 'gw-rot-b2', bridgeActive: true });

    const registerLease = async (conn: WsQueue, gwId: string, hopDistance: number) => {
      const unsigned = encodeReachLeaseUnsigned({
        server_routing_token: tokenD,
        gw_id: gwId,
        hop_distance: hopDistance,
        issued_at: nowSec,
        expires_at: nowSec + 600,
      });
      const leaseBytes = encodeReachLease({
        server_routing_token: tokenD,
        gw_id: gwId,
        hop_distance: hopDistance,
        issued_at: nowSec,
        expires_at: nowSec + 600,
        target_sig: signEd25519(targetD.ed25519Priv, unsigned),
      });
      const pkt = encodeMrGramPacket({
        v: 1,
        type: PacketType.REACH_LEASE,
        packet_id: randomBytes(16),
        msg_id: randomBytes(16),
        priority: 1,
        hop_count: hopDistance,
        hop_limit: 7,
        created_at: nowSec,
        expires_at: nowSec + 600,
        copies_left: 1,
        dest_tag: leaseTagD,
        route_hint: RouteHint.GATEWAY_UP,
        pow_nonce: 0,
        payload_ciphertext: leaseBytes,
      });
      conn.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: Buffer.from(pkt).toString('base64url') }));
      expect((await conn.nextMsg()).stage).toBe('LEASE_REGISTERED');
    };

    await registerLease(connG2, 'gw-rot-b1', 1);
    await registerLease(connG3, 'gw-rot-b2', 2);

    const msgId = randomBytes(16);
    const aad = encodePacketAad({ v: 1, type: PacketType.MSG, msg_id: msgId, dest_tag: destTagAD, created_at: nowSec });
    const sealed = sealXChaCha20(sharedAD, randomBytes(24), utf8ToBytes('Rotation + Dedup'), aad);
    const pktUp = encodeMrGramPacket({
      v: 1,
      type: PacketType.MSG,
      packet_id: randomBytes(16),
      msg_id: msgId,
      priority: 2,
      hop_count: 1,
      hop_limit: 7,
      created_at: nowSec,
      expires_at: nowSec + 3600,
      copies_left: 1,
      dest_tag: destTagAD,
      route_hint: RouteHint.GATEWAY_UP,
      pow_nonce: 0,
      payload_ciphertext: sealed,
    });
    const pktB64 = Buffer.from(pktUp).toString('base64url');
    connG1.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: pktB64 }));
    expect((await connG1.nextMsg()).type).toBe('UPLOAD_ACK');
    expect((await connG2.nextMsg()).gwId).toBe('gw-rot-b1');

    // S5-H3: Zone A G1 retries same msgId while pending on G2 -> UPLOAD_ACK sent to G1 without duplicate BRIDGE_DELIVER on G2
    connG1.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: pktB64 }));
    const dupUpAck = await connG1.nextMsg();
    expect(dupUpAck.type).toBe('UPLOAD_ACK');
    expect(dupUpAck.deliveredToSocket).toBe(true);
    await expect(connG2.tryNextMsg(120)).resolves.toBeNull();

    // S5-H1 part A: Origin G1 rotates ephemeral gwId while remaining active
    connG1.ws.send(JSON.stringify({ type: 'BRIDGE_STATUS', active: true, gwId: 'gw-rot-a2', acceptsFiles: false }));
    const g1RotAck = await connG1.nextMsg();
    expect(g1RotAck.type).toBe('BRIDGE_STATUS_ACK');
    expect(g1RotAck.gwId).toBe('gw-rot-a2');

    // S5-H1 part B: G2 rotates gwId while holding in-flight BRIDGE_DELIVER -> immediate failover to G3!
    connG2.ws.send(JSON.stringify({ type: 'BRIDGE_STATUS', active: true, gwId: 'gw-rot-b1-new', acceptsFiles: false }));
    const g2RotAck = await connG2.nextMsg();
    expect(g2RotAck.type).toBe('BRIDGE_STATUS_ACK');
    expect(g2RotAck.gwId).toBe('gw-rot-b1-new');

    const g3Down = await connG3.nextMsg();
    expect(g3Down.type).toBe('PACKET_DOWN');
    expect(g3Down.reason).toBe('BRIDGE_DELIVER');
    expect(g3Down.gwId).toBe('gw-rot-b2');

    // G3 returns Target D's ACK -> RETURN_ACK still resolves G1 even though G1 rotated from gw-rot-a1 -> gw-rot-a2!
    const ackBytes = encodeMrGramPacket({
      v: 1,
      type: PacketType.ACK,
      packet_id: randomBytes(16),
      msg_id: msgId,
      priority: 1,
      hop_count: 1,
      hop_limit: 7,
      created_at: nowSec,
      expires_at: nowSec + 3600,
      copies_left: 1,
      dest_tag: destTagAD,
      route_hint: RouteHint.GATEWAY_DOWN,
      pow_nonce: 0,
      payload_ciphertext: new Uint8Array([4]),
    });
    connG3.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: Buffer.from(ackBytes).toString('base64url') }));
    expect((await connG3.nextMsg()).type).toBe('UPLOAD_ACK');
    const returnAck = await connG1.nextMsg();
    expect(returnAck.type).toBe('PACKET_DOWN');
    expect(returnAck.reason).toBe('RETURN_ACK');
    expect(returnAck.msgId).toBe(bytesToHex(msgId));

    await connG1.close();
    await connG2.close();
    await connG3.close();
  });

  it('S5-H2: serializes concurrent RedisLeaseStore writes, recovers MinimalRespClient on disconnect, and keeps failover resilient', async () => {
    // 1) Concurrent RedisLeaseStore upsertLease preserves both G2 and G3 under async yield latency
    const backing = new Map<string, string>();
    const yieldTick = () => new Promise((r) => setTimeout(r, 10));
    const asyncFakeClient: RedisCommandClient = {
      async get(key) {
        await yieldTick();
        return backing.get(key) ?? null;
      },
      async setex(key, _sec, val) {
        await yieldTick();
        backing.set(key, val);
      },
      async del(key) {
        await yieldTick();
        backing.delete(key);
      },
      async quit() {},
    };
    const store = new RedisLeaseStore(asyncFakeClient, 600);
    const nowSec = Math.floor(Date.now() / 1000);
    const tok = 'a'.repeat(64);
    const [r1, r2] = await Promise.all([
      store.upsertLease(
        {
          serverRoutingToken: tok,
          gwId: 'gw-conc-1',
          leaseTagHex: tok.slice(0, 24),
          hopDistance: 1,
          issuedAt: nowSec,
          expiresAt: nowSec + 600,
        },
        nowSec,
      ),
      store.upsertLease(
        {
          serverRoutingToken: tok,
          gwId: 'gw-conc-2',
          leaseTagHex: tok.slice(0, 24),
          hopDistance: 2,
          issuedAt: nowSec,
          expiresAt: nowSec + 600,
        },
        nowSec,
      ),
    ]);
    expect(r1.accepted).toBe(true);
    expect(r2.accepted).toBe(true);
    const activeAfterConc = await store.getActiveLeases(tok, nowSec);
    expect(activeAfterConc.map((l) => l.gwId).sort()).toEqual(['gw-conc-1', 'gw-conc-2']);

    // Corrupt JSON stored under lease/tag keys degrades cleanly without throwing
    backing.set(`lease:${tok}`, '{bad-json');
    backing.set(`tag:${'b'.repeat(24)}`, 'not-json');
    expect(await store.getActiveLeases(tok, nowSec)).toEqual([]);
    expect(await store.resolveTokensByTag('b'.repeat(24), nowSec)).toEqual([]);

    // 2) MinimalRespClient clears buffer and resets connectPromise across mid-frame drop & reconnect
    let connCount = 0;
    const fakeRedis = net.createServer((sock) => {
      connCount++;
      const idx = connCount;
      let leftover = '';
      sock.on('data', (chunk) => {
        leftover += chunk.toString('utf8');
        if (idx === 1) {
          // Send half a RESP reply and drop socket abruptly to simulate stale buffer + broken socket
          sock.write('$5\r\nhel');
          sock.destroy();
          return;
        }
        if (leftover.includes('QUIT')) {
          sock.end('+OK\r\n');
          leftover = '';
          return;
        }
        if (leftover.includes('GET') && leftover.includes('k1')) {
          sock.write('$2\r\nok\r\n');
          leftover = '';
        }
      });
    });
    await new Promise<void>((res) => fakeRedis.listen(0, '127.0.0.1', () => res()));
    const tcpAddr = fakeRedis.address() as net.AddressInfo;
    const respClient = new MinimalRespClient(`redis://127.0.0.1:${tcpAddr.port}`);
    await expect(respClient.get('k1')).rejects.toThrow();
    await expect(respClient.get('k1')).resolves.toBe('ok');
    await respClient.quit();
    await new Promise<void>((res) => fakeRedis.close(() => res()));

    // 3) failoverBridgeDelivery catches Redis errors during removeBridgeLease and still falls back to MailboxStore
    const socketManager = new SocketManager(900);
    const mailboxStore = new InMemoryMailboxStore();
    const pushNotifier = new FcmNotifier();
    const failingClient: RedisCommandClient = {
      async get(key) {
        return backing.get(key) ?? null;
      },
      async setex(key, sec, val) {
        if (key.startsWith('lease_cd:')) throw new Error('Simulated Redis outage on cooldown write');
        backing.set(key, val);
      },
      async del(key) {
        if (key.startsWith('lease:')) throw new Error('Simulated Redis outage on lease delete');
        backing.delete(key);
      },
      async quit() {},
    };
    const flakyLeaseStore = new RedisLeaseStore(failingClient, 600);
    const targetD = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('101112131415161718191a1b1c1d1e1f')));
    const tokDHex = bytesToHex(deriveServerRoutingToken(targetD.ed25519Pub));
    await flakyLeaseStore.upsertLease(
      {
        serverRoutingToken: tokDHex,
        gwId: 'gw-flaky',
        leaseTagHex: tokDHex.slice(0, 24),
        hopDistance: 1,
        issuedAt: nowSec,
        expiresAt: nowSec + 600,
      },
      nowSec,
    );
    const dispatcher = new MessageDispatcher(socketManager, mailboxStore, pushNotifier, 3600, flakyLeaseStore, undefined, 50);

    const makeMockSession = (gwId: string | null) => {
      const sent: unknown[] = [];
      const fakeWs = { readyState: 1, send: (d: string) => sent.push(JSON.parse(d)) } as unknown as WebSocket;
      const s = socketManager.createSession(fakeWs);
      s.authenticated = true;
      s.serverRoutingToken = gwId ? '11'.repeat(32) : '22'.repeat(32);
      if (gwId) socketManager.setBridgeStatus(s, true, gwId, false);
      return { s, sent };
    };
    const g1Sess = makeMockSession('gw-origin-flaky');
    const g2Sess = makeMockSession('gw-flaky');
    const msgId = randomBytes(16);
    const destTag = randomBytes(12);
    const pktUp = encodeMrGramPacket({
      v: 1,
      type: PacketType.MSG,
      packet_id: randomBytes(16),
      msg_id: msgId,
      priority: 2,
      hop_count: 1,
      hop_limit: 7,
      created_at: nowSec,
      expires_at: nowSec + 3600,
      copies_left: 1,
      dest_tag: destTag,
      route_hint: RouteHint.GATEWAY_UP,
      pow_nonce: 0,
      payload_ciphertext: utf8ToBytes('failover-resilience'),
    });

    const outcome = await dispatcher.handlePacketUp(
      g1Sess.s,
      { type: 'PACKET_UP', packetB64: Buffer.from(pktUp).toString('base64url'), targetTokenHex: tokDHex },
      nowSec,
    );
    expect(outcome.routeReason).toBe('BRIDGE_DELIVER');
    const rfOutcome = await dispatcher.handleReachFailed(
      g2Sess.s,
      { type: 'REACH_FAILED', msgId: bytesToHex(msgId), gwId: 'gw-flaky', reason: 'TIMEOUT' },
      nowSec,
    );
    expect(rfOutcome.ok).toBe(true);
    expect(rfOutcome.action).toBe('MAILBOX_FALLBACK');
    expect(await mailboxStore.count()).toBe(1);
    dispatcher.close();
  });

  it('Step 6 Scenario 4: rejects BLOOM_REQ/RES on WS, deduplicates multi-mule DTN uploads & FCM wakeups, and drains 6h-old DTN via 48h recovery tags', async () => {
    server = await createRelayServer({
      host: '127.0.0.1',
      port: 0,
      mailboxTtlSec: 72 * 3600,
      originBridgeTtlSec: 900,
    });
    const addr = await server.start();
    const wsUrl = addr.replace(/^http/, 'ws') + '/ws';

    const senderA = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('000102030405060708090a0b0c0d0e0f')));
    const targetD = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('101112131415161718191a1b1c1d1e1f')));
    const mule1 = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('202122232425262728292a2b2c2d2e2f')));
    const mule2 = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('303132333435363738393a3b3c3d3e3f')));

    const sharedAD = deriveSharedRendezvousSecret(senderA.x25519Priv, targetD.x25519Pub, senderA.uid, targetD.uid);
    const nowSec = Math.floor(Date.now() / 1000);
    const created6hAgo = nowSec - 6 * 3600;
    const destTagAtCreated = deriveDestTag(sharedAD, created6hAgo);

    // 1) Pre-register Target D's FCM token before blackout, then go offline
    const preD = await authenticateClient(wsUrl, targetD, { fcmToken: 'fcm-dtn-target' });
    preD.ws.send(JSON.stringify({ type: 'SUBSCRIBE_TAGS', destTags: [bytesToHex(destTagAtCreated)] }));
    expect((await preD.nextMsg()).type).toBe('SUBSCRIBED');
    await preD.close();

    // 2) Mule 1 authenticates and cannot upload BLE-local BLOOM_REQ/BLOOM_RES frames
    const connM1 = await authenticateClient(wsUrl, mule1);
    const bloomPkt = encodeMrGramPacket({
      v: 1,
      type: PacketType.BLOOM_REQ,
      packet_id: randomBytes(16),
      msg_id: randomBytes(16),
      priority: 1,
      hop_count: 0,
      hop_limit: 0,
      created_at: nowSec,
      expires_at: nowSec + 120,
      copies_left: 0,
      dest_tag: new Uint8Array(12),
      route_hint: RouteHint.DTN,
      pow_nonce: 0,
      payload_ciphertext: utf8ToBytes('bloom'),
    });
    connM1.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: Buffer.from(bloomPkt).toString('base64url') }));
    const bloomErr = await connM1.nextMsg();
    expect(bloomErr.type).toBe('ERROR');
    expect(String(bloomErr.error)).toContain('BLE-local');

    // 3) Sender A sealed an offline DTN bundle 6 hours ago (TTL 48h, copies_left=2 when M1 received it)
    const dtnMsgId = randomBytes(16);
    const aad = encodePacketAad({ v: 1, type: PacketType.MSG, msg_id: dtnMsgId, dest_tag: destTagAtCreated, created_at: created6hAgo });
    const sealed = sealXChaCha20(sharedAD, randomBytes(24), utf8ToBytes('Tunnel blackout 6h ago'), aad);
    const dtnWire = encodeMrGramPacket({
      v: 1,
      type: PacketType.MSG,
      packet_id: randomBytes(16),
      msg_id: dtnMsgId,
      priority: 2,
      hop_count: 0,
      hop_limit: 7,
      created_at: created6hAgo,
      expires_at: created6hAgo + 48 * 3600,
      copies_left: 2,
      dest_tag: destTagAtCreated,
      route_hint: RouteHint.DTN,
      pow_nonce: 0,
      payload_ciphertext: sealed,
    });
    const dtnB64 = Buffer.from(dtnWire).toString('base64url');

    // Both Mule 1 and Mule 2 upload the exact same opaque DTN msg_id -> Mailbox count stays 1, FCM fires ONLY ONCE
    connM1.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: dtnB64 }));
    const ackM1 = await connM1.nextMsg();
    expect(ackM1.type).toBe('UPLOAD_ACK');
    expect(ackM1.stage).toBe('AT_SERVER');

    const connM2 = await authenticateClient(wsUrl, mule2);
    connM2.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: dtnB64 }));
    const ackM2 = await connM2.nextMsg();
    expect(ackM2.type).toBe('UPLOAD_ACK');
    expect(await server.mailboxStore.count()).toBe(1);
    const fcmForD = server.pushNotifier.recentEvents().filter((e) => e.destTagHex === bytesToHex(destTagAtCreated));
    expect(fcmForD.length).toBe(1);

    // 4) Target D reconnects later using 48h recovery tag window (-6h tag included) -> drains & decrypts cleanly!
    const connD = await authenticateClient(wsUrl, targetD);
    connD.ws.send(JSON.stringify({ type: 'SUBSCRIBE_TAGS', destTags: [bytesToHex(destTagAtCreated)] }));
    const down = await connD.nextMsg();
    expect(down.type).toBe('PACKET_DOWN');
    expect(down.reason).toBe('MAILBOX_DRAIN');
    expect(down.msgId).toBe(bytesToHex(dtnMsgId));
    const subAck = await connD.nextMsg();
    expect(subAck.drainedCount).toBe(1);
    expect(await server.mailboxStore.count()).toBe(0);

    const decodedDown = Buffer.from(String(down.packetB64), 'base64url');
    const plain = openXChaCha20(sharedAD, sealed, aad);
    expect(decodedDown.length).toBe(dtnWire.length);
    expect(Buffer.from(plain).toString('utf8')).toBe('Tunnel blackout 6h ago');

    await connM1.close();
    await connM2.close();
    await connD.close();
  });

  it('Step 7: rejects FILE_CHUNK on WS PACKET_UP while relaying compact E2EE FILE_OFFER and FILE_RESUME cleanly', async () => {
    server = await createRelayServer({
      host: '127.0.0.1',
      port: 0,
      mailboxTtlSec: 72 * 3600,
      originBridgeTtlSec: 900,
    });
    const addr = await server.start();
    const wsUrl = addr.replace(/^http/, 'ws') + '/ws';

    const alice = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('000102030405060708090a0b0c0d0e0f')));
    const bob = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(hexToBytes('101112131415161718191a1b1c1d1e1f')));
    const shared = deriveSharedRendezvousSecret(alice.x25519Priv, bob.x25519Pub, alice.uid, bob.uid);
    const nowSec = Math.floor(Date.now() / 1000);
    const tagAB = deriveDestTag(shared, nowSec);

    const connA = await authenticateClient(wsUrl, alice);
    const connB = await authenticateClient(wsUrl, bob);
    connB.ws.send(JSON.stringify({ type: 'SUBSCRIBE_TAGS', destTags: [bytesToHex(tagAB)] }));
    expect((await connB.nextMsg()).type).toBe('SUBSCRIBED');

    // 1) FILE_CHUNK on WebSocket must be rejected
    const chunkPkt = encodeMrGramPacket({
      v: 1,
      type: PacketType.FILE_CHUNK,
      packet_id: randomBytes(16),
      msg_id: randomBytes(16),
      priority: 3,
      hop_count: 0,
      hop_limit: 1,
      created_at: nowSec,
      expires_at: nowSec + 3600,
      copies_left: 1,
      dest_tag: tagAB,
      route_hint: RouteHint.LOCAL,
      pow_nonce: 0,
      payload_ciphertext: utf8ToBytes('sealed-chunk-bytes'),
    });
    connA.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: Buffer.from(chunkPkt).toString('base64url') }));
    const errResp = await connA.nextMsg();
    expect(errResp.type).toBe('ERROR');
    expect(String(errResp.error)).toContain('FILE_CHUNK');

    // 2) Compact E2EE FILE_OFFER passes through to subscribed peer Bob
    const offerMsgId = randomBytes(16);
    const offerAad = encodePacketAad({ v: 1, type: PacketType.FILE_OFFER, msg_id: offerMsgId, dest_tag: tagAB, created_at: nowSec });
    const sealedOffer = sealXChaCha20(shared, randomBytes(24), utf8ToBytes('file-offer-cbor'), offerAad);
    const offerWire = encodeMrGramPacket({
      v: 1,
      type: PacketType.FILE_OFFER,
      packet_id: randomBytes(16),
      msg_id: offerMsgId,
      priority: 3,
      hop_count: 0,
      hop_limit: 4,
      created_at: nowSec,
      expires_at: nowSec + 3600,
      copies_left: 1,
      dest_tag: tagAB,
      route_hint: RouteHint.LOCAL,
      pow_nonce: 0,
      payload_ciphertext: sealedOffer,
    });
    connA.ws.send(JSON.stringify({ type: 'PACKET_UP', packetB64: Buffer.from(offerWire).toString('base64url') }));
    const upAck = await connA.nextMsg();
    expect(upAck.type).toBe('UPLOAD_ACK');
    const downOffer = await connB.nextMsg();
    expect(downOffer.type).toBe('PACKET_DOWN');
    expect(downOffer.msgId).toBe(bytesToHex(offerMsgId));

    await connA.close();
    await connB.close();
  });

  it('Step 8: serves GET /api/v1/directory/sync with since/limit filtering for Pre-Trip Offline Key Sync', async () => {
    server = await createRelayServer({
      host: '127.0.0.1',
      port: 0,
      mailboxTtlSec: 72 * 3600,
      originBridgeTtlSec: 900,
    });
    const baseUrl = await server.start();
    const alice = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(randomBytes(16)));
    const bob = deriveIdentityFromMnemonic(entropyToBip39Mnemonic(randomBytes(16)));

    const registerUser = async (node: typeof alice, handle: string, displayName: string) => {
      const token = bytesToHex(deriveServerRoutingToken(node.ed25519Pub));
      const payload = buildDirectoryRegisterPayload(
        token,
        handle,
        bytesToHex(node.x25519Pub),
      );
      const sig = bytesToHex(signEd25519(node.ed25519Priv, payload));
      const resp = await fetch(`${baseUrl}/api/v1/directory/register`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          uid: bytesToHex(node.uid),
          serverRoutingToken: token,
          handle,
          displayName,
          ed25519Pub: bytesToHex(node.ed25519Pub),
          x25519Pub: bytesToHex(node.x25519Pub),
          sig,
        }),
      });
      expect(resp.status).toBe(200);
    };

    await registerUser(alice, 'alice_trek', 'Alice Trek');
    await registerUser(bob, 'bob_peak', 'Bob Peak');

    const syncAllResp = await fetch(`${baseUrl}/api/v1/directory/sync?since=0&limit=50`);
    expect(syncAllResp.status).toBe(200);
    const syncBody = (await syncAllResp.json()) as {
      entries: Array<{
        uid: string;
        handle: string;
        displayName: string;
        serverRoutingToken: string;
        ed25519Pub: string;
        x25519Pub: string;
        sig: string;
      }>;
      syncedAt: number;
    };
    expect(syncBody.entries.length).toBe(2);
    expect(syncBody.entries.map((e) => e.handle).sort()).toEqual(['alice_trek', 'bob_peak']);
    expect(syncBody.entries.every((e) => typeof e.sig === 'string' && e.sig.length === 128)).toBe(true);
    expect(syncBody.syncedAt).toBeGreaterThan(0);

    const lookupResp = await fetch(`${baseUrl}/api/v1/directory/lookup?handle=bob_peak`);
    expect(lookupResp.status).toBe(200);
    const lookupBody = (await lookupResp.json()) as { entry: { sig: string } };
    expect(lookupBody.entry.sig.length).toBe(128);

    // Ascending order check: directly insert an older + newer entry into directoryStore and verify since pagination
    const oldEntry = {
      ...syncBody.entries[0]!,
      serverRoutingToken: '00'.repeat(16),
      uid: '00'.repeat(16),
      handle: 'oldest_user',
      updatedAt: 100,
    };
    await server.directoryStore.upsert(oldEntry);
    const ascResp = await fetch(`${baseUrl}/api/v1/directory/sync?since=0&limit=1`);
    expect(ascResp.status).toBe(200);
    const ascBody = (await ascResp.json()) as {
      entries: Array<{ handle: string; updatedAt: number; serverRoutingToken: string }>;
    };
    expect(ascBody.entries.length).toBe(1);
    expect(ascBody.entries[0]!.handle).toBe('oldest_user');

    // Same-second tie-breaker: insert a second user at updatedAt=100 and advance via afterToken
    await server.directoryStore.upsert({
      ...syncBody.entries[0]!,
      serverRoutingToken: '01'.repeat(16),
      uid: '01'.repeat(16),
      handle: 'second_oldest',
      updatedAt: 100,
    });
    const page2Resp = await fetch(
      `${baseUrl}/api/v1/directory/sync?since=100&afterToken=${'00'.repeat(16)}&limit=1`,
    );
    expect(page2Resp.status).toBe(200);
    const page2Body = (await page2Resp.json()) as { entries: Array<{ handle: string }> };
    expect(page2Body.entries.length).toBe(1);
    expect(page2Body.entries[0]!.handle).toBe('second_oldest');

    const futureResp = await fetch(`${baseUrl}/api/v1/directory/sync?since=${Math.floor(Date.now() / 1000) + 3600}`);
    expect(futureResp.status).toBe(200);
    const futureBody = (await futureResp.json()) as { entries: unknown[] };
    expect(futureBody.entries.length).toBe(0);

    // Per-IP rate limit (30 req/min) blocks unthrottled scraping with HTTP 429
    let hit429 = false;
    for (let i = 0; i < 35; i++) {
      const r = await fetch(`${baseUrl}/api/v1/directory/sync?since=0&limit=10`);
      if (r.status === 429) {
        hit429 = true;
        break;
      }
    }
    expect(hit429).toBe(true);

    const readyResp = await fetch(`${baseUrl}/ready`);
    expect(readyResp.status).toBe(200);
    const readyBody = (await readyResp.json()) as { ready: boolean; protocolVersion: number };
    expect(readyBody.ready).toBe(true);
    expect(readyBody.protocolVersion).toBe(1);

    // Simulated leaseStore ping failure causes /ready to fail fast with HTTP 503
    const origPing = server.leaseStore.ping.bind(server.leaseStore);
    server.leaseStore.ping = async () => false;
    const degradedResp = await fetch(`${baseUrl}/ready`);
    expect(degradedResp.status).toBe(503);
    const degradedBody = (await degradedResp.json()) as { ready: boolean };
    expect(degradedBody.ready).toBe(false);
    server.leaseStore.ping = origPing;
  });

  it('Step 10: FcmNotifier persists tokens across instances, enforces HTTP timeout, and purges unregistered tokens', async () => {
    const store = new InMemoryFcmTokenStore();
    const notifier1 = new FcmNotifier('test-proj', 'test-token', store, 120);
    const routingHex = 'AB'.repeat(16);
    await notifier1.registerToken(routingHex, 'fcm-device-abc');

    // New FcmNotifier instance backed by the same FcmTokenStore retains registration
    const notifier2 = new FcmNotifier('test-proj', 'test-token', store, 120);
    expect(await store.getToken(routingHex)).toBe('fcm-device-abc');

    let callNum = 0;
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation((_url, init) => {
      callNum += 1;
      expect(init?.signal).toBeInstanceOf(AbortSignal);
      if (callNum === 1) {
        return Promise.resolve(new Response('{}', { status: 200 }));
      }
      if (callNum === 2) {
        return new Promise((_resolve, reject) => {
          init?.signal?.addEventListener('abort', () => reject(new Error('Aborted')));
        });
      }
      if (callNum === 3) {
        return Promise.resolve(new Response('{}', { status: 410 }));
      }
      return Promise.resolve(
        new Response('{"error":{"status":"NOT_FOUND","details":[{"errorCode":"UNREGISTERED"}]}}', { status: 400 }),
      );
    });

    try {
      expect(await notifier2.notifyMailboxPending(routingHex.toLowerCase(), 'cc'.repeat(16))).toBe(true);
      expect(await store.getToken(routingHex)).toBe('fcm-device-abc');

      // Timeout returns false safely without deleting the valid token
      expect(await notifier2.notifyMailboxPending(routingHex, 'cc'.repeat(16))).toBe(false);
      expect(await store.getToken(routingHex)).toBe('fcm-device-abc');

      // HTTP 410 GONE prunes the dead token
      expect(await notifier2.notifyMailboxPending(routingHex, 'cc'.repeat(16))).toBe(false);
      expect(await store.getToken(routingHex)).toBeUndefined();

      // Re-register and verify HTTP 400 UNREGISTERED also prunes the token
      await notifier2.registerToken(routingHex, 'fcm-device-def');
      expect(await notifier2.notifyMailboxPending(routingHex, 'dd'.repeat(16))).toBe(false);
      expect(await store.getToken(routingHex)).toBeUndefined();
    } finally {
      fetchSpy.mockRestore();
    }
  });

  it('Step 10: SocketManager bounds unauthenticated sessions and prunes stale handshakes', () => {
    const sm = new SocketManager(900, { maxTotalSessions: 3, maxUnauthenticatedSessions: 2 });
    const mkSocket = () =>
      ({
        readyState: 1,
        send: vi.fn(),
        close: vi.fn(),
      }) as unknown as WebSocket & { close: ReturnType<typeof vi.fn> };

    const ws1 = mkSocket();
    const ws2 = mkSocket();
    const ws3 = mkSocket();

    const s1 = sm.tryCreateSession(ws1, 1_000);
    const s2 = sm.tryCreateSession(ws2, 5_000);
    const s3Rejected = sm.tryCreateSession(ws3, 6_000);

    expect(s1).not.toBeNull();
    expect(s2).not.toBeNull();
    expect(s3Rejected).toBeNull();
    expect(sm.stats().unauthenticatedConnections).toBe(2);

    // At t=16_500 with 15_000ms auth timeout: s1 (age 15_500ms) expires, s2 (age 11_500ms) stays
    const pruned = sm.pruneStaleUnauthenticated(16_500, 15_000);
    expect(pruned).toBe(1);
    expect(ws1.close).toHaveBeenCalledWith(4002, 'Authentication timeout');
    expect(ws2.close).not.toHaveBeenCalled();
    expect(sm.stats().unauthenticatedConnections).toBe(1);

    // Slot freed for a new connection
    expect(sm.tryCreateSession(ws3, 16_600)).not.toBeNull();
  });

  it('Step 10: Directory register and lookup enforce per-IP rate limits with HTTP 429', async () => {
    const server = await createRelayServer({ host: '127.0.0.1', port: 0 });
    try {
      const address = await server.start();
      const baseUrl = address.replace('ws://', 'http://');

      let registerHit429 = false;
      for (let i = 0; i < 15; i++) {
        const r = await fetch(`${baseUrl}/api/v1/directory/register`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: '{}',
        });
        if (r.status === 429) {
          registerHit429 = true;
          break;
        }
      }
      expect(registerHit429).toBe(true);

      let lookupHit429 = false;
      for (let i = 0; i < 65; i++) {
        const r = await fetch(`${baseUrl}/api/v1/directory/lookup?handle=unknown_user`);
        if (r.status === 429) {
          lookupHit429 = true;
          break;
        }
      }
      expect(lookupHit429).toBe(true);
    } finally {
      await server.close();
    }
  });

  it('S10.1-H1: Live /ws rejects overflow with 4008 and closes unauthenticated PING-spammers with 4002', async () => {
    const server = await createRelayServer({
      host: '127.0.0.1',
      port: 0,
      wsMaxTotalSessions: 4,
      wsMaxUnauthenticatedSessions: 1,
      wsAuthTimeoutMs: 140,
    });
    try {
      const address = await server.start();
      const wsUrl = `${address.replace('http://', 'ws://')}/ws`;

      const client1 = await connectWs(wsUrl);
      const challenge = await client1.nextMsg();
      expect(challenge.type).toBe('AUTH_CHALLENGE');

      // Second unauthenticated client hits wsMaxUnauthenticatedSessions=1 and closes with 4008
      const client2Closed = await new Promise<{ code: number; msgs: Record<string, unknown>[] }>((resolve, reject) => {
        const ws2 = new WebSocket(wsUrl);
        const msgs: Record<string, unknown>[] = [];
        const timer = setTimeout(() => reject(new Error('ws2 did not close with 4008')), 3000);
        ws2.on('message', (d) => msgs.push(JSON.parse(d.toString()) as Record<string, unknown>));
        ws2.once('close', (code) => {
          clearTimeout(timer);
          resolve({ code, msgs });
        });
        ws2.once('error', reject);
      });
      expect(client2Closed.code).toBe(4008);
      expect(client2Closed.msgs[0]?.type).toBe('ERROR');

      // Sending unauthenticated PING keepalives must NOT extend client1's auth deadline
      const client1CloseCode = await new Promise<number>((resolve, reject) => {
        const timer = setTimeout(() => reject(new Error('ws1 did not time out with 4002')), 3000);
        const pingInterval = setInterval(() => {
          if (client1.ws.readyState === WebSocket.OPEN) {
            client1.ws.send(JSON.stringify({ type: 'PING' }));
          }
        }, 40);
        client1.ws.once('close', (code) => {
          clearInterval(pingInterval);
          clearTimeout(timer);
          resolve(code);
        });
      });
      expect(client1CloseCode).toBe(4002);
    } finally {
      await server.close();
    }
  });

  it('S10.1-H2: PostgresFcmTokenStore parameterizes SQL cleanly and FcmNotifier isolates store errors', async () => {
    const queries: Array<{ text: string; values?: unknown[] }> = [];
    const mockPool = {
      async query(text: string, values?: unknown[]) {
        queries.push({ text, values });
        if (text.includes('SELECT fcm_token FROM fcm_tokens')) {
          return { rows: [{ fcm_token: 'pg-token-xyz' }], rowCount: 1 };
        }
        if (text.includes('DELETE FROM fcm_tokens')) {
          return { rows: [], rowCount: 1 };
        }
        return { rows: [], rowCount: 1 };
      },
    } as unknown as import('pg').Pool;

    const pgStore = new PostgresFcmTokenStore(mockPool);
    await pgStore.init();
    await pgStore.upsertToken('AA'.repeat(16), 'pg-token-xyz', 1_700_000_000);
    expect(await pgStore.getToken('AA'.repeat(16))).toBe('pg-token-xyz');
    expect(await pgStore.deleteToken('AA'.repeat(16))).toBe(true);

    expect(queries.some((q) => q.text.includes('CREATE TABLE IF NOT EXISTS fcm_tokens'))).toBe(true);
    expect(queries.some((q) => q.text.includes('INSERT INTO fcm_tokens'))).toBe(true);

    const failingStore = {
      async init() {},
      async upsertToken() {},
      async getToken() {
        throw new Error('Simulated Postgres outage');
      },
      async deleteToken() {
        return false;
      },
    };
    const resilientNotifier = new FcmNotifier('proj', 'secret', failingStore, 100);
    await expect(resilientNotifier.notifyMailboxPending('bb'.repeat(16), 'cc'.repeat(16))).resolves.toBe(false);
  });
});


