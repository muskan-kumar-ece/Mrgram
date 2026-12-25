import { randomBytes } from 'node:crypto';
import { afterEach, describe, expect, it } from 'vitest';
import WebSocket from 'ws';
import { createRelayServer, RelayServerInstance } from '../src/index.js';
import {
  encodeMrGramPacket,
  encodePacketAad,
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
        const timer = setTimeout(() => reject(new Error('WS message timeout')), 4000);
        waiters.push((msg) => {
          clearTimeout(timer);
          resolve(msg);
        });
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
});
