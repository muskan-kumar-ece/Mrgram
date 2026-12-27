import { writeFileSync, mkdirSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  buildBloomFilter,
  buildDirectoryRegisterPayload,
  buildWsAuthPayload,
  bytesToHex,
  deriveChannelTag,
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
  verifyEd25519,
} from '../src/protocol/crypto.js';
import {
  encodeBloomSync,
  encodeFileAccept,
  encodeFileChunk,
  encodeFileOffer,
  encodeGwBeacon,
  encodeMrGramPacket,
  encodePacketAad,
  encodeQrContact,
  encodeQrContactUnsigned,
  encodeQrUri,
  encodeReachFailed,
  encodeReachLease,
  encodeReachLeaseUnsigned,
  PacketType,
  RouteHint,
} from '../src/protocol/cbor.js';

const here = dirname(fileURLToPath(import.meta.url));
const outDir = resolve(here, '../../test-vectors');
mkdirSync(outDir, { recursive: true });

// Fixed deterministic entropies for repeatable cross-platform vectors (NEVER used in production)
const aliceEntropy = hexToBytes('000102030405060708090a0b0c0d0e0f');
const bobEntropy = hexToBytes('101112131415161718191a1b1c1d1e1f');

const aliceMnemonic = entropyToBip39Mnemonic(aliceEntropy);
const bobMnemonic = entropyToBip39Mnemonic(bobEntropy);

const alice = deriveIdentityFromMnemonic(aliceMnemonic);
const bob = deriveIdentityFromMnemonic(bobMnemonic);

const sharedAB = deriveSharedRendezvousSecret(alice.x25519Priv, bob.x25519Pub, alice.uid, bob.uid);
const sharedBA = deriveSharedRendezvousSecret(bob.x25519Priv, alice.x25519Pub, bob.uid, alice.uid);
if (bytesToHex(sharedAB) !== bytesToHex(sharedBA)) {
  throw new Error('Asymmetric shared rendezvous secret!');
}

const msgId = hexToBytes('a1a2a3a4a5a6a7a8b1b2b3b4b5b6b7b8');
const packetId = hexToBytes('c1c2c3c4c5c6c7c8d1d2d3d4d5d6d7d8');
const createdAt = 1797916200; // 2026-12-22T05:10:00Z
const expiresAt = createdAt + 172800; // +48h
const destTagAtCreated = deriveDestTag(sharedAB, createdAt);
const nonce24 = hexToBytes('000102030405060708090a0b0c0d0e0f1011121314151617');
const plaintext = utf8ToBytes('Meet at Base Camp 2 before sunset!');
const aad = encodePacketAad({
  v: 1,
  type: PacketType.MSG,
  msg_id: msgId,
  dest_tag: destTagAtCreated,
  created_at: createdAt,
});

const sealedBlob = sealXChaCha20(sharedAB, nonce24, plaintext, aad);
const opened = openXChaCha20(sharedBA, sealedBlob, aad);
if (bytesToHex(opened) !== bytesToHex(plaintext)) {
  throw new Error('Round-trip decryption failed!');
}

// Signed QR payload for Alice
const aliceQrUnsigned = {
  v: 1,
  uid: alice.uid,
  name: 'Alice',
  ed25519_pub: alice.ed25519Pub,
  x25519_pub: alice.x25519Pub,
};
const aliceQrSig = signEd25519(alice.ed25519Priv, encodeQrContactUnsigned(aliceQrUnsigned));
if (!verifyEd25519(alice.ed25519Pub, encodeQrContactUnsigned(aliceQrUnsigned), aliceQrSig)) {
  throw new Error('QR signature self-check failed!');
}
const aliceQr = { ...aliceQrUnsigned, sig: aliceQrSig };

const e2eeVectors = {
  description: 'MrGram v1 deterministic E2EE, BIP-39 identity, and QR signature vectors',
  identities: {
    alice: {
      entropy_hex: bytesToHex(aliceEntropy),
      mnemonic: alice.mnemonic,
      uid_hex: bytesToHex(alice.uid),
      ed25519_priv_hex: bytesToHex(alice.ed25519Priv),
      ed25519_pub_hex: bytesToHex(alice.ed25519Pub),
      x25519_priv_hex: bytesToHex(alice.x25519Priv),
      x25519_pub_hex: bytesToHex(alice.x25519Pub),
      fingerprint: alice.fingerprint,
    },
    bob: {
      entropy_hex: bytesToHex(bobEntropy),
      mnemonic: bob.mnemonic,
      uid_hex: bytesToHex(bob.uid),
      ed25519_priv_hex: bytesToHex(bob.ed25519Priv),
      ed25519_pub_hex: bytesToHex(bob.ed25519Pub),
      x25519_priv_hex: bytesToHex(bob.x25519Priv),
      x25519_pub_hex: bytesToHex(bob.x25519Pub),
      fingerprint: bob.fingerprint,
    },
  },
  shared_rendezvous_secret_hex: bytesToHex(sharedAB),
  aead: {
    msg_id_hex: bytesToHex(msgId),
    packet_type: PacketType.MSG,
    dest_tag_hex: bytesToHex(destTagAtCreated),
    created_at: createdAt,
    aad_cbor_hex: bytesToHex(aad),
    nonce_hex: bytesToHex(nonce24),
    plaintext_utf8: 'Meet at Base Camp 2 before sunset!',
    plaintext_hex: bytesToHex(plaintext),
    sealed_blob_hex: bytesToHex(sealedBlob),
  },
  qr_contact: {
    v: aliceQr.v,
    uid_hex: bytesToHex(aliceQr.uid),
    name: aliceQr.name,
    ed25519_pub_hex: bytesToHex(aliceQr.ed25519_pub),
    x25519_pub_hex: bytesToHex(aliceQr.x25519_pub),
    unsigned_cbor_hex: bytesToHex(encodeQrContactUnsigned(aliceQrUnsigned)),
    sig_hex: bytesToHex(aliceQrSig),
    signed_cbor_hex: bytesToHex(encodeQrContact(aliceQr)),
    uri: encodeQrUri(aliceQr),
  },
};

const tagTimes = [0, 3599, 3600, 7199, 7200, createdAt];
const tagRotationVectors = {
  description: 'MrGram v1 hourly HMAC-SHA256 dest_tag rotation and BLAKE3 channel hash vectors',
  window_seconds: 3600,
  shared_secret_hex: bytesToHex(sharedAB),
  dest_tags: tagTimes.map((t) => ({
    unix_time_sec: t,
    window: Math.floor(t / 3600),
    dest_tag_hex: bytesToHex(deriveDestTag(sharedAB, t)),
  })),
  channel_tags: [
    { input: '#main-stage', normalized: 'main-stage' },
    { input: '  Main-Stage  ', normalized: 'main-stage' },
    { input: 'medical-tent', normalized: 'medical-tent' },
    { input: 'rescue-updates', normalized: 'rescue-updates' },
  ].map(({ input, normalized }) => ({
    input,
    normalized,
    topic_hash_hex: bytesToHex(deriveChannelTag(normalized)),
  })),
};

const gwBeaconPayload = {
  gw_id: 'gw-north-01',
  seq: 1042,
  hop_count: 0,
  max_hops: 4,
  accepts_files: false,
  congestion_score: 15,
  ttl_sec: 90,
};
const gwBeaconBytes = encodeGwBeacon(gwBeaconPayload);

const routingToken = hexToBytes('55556666777788889999aaaabbbbcccc');
const leaseUnsigned = {
  server_routing_token: routingToken,
  gw_id: 'bridge-g2',
  hop_distance: 2,
  issued_at: createdAt,
  expires_at: createdAt + 600,
};
const leaseSig = signEd25519(bob.ed25519Priv, encodeReachLeaseUnsigned(leaseUnsigned));
const leaseBytes = encodeReachLease({ ...leaseUnsigned, target_sig: leaseSig });

const samplePackets = [
  {
    name: 'MSG_LOCAL',
    packet: {
      v: 1,
      type: PacketType.MSG,
      packet_id: packetId,
      msg_id: msgId,
      priority: 2,
      hop_count: 1,
      hop_limit: 7,
      created_at: createdAt,
      expires_at: expiresAt,
      copies_left: 3,
      dest_tag: destTagAtCreated,
      route_hint: RouteHint.LOCAL,
      pow_nonce: 0,
      payload_ciphertext: sealedBlob,
    },
  },
  {
    name: 'GW_BEACON',
    packet: {
      v: 1,
      type: PacketType.GW_BEACON,
      packet_id: hexToBytes('0102030405060708090a0b0c0d0e0f10'),
      msg_id: hexToBytes('1112131415161718191a1b1c1d1e1f20'),
      priority: 1,
      hop_count: 0,
      hop_limit: 4,
      created_at: createdAt,
      expires_at: createdAt + 90,
      copies_left: 1,
      dest_tag: hexToBytes('000000000000000000000000'),
      route_hint: RouteHint.LOCAL,
      pow_nonce: 0,
      payload_ciphertext: gwBeaconBytes,
    },
  },
  {
    name: 'REACH_LEASE',
    packet: {
      v: 1,
      type: PacketType.REACH_LEASE,
      packet_id: hexToBytes('2122232425262728292a2b2c2d2e2f30'),
      msg_id: hexToBytes('3132333435363738393a3b3c3d3e3f40'),
      priority: 1,
      hop_count: 2,
      hop_limit: 6,
      created_at: createdAt,
      expires_at: createdAt + 600,
      copies_left: 1,
      dest_tag: routingToken.subarray(0, 12),
      route_hint: RouteHint.GATEWAY_UP,
      pow_nonce: 0,
      payload_ciphertext: leaseBytes,
    },
  },
  {
    name: 'SOS_FLARE',
    packet: {
      v: 1,
      type: PacketType.SOS_FLARE,
      packet_id: hexToBytes('4142434445464748494a4b4c4d4e4f50'),
      msg_id: hexToBytes('5152535455565758595a5b5c5d5e5f60'),
      priority: 0,
      hop_count: 0,
      hop_limit: 10,
      created_at: createdAt,
      expires_at: createdAt + 86400,
      copies_left: 5,
      dest_tag: hexToBytes('ffffffffffffffffffffffff'),
      route_hint: RouteHint.DTN,
      pow_nonce: 48291,
      payload_ciphertext: utf8ToBytes('SOS:MEDICAL'),
    },
  },
  {
    name: 'ACK',
    packet: {
      v: 1,
      type: PacketType.ACK,
      packet_id: hexToBytes('6162636465666768696a6b6c6d6e6f70'),
      msg_id: msgId,
      priority: 1,
      hop_count: 1,
      hop_limit: 7,
      created_at: createdAt + 5,
      expires_at: createdAt + 3600,
      copies_left: 1,
      dest_tag: destTagAtCreated,
      route_hint: RouteHint.GATEWAY_DOWN,
      pow_nonce: 0,
      payload_ciphertext: hexToBytes('04'),
    },
  },
  {
    name: 'BLOOM_REQ',
    packet: {
      v: 1,
      type: PacketType.BLOOM_REQ,
      packet_id: hexToBytes('7172737475767778797a7b7c7d7e7f80'),
      msg_id: hexToBytes('8182838485868788898a8b8c8d8e8f90'),
      priority: 4,
      hop_count: 0,
      hop_limit: 1,
      created_at: createdAt,
      expires_at: createdAt + 60,
      copies_left: 1,
      dest_tag: hexToBytes('000000000000000000000000'),
      route_hint: RouteHint.LOCAL,
      pow_nonce: 0,
      payload_ciphertext: hexToBytes('aa55aa55'),
    },
  },
  {
    name: 'BLOOM_RES',
    packet: {
      v: 1,
      type: PacketType.BLOOM_RES,
      packet_id: hexToBytes('9192939495969798999a9b9c9d9e9fa0'),
      msg_id: hexToBytes('a1a2a3a4a5a6a7a8a9aaabacadaeafb0'),
      priority: 4,
      hop_count: 0,
      hop_limit: 1,
      created_at: createdAt,
      expires_at: createdAt + 60,
      copies_left: 1,
      dest_tag: hexToBytes('000000000000000000000000'),
      route_hint: RouteHint.LOCAL,
      pow_nonce: 0,
      payload_ciphertext: hexToBytes('55aa55aa'),
    },
  },
  {
    name: 'FILE_OFFER',
    packet: {
      v: 1,
      type: PacketType.FILE_OFFER,
      packet_id: hexToBytes('b1b2b3b4b5b6b7b8b9babbbcbdbebfc0'),
      msg_id: hexToBytes('c1c2c3c4c5c6c7c8c9cacbcccdcecfd0'),
      priority: 3,
      hop_count: 0,
      hop_limit: 2,
      created_at: createdAt,
      expires_at: createdAt + 3600,
      copies_left: 1,
      dest_tag: destTagAtCreated,
      route_hint: RouteHint.LOCAL,
      pow_nonce: 0,
      payload_ciphertext: hexToBytes('deadbeef'),
    },
  },
];

const cborVectors = {
  description: 'MrGram v1 canonical integer-keyed CBOR packet vectors',
  gw_beacon_payload: {
    ...gwBeaconPayload,
    cbor_hex: bytesToHex(gwBeaconBytes),
  },
  reach_lease_payload: {
    server_routing_token_hex: bytesToHex(leaseUnsigned.server_routing_token),
    gw_id: leaseUnsigned.gw_id,
    hop_distance: leaseUnsigned.hop_distance,
    issued_at: leaseUnsigned.issued_at,
    expires_at: leaseUnsigned.expires_at,
    unsigned_cbor_hex: bytesToHex(encodeReachLeaseUnsigned(leaseUnsigned)),
    target_sig_hex: bytesToHex(leaseSig),
    signed_cbor_hex: bytesToHex(leaseBytes),
  },
  packets: samplePackets.map(({ name, packet }) => ({
    name,
    v: packet.v,
    type: packet.type,
    packet_id_hex: bytesToHex(packet.packet_id),
    msg_id_hex: bytesToHex(packet.msg_id),
    priority: packet.priority,
    hop_count: packet.hop_count,
    hop_limit: packet.hop_limit,
    created_at: packet.created_at,
    expires_at: packet.expires_at,
    copies_left: packet.copies_left,
    dest_tag_hex: bytesToHex(packet.dest_tag),
    route_hint: packet.route_hint,
    pow_nonce: packet.pow_nonce,
    payload_ciphertext_hex: bytesToHex(packet.payload_ciphertext),
    cbor_hex: bytesToHex(encodeMrGramPacket(packet)),
  })),
};

const aliceToken = deriveServerRoutingToken(alice.ed25519Pub);
const bobToken = deriveServerRoutingToken(bob.ed25519Pub);
const wsNonceHex = '0123456789abcdef0123456789abcdef';
const wsGwId = 'gw-a1b2c3d4e5f6';
const wsAuthPayload = buildWsAuthPayload(wsNonceHex, bytesToHex(aliceToken), wsGwId);
const wsAuthSig = signEd25519(alice.ed25519Priv, wsAuthPayload);
const dirHandle = '@Alice_Trek';
const dirPayload = buildDirectoryRegisterPayload(bytesToHex(aliceToken), dirHandle, bytesToHex(alice.x25519Pub));
const dirSig = signEd25519(alice.ed25519Priv, dirPayload);

const serverAuthVectors = {
  description: 'MrGram v1 deterministic server_routing_token, WSS auth, and directory signature vectors',
  alice_server_routing_token_hex: bytesToHex(aliceToken),
  bob_server_routing_token_hex: bytesToHex(bobToken),
  ws_auth: {
    nonce_hex: wsNonceHex,
    gw_id: wsGwId,
    payload_utf8: Buffer.from(wsAuthPayload).toString('utf8'),
    sig_hex: bytesToHex(wsAuthSig),
  },
  directory_register: {
    handle_input: dirHandle,
    normalized_handle: 'alice_trek',
    payload_utf8: Buffer.from(dirPayload).toString('utf8'),
    sig_hex: bytesToHex(dirSig),
  },
};

writeFileSync(resolve(outDir, 'e2ee_vectors.json'), JSON.stringify(e2eeVectors, null, 2) + '\n');
writeFileSync(
  resolve(outDir, 'tag_rotation_vectors.json'),
  JSON.stringify(tagRotationVectors, null, 2) + '\n',
);
writeFileSync(resolve(outDir, 'cbor_packets.json'), JSON.stringify(cborVectors, null, 2) + '\n');
writeFileSync(
  resolve(outDir, 'server_auth_vectors.json'),
  JSON.stringify(serverAuthVectors, null, 2) + '\n',
);

const reachFailedPayload = {
  msg_id: msgId,
  gw_id: 'bridge-g2',
  dest_tag: bobToken.subarray(0, 12),
  reason: 'TARGET_UNREACHABLE',
};
const reachFailedPayloadBytes = encodeReachFailed(reachFailedPayload);
const bridgeDeliverPacket = {
  v: 1,
  type: PacketType.BRIDGE_DELIVER,
  packet_id: hexToBytes('d1d2d3d4d5d6d7d8e1e2e3e4e5e6e7e8'),
  msg_id: msgId,
  priority: 2,
  hop_count: 0,
  hop_limit: 7,
  created_at: createdAt,
  expires_at: expiresAt,
  copies_left: 1,
  dest_tag: bobToken.subarray(0, 12),
  route_hint: RouteHint.GATEWAY_DOWN,
  pow_nonce: 0,
  payload_ciphertext: encodeMrGramPacket(samplePackets[0].packet),
};
const reachFailedPacket = {
  v: 1,
  type: PacketType.REACH_FAILED,
  packet_id: hexToBytes('e1e2e3e4e5e6e7e8f1f2f3f4f5f6f7f8'),
  msg_id: msgId,
  priority: 1,
  hop_count: 0,
  hop_limit: 6,
  created_at: createdAt + 10,
  expires_at: createdAt + 130,
  copies_left: 1,
  dest_tag: bobToken.subarray(0, 12),
  route_hint: RouteHint.GATEWAY_UP,
  pow_nonce: 0,
  payload_ciphertext: reachFailedPayloadBytes,
};

const step5Vectors = {
  description: 'MrGram v1 Step 5 Dual-Bridge BRIDGE_DELIVER and REACH_FAILED canonical CBOR vectors',
  reach_failed_payload: {
    msg_id_hex: bytesToHex(reachFailedPayload.msg_id),
    gw_id: reachFailedPayload.gw_id,
    dest_tag_hex: bytesToHex(reachFailedPayload.dest_tag),
    reason: reachFailedPayload.reason,
    cbor_hex: bytesToHex(reachFailedPayloadBytes),
  },
  packets: [
    { name: 'BRIDGE_DELIVER', packet: bridgeDeliverPacket },
    { name: 'REACH_FAILED', packet: reachFailedPacket },
  ].map(({ name, packet }) => ({
    name,
    v: packet.v,
    type: packet.type,
    packet_id_hex: bytesToHex(packet.packet_id),
    msg_id_hex: bytesToHex(packet.msg_id),
    priority: packet.priority,
    hop_count: packet.hop_count,
    hop_limit: packet.hop_limit,
    created_at: packet.created_at,
    expires_at: packet.expires_at,
    copies_left: packet.copies_left,
    dest_tag_hex: bytesToHex(packet.dest_tag),
    route_hint: packet.route_hint,
    pow_nonce: packet.pow_nonce,
    payload_ciphertext_hex: bytesToHex(packet.payload_ciphertext),
    cbor_hex: bytesToHex(encodeMrGramPacket(packet)),
  })),
};

writeFileSync(
  resolve(outDir, 'step5_bridge_vectors.json'),
  JSON.stringify(step5Vectors, null, 2) + '\n',
);

const sampleBloomIds = [
  msgId,
  hexToBytes('f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff'),
];
const absentBloomId = hexToBytes('0f0e0d0c0b0a09080706050403020100');
const bloomBits = buildBloomFilter(sampleBloomIds);
const bloomReqPayload = {
  bloom_bits: bloomBits,
  max_bundles: 16,
  free_bytes: 8 * 1024 * 1024,
  min_priority: 4,
  sync_seq: 42,
  sender_node_id: hexToBytes('a1b2c3d4e5f6'),
};
const bloomReqPayloadBytes = encodeBloomSync(bloomReqPayload);
const emptyBloomBits = buildBloomFilter([]);
const bloomResPayload = {
  bloom_bits: emptyBloomBits,
  max_bundles: 16,
  free_bytes: 4 * 1024 * 1024,
  min_priority: 4,
  sync_seq: 42,
  sender_node_id: hexToBytes('112233445566'),
};
const bloomResPayloadBytes = encodeBloomSync(bloomResPayload);

const bloomReqPacket = {
  v: 1,
  type: PacketType.BLOOM_REQ,
  packet_id: hexToBytes('6162636465666768696a6b6c6d6e6f70'),
  msg_id: hexToBytes('7172737475767778797a7b7c7d7e7f80'),
  priority: 1,
  hop_count: 0,
  hop_limit: 0,
  created_at: createdAt,
  expires_at: createdAt + 120,
  copies_left: 0,
  dest_tag: new Uint8Array(12),
  route_hint: RouteHint.DTN,
  pow_nonce: 0,
  payload_ciphertext: bloomReqPayloadBytes,
};
const bloomResPacket = {
  v: 1,
  type: PacketType.BLOOM_RES,
  packet_id: hexToBytes('8182838485868788898a8b8c8d8e8f90'),
  msg_id: hexToBytes('9192939495969798999a9b9c9d9e9fa0'),
  priority: 1,
  hop_count: 0,
  hop_limit: 0,
  created_at: createdAt + 1,
  expires_at: createdAt + 121,
  copies_left: 0,
  dest_tag: new Uint8Array(12),
  route_hint: RouteHint.DTN,
  pow_nonce: 0,
  payload_ciphertext: bloomResPayloadBytes,
};

const step6Vectors = {
  description: 'MrGram v1 Step 6 DTN Bloom filter and BLOOM_REQ/BLOOM_RES canonical CBOR vectors',
  bloom_sample_ids_hex: sampleBloomIds.map((b) => bytesToHex(b)),
  bloom_absent_id_hex: bytesToHex(absentBloomId),
  bloom_bits_hex: bytesToHex(bloomBits),
  bloom_req_payload: {
    bloom_bits_hex: bytesToHex(bloomReqPayload.bloom_bits),
    max_bundles: bloomReqPayload.max_bundles,
    free_bytes: bloomReqPayload.free_bytes,
    min_priority: bloomReqPayload.min_priority,
    sync_seq: bloomReqPayload.sync_seq,
    sender_node_id_hex: bytesToHex(bloomReqPayload.sender_node_id),
    cbor_hex: bytesToHex(bloomReqPayloadBytes),
  },
  bloom_res_payload: {
    bloom_bits_hex: bytesToHex(bloomResPayload.bloom_bits),
    max_bundles: bloomResPayload.max_bundles,
    free_bytes: bloomResPayload.free_bytes,
    min_priority: bloomResPayload.min_priority,
    sync_seq: bloomResPayload.sync_seq,
    sender_node_id_hex: bytesToHex(bloomResPayload.sender_node_id),
    cbor_hex: bytesToHex(bloomResPayloadBytes),
  },
  packets: [
    { name: 'BLOOM_REQ', packet: bloomReqPacket },
    { name: 'BLOOM_RES', packet: bloomResPacket },
  ].map(({ name, packet }) => ({
    name,
    v: packet.v,
    type: packet.type,
    packet_id_hex: bytesToHex(packet.packet_id),
    msg_id_hex: bytesToHex(packet.msg_id),
    priority: packet.priority,
    hop_count: packet.hop_count,
    hop_limit: packet.hop_limit,
    created_at: packet.created_at,
    expires_at: packet.expires_at,
    copies_left: packet.copies_left,
    dest_tag_hex: bytesToHex(packet.dest_tag),
    route_hint: packet.route_hint,
    pow_nonce: packet.pow_nonce,
    payload_ciphertext_hex: bytesToHex(packet.payload_ciphertext),
    cbor_hex: bytesToHex(encodeMrGramPacket(packet)),
  })),
};

writeFileSync(
  resolve(outDir, 'step6_dtn_vectors.json'),
  JSON.stringify(step6Vectors, null, 2) + '\n',
);

const transferId = hexToBytes('102030405060708090a0b0c0d0e0f001');
const shaRoot = hexToBytes('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa');
const chunkSha = hexToBytes('bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb');
const thumbBytes = hexToBytes('5249464612000000574542505650384c06000000');
const fileOfferPayload = {
  transfer_id: transferId,
  file_name: 'bridge_map_photo.webp',
  mime_type: 'image/webp',
  total_size: 92_160,
  chunk_size: 30_720,
  total_chunks: 3,
  sha256_root: shaRoot,
  thumb_webp: thumbBytes,
  p2p_port: 8988,
  p2p_pin: 'pin-9f3a1c',
};
const fileOfferBytes = encodeFileOffer(fileOfferPayload);

const fileAcceptPayload = {
  transfer_id: transferId,
  have_bitmap: hexToBytes('03'), // chunks 0 and 1 received -> 0b00000011
  wifi_direct_supported: true,
  p2p_pin: 'pin-9f3a1c',
  completed: false,
};
const fileAcceptBytes = encodeFileAccept(fileAcceptPayload);

const fileChunkPayload = {
  transfer_id: transferId,
  chunk_index: 2,
  chunk_sha256: chunkSha,
  chunk_data: utf8ToBytes('mrgram-step7-chunk-payload-sample'),
  is_last: true,
};
const fileChunkBytes = encodeFileChunk(fileChunkPayload);

const fileOfferPacket = {
  v: 1,
  type: PacketType.FILE_OFFER,
  packet_id: hexToBytes('c1c2c3c4c5c6c7c8c9cacbcccdcecfd0'),
  msg_id: hexToBytes('d1d2d3d4d5d6d7d8d9dadbdcdddedfe0'),
  priority: 3,
  hop_count: 0,
  hop_limit: 4,
  created_at: createdAt,
  expires_at: createdAt + 48 * 3600,
  copies_left: 1,
  dest_tag: bobToken.subarray(0, 12),
  route_hint: RouteHint.LOCAL,
  pow_nonce: 0,
  payload_ciphertext: fileOfferBytes,
};
const fileResumePacket = {
  v: 1,
  type: PacketType.FILE_RESUME,
  packet_id: hexToBytes('e1e2e3e4e5e6e7e8e9eaebecedeeeff0'),
  msg_id: hexToBytes('d1d2d3d4d5d6d7d8d9dadbdcdddedfe0'),
  priority: 3,
  hop_count: 0,
  hop_limit: 4,
  created_at: createdAt + 2,
  expires_at: createdAt + 48 * 3600,
  copies_left: 1,
  dest_tag: bobToken.subarray(0, 12),
  route_hint: RouteHint.LOCAL,
  pow_nonce: 0,
  payload_ciphertext: fileAcceptBytes,
};
const fileChunkPacket = {
  v: 1,
  type: PacketType.FILE_CHUNK,
  packet_id: hexToBytes('f1f2f3f4f5f6f7f8f9fafbfcfdfeff00'),
  msg_id: hexToBytes('d1d2d3d4d5d6d7d8d9dadbdcdddedfe0'),
  priority: 3,
  hop_count: 0,
  hop_limit: 1,
  created_at: createdAt + 3,
  expires_at: createdAt + 3600,
  copies_left: 1,
  dest_tag: bobToken.subarray(0, 12),
  route_hint: RouteHint.LOCAL,
  pow_nonce: 0,
  payload_ciphertext: fileChunkBytes,
};

const step7Vectors = {
  description: 'MrGram v1 Step 7 FILE_OFFER, FILE_ACCEPT/FILE_RESUME, and FILE_CHUNK canonical CBOR vectors',
  file_offer_payload: {
    transfer_id_hex: bytesToHex(fileOfferPayload.transfer_id),
    file_name: fileOfferPayload.file_name,
    mime_type: fileOfferPayload.mime_type,
    total_size: fileOfferPayload.total_size,
    chunk_size: fileOfferPayload.chunk_size,
    total_chunks: fileOfferPayload.total_chunks,
    sha256_root_hex: bytesToHex(fileOfferPayload.sha256_root),
    thumb_webp_hex: bytesToHex(fileOfferPayload.thumb_webp),
    p2p_port: fileOfferPayload.p2p_port,
    p2p_pin: fileOfferPayload.p2p_pin,
    cbor_hex: bytesToHex(fileOfferBytes),
  },
  file_accept_payload: {
    transfer_id_hex: bytesToHex(fileAcceptPayload.transfer_id),
    have_bitmap_hex: bytesToHex(fileAcceptPayload.have_bitmap),
    wifi_direct_supported: fileAcceptPayload.wifi_direct_supported,
    p2p_pin: fileAcceptPayload.p2p_pin,
    completed: fileAcceptPayload.completed,
    cbor_hex: bytesToHex(fileAcceptBytes),
  },
  file_chunk_payload: {
    transfer_id_hex: bytesToHex(fileChunkPayload.transfer_id),
    chunk_index: fileChunkPayload.chunk_index,
    chunk_sha256_hex: bytesToHex(fileChunkPayload.chunk_sha256),
    chunk_data_hex: bytesToHex(fileChunkPayload.chunk_data),
    is_last: fileChunkPayload.is_last,
    cbor_hex: bytesToHex(fileChunkBytes),
  },
  packets: [
    { name: 'FILE_OFFER', packet: fileOfferPacket },
    { name: 'FILE_RESUME', packet: fileResumePacket },
    { name: 'FILE_CHUNK', packet: fileChunkPacket },
  ].map(({ name, packet }) => ({
    name,
    v: packet.v,
    type: packet.type,
    packet_id_hex: bytesToHex(packet.packet_id),
    msg_id_hex: bytesToHex(packet.msg_id),
    priority: packet.priority,
    hop_count: packet.hop_count,
    hop_limit: packet.hop_limit,
    created_at: packet.created_at,
    expires_at: packet.expires_at,
    copies_left: packet.copies_left,
    dest_tag_hex: bytesToHex(packet.dest_tag),
    route_hint: packet.route_hint,
    pow_nonce: packet.pow_nonce,
    payload_ciphertext_hex: bytesToHex(packet.payload_ciphertext),
    cbor_hex: bytesToHex(encodeMrGramPacket(packet)),
  })),
};

writeFileSync(
  resolve(outDir, 'step7_file_vectors.json'),
  JSON.stringify(step7Vectors, null, 2) + '\n',
);

console.log('Generated shared test-vectors/ successfully:');
console.log(' - e2ee_vectors.json');
console.log(' - tag_rotation_vectors.json');
console.log(' - cbor_packets.json');
console.log(' - server_auth_vectors.json');
console.log(' - step5_bridge_vectors.json');
console.log(' - step6_dtn_vectors.json');
console.log(' - step7_file_vectors.json');
