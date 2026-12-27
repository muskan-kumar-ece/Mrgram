import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { describe, expect, it } from 'vitest';
import {
  bloomMightContain,
  buildBloomFilter,
  buildDirectoryRegisterPayload,
  buildWsAuthPayload,
  bytesToHex,
  deriveChannelTag,
  deriveDestTag,
  deriveIdentityFromMnemonic,
  deriveServerRoutingToken,
  deriveSharedRendezvousSecret,
  hexToBytes,
  openXChaCha20,
  sealXChaCha20,
  verifyEd25519,
} from '../src/protocol/crypto.js';
import {
  decodeBloomSync,
  decodeFileAccept,
  decodeFileChunk,
  decodeFileOffer,
  decodeGwBeacon,
  decodeMrGramPacket,
  decodeReachFailed,
  decodeReachLease,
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
} from '../src/protocol/cbor.js';

const vectorsDir = resolve(process.cwd(), '../test-vectors');
const e2ee = JSON.parse(readFileSync(resolve(vectorsDir, 'e2ee_vectors.json'), 'utf8'));
const tags = JSON.parse(readFileSync(resolve(vectorsDir, 'tag_rotation_vectors.json'), 'utf8'));
const cbor = JSON.parse(readFileSync(resolve(vectorsDir, 'cbor_packets.json'), 'utf8'));
const srvAuth = JSON.parse(readFileSync(resolve(vectorsDir, 'server_auth_vectors.json'), 'utf8'));
const step5 = JSON.parse(readFileSync(resolve(vectorsDir, 'step5_bridge_vectors.json'), 'utf8'));
const step6 = JSON.parse(readFileSync(resolve(vectorsDir, 'step6_dtn_vectors.json'), 'utf8'));
const step7 = JSON.parse(readFileSync(resolve(vectorsDir, 'step7_file_vectors.json'), 'utf8'));

describe('MrGram v1 shared test vectors (TypeScript)', () => {
  it('derives deterministic Alice & Bob identities from BIP-39 mnemonics', () => {
    const a = deriveIdentityFromMnemonic(e2ee.identities.alice.mnemonic);
    const b = deriveIdentityFromMnemonic(e2ee.identities.bob.mnemonic);
    expect(bytesToHex(a.uid)).toBe(e2ee.identities.alice.uid_hex);
    expect(bytesToHex(a.ed25519Pub)).toBe(e2ee.identities.alice.ed25519_pub_hex);
    expect(bytesToHex(a.x25519Pub)).toBe(e2ee.identities.alice.x25519_pub_hex);
    expect(a.fingerprint).toBe(e2ee.identities.alice.fingerprint);
    expect(bytesToHex(b.uid)).toBe(e2ee.identities.bob.uid_hex);
    expect(b.fingerprint).toBe(e2ee.identities.bob.fingerprint);
  });

  it('derives identical shared rendezvous secret symmetrically', () => {
    const a = deriveIdentityFromMnemonic(e2ee.identities.alice.mnemonic);
    const b = deriveIdentityFromMnemonic(e2ee.identities.bob.mnemonic);
    const sAB = deriveSharedRendezvousSecret(a.x25519Priv, b.x25519Pub, a.uid, b.uid);
    const sBA = deriveSharedRendezvousSecret(b.x25519Priv, a.x25519Pub, b.uid, a.uid);
    expect(bytesToHex(sAB)).toBe(e2ee.shared_rendezvous_secret_hex);
    expect(bytesToHex(sBA)).toBe(e2ee.shared_rendezvous_secret_hex);
  });

  it('seals/opens XChaCha20-Poly1305 with AAD and rejects tampering', () => {
    const secret = hexToBytes(e2ee.shared_rendezvous_secret_hex);
    const aad = encodePacketAad({
      v: 1,
      type: e2ee.aead.packet_type,
      msg_id: hexToBytes(e2ee.aead.msg_id_hex),
      dest_tag: hexToBytes(e2ee.aead.dest_tag_hex),
      created_at: e2ee.aead.created_at,
    });
    expect(bytesToHex(aad)).toBe(e2ee.aead.aad_cbor_hex);

    const sealed = sealXChaCha20(
      secret,
      hexToBytes(e2ee.aead.nonce_hex),
      hexToBytes(e2ee.aead.plaintext_hex),
      aad,
    );
    expect(bytesToHex(sealed)).toBe(e2ee.aead.sealed_blob_hex);
    expect(bytesToHex(openXChaCha20(secret, sealed, aad))).toBe(e2ee.aead.plaintext_hex);

    const badBlob = new Uint8Array(sealed);
    badBlob[badBlob.length - 1] ^= 0x01;
    expect(() => openXChaCha20(secret, badBlob, aad)).toThrow();

    const badAad = new Uint8Array(aad);
    badAad[badAad.length - 1] ^= 0x01;
    expect(() => openXChaCha20(secret, sealed, badAad)).toThrow();
  });

  it('verifies signed QR contact payload and rejects tampered name', () => {
    const qr = e2ee.qr_contact;
    const unsigned = {
      v: qr.v,
      uid: hexToBytes(qr.uid_hex),
      name: qr.name,
      ed25519_pub: hexToBytes(qr.ed25519_pub_hex),
      x25519_pub: hexToBytes(qr.x25519_pub_hex),
    };
    const unsignedBytes = encodeQrContactUnsigned(unsigned);
    expect(bytesToHex(unsignedBytes)).toBe(qr.unsigned_cbor_hex);
    expect(verifyEd25519(unsigned.ed25519_pub, unsignedBytes, hexToBytes(qr.sig_hex))).toBe(true);

    const full = { ...unsigned, sig: hexToBytes(qr.sig_hex) };
    expect(bytesToHex(encodeQrContact(full))).toBe(qr.signed_cbor_hex);
    expect(encodeQrUri(full)).toBe(qr.uri);

    const tamperedBytes = encodeQrContactUnsigned({ ...unsigned, name: 'Mallory' });
    expect(verifyEd25519(unsigned.ed25519_pub, tamperedBytes, hexToBytes(qr.sig_hex))).toBe(false);
  });

  it('matches hourly dest_tag rotation and BLAKE3 channel hashes', () => {
    const secret = hexToBytes(tags.shared_secret_hex);
    for (const row of tags.dest_tags) {
      expect(bytesToHex(deriveDestTag(secret, row.unix_time_sec))).toBe(row.dest_tag_hex);
    }
    expect(tags.dest_tags[1].dest_tag_hex).not.toBe(tags.dest_tags[2].dest_tag_hex);

    for (const ch of tags.channel_tags) {
      expect(bytesToHex(deriveChannelTag(ch.input))).toBe(ch.topic_hash_hex);
    }
  });

  it('matches canonical CBOR packet bytes and round-trips cleanly', () => {
    const g = cbor.gw_beacon_payload;
    const beaconEncoded = encodeGwBeacon({
      gw_id: g.gw_id,
      seq: g.seq,
      hop_count: g.hop_count,
      max_hops: g.max_hops,
      accepts_files: g.accepts_files,
      congestion_score: g.congestion_score,
      ttl_sec: g.ttl_sec,
    });
    expect(bytesToHex(beaconEncoded)).toBe(g.cbor_hex);
    expect(decodeGwBeacon(beaconEncoded)).toEqual({
      gw_id: g.gw_id,
      seq: g.seq,
      hop_count: g.hop_count,
      max_hops: g.max_hops,
      accepts_files: g.accepts_files,
      congestion_score: g.congestion_score,
      ttl_sec: g.ttl_sec,
    });

    const l = cbor.reach_lease_payload;
    const leaseUnsigned = {
      server_routing_token: hexToBytes(l.server_routing_token_hex),
      gw_id: l.gw_id,
      hop_distance: l.hop_distance,
      issued_at: l.issued_at,
      expires_at: l.expires_at,
    };
    expect(bytesToHex(encodeReachLeaseUnsigned(leaseUnsigned))).toBe(l.unsigned_cbor_hex);
    expect(
      bytesToHex(encodeReachLease({ ...leaseUnsigned, target_sig: hexToBytes(l.target_sig_hex) })),
    ).toBe(l.signed_cbor_hex);

    for (const item of cbor.packets) {
      const encoded = encodeMrGramPacket({
        v: item.v,
        type: item.type,
        packet_id: hexToBytes(item.packet_id_hex),
        msg_id: hexToBytes(item.msg_id_hex),
        priority: item.priority,
        hop_count: item.hop_count,
        hop_limit: item.hop_limit,
        created_at: item.created_at,
        expires_at: item.expires_at,
        copies_left: item.copies_left,
        dest_tag: hexToBytes(item.dest_tag_hex),
        route_hint: item.route_hint,
        pow_nonce: item.pow_nonce,
        payload_ciphertext: hexToBytes(item.payload_ciphertext_hex),
      });
      expect(bytesToHex(encoded), item.name).toBe(item.cbor_hex);
      const decoded = decodeMrGramPacket(encoded);
      expect(bytesToHex(encodeMrGramPacket(decoded)), item.name).toBe(item.cbor_hex);
    }
  });

  it('matches server routing token, WS auth, and directory registration signatures', () => {
    const a = deriveIdentityFromMnemonic(e2ee.identities.alice.mnemonic);
    const b = deriveIdentityFromMnemonic(e2ee.identities.bob.mnemonic);
    const aTok = bytesToHex(deriveServerRoutingToken(a.ed25519Pub));
    const bTok = bytesToHex(deriveServerRoutingToken(b.ed25519Pub));
    expect(aTok).toBe(srvAuth.alice_server_routing_token_hex);
    expect(bTok).toBe(srvAuth.bob_server_routing_token_hex);

    const wsPayload = buildWsAuthPayload(srvAuth.ws_auth.nonce_hex, aTok, srvAuth.ws_auth.gw_id);
    expect(Buffer.from(wsPayload).toString('utf8')).toBe(srvAuth.ws_auth.payload_utf8);
    expect(verifyEd25519(a.ed25519Pub, wsPayload, hexToBytes(srvAuth.ws_auth.sig_hex))).toBe(true);

    const dirPayload = buildDirectoryRegisterPayload(
      aTok,
      srvAuth.directory_register.handle_input,
      bytesToHex(a.x25519Pub),
    );
    expect(Buffer.from(dirPayload).toString('utf8')).toBe(srvAuth.directory_register.payload_utf8);
    expect(verifyEd25519(a.ed25519Pub, dirPayload, hexToBytes(srvAuth.directory_register.sig_hex))).toBe(true);
  });

  it('rejects all-zero low-order X25519 peer public key (RFC 7748 §6.1)', () => {
    const a = deriveIdentityFromMnemonic(e2ee.identities.alice.mnemonic);
    const b = deriveIdentityFromMnemonic(e2ee.identities.bob.mnemonic);
    const zeroPub = new Uint8Array(32);
    expect(() => deriveSharedRendezvousSecret(a.x25519Priv, zeroPub, a.uid, b.uid)).toThrow();
  });

  it('matches Step 5 BRIDGE_DELIVER, REACH_FAILED, and decodeReachLease parity vectors', () => {
    const signedLease = hexToBytes(cbor.reach_lease_payload.signed_cbor_hex);
    const decodedLease = decodeReachLease(signedLease);
    expect(decodedLease.gw_id).toBe(cbor.reach_lease_payload.gw_id);
    expect(decodedLease.hop_distance).toBe(cbor.reach_lease_payload.hop_distance);

    const rf = step5.reach_failed_payload;
    const rfEncoded = encodeReachFailed({
      msg_id: hexToBytes(rf.msg_id_hex),
      gw_id: rf.gw_id,
      dest_tag: hexToBytes(rf.dest_tag_hex),
      reason: rf.reason,
    });
    expect(bytesToHex(rfEncoded)).toBe(rf.cbor_hex);
    const rfDecoded = decodeReachFailed(rfEncoded);
    expect(rfDecoded.gw_id).toBe(rf.gw_id);
    expect(rfDecoded.reason).toBe(rf.reason);

    for (const item of step5.packets) {
      const encoded = encodeMrGramPacket({
        v: item.v,
        type: item.type,
        packet_id: hexToBytes(item.packet_id_hex),
        msg_id: hexToBytes(item.msg_id_hex),
        priority: item.priority,
        hop_count: item.hop_count,
        hop_limit: item.hop_limit,
        created_at: item.created_at,
        expires_at: item.expires_at,
        copies_left: item.copies_left,
        dest_tag: hexToBytes(item.dest_tag_hex),
        route_hint: item.route_hint,
        pow_nonce: item.pow_nonce,
        payload_ciphertext: hexToBytes(item.payload_ciphertext_hex),
      });
      expect(bytesToHex(encoded), item.name).toBe(item.cbor_hex);
      const decoded = decodeMrGramPacket(encoded);
      expect(bytesToHex(encodeMrGramPacket(decoded)), item.name).toBe(item.cbor_hex);
    }
  });

  it('matches Step 6 BloomFilter and BLOOM_REQ / BLOOM_RES canonical CBOR parity vectors', () => {
    const ids = step6.bloom_sample_ids_hex.map((h: string) => hexToBytes(h));
    const bits = buildBloomFilter(ids);
    expect(bytesToHex(bits)).toBe(step6.bloom_bits_hex);
    for (const id of ids) {
      expect(bloomMightContain(bits, id)).toBe(true);
    }
    expect(bloomMightContain(bits, hexToBytes(step6.bloom_absent_id_hex))).toBe(false);

    for (const key of ['bloom_req_payload', 'bloom_res_payload'] as const) {
      const p = step6[key];
      const payload = {
        bloom_bits: hexToBytes(p.bloom_bits_hex),
        max_bundles: p.max_bundles,
        free_bytes: p.free_bytes,
        min_priority: p.min_priority,
        sync_seq: p.sync_seq,
        sender_node_id: hexToBytes(p.sender_node_id_hex),
      };
      const encoded = encodeBloomSync(payload);
      expect(bytesToHex(encoded)).toBe(p.cbor_hex);
      expect(decodeBloomSync(encoded)).toEqual(payload);
    }

    for (const item of step6.packets) {
      const encoded = encodeMrGramPacket({
        v: item.v,
        type: item.type,
        packet_id: hexToBytes(item.packet_id_hex),
        msg_id: hexToBytes(item.msg_id_hex),
        priority: item.priority,
        hop_count: item.hop_count,
        hop_limit: item.hop_limit,
        created_at: item.created_at,
        expires_at: item.expires_at,
        copies_left: item.copies_left,
        dest_tag: hexToBytes(item.dest_tag_hex),
        route_hint: item.route_hint,
        pow_nonce: item.pow_nonce,
        payload_ciphertext: hexToBytes(item.payload_ciphertext_hex),
      });
      expect(bytesToHex(encoded), item.name).toBe(item.cbor_hex);
      const decoded = decodeMrGramPacket(encoded);
      expect(bytesToHex(encodeMrGramPacket(decoded)), item.name).toBe(item.cbor_hex);
    }
  });

  it('matches Step 7 FILE_OFFER, FILE_ACCEPT/RESUME, and FILE_CHUNK canonical CBOR parity vectors', () => {
    const fo = step7.file_offer_payload;
    const offerPayload = {
      transfer_id: hexToBytes(fo.transfer_id_hex),
      file_name: fo.file_name,
      mime_type: fo.mime_type,
      total_size: fo.total_size,
      chunk_size: fo.chunk_size,
      total_chunks: fo.total_chunks,
      sha256_root: hexToBytes(fo.sha256_root_hex),
      thumb_webp: hexToBytes(fo.thumb_webp_hex),
      p2p_port: fo.p2p_port,
      p2p_pin: fo.p2p_pin,
    };
    const foEncoded = encodeFileOffer(offerPayload);
    expect(bytesToHex(foEncoded)).toBe(fo.cbor_hex);
    expect(decodeFileOffer(foEncoded)).toEqual(offerPayload);

    const fa = step7.file_accept_payload;
    const acceptPayload = {
      transfer_id: hexToBytes(fa.transfer_id_hex),
      have_bitmap: hexToBytes(fa.have_bitmap_hex),
      wifi_direct_supported: fa.wifi_direct_supported,
      p2p_pin: fa.p2p_pin,
      completed: fa.completed,
    };
    const faEncoded = encodeFileAccept(acceptPayload);
    expect(bytesToHex(faEncoded)).toBe(fa.cbor_hex);
    expect(decodeFileAccept(faEncoded)).toEqual(acceptPayload);

    const fc = step7.file_chunk_payload;
    const chunkPayload = {
      transfer_id: hexToBytes(fc.transfer_id_hex),
      chunk_index: fc.chunk_index,
      chunk_sha256: hexToBytes(fc.chunk_sha256_hex),
      chunk_data: hexToBytes(fc.chunk_data_hex),
      is_last: fc.is_last,
    };
    const fcEncoded = encodeFileChunk(chunkPayload);
    expect(bytesToHex(fcEncoded)).toBe(fc.cbor_hex);
    expect(decodeFileChunk(fcEncoded)).toEqual(chunkPayload);

    for (const item of step7.packets) {
      const encoded = encodeMrGramPacket({
        v: item.v,
        type: item.type,
        packet_id: hexToBytes(item.packet_id_hex),
        msg_id: hexToBytes(item.msg_id_hex),
        priority: item.priority,
        hop_count: item.hop_count,
        hop_limit: item.hop_limit,
        created_at: item.created_at,
        expires_at: item.expires_at,
        copies_left: item.copies_left,
        dest_tag: hexToBytes(item.dest_tag_hex),
        route_hint: item.route_hint,
        pow_nonce: item.pow_nonce,
        payload_ciphertext: hexToBytes(item.payload_ciphertext_hex),
      });
      expect(bytesToHex(encoded), item.name).toBe(item.cbor_hex);
      const decoded = decodeMrGramPacket(encoded);
      expect(bytesToHex(encodeMrGramPacket(decoded)), item.name).toBe(item.cbor_hex);
    }
  });
});
