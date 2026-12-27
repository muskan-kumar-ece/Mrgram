import { decode, encode } from 'cborg';

export enum PacketType {
  MSG = 1,
  GW_BEACON = 2,
  REACH_LEASE = 3,
  BLOOM_REQ = 4,
  BLOOM_RES = 5,
  FILE_OFFER = 6,
  FILE_ACCEPT = 7,
  FILE_CHUNK = 8,
  FILE_RESUME = 9,
  ACK = 10,
  SOS_FLARE = 11,
  BRIDGE_DELIVER = 12,
  REACH_FAILED = 13,
}

export enum RouteHint {
  LOCAL = 0,
  GATEWAY_UP = 1,
  GATEWAY_DOWN = 2,
  DTN = 3,
}

export interface MrGramPacket {
  v: number;
  type: PacketType;
  packet_id: Uint8Array; // 16B
  msg_id: Uint8Array; // 16B
  priority: number; // 0..4
  hop_count: number;
  hop_limit: number;
  created_at: number;
  expires_at: number;
  copies_left: number;
  dest_tag: Uint8Array; // 12B
  route_hint: RouteHint;
  pow_nonce: number;
  payload_ciphertext: Uint8Array;
}

export interface GwBeaconPayload {
  gw_id: string;
  seq: number;
  hop_count: number;
  max_hops: number;
  accepts_files: boolean;
  congestion_score: number;
  ttl_sec: number;
}

export interface ReachLeasePayload {
  server_routing_token: Uint8Array; // 16B
  gw_id: string;
  hop_distance: number;
  issued_at: number;
  expires_at: number;
  target_sig: Uint8Array; // 64B
}

export interface ReachFailedPayload {
  msg_id: Uint8Array; // 16B
  gw_id: string;
  dest_tag: Uint8Array; // 12B
  reason: string;
}

export interface BloomSyncPayload {
  bloom_bits: Uint8Array; // 256B
  max_bundles: number; // 1..64
  free_bytes: number;
  min_priority: number; // 0..4
  sync_seq: number;
  sender_node_id: Uint8Array; // 0 or 6B
}

export interface QrContactPayload {
  v: number;
  uid: Uint8Array; // 16B
  name: string;
  ed25519_pub: Uint8Array; // 32B
  x25519_pub: Uint8Array; // 32B
  sig: Uint8Array; // 64B
}

export interface PacketAadInput {
  v: number;
  type: PacketType;
  msg_id: Uint8Array;
  dest_tag: Uint8Array;
  created_at: number;
}

const CANONICAL_OPTIONS = {
  useMaps: true,
};

export function encodeMrGramPacket(pkt: MrGramPacket): Uint8Array {
  const m = new Map<number, unknown>([
    [0, pkt.v],
    [1, pkt.type],
    [2, pkt.packet_id],
    [3, pkt.msg_id],
    [4, pkt.priority],
    [5, pkt.hop_count],
    [6, pkt.hop_limit],
    [7, pkt.created_at],
    [8, pkt.expires_at],
    [9, pkt.copies_left],
    [10, pkt.dest_tag],
    [11, pkt.route_hint],
    [12, pkt.pow_nonce],
    [13, pkt.payload_ciphertext],
  ]);
  return encode(m, CANONICAL_OPTIONS);
}

export function decodeMrGramPacket(bytes: Uint8Array): MrGramPacket {
  const m = decode(bytes, CANONICAL_OPTIONS) as Map<number, unknown>;
  if (!(m instanceof Map)) throw new Error('Expected CBOR map');
  const pkt: MrGramPacket = {
    v: m.get(0) as number,
    type: m.get(1) as PacketType,
    packet_id: m.get(2) as Uint8Array,
    msg_id: m.get(3) as Uint8Array,
    priority: m.get(4) as number,
    hop_count: m.get(5) as number,
    hop_limit: m.get(6) as number,
    created_at: m.get(7) as number,
    expires_at: m.get(8) as number,
    copies_left: m.get(9) as number,
    dest_tag: m.get(10) as Uint8Array,
    route_hint: m.get(11) as RouteHint,
    pow_nonce: m.get(12) as number,
    payload_ciphertext: m.get(13) as Uint8Array,
  };
  if (pkt.v !== 1) throw new Error(`Unsupported packet version: ${pkt.v}`);
  if (pkt.packet_id.length !== 16) throw new Error('packet_id must be 16 bytes');
  if (pkt.msg_id.length !== 16) throw new Error('msg_id must be 16 bytes');
  if (pkt.dest_tag.length !== 12) throw new Error('dest_tag must be 12 bytes');
  return pkt;
}

export function encodePacketAad(aad: PacketAadInput): Uint8Array {
  const m = new Map<number, unknown>([
    [0, aad.v],
    [1, aad.type],
    [2, aad.msg_id],
    [3, aad.dest_tag],
    [4, aad.created_at],
  ]);
  return encode(m, CANONICAL_OPTIONS);
}

export function encodeGwBeacon(p: GwBeaconPayload): Uint8Array {
  const m = new Map<number, unknown>([
    [0, p.gw_id],
    [1, p.seq],
    [2, p.hop_count],
    [3, p.max_hops],
    [4, p.accepts_files],
    [5, p.congestion_score],
    [6, p.ttl_sec],
  ]);
  return encode(m, CANONICAL_OPTIONS);
}

export function decodeGwBeacon(bytes: Uint8Array): GwBeaconPayload {
  const m = decode(bytes, CANONICAL_OPTIONS) as Map<number, unknown>;
  if (!(m instanceof Map)) throw new Error('Expected CBOR map for GW_BEACON');
  return {
    gw_id: m.get(0) as string,
    seq: m.get(1) as number,
    hop_count: m.get(2) as number,
    max_hops: m.get(3) as number,
    accepts_files: m.get(4) as boolean,
    congestion_score: m.get(5) as number,
    ttl_sec: m.get(6) as number,
  };
}

export function encodeReachLeaseUnsigned(p: Omit<ReachLeasePayload, 'target_sig'>): Uint8Array {
  const m = new Map<number, unknown>([
    [0, p.server_routing_token],
    [1, p.gw_id],
    [2, p.hop_distance],
    [3, p.issued_at],
    [4, p.expires_at],
  ]);
  return encode(m, CANONICAL_OPTIONS);
}

export function encodeReachLease(p: ReachLeasePayload): Uint8Array {
  const m = new Map<number, unknown>([
    [0, p.server_routing_token],
    [1, p.gw_id],
    [2, p.hop_distance],
    [3, p.issued_at],
    [4, p.expires_at],
    [5, p.target_sig],
  ]);
  return encode(m, CANONICAL_OPTIONS);
}

export function decodeReachLease(bytes: Uint8Array): ReachLeasePayload {
  const m = decode(bytes, CANONICAL_OPTIONS) as Map<number, unknown>;
  if (!(m instanceof Map)) throw new Error('Expected CBOR map for REACH_LEASE');
  const payload: ReachLeasePayload = {
    server_routing_token: m.get(0) as Uint8Array,
    gw_id: m.get(1) as string,
    hop_distance: m.get(2) as number,
    issued_at: m.get(3) as number,
    expires_at: m.get(4) as number,
    target_sig: m.get(5) as Uint8Array,
  };
  if (!(payload.server_routing_token instanceof Uint8Array) || payload.server_routing_token.length !== 16) {
    throw new Error('server_routing_token must be 16 bytes');
  }
  if (typeof payload.gw_id !== 'string' || payload.gw_id.length === 0) {
    throw new Error('gw_id must be a non-empty string');
  }
  if (!Number.isInteger(payload.hop_distance) || payload.hop_distance < 0) {
    throw new Error('hop_distance must be non-negative integer');
  }
  if (!Number.isInteger(payload.issued_at) || !Number.isInteger(payload.expires_at)) {
    throw new Error('issued_at and expires_at must be integers');
  }
  if (!(payload.target_sig instanceof Uint8Array) || payload.target_sig.length !== 64) {
    throw new Error('target_sig must be 64 bytes');
  }
  return payload;
}

export function encodeReachFailed(p: ReachFailedPayload): Uint8Array {
  const m = new Map<number, unknown>([
    [0, p.msg_id],
    [1, p.gw_id],
    [2, p.dest_tag],
    [3, p.reason],
  ]);
  return encode(m, CANONICAL_OPTIONS);
}

export function decodeReachFailed(bytes: Uint8Array): ReachFailedPayload {
  const m = decode(bytes, CANONICAL_OPTIONS) as Map<number, unknown>;
  if (!(m instanceof Map)) throw new Error('Expected CBOR map for REACH_FAILED');
  const payload: ReachFailedPayload = {
    msg_id: m.get(0) as Uint8Array,
    gw_id: m.get(1) as string,
    dest_tag: m.get(2) as Uint8Array,
    reason: m.get(3) as string,
  };
  if (!(payload.msg_id instanceof Uint8Array) || payload.msg_id.length !== 16) {
    throw new Error('msg_id must be 16 bytes');
  }
  if (typeof payload.gw_id !== 'string') {
    throw new Error('gw_id must be a string');
  }
  if (!(payload.dest_tag instanceof Uint8Array) || payload.dest_tag.length !== 12) {
    throw new Error('dest_tag must be 12 bytes');
  }
  if (typeof payload.reason !== 'string') {
    throw new Error('reason must be a string');
  }
  return payload;
}

export function encodeBloomSync(p: BloomSyncPayload): Uint8Array {
  const m = new Map<number, unknown>([
    [0, p.bloom_bits],
    [1, p.max_bundles],
    [2, p.free_bytes],
    [3, p.min_priority],
    [4, p.sync_seq],
    [5, p.sender_node_id],
  ]);
  return encode(m, CANONICAL_OPTIONS);
}

export function decodeBloomSync(bytes: Uint8Array): BloomSyncPayload {
  const m = decode(bytes, CANONICAL_OPTIONS) as Map<number, unknown>;
  if (!(m instanceof Map)) throw new Error('Expected CBOR map for BLOOM_SYNC');
  const payload: BloomSyncPayload = {
    bloom_bits: m.get(0) as Uint8Array,
    max_bundles: m.get(1) as number,
    free_bytes: m.get(2) as number,
    min_priority: m.get(3) as number,
    sync_seq: m.get(4) as number,
    sender_node_id: m.get(5) as Uint8Array,
  };
  if (!(payload.bloom_bits instanceof Uint8Array) || payload.bloom_bits.length !== 256) {
    throw new Error('bloom_bits must be 256 bytes');
  }
  if (!Number.isInteger(payload.max_bundles) || payload.max_bundles < 1 || payload.max_bundles > 64) {
    throw new Error('max_bundles must be in 1..64');
  }
  if (!Number.isInteger(payload.free_bytes) || payload.free_bytes < 0) {
    throw new Error('free_bytes must be non-negative integer');
  }
  if (!Number.isInteger(payload.min_priority) || payload.min_priority < 0 || payload.min_priority > 4) {
    throw new Error('min_priority must be in 0..4');
  }
  if (!Number.isInteger(payload.sync_seq) || payload.sync_seq < 0) {
    throw new Error('sync_seq must be non-negative integer');
  }
  if (
    !(payload.sender_node_id instanceof Uint8Array) ||
    (payload.sender_node_id.length !== 0 && payload.sender_node_id.length !== 6)
  ) {
    throw new Error('sender_node_id must be 0 or 6 bytes');
  }
  return payload;
}

export function encodeQrContactUnsigned(p: Omit<QrContactPayload, 'sig'>): Uint8Array {
  const m = new Map<number, unknown>([
    [0, p.v],
    [1, p.uid],
    [2, p.name],
    [3, p.ed25519_pub],
    [4, p.x25519_pub],
  ]);
  return encode(m, CANONICAL_OPTIONS);
}

export function encodeQrContact(p: QrContactPayload): Uint8Array {
  const m = new Map<number, unknown>([
    [0, p.v],
    [1, p.uid],
    [2, p.name],
    [3, p.ed25519_pub],
    [4, p.x25519_pub],
    [5, p.sig],
  ]);
  return encode(m, CANONICAL_OPTIONS);
}

export function encodeQrUri(p: QrContactPayload): string {
  const raw = encodeQrContact(p);
  return `mrgram://v1/${Buffer.from(raw).toString('base64url')}`;
}
