import { ed25519, x25519 } from '@noble/curves/ed25519';
import { xchacha20poly1305 } from '@noble/ciphers/chacha';
import { hkdf } from '@noble/hashes/hkdf';
import { hmac } from '@noble/hashes/hmac';
import { sha256 } from '@noble/hashes/sha256';
import { blake3 } from '@noble/hashes/blake3';
import { bytesToHex, concatBytes, hexToBytes, utf8ToBytes } from '@noble/hashes/utils';
import { entropyToMnemonic, mnemonicToSeedSync, validateMnemonic } from '@scure/bip39';
import { wordlist } from '@scure/bip39/wordlists/english';

export const IDENTITY_SALT = utf8ToBytes('mrgram-identity-v1');
export const ED25519_INFO = utf8ToBytes('ed25519');
export const X25519_INFO = utf8ToBytes('x25519');
export const RENDEZVOUS_SALT = utf8ToBytes('mrgram-rendezvous-v1');
export const MSG_AEAD_INFO = utf8ToBytes('mrgram-msg-aead-v1');
export const TAG_WINDOW_SECONDS = 3600;

export interface DerivedIdentity {
  mnemonic: string;
  uid: Uint8Array; // 16 bytes
  ed25519Priv: Uint8Array; // 32 bytes seed
  ed25519Pub: Uint8Array; // 32 bytes
  x25519Priv: Uint8Array; // 32 bytes clamped
  x25519Pub: Uint8Array; // 32 bytes
  fingerprint: string; // 6 blocks of 4 uppercase hex chars (12 bytes)
}

export function clampX25519(raw: Uint8Array): Uint8Array {
  const out = new Uint8Array(raw);
  out[0] &= 248;
  out[31] &= 127;
  out[31] |= 64;
  return out;
}

export function formatFingerprint(ed25519Pub: Uint8Array, x25519Pub: Uint8Array): string {
  const digest = blake3(concatBytes(ed25519Pub, x25519Pub), { dkLen: 12 });
  const hex = bytesToHex(digest).toUpperCase();
  return hex.match(/.{1,4}/g)!.join(' ');
}

export function entropyToBip39Mnemonic(entropy16: Uint8Array): string {
  if (entropy16.length !== 16) throw new Error('Expected 16 bytes of entropy for 12-word mnemonic');
  return entropyToMnemonic(entropy16, wordlist);
}

export function deriveIdentityFromMnemonic(mnemonic: string): DerivedIdentity {
  const normalized = mnemonic.trim().toLowerCase().replace(/\s+/g, ' ');
  if (!validateMnemonic(normalized, wordlist)) {
    throw new Error('Invalid BIP-39 mnemonic');
  }
  const seed64 = mnemonicToSeedSync(normalized, '');
  const ed25519Priv = hkdf(sha256, seed64, IDENTITY_SALT, ED25519_INFO, 32);
  const ed25519Pub = ed25519.getPublicKey(ed25519Priv);
  const x25519Raw = hkdf(sha256, seed64, IDENTITY_SALT, X25519_INFO, 32);
  const x25519Priv = clampX25519(x25519Raw);
  const x25519Pub = x25519.getPublicKey(x25519Priv);
  const uid = blake3(ed25519Pub, { dkLen: 16 });
  const fingerprint = formatFingerprint(ed25519Pub, x25519Pub);

  return { mnemonic: normalized, uid, ed25519Priv, ed25519Pub, x25519Priv, x25519Pub, fingerprint };
}

function compareBytes(a: Uint8Array, b: Uint8Array): number {
  const len = Math.min(a.length, b.length);
  for (let i = 0; i < len; i++) {
    if (a[i] !== b[i]) return a[i] - b[i];
  }
  return a.length - b.length;
}

export function deriveSharedRendezvousSecret(
  myX25519Priv: Uint8Array,
  peerX25519Pub: Uint8Array,
  myUid: Uint8Array,
  peerUid: Uint8Array,
): Uint8Array {
  const ecdhSecret = x25519.getSharedSecret(myX25519Priv, peerX25519Pub);
  if (ecdhSecret.every((b) => b === 0)) {
    throw new Error('Invalid peer X25519 public key (low-order point)');
  }
  const info =
    compareBytes(myUid, peerUid) <= 0 ? concatBytes(myUid, peerUid) : concatBytes(peerUid, myUid);
  return hkdf(sha256, ecdhSecret, RENDEZVOUS_SALT, info, 32);
}

export function sealXChaCha20(
  sharedSecret: Uint8Array,
  nonce24: Uint8Array,
  plaintext: Uint8Array,
  aad: Uint8Array,
): Uint8Array {
  if (nonce24.length !== 24) throw new Error('Expected 24-byte nonce');
  const msgKey = hkdf(sha256, sharedSecret, nonce24, MSG_AEAD_INFO, 32);
  const cipher = xchacha20poly1305(msgKey, nonce24, aad);
  const sealed = cipher.encrypt(plaintext);
  return concatBytes(nonce24, sealed);
}

export function openXChaCha20(
  sharedSecret: Uint8Array,
  blob: Uint8Array,
  aad: Uint8Array,
): Uint8Array {
  if (blob.length < 24 + 16) throw new Error('Ciphertext too short');
  const nonce24 = blob.subarray(0, 24);
  const ctAndTag = blob.subarray(24);
  const msgKey = hkdf(sha256, sharedSecret, nonce24, MSG_AEAD_INFO, 32);
  const cipher = xchacha20poly1305(msgKey, nonce24, aad);
  return cipher.decrypt(ctAndTag);
}

export function uint64Be(value: bigint): Uint8Array {
  const buf = new Uint8Array(8);
  const view = new DataView(buf.buffer);
  view.setBigUint64(0, value, false);
  return buf;
}

export function deriveDestTag(sharedSecret: Uint8Array, unixTimeSec: number): Uint8Array {
  const window = BigInt(Math.floor(unixTimeSec / TAG_WINDOW_SECONDS));
  return hmac(sha256, sharedSecret, uint64Be(window)).subarray(0, 12);
}

export function deriveChannelTag(topic: string): Uint8Array {
  const normalized = topic.trim().replace(/^#+/, '').toLowerCase();
  return blake3(utf8ToBytes(`chan:${normalized}`), { dkLen: 12 });
}

export const SRV_TOKEN_PREFIX = utf8ToBytes('mrgram-srv-token-v1:');

export function deriveServerRoutingToken(ed25519Pub: Uint8Array): Uint8Array {
  return blake3(concatBytes(SRV_TOKEN_PREFIX, ed25519Pub), { dkLen: 16 });
}

export function buildWsAuthPayload(
  nonceHex: string,
  serverRoutingTokenHex: string,
  gwId: string = '',
): Uint8Array {
  return utf8ToBytes(`mrgram-ws-auth-v1:${nonceHex}:${serverRoutingTokenHex}:${gwId}`);
}

export function buildDirectoryRegisterPayload(
  serverRoutingTokenHex: string,
  handle: string,
  x25519PubHex: string,
): Uint8Array {
  const normalizedHandle = handle.trim().replace(/^@+/, '').toLowerCase();
  return utf8ToBytes(`mrgram-dir-v1:${serverRoutingTokenHex}:${normalizedHandle}:${x25519PubHex}`);
}

export function signEd25519(privKey: Uint8Array, message: Uint8Array): Uint8Array {
  return ed25519.sign(message, privKey);
}

export function verifyEd25519(pubKey: Uint8Array, message: Uint8Array, sig: Uint8Array): boolean {
  try {
    return ed25519.verify(sig, message, pubKey);
  } catch {
    return false;
  }
}

export const BLOOM_BYTES = 256;
export const BLOOM_HASHES = 4;

export function buildBloomFilter(ids: Uint8Array[]): Uint8Array {
  const bits = new Uint8Array(BLOOM_BYTES);
  const totalBits = BLOOM_BYTES * 8;
  for (const id of ids) {
    const digest = blake3(id, { dkLen: 16 });
    for (let i = 0; i < BLOOM_HASHES; i++) {
      const u16 = ((digest[i * 2] & 0xff) << 8) | (digest[i * 2 + 1] & 0xff);
      const bitIdx = u16 % totalBits;
      bits[bitIdx >>> 3] |= 1 << (bitIdx & 7);
    }
  }
  return bits;
}

export function bloomMightContain(bits: Uint8Array, id: Uint8Array): boolean {
  if (bits.length !== BLOOM_BYTES) return false;
  const totalBits = BLOOM_BYTES * 8;
  const digest = blake3(id, { dkLen: 16 });
  for (let i = 0; i < BLOOM_HASHES; i++) {
    const u16 = ((digest[i * 2] & 0xff) << 8) | (digest[i * 2 + 1] & 0xff);
    const bitIdx = u16 % totalBits;
    if ((bits[bitIdx >>> 3] & (1 << (bitIdx & 7))) === 0) {
      return false;
    }
  }
  return true;
}

export { bytesToHex, hexToBytes, utf8ToBytes };
