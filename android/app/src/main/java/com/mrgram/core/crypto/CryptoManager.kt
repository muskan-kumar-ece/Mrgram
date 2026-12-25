package com.mrgram.core.crypto

import org.bouncycastle.crypto.digests.Blake3Digest
import org.bouncycastle.crypto.digests.SHA256Digest
import org.bouncycastle.crypto.generators.HKDFBytesGenerator
import org.bouncycastle.crypto.macs.HMac
import org.bouncycastle.crypto.modes.ChaCha20Poly1305
import org.bouncycastle.crypto.params.AEADParameters
import org.bouncycastle.crypto.params.Ed25519PrivateKeyParameters
import org.bouncycastle.crypto.params.Ed25519PublicKeyParameters
import org.bouncycastle.crypto.params.HKDFParameters
import org.bouncycastle.crypto.params.KeyParameter
import org.bouncycastle.crypto.params.X25519PrivateKeyParameters
import org.bouncycastle.crypto.params.X25519PublicKeyParameters
import org.bouncycastle.crypto.signers.Ed25519Signer
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.security.SecureRandom

data class DerivedIdentity(
    val mnemonic: String,
    val uid: ByteArray, // 16 bytes
    val ed25519Priv: ByteArray, // 32-byte seed
    val ed25519Pub: ByteArray, // 32 bytes
    val x25519Priv: ByteArray, // 32 bytes clamped
    val x25519Pub: ByteArray, // 32 bytes
    val fingerprint: String, // 6 uppercase 4-hex blocks (12 bytes)
)

/**
 * Pure-Java cryptographic core for MrGram v1.
 * Matches server/src/protocol/crypto.ts (noble crypto) byte-for-byte with zero NDK requirement.
 */
object CryptoManager {
    private val IDENTITY_SALT = "mrgram-identity-v1".toByteArray(Charsets.UTF_8)
    private val ED25519_INFO = "ed25519".toByteArray(Charsets.UTF_8)
    private val X25519_INFO = "x25519".toByteArray(Charsets.UTF_8)
    private val RENDEZVOUS_SALT = "mrgram-rendezvous-v1".toByteArray(Charsets.UTF_8)
    private val MSG_AEAD_INFO = "mrgram-msg-aead-v1".toByteArray(Charsets.UTF_8)
    private val HCHACHA_CONST = intArrayOf(0x61707865, 0x3320646e, 0x79622d32, 0x6b206574)

    fun clampX25519(raw: ByteArray): ByteArray {
        require(raw.size == 32) { "X25519 private key must be 32 bytes" }
        val out = raw.copyOf()
        out[0] = (out[0].toInt() and 248).toByte()
        out[31] = ((out[31].toInt() and 127) or 64).toByte()
        return out
    }

    fun blake3(input: ByteArray, outLen: Int = 32): ByteArray {
        val digest = Blake3Digest(256)
        digest.update(input, 0, input.size)
        val out = ByteArray(outLen)
        digest.doFinal(out, 0, outLen)
        return out
    }

    fun hkdfSha256(ikm: ByteArray, salt: ByteArray, info: ByteArray, outLen: Int = 32): ByteArray {
        val gen = HKDFBytesGenerator(SHA256Digest())
        gen.init(HKDFParameters(ikm, salt, info))
        val out = ByteArray(outLen)
        gen.generateBytes(out, 0, outLen)
        return out
    }

    fun hmacSha256(key: ByteArray, data: ByteArray): ByteArray {
        val mac = HMac(SHA256Digest())
        mac.init(KeyParameter(key))
        mac.update(data, 0, data.size)
        val out = ByteArray(32)
        mac.doFinal(out, 0)
        return out
    }

    fun formatFingerprint(ed25519Pub: ByteArray, x25519Pub: ByteArray): String {
        val combined = ByteArray(ed25519Pub.size + x25519Pub.size)
        System.arraycopy(ed25519Pub, 0, combined, 0, ed25519Pub.size)
        System.arraycopy(x25519Pub, 0, combined, ed25519Pub.size, x25519Pub.size)
        val hex = HexUtils.toHex(blake3(combined, 12)).uppercase()
        return hex.chunked(4).joinToString(" ")
    }

    fun deriveIdentityFromMnemonic(mnemonic: String): DerivedIdentity {
        val normalized = MnemonicHelper.normalize(mnemonic)
        val seed64 = MnemonicHelper.toSeed(normalized, "")
        val ed25519Priv = hkdfSha256(seed64, IDENTITY_SALT, ED25519_INFO, 32)
        val ed25519Pub = Ed25519PrivateKeyParameters(ed25519Priv, 0).generatePublicKey().encoded

        val x25519Raw = hkdfSha256(seed64, IDENTITY_SALT, X25519_INFO, 32)
        val x25519Priv = clampX25519(x25519Raw)
        val x25519Pub = X25519PrivateKeyParameters(x25519Priv, 0).generatePublicKey().encoded

        val uid = blake3(ed25519Pub, 16)
        val fingerprint = formatFingerprint(ed25519Pub, x25519Pub)
        return DerivedIdentity(
            mnemonic = normalized,
            uid = uid,
            ed25519Priv = ed25519Priv,
            ed25519Pub = ed25519Pub,
            x25519Priv = x25519Priv,
            x25519Pub = x25519Pub,
            fingerprint = fingerprint,
        )
    }

    fun deriveSharedRendezvousSecret(
        myX25519Priv: ByteArray,
        peerX25519Pub: ByteArray,
        myUid: ByteArray,
        peerUid: ByteArray,
    ): ByteArray {
        val priv = X25519PrivateKeyParameters(myX25519Priv, 0)
        val pub = X25519PublicKeyParameters(peerX25519Pub, 0)
        val ecdhSecret = ByteArray(32)
        priv.generateSecret(pub, ecdhSecret, 0)
        require(ecdhSecret.any { it != 0.toByte() }) { "Invalid peer X25519 public key (low-order point)" }

        val info = if (compareUnsignedBytes(myUid, peerUid) <= 0) {
            myUid + peerUid
        } else {
            peerUid + myUid
        }
        return hkdfSha256(ecdhSecret, RENDEZVOUS_SALT, info, 32)
    }

    private val SRV_TOKEN_PREFIX = "mrgram-srv-token-v1:".toByteArray(Charsets.UTF_8)

    fun deriveServerRoutingToken(ed25519Pub: ByteArray): ByteArray {
        require(ed25519Pub.size == 32) { "ed25519Pub must be 32 bytes" }
        return blake3(SRV_TOKEN_PREFIX + ed25519Pub, 16)
    }

    fun buildWsAuthPayload(
        nonceHex: String,
        serverRoutingTokenHex: String,
        gwId: String = "",
    ): ByteArray =
        "mrgram-ws-auth-v1:$nonceHex:$serverRoutingTokenHex:$gwId".toByteArray(Charsets.UTF_8)

    fun buildDirectoryRegisterPayload(
        serverRoutingTokenHex: String,
        handle: String,
        x25519PubHex: String,
    ): ByteArray {
        val normalized = handle.trim().trimStart('@').lowercase()
        return "mrgram-dir-v1:$serverRoutingTokenHex:$normalized:$x25519PubHex".toByteArray(Charsets.UTF_8)
    }

    fun signEd25519(privKeySeed: ByteArray, message: ByteArray): ByteArray {
        val signer = Ed25519Signer()
        signer.init(true, Ed25519PrivateKeyParameters(privKeySeed, 0))
        signer.update(message, 0, message.size)
        return signer.generateSignature()
    }

    fun verifyEd25519(pubKey: ByteArray, message: ByteArray, signature: ByteArray): Boolean {
        if (pubKey.size != 32 || signature.size != 64) return false
        return try {
            val signer = Ed25519Signer()
            signer.init(false, Ed25519PublicKeyParameters(pubKey, 0))
            signer.update(message, 0, message.size)
            signer.verifySignature(signature)
        } catch (_: Exception) {
            false
        }
    }

    /**
     * XChaCha20-Poly1305 AEAD seal using draft-irtf-cfrg-xchacha construction (HChaCha20 + ChaCha20-Poly1305).
     * Output format: nonce(24B) || ciphertext || poly1305_tag(16B).
     */
    fun sealXChaCha20(
        sharedSecret: ByteArray,
        plaintext: ByteArray,
        aad: ByteArray,
        nonce24: ByteArray = ByteArray(24).also { SecureRandom().nextBytes(it) },
    ): ByteArray {
        require(nonce24.size == 24) { "XChaCha20 nonce must be 24 bytes" }
        val msgKey = hkdfSha256(sharedSecret, nonce24, MSG_AEAD_INFO, 32)
        val subKey = hchacha20(msgKey, nonce24.copyOfRange(0, 16))
        val chachaNonce12 = ByteArray(12)
        System.arraycopy(nonce24, 16, chachaNonce12, 4, 8)

        val cipher = ChaCha20Poly1305()
        cipher.init(true, AEADParameters(KeyParameter(subKey), 128, chachaNonce12, aad))
        val ctAndTag = ByteArray(cipher.getOutputSize(plaintext.size))
        val len = cipher.processBytes(plaintext, 0, plaintext.size, ctAndTag, 0)
        cipher.doFinal(ctAndTag, len)
        return nonce24 + ctAndTag
    }

    fun openXChaCha20(
        sharedSecret: ByteArray,
        blob: ByteArray,
        aad: ByteArray,
    ): ByteArray {
        require(blob.size >= 24 + 16) { "Ciphertext blob too short" }
        val nonce24 = blob.copyOfRange(0, 24)
        val ctAndTag = blob.copyOfRange(24, blob.size)
        val msgKey = hkdfSha256(sharedSecret, nonce24, MSG_AEAD_INFO, 32)
        val subKey = hchacha20(msgKey, nonce24.copyOfRange(0, 16))
        val chachaNonce12 = ByteArray(12)
        System.arraycopy(nonce24, 16, chachaNonce12, 4, 8)

        val cipher = ChaCha20Poly1305()
        cipher.init(false, AEADParameters(KeyParameter(subKey), 128, chachaNonce12, aad))
        val out = ByteArray(cipher.getOutputSize(ctAndTag.size))
        val len = cipher.processBytes(ctAndTag, 0, ctAndTag.size, out, 0)
        val finalLen = cipher.doFinal(out, len)
        return out.copyOf(len + finalLen)
    }

    private fun hchacha20(key32: ByteArray, nonce16: ByteArray): ByteArray {
        require(key32.size == 32 && nonce16.size == 16)
        val state = IntArray(16)
        System.arraycopy(HCHACHA_CONST, 0, state, 0, 4)
        val keyBuf = ByteBuffer.wrap(key32).order(ByteOrder.LITTLE_ENDIAN)
        for (i in 0 until 8) state[4 + i] = keyBuf.int
        val nonceBuf = ByteBuffer.wrap(nonce16).order(ByteOrder.LITTLE_ENDIAN)
        for (i in 0 until 4) state[12 + i] = nonceBuf.int

        repeat(10) {
            quarterRound(state, 0, 4, 8, 12)
            quarterRound(state, 1, 5, 9, 13)
            quarterRound(state, 2, 6, 10, 14)
            quarterRound(state, 3, 7, 11, 15)
            quarterRound(state, 0, 5, 10, 15)
            quarterRound(state, 1, 6, 11, 12)
            quarterRound(state, 2, 7, 8, 13)
            quarterRound(state, 3, 4, 9, 14)
        }

        val out = ByteBuffer.allocate(32).order(ByteOrder.LITTLE_ENDIAN)
        for (i in 0 until 4) out.putInt(state[i])
        for (i in 12 until 16) out.putInt(state[i])
        return out.array()
    }

    private fun quarterRound(s: IntArray, a: Int, b: Int, c: Int, d: Int) {
        s[a] += s[b]; s[d] = (s[d] xor s[a]).rotateLeft(16)
        s[c] += s[d]; s[b] = (s[b] xor s[c]).rotateLeft(12)
        s[a] += s[b]; s[d] = (s[d] xor s[a]).rotateLeft(8)
        s[c] += s[d]; s[b] = (s[b] xor s[c]).rotateLeft(7)
    }

    private fun compareUnsignedBytes(a: ByteArray, b: ByteArray): Int {
        val len = minOf(a.size, b.size)
        for (i in 0 until len) {
            val diff = (a[i].toInt() and 0xFF) - (b[i].toInt() and 0xFF)
            if (diff != 0) return diff
        }
        return a.size - b.size
    }
}
