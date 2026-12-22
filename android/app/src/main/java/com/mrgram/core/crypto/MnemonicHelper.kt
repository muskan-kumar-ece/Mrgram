package com.mrgram.core.crypto

import org.bouncycastle.crypto.digests.SHA512Digest
import org.bouncycastle.crypto.generators.PKCS5S2ParametersGenerator
import org.bouncycastle.crypto.params.KeyParameter
import java.security.MessageDigest
import java.security.SecureRandom
import java.text.Normalizer

/**
 * Offline BIP-39 12-word mnemonic generator, validator, and seed deriver.
 * Loads the canonical 2048-word English list from bundled resources so it works
 * identically on Android devices and JVM unit tests with zero network access.
 */
object MnemonicHelper {
    private const val WORDLIST_RESOURCE = "bip39_english.txt"
    private const val PBKDF2_ROUNDS = 2048
    private const val SEED_BYTES = 64

    val englishWordlist: List<String> by lazy {
        val stream = MnemonicHelper::class.java.classLoader?.getResourceAsStream(WORDLIST_RESOURCE)
            ?: error("Missing bundled resource: $WORDLIST_RESOURCE")
        stream.bufferedReader(Charsets.UTF_8).useLines { lines ->
            lines.map { it.trim() }.filter { it.isNotEmpty() }.toList()
        }.also {
            require(it.size == 2048) { "BIP-39 wordlist must have 2048 words, got ${it.size}" }
        }
    }

    private val wordIndex: Map<String, Int> by lazy {
        englishWordlist.withIndex().associate { (index, word) -> word to index }
    }

    fun generate12WordMnemonic(random: SecureRandom = SecureRandom()): String {
        val entropy = ByteArray(16)
        random.nextBytes(entropy)
        return entropyToMnemonic(entropy)
    }

    fun entropyToMnemonic(entropy: ByteArray): String {
        require(entropy.size == 16) { "Expected 16 bytes of entropy for a 12-word mnemonic" }
        val hash = MessageDigest.getInstance("SHA-256").digest(entropy)
        val checksumBits = 4 // 128 / 32

        val bits = BooleanArray(entropy.size * 8 + checksumBits)
        for (i in entropy.indices) {
            val b = entropy[i].toInt() and 0xFF
            for (bit in 0 until 8) {
                bits[i * 8 + bit] = ((b ushr (7 - bit)) and 1) == 1
            }
        }
        val firstHashByte = hash[0].toInt() and 0xFF
        for (bit in 0 until checksumBits) {
            bits[entropy.size * 8 + bit] = ((firstHashByte ushr (7 - bit)) and 1) == 1
        }

        val words = ArrayList<String>(12)
        for (w in 0 until 12) {
            var idx = 0
            for (bit in 0 until 11) {
                idx = (idx shl 1) or (if (bits[w * 11 + bit]) 1 else 0)
            }
            words.add(englishWordlist[idx])
        }
        return words.joinToString(" ")
    }

    fun normalize(mnemonic: String): String =
        mnemonic.trim().lowercase().split(Regex("\\s+")).filter { it.isNotEmpty() }.joinToString(" ")

    fun validate(mnemonic: String): Boolean {
        val words = normalize(mnemonic).split(" ").filter { it.isNotEmpty() }
        if (words.size != 12) return false
        val bits = BooleanArray(12 * 11)
        for (w in words.indices) {
            val idx = wordIndex[words[w]] ?: return false
            for (bit in 0 until 11) {
                bits[w * 11 + bit] = ((idx ushr (10 - bit)) and 1) == 1
            }
        }
        val entropy = ByteArray(16)
        for (i in entropy.indices) {
            var b = 0
            for (bit in 0 until 8) {
                b = (b shl 1) or (if (bits[i * 8 + bit]) 1 else 0)
            }
            entropy[i] = b.toByte()
        }
        val expectedChecksum = (MessageDigest.getInstance("SHA-256").digest(entropy)[0].toInt() and 0xF0) ushr 4
        var actualChecksum = 0
        for (bit in 0 until 4) {
            actualChecksum = (actualChecksum shl 1) or (if (bits[128 + bit]) 1 else 0)
        }
        return expectedChecksum == actualChecksum
    }

    fun findInvalidWords(mnemonic: String): List<String> =
        normalize(mnemonic).split(" ").filter { it.isNotEmpty() && !wordIndex.containsKey(it) }

    fun toSeed(mnemonic: String, passphrase: String = ""): ByteArray {
        val normalized = normalize(mnemonic)
        require(validate(normalized)) { "Invalid BIP-39 mnemonic" }
        val passwordBytes = Normalizer.normalize(normalized, Normalizer.Form.NFKD).toByteArray(Charsets.UTF_8)
        val saltBytes = Normalizer.normalize("mnemonic$passphrase", Normalizer.Form.NFKD).toByteArray(Charsets.UTF_8)
        val gen = PKCS5S2ParametersGenerator(SHA512Digest())
        gen.init(passwordBytes, saltBytes, PBKDF2_ROUNDS)
        return (gen.generateDerivedParameters(SEED_BYTES * 8) as KeyParameter).key
    }
}
