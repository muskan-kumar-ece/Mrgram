package com.mrgram.core.crypto

import com.mrgram.core.protocol.CborCodec
import com.mrgram.core.protocol.PacketAadInput
import com.mrgram.core.protocol.PacketType
import org.json.JSONObject
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class CryptoVectorsTest {

    private fun loadJson(name: String): JSONObject {
        val stream = javaClass.classLoader!!.getResourceAsStream(name)
            ?: error("Missing shared test vector: $name")
        return JSONObject(stream.bufferedReader(Charsets.UTF_8).readText())
    }

    @Test
    fun `matches BIP-39 deterministic Alice and Bob identities`() {
        val vectors = loadJson("e2ee_vectors.json")
        val ids = vectors.getJSONObject("identities")

        for (who in listOf("alice", "bob")) {
            val expected = ids.getJSONObject(who)
            val entropy = HexUtils.fromHex(expected.getString("entropy_hex"))
            val mnemonic = MnemonicHelper.entropyToMnemonic(entropy)
            assertEquals("$who mnemonic", expected.getString("mnemonic"), mnemonic)
            assertTrue(MnemonicHelper.validate(mnemonic))

            val derived = CryptoManager.deriveIdentityFromMnemonic(mnemonic)
            assertEquals("$who uid", expected.getString("uid_hex"), HexUtils.toHex(derived.uid))
            assertEquals("$who ed25519Priv", expected.getString("ed25519_priv_hex"), HexUtils.toHex(derived.ed25519Priv))
            assertEquals("$who ed25519Pub", expected.getString("ed25519_pub_hex"), HexUtils.toHex(derived.ed25519Pub))
            assertEquals("$who x25519Priv", expected.getString("x25519_priv_hex"), HexUtils.toHex(derived.x25519Priv))
            assertEquals("$who x25519Pub", expected.getString("x25519_pub_hex"), HexUtils.toHex(derived.x25519Pub))
            assertEquals("$who fingerprint", expected.getString("fingerprint"), derived.fingerprint)
        }
    }

    @Test
    fun `rejects invalid BIP-39 words and bad checksum`() {
        val valid = loadJson("e2ee_vectors.json").getJSONObject("identities").getJSONObject("alice").getString("mnemonic")
        val words = valid.split(" ").toMutableList()
        words[0] = "notaword"
        assertFalse(MnemonicHelper.validate(words.joinToString(" ")))
        assertEquals(listOf("notaword"), MnemonicHelper.findInvalidWords(words.joinToString(" ")))

        val badChecksum = valid.split(" ").toMutableList()
        val lastIdx = MnemonicHelper.englishWordlist.indexOf(badChecksum[11])
        badChecksum[11] = MnemonicHelper.englishWordlist[lastIdx xor 1]
        assertFalse(MnemonicHelper.validate(badChecksum.joinToString(" ")))
    }

    @Test
    fun `derives symmetric shared rendezvous secret matching TS vector`() {
        val vectors = loadJson("e2ee_vectors.json")
        val ids = vectors.getJSONObject("identities")
        val alice = CryptoManager.deriveIdentityFromMnemonic(ids.getJSONObject("alice").getString("mnemonic"))
        val bob = CryptoManager.deriveIdentityFromMnemonic(ids.getJSONObject("bob").getString("mnemonic"))

        val sAB = CryptoManager.deriveSharedRendezvousSecret(alice.x25519Priv, bob.x25519Pub, alice.uid, bob.uid)
        val sBA = CryptoManager.deriveSharedRendezvousSecret(bob.x25519Priv, alice.x25519Pub, bob.uid, alice.uid)
        val expected = vectors.getString("shared_rendezvous_secret_hex")

        assertEquals(expected, HexUtils.toHex(sAB))
        assertEquals(expected, HexUtils.toHex(sBA))
    }

    @Test
    fun `matches XChaCha20-Poly1305 seal and open with AAD and rejects tampering`() {
        val vectors = loadJson("e2ee_vectors.json")
        val secret = HexUtils.fromHex(vectors.getString("shared_rendezvous_secret_hex"))
        val aeadJson = vectors.getJSONObject("aead")

        val aad = CborCodec.encodePacketAad(
            PacketAadInput(
                v = 1,
                type = PacketType.fromCode(aeadJson.getInt("packet_type")),
                msgId = HexUtils.fromHex(aeadJson.getString("msg_id_hex")),
                destTag = HexUtils.fromHex(aeadJson.getString("dest_tag_hex")),
                createdAt = aeadJson.getLong("created_at"),
            )
        )
        assertEquals(aeadJson.getString("aad_cbor_hex"), HexUtils.toHex(aad))

        val plaintext = HexUtils.fromHex(aeadJson.getString("plaintext_hex"))
        val nonce = HexUtils.fromHex(aeadJson.getString("nonce_hex"))
        val sealed = CryptoManager.sealXChaCha20(secret, plaintext, aad, nonce)
        assertEquals(aeadJson.getString("sealed_blob_hex"), HexUtils.toHex(sealed))

        val opened = CryptoManager.openXChaCha20(secret, sealed, aad)
        assertArrayEquals(plaintext, opened)

        // Flip ciphertext/tag bit -> must fail
        val tampered = sealed.copyOf()
        tampered[tampered.lastIndex] = (tampered.last().toInt() xor 0x01).toByte()
        assertThrowsAny { CryptoManager.openXChaCha20(secret, tampered, aad) }

        // Flip AAD byte -> must fail
        val badAad = aad.copyOf()
        badAad[badAad.lastIndex] = (badAad.last().toInt() xor 0x01).toByte()
        assertThrowsAny { CryptoManager.openXChaCha20(secret, sealed, badAad) }

        // Wrong key -> must fail
        val wrongKey = secret.copyOf().also { it[0] = (it[0].toInt() xor 0xFF).toByte() }
        assertThrowsAny { CryptoManager.openXChaCha20(wrongKey, sealed, aad) }
    }

    @Test
    fun `matches rotating hourly dest_tag, skew tolerance, and BLAKE3 channel tags`() {
        val vectors = loadJson("tag_rotation_vectors.json")
        val secret = HexUtils.fromHex(vectors.getString("shared_secret_hex"))
        val destTags = vectors.getJSONArray("dest_tags")
        for (i in 0 until destTags.length()) {
            val row = destTags.getJSONObject(i)
            val t = row.getLong("unix_time_sec")
            val tag = RotatingTagGenerator.deriveDestTag(secret, t)
            assertEquals("dest_tag at $t", row.getString("dest_tag_hex"), HexUtils.toHex(tag))
        }

        // ±1 hour clock skew accepted, ±2 hours rejected
        val tagAt3600 = RotatingTagGenerator.deriveDestTag(secret, 3600L)
        assertTrue(RotatingTagGenerator.matches(secret, tagAt3600, 0L)) // +1 window ahead
        assertTrue(RotatingTagGenerator.matches(secret, tagAt3600, 3600L)) // same window
        assertTrue(RotatingTagGenerator.matches(secret, tagAt3600, 7200L)) // -1 window behind
        assertFalse(RotatingTagGenerator.matches(secret, tagAt3600, 10800L)) // -2 windows behind

        val channels = vectors.getJSONArray("channel_tags")
        for (i in 0 until channels.length()) {
            val ch = channels.getJSONObject(i)
            val computed = HexUtils.toHex(RotatingTagGenerator.deriveChannelTag(ch.getString("input")))
            assertEquals(ch.getString("topic_hash_hex"), computed)
        }
    }

    @Test
    fun `PowStamp computes and verifies lightweight Hashcash stamp`() {
        val data = "chan:main-stage:hello".toByteArray(Charsets.UTF_8)
        val nonce = PowStamp.computeNonce(data, difficultyBits = 10)
        assertTrue(PowStamp.verify(data, nonce, difficultyBits = 10))
        assertFalse(PowStamp.verify("chan:main-stage:tampered".toByteArray(Charsets.UTF_8), nonce, difficultyBits = 10))
    }

    @Test
    fun `matches server routing token, WS auth, and directory signatures`() {
        val srvAuth = loadJson("server_auth_vectors.json")
        val ids = loadJson("e2ee_vectors.json").getJSONObject("identities")
        val alice = CryptoManager.deriveIdentityFromMnemonic(ids.getJSONObject("alice").getString("mnemonic"))
        val bob = CryptoManager.deriveIdentityFromMnemonic(ids.getJSONObject("bob").getString("mnemonic"))

        val aTok = HexUtils.toHex(CryptoManager.deriveServerRoutingToken(alice.ed25519Pub))
        val bTok = HexUtils.toHex(CryptoManager.deriveServerRoutingToken(bob.ed25519Pub))
        assertEquals(srvAuth.getString("alice_server_routing_token_hex"), aTok)
        assertEquals(srvAuth.getString("bob_server_routing_token_hex"), bTok)

        val wsAuth = srvAuth.getJSONObject("ws_auth")
        val wsPayload = CryptoManager.buildWsAuthPayload(wsAuth.getString("nonce_hex"), aTok, wsAuth.getString("gw_id"))
        assertEquals(wsAuth.getString("payload_utf8"), String(wsPayload, Charsets.UTF_8))
        val wsSig = CryptoManager.signEd25519(alice.ed25519Priv, wsPayload)
        assertEquals(wsAuth.getString("sig_hex"), HexUtils.toHex(wsSig))
        assertTrue(CryptoManager.verifyEd25519(alice.ed25519Pub, wsPayload, wsSig))

        val dirReg = srvAuth.getJSONObject("directory_register")
        val dirPayload = CryptoManager.buildDirectoryRegisterPayload(
            aTok,
            dirReg.getString("handle_input"),
            HexUtils.toHex(alice.x25519Pub),
        )
        assertEquals(dirReg.getString("payload_utf8"), String(dirPayload, Charsets.UTF_8))
        val dirSig = CryptoManager.signEd25519(alice.ed25519Priv, dirPayload)
        assertEquals(dirReg.getString("sig_hex"), HexUtils.toHex(dirSig))
        assertTrue(CryptoManager.verifyEd25519(alice.ed25519Pub, dirPayload, dirSig))
    }

    @Test
    fun `rejects all-zero low-order X25519 peer public key`() {
        val ids = loadJson("e2ee_vectors.json").getJSONObject("identities")
        val alice = CryptoManager.deriveIdentityFromMnemonic(ids.getJSONObject("alice").getString("mnemonic"))
        val bob = CryptoManager.deriveIdentityFromMnemonic(ids.getJSONObject("bob").getString("mnemonic"))
        assertThrowsAny {
            CryptoManager.deriveSharedRendezvousSecret(alice.x25519Priv, ByteArray(32), alice.uid, bob.uid)
        }
    }

    private fun assertThrowsAny(block: () -> Unit) {
        var threw = false
        try {
            block()
        } catch (_: Throwable) {
            threw = true
        }
        assertTrue("Expected exception to be thrown", threw)
    }
}
