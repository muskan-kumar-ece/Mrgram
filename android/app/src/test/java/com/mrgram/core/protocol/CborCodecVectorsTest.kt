package com.mrgram.core.protocol

import com.mrgram.core.crypto.CryptoManager
import com.mrgram.core.crypto.HexUtils
import org.json.JSONObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertTrue
import org.junit.Test

class CborCodecVectorsTest {

    private fun loadJson(name: String): JSONObject {
        val stream = javaClass.classLoader!!.getResourceAsStream(name)
            ?: error("Missing shared test vector: $name")
        return JSONObject(stream.bufferedReader(Charsets.UTF_8).readText())
    }

    @Test
    fun `matches QR contact CBOR, URI, and Ed25519 signature`() {
        val qrJson = loadJson("e2ee_vectors.json").getJSONObject("qr_contact")
        val uid = HexUtils.fromHex(qrJson.getString("uid_hex"))
        val edPub = HexUtils.fromHex(qrJson.getString("ed25519_pub_hex"))
        val xPub = HexUtils.fromHex(qrJson.getString("x25519_pub_hex"))
        val sig = HexUtils.fromHex(qrJson.getString("sig_hex"))

        val unsigned = CborCodec.encodeQrContactUnsigned(
            v = qrJson.getInt("v"),
            uid = uid,
            name = qrJson.getString("name"),
            ed25519Pub = edPub,
            x25519Pub = xPub,
        )
        assertEquals(qrJson.getString("unsigned_cbor_hex"), HexUtils.toHex(unsigned))
        assertTrue(CryptoManager.verifyEd25519(edPub, unsigned, sig))

        val payload = QrContactPayload(qrJson.getInt("v"), uid, qrJson.getString("name"), edPub, xPub, sig)
        assertEquals(qrJson.getString("signed_cbor_hex"), HexUtils.toHex(CborCodec.encodeQrContact(payload)))
        assertEquals(qrJson.getString("uri"), CborCodec.encodeQrUri(payload))

        val decoded = CborCodec.decodeQrUri(qrJson.getString("uri"))
        assertEquals(payload.name, decoded.name)
        assertEquals(HexUtils.toHex(payload.uid), HexUtils.toHex(decoded.uid))

        val tamperedUnsigned = CborCodec.encodeQrContactUnsigned(1, uid, "Mallory", edPub, xPub)
        assertFalse(CryptoManager.verifyEd25519(edPub, tamperedUnsigned, sig))
    }

    @Test
    fun `matches GW_BEACON, REACH_LEASE, and all MRGRAM_PKT vectors byte-for-byte`() {
        val cborJson = loadJson("cbor_packets.json")

        val g = cborJson.getJSONObject("gw_beacon_payload")
        val beacon = GwBeaconPayload(
            gwId = g.getString("gw_id"),
            seq = g.getLong("seq"),
            hopCount = g.getInt("hop_count"),
            maxHops = g.getInt("max_hops"),
            acceptsFiles = g.getBoolean("accepts_files"),
            congestionScore = g.getInt("congestion_score"),
            ttlSec = g.getInt("ttl_sec"),
        )
        val beaconBytes = CborCodec.encodeGwBeacon(beacon)
        assertEquals(g.getString("cbor_hex"), HexUtils.toHex(beaconBytes))
        assertEquals(beacon, CborCodec.decodeGwBeacon(beaconBytes))

        val l = cborJson.getJSONObject("reach_lease_payload")
        val token = HexUtils.fromHex(l.getString("server_routing_token_hex"))
        val leaseUnsigned = CborCodec.encodeReachLeaseUnsigned(
            serverRoutingToken = token,
            gwId = l.getString("gw_id"),
            hopDistance = l.getInt("hop_distance"),
            issuedAt = l.getLong("issued_at"),
            expiresAt = l.getLong("expires_at"),
        )
        assertEquals(l.getString("unsigned_cbor_hex"), HexUtils.toHex(leaseUnsigned))

        val lease = ReachLeasePayload(
            serverRoutingToken = token,
            gwId = l.getString("gw_id"),
            hopDistance = l.getInt("hop_distance"),
            issuedAt = l.getLong("issued_at"),
            expiresAt = l.getLong("expires_at"),
            targetSig = HexUtils.fromHex(l.getString("target_sig_hex")),
        )
        val leaseBytes = CborCodec.encodeReachLease(lease)
        assertEquals(l.getString("signed_cbor_hex"), HexUtils.toHex(leaseBytes))
        assertEquals(lease.gwId, CborCodec.decodeReachLease(leaseBytes).gwId)

        val packets = cborJson.getJSONArray("packets")
        for (i in 0 until packets.length()) {
            val row = packets.getJSONObject(i)
            val name = row.getString("name")
            val pkt = MrGramPacket(
                v = row.getInt("v"),
                type = PacketType.fromCode(row.getInt("type")),
                packetId = HexUtils.fromHex(row.getString("packet_id_hex")),
                msgId = HexUtils.fromHex(row.getString("msg_id_hex")),
                priority = row.getInt("priority"),
                hopCount = row.getInt("hop_count"),
                hopLimit = row.getInt("hop_limit"),
                createdAt = row.getLong("created_at"),
                expiresAt = row.getLong("expires_at"),
                copiesLeft = row.getInt("copies_left"),
                destTag = HexUtils.fromHex(row.getString("dest_tag_hex")),
                routeHint = RouteHint.fromCode(row.getInt("route_hint")),
                powNonce = row.getLong("pow_nonce"),
                payloadCiphertext = HexUtils.fromHex(row.getString("payload_ciphertext_hex")),
            )
            val encoded = CborCodec.encodePacket(pkt)
            assertEquals("CBOR hex for $name", row.getString("cbor_hex"), HexUtils.toHex(encoded))
            val decoded = CborCodec.decodePacket(encoded)
            assertEquals("round-trip for $name", row.getString("cbor_hex"), HexUtils.toHex(CborCodec.encodePacket(decoded)))
        }

        val step5Json = loadJson("step5_bridge_vectors.json")
        val rf = step5Json.getJSONObject("reach_failed_payload")
        val rfPayload = ReachFailedPayload(
            msgId = HexUtils.fromHex(rf.getString("msg_id_hex")),
            gwId = rf.getString("gw_id"),
            destTag = HexUtils.fromHex(rf.getString("dest_tag_hex")),
            reason = rf.getString("reason"),
        )
        val rfEncoded = CborCodec.encodeReachFailed(rfPayload)
        assertEquals(rf.getString("cbor_hex"), HexUtils.toHex(rfEncoded))
        val rfDecoded = CborCodec.decodeReachFailed(rfEncoded)
        assertEquals(rf.getString("gw_id"), rfDecoded.gwId)
        assertEquals(rf.getString("reason"), rfDecoded.reason)

        val step5Packets = step5Json.getJSONArray("packets")
        for (i in 0 until step5Packets.length()) {
            val row = step5Packets.getJSONObject(i)
            val name = row.getString("name")
            val pkt = MrGramPacket(
                v = row.getInt("v"),
                type = PacketType.fromCode(row.getInt("type")),
                packetId = HexUtils.fromHex(row.getString("packet_id_hex")),
                msgId = HexUtils.fromHex(row.getString("msg_id_hex")),
                priority = row.getInt("priority"),
                hopCount = row.getInt("hop_count"),
                hopLimit = row.getInt("hop_limit"),
                createdAt = row.getLong("created_at"),
                expiresAt = row.getLong("expires_at"),
                copiesLeft = row.getInt("copies_left"),
                destTag = HexUtils.fromHex(row.getString("dest_tag_hex")),
                routeHint = RouteHint.fromCode(row.getInt("route_hint")),
                powNonce = row.getLong("pow_nonce"),
                payloadCiphertext = HexUtils.fromHex(row.getString("payload_ciphertext_hex")),
            )
            val encoded = CborCodec.encodePacket(pkt)
            assertEquals("CBOR hex for $name", row.getString("cbor_hex"), HexUtils.toHex(encoded))
            assertEquals("round-trip for $name", row.getString("cbor_hex"), HexUtils.toHex(CborCodec.encodePacket(CborCodec.decodePacket(encoded))))
        }
    }

    @Test(expected = IllegalArgumentException::class)
    fun `rejects malformed QR URI prefix`() {
        CborCodec.decodeQrUri("https://example.com/not-mrgram")
    }

    @Test(expected = IllegalArgumentException::class)
    fun `rejects truncated CBOR packet`() {
        CborCodec.decodePacket(byteArrayOf(0xA1.toByte(), 0x00))
    }

    @Test(expected = IllegalArgumentException::class)
    fun `rejects duplicate CBOR map keys`() {
        // {0: 1, 0: 2}
        CborCodec.decodeQrContact(byteArrayOf(0xA2.toByte(), 0x00, 0x01, 0x00, 0x02))
    }

    @Test(expected = IllegalArgumentException::class)
    fun `rejects unsorted non-canonical CBOR map keys`() {
        // {1: 1, 0: 2}
        CborCodec.decodeQrContact(byteArrayOf(0xA2.toByte(), 0x01, 0x01, 0x00, 0x02))
    }

    @Test(expected = IllegalArgumentException::class)
    fun `rejects non-minimal CBOR integer encoding`() {
        // {0: uint8(1)} instead of {0: 1}
        CborCodec.decodeQrContact(byteArrayOf(0xA1.toByte(), 0x00, 0x18, 0x01))
    }

    @Test(expected = IllegalArgumentException::class)
    fun `rejects overflowing 64-bit CBOR byte length`() {
        // {0: bstr(0xFFFFFFFFFFFFFFFF)}
        CborCodec.decodePacket(
            byteArrayOf(
                0xA1.toByte(), 0x00, 0x5B,
                0xFF.toByte(), 0xFF.toByte(), 0xFF.toByte(), 0xFF.toByte(),
                0xFF.toByte(), 0xFF.toByte(), 0xFF.toByte(), 0xFF.toByte(),
            )
        )
    }

    @Test(expected = IllegalArgumentException::class)
    fun `rejects oversized QR URI`() {
        CborCodec.decodeQrUri("mrgram://v1/" + "A".repeat(1600))
    }

    @Test(expected = IllegalArgumentException::class)
    fun `rejects padded QR URI`() {
        CborCodec.decodeQrUri("mrgram://v1/oQAA=")
    }

    @Test
    fun `matches Step 6 BloomFilterCodec and BLOOM_REQ BLOOM_RES CBOR parity vectors`() {
        val step6Json = loadJson("step6_dtn_vectors.json")
        val idsArr = step6Json.getJSONArray("bloom_sample_ids_hex")
        val ids = (0 until idsArr.length()).map { HexUtils.fromHex(idsArr.getString(it)) }
        val builtBits = BloomFilterCodec.build(ids)
        assertEquals(step6Json.getString("bloom_bits_hex"), HexUtils.toHex(builtBits))
        ids.forEach { assertTrue(BloomFilterCodec.mightContain(builtBits, it)) }
        assertFalse(BloomFilterCodec.mightContain(builtBits, HexUtils.fromHex(step6Json.getString("bloom_absent_id_hex"))))

        listOf("bloom_req_payload", "bloom_res_payload").forEach { key ->
            val p = step6Json.getJSONObject(key)
            val obj = BloomSyncPayload(
                bloomBits = HexUtils.fromHex(p.getString("bloom_bits_hex")),
                maxBundles = p.getInt("max_bundles"),
                freeBytes = p.getLong("free_bytes"),
                minPriority = p.getInt("min_priority"),
                syncSeq = p.getLong("sync_seq"),
                senderNodeId = HexUtils.fromHex(p.getString("sender_node_id_hex")),
            )
            val encoded = CborCodec.encodeBloomSync(obj)
            assertEquals("CBOR hex for $key", p.getString("cbor_hex"), HexUtils.toHex(encoded))
            val decoded = CborCodec.decodeBloomSync(encoded)
            assertEquals(obj.maxBundles, decoded.maxBundles)
            assertEquals(obj.freeBytes, decoded.freeBytes)
            assertEquals(obj.minPriority, decoded.minPriority)
            assertEquals(obj.syncSeq, decoded.syncSeq)
            assertEquals(HexUtils.toHex(obj.bloomBits), HexUtils.toHex(decoded.bloomBits))
        }

        val pkts = step6Json.getJSONArray("packets")
        for (i in 0 until pkts.length()) {
            val row = pkts.getJSONObject(i)
            val name = row.getString("name")
            val pkt = MrGramPacket(
                v = row.getInt("v"),
                type = PacketType.fromCode(row.getInt("type")),
                packetId = HexUtils.fromHex(row.getString("packet_id_hex")),
                msgId = HexUtils.fromHex(row.getString("msg_id_hex")),
                priority = row.getInt("priority"),
                hopCount = row.getInt("hop_count"),
                hopLimit = row.getInt("hop_limit"),
                createdAt = row.getLong("created_at"),
                expiresAt = row.getLong("expires_at"),
                copiesLeft = row.getInt("copies_left"),
                destTag = HexUtils.fromHex(row.getString("dest_tag_hex")),
                routeHint = RouteHint.fromCode(row.getInt("route_hint")),
                powNonce = row.getLong("pow_nonce"),
                payloadCiphertext = HexUtils.fromHex(row.getString("payload_ciphertext_hex")),
            )
            val encoded = CborCodec.encodePacket(pkt)
            assertEquals("Packet CBOR for $name", row.getString("cbor_hex"), HexUtils.toHex(encoded))
            assertEquals(row.getString("cbor_hex"), HexUtils.toHex(CborCodec.encodePacket(CborCodec.decodePacket(encoded))))
        }
    }

    @Test
    fun `matches Step 7 FILE_OFFER FILE_ACCEPT FILE_CHUNK CBOR parity vectors and bitmap sanitizers`() {
        val step7 = loadJson("step7_file_vectors.json")

        val fo = step7.getJSONObject("file_offer_payload")
        val offerObj = FileOfferPayload(
            transferId = HexUtils.fromHex(fo.getString("transfer_id_hex")),
            fileName = fo.getString("file_name"),
            mimeType = fo.getString("mime_type"),
            totalSize = fo.getLong("total_size"),
            chunkSize = fo.getInt("chunk_size"),
            totalChunks = fo.getInt("total_chunks"),
            sha256Root = HexUtils.fromHex(fo.getString("sha256_root_hex")),
            thumbWebp = HexUtils.fromHex(fo.getString("thumb_webp_hex")),
            p2pPort = fo.getInt("p2p_port"),
            p2pPin = fo.getString("p2p_pin"),
        )
        val foBytes = CborCodec.encodeFileOffer(offerObj)
        assertEquals(fo.getString("cbor_hex"), HexUtils.toHex(foBytes))
        val foDecoded = CborCodec.decodeFileOffer(foBytes)
        assertEquals(offerObj.fileName, foDecoded.fileName)
        assertEquals(offerObj.totalChunks, foDecoded.totalChunks)

        val fa = step7.getJSONObject("file_accept_payload")
        val acceptObj = FileAcceptPayload(
            transferId = HexUtils.fromHex(fa.getString("transfer_id_hex")),
            haveBitmap = HexUtils.fromHex(fa.getString("have_bitmap_hex")),
            wifiDirectSupported = fa.getBoolean("wifi_direct_supported"),
            p2pPin = fa.getString("p2p_pin"),
            completed = fa.getBoolean("completed"),
        )
        val faBytes = CborCodec.encodeFileAccept(acceptObj)
        assertEquals(fa.getString("cbor_hex"), HexUtils.toHex(faBytes))
        val faDecoded = CborCodec.decodeFileAccept(faBytes)
        assertEquals(acceptObj.wifiDirectSupported, faDecoded.wifiDirectSupported)
        assertEquals("110", ChunkBitmap.fromPackedBytes(faDecoded.haveBitmap, 3))
        assertEquals(listOf(2), ChunkBitmap.missingIndices("110", 3))
        assertEquals("03", HexUtils.toHex(ChunkBitmap.toPackedBytes("110", 3)))

        val fc = step7.getJSONObject("file_chunk_payload")
        val chunkObj = FileChunkPayload(
            transferId = HexUtils.fromHex(fc.getString("transfer_id_hex")),
            chunkIndex = fc.getInt("chunk_index"),
            chunkSha256 = HexUtils.fromHex(fc.getString("chunk_sha256_hex")),
            chunkData = HexUtils.fromHex(fc.getString("chunk_data_hex")),
            isLast = fc.getBoolean("is_last"),
        )
        val fcBytes = CborCodec.encodeFileChunk(chunkObj)
        assertEquals(fc.getString("cbor_hex"), HexUtils.toHex(fcBytes))
        assertEquals(chunkObj.chunkIndex, CborCodec.decodeFileChunk(fcBytes).chunkIndex)

        val pkts = step7.getJSONArray("packets")
        for (i in 0 until pkts.length()) {
            val row = pkts.getJSONObject(i)
            val name = row.getString("name")
            val pkt = MrGramPacket(
                v = row.getInt("v"),
                type = PacketType.fromCode(row.getInt("type")),
                packetId = HexUtils.fromHex(row.getString("packet_id_hex")),
                msgId = HexUtils.fromHex(row.getString("msg_id_hex")),
                priority = row.getInt("priority"),
                hopCount = row.getInt("hop_count"),
                hopLimit = row.getInt("hop_limit"),
                createdAt = row.getLong("created_at"),
                expiresAt = row.getLong("expires_at"),
                copiesLeft = row.getInt("copies_left"),
                destTag = HexUtils.fromHex(row.getString("dest_tag_hex")),
                routeHint = RouteHint.fromCode(row.getInt("route_hint")),
                powNonce = row.getLong("pow_nonce"),
                payloadCiphertext = HexUtils.fromHex(row.getString("payload_ciphertext_hex")),
            )
            val encoded = CborCodec.encodePacket(pkt)
            assertEquals("Packet CBOR for $name", row.getString("cbor_hex"), HexUtils.toHex(encoded))
            assertEquals(row.getString("cbor_hex"), HexUtils.toHex(CborCodec.encodePacket(CborCodec.decodePacket(encoded))))
        }

        // Path traversal sanitization check (S7-H3)
        assertEquals("secret.txt", InputSanitizer.sanitizeFileName("../../etc/passwd/../../../secret.txt"))
        assertEquals("file.bin", InputSanitizer.sanitizeFileName(".."))
    }
}
