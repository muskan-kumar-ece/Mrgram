package com.mrgram.core.protocol

import java.io.ByteArrayOutputStream
import java.util.Base64

/**
 * Deterministic canonical CBOR codec (RFC 8949) for MrGram v1 integer-keyed maps.
 * Produces byte-for-byte identical output to server/src/protocol/cbor.ts (cborg).
 */
object CborCodec {
    const val QR_URI_PREFIX = "mrgram://v1/"
    private const val MAX_DECODE_BYTES = 40 * 1024
    private const val MAX_QR_B64_CHARS = 1500
    private const val MAX_MAP_ENTRIES = 32

    fun encodePacket(pkt: MrGramPacket): ByteArray = encodeMap(
        linkedMapOf(
            0 to pkt.v.toLong(),
            1 to pkt.type.code.toLong(),
            2 to pkt.packetId,
            3 to pkt.msgId,
            4 to pkt.priority.toLong(),
            5 to pkt.hopCount.toLong(),
            6 to pkt.hopLimit.toLong(),
            7 to pkt.createdAt,
            8 to pkt.expiresAt,
            9 to pkt.copiesLeft.toLong(),
            10 to pkt.destTag,
            11 to pkt.routeHint.code.toLong(),
            12 to pkt.powNonce,
            13 to pkt.payloadCiphertext,
        )
    )

    fun decodePacket(bytes: ByteArray): MrGramPacket {
        require(bytes.size <= MAX_DECODE_BYTES) { "Packet exceeds max decoded size" }
        val m = decodeMap(bytes)
        return MrGramPacket(
            v = m.requireLong(0).toInt(),
            type = PacketType.fromCode(m.requireLong(1).toInt()),
            packetId = m.requireBytes(2),
            msgId = m.requireBytes(3),
            priority = m.requireLong(4).toInt(),
            hopCount = m.requireLong(5).toInt(),
            hopLimit = m.requireLong(6).toInt(),
            createdAt = m.requireLong(7),
            expiresAt = m.requireLong(8),
            copiesLeft = m.requireLong(9).toInt(),
            destTag = m.requireBytes(10),
            routeHint = RouteHint.fromCode(m.requireLong(11).toInt()),
            powNonce = m.requireLong(12),
            payloadCiphertext = m.requireBytes(13),
        )
    }

    fun encodePacketAad(aad: PacketAadInput): ByteArray = encodeMap(
        linkedMapOf(
            0 to aad.v.toLong(),
            1 to aad.type.code.toLong(),
            2 to aad.msgId,
            3 to aad.destTag,
            4 to aad.createdAt,
        )
    )

    fun encodeGwBeacon(p: GwBeaconPayload): ByteArray = encodeMap(
        linkedMapOf(
            0 to p.gwId,
            1 to p.seq,
            2 to p.hopCount.toLong(),
            3 to p.maxHops.toLong(),
            4 to p.acceptsFiles,
            5 to p.congestionScore.toLong(),
            6 to p.ttlSec.toLong(),
        )
    )

    fun decodeGwBeacon(bytes: ByteArray): GwBeaconPayload {
        val m = decodeMap(bytes)
        return GwBeaconPayload(
            gwId = m.requireString(0),
            seq = m.requireLong(1),
            hopCount = m.requireLong(2).toInt(),
            maxHops = m.requireLong(3).toInt(),
            acceptsFiles = m.requireBoolean(4),
            congestionScore = m.requireLong(5).toInt(),
            ttlSec = m.requireLong(6).toInt(),
        )
    }

    fun encodeReachLeaseUnsigned(
        serverRoutingToken: ByteArray,
        gwId: String,
        hopDistance: Int,
        issuedAt: Long,
        expiresAt: Long,
    ): ByteArray = encodeMap(
        linkedMapOf(
            0 to serverRoutingToken,
            1 to gwId,
            2 to hopDistance.toLong(),
            3 to issuedAt,
            4 to expiresAt,
        )
    )

    fun encodeReachLease(p: ReachLeasePayload): ByteArray = encodeMap(
        linkedMapOf(
            0 to p.serverRoutingToken,
            1 to p.gwId,
            2 to p.hopDistance.toLong(),
            3 to p.issuedAt,
            4 to p.expiresAt,
            5 to p.targetSig,
        )
    )

    fun decodeReachLease(bytes: ByteArray): ReachLeasePayload {
        val m = decodeMap(bytes)
        return ReachLeasePayload(
            serverRoutingToken = m.requireBytes(0),
            gwId = m.requireString(1),
            hopDistance = m.requireLong(2).toInt(),
            issuedAt = m.requireLong(3),
            expiresAt = m.requireLong(4),
            targetSig = m.requireBytes(5),
        )
    }

    fun encodeReachFailed(p: ReachFailedPayload): ByteArray = encodeMap(
        linkedMapOf(
            0 to p.msgId,
            1 to p.gwId,
            2 to p.destTag,
            3 to p.reason,
        )
    )

    fun decodeReachFailed(bytes: ByteArray): ReachFailedPayload {
        val m = decodeMap(bytes)
        return ReachFailedPayload(
            msgId = m.requireBytes(0),
            gwId = m.requireString(1),
            destTag = m.requireBytes(2),
            reason = m.requireString(3),
        )
    }

    fun encodeBloomSync(p: BloomSyncPayload): ByteArray = encodeMap(
        linkedMapOf(
            0 to p.bloomBits,
            1 to p.maxBundles.toLong(),
            2 to p.freeBytes,
            3 to p.minPriority.toLong(),
            4 to p.syncSeq,
            5 to p.senderNodeId,
        )
    )

    fun decodeBloomSync(bytes: ByteArray): BloomSyncPayload {
        require(bytes.size <= 1024) { "BLOOM_SYNC payload too large" }
        val m = decodeMap(bytes)
        return BloomSyncPayload(
            bloomBits = m.requireBytes(0),
            maxBundles = m.requireLong(1).toInt(),
            freeBytes = m.requireLong(2),
            minPriority = m.requireLong(3).toInt(),
            syncSeq = m.requireLong(4),
            senderNodeId = m.requireBytes(5),
        )
    }

    fun encodeFileOffer(p: FileOfferPayload): ByteArray = encodeMap(
        linkedMapOf(
            0 to p.transferId,
            1 to p.fileName,
            2 to p.mimeType,
            3 to p.totalSize,
            4 to p.chunkSize.toLong(),
            5 to p.totalChunks.toLong(),
            6 to p.sha256Root,
            7 to p.thumbWebp,
            8 to p.p2pPort.toLong(),
            9 to p.p2pPin,
        )
    )

    fun decodeFileOffer(bytes: ByteArray): FileOfferPayload {
        require(bytes.size <= 24 * 1024) { "FILE_OFFER payload too large" }
        val m = decodeMap(bytes)
        return FileOfferPayload(
            transferId = m.requireBytes(0),
            fileName = m.requireString(1),
            mimeType = m.requireString(2),
            totalSize = m.requireLong(3),
            chunkSize = m.requireLong(4).toInt(),
            totalChunks = m.requireLong(5).toInt(),
            sha256Root = m.requireBytes(6),
            thumbWebp = m.requireBytes(7),
            p2pPort = m.requireLong(8).toInt(),
            p2pPin = m.requireString(9),
        )
    }

    fun encodeFileAccept(p: FileAcceptPayload): ByteArray {
        val map = linkedMapOf<Int, Any>(
            0 to p.transferId,
            1 to p.haveBitmap,
            2 to p.wifiDirectSupported,
            3 to p.p2pPin,
            4 to p.completed,
        )
        if (p.p2pPort > 0) {
            map[5] = p.p2pPort.toLong()
        }
        return encodeMap(map)
    }

    fun decodeFileAccept(bytes: ByteArray): FileAcceptPayload {
        require(bytes.size <= 2048) { "FILE_ACCEPT/RESUME payload too large" }
        val m = decodeMap(bytes)
        return FileAcceptPayload(
            transferId = m.requireBytes(0),
            haveBitmap = m.requireBytes(1),
            wifiDirectSupported = m.requireBoolean(2),
            p2pPin = m.requireString(3),
            completed = m.requireBoolean(4),
            p2pPort = (m[5] as? Long)?.toInt() ?: 0,
        )
    }

    fun encodeFileChunk(p: FileChunkPayload): ByteArray = encodeMap(
        linkedMapOf(
            0 to p.transferId,
            1 to p.chunkIndex.toLong(),
            2 to p.chunkSha256,
            3 to p.chunkData,
            4 to p.isLast,
        )
    )

    fun decodeFileChunk(bytes: ByteArray): FileChunkPayload {
        require(bytes.size <= MAX_DECODE_BYTES) { "FILE_CHUNK payload too large" }
        val m = decodeMap(bytes)
        return FileChunkPayload(
            transferId = m.requireBytes(0),
            chunkIndex = m.requireLong(1).toInt(),
            chunkSha256 = m.requireBytes(2),
            chunkData = m.requireBytes(3),
            isLast = m.requireBoolean(4),
        )
    }

    fun encodeQrContactUnsigned(
        v: Int,
        uid: ByteArray,
        name: String,
        ed25519Pub: ByteArray,
        x25519Pub: ByteArray,
    ): ByteArray = encodeMap(
        linkedMapOf(
            0 to v.toLong(),
            1 to uid,
            2 to name,
            3 to ed25519Pub,
            4 to x25519Pub,
        )
    )

    fun encodeQrContact(p: QrContactPayload): ByteArray = encodeMap(
        linkedMapOf(
            0 to p.v.toLong(),
            1 to p.uid,
            2 to p.name,
            3 to p.ed25519Pub,
            4 to p.x25519Pub,
            5 to p.sig,
        )
    )

    fun decodeQrContact(bytes: ByteArray): QrContactPayload {
        require(bytes.size <= 1024) { "QR payload too large" }
        val m = decodeMap(bytes)
        return QrContactPayload(
            v = m.requireLong(0).toInt(),
            uid = m.requireBytes(1),
            name = m.requireString(2),
            ed25519Pub = m.requireBytes(3),
            x25519Pub = m.requireBytes(4),
            sig = m.requireBytes(5),
        )
    }

    fun encodeQrUri(p: QrContactPayload): String {
        val raw = encodeQrContact(p)
        val b64 = Base64.getUrlEncoder().withoutPadding().encodeToString(raw)
        return "$QR_URI_PREFIX$b64"
    }

    fun decodeQrUri(uri: String): QrContactPayload {
        val trimmed = uri.trim()
        require(trimmed.startsWith(QR_URI_PREFIX)) { "Invalid MrGram QR URI prefix" }
        val b64 = trimmed.removePrefix(QR_URI_PREFIX)
        require(b64.isNotEmpty() && b64.length <= MAX_QR_B64_CHARS) { "QR payload URI length out of bounds" }
        require('=' !in b64) { "QR URI must use unpadded base64url" }
        val raw = Base64.getUrlDecoder().decode(b64)
        return decodeQrContact(raw)
    }

    private fun encodeMap(entries: Map<Int, Any>): ByteArray {
        val out = ByteArrayOutputStream()
        writeHeader(out, 5, entries.size.toLong())
        for ((k, v) in entries.toSortedMap()) {
            writeHeader(out, 0, k.toLong())
            writeValue(out, v)
        }
        return out.toByteArray()
    }

    private fun writeValue(out: ByteArrayOutputStream, value: Any) {
        when (value) {
            is Long -> {
                require(value >= 0L) { "Negative integers unsupported in MrGram v1 wire format" }
                writeHeader(out, 0, value)
            }
            is Int -> {
                require(value >= 0) { "Negative integers unsupported in MrGram v1 wire format" }
                writeHeader(out, 0, value.toLong())
            }
            is ByteArray -> {
                writeHeader(out, 2, value.size.toLong())
                out.write(value)
            }
            is String -> {
                val utf8 = value.toByteArray(Charsets.UTF_8)
                writeHeader(out, 3, utf8.size.toLong())
                out.write(utf8)
            }
            is Boolean -> out.write(if (value) 0xF5 else 0xF4)
            else -> throw IllegalArgumentException("Unsupported CBOR value type: ${value::class.java}")
        }
    }

    private fun writeHeader(out: ByteArrayOutputStream, majorType: Int, value: Long) {
        val mt = majorType shl 5
        when {
            value < 24 -> out.write(mt or value.toInt())
            value <= 0xFFL -> {
                out.write(mt or 24)
                out.write(value.toInt())
            }
            value <= 0xFFFFL -> {
                out.write(mt or 25)
                out.write(((value ushr 8) and 0xFFL).toInt())
                out.write((value and 0xFFL).toInt())
            }
            value <= 0xFFFFFFFFL -> {
                out.write(mt or 26)
                for (shift in intArrayOf(24, 16, 8, 0)) {
                    out.write(((value ushr shift) and 0xFFL).toInt())
                }
            }
            else -> {
                out.write(mt or 27)
                for (shift in intArrayOf(56, 48, 40, 32, 24, 16, 8, 0)) {
                    out.write(((value ushr shift) and 0xFFL).toInt())
                }
            }
        }
    }

    private fun decodeMap(bytes: ByteArray): Map<Int, Any> {
        val reader = CborReader(bytes)
        val initial = reader.readByte()
        val major = (initial ushr 5) and 0x07
        require(major == 5) { "Expected CBOR map (major type 5), got $major" }
        val countLong = reader.readLength(initial and 0x1F)
        require(countLong in 0L..MAX_MAP_ENTRIES.toLong()) { "CBOR map entry count out of bounds: $countLong" }
        val count = countLong.toInt()
        val result = LinkedHashMap<Int, Any>(count)
        var prevKey = -1
        repeat(count) {
            val kInitial = reader.readByte()
            require(((kInitial ushr 5) and 0x07) == 0) { "Map keys must be unsigned integers" }
            val keyLong = reader.readLength(kInitial and 0x1F)
            require(keyLong in 0L..Int.MAX_VALUE.toLong()) { "CBOR map key out of range: $keyLong" }
            val key = keyLong.toInt()
            require(key !in result) { "Duplicate CBOR map key: $key" }
            require(key > prevKey) { "Non-canonical CBOR map key order: $key after $prevKey" }
            prevKey = key
            val value = reader.readValue()
            result[key] = value
        }
        require(!reader.hasRemaining()) { "Trailing bytes after CBOR map" }
        return result
    }

    private class CborReader(private val data: ByteArray) {
        private var pos = 0

        fun hasRemaining(): Boolean = pos < data.size

        fun readByte(): Int {
            require(pos < data.size) { "Unexpected end of CBOR data" }
            return data[pos++].toInt() and 0xFF
        }

        fun readBytes(countLong: Long): ByteArray {
            require(countLong in 0L..MAX_DECODE_BYTES.toLong()) { "CBOR byte length out of bounds: $countLong" }
            val count = countLong.toInt()
            require(pos <= data.size - count) { "CBOR length exceeds remaining input: $count" }
            val out = data.copyOfRange(pos, pos + count)
            pos += count
            return out
        }

        fun readLength(additional: Int): Long = when {
            additional < 24 -> additional.toLong()
            additional == 24 -> {
                val v = readByte().toLong()
                require(v >= 24L) { "Non-minimal CBOR uint8 encoding: $v" }
                v
            }
            additional == 25 -> {
                val b0 = readByte().toLong()
                val b1 = readByte().toLong()
                val v = (b0 shl 8) or b1
                require(v > 0xFFL) { "Non-minimal CBOR uint16 encoding: $v" }
                v
            }
            additional == 26 -> {
                var v = 0L
                repeat(4) { v = (v shl 8) or readByte().toLong() }
                require(v > 0xFFFFL) { "Non-minimal CBOR uint32 encoding: $v" }
                v
            }
            additional == 27 -> {
                var v = 0L
                repeat(8) { v = (v shl 8) or readByte().toLong() }
                require(v >= 0L && v > 0xFFFFFFFFL) { "Non-minimal or overflowing CBOR uint64 encoding" }
                v
            }
            else -> throw IllegalArgumentException("Unsupported CBOR additional info: $additional")
        }

        fun readValue(): Any {
            val initial = readByte()
            val major = (initial ushr 5) and 0x07
            val add = initial and 0x1F
            return when (major) {
                0 -> readLength(add)
                2 -> readBytes(readLength(add))
                3 -> String(readBytes(readLength(add)), Charsets.UTF_8)
                7 -> when (add) {
                    20 -> false
                    21 -> true
                    else -> throw IllegalArgumentException("Unsupported CBOR simple value: $add")
                }
                else -> throw IllegalArgumentException("Unsupported CBOR major type: $major")
            }
        }
    }

    private fun Map<Int, Any>.requireLong(key: Int): Long =
        (this[key] as? Long) ?: throw IllegalArgumentException("Missing or invalid uint field $key")

    private fun Map<Int, Any>.requireBytes(key: Int): ByteArray =
        (this[key] as? ByteArray) ?: throw IllegalArgumentException("Missing or invalid bytes field $key")

    private fun Map<Int, Any>.requireString(key: Int): String =
        (this[key] as? String) ?: throw IllegalArgumentException("Missing or invalid string field $key")

    private fun Map<Int, Any>.requireBoolean(key: Int): Boolean =
        (this[key] as? Boolean) ?: throw IllegalArgumentException("Missing or invalid boolean field $key")
}
