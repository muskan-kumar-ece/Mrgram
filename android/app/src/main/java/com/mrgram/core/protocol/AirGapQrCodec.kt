package com.mrgram.core.protocol

import java.util.Base64

/**
 * Encodes and decodes compact Zero-RF Air-Gap packet QR URIs (`mrgram://pkt/<base64url>`)
 * per MRGRAM_ARCHITECTURE.md §7 for total-blackout optical courier handoff.
 */
object AirGapQrCodec {
    const val PKT_URI_PREFIX = "mrgram://pkt/"
    const val MAX_AIR_GAP_WIRE_BYTES = 1_800

    fun isPacketQrUri(raw: String): Boolean =
        raw.trim().startsWith(PKT_URI_PREFIX, ignoreCase = true)

    fun encodePacketUri(wireBytes: ByteArray): String {
        require(wireBytes.isNotEmpty()) { "Packet payload is empty" }
        require(wireBytes.size <= MAX_AIR_GAP_WIRE_BYTES) {
            "Packet (${wireBytes.size} B) exceeds Air-Gap QR limit ($MAX_AIR_GAP_WIRE_BYTES B)"
        }
        // Validate structural CBOR integrity before generating QR
        CborCodec.decodePacket(wireBytes)
        val encoded = Base64.getUrlEncoder().withoutPadding().encodeToString(wireBytes)
        return "$PKT_URI_PREFIX$encoded"
    }

    fun decodePacketUri(rawUri: String): Pair<MrGramPacket, ByteArray> {
        val trimmed = rawUri.trim()
        require(isPacketQrUri(trimmed)) { "Not a MrGram Air-Gap packet QR URI" }
        val payloadB64 = trimmed.substring(PKT_URI_PREFIX.length).trim()
        require(payloadB64.isNotEmpty()) { "Air-Gap QR payload is empty" }

        val padded = when (payloadB64.length % 4) {
            2 -> "$payloadB64=="
            3 -> "$payloadB64="
            else -> payloadB64
        }
        val wireBytes = Base64.getUrlDecoder().decode(padded)
        require(wireBytes.isNotEmpty() && wireBytes.size <= MAX_AIR_GAP_WIRE_BYTES) {
            "Air-Gap QR packet size out of bounds (${wireBytes.size} B)"
        }
        val pkt = CborCodec.decodePacket(wireBytes)
        return pkt to wireBytes
    }
}
