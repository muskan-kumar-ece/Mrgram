package com.mrgram.daemon.ble

import com.mrgram.core.crypto.HexUtils

/**
 * Compact 8-byte Scan Response payload (fits well inside legacy 31-byte BLE Scan Response).
 *
 * Layout:
 * - byte 0: version (1)
 * - bytes 1..6: ephemeralNodeId (6 random bytes, rotated hourly / per restart; never static identity)
 * - byte 7: flags (bit 0 = isBridge, bits 1..3 = bridgeHopCount 0..7, bits 4..7 = reserved)
 */
data class BleAdvertPayload(
    val version: Int = BleConstants.ADVERT_VERSION.toInt(),
    val ephemeralNodeId: ByteArray,
    val isBridge: Boolean = false,
    val bridgeHopCount: Int = 0,
) {
    init {
        require(version in 1..255) { "Invalid advert version: $version" }
        require(ephemeralNodeId.size == BleConstants.EPHEMERAL_NODE_ID_BYTES) {
            "ephemeralNodeId must be ${BleConstants.EPHEMERAL_NODE_ID_BYTES} bytes"
        }
        require(bridgeHopCount in 0..7) { "bridgeHopCount must be in 0..7" }
    }

    val nodeIdHex: String get() = HexUtils.toHex(ephemeralNodeId).uppercase()

    fun encode(): ByteArray {
        val out = ByteArray(BleConstants.ADVERT_PAYLOAD_BYTES)
        out[0] = version.toByte()
        System.arraycopy(ephemeralNodeId, 0, out, 1, BleConstants.EPHEMERAL_NODE_ID_BYTES)
        val hopBits = (bridgeHopCount and 0x07) shl 1
        out[7] = ((if (isBridge) 1 else 0) or hopBits).toByte()
        return out
    }

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is BleAdvertPayload) return false
        return version == other.version &&
            ephemeralNodeId.contentEquals(other.ephemeralNodeId) &&
            isBridge == other.isBridge &&
            bridgeHopCount == other.bridgeHopCount
    }

    override fun hashCode(): Int {
        var result = version
        result = 31 * result + ephemeralNodeId.contentHashCode()
        result = 31 * result + isBridge.hashCode()
        result = 31 * result + bridgeHopCount
        return result
    }

    companion object {
        fun decode(bytes: ByteArray): BleAdvertPayload? {
            if (bytes.size != BleConstants.ADVERT_PAYLOAD_BYTES) return null
            val version = bytes[0].toInt() and 0xFF
            if (version != BleConstants.ADVERT_VERSION.toInt()) return null
            val nodeId = bytes.copyOfRange(1, 1 + BleConstants.EPHEMERAL_NODE_ID_BYTES)
            val flags = bytes[7].toInt() and 0xFF
            val isBridge = (flags and 0x01) == 1
            val bridgeHops = (flags ushr 1) and 0x07
            return BleAdvertPayload(
                version = version,
                ephemeralNodeId = nodeId,
                isBridge = isBridge,
                bridgeHopCount = bridgeHops,
            )
        }
    }
}
