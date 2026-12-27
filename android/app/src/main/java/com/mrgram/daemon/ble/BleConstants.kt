package com.mrgram.daemon.ble

import java.util.UUID

/**
 * Locked BLE wire identifiers and timing constants for MrGram v1.
 *
 * Primary Legacy AD (21 bytes <= 31B): Flags (3B) + Complete 128-bit Service UUID (18B).
 * Scan Response (12 bytes <= 31B): Manufacturer Specific Data (0xFFFF) carrying 8B BleAdvertPayload.
 */
object BleConstants {
    /** 128-bit Service UUID ending in ASCII "mrgram" (6d726772616d). */
    val MRGRAM_SERVICE_UUID: UUID = UUID.fromString("7D4E0001-9A3B-4C2E-8F10-6D726772616D")

    /** Characteristic written by GATT clients to send framed packets to this node. */
    val RX_CHAR_UUID: UUID = UUID.fromString("7D4E0002-9A3B-4C2E-8F10-6D726772616D")

    /** Characteristic notified by GATT server to return ACKs / framed packets. */
    val TX_CHAR_UUID: UUID = UUID.fromString("7D4E0003-9A3B-4C2E-8F10-6D726772616D")

    /** Standard Bluetooth Client Characteristic Configuration Descriptor (CCCD). */
    val CCCD_UUID: UUID = UUID.fromString("00002902-0000-1000-8000-00805f9b34fb")

    /** Development / experimental manufacturer ID for Scan Response payload. */
    const val MANUFACTURER_ID = 0xFFFF

    const val ADVERT_VERSION: Byte = 1
    const val ADVERT_PAYLOAD_BYTES = 8
    const val EPHEMERAL_NODE_ID_BYTES = 6

    const val DEFAULT_ATT_MTU = 23
    const val TARGET_ATT_MTU = 517
    const val ATT_HEADER_OVERHEAD = 3
    const val MIN_CHUNK_PAYLOAD_BYTES = 14
    const val MAX_FRAME_BYTES = 32 * 1024

    const val STALE_PEER_TIMEOUT_MS = 45_000L
    const val STALE_PRUNE_INTERVAL_MS = 10_000L
    const val FRAME_REASSEMBLY_TIMEOUT_MS = 10_000L
    const val GATT_OP_TIMEOUT_MS = 8_000L
    const val NODE_ID_ROTATE_INTERVAL_MS = 3_600_000L
    const val SEEN_RETENTION_SEC = 72L * 3600L

    const val NOTIFICATION_CHANNEL_ID = "mrgram_mesh"
    const val NOTIFICATION_ID = 1001
}
