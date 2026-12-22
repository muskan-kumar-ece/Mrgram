package com.mrgram.core.protocol

enum class PacketType(val code: Int) {
    MSG(1),
    GW_BEACON(2),
    REACH_LEASE(3),
    BLOOM_REQ(4),
    BLOOM_RES(5),
    FILE_OFFER(6),
    FILE_ACCEPT(7),
    FILE_CHUNK(8),
    FILE_RESUME(9),
    ACK(10),
    SOS_FLARE(11),
    BRIDGE_DELIVER(12),
    REACH_FAILED(13);

    companion object {
        fun fromCode(code: Int): PacketType =
            entries.firstOrNull { it.code == code }
                ?: throw IllegalArgumentException("Unknown PacketType code: $code")
    }
}

enum class RouteHint(val code: Int) {
    LOCAL(0),
    GATEWAY_UP(1),
    GATEWAY_DOWN(2),
    DTN(3);

    companion object {
        fun fromCode(code: Int): RouteHint =
            entries.firstOrNull { it.code == code }
                ?: throw IllegalArgumentException("Unknown RouteHint code: $code")
    }
}

object Priority {
    const val SOS_FLARE = 0
    const val CONTROL = 1
    const val TEXT_VOICE = 2
    const val FILE_CHUNK = 3
    const val DTN_BACKGROUND = 4
}

enum class DeliveryStatus(val stage: Int) {
    QUEUED(0),
    RELAYED(1),
    AT_BRIDGE(2),
    AT_SERVER(3),
    DELIVERED(4);

    companion object {
        fun fromNameOrDefault(name: String): DeliveryStatus =
            entries.firstOrNull { it.name == name } ?: QUEUED
    }
}

enum class BridgeMode {
    OFF,
    SOS_TEXT,
    FULL;

    companion object {
        fun fromNameOrDefault(name: String): BridgeMode =
            entries.firstOrNull { it.name == name } ?: SOS_TEXT
    }
}
