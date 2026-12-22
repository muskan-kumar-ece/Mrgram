package com.mrgram.daemon.ble

import kotlinx.coroutines.test.runTest
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class BleFramingTest {

    @Test
    fun `BleAdvertPayload encodes and decodes 8 bytes cleanly`() {
        val nodeId = byteArrayOf(0x11, 0x22, 0x33, 0x44, 0x55, 0x66)
        val payload = BleAdvertPayload(ephemeralNodeId = nodeId, isBridge = true, bridgeHopCount = 5)
        val encoded = payload.encode()
        assertEquals(8, encoded.size)
        val decoded = BleAdvertPayload.decode(encoded)
        assertEquals(payload, decoded)
        assertTrue(decoded!!.isBridge)
        assertEquals(5, decoded.bridgeHopCount)

        // Reject wrong length & unknown version
        assertNull(BleAdvertPayload.decode(byteArrayOf(1, 2, 3)))
        val badVersion = encoded.copyOf().also { it[0] = 99 }
        assertNull(BleAdvertPayload.decode(badVersion))
    }

    @Test
    fun `GattFrameCodec round-trips payloads across MTU 23, 185, and 512 including 20KB at MTU 23`() {
        val large20Kb = ByteArray(20 * 1024) { (it * 31 and 0xFF).toByte() }
        for (mtu in listOf(23, 185, 512)) {
            val reassembler = GattFrameReassembler()
            val chunks = GattFrameCodec.split(large20Kb, attMtu = mtu, frameId = mtu and 0xFF)
            if (mtu == 23) {
                assertTrue("20KB at MTU 23 should exceed 255 chunks", chunks.size > 255)
            }
            var result: ByteArray? = null
            for (c in chunks) {
                assertTrue("Chunk exceeds ATT usable value", c.size <= mtu - 3)
                val out = reassembler.onChunk("peerA", c, nowMs = 1000L)
                if (out != null) result = out
            }
            assertNotNull("Expected reassembled payload for MTU $mtu", result)
            assertArrayEquals(large20Kb, result)
            assertEquals(0, reassembler.activeFrameCount())
        }
    }

    @Test
    fun `GattFrameReassembler handles out-of-order chunks, duplicates, and 10s timeout`() {
        val data = ByteArray(200) { it.toByte() }
        val chunks = GattFrameCodec.split(data, attMtu = 23, frameId = 7)
        val reassembler = GattFrameReassembler(timeoutMs = 10_000L)

        // Feed reversed order + duplicate of chunk 0
        assertNull(reassembler.onChunk("p1", chunks[0], nowMs = 0L))
        assertNull(reassembler.onChunk("p1", chunks[0], nowMs = 500L)) // duplicate ignored
        var assembled: ByteArray? = null
        for (i in chunks.lastIndex downTo 1) {
            val out = reassembler.onChunk("p1", chunks[i], nowMs = 1000L)
            if (out != null) assembled = out
        }
        assertArrayEquals(data, assembled)

        // Incomplete frame evicted after >10s
        assertNull(reassembler.onChunk("p2", chunks[0], nowMs = 1000L))
        assertEquals(1, reassembler.activeFrameCount())
        reassembler.evictExpired(nowMs = 11_001L)
        assertEquals(0, reassembler.activeFrameCount())
    }

    @Test
    fun `ChunkedGattSender stops cleanly on simulated mid-transfer write failure`() = runTest {
        val data = ByteArray(120) { it.toByte() }
        var attempts = 0
        val ok = ChunkedGattSender.sendAll(data, attMtu = 23) {
            attempts++
            attempts < 4
        }
        assertFalse(ok)
        assertEquals(4, attempts)
    }

    @Test
    fun `PeerRegistry sorts by RSSI, prunes after 45s, and rotates ephemeral node ID`() {
        val reg = PeerRegistry(staleTimeoutMs = 45_000L, rotateIntervalMs = 3_600_000L)
        val id1 = reg.currentEphemeralNodeId(nowMs = 1_000L)
        val idSame = reg.currentEphemeralNodeId(nowMs = 2_000L)
        assertArrayEquals(id1, idSame)
        val idRotated = reg.currentEphemeralNodeId(nowMs = 3_601_000L)
        assertNotEquals(id1.toList(), idRotated.toList())

        reg.onPeerSeen("WEAK", "00:11", -88, false, 0, nowMs = 10_000L)
        reg.onPeerSeen("STRONG", "00:22", -52, true, 1, nowMs = 10_000L)
        assertEquals("STRONG", reg.peers.value.first().ephemeralNodeId)

        // At 44.9s elapsed -> both still alive
        assertEquals(0, reg.pruneStale(nowMs = 54_900L))
        assertEquals(2, reg.peers.value.size)

        // At 45.1s elapsed -> both pruned
        assertEquals(2, reg.pruneStale(nowMs = 55_100L))
        assertTrue(reg.peers.value.isEmpty())
    }

    @Test
    fun `PeerRegistry onPeerSeen returns true only for newly discovered or re-appearing peers`() {
        val reg = PeerRegistry(staleTimeoutMs = 45_000L)
        assertTrue(reg.onPeerSeen("PEER1", "AA:BB", -60, false, 0, nowMs = 1_000L))
        assertFalse(reg.onPeerSeen("PEER1", "AA:BB", -58, false, 0, nowMs = 2_000L))
        assertEquals(1, reg.pruneStale(nowMs = 48_000L))
        assertTrue(reg.onPeerSeen("PEER1", "AA:BB", -61, false, 0, nowMs = 49_000L))
    }

    @Test
    fun `GattFrameReassembler caps active partial frames at MAX_INFLIGHT_FRAMES`() {
        val data = ByteArray(100) { it.toByte() }
        val reassembler = GattFrameReassembler(maxInFlightFrames = 4)
        for (frameId in 0 until 10) {
            val chunk = GattFrameCodec.split(data, attMtu = 23, frameId = frameId)[0]
            assertNull(reassembler.onChunk("noisyPeer", chunk, nowMs = 1_000L + frameId))
        }
        assertEquals(4, reassembler.activeFrameCount())
    }

    @Test
    fun `OutboundDeliveryTracker delivers to both Charlie and Bob, caches hourly frame, and backs off`() {
        val tracker = OutboundDeliveryTracker(retryBackoffMs = 15_000L)
        val charlie = NearbyPeer("CHARLIE", "00:CC", -50, false, 0, 1_000L)
        val bob = NearbyPeer("BOB", "00:BB", -65, false, 0, 1_000L)
        val peers = listOf(charlie, bob)

        // Initially both peers eligible (Charlie closer does NOT hide Bob)
        val initial = tracker.selectPeersToAttempt("m1", peers, nowMs = 1_000L)
        assertEquals(listOf("CHARLIE", "BOB"), initial.map { it.ephemeralNodeId })

        // Attempt Charlie only -> Bob is STILL immediately eligible
        tracker.recordAttempt("m1", "CHARLIE", nowMs = 1_000L)
        val remaining = tracker.selectPeersToAttempt("m1", peers, nowMs = 1_500L)
        assertEquals(listOf("BOB"), remaining.map { it.ephemeralNodeId })

        // Attempt Bob too -> neither eligible until 15s backoff passes
        tracker.recordAttempt("m1", "BOB", nowMs = 1_500L)
        assertTrue(tracker.selectPeersToAttempt("m1", peers, nowMs = 10_000L).isEmpty())
        assertEquals(2, tracker.selectPeersToAttempt("m1", peers, nowMs = 17_000L).size)

        // Cached frame reused within same hour, invalidated next hour
        val frame = com.mrgram.daemon.OutboundFrame("m1", "p1", byteArrayOf(1, 2, 3))
        tracker.cacheFrame("m1", nowSec = 3600L, frame = frame)
        assertNotNull(tracker.getCachedFrame("m1", nowSec = 7199L))
        assertNull(tracker.getCachedFrame("m1", nowSec = 7200L))

        // markDelivered clears tracker state
        tracker.markDelivered("m1")
        assertNull(tracker.getCachedFrame("m1", nowSec = 3600L))
        assertEquals(2, tracker.selectPeersToAttempt("m1", peers, nowMs = 1_500L).size)
    }
}
