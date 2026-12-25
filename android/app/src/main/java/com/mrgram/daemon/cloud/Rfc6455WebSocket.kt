package com.mrgram.daemon.cloud

import java.io.BufferedInputStream
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.EOFException
import java.io.OutputStream
import java.net.InetSocketAddress
import java.net.Socket
import java.net.URI
import java.security.MessageDigest
import java.security.SecureRandom
import java.util.Base64
import javax.net.ssl.SSLSocketFactory

/**
 * Pure-Kotlin RFC 6455 WebSocket client (supports both ws:// and wss://) with zero external dependencies.
 */
class Rfc6455WebSocket(
    private val url: String,
    private val onTextMessage: (String) -> Unit,
    private val onClosed: (String) -> Unit,
    private val connectTimeoutMs: Int = 10_000,
) {
    private val random = SecureRandom()
    private val writeLock = Any()
    @Volatile private var socket: Socket? = null
    @Volatile private var outStream: OutputStream? = null
    @Volatile private var closed = false
    private var readerThread: Thread? = null

    fun connectAsync() {
        val t = Thread({
            try {
                openAndReadLoop()
            } catch (e: Exception) {
                if (!closed) {
                    close("Read/connect error: ${e.message}")
                }
            }
        }, "MrGram-WS")
        t.isDaemon = true
        readerThread = t
        t.start()
    }

    fun sendText(text: String): Boolean {
        if (closed || outStream == null) return false
        return sendFrame(OPCODE_TEXT, text.toByteArray(Charsets.UTF_8))
    }

    fun sendPing(): Boolean {
        if (closed || outStream == null) return false
        return sendFrame(OPCODE_PING, ByteArray(0))
    }

    fun close(reason: String = "Closed") {
        val alreadyClosed: Boolean
        synchronized(writeLock) {
            alreadyClosed = closed
            closed = true
            runCatching { outStream?.let { writeMaskedFrame(it, OPCODE_CLOSE, ByteArray(0)) } }
            runCatching { socket?.close() }
            outStream = null
            socket = null
        }
        if (!alreadyClosed) {
            onClosed(reason)
        }
    }

    private fun openAndReadLoop() {
        val uri = URI(url)
        val isTls = uri.scheme.equals("wss", ignoreCase = true)
        val host = uri.host ?: error("Missing WebSocket host")
        val port = if (uri.port > 0) uri.port else if (isTls) 443 else 80
        val path = buildString {
            append(uri.rawPath?.takeIf { it.isNotEmpty() } ?: "/")
            if (!uri.rawQuery.isNullOrEmpty()) append("?${uri.rawQuery}")
        }

        val rawSocket = Socket()
        rawSocket.connect(InetSocketAddress(host, port), connectTimeoutMs)
        val sock: Socket = if (isTls) {
            val sslFactory = SSLSocketFactory.getDefault() as SSLSocketFactory
            val sslSock = sslFactory.createSocket(rawSocket, host, port, true) as javax.net.ssl.SSLSocket
            sslSock.sslParameters = httpsVerificationParams(sslSock.sslParameters)
            sslSock.startHandshake()
            sslSock
        } else {
            rawSocket
        }
        sock.soTimeout = 0
        socket = sock

        val input = BufferedInputStream(sock.getInputStream())
        val out = sock.getOutputStream()
        outStream = out

        val keyBytes = ByteArray(16).also { random.nextBytes(it) }
        val wsKey = Base64.getEncoder().encodeToString(keyBytes)
        val hostHeader = if ((isTls && port == 443) || (!isTls && port == 80)) host else "$host:$port"
        val handshake = buildString {
            append("GET $path HTTP/1.1\r\n")
            append("Host: $hostHeader\r\n")
            append("Upgrade: websocket\r\n")
            append("Connection: Upgrade\r\n")
            append("Sec-WebSocket-Key: $wsKey\r\n")
            append("Sec-WebSocket-Version: 13\r\n")
            append("\r\n")
        }
        out.write(handshake.toByteArray(Charsets.US_ASCII))
        out.flush()

        val responseHeader = readHttpHeader(input)
        val lines = responseHeader.split("\r\n")
        val statusLine = lines.firstOrNull().orEmpty()
        require(HTTP_101_REGEX.containsMatchIn(statusLine)) {
            "Expected HTTP 101 Switching Protocols, got: $statusLine"
        }

        val acceptLine = lines.firstOrNull { it.startsWith("Sec-WebSocket-Accept:", ignoreCase = true) }
        val expectedAccept = computeAcceptKey(wsKey)
        val actualAccept = acceptLine?.substringAfter(":")?.trim()
        require(actualAccept == expectedAccept) { "Invalid Sec-WebSocket-Accept header" }

        val dataIn = DataInputStream(input)
        var textAccumulator: ByteArrayOutputStream? = null

        while (!closed) {
            val b0: Int
            try {
                b0 = dataIn.readUnsignedByte()
            } catch (_: EOFException) {
                break
            }
            val b1 = dataIn.readUnsignedByte()
            val fin = (b0 and 0x80) != 0
            val opcode = b0 and 0x0F
            val masked = (b1 and 0x80) != 0
            var len = (b1 and 0x7F).toLong()
            if (len == 126L) {
                len = dataIn.readUnsignedShort().toLong()
            } else if (len == 127L) {
                len = dataIn.readLong()
            }
            require(len in 0..MAX_FRAME_BYTES) { "WebSocket frame exceeds limit: $len" }

            val maskKey = if (masked) ByteArray(4).also { dataIn.readFully(it) } else null
            val payload = ByteArray(len.toInt())
            if (payload.isNotEmpty()) {
                dataIn.readFully(payload)
                if (maskKey != null) {
                    for (i in payload.indices) {
                        payload[i] = (payload[i].toInt() xor maskKey[i % 4].toInt()).toByte()
                    }
                }
            }

            when (opcode) {
                OPCODE_CLOSE -> {
                    close("Remote closed WebSocket")
                    return
                }
                OPCODE_PING -> sendFrame(OPCODE_PONG, payload)
                OPCODE_PONG -> Unit
                OPCODE_TEXT, OPCODE_BINARY -> {
                    if (fin) {
                        onTextMessage(String(payload, Charsets.UTF_8))
                    } else {
                        textAccumulator = ByteArrayOutputStream().apply { write(payload) }
                    }
                }
                OPCODE_CONT -> {
                    textAccumulator?.write(payload)
                    if (fin) {
                        val full = textAccumulator?.toByteArray() ?: ByteArray(0)
                        textAccumulator = null
                        onTextMessage(String(full, Charsets.UTF_8))
                    }
                }
            }
        }
        close("Stream ended")
    }

    private fun sendFrame(opcode: Int, payload: ByteArray): Boolean = synchronized(writeLock) {
        val out = outStream ?: return false
        if (closed) return false
        return runCatching {
            writeMaskedFrame(out, opcode, payload)
            true
        }.getOrElse {
            close("Write failed: ${it.message}")
            false
        }
    }

    private fun writeMaskedFrame(out: OutputStream, opcode: Int, payload: ByteArray) {
        val frame = ByteArrayOutputStream(16 + payload.size)
        frame.write(0x80 or (opcode and 0x0F))
        val len = payload.size
        when {
            len <= 125 -> frame.write(0x80 or len)
            len <= 0xFFFF -> {
                frame.write(0x80 or 126)
                frame.write((len ushr 8) and 0xFF)
                frame.write(len and 0xFF)
            }
            else -> {
                frame.write(0x80 or 127)
                val lenLong = len.toLong()
                for (shift in intArrayOf(56, 48, 40, 32, 24, 16, 8, 0)) {
                    frame.write(((lenLong ushr shift) and 0xFFL).toInt())
                }
            }
        }
        val mask = ByteArray(4).also { random.nextBytes(it) }
        frame.write(mask)
        for (i in payload.indices) {
            frame.write((payload[i].toInt() xor mask[i % 4].toInt()) and 0xFF)
        }
        out.write(frame.toByteArray())
        out.flush()
    }

    private fun readHttpHeader(input: BufferedInputStream): String {
        val buf = ByteArrayOutputStream()
        var state = 0
        while (buf.size() < 8192) {
            val b = input.read()
            if (b < 0) throw EOFException("Unexpected EOF during WS handshake")
            buf.write(b)
            state = when {
                state == 0 && b == '\r'.code -> 1
                state == 1 && b == '\n'.code -> 2
                state == 2 && b == '\r'.code -> 3
                state == 3 && b == '\n'.code -> 4
                b == '\r'.code -> 1
                else -> 0
            }
            if (state == 4) break
        }
        return String(buf.toByteArray(), Charsets.US_ASCII)
    }

    companion object {
        private const val OPCODE_CONT = 0x0
        private const val OPCODE_TEXT = 0x1
        private const val OPCODE_BINARY = 0x2
        private const val OPCODE_CLOSE = 0x8
        private const val OPCODE_PING = 0x9
        private const val OPCODE_PONG = 0xA
        private const val MAX_FRAME_BYTES = 256L * 1024L
        private const val WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
        val HTTP_101_REGEX = Regex("^HTTP/1\\.\\d\\s+101\\b")

        fun httpsVerificationParams(base: javax.net.ssl.SSLParameters): javax.net.ssl.SSLParameters =
            base.apply { endpointIdentificationAlgorithm = "HTTPS" }

        fun computeAcceptKey(secWebSocketKey: String): String {
            val sha1 = MessageDigest.getInstance("SHA-1")
                .digest((secWebSocketKey + WS_GUID).toByteArray(Charsets.US_ASCII))
            return Base64.getEncoder().encodeToString(sha1)
        }
    }
}
