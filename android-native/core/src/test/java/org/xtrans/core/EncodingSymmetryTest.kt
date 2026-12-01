package org.xtrans.core

import java.security.MessageDigest
import uniffi.xtrans.ClipSnapshot
import uniffi.xtrans.MobileException
import uniffi.xtrans.decodeClipFrame
import uniffi.xtrans.encodeClipFrame
import uniffi.xtrans.fragmentBleFrame
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Assert.fail
import org.junit.Test

// Encodes on the JVM through the UniFFI facade, decodes in Rust, and checks
// that the fields match; the Rust twin lives in crates/xtrans-mobile/src/protocol.rs.
class EncodingSymmetryTest {
    private val content = "shared clipboard".toByteArray(Charsets.UTF_8)

    private fun clip() = ClipSnapshot(content, "text/plain", 1_765_000_000_000uL)

    @Test
    fun clipFrameRoundTripsThroughRust() {
        val encoded = encodeClipFrame(clip(), 42u)
        val decoded = decodeClipFrame(encoded)
        assertArrayEquals(content, decoded.content)
        assertEquals("text/plain", decoded.mime)
        assertEquals(1_765_000_000_000uL, decoded.timestampMs)
        assertEquals(42u, decoded.req)
        assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(content), decoded.sha256)
    }

    @Test
    fun bleFragmentsReassembleIntoTheFrame() {
        val encoded = encodeClipFrame(clip(), 1u)
        // MTU 23 leaves an 18-byte payload, the minimum the protocol allows.
        val fragments = fragmentBleFrame(encoded, 23u)
        assertTrue(fragments.size > 1)
        val first = ((fragments.first()[0].toInt() and 0xFF) shl 8) or (fragments.first()[1].toInt() and 0xFF)
        val last = ((fragments.last()[0].toInt() and 0xFF) shl 8) or (fragments.last()[1].toInt() and 0xFF)
        assertEquals(0b10, first shr 14)
        assertEquals(0b01, last shr 14)
        assertArrayEquals(encoded, fragments.flatMap { it.drop(2).asIterable() }.toByteArray())
    }

    @Test
    fun corruptFrameIsRejectedByRust() {
        val encoded = encodeClipFrame(clip(), 7u)
        encoded[encoded.lastIndex] = (encoded.last().toInt() xor 0x5A).toByte()
        try {
            decodeClipFrame(encoded)
            fail("a tampered frame must not decode")
        } catch (expected: MobileException) {
            // The frame carries no checksum, so the corruption surfaces as a
            // CBOR or metadata error; either way Rust refuses it.
        }
    }
}
