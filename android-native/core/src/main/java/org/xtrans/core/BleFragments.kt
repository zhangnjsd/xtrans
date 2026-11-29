package org.xtrans.core

internal object BleFragments {
    fun pack(frame: ByteArray, mtu: Int): List<ByteArray> {
        require(mtu >= 6) { "ATT MTU must leave fragment payload" }
        val size = mtu - 5
        require((frame.size + size - 1) / size <= 16384) { "too many fragments" }
        return frame.toList().chunked(size).mapIndexed { index, chunk ->
            val count = (frame.size + size - 1) / size
            var flags = index
            if (index == 0) flags = flags or 0x8000
            if (index == count - 1) flags = flags or 0x4000
            byteArrayOf((flags shr 8).toByte(), flags.toByte()) + chunk.toByteArray()
        }
    }

    class Reassembler {
        private var bytes: ByteArray? = null
        private var expectedSequence = 0
        fun push(fragment: ByteArray): ByteArray? {
            require(fragment.size >= 2) { "missing BLE fragment header" }
            val flags = ((fragment[0].toInt() and 255) shl 8) or (fragment[1].toInt() and 255)
            if (flags and 0x8000 != 0) {
                bytes = ByteArray(0)
                expectedSequence = 0
            }
            require(flags and 0x3fff == expectedSequence) { "out-of-order BLE fragment" }
            val combined = (bytes ?: throw IllegalArgumentException("first flag missing")) + fragment.copyOfRange(2, fragment.size)
            expectedSequence++
            if (flags and 0x4000 != 0) {
                bytes = null
                return combined
            }
            bytes = combined
            return null
        }
    }
}
