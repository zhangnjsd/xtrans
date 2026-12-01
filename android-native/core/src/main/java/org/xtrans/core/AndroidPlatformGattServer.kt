package org.xtrans.core

import android.annotation.SuppressLint
import android.bluetooth.*
import android.bluetooth.le.AdvertiseCallback
import android.bluetooth.le.AdvertiseData
import android.bluetooth.le.AdvertiseSettings
import android.content.Context
import android.os.ParcelUuid
import android.util.Log
import uniffi.xtrans.MobileException
import uniffi.xtrans.PlatformGattServer
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

@SuppressLint("MissingPermission")
class AndroidPlatformGattServer(private val context: Context) : PlatformGattServer {
    private val manager = context.getSystemService(BluetoothManager::class.java)
    private var server: BluetoothGattServer? = null
    private var info = ByteArray(0)
    private val devices = ConcurrentHashMap<String, BluetoothDevice>()
    private val mtus = ConcurrentHashMap<String, Int>()
    /** One GATT write: the central's address, the channel (0 CTRL, 1 DATA, 2 CREDIT), the bytes, and the ATT MTU. */
    var onPacket: (String, Int, ByteArray, Int) -> Unit = { _, _, _, _ -> }
    var onDisconnect: (String) -> Unit = { _ -> }

    private val callback = object : BluetoothGattServerCallback() {
        override fun onConnectionStateChange(device: BluetoothDevice, status: Int, newState: Int) {
            Log.d(TAG, "connection ${device.address} status=$status state=$newState")
            if (newState == BluetoothProfile.STATE_CONNECTED) {
                devices[device.address] = device
                mtus[device.address] = 23
            } else if (devices.remove(device.address) != null) {
                mtus.remove(device.address)
                onDisconnect(device.address)
            }
        }

        override fun onMtuChanged(device: BluetoothDevice, newMtu: Int) {
            mtus[device.address] = newMtu.coerceIn(23, 517)
            Log.d(TAG, "mtu changed ${device.address} -> $newMtu")
        }

        override fun onCharacteristicReadRequest(device: BluetoothDevice, requestId: Int, offset: Int, characteristic: BluetoothGattCharacteristic) {
            if (characteristic.uuid != INFO || offset > info.size) {
                server?.sendResponse(device, requestId, BluetoothGatt.GATT_FAILURE, 0, null)
                return
            }
            server?.sendResponse(device, requestId, BluetoothGatt.GATT_SUCCESS, offset, info.copyOfRange(offset, info.size))
        }

        override fun onCharacteristicWriteRequest(device: BluetoothDevice, requestId: Int, characteristic: BluetoothGattCharacteristic, preparedWrite: Boolean, responseNeeded: Boolean, offset: Int, value: ByteArray) {
            // Fragments are handed to Rust untouched; reassembly happens there.
            val channel = when (characteristic.uuid) {
                CTRL -> 0
                DATA -> 1
                CREDIT -> 2
                else -> null
            }
            if (channel != null) {
                val mtu = mtus[device.address] ?: 23
                runCatching { onPacket(device.address, channel, value, mtu) }
            }
            if (responseNeeded) server?.sendResponse(device, requestId, BluetoothGatt.GATT_SUCCESS, offset, null)
        }

        override fun onDescriptorWriteRequest(device: BluetoothDevice, requestId: Int, descriptor: BluetoothGattDescriptor, preparedWrite: Boolean, responseNeeded: Boolean, offset: Int, value: ByteArray) {
            if (responseNeeded) server?.sendResponse(device, requestId, BluetoothGatt.GATT_SUCCESS, 0, null)
        }
    }

    override fun start(infoCbor: ByteArray) {
        if (server != null) throw MobileException.Busy()
        info = infoCbor
        val gatt = manager.openGattServer(context, callback)
        val service = BluetoothGattService(SERVICE, BluetoothGattService.SERVICE_TYPE_PRIMARY)
        service.addCharacteristic(BluetoothGattCharacteristic(INFO, BluetoothGattCharacteristic.PROPERTY_READ, BluetoothGattCharacteristic.PERMISSION_READ))
        service.addCharacteristic(characteristic(CTRL, BluetoothGattCharacteristic.PROPERTY_WRITE or BluetoothGattCharacteristic.PROPERTY_NOTIFY))
        service.addCharacteristic(characteristic(DATA, BluetoothGattCharacteristic.PROPERTY_WRITE_NO_RESPONSE or BluetoothGattCharacteristic.PROPERTY_NOTIFY))
        service.addCharacteristic(characteristic(CREDIT, BluetoothGattCharacteristic.PROPERTY_WRITE_NO_RESPONSE or BluetoothGattCharacteristic.PROPERTY_NOTIFY))
        if (!gatt.addService(service)) {
            gatt.close()
            throw MobileException.Io("could not register xtrans GATT service")
        }
        server = gatt
        val settings = AdvertiseSettings.Builder().setAdvertiseMode(AdvertiseSettings.ADVERTISE_MODE_BALANCED).setConnectable(true).build()
        val data = AdvertiseData.Builder().addServiceUuid(ParcelUuid(SERVICE)).setIncludeDeviceName(false).build()
        manager.adapter.bluetoothLeAdvertiser?.startAdvertising(settings, data, advertiseCallback)
    }

    override fun sendFragment(peerId: String, ctrl: Boolean, fragment: ByteArray) {
        val device = devices[peerId] ?: throw MobileException.InvalidInput("unknown Bluetooth peer")
        val gatt = server ?: throw MobileException.Io("GATT server is not running")
        val characteristic = gatt.getService(SERVICE).getCharacteristic(if (ctrl) CTRL else DATA)
            ?: throw MobileException.Io("xtrans GATT service is missing")
        characteristic.value = fragment
        // Android rejects a notification above ATT_MTU - 3; the fragmenter on the Rust
        // side is sized from the same value, so a mismatch is a bug to expose, not absorb.
        val mtu = mtus[peerId] ?: 23
        if (fragment.size > mtu - 3) throw MobileException.Io("fragment ${fragment.size} bytes exceeds MTU $mtu")
        if (!gatt.notifyCharacteristicChanged(device, characteristic, false)) throw MobileException.Io("GATT notification queue is full")
    }

    override fun disconnect(peerId: String) {
        val device = devices[peerId] ?: return
        server?.cancelConnection(device)
    }

    override fun notifyCredit(peerId: String, credits: UShort) {
        val device = devices[peerId] ?: return
        val characteristic = server?.getService(SERVICE)?.getCharacteristic(CREDIT) ?: return
        characteristic.value = byteArrayOf((credits.toInt() shr 8).toByte(), credits.toByte())
        server?.notifyCharacteristicChanged(device, characteristic, false)
    }

    override fun stop() {
        runCatching { manager.adapter.bluetoothLeAdvertiser?.stopAdvertising(advertiseCallback) }
        server?.close()
        server = null
        devices.clear()
        mtus.clear()
    }

    fun close() = stop()
    private val advertiseCallback = object : AdvertiseCallback() {
        override fun onStartFailure(errorCode: Int) {
            Log.w(TAG, "advertising failed: $errorCode")
        }

        override fun onStartSuccess(settingsInEffect: AdvertiseSettings?) {
            Log.i(TAG, "advertising started")
        }
    }

    companion object {
        private const val TAG = "XtransGatt"
        private fun uuid(suffix: String) = UUID.fromString("8f1e$suffix-3f8a-4b2c-9d31-6c5e7b0a1d11")
        val SERVICE = uuid("0001")
        val CTRL = uuid("0002")
        val DATA = uuid("0003")
        val INFO = uuid("0004")
        val CREDIT = uuid("0005")
        val CCCD: UUID = UUID.fromString("00002902-0000-1000-8000-00805f9b34fb")
        private fun characteristic(uuid: UUID, properties: Int) = BluetoothGattCharacteristic(uuid, properties, BluetoothGattCharacteristic.PERMISSION_WRITE).apply {
            addDescriptor(BluetoothGattDescriptor(CCCD, BluetoothGattDescriptor.PERMISSION_READ or BluetoothGattDescriptor.PERMISSION_WRITE))
        }
    }
}
