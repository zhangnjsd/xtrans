package org.xtrans.core

import android.annotation.SuppressLint
import android.bluetooth.*
import android.bluetooth.le.AdvertiseCallback
import android.bluetooth.le.AdvertiseData
import android.bluetooth.le.AdvertiseSettings
import android.content.Context
import android.os.ParcelUuid
import uniffi.xtrans.MobileException
import uniffi.xtrans.PlatformGattServer
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

@SuppressLint("MissingPermission")
class AndroidPlatformGattServer(private val context: Context) : PlatformGattServer {
    private val manager = context.getSystemService(BluetoothManager::class.java)
    private var server: BluetoothGattServer? = null
    private var info = ByteArray(0)
    private var mtu = 23
    private val devices = ConcurrentHashMap<String, BluetoothDevice>()
    private val reassembly = ConcurrentHashMap<String, BleFragments.Reassembler>()
    var onFrame: (String, ByteArray) -> Unit = { _, _ -> }

    private val callback = object : BluetoothGattServerCallback() {
        override fun onConnectionStateChange(device: BluetoothDevice, status: Int, newState: Int) {
            if (newState == BluetoothProfile.STATE_CONNECTED) devices[device.address] = device
            else {
                devices.remove(device.address)
                reassembly.remove(device.address)
            }
        }

        override fun onMtuChanged(device: BluetoothDevice, newMtu: Int) { mtu = newMtu.coerceIn(23, 517) }

        override fun onCharacteristicReadRequest(device: BluetoothDevice, requestId: Int, offset: Int, characteristic: BluetoothGattCharacteristic) {
            if (characteristic.uuid != INFO || offset > info.size) {
                server?.sendResponse(device, requestId, BluetoothGatt.GATT_FAILURE, 0, null)
                return
            }
            server?.sendResponse(device, requestId, BluetoothGatt.GATT_SUCCESS, offset, info.copyOfRange(offset, info.size))
        }

        override fun onCharacteristicWriteRequest(device: BluetoothDevice, requestId: Int, characteristic: BluetoothGattCharacteristic, preparedWrite: Boolean, responseNeeded: Boolean, offset: Int, value: ByteArray) {
            if (characteristic.uuid == CTRL) {
                runCatching { onFrame(device.address, value) }
            } else if (characteristic.uuid == DATA) {
                runCatching { reassembly.getOrPut(device.address) { BleFragments.Reassembler() }.push(value) }
                    .onSuccess { frame -> if (frame != null) onFrame(device.address, frame) }
                    .onFailure { reassembly.remove(device.address) }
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

    override fun send(peerId: String, frame: ByteArray) {
        val device = devices[peerId] ?: throw MobileException.InvalidInput("unknown Bluetooth peer")
        val gatt = server ?: throw MobileException.Io("GATT server is not running")
        BleFragments.pack(frame, mtu).forEach { fragment ->
            val characteristic = gatt.getService(SERVICE).getCharacteristic(DATA)
            characteristic.value = fragment
            if (!gatt.notifyCharacteristicChanged(device, characteristic, false)) throw MobileException.Io("GATT notification queue is full")
        }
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
        reassembly.clear()
    }

    fun close() = stop()
    private val advertiseCallback = object : AdvertiseCallback() {}

    companion object {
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
