// seca_rfcomm_bridge: opens the paired seca CT331's Bluetooth SPP (RFCOMM) channel with IOBluetooth
// and relays raw bytes: stdin -> seca, seca -> stdout. Status lines go to stderr; "open" means the
// channel is ready. Exits when stdin closes or the channel closes. It never interprets the bytes.
//
//   seca_rfcomm_bridge [name-fragment]     (default fragment: "seca")
import Foundation
import IOBluetooth

func log(_ text: String) {
    FileHandle.standardError.write((text + "\n").data(using: .utf8)!)
}

final class Bridge: NSObject, IOBluetoothRFCOMMChannelDelegate {
    var channel: IOBluetoothRFCOMMChannel?

    func rfcommChannelData(_ rfcommChannel: IOBluetoothRFCOMMChannel!,
                           data dataPointer: UnsafeMutableRawPointer!, length dataLength: Int) {
        FileHandle.standardOutput.write(Data(bytes: dataPointer, count: dataLength))
    }

    func rfcommChannelClosed(_ rfcommChannel: IOBluetoothRFCOMMChannel!) {
        log("closed")
        exit(3)
    }

    func write(_ data: Data) {
        guard let channel = channel else { return }
        let mtu = max(1, Int(channel.getMTU()))
        var offset = 0
        while offset < data.count {
            let end = min(offset + mtu, data.count)
            var chunk = data.subdata(in: offset..<end)
            let status = chunk.withUnsafeMutableBytes { buffer -> IOReturn in
                channel.writeSync(buffer.baseAddress, length: UInt16(buffer.count))
            }
            if status != kIOReturnSuccess {
                log("write failed: \(status)")
                exit(4)
            }
            offset = end
        }
    }
}

let fragment = (CommandLine.arguments.count > 1 ? CommandLine.arguments[1] : "seca").lowercased()
let paired = (IOBluetoothDevice.pairedDevices() as? [IOBluetoothDevice]) ?? []
guard let device = paired.first(where: { ($0.name ?? "").lowercased().contains(fragment) }) else {
    log("no paired Bluetooth device whose name contains \"\(fragment)\"")
    exit(2)
}
log("device: \(device.name ?? "?")")

if !device.isConnected() {
    let status = device.openConnection()
    if status != kIOReturnSuccess {
        log("baseband connection failed: \(status) (switched off, out of range or connected elsewhere?)")
        exit(5)
    }
}
log("baseband connected")

let spp = IOBluetoothSDPUUID(uuid16: 0x1101)
var channelID: BluetoothRFCOMMChannelID = 0
var record = device.getServiceRecord(for: spp)
if record == nil {
    _ = device.performSDPQuery(nil)
    let deadline = Date().addingTimeInterval(8)
    while record == nil && Date() < deadline {
        RunLoop.current.run(until: Date().addingTimeInterval(0.2))
        record = device.getServiceRecord(for: spp)
    }
}
if let record = record, record.getRFCOMMChannelID(&channelID) == kIOReturnSuccess {
    log("SPP channel \(channelID)")
} else {
    channelID = 1
    log("no SPP service record; trying channel 1")
}

let bridge = Bridge()
var channel: IOBluetoothRFCOMMChannel?
let status = device.openRFCOMMChannelSync(&channel, withChannelID: channelID, delegate: bridge)
guard status == kIOReturnSuccess, let open = channel else {
    log("RFCOMM open failed: \(status)")
    exit(6)
}
bridge.channel = open
log("open")

// stdin -> seca on a background thread; writes happen on the main run loop.
Thread.detachNewThread {
    let input = FileHandle.standardInput
    while true {
        let data = input.availableData
        if data.isEmpty {
            DispatchQueue.main.async {
                open.close()
                device.closeConnection()
                exit(0)
            }
            return
        }
        DispatchQueue.main.async { bridge.write(data) }
    }
}
RunLoop.main.run()
