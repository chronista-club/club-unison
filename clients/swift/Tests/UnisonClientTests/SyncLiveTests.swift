import Foundation
import Testing
@testable import UnisonClient

// live: Swift `UnisonSync` Slave ↔ Rust `unison::sync::SyncServer` を実 QUIC
// (NWProtocolQUIC ↔ quinn) で往復させ、 wire 互換を確かめる。
//
//   1) cargo build -p club-unison --example sync_probe_server
//   2) UNISON_SYNC_LIVE=1 \
//      UNISON_SYNC_PROBE_BIN=$PWD/target/debug/examples/sync_probe_server \
//      swift test --filter SyncLive
//
// server は自分で子 process として立てる (port 17911、 `UNISON_SYNC_PORT` で変更可)。
// server の正本は life 7 で `greeting` (JSON) と `blob` (生 byte 列) を持つ
// (= `crates/unison-protocol/examples/sync_probe_server.rs`)。 1 回目の SIGINT で正本だけを
// 閉じ (= 接続は残したまま feed が閉じる)、 2 回目で server を止める。

private struct Greeting: Codable, Equatable, Sendable {
    let text: String
}

/// server を子 process で立て、 stdout の `READY` を待つ。
private func startSyncServer(port: UInt16) async throws -> Process {
    guard let bin = ProcessInfo.processInfo.environment["UNISON_SYNC_PROBE_BIN"] else {
        throw UnisonError.transport("UNISON_SYNC_PROBE_BIN が未設定")
    }
    let server = Process()
    server.executableURL = URL(fileURLWithPath: bin)
    server.arguments = ["[::1]:\(port)"]
    let out = Pipe()
    server.standardOutput = out
    server.standardError = FileHandle.nullDevice
    try server.run()
    let ready = try await finishes(within: 10) {
        for try await line in out.fileHandleForReading.bytes.lines where line.hasPrefix("READY") {
            return true
        }
        return false
    }
    guard ready else {
        server.terminate()
        throw UnisonError.transport("server が起動しない: \(bin)")
    }
    return server
}

/// JSON バイト列を、 key 順や空白によらず比べる。
private func sameJSON(_ a: Data?, _ b: String) -> Bool {
    guard let a else { return false }
    let lhs = try? JSONSerialization.jsonObject(with: a, options: .fragmentsAllowed) as? NSObject
    let rhs = try? JSONSerialization.jsonObject(with: Data(b.utf8), options: .fragmentsAllowed) as? NSObject
    return lhs != nil && lhs == rhs
}

/// `slave` に `slot` が `rev` 以上で届くまで changed() を読む。
private func awaitSlot(_ slave: Slave, _ slot: String, rev: UInt64) async throws -> SlotState {
    try await finishes(within: 5) {
        while true {
            if let state = await slave.get(slot), state.rev >= rev { return state }
            guard await slave.changed() != nil else { throw SyncError.closed }
        }
    }
}

@Suite(.serialized)
struct SyncLiveTests {
    private static var enabled: Bool {
        ProcessInfo.processInfo.environment["UNISON_SYNC_LIVE"] == "1"
    }

    private static var port: UInt16 {
        UInt16(ProcessInfo.processInfo.environment["UNISON_SYNC_PORT"] ?? "") ?? 17911
    }

    /// 標準の join (protobuf) と、 手で組んだ join (JSON の Join 応答 + attach、 = club-field 型)
    /// の 2 人が同じ正本に入り、 互いの Set が feed で届く。 最後に server を止めると、
    /// 2 人とも閉じる。
    @Test(.enabled(if: SyncLiveTests.enabled))
    func twoSlavesSyncThroughRustOrigin() async throws {
        let server = try await startSyncServer(port: Self.port)
        defer { if server.isRunning { server.terminate() } }

        // A: 標準の join (JoinRequestProto → JoinReplyProto)。
        let connA = try await UnisonClient.connect(to: .localDaemon(port: Self.port), trust: .skipVerify)
        let identity = try await connA.serverIdentity()
        #expect(identity.name == "unison-sync")
        let a = try await ConnectedSlave.join(connection: connA)
        #expect(await a.slave.life == 7)
        #expect(try await a.slave.get("greeting")?.decodeJSON(Greeting.self) == Greeting(text: "hello"))
        // protobuf の道では、 生 byte 列はそのまま届く。
        #expect(await a.slave.get("blob") == SlotState(rev: 1, payload: Data([0x00, 0x01, 0x02, 0xff])))

        // B: 手で入る (FeedAcceptor → 名前で開いた control → JSON の Join → attach)。
        // payload が JSON object なので、 Rust は JSON で応える (= club-field と同じ応答の形)。
        let connB = try await UnisonClient.connect(to: .localDaemon(port: Self.port), trust: .skipVerify)
        let acceptor = await FeedAcceptor.register(on: connB, channel: UnisonSync.feedChannel)
        let control = try await connB.openRawChannel(UnisonSync.controlChannel)
        let joinReply = try await control.requestRaw(method: "Join", payload: Data("{}".utf8))
        #expect(joinReply.first == UInt8(ascii: "{"))
        let snapshot = try Snapshot(jsonData: joinReply)
        #expect(snapshot.life == 7)
        #expect(sameJSON(snapshot.slots["greeting"]?.payload, #"{"text":"hello"}"#))
        let b = ConnectedSlave.attach(
            snapshot: snapshot, controlChannel: control, feedStream: try await acceptor.wait())

        // B の Set (protobuf) → 確定は B の手元へ即合流、 A には feed で届く。
        let confirmed = try await b.slave.setJSON("greeting", Greeting(text: "from-b"))
        #expect(confirmed.life == 7 && confirmed.rev == 2)
        #expect(await b.slave.get("greeting")?.rev == 2)
        let seenByA = try await awaitSlot(a.slave, "greeting", rev: 2)
        #expect(seenByA.payload == confirmed.payload)

        // A の Set → B に feed で届く。
        let fromA = try await a.slave.setBytes("blob", Data([0xde, 0xad]))
        #expect(fromA.rev == 2)
        #expect(try await awaitSlot(b.slave, "blob", rev: 2).payload == Data([0xde, 0xad]))

        // JSON の Set request → Rust は JSON の SetReply で応える (= club-field の応答の形)。
        let jsonReply = try await control.requestRaw(
            method: "Set", payload: Data(#"{"slot":"j","value":{"k":1}}"#.utf8))
        #expect(jsonReply.first == UInt8(ascii: "{"))
        let jsonConfirmed = try SyncWire.decodeSetReply(jsonReply)
        #expect(jsonConfirmed.slot == "j" && jsonConfirmed.rev == 1)
        #expect(sameJSON(jsonConfirmed.payload, #"{"k":1}"#))
        #expect(sameJSON(try await awaitSlot(a.slave, "j", rev: 1).payload, #"{"k":1}"#))

        // 空の要素名を Rust 側で断らせる (protobuf の断り)。
        await #expect(throws: SyncError.refused("bad_request")) {
            _ = try SyncWire.decodeSetReply(try await control.requestRaw(
                method: "Set", payload: try SyncWire.encodeSetRequest(slot: "", payload: Data())))
        }

        // 正本だけを止める (接続は残る) → 配り手が feed を閉じ、 2 人とも閉じる
        // (待っている changed は残りを返したあと nil、 以降の Set は closed)。
        server.interrupt()
        let endA = try await finishes(within: 5) {
            while await a.slave.changed() != nil {}
            return await a.slave.isClosed
        }
        let endB = try await finishes(within: 5) {
            while await b.slave.changed() != nil {}
            return await b.slave.isClosed
        }
        #expect(endA && endB)
        await #expect(throws: SyncError.closed) {
            _ = try await a.slave.setBytes("blob", Data())
        }

        await a.leave()
        await b.leave()
        await connA.disconnect()
        await connB.disconnect()
        server.interrupt()
        server.waitUntilExit()
    }
}
