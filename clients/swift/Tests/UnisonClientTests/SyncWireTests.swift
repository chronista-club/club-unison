import Foundation
import Testing
@testable import UnisonClient

// unison::sync の wire 互換。
//
// - golden: `crates/unison-protocol/tests/fixtures/wire/sync_*.hex` (Rust の実 encoder 出力)
//   と byte 一致 / 正しく decode できること。
// - JSON: club-field は `Set` / `Join` に JSON で応える (`UnisonChannel<JsonCodec>`)。
//   `unison::sync::SyncServer` は request と同じ codec で応える。 どちらも読めること。

private func fixture(_ name: String) throws -> Data {
    let url = try #require(
        Bundle.module.url(forResource: name, withExtension: "hex", subdirectory: "Fixtures/wire"),
        "fixture \(name).hex が見つからない"
    )
    let hex = try String(contentsOf: url, encoding: .utf8).trimmingCharacters(in: .whitespacesAndNewlines)
    return Data(hexString: hex)
}

private func message(in frame: Data) throws -> Protocol_ProtocolMessage {
    var reader = FrameReader()
    reader.append(frame)
    let body = try #require(try reader.nextFrame())
    guard case let .protocolMessage(msg) = try Framing.decodeFrameBody(body) else {
        throw UnisonError.codec("PROTOCOL frame を期待")
    }
    return msg
}

/// JSON バイト列を、 key 順や空白によらず比べる。
private func sameJSON(_ a: Data, _ b: String) -> Bool {
    let lhs = try? JSONSerialization.jsonObject(with: a, options: .fragmentsAllowed) as? NSObject
    let rhs = try? JSONSerialization.jsonObject(with: Data(b.utf8), options: .fragmentsAllowed) as? NSObject
    return lhs != nil && lhs == rhs
}

struct SyncWireTests {
    // MARK: - golden (Rust 実 encoder)

    @Test func feedDeclarationFrameIsBareChannelName() throws {
        let msg = try message(in: try fixture("sync_feed_decl_frame"))
        #expect(msg.id == 0)
        #expect(msg.method == UnisonSync.feedChannel)
        #expect(msg.msgType == .event)
        #expect(msg.payload == Data("{}".utf8))
    }

    @Test func decodesRustUpdateFrame() throws {
        let msg = try message(in: try fixture("sync_update_frame"))
        #expect(msg.method == "Update")
        #expect(msg.msgType == .event)
        let update = try #require(SyncWire.decodeUpdate(msg.payload))
        #expect(update == SlotUpdate(life: 3, slot: "pos", rev: 5, payload: Data(#"{"x":1}"#.utf8)))
    }

    @Test func setRequestFrameMatchesRustFixture() throws {
        var msg = Protocol_ProtocolMessage()
        msg.id = 1
        msg.method = "Set"
        msg.msgType = .request
        msg.payload = try SyncWire.encodeSetRequest(slot: "pos", payload: Data(#"{"x":2}"#.utf8))
        let frame = try Framing.encodeProtocolFrame(msg)
        #expect(frame.hexString == (try fixture("sync_set_request_frame")).hexString)
    }

    @Test func decodesRustSetReplyFrame() throws {
        let msg = try message(in: try fixture("sync_set_reply_frame"))
        let update = try SyncWire.decodeSetReply(msg.payload)
        #expect(update == SlotUpdate(life: 3, slot: "pos", rev: 6, payload: Data(#"{"x":2}"#.utf8)))
    }

    @Test func decodesRustJoinReplyFrame() throws {
        let msg = try message(in: try fixture("sync_join_reply_frame"))
        let snapshot = try SyncWire.decodeJoinReply(msg.payload)
        #expect(snapshot == Snapshot(life: 3, slots: [
            "a": SlotState(rev: 1, payload: Data([1, 2])),
            "pos": SlotState(rev: 5, payload: Data(#"{"x":1}"#.utf8)),
        ]))
    }

    /// Rust が書く feed stream (宣言 + Update) が 1 chunk で届いても、 Connection が
    /// 振り分け、 Update を 1 byte も落とさずに渡す。
    @Test func rustFeedBytesInOneChunkAreRouted() async throws {
        let transport = ControlledTransport()
        let conn = Connection(transport: transport)
        let acceptor = await FeedAcceptor.register(on: conn, channel: UnisonSync.feedChannel)
        let bytes = try fixture("sync_feed_decl_frame") + fixture("sync_update_frame")
        await transport.pushServerStream(chunks: [bytes])

        let feed = try await finishes { try await acceptor.wait() }
        let msg = try #require(try await finishes { try await feed.next() })
        #expect(SyncWire.decodeUpdate(msg.payload)?.rev == 5)
    }

    // MARK: - proto の断り

    @Test func protoSetReplyErrorIsRefused() throws {
        var reply = Sync_SetReplyProto()
        reply.error = "not_joined"
        #expect(throws: SyncError.refused("not_joined")) {
            _ = try SyncWire.decodeSetReply(try reply.serializedData())
        }
    }

    @Test func protoJoinReplyErrorIsRefused() throws {
        var reply = Sync_JoinReplyProto()
        reply.error = "already_joined"
        #expect(throws: SyncError.refused("already_joined")) {
            _ = try SyncWire.decodeJoinReply(try reply.serializedData())
        }
    }

    // MARK: - JSON (club-field / JsonCodec)

    @Test func jsonSetReplyKeepsValueAsPayload() throws {
        let json = #"  {"life":3,"slot":"pos","rev":6,"value":{"x":2,"tag":"a/b"}}"#
        let update = try SyncWire.decodeSetReply(Data(json.utf8))
        #expect(update.life == 3)
        #expect(update.slot == "pos")
        #expect(update.rev == 6)
        #expect(sameJSON(update.payload, #"{"x":2,"tag":"a/b"}"#))
    }

    @Test func jsonSetReplyScalarValue() throws {
        let update = try SyncWire.decodeSetReply(Data(#"{"life":1,"slot":"n","rev":2,"value":42}"#.utf8))
        #expect(sameJSON(update.payload, "42"))
    }

    @Test func jsonSetReplyErrorIsRefused() {
        #expect(throws: SyncError.refused("bad_request")) {
            _ = try SyncWire.decodeSetReply(Data(#"{"error":"bad_request"}"#.utf8))
        }
    }

    @Test func brokenSetReplyIsUnreachable() {
        #expect(throws: SyncError.self) {
            _ = try SyncWire.decodeSetReply(Data(#"{"life":"x"}"#.utf8))
        }
    }

    @Test func jsonUpdateIsDecoded() throws {
        let update = try #require(SyncWire.decodeUpdate(Data(#"{"life":2,"slot":"s","rev":4,"value":[1,2]}"#.utf8)))
        #expect(update.life == 2 && update.slot == "s" && update.rev == 4)
        #expect(sameJSON(update.payload, "[1,2]"))
    }

    @Test func garbageUpdateIsNil() {
        #expect(SyncWire.decodeUpdate(Data([0xff, 0xff, 0xff])) == nil)
    }

    /// club-field の `FieldSnapshot` JSON (名札付き) から、 そのまま Snapshot を取り出せる。
    @Test func snapshotFromFieldSnapshotJSON() throws {
        let json = #"{"owner":"mako","name":"room","place":"local","life":3,"slots":{"pos":{"rev":5,"value":{"x":1}},"n":{"rev":1,"value":7}}}"#
        let snapshot = try Snapshot(jsonData: Data(json.utf8))
        #expect(snapshot.life == 3)
        #expect(snapshot.slots["pos"]?.rev == 5)
        #expect(sameJSON(try #require(snapshot.slots["pos"]).payload, #"{"x":1}"#))
        #expect(sameJSON(try #require(snapshot.slots["n"]).payload, "7"))
    }

    @Test func snapshotFromProto() throws {
        var proto = Sync_SnapshotProto()
        proto.life = 9
        var entry = Sync_SlotEntryProto()
        entry.slot = "a"
        entry.rev = 2
        entry.payload = Data([7])
        proto.slots = [entry]
        let snapshot = try Snapshot(protoData: try proto.serializedData())
        #expect(snapshot == Snapshot(life: 9, slots: ["a": SlotState(rev: 2, payload: Data([7]))]))
    }

    /// JSON の Join 応答 (`{"life","slots"}` / `{"error"}`) も読める。
    @Test func jsonJoinReply() throws {
        let snapshot = try SyncWire.decodeJoinReply(Data(#"{"life":2,"slots":{}}"#.utf8))
        #expect(snapshot == Snapshot(life: 2, slots: [:]))
        #expect(throws: SyncError.refused("stopped")) {
            _ = try SyncWire.decodeJoinReply(Data(#"{"error":"stopped"}"#.utf8))
        }
    }

    // MARK: - JSON / protobuf の判別 (field 1 の tag `0x0A` は "\n" と同じ byte)

    /// 埋め込み `SnapshotProto` がちょうど 123 byte (= 長さの varint が `{`)。
    @Test func protoJoinReplyWith123ByteSnapshotIsNotJSON() throws {
        var entry = Sync_SlotEntryProto()
        entry.slot = "s"
        entry.rev = 1
        entry.payload = Data(repeating: 7, count: 112)
        var reply = Sync_JoinReplyProto()
        reply.snapshot.life = 1
        reply.snapshot.slots = [entry]
        let wire = try reply.serializedData()
        #expect(wire.prefix(2) == Data([0x0A, 0x7B]))

        let snapshot = try SyncWire.decodeJoinReply(wire)
        #expect(snapshot == Snapshot(life: 1, slots: ["s": SlotState(rev: 1, payload: entry.payload)]))
    }

    private func setReply(slot: String, payload: Data) throws -> Data {
        var reply = Sync_SetReplyProto()
        reply.update.life = 1
        reply.update.slot = slot
        reply.update.rev = 1
        reply.update.payload = payload
        return try reply.serializedData()
    }

    /// 埋め込み `SlotUpdateProto` がちょうど 123 byte。
    @Test func protoSetReplyWith123ByteUpdateIsNotJSON() throws {
        let payload = Data(repeating: 7, count: 114)
        let wire = try setReply(slot: "s", payload: payload)
        #expect(wire.prefix(2) == Data([0x0A, 0x7B]))
        #expect(try SyncWire.decodeSetReply(wire) == SlotUpdate(life: 1, slot: "s", rev: 1, payload: payload))
    }

    @Test func protoSetReplyWithBraceSlotIsNotJSON() throws {
        let wire = try setReply(slot: "{123456789", payload: Data([1]))
        #expect(try SyncWire.decodeSetReply(wire)
            == SlotUpdate(life: 1, slot: "{123456789", rev: 1, payload: Data([1])))
    }

    /// life = 10 (`[0x08, 0x0A, ...]`) と、 life = 0 で field 2 (`0x12`) から始まる変動。
    @Test(arguments: [UInt64(0), 10, 123])
    func protoUpdateIsDecoded(life: UInt64) throws {
        for slot in ["{123456789", String(repeating: "s", count: 123)] {
            var proto = Sync_SlotUpdateProto()
            proto.life = life
            proto.slot = slot
            proto.rev = 1
            let update = SyncWire.decodeUpdate(try proto.serializedData())
            #expect(update == SlotUpdate(life: life, slot: slot, rev: 1, payload: Data()))
        }
    }

    @Test(arguments: ["", " ", "\n", "\r\n", "\t", "\n\n  "])
    func jsonWithLeadingWhitespaceIsDecoded(lead: String) throws {
        let update = Data((lead + #"{"life":2,"slot":"s","rev":4,"value":1}"#).utf8)
        #expect(SyncWire.decodeUpdate(update)?.rev == 4)
        #expect(try SyncWire.decodeSetReply(update).rev == 4)
        let join = Data((lead + #"{"life":2,"slots":{}}"#).utf8)
        #expect(try SyncWire.decodeJoinReply(join) == Snapshot(life: 2, slots: [:]))
        let refused = Data((lead + #"{"error":"stopped"}"#).utf8)
        #expect(throws: SyncError.refused("stopped")) { _ = try SyncWire.decodeSetReply(refused) }
        #expect(throws: SyncError.refused("stopped")) { _ = try SyncWire.decodeJoinReply(refused) }
    }

    /// 空白始まりの JSON は、 長さしだいで「知らない field だけの protobuf」としても読める
    /// (`0x20 0x7B` = field 4 の varint)。 どの長さでも JSON として読むこと。
    @Test func spaceLedJSONIsDecodedAtEveryLength() throws {
        var alsoProto = 0
        for pad in 0..<200 {
            let value = String(repeating: "a", count: pad)
            let wire = Data(#" {"life":2,"slot":"s","rev":4,"value":"\#(value)"}"#.utf8)
            if (try? Sync_SlotUpdateProto(serializedBytes: wire)) != nil { alsoProto += 1 }
            #expect(SyncWire.decodeUpdate(wire)?.slot == "s")
            #expect(try SyncWire.decodeSetReply(wire).slot == "s")
            let join = Data(#" {"life":2,"slots":{"s":{"rev":1,"value":"\#(value)"}}}"#.utf8)
            #expect(try SyncWire.decodeJoinReply(join).slots["s"]?.rev == 1)
        }
        #expect(alsoProto > 0, "曖昧な長さを通っていない")
    }

    /// `SlotUpdateProto` の field 1 は varint なので、 `"\n"` 始まりの変動は常に JSON。
    @Test func newlineLedJSONUpdateIsDecodedAtEveryLength() {
        for pad in 0..<300 {
            let value = String(repeating: "a", count: pad)
            let wire = Data(("\n" + #"{"life":2,"slot":"s","rev":4,"value":"\#(value)"}"#).utf8)
            #expect(SyncWire.decodeUpdate(wire)?.slot == "s")
        }
    }

    /// 型の誤った空白始まりの JSON が、 protobuf として「読めた」ことにならない。
    @Test func malformedSpaceLedJSONIsAnErrorAtEveryLength() {
        for pad in 0..<300 {
            let value = String(repeating: "a", count: pad)
            let update = Data(#" {"life":2,"slot":"s","rev":"x","value":"\#(value)"}"#.utf8)
            #expect(SyncWire.decodeUpdate(update) == nil)
            #expect(throws: SyncError.self) { _ = try SyncWire.decodeSetReply(update) }
            let join = Data(#" {"life":"x","slots":{},"p":"\#(value)"}"#.utf8)
            #expect(throws: UnisonError.self) { _ = try SyncWire.decodeJoinReply(join) }
        }
    }

    @Test(arguments: ["{", " {bad", "\n{bad"])
    func brokenJSONIsAnError(text: String) {
        let wire = Data(text.utf8)
        #expect(SyncWire.decodeUpdate(wire) == nil)
        #expect(throws: SyncError.self) { _ = try SyncWire.decodeSetReply(wire) }
        #expect(throws: UnisonError.self) { _ = try SyncWire.decodeJoinReply(wire) }
    }
}
