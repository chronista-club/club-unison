import Foundation
import Testing
@testable import UnisonClient

// Slave / ConnectedSlave — feed を吸い上げて手元の写しに合流し、 Set を control で運ぶ。
// 待ち (changed / set) は、 上流が切れたら必ず戻る。

/// control channel の代役。 `handler` が応答を決める (= 返さなければ固まった上流)。
private final class MockControl: RawRequestChannel, @unchecked Sendable {
    private let lock = NSLock()
    private var requests: [(method: String, payload: Data)] = []
    private var closes = 0
    private let handler: @Sendable (String, Data) async throws -> Data

    init(_ handler: @escaping @Sendable (String, Data) async throws -> Data) {
        self.handler = handler
    }

    var requestCount: Int { lock.withLock { requests.count } }
    var lastRequest: (method: String, payload: Data)? { lock.withLock { requests.last } }
    var closeCount: Int { lock.withLock { closes } }

    func requestRaw(method: String, payload: Data, timeout: Duration?) async throws -> Data {
        lock.withLock { requests.append((method, payload)) }
        return try await handler(method, payload)
    }

    func close() async {
        lock.withLock { closes += 1 }
    }
}

/// 応えない上流 (= cancel されるまで待つ)。
private let silentUpstream: @Sendable (String, Data) async throws -> Data = { _, _ in
    try await Task.sleep(for: .seconds(3600))
    return Data()
}

private func protoReply(life: UInt64, slot: String, rev: UInt64, payload: Data) -> Data {
    var update = Sync_SlotUpdateProto()
    update.life = life
    update.slot = slot
    update.rev = rev
    update.payload = payload
    var reply = Sync_SetReplyProto()
    reply.update = update
    return try! reply.serializedData()
}

/// Set request をそのまま確定させる上流 (= 指定の life / rev で proto 応答)。
private func confirming(life: UInt64 = 1, rev: UInt64) -> @Sendable (String, Data) async throws -> Data {
    { _, payload in
        let request = try Sync_SetRequestProto(serializedBytes: payload)
        return protoReply(life: life, slot: request.slot, rev: rev, payload: request.payload)
    }
}

private func updateFrame(life: UInt64 = 1, _ slot: String, rev: UInt64, _ text: String) -> Data {
    var update = Sync_SlotUpdateProto()
    update.life = life
    update.slot = slot
    update.rev = rev
    update.payload = Data(text.utf8)
    return protocolFrame(method: "Update", payload: try! update.serializedData())
}

/// server 端を手で書ける feed。
private func makeFeed() -> (feed: ServerStream, server: InMemoryStream) {
    let (client, server) = InMemoryPair.make()
    return (ServerStream(channel: "feed", stream: client, reader: FrameReader()), server)
}

extension Snapshot {
    /// 標準の配り手が `JoinReplyProto` に入れる形 (= Rust `Snapshot::to_proto`)。
    func proto() throws -> Sync_SnapshotProto {
        var proto = Sync_SnapshotProto()
        proto.life = life
        proto.slots = slots.keys.sorted().map { name in
            var entry = Sync_SlotEntryProto()
            entry.slot = name
            entry.rev = slots[name]!.rev
            entry.payload = slots[name]!.payload
            return entry
        }
        return proto
    }
}

private let initial = Snapshot(life: 1, slots: ["a": SlotState(rev: 1, payload: Data("a1".utf8))])

struct SlaveTests {
    // MARK: - feed からの合流

    @Test func feedUpdatesMergeAndNotify() async throws {
        let (feed, server) = makeFeed()
        let connected = ConnectedSlave.attach(snapshot: initial, controlChannel: MockControl(silentUpstream), feedStream: feed)
        let slave = connected.slave
        #expect(await slave.life == 1)
        #expect(await slave.get("a")?.rev == 1)

        try await server.send(updateFrame("a", rev: 2, "a2"))
        let first = try await finishes { await slave.changed() }
        #expect(first?.map(\.rev) == [2])
        #expect(await slave.get("a") == SlotState(rev: 2, payload: Data("a2".utf8)))

        // 古い rev と別の代は捨てる。 次に届いた新しい rev だけが知らされる。
        try await server.send(updateFrame("a", rev: 1, "old") + updateFrame(life: 2, "a", rev: 9, "x") + updateFrame("b", rev: 1, "b1"))
        let second = try await finishes { await slave.changed() }
        #expect(second?.map(\.slot) == ["b"])
        #expect(await slave.get("a")?.rev == 2)
        await connected.leave()
    }

    @Test func jsonFeedUpdateIsMerged() async throws {
        let (feed, server) = makeFeed()
        let connected = ConnectedSlave.attach(snapshot: initial, controlChannel: MockControl(silentUpstream), feedStream: feed)
        try await server.send(protocolFrame(method: "Update", payload: Data(#"{"life":1,"slot":"j","rev":3,"value":{"k":true}}"#.utf8)))
        let changed = try await finishes { await connected.slave.changed() }
        #expect(changed?.first?.slot == "j")
        #expect(await connected.slave.get("j")?.rev == 3)
        await connected.leave()
    }

    /// 上流が切れたら、 溜まった変動を返したあとに nil。 以降の set は closed。
    @Test func feedEndDrainsThenEnds() async throws {
        let (feed, server) = makeFeed()
        let control = MockControl(silentUpstream)
        let connected = ConnectedSlave.attach(snapshot: initial, controlChannel: control, feedStream: feed)
        let slave = connected.slave

        try await server.send(updateFrame("a", rev: 2, "a2"))
        #expect(await eventually { await slave.get("a")?.rev == 2 })
        await server.close()

        #expect(await eventually { await slave.isClosed })
        let rest = try await finishes { await slave.changed() }
        #expect(rest?.map(\.rev) == [2])
        let end = try await finishes { await slave.changed() }
        #expect(end == nil)
        await #expect(throws: SyncError.closed) {
            _ = try await finishes { try await slave.setBytes("a", Data("x".utf8)) }
        }
        #expect(await eventually { control.closeCount > 0 })
    }

    /// changed() を待っているあいだに切れても、 待ちは nil で戻る。
    @Test func waitingChangedReturnsNilOnFeedEnd() async throws {
        let (feed, server) = makeFeed()
        let connected = ConnectedSlave.attach(snapshot: initial, controlChannel: MockControl(silentUpstream), feedStream: feed)
        let waiting = Task { await connected.slave.changed() }
        try await Task.sleep(for: .milliseconds(20))
        await server.close()
        let got = try await finishes { await waiting.value }
        #expect(got == nil)
    }

    // MARK: - Set

    /// Set の確定は、 feed を待たずに手元へ合流してから返る。 request は SetRequestProto。
    @Test func setMergesConfirmedUpdateBeforeReturn() async throws {
        let (feed, _) = makeFeed()
        let control = MockControl(confirming(rev: 5))
        let connected = ConnectedSlave.attach(snapshot: initial, controlChannel: control, feedStream: feed)

        let confirmed = try await finishes { try await connected.slave.setBytes("a", Data("mine".utf8)) }
        #expect(confirmed == SlotUpdate(life: 1, slot: "a", rev: 5, payload: Data("mine".utf8)))
        #expect(await connected.slave.get("a") == SlotState(rev: 5, payload: Data("mine".utf8)))

        let sent = try #require(control.lastRequest)
        #expect(sent.method == "Set")
        let request = try Sync_SetRequestProto(serializedBytes: sent.payload)
        #expect(request.slot == "a")
        #expect(request.payload == Data("mine".utf8))
        await connected.leave()
    }

    @Test func setJSONEncodesValue() async throws {
        struct Pos: Codable, Equatable { let x: Int }
        let (feed, _) = makeFeed()
        let control = MockControl(confirming(rev: 2))
        let connected = ConnectedSlave.attach(snapshot: initial, controlChannel: control, feedStream: feed)
        _ = try await finishes { try await connected.slave.setJSON("p", Pos(x: 3)) }
        let state = try #require(await connected.slave.get("p"))
        #expect(try state.decodeJSON(Pos.self) == Pos(x: 3))
        await connected.leave()
    }

    /// club-field は Set に JSON で応える。 その確定も手元に合流する。
    @Test func setAcceptsJSONReply() async throws {
        let (feed, _) = makeFeed()
        let control = MockControl { _, _ in Data(#"{"life":1,"slot":"a","rev":4,"value":{"x":9}}"#.utf8) }
        let connected = ConnectedSlave.attach(snapshot: initial, controlChannel: control, feedStream: feed)
        let confirmed = try await finishes { try await connected.slave.setJSON("a", ["x": 9]) }
        #expect(confirmed.rev == 4)
        #expect(await connected.slave.get("a")?.rev == 4)
        await connected.leave()
    }

    @Test(arguments: [
        Data(#"{"error":"not_joined"}"#.utf8),
        { () -> Data in
            var reply = Sync_SetReplyProto()
            reply.error = "not_joined"
            return try! reply.serializedData()
        }(),
    ])
    func refusedSetThrowsRefused(reply: Data) async throws {
        let (feed, _) = makeFeed()
        let connected = ConnectedSlave.attach(snapshot: initial, controlChannel: MockControl { _, _ in reply }, feedStream: feed)
        await #expect(throws: SyncError.refused("not_joined")) {
            _ = try await finishes { try await connected.slave.setBytes("a", Data()) }
        }
        #expect(await connected.slave.get("a")?.rev == 1)
        await connected.leave()
    }

    /// 上流に届かない (control の request が失敗した) は unreachable。
    @Test func failedRequestIsUnreachable() async throws {
        let (feed, _) = makeFeed()
        let control = MockControl { _, _ in throw UnisonError.transport("boom") }
        let connected = ConnectedSlave.attach(snapshot: initial, controlChannel: control, feedStream: feed)
        do {
            _ = try await finishes { try await connected.slave.setBytes("a", Data()) }
            Issue.record("失敗しなかった")
        } catch SyncError.unreachable {
            // 期待どおり
        }
        await connected.leave()
    }

    /// 空の要素名は送る前に断る (= Rust の配り手と同じ "bad_request")。
    @Test func emptySlotIsRefusedWithoutSending() async throws {
        let (feed, _) = makeFeed()
        let control = MockControl(confirming(rev: 1))
        let connected = ConnectedSlave.attach(snapshot: initial, controlChannel: control, feedStream: feed)
        await #expect(throws: SyncError.refused("bad_request")) {
            _ = try await connected.slave.setBytes("", Data("x".utf8))
        }
        #expect(control.requestCount == 0)
        await connected.leave()
    }

    /// 応答を待っている Set は、 上流が切れたら closed で戻る。
    @Test func inFlightSetReturnsClosedOnFeedEnd() async throws {
        let (feed, server) = makeFeed()
        let connected = ConnectedSlave.attach(snapshot: initial, controlChannel: MockControl(silentUpstream), feedStream: feed)
        let waiting = Task { try await connected.slave.setBytes("a", Data("x".utf8)) }
        try await Task.sleep(for: .milliseconds(20))
        await server.close()
        await #expect(throws: SyncError.closed) {
            _ = try await finishes { try await waiting.value }
        }
    }

    /// 同時に出せる Set は 128 まで。 超えた分は手元で待ち、 切れたら全部 closed で戻る。
    @Test func setsInFlightAreBounded() async throws {
        let (feed, server) = makeFeed()
        let control = MockControl(silentUpstream)
        let connected = ConnectedSlave.attach(snapshot: initial, controlChannel: control, feedStream: feed)
        let total = UnisonSync.maxSetsInFlight + 5
        let tasks = (0..<total).map { i in
            Task { try await connected.slave.setBytes("s\(i)", Data()) }
        }
        #expect(await eventually { control.requestCount == UnisonSync.maxSetsInFlight })
        try await Task.sleep(for: .milliseconds(50))
        #expect(control.requestCount == UnisonSync.maxSetsInFlight)

        await server.close()
        for task in tasks {
            await #expect(throws: SyncError.closed) {
                _ = try await finishes { try await task.value }
            }
        }
        #expect(control.requestCount == UnisonSync.maxSetsInFlight)
    }

    /// 1 つ終われば、 待っていた次の Set が出る。
    @Test func waitingSetProceedsWhenSlotFrees() async throws {
        let (feed, _) = makeFeed()
        let gate = Gate()
        let control = MockControl { _, payload in
            await gate.wait()
            let request = try Sync_SetRequestProto(serializedBytes: payload)
            return protoReply(life: 1, slot: request.slot, rev: 1, payload: Data())
        }
        let connected = ConnectedSlave.attach(snapshot: initial, controlChannel: control, feedStream: feed)
        let total = UnisonSync.maxSetsInFlight + 1
        let tasks = (0..<total).map { i in
            Task { try await connected.slave.setBytes("s\(i)", Data()) }
        }
        #expect(await eventually { control.requestCount == UnisonSync.maxSetsInFlight })
        await gate.open()
        for task in tasks {
            _ = try await finishes { try await task.value }
        }
        #expect(control.requestCount == total)
        await connected.leave()
    }

    /// Set を待つ Task を cancel したら、 CancellationError で戻る。
    @Test func setReturnsOnCancel() async throws {
        let (feed, _) = makeFeed()
        let connected = ConnectedSlave.attach(snapshot: initial, controlChannel: MockControl(silentUpstream), feedStream: feed)
        let waiting = Task { try await connected.slave.setBytes("a", Data()) }
        try await Task.sleep(for: .milliseconds(20))
        waiting.cancel()
        await #expect(throws: CancellationError.self) {
            _ = try await finishes { try await waiting.value }
        }
        await connected.leave()
    }

    // MARK: - leave

    @Test func leaveClosesFeedAndControl() async throws {
        let (feed, server) = makeFeed()
        let control = MockControl(silentUpstream)
        let connected = ConnectedSlave.attach(snapshot: initial, controlChannel: control, feedStream: feed)
        try await finishes { await connected.leave() }
        #expect(await connected.slave.isClosed)
        #expect(await connected.slave.changed() == nil)
        #expect(control.closeCount == 1)
        // server 側から見て feed は閉じている (= EOF)。
        let eof = try await finishes { try await server.receive() }
        #expect(eof == nil)
    }

    /// ConnectedSlave を手放しても、 持っている Slave は生きている (= Rust と同じく、
    /// 出ていくのは Slave を手放したとき)。
    @Test func slaveOutlivesConnectedSlaveWrapper() async throws {
        let (feed, server) = makeFeed()
        let slave = ConnectedSlave.attach(
            snapshot: initial, controlChannel: MockControl(confirming(rev: 2)), feedStream: feed
        ).slave
        try await Task.sleep(for: .milliseconds(20))

        try await server.send(updateFrame("b", rev: 1, "b1"))
        let changed = try await finishes { await slave.changed() }
        #expect(changed?.map(\.slot) == ["b"])
        #expect(await slave.isClosed == false)
        _ = try await finishes { try await slave.setBytes("a", Data("x".utf8)) }
    }

    /// Slave を手放すと出ていく: feed を閉じ、 control channel も閉じる。
    @Test func droppingSlaveLeaves() async throws {
        let (feed, server) = makeFeed()
        let control = MockControl(silentUpstream)
        do {
            let connected = ConnectedSlave.attach(snapshot: initial, controlChannel: control, feedStream: feed)
            #expect(await connected.slave.life == 1)
        }
        let eof = try await finishes { try await server.receive() }
        #expect(eof == nil)
        #expect(await eventually { control.closeCount > 0 })
    }

    // MARK: - join (Connection 越し)

    /// Join の応答より先に feed と Update が届いても取りこぼさない。
    @Test func joinKeepsFeedArrivingBeforeReply() async throws {
        let transport = ControlledTransport()
        let conn = Connection(transport: transport)
        transport.onRequest { method, payload in
            switch method {
            case "Join":
                #expect(payload.isEmpty) // JoinRequestProto{} は 0 byte
                await transport.pushServerStream(chunks: [
                    declarationFrame(UnisonSync.feedChannel) + updateFrame("a", rev: 2, "early"),
                ])
                try? await Task.sleep(for: .milliseconds(30))
                var reply = Sync_JoinReplyProto()
                reply.snapshot = try! initial.proto()
                return try! reply.serializedData()
            case "Set":
                let request = try! Sync_SetRequestProto(serializedBytes: payload)
                return protoReply(life: 1, slot: request.slot, rev: 3, payload: request.payload)
            default:
                return nil
            }
        }

        let connected = try await finishes { try await ConnectedSlave.join(connection: conn) }
        #expect(await eventually { await connected.slave.get("a")?.rev == 2 })
        #expect(await connected.slave.get("a")?.payload == Data("early".utf8))

        let confirmed = try await finishes { try await connected.slave.setBytes("a", Data("x".utf8)) }
        #expect(confirmed.rev == 3)
        await connected.leave()
        await conn.disconnect()
    }

    /// 断られたら SyncError.refused。 開いた control channel は閉じる。
    @Test func refusedJoinThrowsAndClosesControl() async throws {
        let transport = ControlledTransport()
        let conn = Connection(transport: transport)
        transport.onRequest { method, _ in
            guard method == "Join" else { return nil }
            var reply = Sync_JoinReplyProto()
            reply.error = "stopped"
            return try! reply.serializedData()
        }
        await #expect(throws: SyncError.refused("stopped")) {
            _ = try await finishes { try await ConnectedSlave.join(connection: conn) }
        }
        #expect(await eventually { transport.clientStreams.first?.closeCount ?? 0 > 0 })
    }

    /// 接続が切れたら、 ConnectedSlave も閉じる (= feed が終わる)。
    @Test func disconnectClosesConnectedSlave() async throws {
        let transport = ControlledTransport()
        let conn = Connection(transport: transport)
        transport.onRequest { method, _ in
            guard method == "Join" else { return nil }
            await transport.pushServerStream(chunks: [declarationFrame(UnisonSync.feedChannel)])
            var reply = Sync_JoinReplyProto()
            reply.snapshot = try! initial.proto()
            return try! reply.serializedData()
        }
        let connected = try await finishes { try await ConnectedSlave.join(connection: conn) }
        let waiting = Task { await connected.slave.changed() }
        try await Task.sleep(for: .milliseconds(20))
        await conn.disconnect()
        #expect(try await finishes { await waiting.value } == nil)
        #expect(await connected.slave.isClosed)
    }
}

/// 開くまで待たせる門。
private actor Gate {
    private var isOpen = false
    private var waiters: [CheckedContinuation<Void, Never>] = []

    func wait() async {
        if isOpen { return }
        await withCheckedContinuation { waiters.append($0) }
    }

    func open() {
        isOpen = true
        let all = waiters
        waiters.removeAll()
        for waiter in all { waiter.resume() }
    }
}
