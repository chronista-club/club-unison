import Foundation
import SwiftProtobuf

/// 手元の写し (= Rust `unison::sync::Slave`)。
///
/// 上流 (Origin / 中継) から届いた変動を合流させて持つ。 置き換えは `set*` で上流に頼み、
/// 上流が rev を進めて確定した値を受け取る。 作り方は `ConnectedSlave.join` / `attach`。
///
/// - 読む: `get` / `snapshot` / `life`
/// - 変動を待つ: `changed()` — 前回から変わった要素の今の値 (途中の rev は畳まれる)。
///   上流から外れたら、 残りを返したあとに nil。 **購読は 1 つ** (= Rust `Slave::changed`
///   と同じく、 Slave が 1 つの読み位置を持つ)。 複数から同時に呼ぶと変動は振り分けられる。
/// - 頼む: `setBytes` / `setJSON` / `setProto` — 確定した変動を返し、 返す前に手元にも合流
///   させる (= feed で届くのを待たずに、 自分の確定値が `get` で見える)。
///
/// 上流から外れたら (feed が終わった / 接続が切れた / `leave`)、 待っている `changed()` は
/// nil で、 応答を待っている `set*` は `SyncError.closed` で戻る。 Slave を手放すと出ていく
/// (= feed を閉じ、 control channel も閉じる。 Rust `Slave` の drop と同じ)。
public actor Slave {
    private var slots: Slots
    /// `changed()` がどこまで渡したか (= `Slots` の通し番号)。
    private var cursor: UInt64
    private var closed = false
    private let control: any RawRequestChannel
    /// 変動が届く道。 手放されたら閉じる (= 吸い上げ係は Slave を弱参照で持つ)。
    private let feed: ServerStream

    private var changeWaiters: [(id: UInt64, cont: CheckedContinuation<Void, Never>)] = []
    /// 応答待ちの Set (id → 起こす先と、 request を運ぶ Task)。
    private var pendingSets: [UInt64: (cont: CheckedContinuation<SlotUpdate, any Error>, request: Task<Void, Never>)] = [:]
    /// 出している Set の数 (`UnisonSync.maxSetsInFlight` まで)。
    private var inFlight = 0
    private var permitWaiters: [(id: UInt64, cont: CheckedContinuation<Void, any Error>)] = []
    private var nextID: UInt64 = 0

    init(snapshot: Snapshot, control: any RawRequestChannel, feed: ServerStream) {
        let slots = Slots(snapshot: snapshot)
        self.slots = slots
        self.cursor = slots.seq
        self.control = control
        self.feed = feed
    }

    deinit {
        let feed = self.feed
        Task { await feed.close() }
    }

    /// 何代めの Origin の写しか。
    public var life: UInt64 { slots.life }

    /// 上流から外れたか。
    public var isClosed: Bool { closed }

    /// 手元の、 ある要素の今の状態。
    public func get(_ slot: String) -> SlotState? {
        slots.get(slot)
    }

    /// 手元の状態を丸ごと。
    public func snapshot() -> Snapshot {
        slots.snapshot()
    }

    /// 手元の変動を待つ。 前回から変わった要素の今の値を、 変わった順に返す。
    /// 上流から外れたら、 残りを返したあとに nil。 Task の cancel でも nil。
    public func changed() async -> [SlotUpdate]? {
        while true {
            let (changes, seq) = slots.changesSince(cursor)
            cursor = seq
            if !changes.isEmpty { return changes }
            if closed || Task.isCancelled { return nil }
            await waitForChange()
        }
    }

    /// byte 列で置き換えを頼む。 確定した変動を返し、 手元にも合流させる。
    ///
    /// - 空の要素名は送らずに `SyncError.refused("bad_request")`。
    /// - 断られたら `.refused(理由)`、 届かなければ `.unreachable`、 上流から外れたら `.closed`。
    /// - 同時に出せるのは `UnisonSync.maxSetsInFlight` まで。 超えた分は手元で待つ。
    /// - Task の cancel で `CancellationError`。
    public func setBytes(_ slot: String, _ payload: Data) async throws -> SlotUpdate {
        guard !slot.isEmpty else { throw SyncError.refused("bad_request") }
        guard !closed else { throw SyncError.closed }
        let request = try SyncWire.encodeSetRequest(slot: slot, payload: payload)
        try await acquirePermit()
        defer { releasePermit() }
        let confirmed = try await sendSet(request)
        // 応答の道でも合流させる (= feed の到着を待たずに確定値を持つ)。
        apply(confirmed)
        return confirmed
    }

    /// `Encodable` な値を JSON にして置き換えを頼む。
    public func setJSON<T: Encodable & Sendable>(
        _ slot: String,
        _ value: T,
        encoder: JSONEncoder = JSONEncoder()
    ) async throws -> SlotUpdate {
        let payload: Data
        do {
            payload = try encoder.encode(value)
        } catch {
            throw UnisonError.codec("Set value encode 失敗: \(error)")
        }
        return try await setBytes(slot, payload)
    }

    /// protobuf message で置き換えを頼む。
    public func setProto<M: SwiftProtobuf.Message>(_ slot: String, _ message: M) async throws -> SlotUpdate {
        let payload: Data
        do {
            payload = try message.serializedData()
        } catch {
            throw UnisonError.codec("Set value encode 失敗: \(error)")
        }
        return try await setBytes(slot, payload)
    }

    // MARK: - 上流からの口 (ConnectedSlave の吸い上げ係が使う)

    /// 届いた変動を合流させる。 受け入れたら true (古い rev・別の代は捨てる)。
    @discardableResult
    func apply(_ update: SlotUpdate) -> Bool {
        guard slots.merge(update) else { return false }
        wakeChangeWaiters()
        return true
    }

    /// 上流から外れた。 待っている changed / set / 順番待ちを全部起こす。
    func close() {
        guard !closed else { return }
        closed = true
        wakeChangeWaiters()
        let sets = pendingSets.values
        pendingSets.removeAll()
        for entry in sets {
            entry.request.cancel()
            entry.cont.resume(throwing: SyncError.closed)
        }
        let permits = permitWaiters
        permitWaiters.removeAll()
        for waiter in permits {
            waiter.cont.resume(throwing: SyncError.closed)
        }
    }

    // MARK: - internal

    private func allocID() -> UInt64 {
        defer { nextID += 1 }
        return nextID
    }

    private func waitForChange() async {
        let id = allocID()
        await withTaskCancellationHandler {
            await withCheckedContinuation { cont in
                if closed || Task.isCancelled || slots.seq != cursor {
                    cont.resume()
                } else {
                    changeWaiters.append((id, cont))
                }
            }
        } onCancel: {
            Task { await self.wakeChangeWaiter(id) }
        }
    }

    private func wakeChangeWaiter(_ id: UInt64) {
        if let index = changeWaiters.firstIndex(where: { $0.id == id }) {
            changeWaiters.remove(at: index).cont.resume()
        }
    }

    private func wakeChangeWaiters() {
        let waiters = changeWaiters
        changeWaiters.removeAll()
        for waiter in waiters {
            waiter.cont.resume()
        }
    }

    private func acquirePermit() async throws {
        if inFlight < UnisonSync.maxSetsInFlight {
            inFlight += 1
            return
        }
        let id = allocID()
        try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { (cont: CheckedContinuation<Void, any Error>) in
                if closed {
                    cont.resume(throwing: SyncError.closed)
                } else if Task.isCancelled {
                    cont.resume(throwing: CancellationError())
                } else if inFlight < UnisonSync.maxSetsInFlight {
                    inFlight += 1
                    cont.resume()
                } else {
                    permitWaiters.append((id, cont))
                }
            }
        } onCancel: {
            Task { await self.cancelPermitWaiter(id) }
        }
    }

    /// 1 つ終わった。 順番待ちがいれば、 その枠をそのまま渡す。
    private func releasePermit() {
        if !permitWaiters.isEmpty {
            permitWaiters.removeFirst().cont.resume()
        } else {
            inFlight -= 1
        }
    }

    private func cancelPermitWaiter(_ id: UInt64) {
        if let index = permitWaiters.firstIndex(where: { $0.id == id }) {
            permitWaiters.remove(at: index).cont.resume(throwing: CancellationError())
        }
    }

    /// Set を送り、 確定を待つ。 応答・上流から外れる・cancel のどれかで戻る。
    private func sendSet(_ payload: Data) async throws -> SlotUpdate {
        let id = allocID()
        let control = self.control
        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { cont in
                if closed {
                    cont.resume(throwing: SyncError.closed)
                    return
                }
                if Task.isCancelled {
                    cont.resume(throwing: CancellationError())
                    return
                }
                let request = Task { [weak self] in
                    let result: Result<SlotUpdate, any Error>
                    do {
                        let reply = try await control.requestRaw(method: UnisonSync.setMethod, payload: payload)
                        result = Result { try SyncWire.decodeSetReply(reply) }
                    } catch {
                        result = .failure(SyncError.unreachable(String(describing: error)))
                    }
                    await self?.finishSet(id, result)
                }
                pendingSets[id] = (cont, request)
            }
        } onCancel: {
            Task { await self.finishSet(id, .failure(CancellationError())) }
        }
    }

    private func finishSet(_ id: UInt64, _ result: Result<SlotUpdate, any Error>) {
        guard let entry = pendingSets.removeValue(forKey: id) else { return }
        entry.request.cancel()
        entry.cont.resume(with: result)
    }
}

/// 上流の配り手に入っている手元の写し (= Rust `unison::sync::ConnectedSlave`)。
///
/// 裏で feed を吸い上げて `slave` に合流させ続ける。 feed が終わる (配り手が止まった /
/// 接続が切れた) と `slave` は閉じ、 control channel も閉じる。 出ていくのは `leave()` を
/// 呼んだときか、 `slave` を手放したとき (この値を手放しても `slave` は生きている)。
/// 接続 (`Connection`) は呼んだ側のもので、 ここでは閉じない。
public struct ConnectedSlave: Sendable {
    /// 手元の写し。
    public let slave: Slave
    private let feed: ServerStream
    private let pump: Task<Void, Never>

    /// `unison::sync` 標準の手順で入る (= Rust `ConnectedSlave::join_with`)。
    ///
    /// feed の受け口を登録 → control channel を開く → `Join` (`JoinRequestProto`) →
    /// `JoinReplyProto` の状態から写しを作る → 配り手が開く feed を受け取る。 feed は
    /// `Join` の応答より先に届くことがあり、 それも取りこぼさない。
    ///
    /// 断られたら `SyncError.refused(理由)`。 feed が `feedPatience` 以内に開かれなければ
    /// `UnisonError.timeout`。 失敗したら開いた control channel を閉じる。
    public static func join(
        connection: Connection,
        controlChannel: String = UnisonSync.controlChannel,
        feedChannel: String = UnisonSync.feedChannel,
        feedPatience: Duration = UnisonSync.feedPatience
    ) async throws -> ConnectedSlave {
        let acceptor = await FeedAcceptor.register(on: connection, channel: feedChannel)
        let control = try await connection.openRawChannel(controlChannel)
        do {
            let reply = try await control.requestRaw(
                method: UnisonSync.joinMethod, payload: try SyncWire.encodeJoinRequest())
            let snapshot = try SyncWire.decodeJoinReply(reply)
            let feed = try await acceptor.wait(timeout: feedPatience)
            return attach(snapshot: snapshot, controlChannel: control, feedStream: feed)
        } catch {
            await control.close()
            throw error
        }
    }

    /// 入る手続きを自分で済ませたあとに、 写しを組み立てる (= Rust `ConnectedSlave::attach`)。
    ///
    /// club-field のように `Join` の中身や応答が独自の配り手でも、 `Set` / `Update` が
    /// `unison::sync` と同じなら使える: `FeedAcceptor` を登録 → 独自の `Join` を
    /// `requestRaw` で送る → 応答から `Snapshot(jsonData:)` 等で状態を取り出す →
    /// `acceptor.wait()` で feed を受け取る → ここへ渡す。
    public static func attach(
        snapshot: Snapshot,
        controlChannel: any RawRequestChannel,
        feedStream: ServerStream
    ) -> ConnectedSlave {
        let slave = Slave(snapshot: snapshot, control: controlChannel, feed: feedStream)
        // Slave は弱参照で持つ (= 手放されたら deinit が feed を閉じ、 ここも終わる)。
        let pump = Task { [weak slave] in
            while let message = try? await feedStream.next() {
                guard let slave else { break }
                guard message.msgType == .event, message.method == UnisonSync.updateMethod,
                      let update = SyncWire.decodeUpdate(message.payload)
                else { continue }
                await slave.apply(update)
            }
            await slave?.close()
            await feedStream.close()
            await controlChannel.close()
        }
        return ConnectedSlave(slave: slave, feed: feedStream, pump: pump)
    }

    /// 出ていく。 feed と control channel を閉じ終えるまで待つ。 何度呼んでもよい。
    public func leave() async {
        await feed.close()
        await pump.value
    }
}
