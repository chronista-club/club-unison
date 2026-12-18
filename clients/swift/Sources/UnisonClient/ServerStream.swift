import Foundation

/// server 起点の双方向 stream (= Rust `ConnectionContext::open_server_stream` で開かれ、
/// client の `register_server_channel` handler に渡る raw `UnisonStream` の Swift 版)。
///
/// server は stream を開くと、 先頭に宣言 frame (`id = 0` / `method = channel 名` /
/// `Event` / payload `{}`) を 1 本書き、 そのあと同じ stream に後続の frame を書き続ける。
/// `Connection` は宣言 frame で振り分けたあと、 同じ chunk に乗っていた後続の byte ごと
/// この型に引き渡す (= 宣言の直後の frame を落とさない)。
///
/// - 読み手は 1 つを想定する (`next()` を同時に呼ばない)。
/// - 中継の待ち行列を挟まずに stream を直接読むので、 読むのが遅ければ QUIC の流量制御で
///   server が待たされる (= 取りこぼしも溜め込みも起きない)。
/// - 接続が切れたら `next()` は nil で終わる。 閉じ忘れても、 手放せば stream は閉じる。
public actor ServerStream {
    /// 宣言 frame の method (= server が開いた channel 名)。
    public nonisolated let channel: String
    private let stream: any ChannelStream
    private var reader: FrameReader
    private var isClosed = false

    init(channel: String, stream: any ChannelStream, reader: FrameReader) {
        self.channel = channel
        self.stream = stream
        self.reader = reader
    }

    deinit {
        if !isClosed {
            let stream = self.stream
            Task { await stream.close() }
        }
    }

    /// 次の PROTOCOL message。 stream が終わった (相手が閉じた / 接続が切れた /
    /// `close()` した) ら nil。 RAW frame は読み飛ばす。 壊れた frame は `UnisonError.codec`。
    public func next() async throws -> Protocol_ProtocolMessage? {
        while !isClosed {
            if let body = try reader.nextFrame() {
                if case let .protocolMessage(msg) = try Framing.decodeFrameBody(body) {
                    return msg
                }
                continue
            }
            let chunk: Data?
            do {
                chunk = try await stream.receive()
            } catch {
                // 自分で閉じた stream の receive は失敗で終わることがある。
                if isClosed { return nil }
                throw error
            }
            guard let chunk, !isClosed else { return nil }
            reader.append(chunk)
        }
        return nil
    }

    /// message を 1 本、 PROTOCOL frame で送る。
    public func send(_ message: Protocol_ProtocolMessage) async throws {
        guard !isClosed else { throw UnisonError.notConnected }
        try await stream.send(Framing.encodeProtocolFrame(message))
    }

    /// stream を閉じる。 読まれていない frame は捨てる。 何度呼んでもよい。
    public func close() async {
        guard !isClosed else { return }
        isClosed = true
        reader = FrameReader()
        await stream.close()
    }

    /// 先頭の宣言 frame を読む。 読み終えた残り (= 後続 frame の先頭 byte) は reader に残る。
    /// 宣言の前に stream が終わったら nil。 PROTOCOL frame でなければ `UnisonError.codec`。
    static func readDeclaration(
        from stream: any ChannelStream
    ) async throws -> (message: Protocol_ProtocolMessage, rest: FrameReader)? {
        var reader = FrameReader()
        while let chunk = try await stream.receive() {
            reader.append(chunk)
            if let body = try reader.nextFrame() {
                guard case let .protocolMessage(msg) = try Framing.decodeFrameBody(body) else {
                    throw UnisonError.codec("server stream: 先頭は PROTOCOL frame を期待")
                }
                return (msg, reader)
            }
        }
        return nil
    }
}

/// server 起点 stream の受け口 (= Rust `unison::sync::FeedAcceptor`)。
///
/// server が開く channel を、 開かれる前に `register(on:channel:)` で登録しておく。
/// 登録より前に届いた同名の stream は閉じられるので、 **その stream を開かせる request
/// (例: `Join`) を送る前に登録する**。 登録してあれば、 `wait` より先に届いた stream も、
/// 宣言の直後に届いた frame ごと預かっておく。
///
/// 受け取るのは 1 本だけ。 2 本目以降は閉じる。 手放すと登録を外す。
public final class FeedAcceptor: Sendable {
    /// 受け取る channel 名。
    public let channel: String
    private let connection: Connection
    private let inbox: ServerChannelInbox
    private let token: UInt64

    private init(channel: String, connection: Connection, inbox: ServerChannelInbox, token: UInt64) {
        self.channel = channel
        self.connection = connection
        self.inbox = inbox
        self.token = token
    }

    deinit {
        let connection = self.connection
        let channel = self.channel
        let token = self.token
        Task { await connection.unregisterServerChannel(channel, token: token) }
    }

    /// `connection` に server 起点 `channel` の受け口を登録する。 同じ名前の登録が既に
    /// あれば置き換える (前の受け口の `wait` は `notConnected` で戻る)。
    public static func register(on connection: Connection, channel: String) async -> FeedAcceptor {
        let (token, inbox) = await connection.registerServerChannel(channel)
        return FeedAcceptor(channel: channel, connection: connection, inbox: inbox, token: token)
    }

    /// server が stream を開くのを待つ。
    ///
    /// `timeout` (既定 5 秒 = Rust `FEED_PATIENCE`) 以内に開かれなければ `UnisonError.timeout`。
    /// nil を渡すと期限を付けない。 接続が切れたら `UnisonError.notConnected`、 Task の
    /// cancel で `CancellationError`。 受け取ったら登録を外す。
    public func wait(timeout: Duration? = UnisonSync.feedPatience) async throws -> ServerStream {
        let inbox = self.inbox
        let stream = try await withTimeout(timeout) {
            guard let stream = await inbox.pop() else {
                try Task.checkCancellation()
                throw UnisonError.notConnected
            }
            return stream
        }
        await connection.unregisterServerChannel(channel, token: token)
        return stream
    }
}

/// 1 つの登録に届いた server 起点 stream を 1 本だけ預かる。
///
/// - 待ち (`pop`) は、 stream が届く / `finish` / Task の cancel のどれかで戻る。
/// - 2 本目以降と、 `finish` の時点で受け取られていなかった stream は閉じる。
actor ServerChannelInbox {
    private var held: ServerStream?
    private var received = false
    private var finished = false
    private var waiters: [(id: UInt64, cont: CheckedContinuation<ServerStream?, Never>)] = []
    private var nextWaiterID: UInt64 = 0

    func push(_ stream: ServerStream) async {
        guard !finished, !received else {
            await stream.close()
            return
        }
        received = true
        if !waiters.isEmpty {
            waiters.removeFirst().cont.resume(returning: stream)
        } else {
            held = stream
        }
    }

    func pop() async -> ServerStream? {
        let id = nextWaiterID
        nextWaiterID += 1
        return await withTaskCancellationHandler {
            await withCheckedContinuation { cont in
                if let held {
                    self.held = nil
                    cont.resume(returning: held)
                } else if finished || Task.isCancelled {
                    cont.resume(returning: nil)
                } else {
                    waiters.append((id, cont))
                }
            }
        } onCancel: {
            Task { await self.cancelWaiter(id) }
        }
    }

    func finish() async {
        finished = true
        let waiting = waiters
        waiters.removeAll()
        for waiter in waiting {
            waiter.cont.resume(returning: nil)
        }
        if let held {
            self.held = nil
            await held.close()
        }
    }

    private func cancelWaiter(_ id: UInt64) {
        if let index = waiters.firstIndex(where: { $0.id == id }) {
            waiters.remove(at: index).cont.resume(returning: nil)
        }
    }
}
