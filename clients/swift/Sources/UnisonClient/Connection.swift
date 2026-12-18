import Foundation

/// 接続ライフサイクルの event。 reconnect は library ではなく caller の責務
/// (= TS と同方針)。 caller は `disconnected` を観測して再接続戦略を回す。
public enum ConnectionEvent: Sendable, Equatable {
    /// QUIC handshake 完了、 接続確立。
    case connected
    /// 接続切断。 `disconnect()` を呼んだときは reason が nil、 相手からの切断や
    /// 経路の失敗のときは、 判明していれば reason が付く。 1 接続につき 1 回だけ出る。
    case disconnected(reason: String?)
}

/// server が handshake で広告する自己記述 (= Rust `ServerIdentity` の対応物)。
public struct ServerIdentity: Sendable, Equatable {
    public let name: String
    public let version: String
    public let namespace: String
    /// server が公開する channel 名の一覧。
    public let channels: [String]

    public init(name: String, version: String, namespace: String, channels: [String]) {
        self.name = name
        self.version = version
        self.namespace = namespace
        self.channels = channels
    }
}

/// 確立済みの Unison 接続。 channel の open と lifecycle event を提供する。
///
/// 接続のあいだ、 server 起点の stream を受け続け、 先頭 frame の method で振り分ける
/// (= Rust `client_accept_bi_loop`): `__identity` は `serverIdentity()` へ、
/// `FeedAcceptor` で登録した channel 名はその受け口へ。 どちらでもない stream は閉じる。
public actor Connection {
    private let transport: any ChannelTransport
    private nonisolated let events: AsyncStream<ConnectionEvent>
    private nonisolated let eventSink: AsyncStream<ConnectionEvent>.Continuation
    private var isDisconnected = false
    /// server 起点 stream を受け続ける loop (接続で 1 本)。
    private var acceptLoop: Task<Void, Never>?
    private var identity: ServerIdentity?
    /// identity が読めなかった理由 (= server は identity を 1 回しか送らないので、 以降も同じ)。
    private var identityFailure: (any Error)?
    private var identityWaiters: [(id: UInt64, cont: CheckedContinuation<ServerIdentity, any Error>)] = []
    private var nextIdentityWaiterID: UInt64 = 0
    /// server 起点 channel の受け口 (channel 名 → 登録)。
    private var serverChannels: [String: (token: UInt64, inbox: ServerChannelInbox)] = [:]
    private var nextServerChannelToken: UInt64 = 0
    /// 受け口に渡した server stream。 接続が切れたら閉じる。
    private var serverStreams: [WeakServerStream] = []

    private struct WeakServerStream {
        weak var stream: ServerStream?
    }

    init(transport: any ChannelTransport) {
        self.transport = transport
        let (stream, sink) = AsyncStream<ConnectionEvent>.makeStream()
        self.events = stream
        self.eventSink = sink
        sink.yield(.connected)
        // 相手からの切断 / 経路の失敗を transport から受け取る。
        let closed: @Sendable (String?) -> Void = { [weak self] reason in
            Task { [weak self] in await self?.transportClosed(reason: reason) }
        }
        Task { await transport.onClosed(closed) }
        Task { [weak self] in await self?.startAcceptLoop() }
    }

    /// server 起点 stream を受け続ける loop を起こす。 accept は transport を掴んで待つが、
    /// Connection は弱参照で持つ (= 手放された接続は deinit で loop を止める)。
    /// 起こす前に届いた stream は transport が溜めておく。
    private func startAcceptLoop() {
        guard !isDisconnected, acceptLoop == nil else { return }
        let transport = self.transport
        acceptLoop = Task { [weak self] in
            while !Task.isCancelled {
                guard let stream = try? await transport.acceptStream() else { break }
                Task { [weak self] in
                    let declared = try? await ServerStream.readDeclaration(from: stream)
                    guard let self, let declared else {
                        await stream.close()
                        return
                    }
                    await self.route(declared.message, stream: stream, rest: declared.rest)
                }
            }
            await self?.acceptEnded()
        }
    }

    /// accept loop は transport を掴んで待つので、 手放された接続では止める
    /// (= 止めないと transport が解放されず、 QUIC 接続が残る)。
    deinit {
        acceptLoop?.cancel()
    }

    /// 接続ライフサイクル event ストリーム。
    ///
    /// `.connected` のあと、 接続が終わると `.disconnected(reason:)` を 1 回流して
    /// 終端する。 `disconnect()` を呼んだ場合だけでなく、 server が接続を閉じた場合や
    /// 経路が失敗した場合にも出る。
    public nonisolated var connectionEvents: AsyncStream<ConnectionEvent> {
        events
    }

    /// server の自己記述を取得する (= server が開く identity stream を読む)。
    ///
    /// server は identity を接続につき 1 回しか送らない。 接続は accept を回し続けて
    /// identity を受け取っておくので、 呼ぶ時期によらず同じ値が返る。 同時に呼んでも
    /// 全員が同じ値を受け取る。 他の server 起点 stream (`FeedAcceptor`) と奪い合わない。
    ///
    /// `timeout` (既定 5 秒) 以内に identity が届かなければ `UnisonError.timeout`。
    /// nil を渡すと期限を付けない。 期限や cancel で戻っても受け取りは続くので、
    /// あとから届けば次の呼び出しで読める。
    public func serverIdentity(
        timeout: Duration? = UnisonClient.defaultIdentityTimeout
    ) async throws -> ServerIdentity {
        if let identity { return identity }
        if let identityFailure { throw identityFailure }
        guard !isDisconnected else { throw UnisonError.notConnected }
        return try await withTimeout(timeout) { [weak self] in
            guard let self else { throw UnisonError.notConnected }
            return try await self.awaitIdentity()
        }
    }

    /// identity が届くのを待つ。 Task の cancel で `CancellationError`。
    private func awaitIdentity() async throws -> ServerIdentity {
        let id = nextIdentityWaiterID
        nextIdentityWaiterID += 1
        return try await withTaskCancellationHandler {
            try await withCheckedThrowingContinuation { cont in
                if let identity {
                    cont.resume(returning: identity)
                } else if let identityFailure {
                    cont.resume(throwing: identityFailure)
                } else if isDisconnected {
                    cont.resume(throwing: UnisonError.notConnected)
                } else if Task.isCancelled {
                    cont.resume(throwing: CancellationError())
                } else {
                    identityWaiters.append((id, cont))
                }
            }
        } onCancel: {
            Task { await self.cancelIdentityWaiter(id) }
        }
    }

    private func cancelIdentityWaiter(_ id: UInt64) {
        if let index = identityWaiters.firstIndex(where: { $0.id == id }) {
            identityWaiters.remove(at: index).cont.resume(throwing: CancellationError())
        }
    }

    private func resolveIdentity(_ result: Result<ServerIdentity, any Error>) {
        guard identity == nil, identityFailure == nil else { return }
        switch result {
        case .success(let value):
            identity = value
        case .failure(let error):
            identityFailure = error
        }
        let waiters = identityWaiters
        identityWaiters.removeAll()
        for waiter in waiters {
            waiter.cont.resume(with: result)
        }
    }

    /// 宣言 frame を読み終えた server 起点 stream を振り分ける。
    private func route(_ message: Protocol_ProtocolMessage, stream: any ChannelStream, rest: FrameReader) async {
        guard !isDisconnected else {
            await stream.close()
            return
        }
        if message.method == IdentityHandshake.method {
            await stream.close()
            resolveIdentity(Result { try IdentityHandshake.parse(message.payload) })
            return
        }
        guard let entry = serverChannels[message.method] else {
            // 受け口の無い channel (= Rust と同じく捨てる)。
            await stream.close()
            return
        }
        let server = ServerStream(channel: message.method, stream: stream, reader: rest)
        serverStreams.removeAll { $0.stream == nil }
        serverStreams.append(WeakServerStream(stream: server))
        await entry.inbox.push(server)
    }

    /// transport が accept を終えた (= 接続が閉じた)。 identity はもう届かない。
    private func acceptEnded() {
        resolveIdentity(.failure(UnisonError.notConnected))
    }

    /// server 起点 `name` の受け口を登録する (`FeedAcceptor.register`)。
    /// 切れた接続では、 登録した時点で受け口を閉じる。
    func registerServerChannel(_ name: String) async -> (token: UInt64, inbox: ServerChannelInbox) {
        let token = nextServerChannelToken
        nextServerChannelToken += 1
        let inbox = ServerChannelInbox()
        let previous = serverChannels[name]
        if isDisconnected {
            await inbox.finish()
        } else {
            serverChannels[name] = (token, inbox)
        }
        await previous?.inbox.finish()
        return (token, inbox)
    }

    /// 登録を外す (= 以降に届いた同名の stream は閉じる)。 別の登録に置き換わっていたら何もしない。
    func unregisterServerChannel(_ name: String, token: UInt64) async {
        guard let entry = serverChannels[name], entry.token == token else { return }
        serverChannels[name] = nil
        await entry.inbox.finish()
    }

    /// stream channel を開く (= 新 stream → `__channel:{name}` open → open_ack 待ち)。
    ///
    /// `timeout` (既定 5 秒) 以内に server が応えなければ `UnisonError.timeout`。
    /// nil を渡すと期限を付けない。 開けなかった場合 (拒否 / 期限 / cancel) は、
    /// 途中まで開いた stream を閉じる。
    public func openChannel<M: StreamChannelMeta>(
        _ meta: M,
        timeout: Duration? = UnisonClient.defaultOpenTimeout
    ) async throws -> StreamChannel<M> {
        _ = meta
        return StreamChannel(core: try await openCore(name: M.name, timeout: timeout))
    }

    /// 名前だけで stream channel を開く (= 型付きの `StreamChannelMeta` を持たない channel、
    /// payload を自分で encode / decode する channel 用)。 期限と後始末は `openChannel` と同じ。
    public func openRawChannel(
        _ name: String,
        timeout: Duration? = UnisonClient.defaultOpenTimeout
    ) async throws -> RawStreamChannel {
        RawStreamChannel(core: try await openCore(name: name, timeout: timeout))
    }

    private func openCore(name: String, timeout: Duration?) async throws -> StreamChannelCore {
        guard !isDisconnected else { throw UnisonError.notConnected }
        let transport = self.transport
        return try await withTimeout(timeout) {
            let stream = try await transport.openStream()
            let core = StreamChannelCore(name: name, stream: stream)
            await core.start()
            do {
                try await core.open()
            } catch {
                await core.close()
                throw error
            }
            return core
        }
    }

    /// credential を提示して connection を認証する (= connection-level authN、 v1.4.0)。
    ///
    /// `unison.auth` channel を open して `Authenticate` request を 1 回送り、 server の
    /// verifier 結果を待つ。`ok == false` (= 拒否) なら `UnisonError.authenticationDenied`
    /// を throw する。認証成功後は server 側がこの connection の principal を立てるので、
    /// 以降 open する channel は per-message gate を通過できる。**他 channel を open する前に
    /// 呼ぶこと**。
    ///
    /// server が `enable_auth` 未設定なら `unison.auth` が未登録で open が reject される。
    /// 設計: `design/connection-auth.md` §5.8。
    public func authenticate(_ credential: [UInt8]) async throws {
        let channel = try await openChannel(AuthChannelMeta())
        let result: AuthResult
        do {
            result = try await channel.request(AuthenticateRequest(credential: credential))
        } catch {
            await channel.close()
            throw error
        }
        await channel.close()
        guard result.ok else {
            throw UnisonError.authenticationDenied
        }
    }

    /// datagram channel を開く。
    public func openDatagramChannel<M: DatagramChannelMeta>(_ meta: M) async throws -> DatagramChannel<M> {
        _ = meta
        // TODO(next pass): datagram channel 登録 + channelId 紐づけ (QUIC datagram)。
        return DatagramChannel(name: M.name)
    }

    /// 接続を切断する。 開いている channel の stream も閉じる。 何度呼んでもよい。
    public func disconnect() async {
        await finish(reason: nil)
        await transport.close()
    }

    /// transport が閉じた (= 相手からの切断 / 経路の失敗)。
    private func transportClosed(reason: String?) async {
        guard !isDisconnected else { return }
        await finish(reason: reason)
        await transport.close()
    }

    /// 接続の終わり。 待っている identity / 受け口を起こし、 渡した server stream を閉じる。
    private func finish(reason: String?) async {
        guard !isDisconnected else { return }
        isDisconnected = true
        acceptLoop?.cancel()
        eventSink.yield(.disconnected(reason: reason))
        eventSink.finish()
        let waiters = identityWaiters
        identityWaiters.removeAll()
        for waiter in waiters {
            waiter.cont.resume(throwing: UnisonError.notConnected)
        }
        let inboxes = serverChannels.values.map(\.inbox)
        serverChannels.removeAll()
        let streams = serverStreams.compactMap(\.stream)
        serverStreams.removeAll()
        for inbox in inboxes {
            await inbox.finish()
        }
        for stream in streams {
            await stream.close()
        }
    }
}
