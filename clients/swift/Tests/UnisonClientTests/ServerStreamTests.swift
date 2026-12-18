import Foundation
import Testing
@testable import UnisonClient

// server 起点 stream の振り分け (= Rust `client_accept_bi_loop` の Swift 版)。
//
// Connection は接続のあいだ accept を回し続け、 先頭 frame の method で振り分ける:
// `__identity` → serverIdentity()、 登録済みの channel 名 → FeedAcceptor、 それ以外 → 閉じる。
// 宣言 frame と後続 frame が同じ chunk に乗っても、 後続を 1 byte も落とさないこと。

private func update(_ text: String) -> Data {
    protocolFrame(method: "Update", payload: Data(text.utf8))
}

struct ServerStreamTests {
    /// feed が identity より先に届いても、 両方がそれぞれの受け手に届く。
    /// 宣言 frame と Update が 1 chunk に同居していても、 Update は残る。
    @Test func feedBeforeIdentityBothDelivered() async throws {
        let transport = ControlledTransport()
        let conn = Connection(transport: transport)
        let acceptor = await FeedAcceptor.register(on: conn, channel: "feed")

        await transport.pushServerStream(chunks: [declarationFrame("feed") + update("u1")])
        await transport.pushIdentity()

        let feed = try await finishes { try await acceptor.wait() }
        #expect(feed.channel == "feed")
        let first = try await finishes { try await feed.next() }
        #expect(first?.method == "Update")
        #expect(first?.payload == Data("u1".utf8))
        let identity = try await finishes { try await conn.serverIdentity() }
        #expect(identity.name == "stub")
    }

    /// identity が先、 feed が後でも両方届く。 wait は stream が届く前から待てる。
    @Test func identityBeforeFeedBothDelivered() async throws {
        let transport = ControlledTransport()
        let conn = Connection(transport: transport)
        let acceptor = await FeedAcceptor.register(on: conn, channel: "feed")
        let waiting = Task { try await acceptor.wait() }

        await transport.pushIdentity()
        let identity = try await finishes { try await conn.serverIdentity() }
        #expect(identity.name == "stub")

        try await Task.sleep(for: .milliseconds(20))
        await transport.pushServerStream(chunks: [declarationFrame("feed"), update("u1")])
        let feed = try await finishes { try await waiting.value }
        let first = try await finishes { try await feed.next() }
        #expect(first?.payload == Data("u1".utf8))
    }

    /// frame の切れ目と chunk の切れ目が合わなくても、 後続 frame を組み立て直す。
    @Test func declarationAndPartialUpdateInOneChunk() async throws {
        let transport = ControlledTransport()
        let conn = Connection(transport: transport)
        let acceptor = await FeedAcceptor.register(on: conn, channel: "feed")

        let first = update("u1")
        let second = update("u2")
        let bytes = declarationFrame("feed") + first + second
        let cut = declarationFrame("feed").count + 3
        let server = await transport.pushServerStream(chunks: [
            bytes.prefix(cut), bytes.dropFirst(cut).prefix(first.count),
        ])

        let feed = try await finishes { try await acceptor.wait() }
        let a = try await finishes { try await feed.next() }
        #expect(a?.payload == Data("u1".utf8))
        try await server.send(Data(bytes.dropFirst(cut + first.count)))
        let b = try await finishes { try await feed.next() }
        #expect(b?.payload == Data("u2".utf8))
    }

    /// Join の応答より先に feed と Update が届いても (= 登録だけ済んでいて、 まだ
    /// wait していない)、 FeedAcceptor が預かっていて取りこぼさない。
    @Test func feedArrivingBeforeWaitIsKept() async throws {
        let transport = ControlledTransport()
        let conn = Connection(transport: transport)
        let acceptor = await FeedAcceptor.register(on: conn, channel: "feed")

        await transport.pushServerStream(chunks: [declarationFrame("feed") + update("early")])
        try await Task.sleep(for: .milliseconds(50))

        let feed = try await finishes { try await acceptor.wait() }
        let first = try await finishes { try await feed.next() }
        #expect(first?.payload == Data("early".utf8))
    }

    /// 登録されていない channel の stream は閉じる (identity の受け手も奪わない)。
    @Test func unregisteredChannelStreamIsClosed() async throws {
        let transport = ControlledTransport()
        let conn = Connection(transport: transport)

        let server = await transport.pushServerStream(chunks: [declarationFrame("ghost")])
        #expect(await eventually { transport.acceptedClosed(0) })
        _ = server
        await transport.pushIdentity()
        let identity = try await finishes { try await conn.serverIdentity() }
        #expect(identity.name == "stub")
    }

    /// 1 回受け取った FeedAcceptor に 2 本目が来たら閉じる (= Rust と同じく 1 本だけ)。
    @Test func secondFeedStreamIsClosed() async throws {
        let transport = ControlledTransport()
        let conn = Connection(transport: transport)
        let acceptor = await FeedAcceptor.register(on: conn, channel: "feed")
        await transport.pushServerStream(chunks: [declarationFrame("feed")])
        _ = try await finishes { try await acceptor.wait() }

        await transport.pushServerStream(chunks: [declarationFrame("feed")])
        #expect(await eventually { transport.acceptedClosed(1) })
    }

    /// 接続が切れたら、 待っている wait は速やかに notConnected で戻る。
    @Test func disconnectReleasesWaitingAcceptor() async throws {
        let transport = ControlledTransport()
        let conn = Connection(transport: transport)
        let acceptor = await FeedAcceptor.register(on: conn, channel: "feed")
        let waiting = Task { try await acceptor.wait(timeout: nil) }
        try await Task.sleep(for: .milliseconds(20))

        await conn.disconnect()
        await #expect(throws: UnisonError.self) {
            _ = try await finishes { try await waiting.value }
        }
    }

    /// 相手からの切断でも、 待っている wait は戻る。
    @Test func remoteCloseReleasesWaitingAcceptor() async throws {
        let transport = ControlledTransport()
        let conn = Connection(transport: transport)
        let acceptor = await FeedAcceptor.register(on: conn, channel: "feed")
        let waiting = Task { try await acceptor.wait(timeout: nil) }
        try await Task.sleep(for: .milliseconds(20))

        await transport.simulateRemoteClose(reason: "gone")
        await #expect(throws: UnisonError.self) {
            _ = try await finishes { try await waiting.value }
        }
    }

    /// 切れた接続に登録しても、 wait は待たずに notConnected で戻る。
    @Test func registerAfterDisconnectFailsFast() async throws {
        let conn = Connection(transport: ControlledTransport())
        await conn.disconnect()
        let acceptor = await FeedAcceptor.register(on: conn, channel: "feed")
        await #expect(throws: UnisonError.self) {
            _ = try await finishes { try await acceptor.wait(timeout: nil) }
        }
    }

    /// wait は期限で timeout になる。
    @Test func waitTimesOut() async throws {
        let conn = Connection(transport: ControlledTransport())
        let acceptor = await FeedAcceptor.register(on: conn, channel: "feed")
        do {
            _ = try await finishes { try await acceptor.wait(timeout: .milliseconds(50)) }
            Issue.record("期限を過ぎても戻った")
        } catch UnisonError.timeout {
            // 期待どおり
        }
    }

    /// 受け取った server stream は、 接続が切れたら next() が nil で終わる。
    @Test func deliveredStreamEndsOnDisconnect() async throws {
        let transport = ControlledTransport()
        let conn = Connection(transport: transport)
        let acceptor = await FeedAcceptor.register(on: conn, channel: "feed")
        await transport.pushServerStream(chunks: [declarationFrame("feed")])
        let feed = try await finishes { try await acceptor.wait() }
        let reading = Task { try await feed.next() }
        try await Task.sleep(for: .milliseconds(20))

        await conn.disconnect()
        let got = try await finishes { try await reading.value }
        #expect(got == nil)
    }

    /// server stream へ送った frame は server 端に届く (= 双方向 stream)。
    @Test func serverStreamCanSend() async throws {
        let transport = ControlledTransport()
        let conn = Connection(transport: transport)
        let acceptor = await FeedAcceptor.register(on: conn, channel: "feed")
        let server = await transport.pushServerStream(chunks: [declarationFrame("feed")])
        let feed = try await finishes { try await acceptor.wait() }

        var msg = Protocol_ProtocolMessage()
        msg.method = "Hello"
        msg.msgType = .event
        try await feed.send(msg)
        let bytes = try await finishes { try await server.receive() }
        #expect(bytes == protocolFrame(method: "Hello"))
        await feed.close()
    }
}
