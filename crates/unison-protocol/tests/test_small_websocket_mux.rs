//! WebSocket Mux (`network::websocket`) の Small テスト。
//!
//! 実 I/O を使わず、 `futures_channel::mpsc` の in-memory Stream / Sink で
//! [`WebSocketMuxConn`] を駆動する。 2 種類の harness を使い分ける:
//!
//! - **mux ⇄ mux** ([`mux_pair`]): client 役と server 役の mux を直結し、
//!   `UnisonConn` の振る舞い (= half-close / 並行 bi-stream / datagram) を見る。
//! - **mux ⇄ raw peer** ([`raw_peer`]): 片側を test が 1 frame ずつ手で読み書きし、
//!   wire 仕様 (= tag / stream id の偶奇 / chunk 境界) と異常系
//!   (= 不正 tag / 反対偶奇の OPEN / 上限超過) を byte 単位で検証する。
//!
//! wire 仕様: `design/websocket-mux.md`

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_channel::mpsc;
use futures_util::StreamExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use unison::network::UnisonConn;
use unison::network::websocket::{
    MAX_CONCURRENT_PEER_STREAMS, MAX_DATAGRAM_SIZE, MAX_MUX_FRAME_SIZE, MuxRole,
    RECV_CHUNK_OVERHEAD, STREAM_RECV_BUFFER_LIMIT, WebSocketMuxConn,
};

const TAG_OPEN: u8 = 0x01;
const TAG_DATA: u8 = 0x02;
const TAG_FIN: u8 = 0x03;
const TAG_STOP: u8 = 0x04;
const TAG_DATAGRAM: u8 = 0x05;

/// 待ちが永久 hang しないための上限 (= 失敗時に test を落とす)。
const WAIT: Duration = Duration::from_secs(5);

fn addr() -> SocketAddr {
    "[::1]:443".parse().unwrap()
}

/// `tag + stream_id(u32 BE) + payload` の frame を組む。
fn frame(tag: u8, id: u32, payload: &[u8]) -> Bytes {
    let mut v = Vec::with_capacity(5 + payload.len());
    v.push(tag);
    v.extend_from_slice(&id.to_be_bytes());
    v.extend_from_slice(payload);
    Bytes::from(v)
}

/// frame を `(tag, stream_id, payload)` に分解する (= datagram は id 無し)。
fn parse(f: &Bytes) -> (u8, Option<u32>, Bytes) {
    let tag = f[0];
    if tag == TAG_DATAGRAM {
        return (tag, None, f.slice(1..));
    }
    let id = u32::from_be_bytes([f[1], f[2], f[3], f[4]]);
    (tag, Some(id), f.slice(5..))
}

/// test が手で操る peer。 `to_mux` で mux へ frame を流し込み、 `from_mux` で
/// mux が送った frame を 1 件ずつ受け取る。
struct RawPeer {
    to_mux: mpsc::UnboundedSender<Result<Bytes, io::Error>>,
    from_mux: mpsc::UnboundedReceiver<Bytes>,
}

impl RawPeer {
    fn send(&self, f: Bytes) {
        self.to_mux.unbounded_send(Ok(f)).expect("mux reader alive");
    }

    /// mux が送った次の frame。 transport が閉じられたら `None`。
    async fn next(&mut self) -> Option<Bytes> {
        tokio::time::timeout(WAIT, self.from_mux.next())
            .await
            .expect("mux から frame が届かない (timeout)")
    }

    /// mux が transport (= 送信側) を閉じるまで frame を読み捨てる。
    async fn expect_closed(&mut self) {
        while self.next().await.is_some() {}
    }
}

fn raw_peer(role: MuxRole) -> (WebSocketMuxConn, RawPeer) {
    let (to_mux, incoming) = mpsc::unbounded::<Result<Bytes, io::Error>>();
    let (outgoing, from_mux) = mpsc::unbounded::<Bytes>();
    let conn = WebSocketMuxConn::new(incoming, outgoing, addr(), role);
    (conn, RawPeer { to_mux, from_mux })
}

/// client 役と server 役の mux を in-memory で直結する。
fn mux_pair() -> (WebSocketMuxConn, WebSocketMuxConn) {
    let (c2s_tx, c2s_rx) = mpsc::unbounded::<Bytes>();
    let (s2c_tx, s2c_rx) = mpsc::unbounded::<Bytes>();
    let client = WebSocketMuxConn::new(
        s2c_rx.map(Ok::<Bytes, io::Error>),
        c2s_tx,
        addr(),
        MuxRole::Client,
    );
    let server = WebSocketMuxConn::new(
        c2s_rx.map(Ok::<Bytes, io::Error>),
        s2c_tx,
        addr(),
        MuxRole::Server,
    );
    (client, server)
}

async fn within<T>(fut: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(WAIT, fut)
        .await
        .expect("operation timed out")
}

// ─────────────────────────────────────────
// wire 仕様 (= byte 単位)
// ─────────────────────────────────────────

/// client の open_bi は偶数 id (0, 2, 4…) を使い、 OPEN → DATA → FIN の順に
/// 仕様どおりの byte 列を送る。
#[tokio::test]
async fn client_open_write_finish_emits_spec_frames_with_even_ids() {
    let (conn, mut peer) = raw_peer(MuxRole::Client);

    let (mut s0, _r0) = within(conn.open_bi()).await.unwrap();
    let (_s2, _r2) = within(conn.open_bi()).await.unwrap();

    s0.write_all(b"hello").await.unwrap();
    s0.finish().await.unwrap();

    assert_eq!(peer.next().await.unwrap(), frame(TAG_OPEN, 0, &[]));
    assert_eq!(peer.next().await.unwrap(), frame(TAG_OPEN, 2, &[]));
    assert_eq!(peer.next().await.unwrap(), frame(TAG_DATA, 0, b"hello"));
    assert_eq!(peer.next().await.unwrap(), frame(TAG_FIN, 0, &[]));
}

/// server の open_bi は奇数 id (1, 3, 5…) を使う (= 接続直後の `__identity`
/// stream が client 開設の stream と衝突しない)。
#[tokio::test]
async fn server_open_bi_uses_odd_ids() {
    let (conn, mut peer) = raw_peer(MuxRole::Server);
    let _a = within(conn.open_bi()).await.unwrap();
    let _b = within(conn.open_bi()).await.unwrap();
    assert_eq!(peer.next().await.unwrap(), frame(TAG_OPEN, 1, &[]));
    assert_eq!(peer.next().await.unwrap(), frame(TAG_OPEN, 3, &[]));
}

/// 大きな write は 1 frame が [`MAX_MUX_FRAME_SIZE`] を超えないよう分割され、
/// 受け手は順序どおりに元の byte 列を復元できる。
#[tokio::test]
async fn large_write_is_chunked_within_frame_limit_and_reassembles() {
    let (conn, mut peer) = raw_peer(MuxRole::Client);
    let (mut send, _recv) = within(conn.open_bi()).await.unwrap();

    // frame 上限の 3 倍 (= 分割しなければ必ず上限を超える)。
    let payload: Vec<u8> = (0..3 * MAX_MUX_FRAME_SIZE as u32)
        .map(|i| (i % 251) as u8)
        .collect();
    let expected = payload.clone();
    let writer = tokio::spawn(async move {
        send.write_all(&payload).await.unwrap();
        send.finish().await.unwrap();
    });

    assert_eq!(parse(&peer.next().await.unwrap()).0, TAG_OPEN);
    let mut got = Vec::new();
    loop {
        let f = peer.next().await.unwrap();
        assert!(
            f.len() <= MAX_MUX_FRAME_SIZE,
            "frame が上限超過: {}",
            f.len()
        );
        match parse(&f) {
            (TAG_DATA, Some(0), p) => got.extend_from_slice(&p),
            (TAG_FIN, Some(0), _) => break,
            other => panic!("unexpected frame: {other:?}"),
        }
    }
    writer.await.unwrap();
    assert_eq!(got, expected);
}

/// finish せずに send 側を drop しても FIN が送られる (= quinn と同じく暗黙 finish)。
#[tokio::test]
async fn dropping_send_without_finish_emits_fin() {
    let (conn, mut peer) = raw_peer(MuxRole::Client);
    let (send, _recv) = within(conn.open_bi()).await.unwrap();
    drop(send);
    assert_eq!(peer.next().await.unwrap(), frame(TAG_OPEN, 0, &[]));
    assert_eq!(peer.next().await.unwrap(), frame(TAG_FIN, 0, &[]));
}

/// 空 payload の DATA は no-op (= 受け手に 0 byte read = EOF を誤配しない)。
#[tokio::test]
async fn empty_data_frame_is_ignored() {
    let (conn, peer) = raw_peer(MuxRole::Server);
    peer.send(frame(TAG_OPEN, 0, &[]));
    peer.send(frame(TAG_DATA, 0, &[]));
    peer.send(frame(TAG_DATA, 0, b"x"));
    peer.send(frame(TAG_FIN, 0, &[]));

    let (_send, mut recv) = within(conn.accept_bi()).await.unwrap();
    let mut buf = Vec::new();
    within(recv.read_to_end(&mut buf)).await.unwrap();
    assert_eq!(buf, b"x");
}

// ─────────────────────────────────────────
// mux ⇄ mux の振る舞い
// ─────────────────────────────────────────

/// half-close: client が FIN した後も server → client 方向の送信は続けられる。
#[tokio::test]
async fn half_close_keeps_reverse_direction_open() {
    let (client, server) = mux_pair();

    let (mut c_send, mut c_recv) = within(client.open_bi()).await.unwrap();
    c_send.write_all(b"ping").await.unwrap();
    c_send.finish().await.unwrap();

    let (mut s_send, mut s_recv) = within(server.accept_bi()).await.unwrap();
    let mut req = Vec::new();
    within(s_recv.read_to_end(&mut req)).await.unwrap();
    assert_eq!(req, b"ping");

    // client 側の FIN を受け取った後で応答を書く (= 反対方向は生きている)。
    s_send.write_all(b"pong").await.unwrap();
    s_send.finish().await.unwrap();

    let mut resp = Vec::new();
    within(c_recv.read_to_end(&mut resp)).await.unwrap();
    assert_eq!(resp, b"pong");
}

/// 並行する多数の bi-stream が互いに混線せず echo される。
#[tokio::test]
async fn concurrent_bi_streams_do_not_interleave() {
    let (client, server) = mux_pair();
    let server = Arc::new(server);

    let echo = {
        let server = Arc::clone(&server);
        tokio::spawn(async move {
            while let Ok((mut send, mut recv)) = server.accept_bi().await {
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    recv.read_to_end(&mut buf).await.unwrap();
                    send.write_all(&buf).await.unwrap();
                    send.finish().await.unwrap();
                });
            }
        })
    };

    let client = Arc::new(client);
    let mut tasks = Vec::new();
    for i in 0..32u32 {
        let client = Arc::clone(&client);
        tasks.push(tokio::spawn(async move {
            let (mut send, mut recv) = client.open_bi().await.unwrap();
            // chunk (64 KiB) を跨ぐ大きさにして、 stream 間で frame が交互に
            // 並んでも正しく組み直せることを見る。
            let body: Vec<u8> = format!("stream-{i:02}-").repeat(20_000).into_bytes();
            send.write_all(&body).await.unwrap();
            send.finish().await.unwrap();
            let mut got = Vec::new();
            recv.read_to_end(&mut got).await.unwrap();
            assert_eq!(got, body, "stream {i} の echo が混線した");
        }));
    }
    for t in tasks {
        within(t).await.unwrap();
    }
    echo.abort();
}

/// datagram は両方向に届き、 上限を超える datagram の送信はエラーになる。
#[tokio::test]
async fn datagrams_flow_both_ways_and_oversize_is_rejected() {
    let (client, server) = mux_pair();

    client.send_datagram(Bytes::from_static(b"c2s")).unwrap();
    assert_eq!(within(server.recv_datagram()).await.unwrap(), "c2s");

    server.send_datagram(Bytes::from_static(b"s2c")).unwrap();
    assert_eq!(within(client.recv_datagram()).await.unwrap(), "s2c");

    let oversize = Bytes::from(vec![0u8; MAX_DATAGRAM_SIZE + 1]);
    assert!(client.send_datagram(oversize).is_err());
}

/// datagram の wire 形式は `[0x05, ...payload]` (= stream id を持たない)。
#[tokio::test]
async fn datagram_wire_format_has_no_stream_id() {
    let (conn, mut peer) = raw_peer(MuxRole::Client);
    conn.send_datagram(Bytes::from_static(b"dg")).unwrap();
    assert_eq!(
        peer.next().await.unwrap(),
        Bytes::from_static(&[TAG_DATAGRAM, b'd', b'g'])
    );
    peer.send(Bytes::from_static(&[TAG_DATAGRAM, b'o', b'k']));
    assert_eq!(within(conn.recv_datagram()).await.unwrap(), "ok");
}

/// `UnisonRecv::stop` は STOP frame を送り、 STOP を受けた側の write は失敗する。
#[tokio::test]
async fn stop_sends_stop_frame_and_peer_write_fails() {
    let (client, server) = mux_pair();

    let (mut c_send, _c_recv) = within(client.open_bi()).await.unwrap();
    c_send.write_all(b"first").await.unwrap();

    let (_s_send, mut s_recv) = within(server.accept_bi()).await.unwrap();
    s_recv.stop().unwrap();

    // STOP が client に届けば、 以降の write は BrokenPipe で失敗する。
    within(async {
        loop {
            match c_send.write_all(b"more").await {
                Ok(()) => tokio::time::sleep(Duration::from_millis(5)).await,
                Err(e) => {
                    assert_eq!(e.kind(), io::ErrorKind::BrokenPipe);
                    break;
                }
            }
        }
    })
    .await;
}

/// raw peer から見た STOP の wire 形式。
#[tokio::test]
async fn stop_wire_format() {
    let (conn, mut peer) = raw_peer(MuxRole::Server);
    peer.send(frame(TAG_OPEN, 0, &[]));
    let (_send, mut recv) = within(conn.accept_bi()).await.unwrap();
    recv.stop().unwrap();
    assert_eq!(peer.next().await.unwrap(), frame(TAG_STOP, 0, &[]));
}

/// 接続を close すると相手側の待機 (accept / read / datagram) が全て終わる。
#[tokio::test]
async fn close_terminates_all_waiters_on_both_sides() {
    let (client, server) = mux_pair();

    let (_c_send, mut c_recv) = within(client.open_bi()).await.unwrap();
    let (_s_send, mut s_recv) = within(server.accept_bi()).await.unwrap();

    client.close(0, b"bye");

    // 自分側: open は即エラー、 read はエラー
    assert!(within(client.open_bi()).await.is_err());
    let mut buf = [0u8; 8];
    assert!(within(c_recv.read(&mut buf)).await.is_err());

    // 相手側: transport が終わり、 待機が全て解ける
    assert!(within(server.accept_bi()).await.is_err());
    assert!(within(server.recv_datagram()).await.is_err());
    assert!(within(s_recv.read(&mut buf)).await.is_err());
}

/// 接続 handle を drop すると transport が閉じられる (= task / socket を残さない)。
#[tokio::test]
async fn dropping_conn_closes_transport() {
    let (conn, mut peer) = raw_peer(MuxRole::Client);
    drop(conn);
    peer.expect_closed().await;
}

// ─────────────────────────────────────────
// 異常系 (= protocol violation は接続ごと閉じる)
// ─────────────────────────────────────────

/// protocol violation の後、 待機タスクが全て解け transport も閉じられることを確かめる。
async fn assert_connection_torn_down(conn: &WebSocketMuxConn, peer: &mut RawPeer) {
    assert!(within(conn.accept_bi()).await.is_err());
    assert!(within(conn.recv_datagram()).await.is_err());
    assert!(within(conn.open_bi()).await.is_err());
    peer.expect_closed().await;
}

#[tokio::test]
async fn unknown_tag_closes_connection() {
    let (conn, mut peer) = raw_peer(MuxRole::Server);
    peer.send(Bytes::from_static(&[0x7f, 0, 0, 0, 0]));
    assert_connection_torn_down(&conn, &mut peer).await;
}

#[tokio::test]
async fn empty_frame_closes_connection() {
    let (conn, mut peer) = raw_peer(MuxRole::Server);
    peer.send(Bytes::new());
    assert_connection_torn_down(&conn, &mut peer).await;
}

#[tokio::test]
async fn truncated_stream_frame_closes_connection() {
    let (conn, mut peer) = raw_peer(MuxRole::Server);
    peer.send(Bytes::from_static(&[TAG_OPEN, 0, 0]));
    assert_connection_torn_down(&conn, &mut peer).await;
}

/// server は client 開設 = 偶数 id のみを受け付ける。 奇数 id の OPEN は違反。
#[tokio::test]
async fn opposite_parity_open_closes_connection() {
    let (conn, mut peer) = raw_peer(MuxRole::Server);
    peer.send(frame(TAG_OPEN, 1, &[]));
    assert_connection_torn_down(&conn, &mut peer).await;
}

/// client 側も同様に、 server 開設 = 奇数 id 以外の OPEN を拒否する。
#[tokio::test]
async fn client_rejects_even_open_from_server() {
    let (conn, mut peer) = raw_peer(MuxRole::Client);
    peer.send(frame(TAG_OPEN, 2, &[]));
    assert_connection_torn_down(&conn, &mut peer).await;
}

/// 同じ id (= 単調増加でない) の OPEN の再送は違反。
#[tokio::test]
async fn reused_stream_id_closes_connection() {
    let (conn, mut peer) = raw_peer(MuxRole::Server);
    peer.send(frame(TAG_OPEN, 4, &[]));
    let _first = within(conn.accept_bi()).await.unwrap();
    peer.send(frame(TAG_OPEN, 4, &[]));
    assert_connection_torn_down(&conn, &mut peer).await;
}

/// 開かれていない stream への DATA は違反 (= OPEN 省略の暗黙開設は認めない)。
#[tokio::test]
async fn data_for_never_opened_stream_closes_connection() {
    let (conn, mut peer) = raw_peer(MuxRole::Server);
    peer.send(frame(TAG_DATA, 0, b"x"));
    assert_connection_torn_down(&conn, &mut peer).await;
}

/// 上限を超える frame は違反。
#[tokio::test]
async fn oversized_frame_closes_connection() {
    let (conn, mut peer) = raw_peer(MuxRole::Server);
    peer.send(frame(TAG_OPEN, 0, &[]));
    peer.send(frame(TAG_DATA, 0, &vec![0u8; MAX_MUX_FRAME_SIZE]));
    assert_connection_torn_down(&conn, &mut peer).await;
}

/// transport のエラー終端でも待機タスクがリークせず全て解ける。
#[tokio::test]
async fn transport_error_terminates_pending_reads() {
    let (conn, mut peer) = raw_peer(MuxRole::Server);
    peer.send(frame(TAG_OPEN, 0, &[]));
    let (_send, mut recv) = within(conn.accept_bi()).await.unwrap();

    let reader = tokio::spawn(async move {
        let mut buf = [0u8; 4];
        recv.read(&mut buf).await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    peer.to_mux
        .unbounded_send(Err(io::Error::other("tcp reset")))
        .unwrap();

    assert!(within(reader).await.unwrap().is_err());
    assert_connection_torn_down(&conn, &mut peer).await;
}

/// 上限を超えて開かれた peer stream は STOP + FIN で拒否され、 接続は生き続ける。
#[tokio::test]
async fn peer_streams_beyond_concurrency_limit_are_stopped() {
    let (conn, mut peer) = raw_peer(MuxRole::Server);
    let limit = MAX_CONCURRENT_PEER_STREAMS as u32;
    for i in 0..limit {
        peer.send(frame(TAG_OPEN, i * 2, &[]));
    }
    let over = limit * 2;
    peer.send(frame(TAG_OPEN, over, &[]));
    // STOP で相手の write を止め、 FIN で相手の read を解く。
    assert_eq!(peer.next().await.unwrap(), frame(TAG_STOP, over, &[]));
    assert_eq!(peer.next().await.unwrap(), frame(TAG_FIN, over, &[]));

    // 拒否後も接続は健全: 既存 stream は accept できる。
    let (_send, _recv) = within(conn.accept_bi()).await.unwrap();
}

/// stream の受信バッファが上限を超えたら、 その stream だけが reset される
/// (= STOP を送り、 読み手はエラーを受ける)。 他の stream と接続は生きている。
#[tokio::test]
async fn stream_receive_buffer_overflow_resets_only_that_stream() {
    let (conn, mut peer) = raw_peer(MuxRole::Server);
    peer.send(frame(TAG_OPEN, 0, &[]));
    peer.send(frame(TAG_OPEN, 2, &[]));
    let (_send0, mut recv0) = within(conn.accept_bi()).await.unwrap();
    let (_send2, mut recv2) = within(conn.accept_bi()).await.unwrap();

    // 読まずに上限を超えるまで stream 0 へ流し込む。
    let chunk = vec![7u8; MAX_MUX_FRAME_SIZE - 5];
    let frames = STREAM_RECV_BUFFER_LIMIT / chunk.len() + 1;
    for _ in 0..frames {
        peer.send(frame(TAG_DATA, 0, &chunk));
    }
    assert_eq!(peer.next().await.unwrap(), frame(TAG_STOP, 0, &[]));

    // stream 0 は読めば最終的にエラーへ到達する。
    let mut sink = Vec::new();
    assert!(within(recv0.read_to_end(&mut sink)).await.is_err());

    // stream 2 は無傷。
    peer.send(frame(TAG_DATA, 2, b"alive"));
    peer.send(frame(TAG_FIN, 2, &[]));
    let mut buf = Vec::new();
    within(recv2.read_to_end(&mut buf)).await.unwrap();
    assert_eq!(buf, b"alive");
}

// ─────────────────────────────────────────
// ProtocolServer との結合 (= serve_connection、 実 I/O なし)
// ─────────────────────────────────────────

mod serve_connection {
    use super::*;
    use unison::ProtocolServer;
    use unison::network::frame::{FRAME_TYPE_PROTOCOL, read_typed_frame, write_typed_frame};
    use unison::network::{MessageType, ProtocolMessage, UnisonChannel, UnisonStream};
    use unison::packet::UnisonPacket;

    /// stream から PROTOCOL frame を 1 本読んで `ProtocolMessage` にする。
    async fn read_message(recv: &mut unison::network::conn::BoxUnisonRecv) -> ProtocolMessage {
        let (ty, body) = within(read_typed_frame(recv)).await.unwrap();
        assert_eq!(ty, FRAME_TYPE_PROTOCOL);
        ProtocolMessage::from_frame(&UnisonPacket::from_bytes(&body).unwrap()).unwrap()
    }

    /// WebSocket Mux 経由の接続も、 raw QUIC / WebTransport と同じ
    /// `handle_connection` で捌かれる: 奇数 id の `__identity` stream が届き、
    /// 偶数 id で開いた channel で request / response が成立する。
    #[tokio::test]
    async fn mux_connection_gets_identity_and_serves_channels() {
        let server = Arc::new(ProtocolServer::with_identity("ws-test", "0.0.0", "test"));
        server
            .register_channel("echo", |_ctx, stream| async move {
                let channel: UnisonChannel = UnisonChannel::new(stream);
                loop {
                    let msg = match channel.recv().await {
                        Ok(m) => m,
                        Err(e) if e.is_normal_close() => return Ok(()),
                        Err(e) => return Err(e),
                    };
                    let req: serde_json::Value = serde_json::from_slice(&msg.payload).unwrap();
                    channel.send_response(msg.id, &msg.method, &req).await?;
                }
            })
            .await;

        let (client, server_side) = mux_pair();
        let serving = {
            let server = Arc::clone(&server);
            tokio::spawn(async move { server.serve_connection(Arc::new(server_side)).await })
        };

        // 1. server が開いた identity stream (= 奇数 id) を受ける。
        let (_s, mut id_recv) = within(client.accept_bi()).await.unwrap();
        let identity = read_message(&mut id_recv).await;
        assert_eq!(identity.method, "__identity");
        let identity: serde_json::Value = serde_json::from_slice(&identity.payload).unwrap();
        assert_eq!(identity["name"], "ws-test");

        // 2. channel を開いて open_ack を受ける。
        let (mut send, mut recv) = within(client.open_bi()).await.unwrap();
        let open = ProtocolMessage::new_with_json(
            1,
            "__channel:echo".to_string(),
            MessageType::Request,
            serde_json::json!({}),
        )
        .unwrap();
        let open = open.into_frame().unwrap().to_bytes();
        write_typed_frame(&mut send, FRAME_TYPE_PROTOCOL, &open)
            .await
            .unwrap();
        let ack = read_message(&mut recv).await;
        assert_eq!(ack.msg_type, MessageType::Response);

        // 3. 開いた stream の上で request / response。
        let channel: UnisonChannel =
            UnisonChannel::new(UnisonStream::from_streams(0, "echo".into(), send, recv));
        let reply: serde_json::Value =
            within(channel.request("Echo", &serde_json::json!({ "text": "over-websocket" })))
                .await
                .unwrap();
        assert_eq!(reply["text"], "over-websocket");

        // 4. client が閉じれば serve_connection も終わる。
        drop(channel);
        client.close(0, b"done");
        drop(client);
        within(serving).await.unwrap().unwrap();
        assert_eq!(server.active_connection_count().await, 0);
    }
}

/// 上限超過で拒否された側 (= 開いた側) の read は EOF で解け、 write は失敗する
/// (= 接続終了まで待たされない)。
#[tokio::test]
async fn opener_of_refused_stream_sees_eof_and_write_failure() {
    let (client, _server) = mux_pair();
    let mut kept = Vec::new();
    for _ in 0..MAX_CONCURRENT_PEER_STREAMS {
        kept.push(within(client.open_bi()).await.unwrap());
    }
    let (mut send, mut recv) = within(client.open_bi()).await.unwrap();

    let mut buf = Vec::new();
    within(recv.read_to_end(&mut buf)).await.unwrap();
    assert!(buf.is_empty());

    within(async {
        loop {
            match send.write_all(b"x").await {
                Ok(()) => tokio::time::sleep(Duration::from_millis(5)).await,
                Err(e) => {
                    assert_eq!(e.kind(), io::ErrorKind::BrokenPipe);
                    break;
                }
            }
        }
    })
    .await;
}

/// finish は冪等: 2 回 finish して drop しても FIN は 1 つだけ。
#[tokio::test]
async fn finish_is_idempotent_and_sends_a_single_fin() {
    let (conn, mut peer) = raw_peer(MuxRole::Client);
    let (mut send, _recv) = within(conn.open_bi()).await.unwrap();
    send.finish().await.unwrap();
    send.finish().await.unwrap();
    drop(send);
    conn.send_datagram(Bytes::from_static(b"marker")).unwrap();

    assert_eq!(peer.next().await.unwrap(), frame(TAG_OPEN, 0, &[]));
    assert_eq!(peer.next().await.unwrap(), frame(TAG_FIN, 0, &[]));
    assert_eq!(parse(&peer.next().await.unwrap()).0, TAG_DATAGRAM);
}

/// 受信を止めた peer が `OPEN` → `FIN` を繰り返しても、 応答の制御 frame を
/// 無制限に溜めず接続を閉じる。
#[tokio::test]
async fn peer_that_never_reads_cannot_grow_control_queue_without_bound() {
    // 容量 0 の sink = 相手が一切読まない WebSocket。
    let (to_mux, incoming) = mpsc::unbounded::<Result<Bytes, io::Error>>();
    let (outgoing, _never_read) = mpsc::channel::<Bytes>(0);
    let conn = Arc::new(WebSocketMuxConn::new(
        incoming,
        outgoing,
        addr(),
        MuxRole::Server,
    ));

    // dispatch と同じく accept した stream をすぐ手放す (= drop で FIN が積まれる)。
    let acceptor = {
        let conn = Arc::clone(&conn);
        tokio::spawn(async move { while conn.accept_bi().await.is_ok() {} })
    };

    let flood = tokio::spawn(async move {
        let mut id = 0u32;
        loop {
            if to_mux.unbounded_send(Ok(frame(TAG_OPEN, id, &[]))).is_err()
                || to_mux.unbounded_send(Ok(frame(TAG_FIN, id, &[]))).is_err()
            {
                break;
            }
            id += 2;
            if id.is_multiple_of(512) {
                tokio::task::yield_now().await;
            }
        }
    });

    tokio::time::timeout(Duration::from_secs(30), acceptor)
        .await
        .expect("読まない peer の接続が閉じられない (制御 frame が溜まり続けている)")
        .unwrap();
    flood.await.unwrap();
}

/// 受信の計上と読み出しが別 thread で競合しても panic しない
/// (= 計上は読み手から見える前に済ませる)。
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_receive_and_read_do_not_underflow_accounting() {
    let (conn, peer) = raw_peer(MuxRole::Server);
    peer.send(frame(TAG_OPEN, 0, &[]));
    let (_send, mut recv) = within(conn.accept_bi()).await.unwrap();

    const FRAMES: usize = 50_000;
    let reader = tokio::spawn(async move {
        let mut total = 0usize;
        let mut buf = [0u8; 1];
        loop {
            match recv.read(&mut buf).await.unwrap() {
                0 => return total,
                n => total += n,
            }
        }
    });
    for _ in 0..FRAMES {
        peer.send(frame(TAG_DATA, 0, b"z"));
    }
    peer.send(frame(TAG_FIN, 0, &[]));
    assert_eq!(within(reader).await.unwrap(), FRAMES);
}

/// 1 byte の DATA を大量に送られても、 chunk ごとの管理コストを計上するので
/// 実メモリが payload 合計を大きく超える前に stream が reset される。
#[tokio::test]
async fn many_tiny_frames_are_charged_per_chunk_overhead() {
    let (conn, mut peer) = raw_peer(MuxRole::Server);
    peer.send(frame(TAG_OPEN, 0, &[]));
    let (_send, _recv) = within(conn.accept_bi()).await.unwrap();

    // payload だけなら上限の 1/257 にしかならない数
    let frames = STREAM_RECV_BUFFER_LIMIT / (1 + RECV_CHUNK_OVERHEAD) + 1;
    for _ in 0..frames {
        peer.send(frame(TAG_DATA, 0, b"x"));
    }
    assert_eq!(peer.next().await.unwrap(), frame(TAG_STOP, 0, &[]));
}

/// 受信 frame が大きな受信バッファの一部 (= tungstenite の `split_to`) でも、
/// キューに積む DATA / datagram は元の確保領域を握らない (= 1 byte の chunk が
/// 1 MiB のバッファを生かし続けて、 計上より大きなメモリを pin しない)。
#[tokio::test]
async fn queued_payloads_do_not_pin_the_receive_buffer() {
    let (conn, peer) = raw_peer(MuxRole::Server);
    peer.send(frame(TAG_OPEN, 0, &[]));
    peer.send(frame(TAG_OPEN, 2, &[]));
    let (_send0, _recv0) = within(conn.accept_bi()).await.unwrap();
    let (_send2, mut recv2) = within(conn.accept_bi()).await.unwrap();

    // 1 MiB 弱の「受信バッファ」の先頭に、 1 byte の DATA frame と datagram を置き、
    // そのスライスを送る。 どちらも読まずにキューへ残す。
    let mut big = vec![0u8; MAX_MUX_FRAME_SIZE - 1];
    big[..6].copy_from_slice(&frame(TAG_DATA, 0, b"x"));
    big[6..8].copy_from_slice(&[TAG_DATAGRAM, b'y']);
    let big = Bytes::from(big);
    peer.send(big.slice(0..6));
    peer.send(big.slice(6..8));

    // barrier: 後から送った stream 2 の DATA が読めた = その前の frame も処理済み。
    peer.send(frame(TAG_DATA, 2, b"barrier"));
    let mut buf = [0u8; 7];
    within(recv2.read_exact(&mut buf)).await.unwrap();

    assert!(
        big.is_unique(),
        "キューに積んだ payload が受信バッファの確保領域を共有している"
    );
}
