//! Medium: client が開いた stream の最初の frame の期限と、 payload の境界長を、
//! raw QUIC / WebTransport / WebSocket の 3 経路で確かめる。
//!
//! 期限は実時間 (10 秒) で待つ。 仮想時間での細かい検査は `network::dispatch` の
//! unit test にある。

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt, future};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::oneshot;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderValue, header};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};

use unison::network::conn::{BoxUnisonRecv, BoxUnisonSend};
use unison::network::frame::{
    FRAME_TYPE_PROTOCOL, FRAME_TYPE_RAW, read_typed_frame, write_typed_frame,
};
use unison::network::websocket::WEBSOCKET_SUBPROTOCOL;
use unison::network::{
    CertSource, MessageType, MuxRole, ProtocolMessage, ProtocolServer, QuicClient, QuicServer,
    TrustAnchors, TypedFrame, UnisonConn, WebSocketMuxConn, WebSocketServer, WebTransportServer,
};

const MAX_FRAME: usize = 8 * 1024 * 1024;
const PATIENCE: Duration = Duration::from_secs(20);

async fn within<T>(fut: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(PATIENCE, fut)
        .await
        .expect("timed out")
}

/// raw frame をそのまま返す `echo` channel を持つ server。
async fn echo_server() -> Arc<ProtocolServer> {
    let server = ProtocolServer::with_identity("first-frame", "0.0.0", "test");
    server
        .register_channel("echo", |_ctx, stream| async move {
            while let Ok(TypedFrame::Raw(data)) = stream.recv_typed_frame().await {
                stream.send_raw_frame(&data).await?;
            }
            Ok(())
        })
        .await;
    Arc::new(server)
}

async fn open_echo(conn: &dyn UnisonConn) -> (BoxUnisonSend, BoxUnisonRecv) {
    let (mut send, mut recv) = within(conn.open_bi()).await.unwrap();
    let open = ProtocolMessage::new_with_json(
        1,
        "__channel:echo".to_string(),
        MessageType::Request,
        serde_json::json!({}),
    )
    .unwrap()
    .into_frame()
    .unwrap()
    .to_bytes();
    write_typed_frame(&mut send, FRAME_TYPE_PROTOCOL, &open)
        .await
        .unwrap();
    let (tag, _ack) = within(read_typed_frame(&mut recv)).await.unwrap();
    assert_eq!(tag, FRAME_TYPE_PROTOCOL);
    (send, recv)
}

async fn assert_echo(send: &mut BoxUnisonSend, recv: &mut BoxUnisonRecv, len: usize) {
    let payload: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
    let (sent, got) = within(async {
        tokio::join!(
            write_typed_frame(send, FRAME_TYPE_RAW, &payload),
            read_typed_frame(recv)
        )
    })
    .await;
    sent.unwrap();
    let (tag, got) = got.unwrap();
    assert_eq!(tag, FRAME_TYPE_RAW);
    assert!(got == payload, "len = {len} で payload が変わった");
}

/// 8 MiB を宣言するヘッダだけの stream を開く。
async fn open_header_only(conn: &dyn UnisonConn) -> (BoxUnisonSend, BoxUnisonRecv) {
    let (mut send, recv) = within(conn.open_bi()).await.unwrap();
    let mut header = (MAX_FRAME as u32).to_be_bytes().to_vec();
    header.push(FRAME_TYPE_PROTOCOL);
    send.write_all(&header).await.unwrap();
    send.flush().await.unwrap();
    (send, recv)
}

/// server 側が stream を手放す (= EOF か reset が届く) まで待つ。
async fn wait_released(recv: &mut BoxUnisonRecv) {
    let read = within(recv.read(&mut [0u8; 1])).await;
    assert!(matches!(read, Ok(0) | Err(_)), "data が返ってきた");
}

async fn exercise(conn: Arc<dyn UnisonConn>) {
    let conn = conn.as_ref();

    // 期限より長く生きる channel。 境界長の payload が往復する
    let (mut send, mut recv) = open_echo(conn).await;
    for len in [0, 1, 8 * 1024, 8 * 1024 + 1, MAX_FRAME - 1] {
        assert_echo(&mut send, &mut recv, len).await;
    }

    // ヘッダだけ送って閉じた stream は、 期限を待たずに手放される
    let started = tokio::time::Instant::now();
    let (mut cut_send, mut cut_recv) = open_header_only(conn).await;
    cut_send.finish().await.unwrap();
    wait_released(&mut cut_recv).await;
    assert!(started.elapsed() < Duration::from_secs(5));

    // ヘッダだけ送って黙った stream は、 期限で手放される
    let started = tokio::time::Instant::now();
    let (_stalled_send, mut stalled_recv) = open_header_only(conn).await;
    wait_released(&mut stalled_recv).await;
    let waited = started.elapsed();
    assert!(
        (Duration::from_secs(9)..Duration::from_secs(15)).contains(&waited),
        "{waited:?} で手放された"
    );

    // その間ずっと無通信だった channel も、 接続も生きている
    assert_echo(&mut send, &mut recv, 100).await;
    let (mut send, mut recv) = open_echo(conn).await;
    assert_echo(&mut send, &mut recv, 100).await;
}

#[tokio::test]
#[ignore = "Medium: 実 QUIC runtime が要る"]
async fn quic_first_frame() {
    let mut server = QuicServer::builder(echo_server().await)
        .cert_source(CertSource::dev_localhost())
        .build();
    server.bind("[::1]:0").await.unwrap();
    let addr = server.local_addr().unwrap();
    let (_shutdown, rx) = oneshot::channel();
    tokio::spawn(async move { server.start_with_shutdown(rx).await });

    let mut endpoint = quinn::Endpoint::client("[::1]:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(
        QuicClient::configure_client_with(TrustAnchors::SkipVerification)
            .await
            .unwrap(),
    );
    let conn = within(endpoint.connect(addr, "localhost").unwrap())
        .await
        .unwrap();
    exercise(Arc::new(conn)).await;
}

#[tokio::test]
#[ignore = "Medium: 実 QUIC runtime が要る"]
async fn webtransport_first_frame() {
    let mut server = WebTransportServer::dev(echo_server().await);
    server.bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let addr = server.local_addr().unwrap();
    let hash: wtransport::tls::Sha256Digest = server.certificate_hash().unwrap().parse().unwrap();
    let (_shutdown, rx) = oneshot::channel();
    tokio::spawn(async move { server.start_with_shutdown(rx).await });

    let config = wtransport::ClientConfig::builder()
        .with_bind_default()
        .with_server_certificate_hashes([hash])
        .build();
    let endpoint = wtransport::Endpoint::client(config).unwrap();
    let conn = within(endpoint.connect(format!("https://127.0.0.1:{}", addr.port())))
        .await
        .unwrap();
    exercise(Arc::new(conn)).await;
}

#[tokio::test]
#[ignore = "Medium: 実 WebSocket (TCP) runtime が要る"]
async fn websocket_first_frame() {
    let mut server = WebSocketServer::new(echo_server().await);
    server.bind("[::1]:0".parse().unwrap()).await.unwrap();
    let addr: SocketAddr = server.local_addr().unwrap();
    let (_shutdown, rx) = oneshot::channel();
    tokio::spawn(async move { server.start_with_shutdown(rx).await });

    let mut req = format!("ws://{addr}/unison").into_client_request().unwrap();
    req.headers_mut().insert(
        header::SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_static(WEBSOCKET_SUBPROTOCOL),
    );
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let (ws, _) = within(tokio_tungstenite::client_async(req, tcp))
        .await
        .unwrap();
    let (sink, stream) = ws.split();
    let incoming = stream.filter_map(|m| {
        future::ready(match m {
            Ok(Message::Binary(b)) => Some(Ok(b)),
            Ok(_) => None,
            Err(e) => Some(Err(io::Error::other(e))),
        })
    });
    let outgoing = sink.with(|b: Bytes| future::ready(Ok::<_, WsError>(Message::Binary(b))));
    let conn = WebSocketMuxConn::new(incoming, outgoing, addr, MuxRole::Client);
    exercise(Arc::new(conn)).await;
}
