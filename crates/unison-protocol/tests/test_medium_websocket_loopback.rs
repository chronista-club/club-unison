//! Medium: スタンドアロン [`WebSocketServer`] を実 TCP (localhost) で叩く。
//!
//! `tokio-tungstenite` の client で WebSocket を張り、 client 側も
//! [`WebSocketMuxConn`] (`MuxRole::Client`) で多重化して、 identity handshake →
//! channel の request / response → datagram echo → server shutdown までを通す。
//!
//! `#[ignore]` 付き — `cargo test -- --ignored` で実行。

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, Stream, StreamExt, future};
use tokio::net::TcpStream;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderValue, header};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use unison::ProtocolServer;
use unison::network::frame::{FRAME_TYPE_PROTOCOL, read_typed_frame, write_typed_frame};
use unison::network::websocket::{
    MuxRole, WEBSOCKET_SUBPROTOCOL, WebSocketMuxConn, WebSocketServer,
};
use unison::network::{MessageType, ProtocolMessage, UnisonChannel, UnisonConn, UnisonStream};
use unison::packet::UnisonPacket;

const WAIT: Duration = Duration::from_secs(10);

async fn within<T>(fut: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(WAIT, fut).await.expect("timed out")
}

/// echo channel と datagram echo channel を持つ server を起動する。
async fn start_server() -> (
    SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<anyhow::Result<()>>,
) {
    let protocol = ProtocolServer::with_identity("ws-loopback", "0.0.0", "test");
    protocol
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
    protocol
        .register_channel_datagram("pos", 7, |chan| async move {
            while let Ok(v) = chan.recv_event::<serde_json::Value>().await {
                let _ = chan.send_event(&v).await;
            }
        })
        .await;

    // IPv6-first (= Unison の原則)。
    let mut ws = WebSocketServer::new(Arc::new(protocol));
    ws.bind("[::1]:0".parse().unwrap()).await.unwrap();
    let addr = ws.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move { ws.start_with_shutdown(rx).await });
    (addr, tx, task)
}

/// WebSocket を Mux 用の `(Stream<Bytes>, Sink<Bytes>)` に分ける。
fn split(
    ws: WebSocketStream<TcpStream>,
) -> (
    impl Stream<Item = Result<Bytes, io::Error>> + Send + 'static,
    impl futures_util::Sink<Bytes, Error = WsError> + Send + 'static,
) {
    let (sink, stream) = ws.split();
    let incoming = stream.filter_map(|m| {
        future::ready(match m {
            Ok(Message::Binary(b)) => Some(Ok(b)),
            Ok(_) => None,
            Err(e) => Some(Err(io::Error::other(e))),
        })
    });
    let outgoing = sink.with(|b: Bytes| future::ready(Ok::<_, WsError>(Message::Binary(b))));
    (incoming, outgoing)
}

async fn dial(addr: SocketAddr) -> WebSocketMuxConn {
    let mut req = format!("ws://{addr}/unison").into_client_request().unwrap();
    req.headers_mut().insert(
        header::SEC_WEBSOCKET_PROTOCOL,
        HeaderValue::from_static(WEBSOCKET_SUBPROTOCOL),
    );
    let tcp = TcpStream::connect(addr).await.unwrap();
    let (ws, resp) = within(tokio_tungstenite::client_async(req, tcp))
        .await
        .unwrap();
    assert_eq!(
        resp.headers().get(header::SEC_WEBSOCKET_PROTOCOL).unwrap(),
        WEBSOCKET_SUBPROTOCOL,
        "server は subprotocol を合意して返すべき"
    );
    let (incoming, outgoing) = split(ws);
    WebSocketMuxConn::new(incoming, outgoing, addr, MuxRole::Client)
}

async fn read_message(recv: &mut unison::network::conn::BoxUnisonRecv) -> ProtocolMessage {
    let (ty, body) = within(read_typed_frame(recv)).await.unwrap();
    assert_eq!(ty, FRAME_TYPE_PROTOCOL);
    ProtocolMessage::from_frame(&UnisonPacket::from_bytes(&body).unwrap()).unwrap()
}

async fn open_echo(conn: &WebSocketMuxConn) -> UnisonChannel {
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
    assert_eq!(
        read_message(&mut recv).await.msg_type,
        MessageType::Response
    );
    UnisonChannel::new(UnisonStream::from_streams(0, "echo".into(), send, recv))
}

#[tokio::test]
#[ignore = "Medium: 実 WebSocket (TCP) runtime が要る"]
async fn handshake_without_subprotocol_is_rejected() {
    let (addr, shutdown, task) = start_server().await;

    let req = format!("ws://{addr}/unison").into_client_request().unwrap();
    let tcp = TcpStream::connect(addr).await.unwrap();
    let err = within(tokio_tungstenite::client_async(req, tcp))
        .await
        .expect_err("subprotocol 無しの handshake は拒否されるべき");
    match err {
        WsError::Http(resp) => assert_eq!(resp.status(), 400),
        other => panic!("HTTP 400 を期待したが {other:?}"),
    }

    shutdown.send(()).unwrap();
    within(task).await.unwrap().unwrap();
}

#[tokio::test]
#[ignore = "Medium: 実 WebSocket (TCP) runtime が要る"]
async fn identity_channels_and_datagrams_over_real_websocket() {
    let (addr, shutdown, task) = start_server().await;
    let conn = dial(addr).await;

    // identity (= server 開設の奇数 id stream)
    let (_s, mut id_recv) = within(conn.accept_bi()).await.unwrap();
    let identity = read_message(&mut id_recv).await;
    assert_eq!(identity.method, "__identity");

    // 複数 channel を並行に開いて request / response
    let conn = Arc::new(conn);
    let mut tasks = Vec::new();
    for i in 0..8 {
        let conn = Arc::clone(&conn);
        tasks.push(tokio::spawn(async move {
            let channel = open_echo(&conn).await;
            for j in 0..10 {
                let text = format!("ch{i}-req{j}");
                let reply: serde_json::Value =
                    within(channel.request("Echo", &serde_json::json!({ "text": text })))
                        .await
                        .unwrap();
                assert_eq!(reply["text"], text);
            }
        }));
    }
    for t in tasks {
        within(t).await.unwrap();
    }

    // datagram echo (= varint channel_id 7 + JSON payload)
    let mut dg = vec![7u8];
    dg.extend_from_slice(br#"{"x":1}"#);
    let got = within(async {
        loop {
            conn.send_datagram(Bytes::from(dg.clone())).unwrap();
            if let Ok(Ok(d)) =
                tokio::time::timeout(Duration::from_millis(200), conn.recv_datagram()).await
            {
                return d;
            }
        }
    })
    .await;
    assert_eq!(got[0], 7);
    let v: serde_json::Value = serde_json::from_slice(&got[1..]).unwrap();
    assert_eq!(v["x"], 1);

    // shutdown で確立済みの接続も閉じられる
    shutdown.send(()).unwrap();
    within(task).await.unwrap().unwrap();
    assert!(within(conn.accept_bi()).await.is_err());
}
