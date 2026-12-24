//! Medium テスト: 1 接続で peer が同時に開いておける双方向 stream の上限が、
//! 実 QUIC の両方向で `MAX_CONCURRENT_BIDI_STREAMS` (128) として効いていること。

use std::net::SocketAddr;
use std::time::Duration;

use quinn::{Connection, Endpoint, RecvStream, SendStream};
use tokio::time::timeout;

use unison::network::quic::MAX_CONCURRENT_BIDI_STREAMS;
use unison::network::websocket::MAX_CONCURRENT_PEER_STREAMS;
use unison::network::{CertSource, QuicClient, QuicServer, TrustAnchors};

const PATIENCE: Duration = Duration::from_secs(5);

/// 上限まで開いたら次の `open_bi` は待たされ、閉じて枠が戻ると開けるようになる
async fn assert_limit(opener: &Connection, acceptor: &Connection) {
    let mut held: Vec<(SendStream, RecvStream)> = Vec::new();
    for i in 0..MAX_CONCURRENT_BIDI_STREAMS {
        let stream = timeout(PATIENCE, opener.open_bi())
            .await
            .unwrap_or_else(|_| panic!("{i} 本目で待たされた"))
            .unwrap();
        held.push(stream);
    }
    assert!(
        timeout(Duration::from_millis(300), opener.open_bi())
            .await
            .is_err(),
        "上限を超えて開けた"
    );

    // 両側で閉じると枠が戻る。quinn は戻った枠が上限の 1/8 を超えるまで溜めてから知らせるので、
    // それより多く（1/4）閉じる
    for (mut send, _recv) in held.drain(..MAX_CONCURRENT_BIDI_STREAMS as usize / 4) {
        send.write_all(b"x").await.unwrap();
        send.finish().unwrap();
        let (mut peer_send, mut peer_recv) = timeout(PATIENCE, acceptor.accept_bi())
            .await
            .unwrap()
            .unwrap();
        peer_recv.read_to_end(8).await.unwrap();
        peer_send.finish().unwrap();
    }
    timeout(PATIENCE, opener.open_bi())
        .await
        .expect("枠が戻らない")
        .unwrap();
}

#[tokio::test]
#[ignore = "Medium: 実 QUIC runtime が要る"]
async fn bidi_streams_are_capped_at_128_in_both_directions() {
    assert_eq!(MAX_CONCURRENT_BIDI_STREAMS, 128);
    assert_eq!(MAX_CONCURRENT_PEER_STREAMS, 128);

    let loopback: SocketAddr = "[::1]:0".parse().unwrap();
    let server_config = QuicServer::configure_server_with(CertSource::dev_localhost())
        .await
        .unwrap();
    let server = Endpoint::server(server_config, loopback).unwrap();
    let mut client = Endpoint::client(loopback).unwrap();
    client.set_default_client_config(
        QuicClient::configure_client_with(TrustAnchors::SkipVerification)
            .await
            .unwrap(),
    );

    let connecting = client
        .connect(server.local_addr().unwrap(), "localhost")
        .unwrap();
    let (client_conn, server_conn) =
        tokio::join!(connecting, async { server.accept().await.unwrap().await });
    let (client_conn, server_conn) = (client_conn.unwrap(), server_conn.unwrap());

    assert_limit(&client_conn, &server_conn).await; // server 側の設定
    assert_limit(&server_conn, &client_conn).await; // client 側の設定
}
