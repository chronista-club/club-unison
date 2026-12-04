//! Medium x Integration: 実 UDP QUIC / WebTransport 上での PQC ハイブリッド鍵交換
//! (`X25519MLKEM768`) と古典 ECDHE 混在フォールバック検証。
//!
//! - `quic_channel_round_trip_over_mesh_ca_p384`:
//!   `MeshCa` (P-384) + `QuicServer` ↔ `ProtocolClient` (`TrustAnchors::from_pem_slice`) で
//!   複数 Initial パケットに跨る `X25519MLKEM768` ClientHello を含む実 QUIC ハンドシェイクと
//!   双方向チャネル通信が完走することを検証する。
//! - `quic_mixed_pqc_and_classical_endpoints_interoperate` (`feature = "aws-lc-rs"`):
//!   古典限定 QUIC peer と PQC (`X25519MLKEM768` 優先) Unison peer が
//!   双方向（HelloRetryRequest 経路と 1-RTT 経路の両方）で実 UDP 上で握手完了できることを検証する。
//! - `webtransport_server_accepts_session_with_active_provider`:
//!   `WebTransportServer` が有効な provider（`aws-lc-rs` 有効時は `--all-features` 併用時を含め
//!   `X25519MLKEM768` 限定クライアントと握手可能）でセッション確立し、`__identity` フレーム受信と
//!   `"echo"` チャネルの双方向ストリーム往復が完走することを検証する。
//!
//! memory: mem_1ChgVJLj7DqcqS7SD8W3Rg

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tokio::time::timeout;

use unison::network::channel::UnisonChannel;
use unison::network::frame::{
    CHANNEL_ACK_METHOD, FRAME_TYPE_PROTOCOL, read_typed_frame, write_typed_frame,
};
use unison::network::{
    CertSource, MeshCa, MessageType, ProtocolClient, ProtocolMessage, ProtocolServer, QuicClient,
    QuicServer, TrustAnchors, WebTransportServer,
};
use unison::packet::UnisonPacket;

async fn spawn_echo_quic_server(cert: CertSource) -> Result<(oneshot::Sender<()>, SocketAddr)> {
    let server = ProtocolServer::with_identity("pqc-e2e", "1.0.0", "test");
    server
        .register_channel("echo", |_ctx, stream| async move {
            let channel: UnisonChannel = UnisonChannel::new(stream);
            while let Ok(msg) = channel.recv().await {
                if msg.msg_type == MessageType::Request {
                    let payload = msg.payload_as_value().unwrap_or_default();
                    let _ = channel.send_response(msg.id, &msg.method, &payload).await;
                }
            }
            Ok(())
        })
        .await;

    let server = Arc::new(server);
    let mut quic = QuicServer::builder(server).cert_source(cert).build();
    quic.bind("[::1]:0").await?;
    let local = quic.local_addr().expect("bound local_addr");

    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = quic.start_with_shutdown(shutdown_rx).await;
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    Ok((shutdown_tx, local))
}

#[tokio::test]
#[ignore = "Medium: 実 QUIC runtime が要る"]
async fn quic_channel_round_trip_over_mesh_ca_p384() -> Result<()> {
    let ca = MeshCa::generate()?;
    let leaf_cert = ca.issue(["::1".to_string(), "localhost".to_string()])?;
    let (shutdown_tx, addr) = spawn_echo_quic_server(leaf_cert).await?;

    let trust = TrustAnchors::from_pem_slice(ca.ca_cert_pem().as_bytes())?;
    let client = ProtocolClient::new(QuicClient::builder().trust_anchors(trust).build()?);
    let target = format!("[{}]:{}", addr.ip(), addr.port());

    timeout(Duration::from_secs(5), client.connect(&target)).await??;
    let ch = timeout(Duration::from_secs(5), client.open_channel("echo")).await??;
    let resp: Value = timeout(
        Duration::from_secs(5),
        ch.request("Echo", &json!({ "hello": "pqc" })),
    )
    .await??;
    assert_eq!(resp, json!({ "hello": "pqc" }));

    client.disconnect().await?;
    let _ = shutdown_tx.send(());
    Ok(())
}

#[cfg(feature = "aws-lc-rs")]
#[tokio::test]
#[ignore = "Medium: 実 QUIC runtime が要る"]
async fn quic_mixed_pqc_and_classical_endpoints_interoperate() -> Result<()> {
    use unison::network::UNISON_ALPN;

    #[derive(Debug)]
    struct StaticResolver(Arc<rustls::sign::CertifiedKey>);
    impl rustls::server::ResolvesServerCert for StaticResolver {
        fn resolve(
            &self,
            _ch: rustls::server::ClientHello<'_>,
        ) -> Option<Arc<rustls::sign::CertifiedKey>> {
            Some(Arc::clone(&self.0))
        }
    }

    let ca = MeshCa::generate()?;
    let server_cert = ca.issue(["::1".to_string(), "localhost".to_string()])?;
    let CertSource::Provided { certified_key } = server_cert.clone() else {
        panic!("expected Provided");
    };

    // ring 0.23.48 相当の古典限定 provider (SECP384R1 / X25519 / SECP256R1 のみ)
    let mut classical_provider = rustls::crypto::aws_lc_rs::default_provider();
    classical_provider.kx_groups = vec![
        rustls::crypto::aws_lc_rs::kx_group::SECP384R1,
        rustls::crypto::aws_lc_rs::kx_group::X25519,
        rustls::crypto::aws_lc_rs::kx_group::SECP256R1,
    ];
    let classical_provider = Arc::new(classical_provider);

    // 1. Classical client -> PQC Unison server
    let (shutdown_tx, pqc_server_addr) = spawn_echo_quic_server(server_cert).await?;
    let TrustAnchors::Custom(ca_certs) = ca.trust_anchors() else {
        unreachable!()
    };
    let mut roots = rustls::RootCertStore::empty();
    roots.add(ca_certs[0].clone())?;
    let mut classical_client_tls =
        rustls::ClientConfig::builder_with_provider(Arc::clone(&classical_provider))
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth();
    classical_client_tls.alpn_protocols = vec![UNISON_ALPN.to_vec()];

    let quic_client_cfg = quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(classical_client_tls)?,
    ));
    let mut ep = quinn::Endpoint::client("[::]:0".parse().unwrap())?;
    ep.set_default_client_config(quic_client_cfg);
    let conn = timeout(
        Duration::from_secs(5),
        ep.connect(pqc_server_addr, "localhost")?,
    )
    .await??;
    conn.close(quinn::VarInt::from_u32(0), b"done");
    let _ = shutdown_tx.send(());

    // 2. PQC Unison QuicClient -> Classical QUIC server (HelloRetryRequest over real UDP)
    let mut classical_server_tls =
        rustls::ServerConfig::builder_with_provider(Arc::clone(&classical_provider))
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_cert_resolver(Arc::new(StaticResolver(certified_key)));
    classical_server_tls.alpn_protocols = vec![UNISON_ALPN.to_vec()];

    let quic_server_cfg = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(classical_server_tls)?,
    ));
    let classical_ep = quinn::Endpoint::server(quic_server_cfg, "[::1]:0".parse().unwrap())?;
    let classical_addr = classical_ep.local_addr()?;

    let accept_task = tokio::spawn(async move {
        let incoming = classical_ep.accept().await.expect("incoming");
        let conn = incoming.await.expect("classical server handshake");
        tokio::time::sleep(Duration::from_millis(50)).await;
        conn.close(quinn::VarInt::from_u32(0), b"done");
    });

    let pqc_unison_client = QuicClient::builder()
        .trust_anchors(ca.trust_anchors())
        .build()?;
    let target = format!("[{}]:{}", classical_addr.ip(), classical_addr.port());
    timeout(Duration::from_secs(5), pqc_unison_client.connect(&target)).await??;
    pqc_unison_client.disconnect().await?;
    timeout(Duration::from_secs(5), accept_task).await??;

    Ok(())
}

#[tokio::test]
#[ignore = "Medium: 実 QUIC runtime が要る"]
async fn webtransport_server_accepts_session_with_active_provider() -> Result<()> {
    let protocol = ProtocolServer::with_identity("wt-pqc-e2e", "1.0.0", "test");
    protocol
        .register_channel("echo", |_ctx, stream| async move {
            let channel: UnisonChannel = UnisonChannel::new(stream);
            while let Ok(msg) = channel.recv().await {
                if msg.msg_type == MessageType::Request {
                    let payload = msg.payload_as_value().unwrap_or_default();
                    let _ = channel.send_response(msg.id, &msg.method, &payload).await;
                }
            }
            Ok(())
        })
        .await;

    let mut wt = WebTransportServer::dev(Arc::new(protocol));
    wt.bind("127.0.0.1:0".parse().unwrap()).await?;
    let local = wt.local_addr().expect("bound addr");
    let cert_hash: wtransport::tls::Sha256Digest =
        wt.certificate_hash().expect("cert hash").parse()?;

    let (shutdown_tx, shutdown_rx) = oneshot::channel();
    tokio::spawn(async move {
        let _ = wt.start_with_shutdown(shutdown_rx).await;
    });

    // Build custom TLS client config so `--all-features` does NOT fall back to wtransport's
    // internal `ring`-preferring helper: when `aws-lc-rs` is active, restrict client KX
    // EXCLUSIVELY to `X25519MLKEM768` so handshake fails if `WebTransportServer` ever
    // regresses to a non-PQC provider, while still verifying W3C `ServerHashVerification`.
    #[cfg(feature = "aws-lc-rs")]
    let wt_client_tls = {
        let mut pqc_only_provider = rustls::crypto::aws_lc_rs::default_provider();
        pqc_only_provider.kx_groups = vec![rustls::crypto::aws_lc_rs::kx_group::X25519MLKEM768];
        let verifier = wtransport::tls::client::ServerHashVerification::new([cert_hash]);
        let mut cfg = rustls::ClientConfig::builder_with_provider(Arc::new(pqc_only_provider))
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(verifier))
            .with_no_client_auth();
        cfg.alpn_protocols = vec![wtransport::tls::WEBTRANSPORT_ALPN.to_vec()];
        cfg
    };

    #[cfg(not(feature = "aws-lc-rs"))]
    let wt_client_tls = {
        let base = TrustAnchors::SkipVerification.build_client_config()?;
        let verifier = wtransport::tls::client::ServerHashVerification::new([cert_hash]);
        let mut cfg =
            rustls::ClientConfig::builder_with_provider(Arc::clone(base.crypto_provider()))
                .with_protocol_versions(&[&rustls::version::TLS13])?
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(verifier))
                .with_no_client_auth();
        cfg.alpn_protocols = vec![wtransport::tls::WEBTRANSPORT_ALPN.to_vec()];
        cfg
    };

    let client_cfg = wtransport::ClientConfig::builder()
        .with_bind_default()
        .with_custom_tls(wt_client_tls)
        .build();
    let client_ep = wtransport::Endpoint::client(client_cfg)?;
    let url = format!("https://127.0.0.1:{}", local.port());
    let conn = timeout(Duration::from_secs(5), client_ep.connect(&url)).await??;

    // 1. Decode full server-initiated `__identity` frame (not just 1 MSB length byte)
    let (_id_send, mut id_recv) = timeout(Duration::from_secs(5), conn.accept_bi()).await??;
    let (id_tag, id_bytes) =
        timeout(Duration::from_secs(5), read_typed_frame(&mut id_recv)).await??;
    assert_eq!(id_tag, FRAME_TYPE_PROTOCOL);
    let id_msg = ProtocolMessage::from_frame(&UnisonPacket::from_bytes(&id_bytes)?)?;
    assert_eq!(id_msg.method, "__identity");
    assert_eq!(id_msg.msg_type, MessageType::Event);

    // 2. Open bidirectional stream for `"echo"` channel and verify full request/response round-trip
    let (mut send, mut recv) = timeout(Duration::from_secs(5), conn.open_bi())
        .await??
        .await?;
    let open_bytes = ProtocolMessage::new_with_json(
        1,
        "__channel:echo".to_string(),
        MessageType::Request,
        json!({}),
    )?
    .into_frame()?
    .to_bytes();
    write_typed_frame(&mut send, FRAME_TYPE_PROTOCOL, &open_bytes).await?;

    let (ack_tag, ack_bytes) =
        timeout(Duration::from_secs(5), read_typed_frame(&mut recv)).await??;
    assert_eq!(ack_tag, FRAME_TYPE_PROTOCOL);
    let ack_msg = ProtocolMessage::from_frame(&UnisonPacket::from_bytes(&ack_bytes)?)?;
    assert_eq!(ack_msg.method, CHANNEL_ACK_METHOD);
    assert_eq!(ack_msg.msg_type, MessageType::Response);

    let req_bytes = ProtocolMessage::new_with_json(
        2,
        "Echo".to_string(),
        MessageType::Request,
        json!({ "wt": "pqc-bidi-ok" }),
    )?
    .into_frame()?
    .to_bytes();
    write_typed_frame(&mut send, FRAME_TYPE_PROTOCOL, &req_bytes).await?;

    let (resp_tag, resp_bytes) =
        timeout(Duration::from_secs(5), read_typed_frame(&mut recv)).await??;
    assert_eq!(resp_tag, FRAME_TYPE_PROTOCOL);
    let resp_msg = ProtocolMessage::from_frame(&UnisonPacket::from_bytes(&resp_bytes)?)?;
    assert_eq!(resp_msg.id, 2);
    assert_eq!(resp_msg.msg_type, MessageType::Response);
    assert_eq!(resp_msg.payload_as_value()?, json!({ "wt": "pqc-bidi-ok" }));

    conn.close(wtransport::VarInt::from_u32(0), b"done");
    let _ = shutdown_tx.send(());
    Ok(())
}
