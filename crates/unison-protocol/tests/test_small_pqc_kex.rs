//! Small tests for TLS 1.3 key exchange group selection and PQC hybrid
//! (`X25519MLKEM768`) negotiation / classical ECDHE fallback.
//!
//! memory: mem_1ChgVJLj7DqcqS7SD8W3Rg

use std::sync::Arc;

use rustls::NamedGroup;
use rustls::pki_types::ServerName;
use unison::network::{CertSource, MeshCa, TrustAnchors, UNISON_ALPN};

#[derive(Debug)]
struct StaticCertResolver(Arc<rustls::sign::CertifiedKey>);

impl rustls::server::ResolvesServerCert for StaticCertResolver {
    fn resolve(
        &self,
        _client_hello: rustls::server::ClientHello<'_>,
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        Some(Arc::clone(&self.0))
    }
}

/// Drive a full in-memory TLS 1.3 handshake between `client` and `server`,
/// returning `(client_handshake_flights, server_handshake_flights)`.
///
/// - 1-RTT key share hit: `(1, 1)` — 1 initial ClientHello flight + 1 ServerHello..Finished flight
///   (`client.is_handshaking()` becomes false as soon as ServerFinished is processed).
/// - HelloRetryRequest fallback: `(2, 2)` — ClientHello1 + HRR + ClientHello2 + ServerHello..Finished.
fn complete_tls13_handshake(
    client: &mut rustls::ClientConnection,
    server: &mut rustls::ServerConnection,
) -> (usize, usize) {
    let mut buf = Vec::new();
    let mut client_flights = 0usize;
    let mut server_flights = 0usize;

    for _ in 0..16 {
        if !client.is_handshaking() && !server.is_handshaking() {
            return (client_flights, server_flights);
        }
        if client.wants_write() {
            if client.is_handshaking() {
                client_flights += 1;
            }
            while client.wants_write() {
                buf.clear();
                client.write_tls(&mut buf).expect("client write_tls");
                let mut slice = buf.as_slice();
                while !slice.is_empty() {
                    server.read_tls(&mut slice).expect("server read_tls");
                    server
                        .process_new_packets()
                        .expect("server process_new_packets");
                }
            }
        }
        if server.wants_write() {
            if server.is_handshaking() {
                server_flights += 1;
            }
            while server.wants_write() {
                buf.clear();
                server.write_tls(&mut buf).expect("server write_tls");
                let mut slice = buf.as_slice();
                while !slice.is_empty() {
                    client.read_tls(&mut slice).expect("client read_tls");
                    client
                        .process_new_packets()
                        .expect("client process_new_packets");
                }
            }
        }
    }
    panic!("TLS 1.3 handshake did not complete within 16 rounds");
}

#[test]
fn trust_anchors_client_config_prefers_expected_kx_group() {
    let ca = MeshCa::generate().expect("MeshCa::generate");

    for trust in [
        TrustAnchors::System,
        ca.trust_anchors(),
        TrustAnchors::SkipVerification,
    ] {
        let cfg = trust.build_client_config().expect("build_client_config");
        let groups: Vec<NamedGroup> = cfg
            .crypto_provider()
            .kx_groups
            .iter()
            .map(|g| g.name())
            .collect();

        #[cfg(feature = "aws-lc-rs")]
        assert_eq!(
            groups.first().copied(),
            Some(NamedGroup::X25519MLKEM768),
            "unexpected primary KX group: {groups:?}"
        );

        #[cfg(not(feature = "aws-lc-rs"))]
        {
            assert!(
                !groups.contains(&NamedGroup::X25519MLKEM768),
                "ring provider must not advertise X25519MLKEM768: {groups:?}"
            );
            assert!(
                matches!(
                    groups.first().copied(),
                    Some(NamedGroup::X25519 | NamedGroup::secp384r1)
                ),
                "unexpected classical primary KX group: {groups:?}"
            );
        }

        // 古典 peer（ring / 旧 OS）へのフォールバック群が常に残っていること
        assert!(groups.contains(&NamedGroup::X25519), "{groups:?}");
        assert!(groups.contains(&NamedGroup::secp256r1), "{groups:?}");
        assert!(groups.contains(&NamedGroup::secp384r1), "{groups:?}");
    }
}

#[test]
fn tls13_mesh_p384_handshake_negotiates_expected_kx_group() {
    let ca = MeshCa::generate().expect("MeshCa::generate");
    let CertSource::Provided { certified_key } =
        ca.issue(["leaf.internal".to_string()]).expect("issue")
    else {
        panic!("MeshCa::issue must return CertSource::Provided");
    };

    let client_cfg = TrustAnchors::from_pem_slice(ca.ca_cert_pem().as_bytes())
        .expect("from_pem_slice")
        .build_client_config()
        .expect("build_client_config");

    let mut server_cfg =
        rustls::ServerConfig::builder_with_provider(Arc::clone(client_cfg.crypto_provider()))
            .with_safe_default_protocol_versions()
            .expect("protocol versions")
            .with_no_client_auth()
            .with_cert_resolver(Arc::new(StaticCertResolver(certified_key)));
    server_cfg.alpn_protocols = vec![UNISON_ALPN.to_vec()];
    let server_cfg = Arc::new(server_cfg);

    let mut client = rustls::ClientConnection::new(
        client_cfg,
        ServerName::try_from("leaf.internal").expect("server name"),
    )
    .expect("ClientConnection::new");
    let mut server = rustls::ServerConnection::new(server_cfg).expect("ServerConnection::new");

    let (client_flights, server_flights) = complete_tls13_handshake(&mut client, &mut server);
    assert_eq!(
        (client_flights, server_flights),
        (1, 1),
        "matching primary KX group must complete in 1-RTT without HelloRetryRequest"
    );

    let client_group = client.negotiated_key_exchange_group().map(|g| g.name());
    let server_group = server.negotiated_key_exchange_group().map(|g| g.name());
    assert_eq!(client_group, server_group);

    #[cfg(feature = "aws-lc-rs")]
    assert_eq!(client_group, Some(NamedGroup::X25519MLKEM768));

    #[cfg(not(feature = "aws-lc-rs"))]
    assert!(
        matches!(
            client_group,
            Some(NamedGroup::X25519 | NamedGroup::secp384r1)
        ),
        "expected classical ECDHE group under ring, got {client_group:?}"
    );

    assert_eq!(client.alpn_protocol(), Some(UNISON_ALPN));
}

#[cfg(feature = "aws-lc-rs")]
#[test]
fn pqc_and_classical_peers_fall_back_cleanly_in_both_directions() {
    let ca = MeshCa::generate().expect("MeshCa::generate");
    let CertSource::Provided { certified_key } =
        ca.issue(["leaf.internal".to_string()]).expect("issue")
    else {
        panic!("MeshCa::issue must return CertSource::Provided");
    };

    // Build a fresh Unison PQC ClientConfig per sub-case so rustls's internal
    // `ClientSessionMemoryCache` `kx_hint` from an earlier HelloRetryRequest never
    // contaminates a subsequent initial `ClientHello` key share.
    let fresh_pqc_client_cfg = || {
        let cfg = TrustAnchors::from_pem_slice(ca.ca_cert_pem().as_bytes())
            .expect("from_pem_slice")
            .build_client_config()
            .expect("build_client_config");
        assert_eq!(
            cfg.crypto_provider().kx_groups.first().map(|g| g.name()),
            Some(NamedGroup::X25519MLKEM768),
            "Unison client must advertise X25519MLKEM768 first"
        );
        cfg
    };

    let pqc_provider = Arc::clone(fresh_pqc_client_cfg().crypto_provider());
    let mut pqc_server_cfg = rustls::ServerConfig::builder_with_provider(pqc_provider)
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(StaticCertResolver(Arc::clone(&certified_key))));
    pqc_server_cfg.alpn_protocols = vec![UNISON_ALPN.to_vec()];
    let pqc_server_cfg = Arc::new(pqc_server_cfg);

    // ring 0.23.48 既定順序 [SECP384R1, X25519, SECP256R1]
    let mut ring_02348_provider = rustls::crypto::aws_lc_rs::default_provider();
    ring_02348_provider.kx_groups = vec![
        rustls::crypto::aws_lc_rs::kx_group::SECP384R1,
        rustls::crypto::aws_lc_rs::kx_group::X25519,
        rustls::crypto::aws_lc_rs::kx_group::SECP256R1,
    ];
    let ring_02348_provider = Arc::new(ring_02348_provider);

    // X25519 先頭の古典順序 [X25519, SECP256R1, SECP384R1]
    let mut x25519_first_provider = rustls::crypto::aws_lc_rs::default_provider();
    x25519_first_provider.kx_groups = vec![
        rustls::crypto::aws_lc_rs::kx_group::X25519,
        rustls::crypto::aws_lc_rs::kx_group::SECP256R1,
        rustls::crypto::aws_lc_rs::kx_group::SECP384R1,
    ];
    let x25519_first_provider = Arc::new(x25519_first_provider);

    // Direction 1a: Fresh PQC Unison client -> ring 0.23.48+ classical server ([SECP384R1, X25519, SECP256R1]).
    // Since rustls 0.23.49, `DefaultKxSelector` emits key shares for both the first PQC group
    // (`X25519MLKEM768`) and the first non-PQC group (`SECP384R1`) in the initial ClientHello,
    // so fallback to `secp384r1` completes in 1-RTT `(1, 1)` without HelloRetryRequest.
    let mut ring_server_cfg =
        rustls::ServerConfig::builder_with_provider(Arc::clone(&ring_02348_provider))
            .with_safe_default_protocol_versions()
            .expect("protocol versions")
            .with_no_client_auth()
            .with_cert_resolver(Arc::new(StaticCertResolver(Arc::clone(&certified_key))));
    ring_server_cfg.alpn_protocols = vec![UNISON_ALPN.to_vec()];

    let mut pqc_client_1a = rustls::ClientConnection::new(
        fresh_pqc_client_cfg(),
        ServerName::try_from("leaf.internal").unwrap(),
    )
    .unwrap();
    let mut ring_server = rustls::ServerConnection::new(Arc::new(ring_server_cfg)).unwrap();
    let (cf_1a, sf_1a) = complete_tls13_handshake(&mut pqc_client_1a, &mut ring_server);
    assert_eq!(
        (cf_1a, sf_1a),
        (1, 1),
        "PQC client -> ring classical server must complete in 1-RTT via companion SECP384R1 key share"
    );
    assert_eq!(
        pqc_client_1a
            .negotiated_key_exchange_group()
            .map(|g| g.name()),
        Some(NamedGroup::secp384r1),
        "PQC client talking to ring 0.23.48+ server must fall back to secp384r1"
    );

    // Direction 1b: Fresh PQC Unison client ([X25519MLKEM768, SECP384R1] initial key shares)
    // -> X25519-only server. Neither offered initial key share matches X25519, so the server
    // emits HelloRetryRequest `(2, 2)` and cleanly negotiates `X25519`.
    let mut x25519_only_provider = rustls::crypto::aws_lc_rs::default_provider();
    x25519_only_provider.kx_groups = vec![rustls::crypto::aws_lc_rs::kx_group::X25519];
    let mut x25519_server_cfg =
        rustls::ServerConfig::builder_with_provider(Arc::new(x25519_only_provider))
            .with_safe_default_protocol_versions()
            .expect("protocol versions")
            .with_no_client_auth()
            .with_cert_resolver(Arc::new(StaticCertResolver(Arc::clone(&certified_key))));
    x25519_server_cfg.alpn_protocols = vec![UNISON_ALPN.to_vec()];

    let mut pqc_client_1b = rustls::ClientConnection::new(
        fresh_pqc_client_cfg(),
        ServerName::try_from("leaf.internal").unwrap(),
    )
    .unwrap();
    let mut x25519_server = rustls::ServerConnection::new(Arc::new(x25519_server_cfg)).unwrap();
    let (cf_1b, sf_1b) = complete_tls13_handshake(&mut pqc_client_1b, &mut x25519_server);
    assert_eq!(
        (cf_1b, sf_1b),
        (2, 2),
        "fresh PQC client -> X25519-only server must traverse HelloRetryRequest"
    );
    assert_eq!(
        pqc_client_1b
            .negotiated_key_exchange_group()
            .map(|g| g.name()),
        Some(NamedGroup::X25519),
        "PQC client talking to X25519-only server must fall back to X25519"
    );

    let TrustAnchors::Custom(ca_certs) = ca.trust_anchors() else {
        unreachable!()
    };

    // Direction 2a: X25519-first classical client ([X25519, SECP256R1, SECP384R1]) -> PQC Unison server.
    // Since rustls 0.23.49, `NamedGroup::rank()` ranks `secp384r1` (rank 1) above `X25519`/`secp256r1`
    // (rank 2), so when `secp384r1` is in `supported_groups` alongside an `X25519` initial key share,
    // the server issues HelloRetryRequest `(2, 2)` to negotiate `secp384r1`.
    let mut roots_2a = rustls::RootCertStore::empty();
    roots_2a.add(ca_certs[0].clone()).unwrap();
    let mut x25519_client_cfg = rustls::ClientConfig::builder_with_provider(x25519_first_provider)
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_root_certificates(roots_2a)
        .with_no_client_auth();
    x25519_client_cfg.alpn_protocols = vec![UNISON_ALPN.to_vec()];

    let mut x25519_client = rustls::ClientConnection::new(
        Arc::new(x25519_client_cfg),
        ServerName::try_from("leaf.internal").unwrap(),
    )
    .unwrap();
    let mut pqc_server_2a = rustls::ServerConnection::new(Arc::clone(&pqc_server_cfg)).unwrap();
    let (cf_2a, sf_2a) = complete_tls13_handshake(&mut x25519_client, &mut pqc_server_2a);
    assert_eq!(
        (cf_2a, sf_2a),
        (2, 2),
        "X25519-first client advertising secp384r1 -> PQC server upgrades to secp384r1 via HRR"
    );
    assert_eq!(
        pqc_server_2a
            .negotiated_key_exchange_group()
            .map(|g| g.name()),
        Some(NamedGroup::secp384r1)
    );

    // Direction 2b: ring 0.23.48 classical client (secp384r1 key share) -> PQC Unison server (1-RTT -> secp384r1)
    let mut roots_2b = rustls::RootCertStore::empty();
    roots_2b.add(ca_certs[0].clone()).unwrap();
    let mut ring_client_cfg = rustls::ClientConfig::builder_with_provider(ring_02348_provider)
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_root_certificates(roots_2b)
        .with_no_client_auth();
    ring_client_cfg.alpn_protocols = vec![UNISON_ALPN.to_vec()];

    let mut ring_client = rustls::ClientConnection::new(
        Arc::new(ring_client_cfg),
        ServerName::try_from("leaf.internal").unwrap(),
    )
    .unwrap();
    let mut pqc_server_2b = rustls::ServerConnection::new(pqc_server_cfg).unwrap();
    let (cf_2b, sf_2b) = complete_tls13_handshake(&mut ring_client, &mut pqc_server_2b);
    assert_eq!(
        (cf_2b, sf_2b),
        (1, 1),
        "ring 0.23.48 classical client -> PQC server must complete in 1-RTT"
    );
    assert_eq!(
        pqc_server_2b
            .negotiated_key_exchange_group()
            .map(|g| g.name()),
        Some(NamedGroup::secp384r1)
    );
}
