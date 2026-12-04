//! Trust anchor abstraction for QUIC TLS clients.
//!
//! # Design
//!
//! Mirrors [`crate::network::cert::CertSource`] on the client side. The
//! library does not pick a trust model — the operator does, via one of the
//! [`TrustAnchors`] variants.
//!
//! # Trust quadrant mapping
//!
//! | Scenario | Variant |
//! |----------|---------|
//! | Connect to public server (CA chain) | [`TrustAnchors::System`] |
//! | Internal mesh, fixed pair | [`TrustAnchors::Custom`] (via [`super::mesh::InternalMeshKeypair`]) |
//! | Internal mesh, many servers (private CA) | [`TrustAnchors::Custom`] (via [`super::mesh::MeshCa::trust_anchors`]) |
//! | Dev against `dev_localhost()` server | [`TrustAnchors::SkipVerification`] |

use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, RootCertStore, SignatureScheme};

use super::default_crypto_provider;

/// Trust anchors used by the client to verify server certificates.
#[derive(Clone)]
pub enum TrustAnchors {
    /// Trust the OS-native CA bundle (via `webpki-roots`'s Mozilla bundled set).
    ///
    /// Suitable for connecting to public servers whose certs come from a
    /// well-known CA chain.
    System,

    /// Trust only the certs in this list (pinned CAs or self-issued certs).
    ///
    /// Suitable for internal mesh — pair this with
    /// [`super::cert::CertSource::SelfSigned`] on the server side. The helper
    /// [`super::mesh::InternalMeshKeypair::generate`] returns both halves.
    Custom(Vec<CertificateDer<'static>>),

    /// **DEV ONLY** — skip all server certificate verification.
    ///
    /// Suitable for dev quickstart against
    /// [`super::cert::CertSource::dev_localhost`]. A `tracing::warn!` is
    /// emitted on every client build.
    ///
    /// **DO NOT USE IN PRODUCTION**: an attacker on the network path can
    /// impersonate any server.
    SkipVerification,
}

impl TrustAnchors {
    /// Parse one or more PEM-encoded X.509 certificates (e.g. a single CA cert
    /// or a dual-root rotation bundle `old_ca.pem + new_ca.pem`) into
    /// [`TrustAnchors::Custom`].
    ///
    /// Strictly validates framing and content in a single state machine:
    /// 1. Splits on both `\n` and `\r`; outside `CERTIFICATE` sections only empty/whitespace
    ///    lines and `#` comments are allowed (rejecting stray Base64, typos like `----BEGIN`,
    ///    `TRUSTED CERTIFICATE`, or `PRIVATE KEY` sections without silent skipping).
    /// 2. Every `-----BEGIN CERTIFICATE-----` must be closed by `-----END CERTIFICATE-----`
    ///    before another header or EOF (rejecting truncated/unclosed sections in a bundle).
    /// 3. At least one `CERTIFICATE` section is present, and every decoded section is
    ///    verified as a valid X.509 trust anchor via [`RootCertStore::add`].
    pub fn from_pem_slice(pem_bytes: &[u8]) -> Result<Self> {
        const MAX_CERT_SECTION_BYTES: usize = 16 * 1024 * 1024;

        let mut certs = Vec::new();
        let mut roots = RootCertStore::empty();
        let mut current_block: Option<Vec<u8>> = None;

        for raw_line in pem_bytes.split(|&b| b == b'\n' || b == b'\r') {
            let trimmed = trim_ascii_whitespace(raw_line);
            match &mut current_block {
                None => {
                    if trimmed.is_empty() || trimmed.starts_with(b"#") {
                        continue;
                    }
                    if raw_line.starts_with(b"-----BEGIN ")
                        && trim_ascii_end(raw_line) == b"-----BEGIN CERTIFICATE-----"
                    {
                        current_block = Some(Vec::from(&b"-----BEGIN CERTIFICATE-----\n"[..]));
                    } else {
                        anyhow::bail!(
                            "unexpected line outside CERTIFICATE section in PEM input: {}",
                            String::from_utf8_lossy(trimmed)
                        );
                    }
                }
                Some(buf) => {
                    if raw_line.starts_with(b"-----END ")
                        && trim_ascii_end(raw_line) == b"-----END CERTIFICATE-----"
                    {
                        buf.extend_from_slice(b"-----END CERTIFICATE-----\n");
                        let block = current_block.take().expect("in certificate section");
                        let idx = certs.len() + 1;

                        let mut decoded = CertificateDer::pem_slice_iter(&block);
                        let cert = decoded
                            .next()
                            .ok_or_else(|| anyhow::anyhow!("empty PEM CERTIFICATE section #{idx}"))?
                            .map_err(|e| {
                                anyhow::anyhow!(
                                    "failed to decode PEM CERTIFICATE section #{idx}: {e}"
                                )
                            })?;
                        if decoded.next().is_some() {
                            anyhow::bail!("unexpected multiple items in PEM section #{idx}");
                        }

                        roots.add(cert.clone()).with_context(|| {
                            format!("invalid X.509 trust anchor in PEM CERTIFICATE section #{idx}")
                        })?;
                        certs.push(cert);
                    } else if trimmed.starts_with(b"-") {
                        anyhow::bail!(
                            "malformed or unclosed CERTIFICATE section #{} at line: {}",
                            certs.len() + 1,
                            String::from_utf8_lossy(trimmed)
                        );
                    } else {
                        if buf.len().saturating_add(raw_line.len()) > MAX_CERT_SECTION_BYTES {
                            anyhow::bail!(
                                "PEM CERTIFICATE section #{} is too large",
                                certs.len() + 1
                            );
                        }
                        buf.extend_from_slice(raw_line);
                        buf.push(b'\n');
                    }
                }
            }
        }

        if current_block.is_some() {
            anyhow::bail!(
                "unclosed PEM CERTIFICATE section #{} (missing -----END CERTIFICATE-----)",
                certs.len() + 1
            );
        }

        if certs.is_empty() {
            anyhow::bail!("no CERTIFICATE sections found in PEM input");
        }

        Ok(Self::Custom(certs))
    }

    /// Read a PEM file containing one or more trusted CA / server certificates
    /// into [`TrustAnchors::Custom`].
    pub fn from_pem_file(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let bytes = std::fs::read(path)
            .with_context(|| format!("failed to read CA certificate file: {}", path.display()))?;
        Self::from_pem_slice(&bytes)
            .with_context(|| format!("invalid CA certificate file: {}", path.display()))
    }

    /// Build the underlying [`rustls::ClientConfig`] for this trust mode.
    pub fn build_client_config(self) -> Result<Arc<rustls::ClientConfig>> {
        let builder = rustls::ClientConfig::builder_with_provider(default_crypto_provider())
            .with_safe_default_protocol_versions()
            .context("failed to configure TLS protocol versions")?;

        let mut config = match self {
            Self::System => {
                let mut roots = RootCertStore::empty();
                roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
                builder.with_root_certificates(roots).with_no_client_auth()
            }
            Self::Custom(certs) => {
                let mut roots = RootCertStore::empty();
                for cert in certs {
                    roots
                        .add(cert)
                        .context("failed to add custom CA certificate to root store")?;
                }
                builder.with_root_certificates(roots).with_no_client_auth()
            }
            Self::SkipVerification => {
                tracing::warn!(
                    "TrustAnchors::SkipVerification — server certificates will NOT be \
                     verified. DEV / TEST ONLY, never use in production."
                );
                builder
                    .dangerous()
                    .with_custom_certificate_verifier(Arc::new(SkipServerVerification))
                    .with_no_client_auth()
            }
        };

        // QUIC は ALPN 必須 (RFC 9001 §8.1)。 server (quic.rs) と同一 label で
        // 合意する。 全 trust mode 共通。 SSOT は `super::UNISON_ALPN`。
        config.alpn_protocols = vec![super::UNISON_ALPN.to_vec()];

        Ok(Arc::new(config))
    }
}

/// Trim trailing ASCII spaces (`' '`) matching PEM header framing rules.
fn trim_ascii_end(mut line: &[u8]) -> &[u8] {
    while let Some((&b' ', rest)) = line.split_last() {
        line = rest;
    }
    line
}

/// Trim leading and trailing ASCII spaces / tabs (`' '` / `'\t'`).
fn trim_ascii_whitespace(mut line: &[u8]) -> &[u8] {
    while let Some((&(b' ' | b'\t'), rest)) = line.split_first() {
        line = rest;
    }
    while let Some((&(b' ' | b'\t'), rest)) = line.split_last() {
        line = rest;
    }
    line
}

/// Certificate verifier that accepts every server cert.
///
/// **Used only when [`TrustAnchors::SkipVerification`] is selected.**
#[derive(Debug)]
pub(crate) struct SkipServerVerification;

impl ServerCertVerifier for SkipServerVerification {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        vec![
            SignatureScheme::RSA_PKCS1_SHA1,
            SignatureScheme::ECDSA_SHA1_Legacy,
            SignatureScheme::RSA_PKCS1_SHA256,
            SignatureScheme::ECDSA_NISTP256_SHA256,
            SignatureScheme::RSA_PKCS1_SHA384,
            SignatureScheme::ECDSA_NISTP384_SHA384,
            SignatureScheme::RSA_PKCS1_SHA512,
            SignatureScheme::ECDSA_NISTP521_SHA512,
            SignatureScheme::RSA_PSS_SHA256,
            SignatureScheme::RSA_PSS_SHA384,
            SignatureScheme::RSA_PSS_SHA512,
            SignatureScheme::ED25519,
            SignatureScheme::ED448,
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// QUIC は ALPN 必須 (RFC 9001 §8.1)。 全 trust mode が `super::UNISON_ALPN` を
    /// client config に設定すること = server (quic.rs) と確実に label 合意できること
    /// を回帰として担保する (Apple `NWProtocolQUIC` 等の厳格実装との interop 前提)。
    #[test]
    fn every_trust_mode_advertises_unison_alpn() {
        let expected = vec![super::super::UNISON_ALPN.to_vec()];
        for anchors in [
            TrustAnchors::System,
            TrustAnchors::Custom(vec![]),
            TrustAnchors::SkipVerification,
        ] {
            let config = anchors.build_client_config().expect("build client config");
            assert_eq!(
                config.alpn_protocols, expected,
                "client config must advertise the unison ALPN"
            );
        }
    }

    #[test]
    fn from_pem_slice_loads_dual_ca_bundle_for_rotation() {
        use crate::network::mesh::{MeshCa, MeshKeyAlgorithm};

        let old_p256 = MeshCa::generate_with_algorithm(MeshKeyAlgorithm::EcdsaP256).unwrap();
        let new_p384 = MeshCa::generate_with_algorithm(MeshKeyAlgorithm::EcdsaP384).unwrap();

        let bundle_pem = format!("{}\n{}", old_p256.ca_cert_pem(), new_p384.ca_cert_pem());
        let anchors = TrustAnchors::from_pem_slice(bundle_pem.as_bytes())
            .expect("dual CA bundle PEM must parse");

        let TrustAnchors::Custom(certs) = &anchors else {
            panic!("from_pem_slice must return TrustAnchors::Custom");
        };
        assert_eq!(certs.len(), 2, "bundle must contain both old and new CAs");

        let config = anchors
            .build_client_config()
            .expect("dual CA bundle must build valid rustls ClientConfig");
        assert_eq!(
            config.alpn_protocols,
            vec![super::super::UNISON_ALPN.to_vec()]
        );
    }

    #[test]
    fn from_pem_slice_rejects_empty_and_corrupt_pem() {
        use crate::network::mesh::MeshCa;

        assert!(
            TrustAnchors::from_pem_slice(b"").is_err(),
            "empty PEM must be rejected"
        );
        assert!(
            TrustAnchors::from_pem_slice(b"not a pem at all").is_err(),
            "PEM without CERTIFICATE section must be rejected"
        );
        let broken_b64 = b"-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n";
        assert!(
            TrustAnchors::from_pem_slice(broken_b64).is_err(),
            "corrupt base64 in CERTIFICATE section must be rejected"
        );

        // 空の CERTIFICATE ボディ (0 byte DER)
        let empty_body = b"-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----\n";
        assert!(
            TrustAnchors::from_pem_slice(empty_body).is_err(),
            "empty CERTIFICATE body must be rejected"
        );

        // Base64 としては合法だが X.509 DER として不正 ("hello" = aGVsbG8=)
        let invalid_der = b"-----BEGIN CERTIFICATE-----\naGVsbG8=\n-----END CERTIFICATE-----\n";
        assert!(
            TrustAnchors::from_pem_slice(invalid_der).is_err(),
            "valid base64 with invalid X.509 DER must be rejected"
        );

        let valid_ca = MeshCa::generate().unwrap();

        // 複数セクションバンドルの片方が壊れた DER → 部分的黙殺せず全体を Err にする
        let mixed_corrupt = format!(
            "{}\n-----BEGIN CERTIFICATE-----\naGVsbG8=\n-----END CERTIFICATE-----\n",
            valid_ca.ca_cert_pem()
        );
        assert!(
            TrustAnchors::from_pem_slice(mixed_corrupt.as_bytes()).is_err(),
            "bundle with one valid cert and one invalid DER cert must fail"
        );

        // 複数セクションバンドルに非 CERTIFICATE セクション (秘密鍵・TRUSTED CERTIFICATE・typo) が混入 → Err
        let (_, key_pem) = valid_ca.to_pem();
        let mixed_key = format!("{}\n{}", valid_ca.ca_cert_pem(), key_pem);
        assert!(
            TrustAnchors::from_pem_slice(mixed_key.as_bytes()).is_err(),
            "bundle containing a PRIVATE KEY section must fail"
        );

        let mixed_typo = format!(
            "{}\n-----BEGIN CERTFICATE-----\naGVsbG8=\n-----END CERTFICATE-----\n",
            valid_ca.ca_cert_pem()
        );
        assert!(
            TrustAnchors::from_pem_slice(mixed_typo.as_bytes()).is_err(),
            "bundle containing a misspelled/unknown PEM header must fail instead of silently skipping"
        );

        let mixed_trusted = format!(
            "{}\n-----BEGIN TRUSTED CERTIFICATE-----\naGVsbG8=\n-----END TRUSTED CERTIFICATE-----\n",
            valid_ca.ca_cert_pem()
        );
        assert!(
            TrustAnchors::from_pem_slice(mixed_trusted.as_bytes()).is_err(),
            "bundle containing TRUSTED CERTIFICATE must fail instead of silently skipping"
        );

        // CR ('\r') 単独改行で埋め込まれた非 CERTIFICATE セクションも素通りせず拒否する
        let cr_mixed_trusted = format!(
            "# comment\r-----BEGIN TRUSTED CERTIFICATE-----\raGVsbG8=\r-----END TRUSTED CERTIFICATE-----\n{}",
            valid_ca.ca_cert_pem()
        );
        assert!(
            TrustAnchors::from_pem_slice(cr_mixed_trusted.as_bytes()).is_err(),
            "CR-delimited non-CERTIFICATE section must fail instead of silently skipping"
        );

        // 1 枚目の END CERTIFICATE が欠落したまま 2 枚目の BEGIN CERTIFICATE に繋がるバンドル → Err
        let unclosed_first = format!("-----BEGIN CERTIFICATE-----\n{}", valid_ca.ca_cert_pem());
        assert!(
            TrustAnchors::from_pem_slice(unclosed_first.as_bytes()).is_err(),
            "unclosed first CERTIFICATE followed by valid second CERTIFICATE must fail"
        );

        // 2 枚目のヘッダが 4 ダッシュ (`----BEGIN`) または先頭空白付き → 黙殺せず Err
        let four_dash = format!(
            "{}\n----BEGIN CERTIFICATE-----\naGVsbG8=\n-----END CERTIFICATE-----\n",
            valid_ca.ca_cert_pem()
        );
        assert!(
            TrustAnchors::from_pem_slice(four_dash.as_bytes()).is_err(),
            "4-dash malformed BEGIN header on second cert must fail"
        );

        let leading_space = format!(
            "{}\n -----BEGIN CERTIFICATE-----\naGVsbG8=\n-----END CERTIFICATE-----\n",
            valid_ca.ca_cert_pem()
        );
        assert!(
            TrustAnchors::from_pem_slice(leading_space.as_bytes()).is_err(),
            "leading space before BEGIN header on second cert must fail"
        );
    }

    #[test]
    fn from_pem_file_loads_bundle_and_reports_missing_path() {
        use crate::network::mesh::MeshCa;

        let ca = MeshCa::generate().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let bundle_path = dir.path().join("ca-bundle.pem");
        std::fs::write(&bundle_path, ca.ca_cert_pem()).unwrap();

        let anchors = TrustAnchors::from_pem_file(&bundle_path).expect("load CA PEM from file");
        let TrustAnchors::Custom(certs) = anchors else {
            panic!("expected TrustAnchors::Custom");
        };
        assert_eq!(certs.len(), 1);

        let missing = dir.path().join("does-not-exist.pem");
        assert!(TrustAnchors::from_pem_file(&missing).is_err());
    }
}
