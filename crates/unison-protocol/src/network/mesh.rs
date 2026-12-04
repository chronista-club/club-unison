//! Internal mesh trust helpers.
//!
//! Two primitives for establishing TLS trust between Unison endpoints under a
//! single operator's control, **without a public CA**:
//!
//! - [`InternalMeshKeypair`] — one self-signed cert shared by a server and its
//!   client. Simplest; fits a single fixed pair (e.g. broker ↔ TUI).
//! - [`MeshCa`] — a private certificate authority that signs a per-server leaf
//!   cert. Scales to many servers: clients trust only the CA, and adding a
//!   server needs no client-side change.
//!
//! Both pair with [`CertSource`] on the server and [`TrustAnchors`] on the
//! client — the library still does not pick a trust model, it just makes the
//! mesh quadrant ergonomic.

use std::sync::Arc;

use anyhow::{Context, Result};
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::sign::CertifiedKey;
use time::{Duration, OffsetDateTime};

use super::cert::{CertSource, generate_self_signed_with_der};
use super::default_crypto_provider;
use super::trust::TrustAnchors;

/// Key / signature algorithm used when generating internal mesh certificates
/// ([`MeshCa`] and [`InternalMeshKeypair`]).
///
/// Defaults to [`Self::EcdsaP384`] (`secp384r1` + SHA-384) for newly generated
/// CAs and leaf certificates, while [`Self::EcdsaP256`] remains supported for
/// explicit compatibility and dual-root rotation tests. Existing PEM-persisted
/// P-256 and P-384 CAs load transparently via [`MeshCa::from_pem`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MeshKeyAlgorithm {
    /// ECDSA over NIST P-256 (`secp256r1`) with SHA-256.
    EcdsaP256,
    /// ECDSA over NIST P-384 (`secp384r1`) with SHA-384 (default).
    #[default]
    EcdsaP384,
}

impl MeshKeyAlgorithm {
    pub(super) fn rcgen_alg(self) -> &'static rcgen::SignatureAlgorithm {
        match self {
            Self::EcdsaP256 => &rcgen::PKCS_ECDSA_P256_SHA256,
            Self::EcdsaP384 => &rcgen::PKCS_ECDSA_P384_SHA384,
        }
    }
}

/// Paired server cert + client trust anchor for internal mesh communication.
///
/// Both halves are derived from a single freshly-generated self-signed cert,
/// so the client's [`TrustAnchors::Custom`] contains exactly the cert that
/// the server presents.
///
/// # When to use
///
/// Fits exactly one server bound to its client(s) by a shared cert (e.g. HG
/// broker ↔ Heaven's Door TUI). For a mesh of many servers use [`MeshCa`]
/// instead — sharing one `InternalMeshKeypair` across N servers means sharing
/// one private key (no per-server compromise isolation), and generating N of
/// them forces every client onto an O(N) trust list.
///
/// # Example
///
/// ```no_run
/// use unison::network::mesh::InternalMeshKeypair;
///
/// let pair = InternalMeshKeypair::generate(
///     ["broker.local".into(), "*.unison.svc.cluster.local".into()],
/// )?;
///
/// // Server uses `pair.server_cert_source`
/// // Client uses `pair.client_trust_anchors`
/// # Ok::<_, anyhow::Error>(())
/// ```
pub struct InternalMeshKeypair {
    /// Server-side: feed this into [`crate::network::ProtocolServer`]'s builder.
    pub server_cert_source: CertSource,
    /// Client-side: feed this into [`crate::network::ProtocolClient`]'s builder.
    pub client_trust_anchors: TrustAnchors,
}

impl InternalMeshKeypair {
    /// Generate a fresh ECDSA P-384 self-signed cert for the given SANs,
    /// returning both the server `CertSource` and the matching client `TrustAnchors`.
    ///
    /// Each call generates a new key — the pair is bound by the cert material.
    pub fn generate(sans: impl IntoIterator<Item = String>) -> Result<Self> {
        Self::generate_with_algorithm(sans, MeshKeyAlgorithm::default())
    }

    /// Generate a fresh self-signed cert using the specified [`MeshKeyAlgorithm`].
    pub fn generate_with_algorithm(
        sans: impl IntoIterator<Item = String>,
        alg: MeshKeyAlgorithm,
    ) -> Result<Self> {
        let sans: Vec<String> = sans.into_iter().collect();
        let (certified_key, cert_der) = generate_self_signed_with_der(sans, alg)?;

        Ok(Self {
            server_cert_source: CertSource::Provided {
                certified_key: Arc::clone(&certified_key),
            },
            client_trust_anchors: TrustAnchors::Custom(vec![cert_der]),
        })
    }
}

/// A private certificate authority for an internal Unison mesh.
///
/// Where [`InternalMeshKeypair`] binds one server to its client by a shared
/// self-signed cert, `MeshCa` scales to many servers: one CA signs a
/// per-server leaf cert, and every client trusts just the CA.
///
/// - **O(1) client trust** — clients hold only the CA cert (via
///   [`trust_anchors`](Self::trust_anchors)); a new server needs no client
///   change.
/// - **per-server keys** — each [`issue`](Self::issue) call mints a fresh leaf
///   key, so one compromised server does not expose the others.
/// - **rotation** — re-issue a leaf; the CA is unchanged.
///
/// Client-side this needs **no new code**: [`trust_anchors`](Self::trust_anchors)
/// returns [`TrustAnchors::Custom`], whose `RootCertStore` lets rustls
/// chain-verify any leaf the CA signed.
///
/// The CA is persisted as PEM ([`to_pem`](Self::to_pem) /
/// [`from_pem`](Self::from_pem)). The CA private key can mint a certificate
/// for any mesh identity — guard it like any other root secret.
///
/// # Example
///
/// ```no_run
/// use unison::network::mesh::MeshCa;
///
/// // Control plane: generate once, persist the PEM securely.
/// let ca = MeshCa::generate()?;
/// let (ca_cert_pem, ca_key_pem) = ca.to_pem();
///
/// // Server side: issue a leaf cert for this server's identity.
/// let server_cert = ca.issue(["cp.fleetstage.cloud".into()])?;
///
/// // Client side: trust just the CA — unchanged as servers come and go.
/// let client_trust = ca.trust_anchors();
/// # Ok::<_, anyhow::Error>(())
/// ```
pub struct MeshCa {
    /// Signs leaf certs and carries the CA's distinguished name / key usages.
    issuer: Issuer<'static, KeyPair>,
    /// CA cert DER — for client trust anchors and issued-leaf chains.
    ca_cert_der: CertificateDer<'static>,
    /// CA cert PEM — retained so [`to_pem`](Self::to_pem) needs no re-encode.
    ca_cert_pem: String,
}

impl MeshCa {
    /// CA certificate validity (days). The CA outlives many leaf rotations.
    const CA_VALIDITY_DAYS: i64 = 3650;
    /// Default issued-leaf validity (days). Rotate by re-issuing.
    const LEAF_VALIDITY_DAYS: i64 = 90;

    /// Generate a fresh ECDSA P-384 mesh CA — a new key plus a self-signed CA certificate.
    pub fn generate() -> Result<Self> {
        Self::generate_with_algorithm(MeshKeyAlgorithm::default())
    }

    /// Generate a fresh mesh CA with an explicit [`MeshKeyAlgorithm`].
    pub fn generate_with_algorithm(alg: MeshKeyAlgorithm) -> Result<Self> {
        let mut params = CertificateParams::new(Vec::<String>::new())
            .context("MeshCa: building CA certificate params")?;
        // A real CA: BasicConstraints CA:TRUE + keyCertSign so rustls accepts
        // it as an issuer and chain-verifies leaves against it.
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::CrlSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        params
            .distinguished_name
            .push(DnType::CommonName, "Unison Mesh CA");
        let now = OffsetDateTime::now_utc();
        params.not_before = now - Duration::hours(1);
        params.not_after = now + Duration::days(Self::CA_VALIDITY_DAYS);

        let ca_key = KeyPair::generate_for(alg.rcgen_alg()).context("MeshCa: generating CA key")?;
        let ca_cert = params
            .self_signed(&ca_key)
            .context("MeshCa: self-signing CA certificate")?;
        let ca_cert_der = ca_cert.der().clone();
        let ca_cert_pem = ca_cert.pem();
        let issuer = Issuer::new(params, ca_key);

        Ok(Self {
            issuer,
            ca_cert_der,
            ca_cert_pem,
        })
    }

    /// Load a CA previously serialized with [`to_pem`](Self::to_pem) (supports both P-256 and P-384).
    pub fn from_pem(ca_cert_pem: &str, ca_key_pem: &str) -> Result<Self> {
        let ca_key = KeyPair::from_pem(ca_key_pem).context("MeshCa: parsing CA key PEM")?;
        let issuer = Issuer::from_ca_cert_pem(ca_cert_pem, ca_key)
            .context("MeshCa: parsing CA certificate PEM")?;
        // `Issuer` は CA cert DER を保持しない (rcgen の設計) ため、rustls 用の
        // trust anchor / leaf chain に渡す DER は PEM から独立に取り出す。
        let ca_cert_der = CertificateDer::from_pem_slice(ca_cert_pem.as_bytes())
            .map_err(|e| anyhow::anyhow!("MeshCa: parsing CA certificate PEM: {e}"))?;

        Ok(Self {
            issuer,
            ca_cert_der,
            ca_cert_pem: ca_cert_pem.to_string(),
        })
    }

    /// Return the public CA certificate PEM without touching or serializing the private key.
    ///
    /// Prefer this over [`to_pem`](Self::to_pem) when distributing trust anchors or building
    /// a rotation CA bundle (`old_ca.pem + new_ca.pem`).
    pub fn ca_cert_pem(&self) -> &str {
        &self.ca_cert_pem
    }

    /// Serialize the CA as `(cert PEM, key PEM)` for persistence.
    ///
    /// **The key PEM can mint a certificate for any mesh identity** — store it
    /// with the same care as any root credential (restricted perms, secret
    /// manager). The cert PEM is public.
    pub fn to_pem(&self) -> (String, String) {
        (self.ca_cert_pem.clone(), self.issuer.key().serialize_pem())
    }

    /// Issue a CA-signed ECDSA P-384 leaf certificate for `sans`, as a server [`CertSource`].
    ///
    /// The returned [`CertSource::Provided`] carries the `[leaf, CA]` chain and
    /// a fresh per-leaf key. A client that trusts this CA (via
    /// [`trust_anchors`](Self::trust_anchors)) chain-verifies the leaf with no
    /// extra configuration. Leaf validity defaults to 90 days — rotate by
    /// re-issuing.
    pub fn issue(&self, sans: impl IntoIterator<Item = String>) -> Result<CertSource> {
        self.issue_with_algorithm(sans, MeshKeyAlgorithm::default())
    }

    /// Issue a CA-signed leaf certificate using an explicit leaf [`MeshKeyAlgorithm`].
    pub fn issue_with_algorithm(
        &self,
        sans: impl IntoIterator<Item = String>,
        alg: MeshKeyAlgorithm,
    ) -> Result<CertSource> {
        let sans: Vec<String> = sans.into_iter().collect();
        let mut params =
            CertificateParams::new(sans).context("MeshCa: building leaf certificate params")?;
        // A leaf, explicitly not a CA. `ServerAuth` EKU is required: under
        // `TrustAnchors::Custom([ca])` rustls runs its webpki verifier, which
        // checks the leaf carries the serverAuth extended key usage.
        params.is_ca = IsCa::ExplicitNoCa;
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        let now = OffsetDateTime::now_utc();
        params.not_before = now - Duration::hours(1);
        params.not_after = now + Duration::days(Self::LEAF_VALIDITY_DAYS);

        let leaf_key =
            KeyPair::generate_for(alg.rcgen_alg()).context("MeshCa: generating leaf key")?;
        let leaf_cert = params
            .signed_by(&leaf_key, &self.issuer)
            .context("MeshCa: signing leaf certificate")?;

        let leaf_der = leaf_cert.der().clone();
        let key_der = leaf_key.serialize_der();
        let private_key = PrivateKeyDer::try_from(key_der)
            .map_err(|e| anyhow::anyhow!("MeshCa: leaf key parse: {e}"))?;
        let signing_key = default_crypto_provider()
            .key_provider
            .load_private_key(private_key)
            .map_err(|e| anyhow::anyhow!("MeshCa: leaf signing key build: {e}"))?;

        // Present [leaf, CA] as the chain. With `trust_anchors()` the CA is the
        // client's root; shipping the chain is standard TLS practice.
        let chain = vec![leaf_der, self.ca_cert_der.clone()];
        Ok(CertSource::Provided {
            certified_key: Arc::new(CertifiedKey::new(chain, signing_key)),
        })
    }

    /// The client-side trust anchor for this CA — `Custom([CA cert])`.
    ///
    /// Every client in the mesh uses this; it does **not** change when servers
    /// are added or their leaf certs rotate.
    pub fn trust_anchors(&self) -> TrustAnchors {
        TrustAnchors::Custom(vec![self.ca_cert_der.clone()])
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rustls::RootCertStore;
    use rustls::client::WebPkiServerVerifier;
    use rustls::client::danger::ServerCertVerifier;
    use rustls::pki_types::{ServerName, UnixTime};

    use super::*;

    /// `issue()` が返す `CertSource::Provided` から `[leaf, ca]` チェーンを取り出す。
    fn chain_of(src: &CertSource) -> Vec<CertificateDer<'static>> {
        match src {
            CertSource::Provided { certified_key } => certified_key.cert.clone(),
            _ => panic!("MeshCa::issue must return CertSource::Provided"),
        }
    }

    /// `MeshCa` の CA cert を 1 つだけ含む `RootCertStore` から検証器を作る。
    fn verifier_trusting(ca: &MeshCa) -> Arc<WebPkiServerVerifier> {
        let TrustAnchors::Custom(ca_certs) = ca.trust_anchors() else {
            panic!("trust_anchors() must be Custom");
        };
        let mut roots = RootCertStore::empty();
        roots
            .add(ca_certs[0].clone())
            .expect("add CA to root store");
        WebPkiServerVerifier::builder_with_provider(Arc::new(roots), default_crypto_provider())
            .build()
            .expect("build WebPkiServerVerifier")
    }

    #[test]
    fn generate_succeeds() {
        MeshCa::generate().expect("MeshCa::generate");
    }

    #[test]
    fn pem_roundtrip_preserves_the_ca() {
        let ca = MeshCa::generate().unwrap();
        let (cert_pem, key_pem) = ca.to_pem();
        let reloaded = MeshCa::from_pem(&cert_pem, &key_pem).expect("from_pem");

        let TrustAnchors::Custom(orig) = ca.trust_anchors() else {
            unreachable!()
        };
        let TrustAnchors::Custom(back) = reloaded.trust_anchors() else {
            unreachable!()
        };
        assert_eq!(orig, back, "reloaded CA must point at the same cert");
    }

    #[test]
    fn issue_returns_a_leaf_ca_chain() {
        let ca = MeshCa::generate().unwrap();
        let chain = chain_of(&ca.issue(["leaf.test".to_string()]).expect("issue"));

        assert_eq!(chain.len(), 2, "chain should be [leaf, ca]");
        let TrustAnchors::Custom(ca_certs) = ca.trust_anchors() else {
            unreachable!()
        };
        assert_eq!(chain[1], ca_certs[0], "chain[1] must be the CA cert");
    }

    #[test]
    fn issued_leaf_verifies_against_its_ca() {
        let ca = MeshCa::generate().unwrap();
        let chain = chain_of(&ca.issue(["leaf.test".to_string()]).unwrap());
        let verifier = verifier_trusting(&ca);

        verifier
            .verify_server_cert(
                &chain[0],
                &chain[1..],
                &ServerName::try_from("leaf.test").unwrap(),
                &[],
                UnixTime::now(),
            )
            .expect("a CA-signed leaf must verify against that CA's trust anchor");
    }

    #[test]
    fn leaf_is_rejected_by_an_unrelated_ca() {
        let ca_a = MeshCa::generate().unwrap();
        let ca_b = MeshCa::generate().unwrap();
        let chain = chain_of(&ca_a.issue(["leaf.test".to_string()]).unwrap());

        // CA-B の trust anchor で CA-A 発行の leaf を検証 → 失敗するはず。
        let result = verifier_trusting(&ca_b).verify_server_cert(
            &chain[0],
            &chain[1..],
            &ServerName::try_from("leaf.test").unwrap(),
            &[],
            UnixTime::now(),
        );
        assert!(
            result.is_err(),
            "a leaf signed by an unrelated CA must not verify"
        );
    }

    #[test]
    fn reloaded_ca_still_issues_verifiable_leaves() {
        let ca = MeshCa::generate().unwrap();
        let (cert_pem, key_pem) = ca.to_pem();
        let reloaded = MeshCa::from_pem(&cert_pem, &key_pem).unwrap();

        // from_pem 後の CA が発行した leaf も、元 CA の trust anchor で検証できる。
        let chain = chain_of(&reloaded.issue(["leaf.test".to_string()]).unwrap());
        verifier_trusting(&ca)
            .verify_server_cert(
                &chain[0],
                &chain[1..],
                &ServerName::try_from("leaf.test").unwrap(),
                &[],
                UnixTime::now(),
            )
            .expect("leaf from a reloaded CA must verify against the original trust anchor");
    }

    // X.509 DER 上の ASN.1 OID TLV (0x06 + length + value) — 余計な parser 依存を増やさずに
    // 公開鍵曲線と署名アルゴリズムを直接検証する。
    // secp256r1 (1.2.840.10045.3.1.7)
    const DER_OID_SECP256R1: &[u8] = &[0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07];
    // secp384r1 (1.3.132.0.34)
    const DER_OID_SECP384R1: &[u8] = &[0x06, 0x05, 0x2b, 0x81, 0x04, 0x00, 0x22];
    // ecdsa-with-SHA256 (1.2.840.10045.4.3.2)
    const DER_OID_ECDSA_SHA256: &[u8] =
        &[0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x02];
    // ecdsa-with-SHA384 (1.2.840.10045.4.3.3)
    const DER_OID_ECDSA_SHA384: &[u8] =
        &[0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x04, 0x03, 0x03];

    fn contains_subslice(haystack: &[u8], needle: &[u8]) -> bool {
        haystack.windows(needle.len()).any(|w| w == needle)
    }

    #[test]
    fn default_generate_and_issue_use_ecdsa_p384() {
        let ca = MeshCa::generate().expect("MeshCa::generate");
        let chain = chain_of(&ca.issue(["leaf.test".to_string()]).expect("issue"));

        // chain[1] = CA (P-384 public key + ecdsa-with-SHA384 self-signature)
        assert!(contains_subslice(chain[1].as_ref(), DER_OID_SECP384R1));
        assert!(contains_subslice(chain[1].as_ref(), DER_OID_ECDSA_SHA384));
        assert!(!contains_subslice(chain[1].as_ref(), DER_OID_SECP256R1));

        // chain[0] = leaf (P-384 public key + signed by P-384 CA with SHA384)
        assert!(contains_subslice(chain[0].as_ref(), DER_OID_SECP384R1));
        assert!(contains_subslice(chain[0].as_ref(), DER_OID_ECDSA_SHA384));
        assert!(!contains_subslice(chain[0].as_ref(), DER_OID_SECP256R1));
    }

    #[test]
    fn explicit_p256_and_p384_algorithms_interoperate_across_reload() {
        // 既存の P-256 CA を再現し、PEM 往復後に P-256 leaf / P-384 leaf の両方を発行・検証する。
        let p256_ca = MeshCa::generate_with_algorithm(MeshKeyAlgorithm::EcdsaP256).unwrap();
        let (cert_pem, key_pem) = p256_ca.to_pem();
        assert_eq!(p256_ca.ca_cert_pem(), cert_pem);

        let reloaded_p256_ca = MeshCa::from_pem(&cert_pem, &key_pem).unwrap();
        let verifier_p256 = verifier_trusting(&reloaded_p256_ca);

        for leaf_alg in [MeshKeyAlgorithm::EcdsaP256, MeshKeyAlgorithm::EcdsaP384] {
            let chain = chain_of(
                &reloaded_p256_ca
                    .issue_with_algorithm(["leaf.test".to_string()], leaf_alg)
                    .unwrap(),
            );
            let expected_curve = match leaf_alg {
                MeshKeyAlgorithm::EcdsaP256 => DER_OID_SECP256R1,
                MeshKeyAlgorithm::EcdsaP384 => DER_OID_SECP384R1,
            };
            // 署名は CA 鍵 (P-256 → SHA256)、公開鍵曲線は leaf_alg に従う。
            assert!(contains_subslice(chain[0].as_ref(), expected_curve));
            assert!(contains_subslice(chain[0].as_ref(), DER_OID_ECDSA_SHA256));
            verifier_p256
                .verify_server_cert(
                    &chain[0],
                    &chain[1..],
                    &ServerName::try_from("leaf.test").unwrap(),
                    &[],
                    UnixTime::now(),
                )
                .expect("P-256 CA must verify both P-256 and P-384 leaves");
        }
    }

    #[test]
    fn internal_mesh_keypair_defaults_to_p384_and_supports_p256() {
        let p384_pair = InternalMeshKeypair::generate(["broker.test".to_string()]).unwrap();
        let TrustAnchors::Custom(p384_certs) = p384_pair.client_trust_anchors else {
            panic!("expected Custom trust anchors");
        };
        assert!(contains_subslice(p384_certs[0].as_ref(), DER_OID_SECP384R1));
        assert!(contains_subslice(
            p384_certs[0].as_ref(),
            DER_OID_ECDSA_SHA384
        ));

        let p256_pair = InternalMeshKeypair::generate_with_algorithm(
            ["broker.test".to_string()],
            MeshKeyAlgorithm::EcdsaP256,
        )
        .unwrap();
        let TrustAnchors::Custom(p256_certs) = p256_pair.client_trust_anchors else {
            panic!("expected Custom trust anchors");
        };
        assert!(contains_subslice(p256_certs[0].as_ref(), DER_OID_SECP256R1));
        assert!(contains_subslice(
            p256_certs[0].as_ref(),
            DER_OID_ECDSA_SHA256
        ));
    }
}
