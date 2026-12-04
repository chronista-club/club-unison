//! BridgeConfig — `unison.json` config schema for `unison-mcp`.
//!
//! Optional config file。 指定された場合、 default endpoint と trust mode を提供する
//! (= tool arg で個別 override 可能)。
//!
//! # Example `unison.json`
//!
//! ```json
//! {
//!   "endpoint": "quic://[::1]:7878",
//!   "trust": "skip"
//! }
//! ```

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// Bridge 全体の config。 全 field optional、 omit 時は tool 引数に従う。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct BridgeConfig {
    /// Default Unison endpoint (= 例: `"quic://[::1]:7878"`)、 tool arg で override 可能
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,

    /// Default trust mode (= `"skip"` / `"system"`)、 tool arg で override 可能
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust: Option<TrustMode>,

    /// Custom CA certificate / bundle PEM path for internal mesh servers (mutually exclusive with `trust`)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_cert: Option<PathBuf>,
}

/// Trust anchor mode (= unison::network::TrustAnchors に対応する serializable enum)
///
/// config / tool arg で未指定の場合、 bridge は endpoint が loopback なら
/// `Skip`、 それ以外なら `System` を選ぶ (= secure-by-default、 [`crate::bridge`]
/// 参照)。 ここに固定 default は持たせない。
/// variant doc は schemars 経由で JSON Schema description になり client (= LLM
/// agent) に露出するため英語で書く。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum TrustMode {
    /// Skip certificate verification (dev only; for loopback self-signed servers)
    Skip,
    /// Verify against the OS / webpki-roots trust store (for public servers)
    System,
}

impl TrustMode {
    /// `unison::network::TrustAnchors` に変換
    pub fn to_anchors(self) -> unison::network::TrustAnchors {
        match self {
            Self::Skip => unison::network::TrustAnchors::SkipVerification,
            Self::System => unison::network::TrustAnchors::System,
        }
    }

    /// 構造化レスポンス / ログ用の小文字ラベル
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Skip => "skip",
            Self::System => "system",
        }
    }
}

impl BridgeConfig {
    /// 設定の整合性を検証する（`trust` と `ca_cert` の同時指定を拒否）。
    pub fn validate(&self) -> Result<()> {
        if self.trust.is_some() && self.ca_cert.is_some() {
            anyhow::bail!("BridgeConfig cannot specify both `trust` and `ca_cert`; choose one");
        }
        Ok(())
    }

    /// JSON ファイルから config を読み込む
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let text =
            std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
        let cfg: Self =
            serde_json::from_str(&text).with_context(|| format!("parse {}", path.display()))?;
        cfg.validate()
            .with_context(|| format!("validate {}", path.display()))?;
        Ok(cfg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_serde_round_trip() {
        let cfg = BridgeConfig {
            endpoint: Some("quic://[::1]:7878".to_string()),
            trust: Some(TrustMode::System),
            ca_cert: None,
        };
        let json = serde_json::to_string(&cfg).unwrap();
        let restored: BridgeConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(restored.endpoint.as_deref(), Some("quic://[::1]:7878"));
        assert_eq!(restored.trust, Some(TrustMode::System));
    }

    #[test]
    fn config_defaults_to_empty() {
        let cfg = BridgeConfig::default();
        assert!(cfg.endpoint.is_none());
        assert!(cfg.trust.is_none());
    }

    #[test]
    fn config_parses_partial_json() {
        // endpoint だけ指定、 trust は default
        let cfg: BridgeConfig =
            serde_json::from_str(r#"{ "endpoint": "quic://localhost:8000" }"#).unwrap();
        assert_eq!(cfg.endpoint.as_deref(), Some("quic://localhost:8000"));
        assert!(cfg.trust.is_none());
    }

    #[test]
    fn trust_mode_serializes_lowercase() {
        let json = serde_json::to_string(&TrustMode::Skip).unwrap();
        assert_eq!(json, r#""skip""#);
        let json = serde_json::to_string(&TrustMode::System).unwrap();
        assert_eq!(json, r#""system""#);
    }

    #[test]
    fn config_parses_ca_cert_and_rejects_conflict_with_trust() {
        let cfg: BridgeConfig = serde_json::from_str(
            r#"{ "endpoint": "quic://cp.internal:7878", "ca_cert": "/etc/unison/ca-bundle.pem" }"#,
        )
        .unwrap();
        assert_eq!(
            cfg.ca_cert.as_deref(),
            Some(Path::new("/etc/unison/ca-bundle.pem"))
        );
        cfg.validate().expect("ca_cert without trust is valid");

        let dir = tempfile::tempdir().unwrap();
        let bad_cfg_path = dir.path().join("bad.json");
        std::fs::write(
            &bad_cfg_path,
            r#"{ "trust": "system", "ca_cert": "/etc/unison/ca.pem" }"#,
        )
        .unwrap();
        assert!(
            BridgeConfig::from_file(&bad_cfg_path).is_err(),
            "setting both trust and ca_cert in BridgeConfig must fail validation"
        );
    }
}
