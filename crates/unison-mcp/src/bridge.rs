//! UnisonBridge — shared state for the MCP bridge.
//!
//! P3b で stateful 化 (= 起動時に config endpoint へ eagerly connect + `DynamicProtocol`
//! fetch、 schema を `discovered` field に保持)。 これにより `tools.rs` の `list_tools`
//! が synthesized typed tools を返せるようになる。
//!
//! discovery は起動時 1 回で終わりではなく **live** — `unison_discover` が default
//! endpoint に対して成功すると [`UnisonBridge::set_discovered`] で置き換わり、
//! synthesized tool set が MCP session 中に更新される (= server の schema 進化に追従)。
//!
//! Discovery failure (= endpoint 未指定 / 接続失敗 / KDL parse 失敗) は warn log
//! で continue、 static escape hatch tools (ping/call/discover) のみで動作。 これに
//! より agent 起動時に 「discovery server がまだ準備中」 の場合でも MCP server 自身は
//! 起動できる (= 部分動作の resilience)。

use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::Result;

use unison::ProtocolClient;
use unison::network::quic::QuicClient;
use unison::network::{DynamicProtocol, TrustAnchors};

use crate::config::{BridgeConfig, TrustMode};

/// MCP bridge 全体の state。
/// endpoint 未設定時の問い返し (MCP elicitation) を待つ既定の上限。
///
/// 人が画面で答えるには足り、 答える人がいない session (= agent が動かしていて、
/// 問い返しが画面に出ない) では tool の呼び出しが止まり続けない長さ。
pub const DEFAULT_ELICITATION_TIMEOUT: Duration = Duration::from_secs(30);

pub struct UnisonBridge {
    config: BridgeConfig,
    /// `config.ca_cert` が指定された場合に起動時ロードしたカスタム CA `TrustAnchors`。
    custom_ca: Option<TrustAnchors>,
    /// endpoint 未設定時の問い返し (MCP elicitation) を待つ上限。
    elicitation_timeout: Duration,
    /// 現在 active な discovery 結果。 起動時に config.endpoint から fetch し、
    /// 以後 `unison_discover` (= default endpoint 宛) が refresh する。
    /// None = endpoint 未設定 or 未 discovery (= synthesized tools 不可、 static のみ)。
    ///
    /// lock は read → Arc clone → 即 drop の短い critical section のみ
    /// (= await を跨いで保持しない) なので std の RwLock で足りる。
    discovered: RwLock<Option<Arc<DiscoveredProtocol>>>,
}

/// discovery 結果 (= 起動時 or `unison_discover` による refresh)
pub struct DiscoveredProtocol {
    pub proto: Arc<DynamicProtocol>,
}

impl UnisonBridge {
    /// 非同期 constructor。 config.endpoint があれば eagerly connect + fetch、
    /// 失敗時は warn log で continue (= static tools のみで動作)。
    ///
    /// ただし `config` 自体の不整合（`trust` と `ca_cert` の同時指定や、存在しない / 壊れた
    /// `ca_cert` PEM パス）は設定ミスとして即 `Err` を返す。
    pub async fn new(config: BridgeConfig) -> Result<Self> {
        config.validate()?;
        let custom_ca = match config.ca_cert.as_deref() {
            Some(path) => Some(TrustAnchors::from_pem_file(path)?),
            None => None,
        };

        let discovered = match config.endpoint.clone() {
            Some(endpoint) => {
                let anchors = match &custom_ca {
                    Some(ca) => ca.clone(),
                    None => config
                        .trust
                        .unwrap_or_else(|| default_trust_for(&endpoint))
                        .to_anchors(),
                };
                match try_discover(&endpoint, anchors).await {
                    Ok(proto) => {
                        let channel_count = proto.registry().channels().count();
                        tracing::info!(
                            endpoint = %endpoint,
                            protocol = %proto.protocol_name(),
                            version = %proto.version(),
                            channels = channel_count,
                            "discovery succeeded — synthesized tools available"
                        );
                        Some(DiscoveredProtocol {
                            proto: Arc::new(proto),
                        })
                    }
                    Err(e) => {
                        tracing::warn!(
                            endpoint = %endpoint,
                            error = %e,
                            "discovery failed; serving static escape hatch tools only"
                        );
                        None
                    }
                }
            }
            None => {
                tracing::info!(
                    "no default endpoint in config; serving static escape hatch tools only"
                );
                None
            }
        };
        Ok(Self {
            config,
            custom_ca,
            elicitation_timeout: DEFAULT_ELICITATION_TIMEOUT,
            discovered: RwLock::new(discovered.map(Arc::new)),
        })
    }

    /// 現在の discovered protocol (= synthesized tools 用)。 Arc clone を返すので
    /// 呼び出し側は lock を保持せず自由に使える。
    pub fn discovered(&self) -> Option<Arc<DiscoveredProtocol>> {
        self.discovered
            .read()
            .expect("discovered lock poisoned")
            .clone()
    }

    /// discovery を新しい結果で置き換え、 **直前の** protocol hash を返す
    /// (= 呼び出し側が hash 比較で「tool set が実際に変わったか」を判定し、
    /// `tools/list_changed` 通知を hash 変化時に限定できる)。
    pub fn set_discovered(&self, d: DiscoveredProtocol) -> Option<String> {
        let mut guard = self.discovered.write().expect("discovered lock poisoned");
        let old_hash = guard.as_ref().map(|p| p.proto.hash().to_string());
        *guard = Some(Arc::new(d));
        old_hash
    }

    /// endpoint 未設定時の問い返しを待つ上限 (既定 [`DEFAULT_ELICITATION_TIMEOUT`]) を変える。
    pub fn with_elicitation_timeout(mut self, timeout: Duration) -> Self {
        self.elicitation_timeout = timeout;
        self
    }

    /// endpoint 未設定時の問い返しを待つ上限。
    pub fn elicitation_timeout(&self) -> Duration {
        self.elicitation_timeout
    }

    /// Tool arg で endpoint が未指定の場合、 config の default endpoint を返す。
    /// 両方とも未指定なら None。
    pub fn resolve_endpoint<'a>(&'a self, arg: Option<&'a str>) -> Option<&'a str> {
        arg.or(self.config.endpoint.as_deref())
    }

    /// 指定された `endpoint` が `config.endpoint`（default endpoint）と同一ターゲットを表すか判定する。
    ///
    /// スキーム有無（`quic://[::1]:7878` vs `[::1]:7878`）、IPv6 表記差（`[0:0:0:0:0:0:0:1]:7878` /
    /// ポート単独 `7878`）、DNS 大文字小文字・末尾ドット、既定ポート `:8080` 省略を正規化して比較する。
    pub fn is_default_endpoint(&self, endpoint: &str) -> bool {
        match self.config.endpoint.as_deref() {
            Some(default_ep) => {
                canonical_endpoint_key(default_ep) == canonical_endpoint_key(endpoint)
            }
            None => false,
        }
    }

    /// 実際の接続に使う `(TrustAnchors, ラベル)` を解決する。
    ///
    /// - `config.ca_cert` が設定されている場合、ブリッジ全体がその内部 Mesh CA にピン留めされるため、
    ///   どの endpoint に対しても tool 引数 `trust`（`"skip"` / `"system"`）による上書き・降格を一律拒否する
    ///   （URL 表記揺れや DNS 別名によるバイパスを構造的に排除）。
    /// - `config.ca_cert` 未設定時は、優先順位: tool arg の明示 `trust` > config の `trust` >
    ///   endpoint 由来の default（loopback なら `"skip"`、それ以外なら `"system"`）。
    pub fn resolve_trust_anchors(
        &self,
        arg: Option<TrustMode>,
        endpoint: &str,
    ) -> std::result::Result<(TrustAnchors, &'static str), String> {
        if let Some(ref ca) = self.custom_ca {
            if let Some(mode) = arg {
                return Err(format!(
                    "cannot override configured `ca_cert` trust with trust=\"{}\" \
                     (this MCP bridge is pinned to `ca_cert`)",
                    mode.as_str()
                ));
            }
            return Ok((ca.clone(), "custom"));
        }

        let mode = arg
            .or(self.config.trust)
            .unwrap_or_else(|| default_trust_for(endpoint));
        Ok((mode.to_anchors(), mode.as_str()))
    }
}

/// `unison::network::addr` の解決規則に合わせて endpoint 文字列を比較用キーへ正規化する。
fn canonical_endpoint_key(endpoint: &str) -> String {
    const DEFAULT_PORT: u16 = 8080;
    let trimmed = endpoint.trim();
    let addr = trimmed
        .strip_prefix("https://")
        .or_else(|| trimmed.strip_prefix("http://"))
        .or_else(|| trimmed.strip_prefix("quic://"))
        .unwrap_or(trimmed);

    if let Ok(sa) = addr.parse::<std::net::SocketAddr>() {
        return sa.to_string();
    }
    if let Ok(port) = addr.parse::<u16>() {
        return format!("[::1]:{port}");
    }
    if addr.contains(':')
        && !addr.contains('[')
        && !addr.contains('.')
        && let Ok(v6) = addr.parse::<std::net::Ipv6Addr>()
    {
        return std::net::SocketAddr::from((v6, DEFAULT_PORT)).to_string();
    }
    if let Some(rest) = addr.strip_prefix('[')
        && let Some(end) = rest.find(']')
        && let Ok(v6) = rest[..end].parse::<std::net::Ipv6Addr>()
    {
        let after = &rest[end + 1..];
        let port = match after.strip_prefix(':') {
            None | Some("") => Ok(DEFAULT_PORT),
            Some(p) => p.parse::<u16>(),
        };
        if let Ok(port) = port {
            return std::net::SocketAddr::from((v6, port)).to_string();
        }
    }
    if let Ok(v4) = addr.parse::<std::net::Ipv4Addr>() {
        return std::net::SocketAddr::from((v4, DEFAULT_PORT)).to_string();
    }
    if let Some(colon) = addr.rfind(':')
        && !addr[..colon].contains(':')
        && let Ok(port) = addr[colon + 1..].parse::<u16>()
    {
        let host = addr[..colon].trim_end_matches('.').to_ascii_lowercase();
        return format!("{host}:{port}");
    }
    let host = addr.trim_end_matches('.').to_ascii_lowercase();
    format!("{host}:{DEFAULT_PORT}")
}

/// endpoint の host 部分が loopback (= `localhost` / `127.x` / `::1`) か判定する。
///
/// scheme prefix と port を剥がして host を取り出す。 厳密な解決は connect() 側の
/// `addr.ip().is_loopback()` gate が行うため、 ここは default 選択用の heuristic。
fn is_loopback_endpoint(endpoint: &str) -> bool {
    let host = endpoint
        .strip_prefix("quic://")
        .or_else(|| endpoint.strip_prefix("https://"))
        .or_else(|| endpoint.strip_prefix("http://"))
        .unwrap_or(endpoint);

    // [::1]:port / [::1] → bracket 内
    let host = if let Some(rest) = host.strip_prefix('[') {
        rest.split(']').next().unwrap_or(rest)
    } else if let Some(colon) = host.rfind(':') {
        // host:port (host 側に ':' が無い = IPv6 リテラルではない場合のみ port を剥がす)
        if host[..colon].contains(':') {
            host
        } else {
            &host[..colon]
        }
    } else {
        host
    };

    host == "localhost"
        || host == "::1"
        || host
            .parse::<std::net::Ipv4Addr>()
            .is_ok_and(|ip| ip.is_loopback())
        || host
            .parse::<std::net::Ipv6Addr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// 明示指定が無いときの endpoint 由来 default trust。
fn default_trust_for(endpoint: &str) -> TrustMode {
    if is_loopback_endpoint(endpoint) {
        TrustMode::Skip
    } else {
        TrustMode::System
    }
}

/// 内部: endpoint + trust から DynamicProtocol を build する。
///
/// 全体を 3 秒 timeout で wrap (= QUIC の `max_idle_timeout=60s` を待たず、
/// bridge 起動時に discovery server が unreachable な場合の wall を圧縮)。
/// startup-time discovery は best-effort、 失敗時は static escape hatch のみで継続。
async fn try_discover(endpoint: &str, anchors: TrustAnchors) -> Result<DynamicProtocol> {
    use tokio::time::{Duration, timeout};
    const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(3);

    timeout(DISCOVERY_TIMEOUT, async {
        let quic = QuicClient::builder().trust_anchors(anchors).build()?;
        let client = Arc::new(ProtocolClient::new(quic));
        client.connect(endpoint).await?;
        let proto = DynamicProtocol::fetch(client.clone()).await?;
        anyhow::Ok(proto)
    })
    .await
    .map_err(|_| anyhow::anyhow!("discovery timeout after {DISCOVERY_TIMEOUT:?} for {endpoint}"))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn bridge_without_endpoint_starts_without_discovery() {
        let bridge = UnisonBridge::new(BridgeConfig::default()).await.unwrap();
        assert!(bridge.discovered().is_none());
    }

    #[tokio::test]
    async fn bridge_with_bad_endpoint_logs_warn_and_continues() {
        // 存在しない endpoint = discovery 失敗、 でも bridge は build 成功
        let bridge = UnisonBridge::new(BridgeConfig {
            endpoint: Some("quic://127.0.0.1:1".to_string()), // 高確率で open してない
            trust: Some(TrustMode::Skip),
            ca_cert: None,
        })
        .await
        .unwrap();
        assert!(
            bridge.discovered().is_none(),
            "discovery should fail silently, bridge should still build"
        );
    }

    #[test]
    fn endpoint_resolution_arg_priority() {
        // 純粋 sync な resolve は async constructor を経由せず構築できるよう、
        // 直接 struct を組む (= test only)
        let bridge = UnisonBridge {
            elicitation_timeout: DEFAULT_ELICITATION_TIMEOUT,
            config: BridgeConfig {
                endpoint: Some("default".to_string()),
                trust: None,
                ca_cert: None,
            },
            custom_ca: None,
            discovered: RwLock::new(None),
        };
        assert_eq!(bridge.resolve_endpoint(Some("override")), Some("override"));
        assert_eq!(bridge.resolve_endpoint(None), Some("default"));
    }

    #[test]
    fn endpoint_resolution_empty_returns_none() {
        let bridge = UnisonBridge {
            elicitation_timeout: DEFAULT_ELICITATION_TIMEOUT,
            config: BridgeConfig::default(),
            custom_ca: None,
            discovered: RwLock::new(None),
        };
        assert_eq!(bridge.resolve_endpoint(None), None);
    }

    #[test]
    fn trust_resolution_arg_priority() {
        let bridge = UnisonBridge {
            elicitation_timeout: DEFAULT_ELICITATION_TIMEOUT,
            config: BridgeConfig {
                endpoint: None,
                trust: Some(TrustMode::System),
                ca_cert: None,
            },
            custom_ca: None,
            discovered: RwLock::new(None),
        };
        // ca_cert 未設定時は arg / config の明示が endpoint に関係なく優先される
        assert_eq!(
            bridge
                .resolve_trust_anchors(Some(TrustMode::Skip), "quic://example.com:7878")
                .unwrap()
                .1,
            "skip"
        );
        assert_eq!(
            bridge
                .resolve_trust_anchors(None, "quic://example.com:7878")
                .unwrap()
                .1,
            "system"
        );
    }

    #[test]
    fn trust_default_is_skip_for_loopback() {
        let bridge = UnisonBridge {
            elicitation_timeout: DEFAULT_ELICITATION_TIMEOUT,
            config: BridgeConfig::default(),
            custom_ca: None,
            discovered: RwLock::new(None),
        };
        // 明示なし + loopback → Skip (dev ergonomics)
        for ep in [
            "quic://[::1]:7878",
            "quic://127.0.0.1:7878",
            "quic://localhost:7878",
        ] {
            assert_eq!(bridge.resolve_trust_anchors(None, ep).unwrap().1, "skip");
        }
    }

    #[test]
    fn trust_default_is_system_for_remote() {
        let bridge = UnisonBridge {
            elicitation_timeout: DEFAULT_ELICITATION_TIMEOUT,
            config: BridgeConfig::default(),
            custom_ca: None,
            discovered: RwLock::new(None),
        };
        // 明示なし + remote → System (secure-by-default、 silent skip を防ぐ)
        for ep in [
            "quic://cp.fleetstage.cloud:7878",
            "quic://[2001:db8::1]:7878",
        ] {
            assert_eq!(bridge.resolve_trust_anchors(None, ep).unwrap().1, "system");
        }
    }

    #[tokio::test]
    async fn bridge_rejects_invalid_ca_cert_and_conflicting_config_at_startup() {
        let dir = tempfile::tempdir().unwrap();
        let bad_pem = dir.path().join("bad-der.pem");
        // Base64 としては合法だが X.509 DER として不正な CERTIFICATE セクション
        std::fs::write(
            &bad_pem,
            "-----BEGIN CERTIFICATE-----\naGVsbG8=\n-----END CERTIFICATE-----\n",
        )
        .unwrap();

        let err = UnisonBridge::new(BridgeConfig {
            endpoint: Some("quic://[::1]:1".to_string()),
            trust: None,
            ca_cert: Some(bad_pem.clone()),
        })
        .await;
        assert!(
            err.is_err(),
            "corrupt DER in ca_cert must fail UnisonBridge::new immediately instead of warn-continuing"
        );

        let conflict = UnisonBridge::new(BridgeConfig {
            endpoint: None,
            trust: Some(TrustMode::System),
            ca_cert: Some(bad_pem),
        })
        .await;
        assert!(
            conflict.is_err(),
            "setting both trust and ca_cert must fail UnisonBridge::new"
        );
    }

    #[tokio::test]
    async fn custom_ca_prevents_downgrade_on_default_endpoint() {
        use unison::network::MeshCa;

        let ca = MeshCa::generate().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let ca_path = dir.path().join("ca.pem");
        std::fs::write(&ca_path, ca.ca_cert_pem()).unwrap();

        let bridge = UnisonBridge::new(BridgeConfig {
            endpoint: Some("quic://[::1]:1".to_string()),
            trust: None,
            ca_cert: Some(ca_path),
        })
        .await
        .unwrap();

        // loopback の default endpoint でも ca_cert 設定時は "custom" が選ばれる
        assert_eq!(
            bridge
                .resolve_trust_anchors(None, "quic://[::1]:1")
                .unwrap()
                .1,
            "custom"
        );
        // ca_cert ピン留め時は default endpoint・スキーム省略表記・別 endpoint いずれに対しても
        // trust="skip" / "system" による上書きを拒否する（表記差や別名によるバイパスを排除）
        for ep in [
            "quic://[::1]:1",
            "[::1]:1",
            "1",
            "quic://other.internal:7878",
        ] {
            assert!(
                bridge
                    .resolve_trust_anchors(Some(TrustMode::Skip), ep)
                    .is_err(),
                "trust=skip must be rejected when ca_cert is configured (ep={ep})"
            );
            assert!(
                bridge
                    .resolve_trust_anchors(Some(TrustMode::System), ep)
                    .is_err(),
                "trust=system must be rejected when ca_cert is configured (ep={ep})"
            );
        }
        // trust 引数無しでの別 Mesh サーバー接続は同じ custom CA で検証される
        assert_eq!(
            bridge
                .resolve_trust_anchors(None, "quic://other.internal:7878")
                .unwrap()
                .1,
            "custom"
        );
    }

    #[test]
    fn is_default_endpoint_normalizes_equivalent_forms() {
        let bridge = UnisonBridge {
            elicitation_timeout: DEFAULT_ELICITATION_TIMEOUT,
            config: BridgeConfig {
                endpoint: Some("quic://[::1]:7878".to_string()),
                trust: None,
                ca_cert: None,
            },
            custom_ca: None,
            discovered: RwLock::new(None),
        };
        assert!(bridge.is_default_endpoint("quic://[::1]:7878"));
        assert!(bridge.is_default_endpoint("[::1]:7878"));
        assert!(bridge.is_default_endpoint("https://[0:0:0:0:0:0:0:1]:7878"));
        assert!(bridge.is_default_endpoint("7878"));
        assert!(!bridge.is_default_endpoint("[::1]:7879"));

        let dns_bridge = UnisonBridge {
            elicitation_timeout: DEFAULT_ELICITATION_TIMEOUT,
            config: BridgeConfig {
                endpoint: Some("quic://cp.internal:8080".to_string()),
                trust: None,
                ca_cert: None,
            },
            custom_ca: None,
            discovered: RwLock::new(None),
        };
        assert!(dns_bridge.is_default_endpoint("CP.INTERNAL."));
        assert!(dns_bridge.is_default_endpoint("cp.internal:8080"));
        assert!(!dns_bridge.is_default_endpoint("cp.internal:7878"));
    }
}
