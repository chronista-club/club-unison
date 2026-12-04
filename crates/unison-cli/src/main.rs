//! `unison` — Unison Protocol 開発者 CLI
//!
//! KDL スキーマ駆動の QUIC プロトコルフレームワーク club-unison を、
//! 実サーバなしで叩く・覗く・検証するための dev tool 群。
//!
//! # サブコマンド
//!
//! - `ping <url>`        — サーバへ接続し疎通 + RTT 計測
//! - `call <url>`        — channel に request を 1 本送り response を表示
//! - `sniff <url>`       — channel traffic を覗く packet inspector
//! - `mock --schema F`   — KDL schema から stub server を起動
//! - `schema-lint F`     — KDL schema を parse + invariant 検証
//! - `schema-diff OLD NEW` — 旧版と比べて壊れる変更を見つける (CI 用、 壊れたら exit 1)
//! - `schema-check C`    — JSON が約束の型を (応答として) 満たすか (満たさなければ exit 1)

use clap::{Parser, Subcommand};
use unison::network::ProtocolClient;
use unison::network::quic::QuicClient;

mod call;
mod mock;
mod ping;
mod schema_check;
mod schema_diff;
mod schema_lint;
mod sniff;

/// Unison Protocol developer CLI.
#[derive(Parser)]
#[command(name = "unison", version, about, long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// サーバへ接続して疎通確認 + ラウンドトリップ遅延を計測する
    Ping(ping::PingArgs),
    /// channel に request を 1 本送り response を表示する
    Call(call::CallArgs),
    /// サーバへ接続し channel traffic を覗く (dev packet inspector)
    Sniff(sniff::SniffArgs),
    /// KDL channel schema から stub 応答する mock server を起動する
    Mock(mock::MockArgs),
    /// KDL schema を parse + invariant 検証する
    SchemaLint(schema_lint::SchemaLintArgs),
    /// 旧版 KDL と比べて、配った client の約束を壊す変更を見つける
    SchemaDiff(schema_diff::SchemaDiffArgs),
    /// JSON が約束 (KDL) の型を応答として満たすかを判定する
    SchemaCheck(schema_check::SchemaCheckArgs),
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // log は stderr へ (= stdout は CLI の primary output に温存)
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();
    match cli.command {
        Command::Ping(args) => ping::run(args).await,
        Command::Call(args) => call::run(args).await,
        Command::Sniff(args) => sniff::run(args).await,
        Command::Mock(args) => mock::run(args).await,
        Command::SchemaLint(args) => schema_lint::run(args),
        Command::SchemaDiff(args) => schema_diff::run(args),
        Command::SchemaCheck(args) => schema_check::run(args),
    }
}

/// `--trust` フラグ共通定義 (= ping / call / sniff で共有)
#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub enum TrustMode {
    /// cert 検証を skip (dev 用、self-signed server 向け)
    Skip,
    /// OS / webpki-roots の trust store を使う (public server 向け)
    System,
}

impl TrustMode {
    /// `unison::network::TrustAnchors` へ変換
    pub fn to_anchors(self) -> unison::network::TrustAnchors {
        match self {
            Self::Skip => unison::network::TrustAnchors::SkipVerification,
            Self::System => unison::network::TrustAnchors::System,
        }
    }
}

/// `--trust` / `--ca-cert` から `TrustAnchors` を解決する (= ping / call / sniff 共通)。
pub fn resolve_trust_anchors(
    trust: TrustMode,
    ca_cert: Option<&std::path::Path>,
) -> anyhow::Result<unison::network::TrustAnchors> {
    match ca_cert {
        Some(path) => unison::network::TrustAnchors::from_pem_file(path),
        None => Ok(trust.to_anchors()),
    }
}

/// `TrustAnchors` から未接続の client を組み立てる (= ping / call / sniff 共通)。
///
/// ping は connect の所要時間を測るため、 接続は呼び出し側で行う。
pub fn build_client_with_anchors(
    anchors: unison::network::TrustAnchors,
) -> anyhow::Result<ProtocolClient> {
    use anyhow::Context;
    let quic = QuicClient::builder()
        .trust_anchors(anchors)
        .build()
        .context("QUIC client init failed")?;
    Ok(ProtocolClient::new(quic))
}

/// `--url` / `--trust` / `--ca-cert` から接続済みの client を作る (= call / sniff 共通)。
pub async fn connect(
    url: &str,
    trust: TrustMode,
    ca_cert: Option<&std::path::Path>,
) -> anyhow::Result<ProtocolClient> {
    use anyhow::Context;
    let anchors = resolve_trust_anchors(trust, ca_cert)?;
    let client = build_client_with_anchors(anchors)?;
    client.connect(url).await.context("connect failed")?;
    Ok(client)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use unison::network::{MeshCa, TrustAnchors};

    #[test]
    fn cli_accepts_ca_cert_and_rejects_conflict_with_explicit_trust() {
        let parsed = Cli::try_parse_from([
            "unison",
            "ping",
            "quic://[::1]:7878",
            "--ca-cert",
            "/tmp/ca-bundle.pem",
        ])
        .expect("--ca-cert alone must parse");
        match parsed.command {
            Command::Ping(args) => {
                assert_eq!(args.ca_cert, Some(PathBuf::from("/tmp/ca-bundle.pem")));
            }
            _ => panic!("expected Ping subcommand"),
        }

        for sub in ["system", "skip"] {
            let conflict_ping = Cli::try_parse_from([
                "unison",
                "ping",
                "quic://[::1]:7878",
                "--ca-cert",
                "/tmp/ca-bundle.pem",
                "--trust",
                sub,
            ]);
            assert!(
                conflict_ping.is_err(),
                "ping: --ca-cert and explicit --trust {sub} must conflict"
            );
        }

        assert!(
            Cli::try_parse_from([
                "unison",
                "call",
                "quic://[::1]:7878",
                "--channel",
                "c",
                "--method",
                "m",
                "--ca-cert",
                "/tmp/ca.pem",
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "unison",
                "call",
                "quic://[::1]:7878",
                "--channel",
                "c",
                "--method",
                "m",
                "--ca-cert",
                "/tmp/ca.pem",
                "--trust",
                "system",
            ])
            .is_err()
        );

        assert!(
            Cli::try_parse_from([
                "unison",
                "sniff",
                "quic://[::1]:7878",
                "--channel",
                "c",
                "--ca-cert",
                "/tmp/ca.pem",
            ])
            .is_ok()
        );
        assert!(
            Cli::try_parse_from([
                "unison",
                "sniff",
                "quic://[::1]:7878",
                "--channel",
                "c",
                "--ca-cert",
                "/tmp/ca.pem",
                "--trust",
                "skip",
            ])
            .is_err()
        );
    }

    #[test]
    fn resolve_trust_anchors_uses_ca_cert_when_provided() {
        let ca = MeshCa::generate().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ca.pem");
        std::fs::write(&path, ca.ca_cert_pem()).unwrap();

        let anchors = resolve_trust_anchors(TrustMode::Skip, Some(&path)).unwrap();
        assert!(matches!(anchors, TrustAnchors::Custom(ref certs) if certs.len() == 1));
    }
}
