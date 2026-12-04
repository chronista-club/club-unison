//! `unison ping <url>` — サーバへ接続して疎通 + RTT 計測。
//!
//! QUIC connect = Identity Handshake まで含むため、connect() の所要時間が
//! 概ね handshake round-trip に相当する。複数回計測して min/avg/max を出す。

use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use clap::Args;
use unison::network::TrustAnchors;

use crate::TrustMode;

#[derive(Args)]
pub struct PingArgs {
    /// Unison サーバの URL (例: `quic://[::1]:7878` / `quic://127.0.0.1:7878`)
    pub url: String,

    /// trust anchor mode (default: skip — dev self-signed 用)
    #[arg(long, value_enum, default_value = "skip")]
    pub trust: TrustMode,

    /// カスタム CA 証明書 / バンドル PEM ファイル (内部 Mesh CA 用、`--trust` と排他)
    #[arg(long, conflicts_with = "trust")]
    pub ca_cert: Option<PathBuf>,

    /// 計測回数
    #[arg(short, long, default_value_t = 4)]
    pub count: u32,
}

pub async fn run(args: PingArgs) -> Result<()> {
    let anchors = crate::resolve_trust_anchors(args.trust, args.ca_cert.as_deref())?;
    match &args.ca_cert {
        Some(path) => println!("PING {} (ca_cert={})", args.url, path.display()),
        None => println!("PING {} (trust={:?})", args.url, args.trust),
    }

    let mut samples: Vec<Duration> = Vec::with_capacity(args.count as usize);
    let mut identity_shown = false;
    for seq in 1..=args.count {
        match probe_once(&args.url, anchors.clone()).await {
            Ok((rtt, identity)) => {
                if !identity_shown {
                    match &identity {
                        Some(id) => println!("  server: {id}"),
                        None => println!("  server: <identity 未受信>"),
                    }
                    identity_shown = true;
                }
                println!("  seq={seq:<3} connected  time={:.2}ms", ms(rtt));
                samples.push(rtt);
            }
            Err(e) => {
                println!("  seq={seq:<3} unreachable — {e:#}");
            }
        }
    }

    println!();
    let lost = args.count as usize - samples.len();
    let loss_pct = lost as f64 / args.count as f64 * 100.0;
    println!(
        "--- {} statistics ---\n{} probes, {} ok, {} failed, {:.0}% loss",
        args.url,
        args.count,
        samples.len(),
        lost,
        loss_pct,
    );

    if let (Some(min), Some(max)) = (samples.iter().min(), samples.iter().max()) {
        let avg = samples.iter().sum::<Duration>() / samples.len() as u32;
        println!(
            "rtt min/avg/max = {:.2}/{:.2}/{:.2} ms",
            ms(*min),
            ms(avg),
            ms(*max),
        );
    }

    if samples.is_empty() {
        anyhow::bail!("server {} unreachable", args.url);
    }
    Ok(())
}

/// 1 回 connect して RTT と server identity を返す。
async fn probe_once(url: &str, anchors: TrustAnchors) -> Result<(Duration, Option<String>)> {
    let client = crate::build_client_with_anchors(anchors)?;

    let start = Instant::now();
    client.connect(url).await.context("connect failed")?;
    let rtt = start.elapsed();

    // Identity Handshake で受信済みの server identity (= 接続先の確認用)
    let identity = client
        .server_identity()
        .await
        .map(|id| format!("{} v{} ({})", id.name, id.version, id.namespace));

    let _ = client.disconnect().await;
    Ok((rtt, identity))
}

fn ms(d: Duration) -> f64 {
    d.as_secs_f64() * 1000.0
}
