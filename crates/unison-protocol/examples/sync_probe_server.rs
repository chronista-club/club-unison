//! `unison::sync::SyncServer` の fixture — Swift `UnisonSync` (Slave) の live テスト用。
//!
//! cargo run -p club-unison --example sync_probe_server -- '[::1]:17911'
//!
//! 正本（Origin、life = 7）に 2 つの要素を置いて待ち受ける:
//! - `greeting` = JSON `{"text":"hello"}`
//! - `blob` = 生のバイト列 `00 01 02 ff`（JSON ではない）
//!
//! 1 回目の Ctrl-C（SIGINT）で Origin だけを閉じる。入っている人の feed は配り手の側から
//! 閉じられ、接続は残る（= 接続の切断と切り離して「正本が止まったら Slave が閉じる」を見る）。
//! 2 回目で待ち受けをやめる。手順は `clients/swift/Tests/UnisonClientTests/SyncLiveTests.swift` の冒頭。

use std::io::Write;
use std::sync::Arc;

use anyhow::Result;
use unison::sync::{Origin, SyncServer};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "[::1]:17911".into());

    let origin = Arc::new(Origin::new(7));
    origin.set_json("greeting", &serde_json::json!({ "text": "hello" }))?;
    origin.set_bytes("blob", vec![0x00, 0x01, 0x02, 0xff])?;

    let server = SyncServer::start(origin.clone(), &addr).await?;
    println!("READY addr={}", server.local_addr());
    std::io::stdout().flush()?;

    tokio::signal::ctrl_c().await?;
    origin.close();
    println!("ORIGIN_CLOSED");
    std::io::stdout().flush()?;

    tokio::signal::ctrl_c().await?;
    server.shutdown().await;
    Ok(())
}
