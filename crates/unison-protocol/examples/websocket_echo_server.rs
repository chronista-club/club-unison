//! WebSocket Mux echo サーバー (= TS SDK の WebSocket 経路 E2E 用)。
//!
//! [`WebSocketServer`] (= `ws://`、 TLS なし) を開き、 次を登録する:
//!
//! - `unison.auth` — credential `let-me-in` だけを受け入れる verifier。
//! - `echo` — request/response。 `Echo` は `text` をそのまま返し、 `WhoAmI` は
//!   この接続が認証済みかを返す (= auth が接続に効いていることの確認用)。
//! - `clock` — event push。 open 後、 100ms ごとに `Tick` event を 3 回送る。
//! - `pos` (datagram, channel_id = 7) — 受けた event をそのまま返す。
//!
//! ```text
//! cargo run -p club-unison --example websocket_echo_server -- [addr]
//! ```
//!
//! `addr` 省略時は `[::1]:4440`。 stdout に `READY addr=ws://<addr>` を 1 行印字する
//! (= client が parse する契約)。 log は stderr へ流す (= `RUST_LOG` で制御)。

use std::sync::Arc;

use anyhow::{Context, Result};
use unison::ProtocolServer;
use unison::network::websocket::WebSocketServer;
use unison::network::{MessageType, Principal, UnisonChannel, UnisonStream};

/// この example が受け入れる唯一の credential。
const CREDENTIAL: &[u8] = b"let-me-in";

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();

    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "[::1]:4440".to_string());

    let server = ProtocolServer::with_identity(
        "unison-websocket-echo",
        env!("CARGO_PKG_VERSION"),
        "example",
    );

    server
        .enable_auth(|credential: Vec<u8>| async move {
            (credential == CREDENTIAL).then(|| Arc::new("example-user") as Principal)
        })
        .await;

    server
        .register_channel("echo", |ctx, stream| async move {
            let authenticated = ctx.principal().await.is_some();
            handle_echo(stream, authenticated).await
        })
        .await;

    server
        .register_channel(
            "clock",
            |_ctx, stream| async move { handle_clock(stream).await },
        )
        .await;

    server
        .register_channel_datagram("pos", 7, |chan| async move {
            while let Ok(event) = chan.recv_event::<serde_json::Value>().await {
                let _ = chan.send_event(&event).await;
            }
        })
        .await;

    let mut ws = WebSocketServer::new(Arc::new(server));
    let socket_addr = addr
        .parse()
        .with_context(|| format!("bind addr の parse に失敗: {addr}"))?;
    ws.bind(socket_addr)
        .await
        .context("WebSocket ingress の bind に失敗")?;
    let local = ws
        .local_addr()
        .context("bind 後は local_addr が確定しているべき")?;

    // stdout 契約: client (E2E test) がこの行を parse する。
    println!("READY addr=ws://{local}");
    use std::io::Write;
    std::io::stdout().flush().ok();

    ws.start().await.context("WebSocket server の実行に失敗")?;
    Ok(())
}

/// `echo` channel: `Echo` は `text` を返し、 `WhoAmI` は認証状態を返す。
async fn handle_echo(
    stream: UnisonStream,
    authenticated: bool,
) -> Result<(), unison::network::NetworkError> {
    let channel: UnisonChannel = UnisonChannel::new(stream);
    loop {
        let msg = match channel.recv().await {
            Ok(msg) => msg,
            Err(e) if e.is_normal_close() => return Ok(()),
            Err(e) => return Err(e),
        };
        if msg.msg_type != MessageType::Request {
            continue;
        }
        let reply = match msg.method.as_str() {
            "WhoAmI" => serde_json::json!({ "authenticated": authenticated }),
            _ => {
                let req: serde_json::Value =
                    serde_json::from_slice(&msg.payload).unwrap_or(serde_json::Value::Null);
                serde_json::json!({ "text": req.get("text").cloned().unwrap_or_default() })
            }
        };
        channel.send_response(msg.id, &msg.method, &reply).await?;
    }
}

/// `clock` channel: open 後に `Tick` event を 100ms 間隔で 3 回 push する。
async fn handle_clock(stream: UnisonStream) -> Result<(), unison::network::NetworkError> {
    let channel: UnisonChannel = UnisonChannel::new(stream);
    for seq in 0..3u32 {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        channel
            .send_event("Tick", &serde_json::json!({ "seq": seq }))
            .await?;
    }
    Ok(())
}
