//! Medium x Integration: SpecDrill (arXiv:2612.15937) 知見に基づく復号なし UDP スケジュールプロキシと
//! PQC ハンドシェイク片落ち・NAT リバインド・短時間瞬断耐性の回帰テスト。
//!
//! 構成（Simplicity: data / calculations / actions）:
//! - **data**: `Direction`, `PacketMeta`, `DropReason`, `ForwardDecision`, `ScheduleState`, `ProxyStats`
//! - **calculations**: `decide_packet` — 時計 (`Instant`) とパケット長・方向のみから転送/ドロップを決定する純粋関数
//! - **actions**: `UdpScheduleProxy` — TLS を一切復号せず `tokio::net::UdpSocket` を中継し、
//!   パケットドロップ・ブラックアウト（瞬断）・上流ソケット再バインド（NAT リバインド模擬）を注入する
//!
//! memory: mem_1ChxhmiorGNq8nqNj7sYVt

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Result;
use serde_json::{Value, json};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};
use tokio::time::timeout;

use unison::network::{
    CertSource, MeshCa, MessageType, ProtocolClient, ProtocolServer, QuicClient, QuicServer,
    TrustAnchors, UnisonChannel,
};
use unison::sync::{ConnectedSlave, Origin, SlotState, SyncServer};

// ============================================================================
// Data
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Direction {
    ClientToServer,
    ServerToClient,
}

#[derive(Debug, Clone, Copy)]
struct PacketMeta {
    direction: Direction,
    len: usize,
    now: Instant,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DropReason {
    Blackout,
    Ordinal(u64),
    C2sMinLenWindow,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ForwardDecision {
    Forward,
    Drop(DropReason),
}

#[derive(Debug, Default, Clone)]
struct ProxyStats {
    seen_c2s: u64,
    seen_s2c: u64,
    forwarded_c2s: u64,
    forwarded_s2c: u64,
    dropped_c2s: u64,
    dropped_s2c: u64,
    dropped_blackout: u64,
    dropped_ordinal: u64,
    dropped_c2s_min_len: u64,
    max_c2s_len: usize,
}

#[derive(Debug, Default)]
struct ScheduleState {
    drop_ordinals_c2s: BTreeSet<u64>,
    drop_ordinals_s2c: BTreeSet<u64>,
    /// 次回パケット観測時刻 `meta.now` を起点に開始する未発火ブラックアウト期間
    pending_blackout: Option<Duration>,
    blackout_until: Option<Instant>,
    /// ブラックアウト外で最初に観測した `len >= min_len` の C2S パケット時刻を起点に開始するドロップ窓
    pending_c2s_min_len_drop: Option<(usize, Duration)>,
    drop_c2s_min_len_until: Option<(usize, Instant)>,
    stats: ProxyStats,
}

// ============================================================================
// Calculations (Pure)
// ============================================================================

/// TLS ペイロードを復号せず、方向・出現順・パケットサイズ・時刻だけから転送可否を判定する純粋関数。
fn decide_packet(state: &mut ScheduleState, meta: PacketMeta) -> ForwardDecision {
    let ordinal = match meta.direction {
        Direction::ClientToServer => {
            state.stats.seen_c2s += 1;
            if meta.len > state.stats.max_c2s_len {
                state.stats.max_c2s_len = meta.len;
            }
            state.stats.seen_c2s
        }
        Direction::ServerToClient => {
            state.stats.seen_s2c += 1;
            state.stats.seen_s2c
        }
    };

    if let Some(duration) = state.pending_blackout.take()
        && !duration.is_zero()
    {
        state.blackout_until = Some(meta.now + duration);
    }

    let in_blackout = state.blackout_until.is_some_and(|until| meta.now < until);
    if !in_blackout
        && meta.direction == Direction::ClientToServer
        && state
            .pending_c2s_min_len_drop
            .is_some_and(|(min_len, duration)| meta.len >= min_len && !duration.is_zero())
    {
        let (min_len, duration) = state.pending_c2s_min_len_drop.take().unwrap();
        state.drop_c2s_min_len_until = Some((min_len, meta.now + duration));
    }

    let drop_reason = if in_blackout {
        Some(DropReason::Blackout)
    } else {
        let ordinal_hit = match meta.direction {
            Direction::ClientToServer => state.drop_ordinals_c2s.remove(&ordinal),
            Direction::ServerToClient => state.drop_ordinals_s2c.remove(&ordinal),
        };
        if ordinal_hit {
            Some(DropReason::Ordinal(ordinal))
        } else if meta.direction == Direction::ClientToServer
            && state
                .drop_c2s_min_len_until
                .is_some_and(|(min_len, until)| meta.len >= min_len && meta.now < until)
        {
            Some(DropReason::C2sMinLenWindow)
        } else {
            None
        }
    };

    match drop_reason {
        Some(reason) => {
            match meta.direction {
                Direction::ClientToServer => state.stats.dropped_c2s += 1,
                Direction::ServerToClient => state.stats.dropped_s2c += 1,
            }
            match reason {
                DropReason::Blackout => state.stats.dropped_blackout += 1,
                DropReason::Ordinal(_) => state.stats.dropped_ordinal += 1,
                DropReason::C2sMinLenWindow => state.stats.dropped_c2s_min_len += 1,
            }
            ForwardDecision::Drop(reason)
        }
        None => {
            match meta.direction {
                Direction::ClientToServer => state.stats.forwarded_c2s += 1,
                Direction::ServerToClient => state.stats.forwarded_s2c += 1,
            }
            ForwardDecision::Forward
        }
    }
}

// ============================================================================
// Actions (Unprivileged Ciphertext UDP Proxy)
// ============================================================================

enum ProxyCmd {
    RebindUpstream {
        blackout: Duration,
        c2s_min_len_drop: Option<(usize, Duration)>,
        reply: oneshot::Sender<Result<SocketAddr>>,
    },
    Shutdown,
}

struct UdpScheduleProxy {
    listen_addr: SocketAddr,
    initial_upstream_addr: SocketAddr,
    state: Arc<Mutex<ScheduleState>>,
    cmd_tx: mpsc::UnboundedSender<ProxyCmd>,
    join_handle: Option<tokio::task::JoinHandle<()>>,
}

impl UdpScheduleProxy {
    async fn start(server_addr: SocketAddr, initial_state: ScheduleState) -> Result<Self> {
        let bind_unspecified = if server_addr.is_ipv6() {
            "[::1]:0"
        } else {
            "127.0.0.1:0"
        };
        let client_sock = Arc::new(UdpSocket::bind(bind_unspecified).await?);
        let upstream_sock = Arc::new(UdpSocket::bind(bind_unspecified).await?);
        let listen_addr = client_sock.local_addr()?;
        let initial_upstream_addr = upstream_sock.local_addr()?;

        let state = Arc::new(Mutex::new(initial_state));
        let state_for_task = Arc::clone(&state);
        let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel();

        let join_handle = tokio::spawn(async move {
            let mut upstream = upstream_sock;
            let mut client_peer: Option<SocketAddr> = None;
            let mut c2s_buf = vec![0u8; 65_536];
            let mut s2c_buf = vec![0u8; 65_536];

            loop {
                tokio::select! {
                    biased;
                    cmd = cmd_rx.recv() => {
                        match cmd {
                            Some(ProxyCmd::RebindUpstream { blackout, c2s_min_len_drop, reply }) => {
                                // 旧ソケットを保持したまま新ソケットを bind することで、
                                // OS カーネルにより確実に異なるエフェメラルポートが割り当てられる。
                                let outcome = async {
                                    let next_sock = Arc::new(UdpSocket::bind(bind_unspecified).await?);
                                    let next_addr = next_sock.local_addr()?;
                                    {
                                        let mut guard = state_for_task.lock().expect("schedule state lock");
                                        guard.blackout_until = None;
                                        guard.drop_c2s_min_len_until = None;
                                        guard.pending_blackout = (!blackout.is_zero()).then_some(blackout);
                                        guard.pending_c2s_min_len_drop = c2s_min_len_drop
                                            .filter(|(_, window)| !window.is_zero());
                                    }
                                    upstream = next_sock;
                                    Ok(next_addr)
                                }.await;
                                let _ = reply.send(outcome);
                            }
                            Some(ProxyCmd::Shutdown) | None => break,
                        }
                    }
                    res = client_sock.recv_from(&mut c2s_buf) => {
                        let Ok((len, src)) = res else { continue };
                        client_peer = Some(src);
                        let decision = {
                            let mut guard = state_for_task.lock().expect("schedule state lock");
                            decide_packet(&mut guard, PacketMeta {
                                direction: Direction::ClientToServer,
                                len,
                                now: Instant::now(),
                            })
                        };
                        if decision == ForwardDecision::Forward {
                            let _ = upstream.send_to(&c2s_buf[..len], server_addr).await;
                        }
                    }
                    res = upstream.recv_from(&mut s2c_buf) => {
                        let Ok((len, src)) = res else { continue };
                        if src != server_addr {
                            continue;
                        }
                        let Some(dst) = client_peer else { continue };
                        let decision = {
                            let mut guard = state_for_task.lock().expect("schedule state lock");
                            decide_packet(&mut guard, PacketMeta {
                                direction: Direction::ServerToClient,
                                len,
                                now: Instant::now(),
                            })
                        };
                        if decision == ForwardDecision::Forward {
                            let _ = client_sock.send_to(&s2c_buf[..len], dst).await;
                        }
                    }
                }
            }
        });

        Ok(Self {
            listen_addr,
            initial_upstream_addr,
            state,
            cmd_tx,
            join_handle: Some(join_handle),
        })
    }

    fn listen_addr(&self) -> SocketAddr {
        self.listen_addr
    }

    fn initial_upstream_addr(&self) -> SocketAddr {
        self.initial_upstream_addr
    }

    fn stats(&self) -> ProxyStats {
        self.state
            .lock()
            .expect("schedule state lock")
            .stats
            .clone()
    }

    async fn rebind_upstream(
        &self,
        blackout: Duration,
        c2s_min_len_drop: Option<(usize, Duration)>,
    ) -> Result<SocketAddr> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx.send(ProxyCmd::RebindUpstream {
            blackout,
            c2s_min_len_drop,
            reply: tx,
        })?;
        rx.await?
    }

    async fn shutdown(mut self) {
        let _ = self.cmd_tx.send(ProxyCmd::Shutdown);
        if let Some(handle) = self.join_handle.take() {
            let _ = handle.await;
        }
    }
}

// ============================================================================
// Small Tests: Pure Schedule Calculations
// ============================================================================

#[test]
fn schedule_calculation_drops_configured_ordinals_once_and_tracks_stats() {
    let t0 = Instant::now();
    let mut state = ScheduleState {
        drop_ordinals_c2s: BTreeSet::from([2]),
        drop_ordinals_s2c: BTreeSet::from([1]),
        ..Default::default()
    };

    assert_eq!(
        decide_packet(
            &mut state,
            PacketMeta {
                direction: Direction::ClientToServer,
                len: 1200,
                now: t0,
            }
        ),
        ForwardDecision::Forward
    );
    assert_eq!(
        decide_packet(
            &mut state,
            PacketMeta {
                direction: Direction::ClientToServer,
                len: 1240,
                now: t0,
            }
        ),
        ForwardDecision::Drop(DropReason::Ordinal(2))
    );
    assert_eq!(
        decide_packet(
            &mut state,
            PacketMeta {
                direction: Direction::ClientToServer,
                len: 1240,
                now: t0,
            }
        ),
        ForwardDecision::Forward
    );
    assert_eq!(
        decide_packet(
            &mut state,
            PacketMeta {
                direction: Direction::ServerToClient,
                len: 1200,
                now: t0,
            }
        ),
        ForwardDecision::Drop(DropReason::Ordinal(1))
    );

    assert_eq!(state.stats.seen_c2s, 3);
    assert_eq!(state.stats.forwarded_c2s, 2);
    assert_eq!(state.stats.dropped_c2s, 1);
    assert_eq!(state.stats.seen_s2c, 1);
    assert_eq!(state.stats.dropped_s2c, 1);
    assert_eq!(state.stats.dropped_ordinal, 2);
    assert_eq!(state.stats.max_c2s_len, 1240);
}

#[test]
fn schedule_calculation_anchors_pending_windows_on_first_observed_packets() {
    let t0 = Instant::now();
    let mut state = ScheduleState {
        pending_blackout: Some(Duration::from_millis(200)),
        pending_c2s_min_len_drop: Some((1100, Duration::from_millis(300))),
        ..Default::default()
    };

    // コマンド設定から 5 秒後に最初のパケットが到着しても、その到着時刻を起点にブラックアウトが始まる
    let t_first = t0 + Duration::from_secs(5);
    assert_eq!(
        decide_packet(
            &mut state,
            PacketMeta {
                direction: Direction::ClientToServer,
                len: 120,
                now: t_first,
            }
        ),
        ForwardDecision::Drop(DropReason::Blackout)
    );

    // ブラックアウト終了後、さらに 2 秒遅延して最初の >=1100B C2S パケットが到着しても確実にドロップ窓が発火する
    let t_after_blackout_small = t_first + Duration::from_millis(250);
    assert_eq!(
        decide_packet(
            &mut state,
            PacketMeta {
                direction: Direction::ClientToServer,
                len: 200,
                now: t_after_blackout_small,
            }
        ),
        ForwardDecision::Forward
    );

    let t_large = t_first + Duration::from_secs(2);
    assert_eq!(
        decide_packet(
            &mut state,
            PacketMeta {
                direction: Direction::ClientToServer,
                len: 1200,
                now: t_large,
            }
        ),
        ForwardDecision::Drop(DropReason::C2sMinLenWindow)
    );
    assert_eq!(
        decide_packet(
            &mut state,
            PacketMeta {
                direction: Direction::ClientToServer,
                len: 1200,
                now: t_large + Duration::from_millis(300),
            }
        ),
        ForwardDecision::Forward
    );
    assert_eq!(state.stats.dropped_blackout, 1);
    assert_eq!(state.stats.dropped_c2s_min_len, 1);
}

#[test]
fn schedule_calculation_enforces_blackout_and_mtu_drop_windows() {
    let t0 = Instant::now();
    let mut state = ScheduleState {
        blackout_until: Some(t0 + Duration::from_millis(200)),
        drop_c2s_min_len_until: Some((1100, t0 + Duration::from_millis(500))),
        ..Default::default()
    };

    // 100ms 時点: ブラックアウト中なので小パケットも双方向ドロップ
    assert_eq!(
        decide_packet(
            &mut state,
            PacketMeta {
                direction: Direction::ServerToClient,
                len: 80,
                now: t0 + Duration::from_millis(100),
            }
        ),
        ForwardDecision::Drop(DropReason::Blackout)
    );

    // 250ms 時点: ブラックアウト終了後、1100B 未満は通るが 1100B 以上の C2S は落ちる
    assert_eq!(
        decide_packet(
            &mut state,
            PacketMeta {
                direction: Direction::ClientToServer,
                len: 300,
                now: t0 + Duration::from_millis(250),
            }
        ),
        ForwardDecision::Forward
    );
    assert_eq!(
        decide_packet(
            &mut state,
            PacketMeta {
                direction: Direction::ClientToServer,
                len: 1200,
                now: t0 + Duration::from_millis(250),
            }
        ),
        ForwardDecision::Drop(DropReason::C2sMinLenWindow)
    );

    // 500ms 時点: 窓終了後は 1200B も通る
    assert_eq!(
        decide_packet(
            &mut state,
            PacketMeta {
                direction: Direction::ClientToServer,
                len: 1200,
                now: t0 + Duration::from_millis(500),
            }
        ),
        ForwardDecision::Forward
    );
}

// ============================================================================
// Medium Tests: Real QUIC Fault Injection via Ciphertext UDP Proxy
// ============================================================================

async fn spawn_echo_and_whoami_quic_server(
    cert: CertSource,
) -> Result<(oneshot::Sender<()>, SocketAddr)> {
    let server = ProtocolServer::with_identity("specdrill-proxy-e2e", "2.5.0", "test");
    server
        .register_channel("whoami", |ctx, stream| async move {
            let channel: UnisonChannel = UnisonChannel::new(stream);
            loop {
                match channel.recv().await {
                    Ok(msg) if msg.msg_type == MessageType::Request => {
                        let peer = ctx.remote_address().await.map(|a| a.to_string());
                        let conn_id = ctx.connection_id.to_string();
                        channel
                            .send_response(
                                msg.id,
                                &msg.method,
                                &json!({ "peer": peer, "connection_id": conn_id }),
                            )
                            .await?;
                    }
                    Ok(_) => {}
                    Err(e) if e.is_normal_close() => return Ok(()),
                    Err(e) => return Err(e),
                }
            }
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

/// `MeshCa` (P-384) + デフォルト PQC (`X25519MLKEM768`, 複数 Initial UDP パケット分割) で、
/// ハンドシェイク中の Client→Server 2 パケット目と Server→Client 1 パケット目をそれぞれ 1 回ドロップしても、
/// QUIC PTO 再送により握手完走しチャネル往復が成功すること。
#[tokio::test]
#[ignore = "Medium: 実 QUIC runtime が要る"]
async fn handshake_recovers_from_scheduled_initial_packet_drops() -> Result<()> {
    let ca = MeshCa::generate()?;
    let leaf_cert = ca.issue(["::1".to_string(), "localhost".to_string()])?;
    let (shutdown_tx, server_addr) = spawn_echo_and_whoami_quic_server(leaf_cert).await?;

    let schedule = ScheduleState {
        drop_ordinals_c2s: BTreeSet::from([2]),
        drop_ordinals_s2c: BTreeSet::from([1]),
        ..Default::default()
    };
    let proxy = UdpScheduleProxy::start(server_addr, schedule).await?;

    let trust = TrustAnchors::from_pem_slice(ca.ca_cert_pem().as_bytes())?;
    let client = ProtocolClient::new(QuicClient::builder().trust_anchors(trust).build()?);

    timeout(
        Duration::from_secs(10),
        client.connect(&proxy.listen_addr().to_string()),
    )
    .await??;

    let ch = timeout(Duration::from_secs(5), client.open_channel("whoami")).await??;
    let reply: Value = timeout(Duration::from_secs(5), ch.request("WhoAmI", &json!({}))).await??;

    let seen_peer: SocketAddr = reply["peer"]
        .as_str()
        .expect("server sees proxy upstream addr")
        .parse()?;
    assert_eq!(seen_peer, proxy.initial_upstream_addr());

    let stats = proxy.stats();
    assert_eq!(
        stats.dropped_c2s, 1,
        "Client→Server 2 パケット目が確実に 1 回ドロップされていること"
    );
    assert_eq!(
        stats.dropped_s2c, 1,
        "Server→Client 1 パケット目が確実に 1 回ドロップされていること"
    );
    assert!(
        stats.max_c2s_len >= 1200,
        "RFC 9000 §14.1 により Initial UDP ペイロードは 1200B 以上であること: {}",
        stats.max_c2s_len
    );

    client.disconnect().await?;
    proxy.shutdown().await;
    let _ = shutdown_tx.send(());
    Ok(())
}

/// 開いたままの `UnisonChannel` で NAT リバインド（送信元 UDP ポート強制切替）＋ 200ms 瞬断を
/// 注入しても、再接続せず同一 `connection_id` のまま復帰し、`ConnectionContext::remote_address()` が
/// 新しい上流ポートに更新されること。
#[tokio::test]
#[ignore = "Medium: 実 QUIC runtime が要る"]
async fn channel_and_remote_address_survive_nat_rebinding_and_blackout() -> Result<()> {
    let ca = MeshCa::generate()?;
    let leaf_cert = ca.issue(["::1".to_string(), "localhost".to_string()])?;
    let (shutdown_tx, server_addr) = spawn_echo_and_whoami_quic_server(leaf_cert).await?;

    let proxy = UdpScheduleProxy::start(server_addr, ScheduleState::default()).await?;
    let trust = TrustAnchors::from_pem_slice(ca.ca_cert_pem().as_bytes())?;
    let client = ProtocolClient::new(QuicClient::builder().trust_anchors(trust).build()?);

    timeout(
        Duration::from_secs(5),
        client.connect(&proxy.listen_addr().to_string()),
    )
    .await??;

    let ch = timeout(Duration::from_secs(5), client.open_channel("whoami")).await??;
    let before: Value = timeout(Duration::from_secs(5), ch.request("WhoAmI", &json!({}))).await??;
    let peer_before: SocketAddr = before["peer"].as_str().unwrap().parse()?;
    let conn_id_before = before["connection_id"].as_str().unwrap().to_string();
    assert_eq!(peer_before, proxy.initial_upstream_addr());

    // NAT リバインド + 200ms ブラックアウトを同時注入し、ブラックアウト中にリクエスト送信を開始する
    let rebound_addr = proxy
        .rebind_upstream(Duration::from_millis(200), None)
        .await?;
    assert_ne!(
        rebound_addr.port(),
        peer_before.port(),
        "NAT リバインドで上流 UDP ポートが切り替わっていること"
    );

    let after: Value = timeout(Duration::from_secs(10), ch.request("WhoAmI", &json!({}))).await??;
    let peer_after: SocketAddr = after["peer"].as_str().unwrap().parse()?;
    let conn_id_after = after["connection_id"].as_str().unwrap().to_string();

    assert_eq!(
        conn_id_after, conn_id_before,
        "再接続ではなく同一 QUIC 接続（connection_id 不変）のまま移行していること"
    );
    assert_eq!(
        peer_after, rebound_addr,
        "ConnectionContext::remote_address() が移行後の新ポートへ追従していること"
    );
    let stats = proxy.stats();
    assert!(
        stats.dropped_blackout >= 1,
        "200ms ブラックアウト中に少なくとも 1 パケットが実際にドロップされ PTO 再送で回復したこと"
    );

    client.disconnect().await?;
    proxy.shutdown().await;
    let _ = shutdown_tx.send(());
    Ok(())
}

/// `unison::sync`（`Origin` ↔ `UdpScheduleProxy` ↔ `ConnectedSlave`）で IPv4 (`127.0.0.1`) 同期継続中に
/// SpecDrill 型スケジュール（同一 IP NAT リバインド + 150ms ブラックアウト + 200ms の C2S >= 1100B 大パケットドロップ）を
/// 注入しても、デッドロックやストールを起こさず双方向の更新が最新 `rev` に収束すること。
/// （注: `quinn-proto` は IPv6 ポート変更を `PathData::new`、IPv4 同一 IP ポート変更を
/// `PathData::from_previous` として分岐するため、上の IPv6 テストと合わせて両経路を網羅する）
#[tokio::test]
#[ignore = "Medium: 実 QUIC runtime が要る"]
async fn sync_converges_across_ipv4_nat_rebinding_and_mtu_drop_window() -> Result<()> {
    let origin = Arc::new(Origin::new(42));
    origin.set("phase", json!("initial"))?;
    let server = SyncServer::start(Arc::clone(&origin), "127.0.0.1:0").await?;

    let proxy = UdpScheduleProxy::start(server.local_addr(), ScheduleState::default()).await?;
    assert!(proxy.listen_addr().is_ipv4());
    let mut slave = timeout(
        Duration::from_secs(5),
        ConnectedSlave::join(proxy.listen_addr()),
    )
    .await??;

    assert_eq!(
        slave.get("phase"),
        Some(SlotState::from_json(1, &json!("initial")))
    );

    // SpecDrill B16 系スケジュール: IPv4 同一 IP NAT リバインド + 150ms 瞬断 + 200ms の >=1100B ドロップ窓
    let rebound_addr = proxy
        .rebind_upstream(
            Duration::from_millis(150),
            Some((1100, Duration::from_millis(200))),
        )
        .await?;
    assert!(rebound_addr.is_ipv4());
    assert_ne!(
        rebound_addr.port(),
        proxy.initial_upstream_addr().port(),
        "sync 中に上流ポートが別ポートへ切り替わること"
    );

    // 瞬断・移行の最中に Origin 側更新（大きなペイロードを含む）と Slave 側 set を両方流す
    let large_blob = "x".repeat(2048);
    origin.set("bulk", json!(large_blob))?;
    origin.set("phase", json!("after-rebind"))?;

    let set_update = timeout(
        Duration::from_secs(10),
        slave.set("from-slave", json!({ "ok": true })),
    )
    .await??;
    assert_eq!(set_update.rev, 1);

    timeout(Duration::from_secs(10), async {
        while slave.get("phase") != Some(SlotState::from_json(2, &json!("after-rebind")))
            || slave.get("bulk") != Some(SlotState::from_json(1, &json!(large_blob)))
            || slave.get("from-slave") != Some(SlotState::from_json(1, &json!({ "ok": true })))
        {
            if slave.changed().await.is_none() {
                panic!("sync feed unexpectedly closed during migration");
            }
        }
    })
    .await?;

    assert_eq!(
        origin.get("from-slave"),
        Some(SlotState::from_json(1, &json!({ "ok": true })))
    );
    let stats = proxy.stats();
    assert!(
        stats.dropped_blackout >= 1,
        "瞬断窓で実際にパケットドロップが発生したこと: {stats:?}"
    );
    assert!(
        stats.dropped_c2s_min_len >= 1,
        ">=1100B 大パケットドロップ窓（PATH_RESPONSE 等）が実際に発火した上で収束したこと: {stats:?}"
    );

    drop(slave);
    proxy.shutdown().await;
    server.shutdown().await;
    Ok(())
}

/// Unreliable な `DatagramChannel` も、NAT リバインド＋短時間ブラックアウト後に
/// 同一接続上でイベント送受信を継続できること。
#[tokio::test]
#[ignore = "Medium: 実 QUIC runtime が要る"]
async fn datagram_channel_recovers_after_nat_rebinding() -> Result<()> {
    let server = Arc::new(ProtocolServer::new());
    server
        .register_channel_datagram("ping_dg", 7, |chan| async move {
            while let Ok(v) = chan.recv_event::<Value>().await {
                let _ = chan.send_event(&v).await;
            }
        })
        .await;
    let handle = Arc::clone(&server).listener("127.0.0.1:0").spawn().await?;

    let proxy = UdpScheduleProxy::start(handle.local_addr(), ScheduleState::default()).await?;
    let client = ProtocolClient::insecure_localhost()?;
    timeout(
        Duration::from_secs(5),
        client.connect(&proxy.listen_addr().to_string()),
    )
    .await??;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let dg = client.open_datagram_channel("ping_dg", 7).await?;

    // リバインド前の疎通確認
    let mut pre_ok = false;
    for seq in 0..10 {
        dg.send_event(&json!({ "phase": "before", "seq": seq }))
            .await?;
        if let Ok(Ok(echo)) = timeout(Duration::from_millis(100), dg.recv_event::<Value>()).await
            && echo["phase"] == "before"
        {
            pre_ok = true;
            break;
        }
    }
    assert!(pre_ok, "リバインド前に datagram echo が成立すること");

    // NAT リバインド + 150ms ブラックアウト
    let rebound_addr = proxy
        .rebind_upstream(Duration::from_millis(150), None)
        .await?;
    assert_ne!(rebound_addr.port(), proxy.initial_upstream_addr().port());

    // ブラックアウト中〜復帰後に datagram を送り続け、復帰後に echo が返ることを確認
    let mut post_ok = false;
    for seq in 0..20 {
        dg.send_event(&json!({ "phase": "after", "seq": seq }))
            .await?;
        if let Ok(Ok(echo)) = timeout(Duration::from_millis(120), dg.recv_event::<Value>()).await
            && echo["phase"] == "after"
        {
            post_ok = true;
            break;
        }
    }
    assert!(
        post_ok,
        "NAT リバインド + ブラックアウト復帰後も同一接続で datagram echo が再開すること"
    );
    assert!(
        proxy.stats().dropped_blackout >= 1,
        "ブラックアウト中に少なくとも 1 つの datagram が実際にドロップされた上で復帰したこと"
    );

    client.disconnect().await?;
    proxy.shutdown().await;
    handle.shutdown().await?;
    Ok(())
}
