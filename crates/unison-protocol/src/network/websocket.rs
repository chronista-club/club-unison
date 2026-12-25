//! WebSocket Mux ingress — WebTransport が使えない環境向けの TCP 経路。
//!
//! # なぜ WebSocket Mux か
//!
//! ブラウザから Unison へ届く第一の経路は WebTransport (= QUIC + HTTP/3、
//! [`super::webtransport`])。 ただし iOS Safari のように WebTransport を持たない
//! ブラウザや、 UDP を遮断する Wi-Fi では QUIC が届かない。 そこで **1 本の
//! WebSocket の上に QUIC と同じ「双方向ストリーム + datagram」を多重化** し、
//! raw QUIC / WebTransport と **同一の** [`handle_connection`](super::dispatch) へ
//! 流し込む。 ハンドラー層 (`register_channel` / `UnisonStream`) は transport の
//! 種類を一切意識しない。
//!
//! ```text
//!   raw QUIC ingress ─┐
//!   WebTransport ─────┼─► handle_connection ─► register_channel handlers
//!   WebSocket Mux ────┘     (Arc<dyn UnisonConn>)
//! ```
//!
//! # wire 仕様 (= 極薄)
//!
//! WebSocket の **Binary メッセージ 1 件 = Mux frame 1 件**。 先頭 1 byte が tag:
//!
//! | tag | 名前 | 形 |
//! |-----|------|----|
//! | `0x01` | `STREAM_OPEN` | `[0x01, id: u32 BE]` |
//! | `0x02` | `STREAM_DATA` | `[0x02, id: u32 BE, ...payload]` |
//! | `0x03` | `STREAM_FIN` | `[0x03, id: u32 BE]` |
//! | `0x04` | `STREAM_STOP` | `[0x04, id: u32 BE]` |
//! | `0x05` | `DATAGRAM` | `[0x05, ...payload]` |
//!
//! stream id は RFC 9000 の偶奇に倣い **client 開設 = 偶数、 server 開設 = 奇数**。
//! 各側の開設 id は単調増加する。 詳細と根拠は `design/websocket-mux.md`。
//!
//! # 2 段構成
//!
//! - [`WebSocketMuxConn`] — HTTP フレームワーク非依存の Mux 本体。 Binary
//!   メッセージの `Stream` / `Sink` さえ渡せば [`UnisonConn`] になる。 axum 等の
//!   既存 HTTP ルーターへ相乗りする場合はこれと
//!   [`ProtocolServer::serve_connection`] を使う。
//! - [`WebSocketServer`] — `tokio-tungstenite` によるスタンドアロン ingress。
//!   [`WebTransportServer`](super::webtransport::WebTransportServer) と対称な
//!   `bind` / `local_addr` / `start` / `start_with_shutdown` を持つ。 TLS は持たない
//!   (= `ws://`)。 本番では前段 (Caddy 等) で TLS を終端する。

use std::collections::{HashMap, VecDeque};
use std::fmt::Display;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker, ready};
use std::time::Duration;

use anyhow::{Context as _, Result};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use futures_util::{Sink, SinkExt, Stream, StreamExt, future};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{
    AcquireError, Notify, OwnedSemaphorePermit, Semaphore, TryAcquireError, mpsc, watch,
};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::{HeaderValue, StatusCode, header};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tracing::{debug, info, warn};

use super::NetworkError;
use super::conn::{BiStream, BoxUnisonRecv, BoxUnisonSend, UnisonConn, UnisonRecv, UnisonSend};
use super::server::ProtocolServer;

// ─────────────────────────────────────────
// 仕様定数
// ─────────────────────────────────────────

/// WebSocket handshake で合意する subprotocol (= `Sec-WebSocket-Protocol`)。
///
/// raw QUIC の [`UNISON_ALPN`](super::UNISON_ALPN) と同じ役割で、 Mux の wire
/// 版を名指す。 [`WebSocketServer`] はこれを提示しない client を 400 で拒否する。
/// axum 等へ相乗りする場合も同じ値で合意すること。
pub const WEBSOCKET_SUBPROTOCOL: &str = "unison-mux.v1";

/// 受信する Mux frame 1 件の上限 (= tag + header 込み)。 超えたら protocol violation。
pub const MAX_MUX_FRAME_SIZE: usize = 1024 * 1024;

/// 送信時に 1 つの `STREAM_DATA` へ詰める payload の上限。
///
/// 大きな write はこの単位で分割する。 1 本の stream が WebSocket を長く
/// 占有しないので、 並行する stream の frame が間に挟まれる。
const MAX_DATA_CHUNK: usize = 64 * 1024;

/// datagram payload の上限 (= 超える送信は `Err`、 超える受信は破棄)。
pub const MAX_DATAGRAM_SIZE: usize = 64 * 1024;

/// peer が同時に開いておける stream 数の上限。
///
/// 超えた `STREAM_OPEN` には `STREAM_STOP` と `STREAM_FIN` を返して拒否する
/// (= 開いた側の write は失敗し、 read は EOF で解ける。 接続は保つ)。
/// raw QUIC の [`MAX_CONCURRENT_BIDI_STREAMS`](super::quic::MAX_CONCURRENT_BIDI_STREAMS) (128) に
/// 揃え、 transport を替えても同時に開ける channel 数が変わらないようにしている。
pub const MAX_CONCURRENT_PEER_STREAMS: usize = 128;

/// stream 1 本あたりの未読受信バッファの上限 (byte)。
///
/// WebSocket には stream 単位の flow control が無い。 読まれないまま積もった
/// stream は、 上限を超えた時点でその stream だけを reset する
/// (= 読み手はエラー、 peer へは `STREAM_STOP`)。 他の stream は止めない。
/// Unison の 1 frame 上限 (8 MiB) を 2 本分収められる大きさにしている。
pub const STREAM_RECV_BUFFER_LIMIT: usize = 16 * 1024 * 1024;

/// 受信 chunk 1 件ごとに上乗せして計上する管理コスト (byte)。
///
/// 未読の計上が payload の byte 数だけだと、 1 byte の `STREAM_DATA` を大量に
/// 送られたとき、 chunk ごとの管理領域 (= `Bytes` と受信メッセージの確保) で
/// 実メモリが計上の何十倍にも膨らむ。 1 chunk ごとにこの分を足して、
/// stream / 接続の両上限に効かせる。
pub const RECV_CHUNK_OVERHEAD: usize = 256;

/// 接続全体の未読受信バッファの上限 (byte)。 超えたら接続を閉じる。
const CONNECTION_RECV_BUFFER_LIMIT: usize = 64 * 1024 * 1024;

/// 送信キューに積める byte 数の上限 (= 超えると write が待つ = backpressure)。
const SEND_BUFFER_LIMIT: usize = 1024 * 1024;

/// close 後、 送信キューの吐き出しと WebSocket の close を待つ猶予。
const CLOSE_GRACE: Duration = Duration::from_secs(2);

/// スタンドアロン server の WebSocket handshake 待ちの上限。
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// 送信予算を使わない制御 frame (`OPEN` / `FIN` / `STOP`) を、 未送出のまま
/// いくつまで積めるか。
///
/// 制御 frame は stream の drop 等の同期文脈で積むので予算待ちができない。
/// peer が受信を止めたまま `OPEN` → `FIN` を繰り返すと、 応答の `FIN` が無制限に
/// 溜まる。 この数を超えたら「peer が読んでいない」とみなして接続を閉じる。
const MAX_QUEUED_CONTROL_FRAMES: usize = 64 * 1024;

/// スタンドアロン server が張る TCP keepalive (= 半開き接続の検出)。
///
/// WebTransport / raw QUIC の keepalive 10s・idle 60s と同じ桁で、 無通信
/// 30s 後から 10s 間隔で probe する (= 応答の無い peer は約 1 分で切れる)。
const TCP_KEEPALIVE_IDLE: Duration = Duration::from_secs(30);
#[cfg_attr(
    not(any(
        target_os = "android",
        target_os = "dragonfly",
        target_os = "freebsd",
        target_os = "fuchsia",
        target_os = "illumos",
        target_os = "ios",
        target_os = "linux",
        target_os = "macos",
        target_os = "netbsd",
        target_os = "windows",
    )),
    allow(dead_code)
)]
const TCP_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);

/// peer が受信 accept 待ちに積める datagram 数 (= 溢れた分は破棄)。
const DATAGRAM_QUEUE: usize = 256;

const TAG_OPEN: u8 = 0x01;
const TAG_DATA: u8 = 0x02;
const TAG_FIN: u8 = 0x03;
const TAG_STOP: u8 = 0x04;
const TAG_DATAGRAM: u8 = 0x05;

/// stream 系 frame の header 長 (= tag 1 byte + stream id 4 byte)。
const STREAM_HEADER: usize = 5;

/// 接続のどちら側か。 自分が開く stream id の偶奇を決める。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MuxRole {
    /// 接続を張った側。 偶数 id (0, 2, 4, …) で stream を開く。
    Client,
    /// 接続を受けた側。 奇数 id (1, 3, 5, …) で stream を開く。
    Server,
}

impl MuxRole {
    fn first_local_id(self) -> u64 {
        match self {
            MuxRole::Client => 0,
            MuxRole::Server => 1,
        }
    }

    fn first_peer_id(self) -> u64 {
        1 - self.first_local_id()
    }

    /// `id` が peer の開設する偶奇か。
    fn is_peer_id(self, id: u32) -> bool {
        u64::from(id % 2) == self.first_peer_id()
    }
}

// ─────────────────────────────────────────
// 内部状態
// ─────────────────────────────────────────

/// poison を無視して lock する (= panic した holder がいても状態は一貫している)。
fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// stream frame を組む。
fn encode_stream_frame(tag: u8, id: u32, payload: &[u8]) -> Bytes {
    let mut buf = BytesMut::with_capacity(STREAM_HEADER + payload.len());
    buf.put_u8(tag);
    buf.put_u32(id);
    buf.put_slice(payload);
    buf.freeze()
}

/// 受信側の stream が止まった理由。
#[derive(Debug, Clone, Copy)]
enum RecvFailure {
    /// 接続が切れた。
    ConnectionLost,
    /// 未読バッファが [`STREAM_RECV_BUFFER_LIMIT`] を超えた。
    Overflow,
    /// 自分で `stop` した。
    Stopped,
}

impl RecvFailure {
    fn to_io(self) -> io::Error {
        match self {
            RecvFailure::ConnectionLost => io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "websocket mux connection lost",
            ),
            RecvFailure::Overflow => io::Error::new(
                io::ErrorKind::ConnectionReset,
                "websocket mux stream reset: receive buffer limit exceeded",
            ),
            RecvFailure::Stopped => io::Error::new(
                io::ErrorKind::NotConnected,
                "websocket mux stream was stopped locally",
            ),
        }
    }
}

/// 1 本の stream の受信側。 reader task が push し、 [`MuxRecv`] が読む。
#[derive(Default)]
struct RecvState {
    buf: VecDeque<Bytes>,
    buffered: usize,
    eof: bool,
    failure: Option<RecvFailure>,
    waker: Option<Waker>,
}

impl RecvState {
    fn wake(&mut self) {
        if let Some(w) = self.waker.take() {
            w.wake();
        }
    }

    /// 未読データを捨てて失敗状態にする。 捨てた byte 数を返す。
    fn reset(&mut self, failure: RecvFailure) -> usize {
        let freed = self.buffered;
        self.buf.clear();
        self.buffered = 0;
        self.failure.get_or_insert(failure);
        self.wake();
        freed
    }
}

/// stream 表の 1 行。 両方向とも終わったら表から消す。
struct Slot {
    /// 受信側がまだ peer の frame を待っているなら `Some`。
    recv: Option<Arc<Mutex<RecvState>>>,
    /// 送信側がまだ書けるなら `Some` (= 中身は「peer に STOP された」flag)。
    send: Option<Arc<AtomicBool>>,
    /// peer が開いた stream か (= 同時開設数の上限の対象)。
    peer_opened: bool,
}

struct State {
    closed: bool,
    /// 次に自分が開く id (= u32 を超えたら枯渇)。
    next_local_id: u64,
    /// peer が次に開いてよい最小の id (= 単調増加の検査用)。
    next_peer_id: u64,
    streams: HashMap<u32, Slot>,
    /// 生きている peer 開設 stream の数。
    peer_streams: usize,
    /// peer が開き、 まだ `accept_bi` されていない stream の部品。
    ///
    /// `Arc<Core>` を持つ完成品 ([`BiStream`]) を積むと Core 自身との循環参照に
    /// なり、 accept されないまま閉じた接続が解放されない。 そこで部品だけを積み、
    /// accept 時に組み立てる。
    accept_queue: VecDeque<PendingStream>,
    datagram_tx: Option<mpsc::Sender<Bytes>>,
}

/// accept 待ちの peer 開設 stream (= [`Core::make_pair`] の材料)。
type PendingStream = (u32, Arc<Mutex<RecvState>>, Arc<AtomicBool>);

impl State {
    /// 両方向とも終わった行を消す。
    fn remove_if_done(&mut self, id: u32) {
        let done = self
            .streams
            .get(&id)
            .is_some_and(|s| s.recv.is_none() && s.send.is_none());
        if done
            && let Some(slot) = self.streams.remove(&id)
            && slot.peer_opened
        {
            self.peer_streams -= 1;
        }
    }

    /// 表に無い id への frame が「閉じた後の遅着」か「一度も開かれていない」かを判定。
    fn ensure_opened_before(&self, role: MuxRole, id: u32) -> Result<(), String> {
        let opened = if role.is_peer_id(id) {
            u64::from(id) < self.next_peer_id
        } else {
            u64::from(id) < self.next_local_id
        };
        if opened {
            Ok(())
        } else {
            Err(format!("frame for never-opened stream {id}"))
        }
    }
}

/// writer task へ渡す送信要素。
enum Outbound {
    /// 1 件の Mux frame。 permit は書き終わるまで送信バッファを占有する。
    /// permit の無い frame は制御 frame として [`Core::queued_control`] で数える。
    Frame(Bytes, Option<OwnedSemaphorePermit>),
    /// 残りを吐いて WebSocket を閉じる。
    Close,
}

/// 接続 1 本分の共有状態。 [`WebSocketMuxConn`] / 各 stream / reader・writer
/// task が `Arc` で共有する。
struct Core {
    role: MuxRole,
    remote: SocketAddr,
    state: Mutex<State>,
    out_tx: mpsc::UnboundedSender<Outbound>,
    /// 送信キューの byte 予算 (= backpressure)。 close で閉じて待機を解く。
    send_budget: Arc<Semaphore>,
    /// 全 stream の未読受信 byte 数。
    recv_total: AtomicUsize,
    /// `accept_queue` への追加と close を `accept_bi` の待機者へ知らせる。
    accept_notify: Notify,
    /// 未送出の制御 frame 数 (= [`MAX_QUEUED_CONTROL_FRAMES`] で打ち切る)。
    queued_control: AtomicUsize,
    /// 制御 frame が溜まりすぎたことを reader task へ知らせる。
    ///
    /// `enqueue` は state の lock 内からも呼ばれ、 そこでは `close` (= lock を取る)
    /// を呼べないので、 閉じる仕事は reader task に渡す。
    drain_stalled: Notify,
    datagram_rx: tokio::sync::Mutex<mpsc::Receiver<Bytes>>,
    closed_tx: watch::Sender<bool>,
}

impl Core {
    fn is_closed(&self) -> bool {
        *self.closed_tx.borrow()
    }

    fn enqueue(&self, frame: Bytes, permit: Option<OwnedSemaphorePermit>) {
        if permit.is_none()
            && self.queued_control.fetch_add(1, Ordering::AcqRel) + 1 > MAX_QUEUED_CONTROL_FRAMES
        {
            self.drain_stalled.notify_one();
        }
        // writer が既に終わっていれば捨てる (= 接続は閉じている)。
        let _ = self.out_tx.send(Outbound::Frame(frame, permit));
    }

    /// peer の振る舞いが引き起こした制御 frame を積む。
    ///
    /// 送信予算から借りられない = peer が受信を止めたまま要求だけを送ってくる、
    /// ということなので、 無制限にキューを伸ばさず接続を閉じる。
    fn enqueue_peer_triggered(&self, frame: Bytes) -> Result<(), String> {
        match Arc::clone(&self.send_budget).try_acquire_many_owned(frame.len() as u32) {
            Ok(permit) => {
                self.enqueue(frame, Some(permit));
                Ok(())
            }
            Err(TryAcquireError::Closed) => Ok(()),
            Err(TryAcquireError::NoPermits) => {
                Err("peer is not draining the connection; send queue is full".to_string())
            }
        }
    }

    /// 接続を閉じる (= 冪等)。 待機している accept / datagram / read / write を全て解く。
    fn close(&self, why: &str) {
        let streams = {
            let mut st = lock(&self.state);
            if st.closed {
                return;
            }
            st.closed = true;
            st.accept_queue.clear();
            st.datagram_tx = None;
            st.peer_streams = 0;
            std::mem::take(&mut st.streams)
        };
        for slot in streams.into_values() {
            if let Some(recv) = slot.recv {
                let mut r = lock(&recv);
                if !r.eof && r.failure.is_none() {
                    // 届いている分は読ませ、 その後にエラーを返す。
                    r.failure = Some(RecvFailure::ConnectionLost);
                }
                r.wake();
            }
        }
        self.accept_notify.notify_waiters();
        self.send_budget.close();
        let _ = self.out_tx.send(Outbound::Close);
        self.closed_tx.send_replace(true);
        debug!(remote = %self.remote, "websocket mux connection closed: {why}");
    }

    fn make_pair(
        self: &Arc<Self>,
        id: u32,
        recv: Arc<Mutex<RecvState>>,
        stopped: Arc<AtomicBool>,
    ) -> BiStream {
        let send: BoxUnisonSend = Box::new(MuxSend {
            core: Arc::clone(self),
            id,
            stopped,
            finished: false,
            acquire: None,
        });
        let recv: BoxUnisonRecv = Box::new(MuxRecv {
            core: Arc::clone(self),
            id,
            state: recv,
            stopped: false,
        });
        (send, recv)
    }

    fn open_local(self: &Arc<Self>) -> Result<BiStream, NetworkError> {
        let (id, recv, stopped) = {
            let mut st = lock(&self.state);
            if st.closed {
                return Err(closed_error());
            }
            let id = u32::try_from(st.next_local_id).map_err(|_| {
                NetworkError::Connection("websocket mux stream ids exhausted".to_string())
            })?;
            st.next_local_id += 2;
            let recv = Arc::new(Mutex::new(RecvState::default()));
            let stopped = Arc::new(AtomicBool::new(false));
            st.streams.insert(
                id,
                Slot {
                    recv: Some(Arc::clone(&recv)),
                    send: Some(Arc::clone(&stopped)),
                    peer_opened: false,
                },
            );
            // lock 内で積むことで、 OPEN の送出順 = id の昇順 を保証する
            // (= peer は単調増加を検査する)。
            self.enqueue(encode_stream_frame(TAG_OPEN, id, &[]), None);
            (id, recv, stopped)
        };
        Ok(self.make_pair(id, recv, stopped))
    }

    // ── 受信 frame の処理 (= Err は protocol violation で接続を閉じる) ──

    fn on_frame(self: &Arc<Self>, frame: Bytes) -> Result<(), String> {
        if frame.is_empty() {
            return Err("empty frame".to_string());
        }
        if frame.len() > MAX_MUX_FRAME_SIZE {
            return Err(format!(
                "frame of {} bytes exceeds the {MAX_MUX_FRAME_SIZE} byte limit",
                frame.len()
            ));
        }
        let tag = frame[0];
        if tag == TAG_DATAGRAM {
            self.on_datagram(frame.slice(1..));
            return Ok(());
        }
        if frame.len() < STREAM_HEADER {
            return Err(format!(
                "truncated frame (tag 0x{tag:02x}, {} bytes)",
                frame.len()
            ));
        }
        let id = u32::from_be_bytes([frame[1], frame[2], frame[3], frame[4]]);
        let exact_header = || {
            if frame.len() == STREAM_HEADER {
                Ok(())
            } else {
                Err(format!(
                    "tag 0x{tag:02x} must be exactly {STREAM_HEADER} bytes"
                ))
            }
        };
        match tag {
            TAG_OPEN => {
                exact_header()?;
                self.on_open(id)
            }
            TAG_DATA => self.on_data(id, frame.slice(STREAM_HEADER..)),
            TAG_FIN => {
                exact_header()?;
                self.on_fin(id)
            }
            TAG_STOP => {
                exact_header()?;
                self.on_stop(id)
            }
            _ => Err(format!("unknown frame tag 0x{tag:02x}")),
        }
    }

    fn on_open(&self, id: u32) -> Result<(), String> {
        let mut st = lock(&self.state);
        if st.closed {
            return Ok(());
        }
        if !self.role.is_peer_id(id) {
            return Err(format!("STREAM_OPEN with an id of the wrong parity ({id})"));
        }
        if u64::from(id) < st.next_peer_id {
            return Err(format!("STREAM_OPEN with a non-increasing id ({id})"));
        }
        st.next_peer_id = u64::from(id) + 2;

        if st.peer_streams >= MAX_CONCURRENT_PEER_STREAMS {
            drop(st);
            debug!(id, "refusing stream beyond the concurrency limit");
            // STOP で相手の write を止め、 FIN で相手の read を EOF で解く
            // (= 表に載せないので、 このままでは相手の read が永久に待つ)。
            self.enqueue_peer_triggered(encode_stream_frame(TAG_STOP, id, &[]))?;
            return self.enqueue_peer_triggered(encode_stream_frame(TAG_FIN, id, &[]));
        }

        let recv = Arc::new(Mutex::new(RecvState::default()));
        let stopped = Arc::new(AtomicBool::new(false));
        st.streams.insert(
            id,
            Slot {
                recv: Some(Arc::clone(&recv)),
                send: Some(Arc::clone(&stopped)),
                peer_opened: true,
            },
        );
        st.peer_streams += 1;
        // 同時開設上限があるので accept_queue も上限以下に収まる。
        st.accept_queue.push_back((id, recv, stopped));
        drop(st);
        self.accept_notify.notify_one();
        Ok(())
    }

    fn on_data(self: &Arc<Self>, id: u32, payload: Bytes) -> Result<(), String> {
        let recv = {
            let st = lock(&self.state);
            if st.closed {
                return Ok(());
            }
            match st.streams.get(&id) {
                Some(slot) => slot.recv.clone(),
                None => {
                    st.ensure_opened_before(self.role, id)?;
                    None
                }
            }
        };
        // 受信側が既に終わった stream への遅着は捨てる。 空 payload は no-op。
        let Some(recv) = recv else { return Ok(()) };
        if payload.is_empty() {
            return Ok(());
        }
        // 未読として計上する量 = payload + chunk の管理コスト
        let len = payload.len() + RECV_CHUNK_OVERHEAD;

        let overflow = {
            let mut r = lock(&recv);
            if r.eof || r.failure.is_some() {
                return Ok(());
            }
            if r.buffered + len > STREAM_RECV_BUFFER_LIMIT {
                Some(r.reset(RecvFailure::Overflow))
            } else {
                // 読み手が見える前 (= push 前・lock 内) に計上する。 先に push すると
                // 別 worker の poll_read が fetch_sub を先に済ませ、 総数が一瞬負に
                // wrap する (= debug build では加算で overflow panic)。
                let total = self.recv_total.fetch_add(len, Ordering::AcqRel) + len;
                r.buffered += len;
                // 受信メッセージは大きな受信バッファの一部 (= tungstenite の
                // `split_to`) であり得る。 そのまま積むと 1 byte の chunk が最大
                // 1 MiB の確保領域を生かし続け、 計上 (= 長さ + 管理コスト) を
                // 大きく超えるメモリを pin するので、 自前の確保領域へ移す。
                r.buf.push_back(Bytes::copy_from_slice(&payload));
                r.wake();
                if total > CONNECTION_RECV_BUFFER_LIMIT {
                    return Err(format!(
                        "connection receive buffer exceeded {CONNECTION_RECV_BUFFER_LIMIT} bytes"
                    ));
                }
                None
            }
        };

        if let Some(freed) = overflow {
            self.recv_total.fetch_sub(freed, Ordering::AcqRel);
            warn!(
                id,
                "websocket mux stream reset: receive buffer limit exceeded"
            );
            self.release_recv(id);
            return self.enqueue_peer_triggered(encode_stream_frame(TAG_STOP, id, &[]));
        }
        Ok(())
    }

    fn on_fin(&self, id: u32) -> Result<(), String> {
        let recv = {
            let mut st = lock(&self.state);
            if st.closed {
                return Ok(());
            }
            let recv = match st.streams.get_mut(&id) {
                Some(slot) => slot.recv.take(),
                None => {
                    st.ensure_opened_before(self.role, id)?;
                    None
                }
            };
            st.remove_if_done(id);
            recv
        };
        if let Some(recv) = recv {
            let mut r = lock(&recv);
            if r.failure.is_none() {
                r.eof = true;
            }
            r.wake();
        }
        Ok(())
    }

    fn on_stop(&self, id: u32) -> Result<(), String> {
        let mut st = lock(&self.state);
        if st.closed {
            return Ok(());
        }
        match st.streams.get_mut(&id) {
            Some(slot) => {
                if let Some(stopped) = slot.send.take() {
                    stopped.store(true, Ordering::Release);
                }
            }
            None => st.ensure_opened_before(self.role, id)?,
        }
        st.remove_if_done(id);
        Ok(())
    }

    fn on_datagram(&self, payload: Bytes) {
        if payload.len() > MAX_DATAGRAM_SIZE {
            debug!(len = payload.len(), "dropping oversized datagram");
            return;
        }
        let st = lock(&self.state);
        if let Some(tx) = &st.datagram_tx {
            // unreliable: 受け手が詰まっていれば捨てる。
            // DATA と同じく受信バッファを pin しないよう自前の確保領域へ移す。
            let _ = tx.try_send(Bytes::copy_from_slice(&payload));
        }
    }

    // ── stream の片側が終わったときの表の更新 ──

    fn release_recv(&self, id: u32) {
        let mut st = lock(&self.state);
        if let Some(slot) = st.streams.get_mut(&id) {
            slot.recv = None;
        }
        st.remove_if_done(id);
    }

    fn release_send(&self, id: u32) {
        let mut st = lock(&self.state);
        if let Some(slot) = st.streams.get_mut(&id) {
            slot.send = None;
        }
        st.remove_if_done(id);
    }
}

fn closed_error() -> NetworkError {
    NetworkError::Connection("websocket mux connection is closed".to_string())
}

// ─────────────────────────────────────────
// stream
// ─────────────────────────────────────────

type AcquireFuture =
    Pin<Box<dyn Future<Output = Result<OwnedSemaphorePermit, AcquireError>> + Send>>;

/// Mux 上の送信ストリーム。
struct MuxSend {
    core: Arc<Core>,
    id: u32,
    /// peer から STOP を受けたら `true`。
    stopped: Arc<AtomicBool>,
    finished: bool,
    /// 送信予算の取得待ち (= 要求 byte 数と future)。
    acquire: Option<(usize, AcquireFuture)>,
}

impl MuxSend {
    fn finish_now(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        self.acquire = None;
        if !self.stopped.load(Ordering::Acquire) && !self.core.is_closed() {
            self.core
                .enqueue(encode_stream_frame(TAG_FIN, self.id, &[]), None);
        }
        self.core.release_send(self.id);
    }

    fn check_writable(&self) -> io::Result<()> {
        if self.finished {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "websocket mux stream already finished",
            ));
        }
        if self.stopped.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "websocket mux stream stopped by peer",
            ));
        }
        if self.core.is_closed() {
            return Err(RecvFailure::ConnectionLost.to_io());
        }
        Ok(())
    }
}

impl AsyncWrite for MuxSend {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }
        this.check_writable()?;

        let (want, fut) = this.acquire.get_or_insert_with(|| {
            let want = buf.len().min(MAX_DATA_CHUNK);
            let fut = Arc::clone(&this.core.send_budget).acquire_many_owned(want as u32);
            (want, Box::pin(fut))
        });
        let permit = ready!(fut.as_mut().poll(cx));
        let want = *want;
        this.acquire = None;
        let permit = permit.map_err(|_| RecvFailure::ConnectionLost.to_io())?;
        // 予算待ちの間に STOP / close が来ていないか確かめ直す。
        this.check_writable()?;

        let n = want.min(buf.len());
        this.core.enqueue(
            encode_stream_frame(TAG_DATA, this.id, &buf[..n]),
            Some(permit),
        );
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().finish_now();
        Poll::Ready(Ok(()))
    }
}

impl UnisonSend for MuxSend {
    fn finish(&mut self) -> Pin<Box<dyn Future<Output = Result<(), NetworkError>> + Send + '_>> {
        // 冪等。 既に STOP / close されていても正常終了扱い (= quinn / wtransport と揃える)。
        self.finish_now();
        Box::pin(async { Ok(()) })
    }
}

impl Drop for MuxSend {
    fn drop(&mut self) {
        // finish せずに drop されたら暗黙に finish する (= quinn と同じ)。
        self.finish_now();
    }
}

/// Mux 上の受信ストリーム。
struct MuxRecv {
    core: Arc<Core>,
    id: u32,
    state: Arc<Mutex<RecvState>>,
    stopped: bool,
}

impl MuxRecv {
    fn stop_now(&mut self) {
        if self.stopped {
            return;
        }
        self.stopped = true;
        let (send_stop, freed) = {
            let mut r = lock(&self.state);
            let finished = r.eof || r.failure.is_some();
            (!finished, r.reset(RecvFailure::Stopped))
        };
        self.core.recv_total.fetch_sub(freed, Ordering::AcqRel);
        self.core.release_recv(self.id);
        if send_stop && !self.core.is_closed() {
            self.core
                .enqueue(encode_stream_frame(TAG_STOP, self.id, &[]), None);
        }
    }
}

impl AsyncRead for MuxRecv {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let this = self.get_mut();
        let mut r = lock(&this.state);
        let mut copied = 0;
        // 予算へ返す量 = 読んだ byte + 取り出し切った chunk の管理コスト
        let mut released = 0;
        while buf.remaining() > 0 {
            let Some(front) = r.buf.front_mut() else {
                break;
            };
            let n = front.len().min(buf.remaining());
            buf.put_slice(&front[..n]);
            front.advance(n);
            released += n;
            if front.is_empty() {
                r.buf.pop_front();
                released += RECV_CHUNK_OVERHEAD;
            }
            copied += n;
        }
        if copied > 0 {
            r.buffered -= released;
            drop(r);
            this.core.recv_total.fetch_sub(released, Ordering::AcqRel);
            return Poll::Ready(Ok(()));
        }
        if let Some(failure) = r.failure {
            return Poll::Ready(Err(failure.to_io()));
        }
        if r.eof {
            return Poll::Ready(Ok(()));
        }
        r.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl UnisonRecv for MuxRecv {
    fn stop(&mut self) -> Result<(), NetworkError> {
        self.stop_now();
        Ok(())
    }
}

impl Drop for MuxRecv {
    fn drop(&mut self) {
        // EOF 前に手放したら peer に STOP を送る (= quinn の STOP_SENDING と同じ)。
        self.stop_now();
    }
}

// ─────────────────────────────────────────
// 接続
// ─────────────────────────────────────────

/// 1 本の WebSocket (= Binary メッセージの双方向列) 上に多重化した [`UnisonConn`]。
///
/// HTTP フレームワークに依存しない。 受信 Binary メッセージの `Stream` と送信用の
/// `Sink` を渡せば、 raw QUIC / WebTransport と同じ `handle_connection` に流せる。
///
/// ```ignore
/// // axum 0.8 への相乗り (= `GET /unison` で upgrade)
/// async fn unison_ws(
///     ws: WebSocketUpgrade,
///     ConnectInfo(remote): ConnectInfo<SocketAddr>,
///     State(server): State<Arc<ProtocolServer>>,
/// ) -> Response {
///     ws.protocols([WEBSOCKET_SUBPROTOCOL]).on_upgrade(move |socket| async move {
///         let (tx, rx) = socket.split();
///         let incoming = rx.filter_map(|m| async move {
///             match m {
///                 Ok(Message::Binary(b)) => Some(Ok(b)),
///                 Ok(Message::Text(_)) => Some(Err("text frame")), // 仕様外 → 接続終了
///                 Ok(_) => None,                                    // Ping / Pong / Close
///                 Err(_) => Some(Err("transport error")),
///             }
///         });
///         let outgoing = tx.with(|b: Bytes| async move { Ok::<_, axum::Error>(Message::Binary(b)) });
///         let conn = WebSocketMuxConn::new(incoming, outgoing, remote, MuxRole::Server);
///         let _ = server.serve_connection(Arc::new(conn)).await;
///     })
/// }
/// ```
///
/// 受信 / 送信の各 task を `tokio::spawn` するので、 Tokio runtime の中で作ること。
/// handle を drop すると接続は閉じる。 wire 仕様と上限は `design/websocket-mux.md`。
pub struct WebSocketMuxConn {
    core: Arc<Core>,
}

impl WebSocketMuxConn {
    /// Binary メッセージの受信 `Stream` と送信 `Sink` から接続を作る。
    ///
    /// - `incoming`: 受信した Binary メッセージを 1 件ずつ返す。 `None` / `Err` で
    ///   接続終了とみなす (= Ping / Pong / Text の扱いは呼び出し側で決める)。
    /// - `outgoing`: Mux frame 1 件を Binary メッセージ 1 件として送る。 接続を
    ///   閉じるときは `Sink::close` を呼ぶ (= WebSocket の Close)。
    /// - `role`: 自分が開く stream id の偶奇を決める (server ingress なら
    ///   [`MuxRole::Server`])。
    ///
    /// # Panics
    ///
    /// Tokio runtime の外で呼ぶと panic する (= 内部で task を spawn するため)。
    pub fn new<R, E, W>(incoming: R, outgoing: W, remote: SocketAddr, role: MuxRole) -> Self
    where
        R: Stream<Item = Result<Bytes, E>> + Send + 'static,
        E: Display + Send + 'static,
        W: Sink<Bytes> + Send + 'static,
        W::Error: Display + Send,
    {
        let (out_tx, out_rx) = mpsc::unbounded_channel();
        let (datagram_tx, datagram_rx) = mpsc::channel(DATAGRAM_QUEUE);
        let (closed_tx, _) = watch::channel(false);
        let core = Arc::new(Core {
            role,
            remote,
            state: Mutex::new(State {
                closed: false,
                next_local_id: role.first_local_id(),
                next_peer_id: role.first_peer_id(),
                streams: HashMap::new(),
                peer_streams: 0,
                accept_queue: VecDeque::new(),
                datagram_tx: Some(datagram_tx),
            }),
            out_tx,
            send_budget: Arc::new(Semaphore::new(SEND_BUFFER_LIMIT)),
            recv_total: AtomicUsize::new(0),
            accept_notify: Notify::new(),
            queued_control: AtomicUsize::new(0),
            drain_stalled: Notify::new(),
            datagram_rx: tokio::sync::Mutex::new(datagram_rx),
            closed_tx,
        });
        tokio::spawn(reader_task(Arc::clone(&core), incoming));
        tokio::spawn(writer_task(Arc::clone(&core), out_rx, outgoing));
        Self { core }
    }
}

impl Drop for WebSocketMuxConn {
    fn drop(&mut self) {
        self.core.close("connection handle dropped");
    }
}

impl UnisonConn for WebSocketMuxConn {
    fn accept_bi(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<BiStream, NetworkError>> + Send + '_>> {
        Box::pin(async move {
            loop {
                // 状態を見る前に待機を登録し、 見てから待つまでの間の通知を取りこぼさない。
                let notified = self.core.accept_notify.notified();
                let mut notified = std::pin::pin!(notified);
                notified.as_mut().enable();
                {
                    let mut st = lock(&self.core.state);
                    if let Some((id, recv, stopped)) = st.accept_queue.pop_front() {
                        drop(st);
                        return Ok(self.core.make_pair(id, recv, stopped));
                    }
                    if st.closed {
                        return Err(closed_error());
                    }
                }
                notified.await;
            }
        })
    }

    fn open_bi(&self) -> Pin<Box<dyn Future<Output = Result<BiStream, NetworkError>> + Send + '_>> {
        Box::pin(async move { self.core.open_local() })
    }

    fn send_datagram(&self, data: Bytes) -> Result<(), NetworkError> {
        if data.len() > MAX_DATAGRAM_SIZE {
            return Err(NetworkError::Protocol(format!(
                "datagram of {} bytes exceeds the {MAX_DATAGRAM_SIZE} byte limit",
                data.len()
            )));
        }
        if self.core.is_closed() {
            return Err(closed_error());
        }
        let mut frame = BytesMut::with_capacity(1 + data.len());
        frame.put_u8(TAG_DATAGRAM);
        frame.put_slice(&data);
        let frame = frame.freeze();
        // unreliable: 送信キューが詰まっていれば捨てる (= QUIC の datagram と同じく
        // 輻輳時の取りこぼしを許す)。
        match Arc::clone(&self.core.send_budget).try_acquire_many_owned(frame.len() as u32) {
            Ok(permit) => self.core.enqueue(frame, Some(permit)),
            Err(_) => debug!("dropping datagram: send queue is full"),
        }
        Ok(())
    }

    fn recv_datagram(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Bytes, NetworkError>> + Send + '_>> {
        Box::pin(async move {
            let mut rx = self.core.datagram_rx.lock().await;
            rx.recv().await.ok_or_else(closed_error)
        })
    }

    fn remote_address(&self) -> SocketAddr {
        self.core.remote
    }

    fn close(&self, code: u32, reason: &[u8]) {
        // WebSocket の Close code (u16) と Unison の close code (u32) は空間が違うので
        // wire には載せない (= Sink<Bytes> は Close frame を組めない)。 log にだけ残す。
        self.core.close(&format!(
            "closed locally (code {code}, reason {:?})",
            String::from_utf8_lossy(reason)
        ));
    }
}

/// 受信 task: WebSocket から frame を読み、 stream / datagram へ振り分ける。
async fn reader_task<R, E>(core: Arc<Core>, incoming: R)
where
    R: Stream<Item = Result<Bytes, E>> + Send,
    E: Display,
{
    let mut incoming = std::pin::pin!(incoming);
    let mut closed = core.closed_tx.subscribe();
    let why = loop {
        tokio::select! {
            biased;
            _ = async { let _ = closed.wait_for(|c| *c).await; } => break "closed".to_string(),
            _ = core.drain_stalled.notified() => {
                warn!(remote = %core.remote, "websocket mux peer is not draining control frames");
                break "peer is not draining the connection".to_string();
            }
            item = incoming.next() => match item {
                Some(Ok(frame)) => {
                    if let Err(violation) = core.on_frame(frame) {
                        warn!(remote = %core.remote, "websocket mux protocol violation: {violation}");
                        break format!("protocol violation: {violation}");
                    }
                }
                Some(Err(e)) => break format!("transport error: {e}"),
                None => break "transport ended".to_string(),
            },
        }
    };
    core.close(&why);
}

/// close 済みになってから [`CLOSE_GRACE`] 経っても終わらない送信を打ち切る。
async fn guarded<F, E>(core: &Core, fut: F) -> Result<(), ()>
where
    F: Future<Output = Result<(), E>>,
    E: Display,
{
    let mut closed = core.closed_tx.subscribe();
    tokio::select! {
        r = fut => r.map_err(|e| debug!("websocket mux send failed: {e}")),
        _ = async {
            let _ = closed.wait_for(|c| *c).await;
            tokio::time::sleep(CLOSE_GRACE).await;
        } => Err(()),
    }
}

/// 送信 task: キューの frame を順に WebSocket へ書く (= 溜まっていればまとめて flush)。
async fn writer_task<W>(core: Arc<Core>, mut rx: mpsc::UnboundedReceiver<Outbound>, outgoing: W)
where
    W: Sink<Bytes> + Send,
    W::Error: Display,
{
    /// 1 回の flush までにまとめる frame 数。
    const BATCH: usize = 64;

    let mut sink = std::pin::pin!(outgoing);
    'outer: while let Some(first) = rx.recv().await {
        let mut next = Some(first);
        let mut fed = 0;
        while let Some(out) = next.take() {
            match out {
                Outbound::Frame(frame, permit) => {
                    if guarded(&core, sink.as_mut().feed(frame)).await.is_err() {
                        break 'outer;
                    }
                    if permit.is_none() {
                        core.queued_control.fetch_sub(1, Ordering::AcqRel);
                    }
                    drop(permit);
                }
                Outbound::Close => {
                    let _ = tokio::time::timeout(CLOSE_GRACE, sink.as_mut().close()).await;
                    break 'outer;
                }
            }
            fed += 1;
            if fed < BATCH {
                next = rx.try_recv().ok();
            }
        }
        if guarded(&core, sink.as_mut().flush()).await.is_err() {
            break;
        }
    }
    core.close("writer ended");
}

// ─────────────────────────────────────────
// スタンドアロン server (= tokio-tungstenite)
// ─────────────────────────────────────────

/// `tokio-tungstenite` による WebSocket Mux ingress サーバー。
///
/// [`WebTransportServer`](super::webtransport::WebTransportServer) と並立し、
/// 受け付けた接続を同じ `handle_connection` へ流す。 TLS は持たない (= `ws://`)。
/// ブラウザから使う本番構成では前段 (Caddy 等) で TLS を終端し `wss://` で公開する。
pub struct WebSocketServer {
    server: Arc<ProtocolServer>,
    listener: Option<TcpListener>,
}

impl WebSocketServer {
    /// 新しい WebSocket サーバーを作る。
    pub fn new(server: Arc<ProtocolServer>) -> Self {
        Self {
            server,
            listener: None,
        }
    }

    /// 指定アドレスに bind する。
    pub async fn bind(&mut self, addr: SocketAddr) -> Result<()> {
        let listener = TcpListener::bind(addr)
            .await
            .with_context(|| format!("WebSocket listener の bind に失敗: {addr}"))?;
        info!("WebSocket mux server bound to {}", addr);
        self.listener = Some(listener);
        Ok(())
    }

    /// bind 済みのローカルアドレスを取得する。
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.listener.as_ref().and_then(|l| l.local_addr().ok())
    }

    /// 接続の待ち受けを開始する (= 終了しない)。
    ///
    /// 停止したい場合は [`start_with_shutdown`](Self::start_with_shutdown)。
    pub async fn start(&self) -> Result<()> {
        let (_never, rx) = tokio::sync::oneshot::channel();
        self.start_with_shutdown(rx).await
    }

    /// shutdown シグナルを受け付けながら待ち受ける。
    ///
    /// シグナルを受けたら新規 accept をやめ、 確立済みの接続も全て閉じてから返る。
    pub async fn start_with_shutdown(
        &self,
        mut shutdown_rx: tokio::sync::oneshot::Receiver<()>,
    ) -> Result<()> {
        let listener = self
            .listener
            .as_ref()
            .context("WebSocket server not bound")?;
        info!("WebSocket mux server listening");

        let (stop_tx, stop_rx) = watch::channel(false);
        let mut connections = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                accepted = listener.accept() => match accepted {
                    Ok((tcp, remote)) => {
                        let server = Arc::clone(&self.server);
                        let stop = stop_rx.clone();
                        connections.spawn(async move {
                            if let Err(e) = serve_tcp(tcp, remote, server, stop).await {
                                debug!(%remote, "WebSocket connection ended with error: {e:#}");
                            }
                        });
                    }
                    Err(e) => {
                        // fd 枯渇等の一過性エラーで listener を落とさない。
                        warn!("WebSocket accept failed: {e}");
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                },
                Some(_) = connections.join_next(), if !connections.is_empty() => {}
                _ = &mut shutdown_rx => {
                    info!("Shutdown signal received, stopping WebSocket mux server");
                    break;
                }
            }
        }

        stop_tx.send_replace(true);
        let drained = tokio::time::timeout(CLOSE_GRACE * 2, async {
            while connections.join_next().await.is_some() {}
        })
        .await;
        if drained.is_err() {
            connections.abort_all();
        }
        Ok(())
    }
}

/// handshake で [`WEBSOCKET_SUBPROTOCOL`] を合意する。 提示が無ければ 400。
#[allow(clippy::result_large_err)] // tungstenite の Callback が要求する型
fn negotiate_subprotocol(req: &Request, mut resp: Response) -> Result<Response, ErrorResponse> {
    let offered = req
        .headers()
        .get_all(header::SEC_WEBSOCKET_PROTOCOL)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|p| p.trim() == WEBSOCKET_SUBPROTOCOL);
    if offered {
        resp.headers_mut().insert(
            header::SEC_WEBSOCKET_PROTOCOL,
            HeaderValue::from_static(WEBSOCKET_SUBPROTOCOL),
        );
        Ok(resp)
    } else {
        let mut err = ErrorResponse::new(Some(format!(
            "WebSocket subprotocol \"{WEBSOCKET_SUBPROTOCOL}\" is required"
        )));
        *err.status_mut() = StatusCode::BAD_REQUEST;
        Err(err)
    }
}

/// 受信 Binary メッセージだけを frame として通し、 Text はエラーで終端する。
fn split_tungstenite<S>(
    ws: WebSocketStream<S>,
) -> (
    impl Stream<Item = Result<Bytes, io::Error>> + Send + 'static,
    impl Sink<Bytes, Error = WsError> + Send + 'static,
)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (sink, stream) = ws.split();
    let incoming = stream.filter_map(|msg| {
        future::ready(match msg {
            Ok(Message::Binary(b)) => Some(Ok(b)),
            // Ping への Pong は tungstenite が返す。 Close の後は stream が終わる。
            Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_) | Message::Close(_)) => None,
            Ok(Message::Text(_)) => Some(Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "text messages are not part of the unison mux protocol",
            ))),
            Err(e) => Some(Err(io::Error::other(e))),
        })
    });
    let outgoing = sink.with(|b: Bytes| future::ready(Ok::<_, WsError>(Message::Binary(b))));
    (incoming, outgoing)
}

/// 1 本の TCP 接続で WebSocket handshake を行い、 Mux 接続として捌く。
async fn serve_tcp(
    tcp: TcpStream,
    remote: SocketAddr,
    server: Arc<ProtocolServer>,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    let _ = tcp.set_nodelay(true);
    // 半開き TCP (= NAT の消失 / 端末の離脱で FIN が来ない) を放置しない。
    let keepalive = socket2::TcpKeepalive::new().with_time(TCP_KEEPALIVE_IDLE);
    // probe 間隔を設定できない OS (= OpenBSD 等) では OS 既定の間隔に任せる
    // (= socket2 の `with_interval` と同じ cfg)。
    #[cfg(any(
        target_os = "android",
        target_os = "dragonfly",
        target_os = "freebsd",
        target_os = "fuchsia",
        target_os = "illumos",
        target_os = "ios",
        target_os = "linux",
        target_os = "macos",
        target_os = "netbsd",
        target_os = "windows",
    ))]
    let keepalive = keepalive.with_interval(TCP_KEEPALIVE_INTERVAL);
    if let Err(e) = socket2::SockRef::from(&tcp).set_tcp_keepalive(&keepalive) {
        debug!(%remote, "failed to enable TCP keepalive: {e}");
    }
    let config = WebSocketConfig::default()
        .max_message_size(Some(MAX_MUX_FRAME_SIZE))
        .max_frame_size(Some(MAX_MUX_FRAME_SIZE));
    let ws = tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        tokio_tungstenite::accept_hdr_async_with_config(tcp, negotiate_subprotocol, Some(config)),
    )
    .await
    .context("WebSocket handshake timed out")?
    .context("WebSocket handshake failed")?;
    info!("New WebSocket mux connection from {}", remote);

    let (incoming, outgoing) = split_tungstenite(ws);
    let conn: Arc<dyn UnisonConn> = Arc::new(WebSocketMuxConn::new(
        incoming,
        outgoing,
        remote,
        MuxRole::Server,
    ));
    let serve = server.serve_connection(Arc::clone(&conn));
    tokio::pin!(serve);
    tokio::select! {
        result = &mut serve => result?,
        _ = async { let _ = stop.wait_for(|s| *s).await; } => {
            conn.close(0, b"server shutdown");
            (&mut serve).await?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;

    fn request(protocols: Option<&str>) -> Request {
        let mut req = "ws://localhost/unison".into_client_request().unwrap();
        if let Some(p) = protocols {
            req.headers_mut().insert(
                header::SEC_WEBSOCKET_PROTOCOL,
                HeaderValue::from_str(p).unwrap(),
            );
        }
        req
    }

    #[test]
    fn subprotocol_is_selected_when_offered_among_others() {
        let resp = negotiate_subprotocol(&request(Some("chat, unison-mux.v1")), Response::new(()))
            .expect("提示されていれば合意できる");
        assert_eq!(
            resp.headers().get(header::SEC_WEBSOCKET_PROTOCOL).unwrap(),
            WEBSOCKET_SUBPROTOCOL
        );
    }

    #[test]
    fn missing_subprotocol_is_rejected_with_400() {
        let err = negotiate_subprotocol(&request(None), Response::new(()))
            .expect_err("subprotocol 無しは拒否");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);

        let err = negotiate_subprotocol(&request(Some("unison-mux.v2")), Response::new(()))
            .expect_err("別の版は拒否");
        assert_eq!(err.status(), StatusCode::BAD_REQUEST);
    }

    #[test]
    fn stream_id_parity_follows_rfc9000() {
        assert_eq!(MuxRole::Client.first_local_id(), 0);
        assert_eq!(MuxRole::Server.first_local_id(), 1);
        assert!(MuxRole::Server.is_peer_id(0));
        assert!(!MuxRole::Server.is_peer_id(1));
        assert!(MuxRole::Client.is_peer_id(1));
        assert!(!MuxRole::Client.is_peer_id(2));
    }
}
