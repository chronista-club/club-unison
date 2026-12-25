# design/websocket-mux.md — WebSocket Mux トランスポート

**最終更新**: 2026-12-14
**ステータス**: 実装済み (Rust `network/websocket.rs` / TS `transport/websocket_*.ts`)

---

## 1. 背景

ブラウザから Unison へ届く第一の経路は WebTransport (= QUIC + HTTP/3、
[`webtransport.rs`](../crates/unison-protocol/src/network/webtransport.rs))。 ただし
次の環境では QUIC が使えない:

- **WebTransport を持たないブラウザ** — iOS Safari 等
- **UDP を遮断する network** — 公衆 / 企業 Wi-Fi。 QUIC handshake は失敗せず黙って待たされる

その環境でも **Unison プロトコル 1 本で** 双方向通信できるよう、 TCP 上の
WebSocket 1 本に QUIC と同じ「双方向 stream + datagram」を多重化する。 Unison の
上位層 (typed frame / `__identity` / `__channel:` routing / `unison.auth` /
datagram channel) は **一切変えない**。 transport だけを差し替える。

```mermaid
graph LR
    QC[raw QUIC] --> HC
    WT[WebTransport] --> HC
    WS[WebSocket Mux] --> HC
    HC["handle_connection<br/>(Arc&lt;dyn UnisonConn&gt;)"] --> H[register_channel handlers]
```

## 2. wire 仕様

WebSocket の **Binary メッセージ 1 件 = Mux frame 1 件**。 先頭 1 byte が tag。

| tag | 名前 | 形 | 意味 |
|-----|------|----|------|
| `0x01` | `STREAM_OPEN` | `[0x01, id: u32 BE]` (5 byte) | 双方向 stream を開く |
| `0x02` | `STREAM_DATA` | `[0x02, id: u32 BE, ...payload]` | stream へのデータ。 空 payload は no-op |
| `0x03` | `STREAM_FIN` | `[0x03, id: u32 BE]` (5 byte) | 送信側の正常 EOF (= half-close) |
| `0x04` | `STREAM_STOP` | `[0x04, id: u32 BE]` (5 byte) | 受信側が読むのをやめた (= QUIC の `STOP_SENDING`) |
| `0x05` | `DATAGRAM` | `[0x05, ...payload]` | datagram (= 信頼性なし) |

- WebSocket handshake の subprotocol は **`unison-mux.v1`**
  (`Sec-WebSocket-Protocol`)。 raw QUIC の ALPN (`unison`) と同じ役割で wire の版を名指す。
  スタンドアロン server は提示の無い client を **400** で拒否する。
- Text メッセージは仕様外 (= 受け取ったら接続を閉じる)。 Ping / Pong / Close は
  WebSocket 層の責務で Mux は関与しない。

### 2.1 stream id

RFC 9000 の偶奇に倣う。

| 開く側 | id |
|--------|----|
| client | 偶数 `0, 2, 4, …` |
| server | 奇数 `1, 3, 5, …` |

接続直後に server が開く `__identity` stream (= `1`) と、 client が開く
`unison.auth` / アプリ channel (= `0, 2, …`) が交渉なしに衝突しない。

- 各側の開設 id は **単調増加**。 実装は `STREAM_OPEN` を id の昇順に送る
  (= Rust は stream 表の lock 内で積む)。
- `STREAM_OPEN` を省略した暗黙開設は認めない (= QUIC と違い明示 OPEN 必須)。

### 2.2 stream の終わり方

1 本の stream は「自分の送信」と「相手からの受信」の 2 方向で独立に終わる。

| 出来事 | 送る frame | 自分の状態 | 相手の状態 |
|--------|-----------|-----------|-----------|
| `finish()` / `writable.close()` | `STREAM_FIN` | 送信終了 | read が EOF |
| 送信側を finish せず drop | `STREAM_FIN` | 送信終了 | read が EOF (= quinn の暗黙 finish と同じ) |
| `stop()` / `readable.cancel()` / EOF 前に受信側を drop | `STREAM_STOP` | 受信終了 (未読は破棄) | 以後の write が失敗 (`BrokenPipe`) |
| 受信バッファ超過 (§3) | `STREAM_STOP` | read がエラー | 以後の write が失敗 |
| 同時開設上限を超えた `STREAM_OPEN` を拒否 (§3) | `STREAM_STOP` + `STREAM_FIN` | (表に載せない) | write が失敗、 read が EOF |

`STREAM_FIN` を受け取る前に `stop()` / `close()` で受信をやめた場合、 その後の read は
Rust・TS とも EOF ではなくエラーを返す (= 未読を破棄したことを EOF と区別できる)。
`STREAM_FIN` を受け取った後に止めた場合は、 Rust は未読を破棄してエラー、 TS は
既に終端済みの readable に残った未読をそのまま読み切れる (= どちらも peer へは何も送らない)。

両方向とも終わった stream は表から消える。 その後に届いた frame (= 遅着) は捨てる。

### 2.3 protocol violation

次の frame を受けたら **接続ごと閉じる** (= 全ての accept / read / datagram 待ちがエラーで解ける)。

- 空 frame / 上限 (`MAX_MUX_FRAME_SIZE`) を超える frame
- 未知の tag / header 欠け / `OPEN`・`FIN`・`STOP` に余分な byte
- 反対偶奇の id での `STREAM_OPEN` (= 相手の番号空間を名乗る)
- 単調増加しない id での `STREAM_OPEN` (= 再利用 / 逆順)
- 一度も開かれていない id への `DATA` / `FIN` / `STOP`

TS client は close code **4002** で閉じる (= browser の `WebSocket.close()` は
1000 と 3000–4999 しか送れないため、 1002 ではなく application 帯を使う)。

## 3. 上限と backpressure

WebSocket (= TCP 1 本) には stream 単位の flow control が無い。 方針は
「**詰まった 1 本は切り離す、 接続全体は上限で守る**」。

| 定数 | 値 | 超えたら |
|------|----|---------|
| `MAX_MUX_FRAME_SIZE` | 1 MiB | protocol violation |
| 送信 chunk (`MAX_DATA_CHUNK`) | 64 KiB | 大きな write はこの単位に分割 (= 他 stream の frame が間に入る) |
| `MAX_DATAGRAM_SIZE` | 64 KiB | 送信は `Err`、 受信は破棄 |
| `MAX_CONCURRENT_PEER_STREAMS` | 128 | その `STREAM_OPEN` に `STREAM_STOP` + `STREAM_FIN` を返して拒否 (= 相手の write は失敗・read は EOF、 接続は保つ)。 Unison raw QUIC の `max_concurrent_bidi_streams` と同値 |
| `STREAM_RECV_BUFFER_LIMIT` | 16 MiB / stream | その stream だけ reset (= read がエラー、 相手へ `STREAM_STOP`) |
| `RECV_CHUNK_OVERHEAD` | 256 byte / chunk | 未読の計上に chunk ごとに上乗せ (= 1 byte の DATA の洪水で、 chunk の管理領域ぶん実メモリが計上を何十倍も超えないように)。 stream 上限・接続上限の両方に効く |
| `CONNECTION_RECV_BUFFER_LIMIT` (接続全体の未読受信、 Rust・TS) | 64 MiB | 接続を閉じる (= stream 上限だけでは 128 本 × 16 MiB (2 GiB) まで溜められるため) |
| 送信キュー (Rust) | 1 MiB | write が待つ (= backpressure)。 datagram は捨てる |
| 未送出の制御 frame (Rust、 `OPEN` / `FIN` / `STOP`) | 65536 件 | 接続を閉じる (= peer が受信を止めたまま `OPEN` → `FIN` を繰り返す攻撃で応答が溜まり続けない) |
| `bufferedAmount` (TS) | 1 MiB | write が待つ / datagram は捨てる |

受信した DATA / datagram は **自前の確保領域へ copy してから** 未読に積む (Rust)。
tungstenite の Binary メッセージは受信バッファからの切り出しで、 そのまま積むと
1 byte の chunk が直前の大きな frame (最大 1 MiB) の確保領域を生かし続け、
計上 (= 長さ + `RECV_CHUNK_OVERHEAD`) を大きく超えるメモリを pin できてしまうため。
TS はメッセージごとに独立した `ArrayBuffer` を受け取るので copy は不要。

読まない stream を blocking で待つ (= TCP の backpressure をそのまま掛ける) 案は
採らなかった。 1 本の handler が読まないだけで同じ接続の全 stream が止まり、
stream 間で待ち合う handler があると deadlock する。 reset は「その stream の
エラー」として表に出るので、 原因が追える。

## 4. Rust 側

### 4.1 2 段構成

```
WebSocketMuxConn::new(incoming, outgoing, remote, MuxRole)   ← HTTP フレームワーク非依存
        │  Arc<dyn UnisonConn>
        ▼
ProtocolServer::serve_connection(conn)                       ← 任意の UnisonConn を捌く
```

- **`WebSocketMuxConn`** — 受信 Binary メッセージの `Stream<Item = Result<Bytes, E>>` と
  送信用 `Sink<Bytes>` から作る。 Ping / Pong / Text の扱いは呼び出し側が決める。
  受信 / 送信の task を 1 本ずつ spawn する (= Tokio runtime 必須)。 handle の drop で閉じる。
- **`ProtocolServer::serve_connection`** — raw QUIC / WebTransport ingress が内部で
  行っているのと同じ処理 (= identity → routing → datagram handler) を任意の
  `UnisonConn` に行う。
- **`WebSocketServer`** — `tokio-tungstenite` のスタンドアロン ingress。
  `WebTransportServer` と対称な `bind` / `local_addr` / `start` / `start_with_shutdown`。
  TLS は持たない (= `ws://`)。 shutdown で確立済みの接続も閉じる。 handshake は 10 秒で打ち切る。
  受け付けた TCP には keepalive (無通信 30s 後から 10s 間隔) を張り、 NAT の消失や
  端末の離脱で FIN が来ない半開き接続を約 1 分で切る (= WebTransport / raw QUIC の
  keepalive 10s・idle 60s と同じ桁)。

### 4.2 axum への相乗り

下流 (`chronista-hub-server`) は axum 0.8 の HTTP ルーター (TCP 443、 Caddy 配下) に
`GET /unison` の upgrade を相乗りさせる。 club-unison は axum に依存しない。

```rust
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use futures_util::{SinkExt, StreamExt};
use unison::network::websocket::{MuxRole, WEBSOCKET_SUBPROTOCOL, WebSocketMuxConn};

async fn unison_ws(
    ws: WebSocketUpgrade,
    ConnectInfo(remote): ConnectInfo<SocketAddr>,
    State(server): State<Arc<ProtocolServer>>,
) -> Response {
    ws.protocols([WEBSOCKET_SUBPROTOCOL]).on_upgrade(move |socket: WebSocket| async move {
        let (tx, rx) = socket.split();
        let incoming = rx.filter_map(|m| async move {
            match m {
                Ok(Message::Binary(b)) => Some(Ok(b)),
                Ok(Message::Text(_)) => Some(Err("text frame")), // 仕様外 → 接続終了
                Ok(_) => None,                                    // Ping / Pong / Close
                Err(_) => Some(Err("transport error")),
            }
        });
        let outgoing = tx.with(|b: Bytes| async move { Ok::<_, axum::Error>(Message::Binary(b)) });
        let conn = WebSocketMuxConn::new(incoming, outgoing, remote, MuxRole::Server);
        let _ = server.serve_connection(Arc::new(conn)).await;
    })
}
```

注意:

- axum の `protocols(...)` は **提示があれば選ぶだけ** で、 無い client も upgrade する。
  厳密にしたいなら `ws.selected_protocol()` を見て弾く。
- axum の `Message::Binary` は `Bytes` を持つので copy は発生しない。
- 受信 frame 上限は `WebSocketUpgrade::max_message_size(MAX_MUX_FRAME_SIZE)` で
  WebSocket 層でも揃えておくと、 巨大メッセージを読み切る前に弾ける。
- **生存確認は呼び出し側の必須事項**。 `WebSocketMuxConn` 自身は ping を打たない。
  axum 側で TCP keepalive / 定期 Ping / idle timeout のどれかを入れないと、 半開きの
  接続 (= 接続台帳・broadcast 配信先・task) が残り続ける。

### 4.3 close

`UnisonConn::close(code, reason)` の code / reason は wire に載せない
(= `Sink<Bytes>` は Close frame を組めず、 Unison の u32 code と WebSocket の
u16 code は空間も違う)。 送信キューを吐いてから `Sink::close` (= WebSocket Close)
を呼ぶ。 相手が読まずに詰まっていても 2 秒で打ち切る。

## 5. TypeScript 側

### 5.1 transport

`WebSocketConnection` が `Connection` を実装する (= `WebTransportConnection` と同じ面)。
channel / dispatcher 層は transport の違いを知らない。

- `globalThis.WebSocket` (browser / Node。 package の engines は Node 26+、 global WebSocket 自体は Node 22 から) を `binaryType = "arraybuffer"` で使う。
- `BidiStream.close()` は readable / writable が lock 中でも stream を直接終わらせる
  (= `FIN` + EOF 前なら `STOP`)。 channel が reader を握ったまま close しても畳める。
- 送信の backpressure は `bufferedAmount` を見て待つ (= WebSocket API に drain event が無いので polling)。
- 受信データは `ReadableStream` の内部キューに溜めず (= highWaterMark 0)、 自前の未読列に
  持って reader が読みに来た分だけ渡す (= pull)。 未読 byte 数が正確に分かるので、
  stream 上限・接続上限の判定と、 読んだ分の予算の返却が byte 単位で合う。

### 5.2 transport の選び方 (`connect()`)

```mermaid
flowchart TD
    A[connect opts] --> T{opts.transport?}
    T -- あり --> X[それを使う / フォールバックしない]
    T -- なし --> S{url の scheme}
    S -- ws / wss --> W[WebSocket Mux で直接]
    S -- https --> F{fallbackWebsocketUrl?}
    F -- なし --> WT[WebTransport のみ]
    F -- あり --> E{WebTransport がある?}
    E -- ない --> W2[WebSocket Mux で fallbackWebsocketUrl へ]
    E -- ある --> R[WebTransport を webTransportTimeoutMs まで試す]
    R -- 確立 --> OK[WebTransport]
    R -- 失敗 / timeout --> W2
    R -- caller の abort --> AB[そのまま reject]
```

- `webTransportTimeoutMs` の既定は **3000 ms**。 UDP 遮断下の QUIC は失敗せずに
  browser の handshake timeout (= 数十秒) まで待たされるため、 上限を切る。
- フォールバックするのは **transport の確立まで**。 確立後の `unison.auth` 拒否
  (= `ok=false`) は設定 / 権限の誤りなのでフォールバックせず throw する。
- 両方失敗したら `TransportFallbackError` (`webTransportError` / `webSocketError` の両方を保持)。

### 5.3 trust

- 平文 `ws://` は **loopback 限定** (= `unison.auth` の credential を平文で流さない。
  cert pinning を loopback に限る trust gate と同じ方針)。 本番は `wss://`。
- `trust: { certHash }` (= WebTransport の `serverCertificateHashes`) に相当する機能は
  browser の WebSocket API に無い。 `wss://` は常に system CA で検証される。

## 6. 既知の制約

- **TCP の HoL blocking**: 1 本の TCP 上なので、 パケットロス時は全 stream が
  同時に待つ。 stream 間の隔離は「frame の interleave」と「詰まった stream の reset」まで。
  この経路は「QUIC が使えない環境で動くこと」を優先した fallback。
- **keepalive**: Mux 自体は ping を打たない。 スタンドアロン `WebSocketServer` は
  TCP keepalive で半開きを切る。 `WebSocketMuxConn` を直接使う場合は呼び出し側の
  責務 (§4.2)。 proxy の idle timeout より短い間隔で何かが流れる必要があるなら、
  WebSocket 層の Ping を足すこと。
- **0-RTT / connection migration** は無い (= 再接続は caller 責務、 QUIC と同じ)。

## 7. テスト

| 層 | ファイル | 見るもの |
|----|---------|---------|
| Small (Rust) | `crates/unison-protocol/tests/test_small_websocket_mux.rs` | wire の byte 列、 偶奇、 chunk 境界、 half-close、 並行 stream、 datagram、 異常系、 上限、 `serve_connection` 結合 |
| Medium (Rust) | `crates/unison-protocol/tests/test_medium_websocket_loopback.rs` | 実 TCP の `WebSocketServer`: subprotocol 必須、 identity / 並行 channel / datagram / shutdown |
| Small (TS) | `clients/typescript/tests/transport/websocket_{mux,transport}.test.ts` | codec、 fake WebSocket での stream / datagram / lifecycle / 異常系 |
| Small (TS) | `clients/typescript/tests/integration/transport_fallback.test.ts` | transport 選択、 自動フォールバック、 timeout、 abort、 認証拒否は非フォールバック |
| Large (TS ⇄ Rust) | `clients/typescript/tests/integration/websocket_e2e.test.ts` | 実 `websocket_echo_server` example ⇄ SDK `connect()`: identity / auth / 並行 RPC / push / datagram / fallback / 切断 |
