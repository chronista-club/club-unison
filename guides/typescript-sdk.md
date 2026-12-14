# TypeScript SDK — API リファレンス

`@chronista-club/unison-client` の公開 API リファレンス。KDL スキーマから
typed クライアントを得るまでの流れと、各 API の使い方を例で示す。

実装の設計契約は [`design/typescript-client-api.md`](../design/typescript-client-api.md)、
end-to-end の動かし方は [`quickstart.md`](quickstart.md) を参照。

---

## 1. KDL スキーマ → codegen → typed クライアント

Unison は **KDL スキーマが型の SSOT**。スキーマから言語別のコードを生成する。

```text
KDL schema  ──codegen──▶  TS types + ChannelMeta const  ──SDK──▶  typed client
```

### codegen

コード生成は `club-kdl-codegen` crate（crates.io 公開）が担う。CLI で TS 型を生成:

```bash
cargo install club-kdl-codegen
club-kdl-codegen schemas/protocol.kdl --target typescript > generated/protocol.ts
```

生成物は channel ごとに次を吐く:

- event / request payload の `interface`
- 型を運ぶ `<Channel>ChannelEventTypes` / `<Channel>ChannelRequestTypes`
- `as const` の `ChannelMeta`（後述の `__types` phantom carrier 込み）

> codegen（0.17.0 で確認）は stream channel / datagram channel の両方の `ChannelMeta` を
> 生成する（datagram は `backend: "datagram"` と `channelId` 込み）。proto descriptor の
> 自動生成は未対応。手書きの範は [example](../clients/typescript/examples/vp-dashboard.ts) に
> 教材として残っている。

### ChannelMeta を手書きする

codegen を使わず手で書くこともできる。`as const satisfies ChannelMeta` で
型チェックする:

```typescript
import type { ChannelMeta } from "@chronista-club/unison-client";

const EchoMeta = {
  name: "echo",
  backend: "stream",
  from: "client",
  lifetime: "persistent",
  events: [],
  requests: {
    Echo: { request: "EchoReq", response: "EchoResp" },
  },
} as const satisfies ChannelMeta;
```

event payload / request payload を typed にするには `__types` phantom carrier
を付ける（runtime 値は `undefined`、型のみ運ぶ）:

```typescript
interface EchoReq { text: string }
interface EchoResp { text: string }

const EchoMeta = {
  name: "echo", backend: "stream", from: "client", lifetime: "persistent",
  events: [],
  requests: { Echo: { request: "EchoReq", response: "EchoResp" } },
  __types: undefined as unknown as {
    events: Record<string, never>;
    requests: { Echo: { request: EchoReq; response: EchoResp } };
  },
} as const satisfies ChannelMeta;
```

`__types` を持たない素の `ChannelMeta` は payload が `ChannelPayload`
（`Record<string, unknown>`）に degrade する。

---

## 2. `connect()` — 接続を確立する

`connect()` がクライアント側の primary entry。`UnisonClient` を返す。

```typescript
import { connect } from "@chronista-club/unison-client";

const client = await connect({
  url: "https://host:port",       // https:// → WebTransport
  trust: "system",                // または { certHash: "<64 hex>" }
  awaitIdentity: true,            // default、identity handshake を待つ
});
```

### transport の選び方 — WebTransport と WebSocket Mux

`url` の scheme で transport が決まる。

| `url` | transport |
|---|---|
| `https://` | WebTransport (= QUIC + HTTP/3) |
| `ws://` / `wss://` | WebSocket Mux (= TCP 上の WebSocket 1 本に stream + datagram を多重化) |

iOS Safari のように WebTransport を持たないブラウザや、 UDP を遮断する Wi-Fi
でも動かしたい場合は `fallbackWebsocketUrl` を渡す:

```typescript
const client = await connect({
  url: "https://hub.example.com:4433",            // まず WebTransport
  fallbackWebsocketUrl: "wss://hub.example.com/unison", // だめなら WebSocket Mux
  credential,                                      // どちらの経路でも同じく認証
});
```

次のどれかで WebSocket Mux へ自動で落ちる:

- 実行環境に `WebTransport` が無い
- WebTransport の確立に失敗した
- `webTransportTimeoutMs`（既定 3000ms）内に確立しなかった（= UDP 遮断で QUIC handshake が返らない）

確立した **後** の失敗はフォールバックしない。 たとえば `credential` が拒否された
（`unison.auth` が `ok=false`）ら、 WebSocket を試さずにそのまま throw する
（= 経路の問題ではなく設定 / 権限の問題なので）。 両方の経路が失敗したら
`TransportFallbackError`（`webTransportError` / `webSocketError` を保持）が投げられる。

WebSocket Mux を直接使うなら `url` に `ws://` / `wss://` を渡すだけでよい:

```typescript
const client = await connect({ url: "wss://hub.example.com/unison" });
```

注意:

- 平文 `ws://` は **loopback 限定**（`localhost` / `127.0.0.1` / `[::1]`）。
  credential を平文でネットワークに流さないため。 本番は `wss://`。
- `trust: { certHash }` は WebSocket には効かない（ブラウザの WebSocket API に
  cert pinning が無い）。 `wss://` は常にシステム CA で検証される。
- server 側は `WebSocketServer`（スタンドアロン）か、 axum 等へ相乗りした
  `WebSocketMuxConn` + `ProtocolServer::serve_connection` で受ける
  （[`design/websocket-mux.md`](../design/websocket-mux.md) §4）。

### `UnisonConnectOptions`

| フィールド | 型 | default | 説明 |
|---|---|---|---|
| `url` | `string` | — | 接続先 URL（`https://` → WebTransport、`ws://` / `wss://` → WebSocket Mux） |
| `trust` | `TrustMode` | `"system"` | TLS trust policy |
| `signal` | `AbortSignal` | — | 接続の kill-switch |
| `transport` | `Transport` | `url` の scheme で選ぶ | 通常は省略。指定するとフォールバックしない。test で mock を注入 |
| `fallbackWebsocketUrl` | `string` | — | `https://` で WebTransport が使えないときの WebSocket Mux 接続先（`ws://` / `wss://`） |
| `webTransportTimeoutMs` | `number` | `3000` | `fallbackWebsocketUrl` 指定時、WebTransport の確立を待つ上限 |
| `codec` | `Codec` | `JsonCodec` | 全 channel 共有 payload codec |
| `awaitIdentity` | `boolean` | `true` | identity handshake を待つか |
| `identityTimeoutMs` | `number` | `5000` | identity handshake の timeout |
| `credential` | `Uint8Array` | — | 接続直後に `unison.auth` で提示する credential。拒否されたら `connect()` が throw する |

### `TrustMode`

```typescript
type TrustMode =
  | "system"               // システム CA store による標準検証
  | { certHash: string };  // 自己署名証明書を SHA-256 で pin（hex 文字列）
```

cert pinning は **loopback host 限定**（`localhost` / `127.0.0.1` / `[::1]`）。
非 loopback への pinning は例外を投げる。 WebSocket Mux には効かない（上記）。

---

## 3. `UnisonClient`

`connect()` が返す facade。1 connection を束ね、配下に channel を開設する。

```typescript
interface UnisonClient {
  serverIdentity(): ServerIdentity | undefined;
  events(): AsyncIterable<ConnectionEvent>;
  openChannel<M>(meta: M, openTimeoutMs?: number): Promise<UnisonChannel<M>>;
  openDatagramChannel<M>(meta: M): DatagramChannel<M>;
  authenticate(credential: Uint8Array): Promise<void>;
  disconnect(reason?: string): Promise<void>;
}
```

### `serverIdentity()`

connect 時の identity handshake で受信したサーバ自己紹介。`awaitIdentity: false`
や handshake が来なかった場合は `undefined`:

```typescript
const id = client.serverIdentity();
if (id !== undefined) console.log(`${id.name} v${id.version}`);
```

### `events()` — connection lifecycle

```typescript
for await (const ev of client.events()) {
  if (ev.type === "connected") console.log(`connected: ${ev.remoteAddr}`);
  else if (ev.type === "disconnected") console.warn(`down: ${ev.reason}`);
  else if (ev.type === "error") console.error(ev.error);
}
```

**library は auto-reconnect しない**。`disconnected` を見て caller が自前の
ポリシーで `connect()` を再呼び出しする責務を持つ。

### `openChannel()` / `openDatagramChannel()`

`openChannel()` は bidi stream を 1 本開き、**open handshake**（`open` frame →
server `open_ack`）でサーバが accept したことを確認してから resolve する。
サーバにその channel が無ければ即座に reject（nack）、`openTimeoutMs`（既定 5000ms）
内に応答が無ければ reject + stream tear down。

`openDatagramChannel()` は同期。共有 datagram path 上の virtual channel を返す。

### `authenticate()` — connection-level auth

`unison.auth` channel を開いて credential を 1 回提示し、サーバの verifier の結果を待つ。
拒否されたら throw する。**他の channel を開く前に呼ぶ**。`connect({ credential })` を
指定すると内部でこれを呼ぶ。サーバが `enable_auth` していなければ `unison.auth` が無いので
open が reject される。

```typescript
await client.authenticate(new TextEncoder().encode("my-token"));
```

---

## 4. `UnisonChannel` — stream channel

```typescript
interface UnisonChannel<M> {
  request<N>(name: N, payload): Promise<ResponseType<M, N>>;
  events(): AsyncIterableIterator<EventType<M>>;
  sendEvent<N>(name: N, payload): Promise<void>;
  close(): Promise<void>;
}
```

### request/response

```typescript
const echo = await client.openChannel(EchoMeta);
const reply = await echo.request("Echo", { text: "hi" });
// reply は EchoResp 型に narrow（__types 経由）
```

### event subscribe

```typescript
for await (const ev of echo.events()) {
  // ev は EchoMeta の event payload union 型
  // break しても channel は開いたまま。使い終わったら await echo.close() を呼ぶ
}
```

### event 送信（client → server）

`from` が `"client"` / `"either"` の channel で使える:

```typescript
await chan.sendEvent("SomeEvent", { ... });
```

---

## 5. `DatagramChannel` — datagram channel

unordered + unreliable な broadcast event 用。`request` は持たない。

```typescript
interface DatagramChannel<M> {
  readonly channelId: M["channelId"];
  events(): AsyncIterableIterator<EventType<M>>;
  sendEvent<N>(name: N, payload): Promise<void>;
  close(): Promise<void>;
}
```

```typescript
const metricChan = client.openDatagramChannel(MetricChannelMeta);
for await (const update of metricChan.events()) {
  dashboardStore.set(update.name, update.value);
}
```

datagram の wire レイアウトは `[varint channel_id][codec-encoded payload]`。
1 datagram = 1 event、chunking 不可。大きさの上限に注意:

- client からの `sendEvent` は、WebTransport の `maxDatagramSize` を超えると例外を投げる
- server からの broadcast で上限を超えたものは client に届かない（server 側で送信失敗になり、log だけ残る）

JSON codec の `Vec<u8>` encode は wire size が膨らみやすく、effective
payload limit は概ね 200-300 B。

---

## 6. Codec

```typescript
interface Codec<T> {
  readonly format: CodecFormat;   // "json" | "proto"
  encode(value: T): Uint8Array;
  decode(bytes: Uint8Array): T;
}
```

| codec | クラス | 説明 |
|---|---|---|
| JSON | `JsonCodec` | default。構造的に任意の値を扱える。`JsonCodec.shared` で共有 instance |
| protobuf | `ProtoCodec` | buf protobuf（`@bufbuild/protobuf`）。descriptor 駆動 |

codec は connection-level で一律指定する（`connect({ codec })`）。
per-channel override は v1.x deferred。

```typescript
import { connect, JsonCodec, type ChannelPayload } from "@chronista-club/unison-client";
const client = await connect({ url: "...", codec: new JsonCodec<ChannelPayload>() });
```

`codec` を省略すれば既定の `JsonCodec` が使われる。`JsonCodec.shared` は
`JsonCodec<unknown>` なので、そのまま `codec` に渡すと型エラー（TS2322）になる。

> `ProtoCodec` は利用可能だが、KDL → proto descriptor の自動 codegen は
> 現時点では未対応。proto を使うには descriptor を別途用意する必要がある。

---

## 7. `ErrorCategory` — エラー分類

boundary error を programmatic に判定するための分類。Rust 側
`unison::ErrorCategory`（snake_case シリアライズ）と一致する 4 値:

```typescript
type ErrorCategory = "transport" | "protocol" | "application" | "resource";
```

| 値 | 層 |
|---|---|
| `transport` | QUIC / TLS / DNS / WebSocket |
| `protocol` | 不正パケット / スキーマ不整合 / channel 状態 |
| `application` | caller / handler が返したエラー |
| `resource` | quota / rate-limit / timeout |

全値は `ERROR_CATEGORIES` で取得できる。

---

## 8. wire-format ユーティリティ（低レベル）

SDK は Rust サーバと互換な wire format の encode/decode 関数も公開している
（`encodePacket` / `decodePacket` / `encodeProtocolMessage` /
`decodeProtocolMessage` / frame 系）。これらは通常 caller が直接触る必要は
なく、`UnisonChannel` / `DatagramChannel` が内部で使う。独自トランスポートを
書く / wire を検証する等の高度な用途向け。

---

## 9. 公開シンボル一覧

`@chronista-club/unison-client` から export される主要シンボル:

| カテゴリ | シンボル |
|---|---|
| Top-level | `connect`, `UnisonClient`, `UnisonConnectOptions`, `DEFAULT_WEBTRANSPORT_TIMEOUT_MS`, `VERSION` |
| Channel 型 | `ChannelMeta`, `DatagramChannelMeta`, `UnisonChannel`, `DatagramChannel`, `EventType`, `RequestType`, `ResponseType`, `ChannelPayload` |
| Transport | `Transport`, `Connection`, `ConnectOptions`, `ConnectionEvent`, `TrustMode`, `BidiStream`, `WebTransportClient`, `WebSocketTransport`, `WebSocketConnection`, `connectWebSocket`, `WEBSOCKET_SUBPROTOCOL` |
| Transport error | `UnisonTransportError`, `WebTransportUnsupportedError`, `WebSocketUnsupportedError`, `TransportFallbackError`, `MuxProtocolError` |
| Codec | `Codec`, `CodecFormat`, `JsonCodec`, `ProtoCodec`, `CodecError` |
| Error | `ErrorCategory`, `ERROR_CATEGORIES` |
| Identity | `ServerIdentity`, `ChannelInfo`, `ChannelStatus`, `ChannelDirection` |
| 低レベル wire | `encodePacket` / `decodePacket`, `encodeProtocolMessage` / `decodeProtocolMessage`, frame 系 |

---

## 10. Rust API との対応

| 機能 | Rust | TypeScript |
|---|---|---|
| 接続 | `client.connect(url)` | `connect({ url, trust })` |
| connection events | `client.subscribe_connection_events()` | `client.events()` |
| stream channel open | `client.open_channel("name")` | `client.openChannel(meta)` |
| datagram channel open | `client.open_datagram_channel("name", id)` | `client.openDatagramChannel(meta)` |
| request | `chan.request::<Req, Resp>("Name", &req)` | `chan.request("Name", payload)` |
| event 受信 | `loop { chan.recv().await }` | `for await (e of chan.events())` |
| event 送信 | `chan.send_event(...)` | `chan.sendEvent("Name", payload)` |
| 切断 | `client.disconnect()` | `client.disconnect()` |

TS は `ChannelMeta` の `as const` literal narrowing で、Rust の turbofish
（`request::<Req, Resp>`）相当の型推論を引数だけで実現する。

---

**最終更新**: 2026-12-14（WebSocket Mux と自動フォールバック）
