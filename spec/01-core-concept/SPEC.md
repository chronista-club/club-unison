# spec/01: Unison Protocol - コアコンセプト仕様

**バージョン**: 0.3.0-draft
**最終更新**: 2026-12-04
**ステータス**: Draft

---

## 目次

1. [概要](#1-概要)
2. [設計思想 - Everything is a Channel](#2-設計思想---everything-is-a-channel)
3. [通信モデル - 1 Channel = 1 QUIC Stream](#3-通信モデル---1-channel--1-quic-stream)
4. [UnisonChannel](#4-unisonchannelチャネル統合型)
5. [Identity - ServerIdentity によるノード認証](#5-identity---serveridentity-によるノード認証)
6. [QUIC 通信](#6-quic-通信)
7. [パケットフォーマット - UnisonPacket](#7-パケットフォーマット---unisonpacket)
8. [セキュリティ - TLS 1.3](#8-セキュリティ---tls-13)
9. [今後の拡張](#9-今後の拡張)
10. [関連ドキュメント](#10-関連ドキュメント)

---

## 1. 概要

Unison Protocol は、KDL ベースの型安全な通信フレームワークである。
QUIC トランスポート上で**チャネル指向**の通信を実現し、各チャネルが独立した QUIC ストリームにマッピングされることで、Head-of-Line (HoL) Blocking を排除する。

### 1.1 主要な特徴

| 特徴 | 説明 |
|------|------|
| **Everything is a Channel** | Request/Response、Event Push を統一的にチャネルで扱う |
| **Channel 指向** | 各チャネルが独立した QUIC ストリームに 1:1 マッピング |
| **型安全** | KDL スキーマから Rust/TypeScript コードを自動生成 |
| **Identity** | 接続時に ServerIdentity を交換し、利用可能なチャネルを動的に通知 |
| **polyglot な wire** | buffa (protobuf) header + zstd 圧縮の可変長フレーム。 TS / Swift / Ruby client と byte 互換 |

### 1.2 読者対象

- Unison Protocol の実装者
- KDL スキーマを用いたアプリケーション開発者
- プロトコル設計を理解したい開発者

---

## 2. 設計思想 - Everything is a Channel

### 2.1 設計目標

Unison Protocol の基本思想は、あらゆる通信パターンを**チャネル**として統一的に表現することである。

```mermaid
graph TB
    subgraph "Unified Channel アーキテクチャ"
        direction TB
        REQ["Request/Response<br/>channel.request(method, payload)"]
        EVT["Event Push<br/>channel.send_event(method, payload)"]
        RECV["Event Receive<br/>channel.recv()"]
    end

    subgraph "UnisonChannel"
        UC[統一されたチャネル型<br/>request + event]
    end

    REQ --> UC
    EVT --> UC
    RECV --> UC
    UC --> QUIC[QUIC Stream]
```

| 通信パターン | チャネル上の表現 | QUIC 上の実体 |
|-------------|----------------|-------------|
| Request/Response | `channel.request()` | 単一チャネル内のメッセージ ID ベース相関 |
| Event Push | `channel.send_event()` | 一方向メッセージ（応答不要） |
| Event Receive | `channel.recv()` | Event キューからの取得 |

### 2.2 なぜ QUIC を採用したか

QUIC の最大の利点は、**単一コネクション内の複数ストリームが独立した HoL Blocking 境界を持つ**ことである。

```mermaid
graph TB
    subgraph "TCP: HoL Blocking あり"
        direction LR
        TCP_S1[Stream A データ] --> TCP_BLOCK[パケットロス発生] --> TCP_S2[Stream B データ<br/>-- 全ストリーム停止 --]
    end

    subgraph "QUIC: HoL Blocking なし"
        direction LR
        Q_S1[Stream A データ] --> Q_BLOCK[Stream A<br/>パケットロス]
        Q_S2[Stream B データ] --> Q_OK[Stream B<br/>影響なし・継続]
    end
```

これにより、control チャネルでパケットロスが発生しても、events チャネルは独立して動作し続ける。

### 2.3 チャネル分離と HoL Blocking

```mermaid
graph TB
    subgraph "単一 QUIC コネクション"
        direction TB

        subgraph "独立した HoL Blocking 境界"
            S_CTRL[control チャネル<br/>-- パケットロス発生 --<br/>再送待ち中]
            S_EVENT[events チャネル<br/>-- 影響なし --<br/>データ配信継続]
            S_QUERY[query チャネル<br/>-- 影響なし --<br/>クエリ応答継続]
            S_MSG[messaging チャネル<br/>-- 影響なし --<br/>メッセージ送受信継続]
        end
    end
```

**設計方針**:
- **チャネル間 HoL Blocking は排除**: 用途ごとにチャネルを分け、QUIC ストリームで隔離
- **チャネル内 HoL Blocking は許容**: 1 チャネル内ではシンプルさ優先で多重化

#### 従来技術との比較

| 技術 | 接続数 | HoL Blocking | 0-RTT 再接続 | 暗号化 |
|------|--------|-------------|------------|--------|
| TCP + TLS | 複数必要 | あり（全ストリーム影響） | なし | 別途実装 |
| WebSocket | 1つ | あり（単一ストリーム） | なし | TLS 上で動作 |
| **QUIC** | **1つ** | **なし（ストリーム単位）** | **あり** | **TLS 1.3 組み込み** |

---

## 3. 通信モデル - 1 Channel = 1 QUIC Stream

### 3.1 チャネルとストリームのマッピング

KDL スキーマで定義された各チャネルが、QUIC の独立した双方向ストリームにマッピングされる。

```mermaid
graph LR
    subgraph "KDL スキーマ定義"
        CH1["channel 'control'<br/>request + returns"]
        CH2["channel 'events'<br/>event only"]
        CH3["channel 'query'<br/>request + event"]
        CH4["channel 'messaging'<br/>request + event"]
        CH5["channel 'urgent'<br/>event only"]
    end

    subgraph "QUIC コネクション"
        QS0["Identity stream (server 起点)"]
        QS1["control stream"]
        QS2["events stream"]
        QS3["query stream"]
        QS4["messaging stream"]
        QS5["urgent stream"]
    end

    CH1 --> QS1
    CH2 --> QS2
    CH3 --> QS3
    CH4 --> QS4
    CH5 --> QS5
```

### 3.2 チャネルルーティング

クライアントがチャネルを開く際、`__channel:{name}` メソッドプレフィックスでルーティングされる。
サーバーは同じ stream に `__channel_ack` を 1 本返してからハンドラーを起動する
(未登録チャネルへの nack を含む詳細は [spec/02 §5.1](../02-unified-channel/SPEC.md#51-チャネル確立-routing))。

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server

    C->>S: open_bi() -- QUIC 双方向ストリーム開設
    C->>S: open frame (typed frame 0x00)<br/>ProtocolMessage { id: N, method: "__channel:query", type: Request }
    Note over S: method.strip_prefix("__channel:")<br/>でチャネル名を抽出
    S->>S: get_channel_handler("query")
    S->>C: __channel_ack { id: N, type: Response }
    Note over S: handler(ctx, UnisonStream) を起動
    Note over C: ack を受けて UnisonChannel を返す
```

### 3.3 実用例: creo_sync プロトコル

5 つのチャネルが 3 つのプレーン（Control / Data / Messaging）に分かれている。

| チャネル | 方向 | ライフタイム | パターン | 役割 |
|---------|------|------------|---------|------|
| `control` | client → server | persistent | request/returns | サブスクリプション管理 |
| `events` | server → client | persistent | event | リアルタイムイベント配信 |
| `query` | client → server | persistent | request + event | クエリ実行と結果取得 |
| `messaging` | 双方向 | persistent | request + event | メッセージング |
| `urgent` | server → client | transient | event | 緊急アラート通知 |

---

## 4. UnisonChannel（チャネル統合型）

### 4.1 概要

チャネルの型は backend と用途で分かれる。 stream channel の `UnisonChannel` が中心で、
Request/Response と Event の両パターンを 1 型でサポートする。

| 型 | backend | 用途 |
|----|---------|------|
| `UnisonChannel<C: Codec = JsonCodec>` | QUIC bidi stream | Request/Response と Event。 `open_channel()` が返し、 server の handler も受け取った `UnisonStream` から作る |
| `DatagramChannel<C>` | QUIC datagram (`channel_id` で demux) | best-effort な Event のみ ([spec/02 §8.5](../02-unified-channel/SPEC.md#85-datagram-channel-v0100-で-channel-api-統合完了)) |
| `DynamicChannel` | stream (`UnisonChannel` を内包) | discovery で取得した schema で request payload を送信前に検証する ([spec/04](../04-discovery/SPEC.md)) |

API (シグネチャ、 受信 queue、 終端の判定) は [spec/02 §5.5](../02-unified-channel/SPEC.md#55-unisonchannel-api) を正とする。

### 4.2 使用例

```rust
// チャネルを開く
let query = client.open_channel("query").await?;

// Request/Response (応答の型は呼び出し側が注釈する)
let result: serde_json::Value = query.request("Query", &json!({
    "method": "search",
    "params": {"keyword": "rust"}
})).await?;

// Event 受信
let event = query.recv().await?;
println!("Received: {:?}", event);

// Event 送信（サーバー側: handler が受け取った UnisonStream から channel を作る）
let channel: UnisonChannel = UnisonChannel::new(stream);
channel.send_event("MemoryEvent", &json!({
    "event_type": "created",
    "memory_id": "abc-123"
})).await?;
```

---

## 5. Identity - ServerIdentity によるノード認証

### 5.1 ServerIdentity 構造

接続確立直後、サーバーは `ServerIdentity` をクライアントに送信する。

```rust
pub struct ServerIdentity {
    pub name: String,          // サーバー名（例: "creo-sync"）
    pub version: String,       // バージョン（例: "2.0.0"）
    pub namespace: String,     // 名前空間（例: "club.chronista.sync"）
    pub channels: Vec<ChannelInfo>,  // 利用可能なチャネル一覧
    pub metadata: serde_json::Value, // 追加メタデータ
}
```

### 5.2 Identity ハンドシェイクシーケンス

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server

    C->>S: QUIC 接続確立（TLS 1.3 ハンドシェイク含む）

    Note over S: ServerIdentity を構築<br/>登録済みチャネルから<br/>ChannelInfo 一覧を生成

    S->>C: open_bi() で Identity ストリームを開設
    S->>C: __identity メッセージ送信<br/>(Event 型, id=0)

    Note over C: ServerIdentity を受信<br/>ConnectionContext に保存

    C->>C: server_identity() で<br/>チャネル一覧を確認

    C->>S: open_channel("query") →<br/>UnisonChannel
```

### 5.3 ConnectionContext

各接続に対して `ConnectionContext` が生成され、Identity 情報、 認証済み主体、 アクティブなチャネル等の
接続単位の状態を持つ。 中身は [spec/02 §5.6](../02-unified-channel/SPEC.md#56-connectioncontext) を正とする。

---

## 6. QUIC 通信

### 6.1 トランスポート設定

| パラメータ | 値 | 説明 |
|-----------|-----|------|
| `max_idle_timeout` | 60 秒 | アイドル接続のタイムアウト |
| `keep_alive_interval` | 10 秒 | キープアライブ間隔 |
| `max_concurrent_bidi_streams` | 128 | 最大同時双方向ストリーム数（= 1 接続で同時に開けるチャネル数の上限。超えた `open` は枠が空くまで待つ） |
| `initial_rtt` | 100ms | 初期 RTT 推定値 |
| 最大フレームサイズ | 8MB | `MAX_MESSAGE_SIZE` 定数 |

### 6.2 Length-Prefixed フレーミング

QUIC ストリーム上のメッセージは、 type tag 付きの typed frame `[4B BE len][1B type tag][payload]`
で送受信される。 `len` は type tag + payload のバイト数で、 最大 8MB (`MAX_MESSAGE_SIZE`)。

| type tag | 種別 | payload |
|----------|------|---------|
| `0x00` | protocol frame | `ProtocolMessage` を包んだ UnisonPacket (§7) |
| `0x01` | raw frame | caller の bytes そのもの (codec / 圧縮を通さない、 `send_raw` / `recv_raw`) |

```mermaid
graph LR
    subgraph "Typed Frame"
        direction LR
        LEN["長さ<br/>4 bytes BE (u32)<br/>= tag + payload"] --> TAG["type tag<br/>1 byte<br/>0x00 / 0x01"] --> DATA["payload<br/>可変長<br/>(最大 8MB)"]
    end
```

### 6.3 接続フロー

```mermaid
sequenceDiagram
    participant C as QuicClient
    participant S as QuicServer

    Note over C: IPv4 / IPv6 アドレス解析
    C->>C: Endpoint::client(family-matched bind: "0.0.0.0:0" or "[::]:0")
    C->>S: QUIC 接続要求
    Note over C,S: TLS 1.3 ハンドシェイク
    S-->>C: 接続確立

    Note over S: ConnectionContext 生成
    Note over S: ServerIdentity 構築

    S->>C: Identity ストリーム<br/>（サーバー起点 open_bi）

    loop 双方向ストリーム受付
        C->>S: open_bi() + open frame (typed frame 0x00) 送信
        Note over S: __channel:{name} で<br/>チャネルハンドラーにルーティング
        S->>C: __channel_ack
        S->>S: ChannelHandler 起動<br/>UnisonChannel として処理
    end
```

---

## 7. パケットフォーマット - UnisonPacket

### 7.1 UnisonPacket 構造

buffa (Anthropic 製 Protocol Buffers) で encode した可変長 header と payload を、 先頭の
u32 BE length prefix で区切るフレーム。 v0.9.0 で rkyv 固定長 header から移行した。

```text
[u32 BE header_len] [buffa-encoded PacketHeader] [payload bytes (may be zstd compressed)]
```

| header field | 意味 |
|---|---|
| `version: u8` | protocol version (現在 0x01)、 不一致は拒否 |
| `packet_type: u8` | `Data` / `Control` |
| `flags: u16` | `COMPRESSED` (bit 0) |
| `payload_length: u32` / `compressed_length: u32` | 圧縮前後の payload 長 (0 = 非圧縮) |
| `timestamp: u64` | Unix ns |

request / response の相関は header ではなく `ProtocolMessage.id` で行う (spec/02 §3.3)。
詳細は [design/packet.md](../../design/packet.md) と [design/wire-format.md](../../design/wire-format.md)。

### 7.2 ProtocolMessage

```rust
pub struct ProtocolMessage {
    pub id: u64,             // メッセージ ID
    pub method: String,      // メソッド名 (例: "Query", "__channel:events")
    pub msg_type: MessageType, // メッセージ種別
    pub payload: Vec<u8>,    // Codec (JsonCodec / ProtoCodec) で encode した bytes
}
```

### 7.3 MessageType

| MessageType | 用途 |
|------------|------|
| `Request` | 応答を期待するメッセージ |
| `Response` | Request に対する応答 |
| `Event` | 一方向プッシュ（応答不要） |
| `Error` | エラー |

### 7.4 自動圧縮

エンコード後の `ProtocolMessage` (= UnisonPacket の payload) が 2KB 以上なら zstd level 1 で圧縮を試み、
圧縮後のほうが小さい場合だけ圧縮形を送る (header の `COMPRESSED` flag を立てる)。 raw frame (0x01) は圧縮しない。

---

## 8. セキュリティ - TLS 1.3

### 8.1 暗号化

| 項目 | 説明 |
|------|------|
| プロトコル | TLS 1.3 (QUIC 内蔵) |
| 鍵交換 (KEX) | 既定 (`post-quantum` / `aws-lc-rs` feature): raw QUIC / WebTransport ともにハイブリッド耐量子鍵交換 **`X25519MLKEM768`** を最優先し、非対応 peer へは TLS 1.3 ネゴシエーションで古典 ECDHE（`secp384r1` / `X25519` / `secp256r1`）へ自動フォールバックする。CMake 等のビルド制約環境向けに `default-features = false, features = ["ring"]` も選択可能 |
| 証明書署名 | 内部 mesh / raw QUIC 自己署名の既定は **ECDSA P-384** (`secp384r1` + SHA-384)。 既存 P-256 証明書の読込・検証および WebTransport `serverCertificateHashes` 用 P-256 証明書に対応（TLS 1.3 ハンドシェイク署名の PQC 化は `rustls` / 標準化の成熟待ち） |
| 前方秘匿性 | あり |
| 0-RTT | 未使用 (early data は有効化していない) |
| クライアント認証 | TLS client 証明書は使わない。 接続単位の認証は opt-in の `unison.auth` channel で行う (`ProtocolServer::enable_auth` / `ProtocolClient::connect_with_credential`、 [design/connection-auth.md](../../design/connection-auth.md)) |

### 8.2 証明書管理

library は trust model を選ばない。 server の証明書は `CertSource`、 client の検証方法は `TrustAnchors` で
運用者が明示的に選ぶ ([cert.rs](../../crates/unison-protocol/src/network/cert.rs) /
[trust.rs](../../crates/unison-protocol/src/network/trust.rs))。

| server: `CertSource` | 用途 |
|----------------------|------|
| `SelfSigned { subject_alt_names }` | 起動時に rcgen で自己署名証明書（raw QUIC 既定 ECDSA P-384、WebTransport `serverCertificateHashes` 用のみ W3C 要件に従い P-256）を生成する。 `CertSource::dev_localhost()` (localhost / 127.0.0.1 / ::1、 **dev 専用**) と `CertSource::internal_mesh(sans)` はこの形を返す |
| `Provided { certified_key }` | メモリ上の証明書チェーンと鍵。 内部 mesh の私設 CA (`MeshCa::issue`、既定 ECDSA P-384、`MeshKeyAlgorithm::EcdsaP256` も明示選択可) もこの形を返す |
| `FromFile { cert_path, key_path }` | PEM ファイルから読む (k8s secret、 cert-manager 等) |

| client: `TrustAnchors` | 用途 |
|------------------------|------|
| `System` | 公開 CA (webpki-roots の Mozilla bundle) を信頼する |
| `Custom(certs)` | 指定した証明書だけを信頼する。 内部 mesh 用 (`InternalMeshKeypair::generate` / `MeshCa::trust_anchors` / `TrustAnchors::from_pem_slice` / `TrustAnchors::from_pem_file`。CA ローテーション時は `[old_ca, new_ca]` 連結 PEM バンドルを渡す) |
| `SkipVerification` | **dev 専用**。 server 証明書を検証しない。 接続先は loopback に限られ、 それ以外は接続前に error |

### 8.3 現在の制約

- builder で未指定のとき、 server は `CertSource::dev_localhost()`、 client は `TrustAnchors::SkipVerification`
  になる。 dev では設定なしで動くが、 loopback 以外へは繋がらない。 公開する server / 検証する client は明示的に選ぶ

---

## 9. 今後の拡張

初期構想では、Agent/Hub/Root の 3 層ネットワークアーキテクチャと mDNS ディスカバリー、IPv6 ULA アドレッシングを計画していた。現在は 1 対 1 の Client-Server 通信（Unified Channel）に注力しており、3 層アーキテクチャは将来の拡張として位置づけられる。

拡張ロードマップ:
- **短期**: NAT traversal
- **中期**: Hub 層の導入（複数 Agent 集約）、mDNS ディスカバリー
- **長期**: Root 層によるグローバルネットワーク管理

---

## 10. 関連ドキュメント

### 仕様書

- [spec/02: Unified Channel プロトコル](../02-unified-channel/SPEC.md) -- KDL スキーマとメッセージフロー

### 設計ドキュメント

- [アーキテクチャ設計](../../design/architecture.md) -- モジュール構成とデータフロー
- [パケット実装仕様](../../design/packet.md) -- UnisonPacket 実装詳細

### 実装ガイド

- [チャネルガイド](../../guides/channel-guide.md) -- チャネルの使い方
- [Quinn API ガイド](../../guides/quinn-stream-api.md) -- QUIC 実装の使い方

### 実装

- [unison-protocol](../../crates/unison-protocol/) -- コアプロトコル実装

---

**仕様バージョン**: 0.3.0-draft
**最終更新**: 2026-12-04
**ステータス**: Draft
