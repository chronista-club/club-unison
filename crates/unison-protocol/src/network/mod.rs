use ::buffa::Message;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::codec::{CodecError, Decodable, Encodable, JsonCodec};
use crate::packet::{SerializationError, UnisonPacket};
use crate::proto;

/// raw QUIC 経路の ALPN protocol id。
///
/// QUIC は ALPN を必須とする (RFC 9001 §8.1 — endpoints MUST use ALPN)。
/// raw QUIC の server ([`quic::QuicServer`]) と client ([`trust::TrustAnchors`])
/// は同一 label で合意する必要があるため、 ここを SSOT とする。
///
/// WebTransport 経路 ([`webtransport`]) は HTTP/3 上に乗るため ALPN は `"h3"`
/// 固定 (`webtransport.rs` が `wtransport::tls::WEBTRANSPORT_ALPN` を明示設定) であり、 本 const は適用されない。
pub const UNISON_ALPN: &[u8] = b"unison";

/// アドレス文字列の解釈 (= 接続先の解決と SNI 名の導出)。
pub(crate) mod addr;
pub mod auth;
pub mod cert;
pub mod channel;
pub mod client;
pub mod conn;
pub mod conn_quinn;
pub mod context;
pub mod datagram_channel;
pub mod datagram_dispatcher;
pub mod dial;
pub mod discovery;
pub mod dispatch;
pub mod dynamic;
pub mod frame;
pub mod identity;
pub mod mesh;
pub mod protocol_cache;
pub mod quic;
pub mod schema_registry;
pub mod server;
pub mod stream;
#[cfg(test)]
pub(crate) mod test_support;
pub mod trust;
pub mod websocket;
pub mod webtransport;

pub use auth::{AUTH_CHANNEL_NAME, AUTHENTICATE_METHOD, AuthResult, AuthenticateRequest, Verifier};
pub use cert::CertSource;
pub use channel::UnisonChannel;
// ChannelEof は本 module 定義 (NetworkError と同居)
pub use client::{ClientConnectionEvent, ClientConnectionEventReceiver, ProtocolClient};
pub use conn::UnisonConn;
pub use context::Principal;
pub use datagram_channel::DatagramChannel;
pub use dial::{AttemptOutcome, Candidate, RaceCfg, RaceError, Via, Winner, WldId};
pub use discovery::{
    DISCOVERY_CHANNEL_NAME, GET_PROTOCOL_METHOD, GetProtocolRequest, ProtocolDocument,
    SCHEMA_UPDATED_EVENT, SchemaUpdatedEvent,
};
pub use dynamic::{DynamicChannel, DynamicError, DynamicProtocol};
pub use mesh::{InternalMeshKeypair, MeshCa, MeshKeyAlgorithm};
pub use protocol_cache::ProtocolCache;
pub use quic::{QuicClient, QuicServer};
pub use schema_registry::{RegistryError, SchemaRegistry, ValidationError};
pub use server::{
    ConnectionEvent, ConnectionEventReceiver, ProtocolServer, ServerHandle, ServerListener,
};
pub use stream::{TypedFrame, UnisonStream};
pub use trust::TrustAnchors;
pub use websocket::{MuxRole, WebSocketMuxConn, WebSocketServer};
pub use webtransport::WebTransportServer;

#[cfg(not(any(feature = "ring", feature = "aws-lc-rs")))]
compile_error!(
    "club-unison requires at least one TLS crypto backend feature: enable `post-quantum` / `aws-lc-rs` (default) or `ring`."
);

/// Unison 内部で統一して使う `rustls::crypto::CryptoProvider`。
///
/// `ClientConfig::builder()` / `ServerConfig::builder()` のプロセス既定 provider 暗黙解決に
/// 依存すると、下流バイナリの別依存が `rustls/aws-lc-rs` を有効化して `ring` と両方立った際に
/// `CryptoProvider::install_default()` 未実行で実行時 panic する。
/// Unison 自身が使う provider をこの 1 箇所で明示注入することで feature 混在時の panic を防ぐ。
///
/// バックエンド選択規則:
/// - `feature = "aws-lc-rs"`（既定の `post-quantum` エイリアスを含む）有効時:
///   `aws-lc-rs` + `prefer-post-quantum` によりハイブリッド PQC 鍵交換 `X25519MLKEM768` を最優先し、
///   非対応 peer へは古典 ECDHE（`secp384r1` / `X25519` / `secp256r1`）へ自動フォールバックする。
///   Cargo の additive feature 解決で `ring` と同時有効化された場合も `aws-lc-rs` を優先する。
/// - `ring` のみ有効時（`default-features = false, features = ["ring"]`）:
///   CMake 依存を避けたい環境向けに `ring` provider を使う。
pub(crate) fn default_crypto_provider() -> std::sync::Arc<rustls::crypto::CryptoProvider> {
    use std::sync::{Arc, OnceLock};
    static PROVIDER: OnceLock<Arc<rustls::crypto::CryptoProvider>> = OnceLock::new();
    Arc::clone(PROVIDER.get_or_init(|| {
        #[cfg(feature = "aws-lc-rs")]
        {
            Arc::new(rustls::crypto::aws_lc_rs::default_provider())
        }
        #[cfg(all(not(feature = "aws-lc-rs"), feature = "ring"))]
        {
            // `rustls 0.23.48+` は PQC KEX 非対応を理由に `ring::default_provider` を
            // deprecated 扱いとしているが、明示的な `ring` 限定ビルドを維持するため許可する。
            #[allow(deprecated)]
            let provider = rustls::crypto::ring::default_provider();
            Arc::new(provider)
        }
        #[cfg(not(any(feature = "aws-lc-rs", feature = "ring")))]
        {
            unreachable!("enforced by compile_error! above")
        }
    }))
}

/// グローバルなリクエストID生成（モジュール間で一意）
pub(crate) fn generate_request_id() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    COUNTER.fetch_add(1, Ordering::SeqCst)
}

/// エラーの分類
///
/// boundary error を programmatic に判定可能にする (Phase 5 / UNS-15)。
/// caller は category で分岐し、retry 可否やログレベルを決められる。
/// TS SDK 側の `ErrorCategory` と value (snake_case 文字列) を一致させること。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCategory {
    /// トランスポート層 (QUIC / TLS / DNS)
    Transport,
    /// プロトコル層 (不正パケット / スキーマ不整合 / チャネル状態)
    Protocol,
    /// アプリケーション層 (caller / handler が返したエラー)
    Application,
    /// リソース層 (quota / rate-limit / timeout)
    Resource,
}

impl ErrorCategory {
    /// snake_case の文字列表現 (TS SDK の値と一致)
    pub fn as_str(&self) -> &'static str {
        match self {
            ErrorCategory::Transport => "transport",
            ErrorCategory::Protocol => "protocol",
            ErrorCategory::Application => "application",
            ErrorCategory::Resource => "resource",
        }
    }
}

impl std::fmt::Display for ErrorCategory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// channel が **正常に終端した** ときの内訳。
///
/// [`NetworkError::ChannelEof`] が保持する。 いずれも sender 側が
/// request/response 完了後に正常 close したことを表し、 真の error ではない。
/// caller は log level を ERROR から debug / info に落とせる。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChannelEof {
    /// [`UnisonChannel::recv`](channel::UnisonChannel::recv) で mpsc receiver が
    /// `None` を返した。
    Recv,
    /// [`UnisonChannel::recv_raw`](channel::UnisonChannel::recv_raw) で raw mpsc
    /// receiver が `None` を返した。
    RecvRaw,
    /// [`UnisonChannel::request`](channel::UnisonChannel::request) 中に応答用の
    /// oneshot sender が drop した。
    Request,
}

impl std::fmt::Display for ChannelEof {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            ChannelEof::Recv => "channel closed",
            ChannelEof::RecvRaw => "raw channel closed",
            ChannelEof::Request => "request cancelled: channel closed",
        })
    }
}

/// Unison Protocolのネットワークエラー
#[derive(Error, Debug)]
pub enum NetworkError {
    /// channel の正常終端 (= 真の error ではない、 [`ChannelEof`] 参照)
    #[error("Channel ended: {0}")]
    ChannelEof(ChannelEof),
    #[error("Connection error: {0}")]
    Connection(String),
    #[error("Protocol error: {0}")]
    Protocol(String),
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("Codec error: {0}")]
    Codec(#[from] CodecError),
    #[error("Frame serialization error: {0}")]
    FrameSerialization(#[from] SerializationError),
    #[error("QUIC error: {0}")]
    Quic(String),
    #[error("Timeout error")]
    Timeout,
    #[error("Handler not found for method: {method}")]
    HandlerNotFound { method: String },
    #[error("Not connected")]
    NotConnected,
    #[error("Unsupported transport: {0}")]
    UnsupportedTransport(String),
}

impl NetworkError {
    /// この error が **正常な channel 終端** (= sender 側が完了して drop) を表すか判定する。
    ///
    /// [`ChannelEof`] の各ケースがこれに当たる。 真の error ではないので、 caller
    /// (= e.g. channel handler の dispatcher) は log level を ERROR ではなく
    /// debug / info に degrade して noise を抑えられる。
    pub fn is_normal_close(&self) -> bool {
        matches!(self, NetworkError::ChannelEof(_))
    }

    /// この error の分類を返す (Phase 5 / UNS-15)。
    ///
    /// 各 variant を `ErrorCategory` の 4 区分に写像する。caller は category で
    /// retry 可否やログレベルを決められる。
    pub fn category(&self) -> ErrorCategory {
        match self {
            // トランスポート層: QUIC / 接続 / トランスポート種別
            NetworkError::Connection(_)
            | NetworkError::Quic(_)
            | NetworkError::NotConnected
            | NetworkError::UnsupportedTransport(_) => ErrorCategory::Transport,
            // プロトコル層: 不正パケット / スキーマ不整合 / チャネル状態 / シリアライズ
            NetworkError::ChannelEof(_)
            | NetworkError::Protocol(_)
            | NetworkError::Serialization(_)
            | NetworkError::Codec(_)
            | NetworkError::FrameSerialization(_) => ErrorCategory::Protocol,
            // アプリケーション層: handler が見つからない (caller 指定ミス)
            NetworkError::HandlerNotFound { .. } => ErrorCategory::Application,
            // リソース層: timeout (quota / rate-limit もここに将来追加)
            NetworkError::Timeout => ErrorCategory::Resource,
        }
    }
}

/// プロトコルメッセージラッパー
///
/// wire 上は buffa-encoded `proto::ProtocolMessage` として運ばれる。
/// 本 struct はその等価表現 (= PascalCase enum / 直 field access) を提供。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProtocolMessage {
    pub id: u64,
    pub method: String,
    #[serde(rename = "type")]
    pub msg_type: MessageType,
    pub payload: Vec<u8>, // Codec がエンコードしたバイト列
}

impl ProtocolMessage {
    /// ProtocolMessage をフレームに変換
    ///
    /// 内部で buffa の `proto::ProtocolMessage` にエンコードしたのち
    /// `UnisonPacket` (= packet header + payload bytes) で包む。
    pub fn into_frame(self) -> Result<UnisonPacket, SerializationError> {
        let proto_msg = self.into_proto();
        let payload_bytes = proto_msg.encode_to_vec();
        UnisonPacket::new(payload_bytes)
    }

    /// フレームから ProtocolMessage を復元
    pub fn from_frame(frame: &UnisonPacket) -> Result<Self, SerializationError> {
        let payload_bytes = frame.payload()?;
        let proto_msg = proto::ProtocolMessage::decode_from_slice(&payload_bytes)
            .map_err(|e| SerializationError::DeserializationFailed(e.to_string()))?;
        Ok(Self::from_proto(proto_msg))
    }

    /// エンコード済みバイト列から ProtocolMessage を直接作成
    pub fn new_encoded(id: u64, method: String, msg_type: MessageType, payload: Vec<u8>) -> Self {
        Self {
            id,
            method,
            msg_type,
            payload,
        }
    }

    /// JSON でエンコードして ProtocolMessage を作成
    pub fn new_with_json(
        id: u64,
        method: String,
        msg_type: MessageType,
        payload: serde_json::Value,
    ) -> Result<Self, NetworkError> {
        let bytes = Encodable::<JsonCodec>::encode(&payload).map_err(NetworkError::Codec)?;
        Ok(Self::new_encoded(id, method, msg_type, bytes))
    }

    /// JSON で payload をデコード
    pub fn payload_as_value(&self) -> Result<serde_json::Value, NetworkError> {
        Ok(<serde_json::Value as Decodable<JsonCodec>>::decode(
            &self.payload,
        )?)
    }

    /// 任意の Codec + 型で payload をデコード
    pub fn decode_payload<T, C: crate::codec::Codec>(&self) -> Result<T, NetworkError>
    where
        T: Decodable<C>,
    {
        Ok(T::decode(&self.payload)?)
    }

    /// 内部: buffa `proto::ProtocolMessage` への変換 (encoding 用)
    fn into_proto(self) -> proto::ProtocolMessage {
        proto::ProtocolMessage {
            id: self.id,
            method: self.method,
            msg_type: ::buffa::EnumValue::Known(self.msg_type.to_proto()),
            payload: self.payload,
            __buffa_unknown_fields: Default::default(),
        }
    }

    /// 内部: buffa `proto::ProtocolMessage` からの復元 (decoding 用)
    ///
    /// 未知の MessageType 値が wire 上に乗っていた場合は `MessageType::Error`
    /// として扱う (= caller は msg_type で分岐できる、 wire 互換性は維持)。
    fn from_proto(p: proto::ProtocolMessage) -> Self {
        let msg_type = p
            .msg_type
            .as_known()
            .map(MessageType::from_proto)
            .unwrap_or(MessageType::Error);
        Self {
            id: p.id,
            method: p.method,
            msg_type,
            payload: p.payload,
        }
    }
}

/// メッセージ種別
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MessageType {
    Request,
    Response,
    /// 一方向プッシュ（応答不要）
    Event,
    Error,
}

impl MessageType {
    fn to_proto(self) -> proto::MessageType {
        match self {
            MessageType::Request => proto::MessageType::REQUEST,
            MessageType::Response => proto::MessageType::RESPONSE,
            MessageType::Event => proto::MessageType::EVENT,
            MessageType::Error => proto::MessageType::ERROR,
        }
    }

    fn from_proto(p: proto::MessageType) -> Self {
        match p {
            proto::MessageType::REQUEST => MessageType::Request,
            proto::MessageType::RESPONSE => MessageType::Response,
            proto::MessageType::EVENT => MessageType::Event,
            proto::MessageType::ERROR => MessageType::Error,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `NetworkError::is_normal_close()` が `UnisonChannel::recv()` /
    /// `recv_raw()` / `request()` で生成される 3 種類の正常終端を判定し、
    /// それ以外の Protocol error / 他 variant は real error 扱いするか確認。
    #[test]
    fn is_normal_close_recognizes_channel_eof() {
        // recv() / recv_raw() の end-of-stream、 request() 中の oneshot sender drop
        for eof in [ChannelEof::Recv, ChannelEof::RecvRaw, ChannelEof::Request] {
            assert!(NetworkError::ChannelEof(eof).is_normal_close(), "{eof}");
        }
    }

    #[test]
    fn is_normal_close_rejects_other_errors() {
        // 他 Protocol error は real failure
        assert!(
            !NetworkError::Protocol("Failed to send channel open: io".to_string())
                .is_normal_close()
        );
        assert!(
            !NetworkError::Protocol("Failed to parse identity: bad json".to_string())
                .is_normal_close()
        );
        // 別 variant
        assert!(!NetworkError::Connection("conn refused".to_string()).is_normal_close());
        assert!(!NetworkError::Quic("transport".to_string()).is_normal_close());
        assert!(!NetworkError::Timeout.is_normal_close());
        assert!(!NetworkError::NotConnected.is_normal_close());
        assert!(
            !NetworkError::HandlerNotFound {
                method: "x".to_string()
            }
            .is_normal_close()
        );
    }

    /// ProtocolMessage の buffa wire round-trip を確認
    #[test]
    fn protocol_message_proto_round_trip() {
        let original = ProtocolMessage::new_encoded(
            42,
            "test.method".to_string(),
            MessageType::Request,
            b"payload".to_vec(),
        );

        let frame = original.clone().into_frame().unwrap();
        let bytes = frame.to_bytes();
        let restored_frame = UnisonPacket::from_bytes(&bytes).unwrap();
        let restored = ProtocolMessage::from_frame(&restored_frame).unwrap();

        assert_eq!(restored.id, original.id);
        assert_eq!(restored.method, original.method);
        assert_eq!(restored.msg_type, original.msg_type);
        assert_eq!(restored.payload, original.payload);
    }

    /// 全 NetworkError variant が想定どおりの ErrorCategory に写像されること
    #[test]
    fn network_error_category_mapping() {
        use ErrorCategory::*;
        let cases: &[(NetworkError, ErrorCategory)] = &[
            (NetworkError::Connection("x".into()), Transport),
            (NetworkError::Quic("x".into()), Transport),
            (NetworkError::NotConnected, Transport),
            (NetworkError::UnsupportedTransport("x".into()), Transport),
            (NetworkError::Protocol("x".into()), Protocol),
            (NetworkError::ChannelEof(ChannelEof::Recv), Protocol),
            (
                NetworkError::FrameSerialization(SerializationError::InvalidHeader),
                Protocol,
            ),
            (
                NetworkError::HandlerNotFound { method: "x".into() },
                Application,
            ),
            (NetworkError::Timeout, Resource),
        ];
        for (err, expected) in cases {
            assert_eq!(err.category(), *expected, "{err:?}");
        }
    }

    /// ErrorCategory の文字列表現が TS SDK の値と一致すること
    #[test]
    fn error_category_str_values() {
        assert_eq!(ErrorCategory::Transport.as_str(), "transport");
        assert_eq!(ErrorCategory::Protocol.as_str(), "protocol");
        assert_eq!(ErrorCategory::Application.as_str(), "application");
        assert_eq!(ErrorCategory::Resource.as_str(), "resource");
    }

    /// 各 MessageType variant が wire を通って同じ variant で戻ること
    #[test]
    fn message_type_proto_round_trip_all_variants() {
        for variant in [
            MessageType::Request,
            MessageType::Response,
            MessageType::Event,
            MessageType::Error,
        ] {
            let p = variant.to_proto();
            assert_eq!(MessageType::from_proto(p), variant);
        }
    }
}
