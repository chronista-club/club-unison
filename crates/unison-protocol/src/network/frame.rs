//! Typed-frame の wire I/O。
//!
//! type tag 付き typed フレーム ([`read_typed_frame`] / [`write_typed_frame`]) の
//! 読み書きを提供する。 `quinn::RecvStream` / `quinn::SendStream` のみならず WebTransport
//! のストリームでも使えるよう、 `AsyncRead` / `AsyncWrite` でジェネリック化されて
//! いる (= transport 非依存)。

use anyhow::{Context, Result};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::ProtocolMessage;

/// Maximum message size for QUIC streams (8MB)
const MAX_MESSAGE_SIZE: usize = 8 * 1024 * 1024;

/// payload が届く前に確保する buffer の上限 (8 KiB)
const INITIAL_PAYLOAD_CAPACITY: usize = 8 * 1024;

/// フレームタイプタグ
pub const FRAME_TYPE_PROTOCOL: u8 = 0x00;
pub const FRAME_TYPE_RAW: u8 = 0x01;

/// Channel open ack の method 名 (= Phase 6c)。
///
/// クライアントが `__channel:{name}` open frame を送ると、 サーバーは登録済み
/// channel を lookup し、 同 stream へこの method の `ProtocolMessage` を 1 本返す:
/// - **accept**: `msg_type = Response`、 `id` = open request の id、 payload `{}`
/// - **nack** (= channel-not-found): `msg_type = Error`、 同 `id`、
///   payload `{"error":"channel-not-found","channel":"{name}"}`
///
/// `id` が open request と一致するため、 クライアントは自分の open request に
/// 相関させられる。 `__identity` と同じ `__`-prefix の特殊 method であり、 新しい
/// typed frame type は追加しない (= 既存 wire layout は不変、 additive)。
pub const CHANNEL_ACK_METHOD: &str = "__channel_ack";

/// Typed フレーム — type tag 付きの読み書き
/// フォーマット: [4 bytes: length][1 byte: type tag][payload]
/// length は type tag + payload の合計バイト数
///
/// Typed フレームの読み取り — type tag とペイロードを返す
pub async fn read_typed_frame<R: AsyncRead + Unpin + ?Sized>(
    recv: &mut R,
) -> Result<(u8, bytes::Bytes)> {
    let mut len_buf = [0u8; 4];
    recv.read_exact(&mut len_buf)
        .await
        .context("Failed to read frame length")?;
    let total_len = u32::from_be_bytes(len_buf) as usize;
    if total_len == 0 {
        return Err(anyhow::anyhow!("Empty frame"));
    }
    if total_len > MAX_MESSAGE_SIZE {
        return Err(anyhow::anyhow!("Frame too large: {} bytes", total_len));
    }

    // type tag を読む
    let mut type_buf = [0u8; 1];
    recv.read_exact(&mut type_buf)
        .await
        .context("Failed to read frame type tag")?;
    let frame_type = type_buf[0];

    // payload を読む
    let payload_len = total_len - 1;
    // length は peer の自己申告なので、 その分を先に確保しない。 届いた量に応じて伸ばす
    // (= 5 bytes のヘッダだけで 8 MiB を確保させられない)。
    let mut data = Vec::with_capacity(payload_len.min(INITIAL_PAYLOAD_CAPACITY));
    let read_len = recv
        .take(payload_len as u64)
        .read_to_end(&mut data)
        .await
        .context("Failed to read frame payload")?;
    if read_len != payload_len {
        return Err(anyhow::anyhow!(
            "Failed to read frame payload: unexpected EOF ({} of {} bytes)",
            read_len,
            payload_len
        ));
    }
    Ok((frame_type, bytes::Bytes::from(data)))
}

/// Typed フレームの書き込み
pub async fn write_typed_frame<W: AsyncWrite + Unpin + ?Sized>(
    send: &mut W,
    frame_type: u8,
    data: &[u8],
) -> Result<()> {
    // read 側と対称な上限。 これが無いと data.len() >= 4GiB で `as u32` が silently
    // truncate し、 wire 上の length prefix が実データ長と食い違って frame が壊れる。
    if 1 + data.len() > MAX_MESSAGE_SIZE {
        return Err(anyhow::anyhow!(
            "Frame too large to write: {} bytes (max {})",
            data.len(),
            MAX_MESSAGE_SIZE
        ));
    }
    let total_len = (1 + data.len()) as u32;
    send.write_all(&total_len.to_be_bytes())
        .await
        .context("Failed to write frame length")?;
    send.write_all(&[frame_type])
        .await
        .context("Failed to write frame type tag")?;
    send.write_all(data)
        .await
        .context("Failed to write frame payload")?;
    Ok(())
}

/// Channel open ack / nack を 1 本の typed protocol frame として送信する (= Phase 6c)。
///
/// `accepted == true` なら [`MessageType::Response`] の `open_ack`、 `false` なら
/// [`MessageType::Error`] の nack (= payload に `channel-not-found`) を `send`
/// ストリームへ書き出す。 `request_id` は open request の id を引き継ぎ、
/// クライアントが自分の open と相関できるようにする。
///
/// [`MessageType::Response`]: super::MessageType::Response
/// [`MessageType::Error`]: super::MessageType::Error
pub(crate) async fn write_channel_ack<W: AsyncWrite + Unpin + ?Sized>(
    send: &mut W,
    request_id: u64,
    accepted: bool,
    channel_name: &str,
) -> Result<()> {
    use super::MessageType;

    let (msg_type, payload) = if accepted {
        (MessageType::Response, serde_json::json!({}))
    } else {
        (
            MessageType::Error,
            serde_json::json!({
                "error": "channel-not-found",
                "channel": channel_name,
            }),
        )
    };
    let msg = ProtocolMessage::new_with_json(
        request_id,
        CHANNEL_ACK_METHOD.to_string(),
        msg_type,
        payload,
    )
    .map_err(|e| anyhow::anyhow!("Failed to build open_ack message: {}", e))?;
    let frame = msg
        .into_frame()
        .map_err(|e| anyhow::anyhow!("Failed to encode open_ack frame: {}", e))?;
    write_typed_frame(send, FRAME_TYPE_PROTOCOL, &frame.to_bytes()).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn write_typed_frame_rejects_oversized() {
        // read 側の上限と対称: MAX_MESSAGE_SIZE 超は書き込み拒否し、 何も書かない
        let mut sink: Vec<u8> = Vec::new();
        let too_big = vec![0u8; MAX_MESSAGE_SIZE];
        let res = write_typed_frame(&mut sink, FRAME_TYPE_RAW, &too_big).await;
        assert!(res.is_err(), "8MB 超の frame は書き込み拒否されるべき");
        assert!(sink.is_empty(), "拒否時は length prefix すら書かないべき");
    }

    #[tokio::test]
    async fn write_then_read_typed_frame_round_trip() {
        let payload = b"hello frame";
        let mut buf: Vec<u8> = Vec::new();
        write_typed_frame(&mut buf, FRAME_TYPE_RAW, payload)
            .await
            .unwrap();
        let mut cursor = std::io::Cursor::new(buf);
        let (tag, got) = read_typed_frame(&mut cursor).await.unwrap();
        assert_eq!(tag, FRAME_TYPE_RAW);
        assert_eq!(&got[..], payload);
    }

    /// 用意した bytes を渡し切ったら `pending` (= 続きを送らない peer) か EOF になる reader。
    /// 1 回の read で差し出された buffer の最大長を記録する (= 確保量の観測点)。
    struct ProbeReader {
        data: std::io::Cursor<Vec<u8>>,
        stall_at_end: bool,
        max_offered: usize,
    }

    impl ProbeReader {
        /// `total_len` を宣言し、 payload は `arrived` bytes だけ届ける。
        fn new(total_len: usize, arrived: usize, stall_at_end: bool) -> Self {
            let mut data = (total_len as u32).to_be_bytes().to_vec();
            data.push(FRAME_TYPE_PROTOCOL);
            data.resize(5 + arrived, 0xAB);
            Self {
                data: std::io::Cursor::new(data),
                stall_at_end,
                max_offered: 0,
            }
        }
    }

    impl AsyncRead for ProbeReader {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            self.max_offered = self.max_offered.max(buf.remaining());
            let at_end = self.data.position() == self.data.get_ref().len() as u64;
            if at_end && self.stall_at_end {
                return std::task::Poll::Pending;
            }
            std::pin::Pin::new(&mut self.data).poll_read(cx, buf)
        }
    }

    /// F-04: 8 MiB を宣言するヘッダだけを送って黙る peer に、 8 MiB を確保しない。
    #[tokio::test(start_paused = true)]
    async fn declared_length_alone_does_not_allocate() {
        let mut reader = ProbeReader::new(MAX_MESSAGE_SIZE, 0, true);
        let waited = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            read_typed_frame(&mut reader),
        )
        .await;
        assert!(waited.is_err(), "payload が来ないうちは待ち続けるべき");
        assert!(
            reader.max_offered <= INITIAL_PAYLOAD_CAPACITY,
            "ヘッダだけで {} bytes の buffer を用意した",
            reader.max_offered
        );
    }

    /// buffer の伸びは届いた量に見合う (= 100 KiB 届いただけで 8 MiB にならない)。
    #[tokio::test]
    async fn buffer_grows_with_arrived_bytes() {
        let arrived = 100 * 1024;
        let mut reader = ProbeReader::new(MAX_MESSAGE_SIZE, arrived, false);
        read_typed_frame(&mut reader)
            .await
            .expect_err("途中で終わった");
        assert!(
            reader.max_offered <= 2 * arrived,
            "{arrived} bytes の到着に対し {} bytes の buffer を用意した",
            reader.max_offered
        );
    }

    /// 宣言より短く終わった frame は、 どこで切れても Err (= 短い payload を返さない)。
    #[tokio::test]
    async fn truncated_payload_is_an_error() {
        for (total_len, arrived) in [(2, 0), (101, 99), (MAX_MESSAGE_SIZE, 0), (20_000, 8 * 1024)] {
            let mut reader = ProbeReader::new(total_len, arrived, false);
            let err = read_typed_frame(&mut reader)
                .await
                .expect_err("途中 EOF は Err であるべき");
            assert!(
                format!("{err:#}").contains("Failed to read frame payload"),
                "{err:#}"
            );
        }
    }

    /// 境界長の往復。 後続 frame を食い込まず、 frame が揃えば EOF を待たずに返る
    /// (= 開いたままの stream で止まらない)。
    #[tokio::test]
    async fn boundary_payloads_round_trip_on_an_open_stream() {
        for len in [
            0,
            1,
            31,
            8 * 1024 - 1,
            8 * 1024,
            8 * 1024 + 1,
            MAX_MESSAGE_SIZE - 1,
        ] {
            let payload: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            let mut data = Vec::new();
            write_typed_frame(&mut data, FRAME_TYPE_RAW, &payload)
                .await
                .unwrap();
            write_typed_frame(&mut data, FRAME_TYPE_PROTOCOL, b"next")
                .await
                .unwrap();
            let mut reader = ProbeReader {
                data: std::io::Cursor::new(data),
                stall_at_end: true,
                max_offered: 0,
            };
            let (tag, got) = read_typed_frame(&mut reader).await.unwrap();
            assert_eq!(tag, FRAME_TYPE_RAW);
            assert!(got == payload, "len = {len} で payload が変わった");
            let (tag, got) = read_typed_frame(&mut reader).await.unwrap();
            assert_eq!((tag, &got[..]), (FRAME_TYPE_PROTOCOL, &b"next"[..]));
        }
    }

    /// 長さ 0 と上限超の宣言は、 payload を読む前に断る。
    #[tokio::test]
    async fn invalid_declared_lengths_are_rejected() {
        for total_len in [0, MAX_MESSAGE_SIZE + 1, u32::MAX as usize] {
            let mut reader = ProbeReader::new(total_len, 0, true);
            read_typed_frame(&mut reader)
                .await
                .expect_err("不正な長さは Err であるべき");
        }
    }
}
