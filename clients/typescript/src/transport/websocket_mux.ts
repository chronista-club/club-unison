/**
 * WebSocket Mux の wire 仕様 (= frame codec と仕様定数)。
 *
 * WebSocket の Binary メッセージ 1 件 = Mux frame 1 件。 先頭 1 byte が tag:
 *
 * | tag    | 名前          | 形                                  |
 * |--------|---------------|-------------------------------------|
 * | `0x01` | `STREAM_OPEN` | `[0x01, id: u32 BE]`                |
 * | `0x02` | `STREAM_DATA` | `[0x02, id: u32 BE, ...payload]`    |
 * | `0x03` | `STREAM_FIN`  | `[0x03, id: u32 BE]`                |
 * | `0x04` | `STREAM_STOP` | `[0x04, id: u32 BE]`                |
 * | `0x05` | `DATAGRAM`    | `[0x05, ...payload]`                |
 *
 * stream id は RFC 9000 の偶奇に倣い client 開設 = 偶数、 server 開設 = 奇数。
 * Rust `crates/unison-protocol/src/network/websocket.rs` と byte 互換
 * (= 設計: `design/websocket-mux.md`)。
 */

import { UnisonTransportError } from "./errors.js";

/** handshake で合意する subprotocol (= Rust `WEBSOCKET_SUBPROTOCOL`) */
export const WEBSOCKET_SUBPROTOCOL = "unison-mux.v1";

/** Mux frame の tag */
export const MUX_TAG = {
	OPEN: 0x01,
	DATA: 0x02,
	FIN: 0x03,
	STOP: 0x04,
	DATAGRAM: 0x05,
} as const;

/** stream 系 frame の tag */
export type StreamTag =
	| typeof MUX_TAG.OPEN
	| typeof MUX_TAG.DATA
	| typeof MUX_TAG.FIN
	| typeof MUX_TAG.STOP;

/** 受信 frame 1 件の上限 (= header 込み、 Rust `MAX_MUX_FRAME_SIZE`) */
export const MAX_MUX_FRAME_SIZE = 1024 * 1024;

/** datagram payload の上限 (= Rust `MAX_DATAGRAM_SIZE`) */
export const MAX_DATAGRAM_SIZE = 64 * 1024;

/** 送信時に 1 つの `STREAM_DATA` へ詰める payload の上限 */
export const MAX_DATA_CHUNK = 64 * 1024;

/**
 * peer が同時に開いておける stream 数 (= 超過分は STOP + FIN で拒否)。
 * Unison raw QUIC の `max_concurrent_bidi_streams` (1000) と同じ。
 */
export const MAX_CONCURRENT_PEER_STREAMS = 1000;

/** stream 1 本あたりの未読受信バッファの上限 (= 超えたらその stream を reset) */
export const STREAM_RECV_BUFFER_LIMIT = 16 * 1024 * 1024;

/**
 * 受信 chunk 1 件ごとに上乗せして計上する管理コスト (byte、 Rust と同値)。
 * payload だけを数えると、 1 byte の DATA の洪水で chunk ごとの object /
 * ArrayBuffer 分だけ実メモリが計上を大きく超える。
 */
export const RECV_CHUNK_OVERHEAD = 256;

/**
 * 接続全体の未読受信バッファの上限 (= 超えたら接続を閉じる、 Rust と同値)。
 * stream 上限だけだと、 1000 本 × 16 MiB まで溜められてしまう。
 */
export const CONNECTION_RECV_BUFFER_LIMIT = 64 * 1024 * 1024;

/** stream 系 frame の header 長 (= tag 1 byte + id 4 byte) */
const STREAM_HEADER = 5;

/** decode 済みの Mux frame */
export type MuxFrame =
	| { type: "open"; streamId: number }
	| { type: "data"; streamId: number; payload: Uint8Array }
	| { type: "fin"; streamId: number }
	| { type: "stop"; streamId: number }
	| { type: "datagram"; payload: Uint8Array };

/** peer が Mux の wire 仕様に違反した (= 接続ごと閉じる) */
export class MuxProtocolError extends UnisonTransportError {
	constructor(message: string) {
		super(`websocket mux protocol violation: ${message}`, "protocol");
	}
}

/** stream 系 frame を組む */
export function encodeStreamFrame(
	tag: StreamTag,
	streamId: number,
	payload?: Uint8Array,
): Uint8Array<ArrayBuffer> {
	const len = payload?.byteLength ?? 0;
	const frame = new Uint8Array(STREAM_HEADER + len);
	frame[0] = tag;
	new DataView(frame.buffer).setUint32(1, streamId, false);
	if (payload !== undefined) frame.set(payload, STREAM_HEADER);
	return frame;
}

/** datagram frame を組む */
export function encodeDatagramFrame(
	payload: Uint8Array,
): Uint8Array<ArrayBuffer> {
	const frame = new Uint8Array(1 + payload.byteLength);
	frame[0] = MUX_TAG.DATAGRAM;
	frame.set(payload, 1);
	return frame;
}

/**
 * 受信した Binary メッセージ 1 件を decode する。
 *
 * 空 / 上限超過 / 未知の tag / header 欠け / 余分な byte は `MuxProtocolError`。
 * `payload` は入力の view (= copy しない)。
 */
export function decodeMuxFrame(bytes: Uint8Array): MuxFrame {
	if (bytes.byteLength === 0) throw new MuxProtocolError("empty frame");
	if (bytes.byteLength > MAX_MUX_FRAME_SIZE) {
		throw new MuxProtocolError(
			`frame of ${bytes.byteLength} bytes exceeds the ${MAX_MUX_FRAME_SIZE} byte limit`,
		);
	}
	const tag = bytes[0] as number;
	if (tag === MUX_TAG.DATAGRAM) {
		return { type: "datagram", payload: bytes.subarray(1) };
	}
	const hex = `0x${tag.toString(16).padStart(2, "0")}`;
	if (tag < MUX_TAG.OPEN || tag > MUX_TAG.STOP) {
		throw new MuxProtocolError(`unknown frame tag ${hex}`);
	}
	if (bytes.byteLength < STREAM_HEADER) {
		throw new MuxProtocolError(`truncated frame (tag ${hex})`);
	}
	const streamId = new DataView(
		bytes.buffer,
		bytes.byteOffset,
		bytes.byteLength,
	).getUint32(1, false);
	if (tag === MUX_TAG.DATA) {
		return { type: "data", streamId, payload: bytes.subarray(STREAM_HEADER) };
	}
	if (bytes.byteLength !== STREAM_HEADER) {
		throw new MuxProtocolError(
			`tag ${hex} must be exactly ${STREAM_HEADER} bytes`,
		);
	}
	switch (tag) {
		case MUX_TAG.OPEN:
			return { type: "open", streamId };
		case MUX_TAG.FIN:
			return { type: "fin", streamId };
		default:
			return { type: "stop", streamId };
	}
}
