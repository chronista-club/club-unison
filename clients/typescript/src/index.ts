/**
 * @chronista-club/unison-client — TS SDK public entry
 *
 * `transport/` / `channel/` / `codec/` / `wire/` / `error/` の public surface を
 * ここから re-export する。 API contract は `design/typescript-client-api.md`。
 */

// === Phase 5: error category framework (UNS-15) ===
export type { ErrorCategory } from "./error/category.js";
export { ERROR_CATEGORIES } from "./error/category.js";

// === Phase 2b: transport === (= 実装中)
export type {
	BidiStream,
	Connection,
	ConnectionEvent,
	ConnectOptions,
	Transport,
	TrustMode,
} from "./transport/types.js";
export {
	TransportFallbackError,
	UnisonTransportError,
	WebSocketUnsupportedError,
	WebTransportUnsupportedError,
} from "./transport/errors.js";
export {
	WebTransportClient,
	WebTransportConnection,
	// transport-level の低レベル connect (= URL 直結、 facade を介さない)。
	// caller-facing entry は client.ts の `connect` (下記参照)。
	connect as connectTransport,
} from "./transport/web_transport.js";
// WebSocket Mux (= WebTransport 非対応ブラウザ / UDP 遮断環境向けの経路)
export {
	WebSocketConnection,
	WebSocketTransport,
	connect as connectWebSocket,
} from "./transport/websocket_transport.js";
export {
	MuxProtocolError,
	WEBSOCKET_SUBPROTOCOL,
} from "./transport/websocket_mux.js";

// === Phase 2c: channel ===
export type {
	ChannelMeta,
	ChannelPayload,
	ChannelTypeMap,
	DatagramChannel,
	DatagramChannelMeta,
	EventName,
	EventPayload,
	EventType,
	RequestName,
	RequestType,
	ResponseType,
	UnisonChannel,
} from "./channel/types.js";
export { UnisonChannelImpl } from "./channel/unison_channel.js";
export { DatagramChannelImpl } from "./channel/datagram_channel.js";
export { DatagramDispatcher, DispatcherInner } from "./channel/dispatcher.js";

// === v1.4.0: connection-level auth ===
export {
	AUTH_CHANNEL_META,
	AUTH_CHANNEL_NAME,
	AUTHENTICATE_METHOD,
	toAuthenticateRequest,
} from "./channel/auth.js";
export type { AuthResult, AuthenticateRequest } from "./channel/auth.js";

// === Phase 6b: Rust-compatible wire format ===
export {
	FRAME_TYPE_PROTOCOL,
	FRAME_TYPE_RAW,
	decodeTypedFrame,
	encodeProtocolFrame,
	encodeRawFrame,
	readFrames,
} from "./channel/frame.js";
export type { DecodedFrame } from "./channel/frame.js";
// channel 実装 util (= dogfood signal #1: 範の写経で internal copy させない)
export { AsyncQueue } from "./channel/async_queue.js";
export { encodeVarint } from "./channel/varint.js";
export { decodePacket, encodePacket } from "./wire/packet.js";
export type { DecodedPacket, PacketOptions } from "./wire/packet.js";
export {
	PACKET_VERSION,
	decodePacketHeader,
	encodePacketHeader,
	newPacketHeader,
} from "./wire/packet_header.js";
export type { PacketHeader } from "./wire/packet_header.js";
export {
	MSG_TYPE_ERROR,
	MSG_TYPE_EVENT,
	MSG_TYPE_REQUEST,
	MSG_TYPE_RESPONSE,
	decodeProtocolMessage,
	encodeProtocolMessage,
	messageTypeName,
	messageTypeValue,
} from "./wire/protocol_message.js";
export type {
	MessageTypeName,
	ProtocolMessage,
} from "./wire/protocol_message.js";

// === Phase 6b: identity handshake ===
export {
	DEFAULT_IDENTITY_TIMEOUT_MS,
	performIdentityHandshake,
	readIdentity,
} from "./channel/identity.js";
export type {
	ChannelDirection,
	ChannelInfo,
	ChannelStatus,
	ServerIdentity,
} from "./channel/identity.js";

// === Phase 2d: codec ===
export type { Codec, CodecFormat } from "./codec/codec.js";
export { CodecError } from "./codec/codec.js";
export { JsonCodec } from "./codec/json_codec.js";
export { ProtoCodec } from "./codec/proto_codec.js";

// === Top-level API === (= Phase 3b、 UnisonClient facade)
// `connect` が caller-facing の primary entry (= design §3.1/§4.1)。
export type { UnisonConnectOptions } from "./client.js";
export {
	DEFAULT_WEBTRANSPORT_TIMEOUT_MS,
	UnisonClient,
	connect,
} from "./client.js";

// SDK version (= package.json と同期)
export const VERSION = "1.2.0";
