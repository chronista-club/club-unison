/**
 * WebSocket Mux frame codec の Small テスト。
 *
 * wire 仕様は Rust `network/websocket.rs` と byte 互換
 * (= `design/websocket-mux.md`)。
 */

import { describe, expect, it } from "vitest";
import {
	MAX_MUX_FRAME_SIZE,
	MUX_TAG,
	MuxProtocolError,
	decodeMuxFrame,
	encodeDatagramFrame,
	encodeStreamFrame,
} from "../../src/transport/websocket_mux.js";

describe("encodeStreamFrame", () => {
	it("OPEN は [0x01, id u32 BE] の 5 byte", () => {
		expect(encodeStreamFrame(MUX_TAG.OPEN, 2)).toEqual(
			new Uint8Array([0x01, 0, 0, 0, 2]),
		);
	});

	it("DATA は header の後ろに payload を続ける (id は big-endian)", () => {
		expect(
			encodeStreamFrame(MUX_TAG.DATA, 0x01020304, new Uint8Array([9, 8])),
		).toEqual(new Uint8Array([0x02, 1, 2, 3, 4, 9, 8]));
	});

	it("u32 の上端 id も表現できる", () => {
		expect(encodeStreamFrame(MUX_TAG.FIN, 0xffffffff)).toEqual(
			new Uint8Array([0x03, 0xff, 0xff, 0xff, 0xff]),
		);
	});
});

describe("encodeDatagramFrame", () => {
	it("[0x05, ...payload] (= stream id を持たない)", () => {
		expect(encodeDatagramFrame(new Uint8Array([7, 1]))).toEqual(
			new Uint8Array([0x05, 7, 1]),
		);
	});
});

describe("decodeMuxFrame", () => {
	it("各 tag を往復できる", () => {
		expect(decodeMuxFrame(encodeStreamFrame(MUX_TAG.OPEN, 4))).toEqual({
			type: "open",
			streamId: 4,
		});
		expect(
			decodeMuxFrame(encodeStreamFrame(MUX_TAG.DATA, 1, new Uint8Array([5]))),
		).toEqual({ type: "data", streamId: 1, payload: new Uint8Array([5]) });
		expect(decodeMuxFrame(encodeStreamFrame(MUX_TAG.FIN, 3))).toEqual({
			type: "fin",
			streamId: 3,
		});
		expect(decodeMuxFrame(encodeStreamFrame(MUX_TAG.STOP, 3))).toEqual({
			type: "stop",
			streamId: 3,
		});
		expect(decodeMuxFrame(encodeDatagramFrame(new Uint8Array([1])))).toEqual({
			type: "datagram",
			payload: new Uint8Array([1]),
		});
	});

	it("空 frame は MuxProtocolError", () => {
		expect(() => decodeMuxFrame(new Uint8Array([]))).toThrow(MuxProtocolError);
	});

	it("未知の tag は MuxProtocolError", () => {
		expect(() => decodeMuxFrame(new Uint8Array([0x7f, 0, 0, 0, 0]))).toThrow(
			/unknown frame tag 0x7f/,
		);
	});

	it("header が欠けた stream frame は MuxProtocolError", () => {
		expect(() => decodeMuxFrame(new Uint8Array([0x01, 0, 0]))).toThrow(
			MuxProtocolError,
		);
	});

	it("OPEN / FIN / STOP に余分な byte があれば MuxProtocolError", () => {
		expect(() =>
			decodeMuxFrame(new Uint8Array([0x01, 0, 0, 0, 1, 0xaa])),
		).toThrow(MuxProtocolError);
	});

	it("上限を超える frame は MuxProtocolError", () => {
		expect(() =>
			decodeMuxFrame(new Uint8Array(MAX_MUX_FRAME_SIZE + 1).fill(0x02)),
		).toThrow(/exceeds/);
	});

	it("MuxProtocolError は protocol category", () => {
		try {
			decodeMuxFrame(new Uint8Array([]));
			expect.unreachable();
		} catch (err) {
			expect((err as MuxProtocolError).category).toBe("protocol");
		}
	});
});
