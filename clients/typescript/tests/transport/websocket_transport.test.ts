/**
 * `WebSocketConnection` / WebSocket transport の Small テスト。
 *
 * 実 socket は使わず、 `globalThis.WebSocket` を `FakeWebSocket` に差し替える。
 * test は server 役として Mux frame を 1 件ずつ手で流し込み、 SDK が送った frame
 * を decode して検証する (= wire 仕様と SDK の振る舞いを byte 単位で見る)。
 */

import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type {
	BidiStream,
	Connection,
	ConnectionEvent,
} from "../../src/transport/types.js";
import {
	UnisonTransportError,
	WebSocketUnsupportedError,
} from "../../src/transport/errors.js";
import {
	MAX_CONCURRENT_PEER_STREAMS,
	MAX_DATAGRAM_SIZE,
	MAX_DATA_CHUNK,
	MUX_TAG,
	CONNECTION_RECV_BUFFER_LIMIT,
	RECV_CHUNK_OVERHEAD,
	STREAM_RECV_BUFFER_LIMIT,
	WEBSOCKET_SUBPROTOCOL,
	decodeMuxFrame,
	encodeDatagramFrame,
	encodeStreamFrame,
	type MuxFrame,
} from "../../src/transport/websocket_mux.js";
import {
	WebSocketConnection,
	WebSocketTransport,
	connect,
} from "../../src/transport/websocket_transport.js";

class FakeCloseEvent extends Event {
	constructor(
		readonly code: number,
		readonly reason: string,
		readonly wasClean: boolean,
	) {
		super("close");
	}
}

/** browser `WebSocket` の振る舞いを最小限なぞる fake (= test が server 役) */
class FakeWebSocket extends EventTarget {
	static instances: FakeWebSocket[] = [];

	readonly url: string;
	readonly protocols: string[];
	binaryType = "blob";
	readyState = 0;
	protocol = "";
	bufferedAmount = 0;
	readonly sent: Uint8Array[] = [];
	readonly closeCalls: {
		code: number | undefined;
		reason: string | undefined;
	}[] = [];

	constructor(url: string, protocols?: string | string[]) {
		super();
		this.url = url;
		this.protocols = protocols === undefined ? [] : [protocols].flat();
		FakeWebSocket.instances.push(this);
	}

	send(data: Uint8Array): void {
		if (this.readyState !== 1) throw new Error("InvalidStateError: not open");
		this.sent.push(new Uint8Array(data));
	}

	close(code?: number, reason?: string): void {
		// browser は 1000 と 3000-4999 以外の code を拒否する (= InvalidAccessError)
		if (code !== undefined && code !== 1000 && (code < 3000 || code > 4999)) {
			throw new Error(`InvalidAccessError: close code ${code}`);
		}
		this.closeCalls.push({ code, reason });
		if (this.readyState >= 2) return;
		this.readyState = 2;
		queueMicrotask(() => this.serverClose(code ?? 1005, reason ?? "", true));
	}

	// ── server 役の操作 ──

	accept(protocol = WEBSOCKET_SUBPROTOCOL): void {
		this.readyState = 1;
		this.protocol = protocol;
		this.dispatchEvent(new Event("open"));
	}

	fail(): void {
		this.dispatchEvent(new Event("error"));
		this.serverClose(1006, "", false);
	}

	deliver(frame: Uint8Array): void {
		this.dispatchEvent(
			new MessageEvent("message", { data: frame.slice().buffer }),
		);
	}

	deliverText(text: string): void {
		this.dispatchEvent(new MessageEvent("message", { data: text }));
	}

	serverClose(code: number, reason: string, wasClean: boolean): void {
		if (this.readyState === 3) return;
		this.readyState = 3;
		this.dispatchEvent(new FakeCloseEvent(code, reason, wasClean));
	}

	frames(): MuxFrame[] {
		return this.sent.map((f) => decodeMuxFrame(f));
	}
}

function lastSocket(): FakeWebSocket {
	const ws = FakeWebSocket.instances.at(-1);
	if (ws === undefined) throw new Error("no WebSocket was constructed");
	return ws;
}

/** connect を開始し、 fake socket を accept して確立済み connection を得る */
async function open(url = "ws://localhost:4440/unison"): Promise<{
	conn: Connection;
	ws: FakeWebSocket;
}> {
	const pending = connect(url, { url });
	const ws = lastSocket();
	ws.accept();
	return { conn: await pending, ws };
}

/** microtask / timer を一巡させる */
const tick = (ms = 0) => new Promise((r) => setTimeout(r, ms));

async function readAll(stream: BidiStream): Promise<Uint8Array> {
	const chunks: Uint8Array[] = [];
	for await (const chunk of stream.readable) chunks.push(chunk);
	const out = new Uint8Array(chunks.reduce((n, c) => n + c.byteLength, 0));
	let off = 0;
	for (const c of chunks) {
		out.set(c, off);
		off += c.byteLength;
	}
	return out;
}

async function collectEvents(conn: Connection): Promise<ConnectionEvent[]> {
	const out: ConnectionEvent[] = [];
	for await (const ev of conn.events()) out.push(ev);
	return out;
}

beforeEach(() => {
	FakeWebSocket.instances = [];
	vi.stubGlobal("WebSocket", FakeWebSocket);
});

afterEach(() => {
	vi.unstubAllGlobals();
});

describe("connect (WebSocket)", () => {
	it("subprotocol を提示し arraybuffer で受け、 open で確立する", async () => {
		const { conn, ws } = await open();
		expect(conn).toBeInstanceOf(WebSocketConnection);
		expect(ws.protocols).toEqual([WEBSOCKET_SUBPROTOCOL]);
		expect(ws.binaryType).toBe("arraybuffer");
	});

	it("WebSocketTransport.connect も同じ経路で確立する", async () => {
		const pending = new WebSocketTransport().connect({
			url: "wss://example.com/unison",
		});
		lastSocket().accept();
		await expect(pending).resolves.toBeInstanceOf(WebSocketConnection);
	});

	it("server が subprotocol に合意しなければ reject して socket を閉じる", async () => {
		const pending = connect("ws://localhost:1/x");
		const ws = lastSocket();
		ws.accept("");
		await expect(pending).rejects.toThrow(/subprotocol/);
		expect(ws.closeCalls.length).toBe(1);
	});

	it("open 前に失敗したら transport error で reject", async () => {
		const pending = connect("ws://localhost:1/x");
		lastSocket().fail();
		await expect(pending).rejects.toBeInstanceOf(UnisonTransportError);
	});

	it("非 loopback への平文 ws:// は拒否する (= credential を平文で流さない)", async () => {
		await expect(connect("ws://example.com/unison")).rejects.toThrow(
			/restricted to localhost/,
		);
		expect(FakeWebSocket.instances).toHaveLength(0);
	});

	it("loopback (IPv6 含む) への ws:// と任意 host への wss:// は許可する", async () => {
		for (const url of [
			"ws://[::1]:4440/u",
			"ws://127.0.0.1:4440/u",
			"wss://hub.example.com/u",
		]) {
			const pending = connect(url);
			lastSocket().accept();
			await expect(pending).resolves.toBeInstanceOf(WebSocketConnection);
		}
	});

	it("ws / wss 以外の scheme は拒否する", async () => {
		await expect(connect("https://localhost/unison")).rejects.toThrow(
			/ws:\/\/ or wss:\/\//,
		);
	});

	it("WebSocket が無い環境では WebSocketUnsupportedError", async () => {
		vi.stubGlobal("WebSocket", undefined);
		await expect(connect("ws://localhost/u")).rejects.toBeInstanceOf(
			WebSocketUnsupportedError,
		);
	});

	it("open 前の abort で reject し socket を閉じる", async () => {
		const ctrl = new AbortController();
		const pending = connect("ws://localhost/u", {
			url: "ws://localhost/u",
			signal: ctrl.signal,
		});
		const ws = lastSocket();
		ctrl.abort(new Error("user aborted"));
		await expect(pending).rejects.toThrow("user aborted");
		expect(ws.closeCalls.length).toBe(1);
	});

	it("確立後の abort は connection を閉じる (= kill-switch)", async () => {
		const ctrl = new AbortController();
		const pending = connect("ws://localhost/u", {
			url: "ws://localhost/u",
			signal: ctrl.signal,
		});
		lastSocket().accept();
		const conn = await pending;
		const events = collectEvents(conn);
		ctrl.abort();
		const evs = await events;
		expect(evs.at(-1)?.type).toBe("disconnected");
	});
});

describe("streams", () => {
	it("client の open は偶数 id で OPEN を送り、 write は DATA、 close は FIN", async () => {
		const { conn, ws } = await open();
		const s0 = await conn.openBidiStream();
		await conn.openBidiStream();

		const writer = s0.writable.getWriter();
		await writer.write(new Uint8Array([1, 2, 3]));
		await writer.close();

		expect(ws.frames()).toEqual([
			{ type: "open", streamId: 0 },
			{ type: "open", streamId: 2 },
			{ type: "data", streamId: 0, payload: new Uint8Array([1, 2, 3]) },
			{ type: "fin", streamId: 0 },
		]);
	});

	it("大きな write は MAX_DATA_CHUNK 単位に分割される", async () => {
		const { conn, ws } = await open();
		const s = await conn.openBidiStream();
		const big = new Uint8Array(MAX_DATA_CHUNK * 2 + 10).map((_, i) => i % 251);
		const writer = s.writable.getWriter();
		await writer.write(big);

		const data = ws.frames().filter((f) => f.type === "data");
		expect(
			data.map((f) => (f.type === "data" ? f.payload.byteLength : 0)),
		).toEqual([MAX_DATA_CHUNK, MAX_DATA_CHUNK, 10]);
	});

	it("server が開いた奇数 id の stream を accept し、 DATA → FIN で読み切れる", async () => {
		const { conn, ws } = await open();
		ws.deliver(encodeStreamFrame(MUX_TAG.OPEN, 1));
		ws.deliver(encodeStreamFrame(MUX_TAG.DATA, 1, new Uint8Array([7, 7])));
		ws.deliver(encodeStreamFrame(MUX_TAG.DATA, 1, new Uint8Array([8])));
		ws.deliver(encodeStreamFrame(MUX_TAG.FIN, 1));

		const stream = await conn.acceptBidiStream();
		expect(stream).toBeDefined();
		expect(await readAll(stream as BidiStream)).toEqual(
			new Uint8Array([7, 7, 8]),
		);
	});

	it("half-close: 自分が FIN した後も相手からの受信は続く", async () => {
		const { conn, ws } = await open();
		const s = await conn.openBidiStream();
		await s.writable.close();
		ws.deliver(encodeStreamFrame(MUX_TAG.DATA, 0, new Uint8Array([4, 2])));
		ws.deliver(encodeStreamFrame(MUX_TAG.FIN, 0));
		expect(await readAll(s)).toEqual(new Uint8Array([4, 2]));
	});

	it("STOP を受けた stream への write は失敗する", async () => {
		const { conn, ws } = await open();
		const s = await conn.openBidiStream();
		ws.deliver(encodeStreamFrame(MUX_TAG.STOP, 0));
		const writer = s.writable.getWriter();
		await expect(writer.write(new Uint8Array([1]))).rejects.toThrow(
			/stopped by peer/,
		);
	});

	it("readable を cancel すると STOP を送る", async () => {
		const { conn, ws } = await open();
		const s = await conn.openBidiStream();
		await s.readable.cancel();
		expect(ws.frames().at(-1)).toEqual({ type: "stop", streamId: 0 });
	});

	it("close() は reader が lock 中でも受信を終わらせ (= 未読破棄のエラー)、 FIN と STOP を送る", async () => {
		const { conn, ws } = await open();
		const s = await conn.openBidiStream();
		const reading = readAll(s); // readable を lock したまま待つ
		await tick();
		await s.close();
		await expect(reading).rejects.toThrow(/stopped locally/);
		const tail = ws.frames().slice(-2);
		expect(tail).toContainEqual({ type: "fin", streamId: 0 });
		expect(tail).toContainEqual({ type: "stop", streamId: 0 });
	});

	it("未読バッファが上限を超えた stream は reset され STOP が送られる", async () => {
		const { conn, ws } = await open();
		const s = await conn.openBidiStream();
		const chunk = new Uint8Array(1024 * 1024 - 5);
		const n = Math.floor(STREAM_RECV_BUFFER_LIMIT / chunk.byteLength) + 1;
		for (let i = 0; i < n; i++)
			ws.deliver(encodeStreamFrame(MUX_TAG.DATA, 0, chunk));
		expect(ws.frames().at(-1)).toEqual({ type: "stop", streamId: 0 });
		await expect(readAll(s)).rejects.toThrow(/receive buffer/);
	});

	it("同時開設上限を超えた server stream は STOP + FIN で拒否し、 接続は保つ", async () => {
		const { conn, ws } = await open();
		for (let i = 0; i < MAX_CONCURRENT_PEER_STREAMS; i++) {
			ws.deliver(encodeStreamFrame(MUX_TAG.OPEN, i * 2 + 1));
		}
		const over = MAX_CONCURRENT_PEER_STREAMS * 2 + 1;
		ws.deliver(encodeStreamFrame(MUX_TAG.OPEN, over));
		// STOP で server の write を止め、 FIN で server の read を解く
		expect(ws.frames().slice(-2)).toEqual([
			{ type: "stop", streamId: over },
			{ type: "fin", streamId: over },
		]);
		expect(await conn.acceptBidiStream()).toBeDefined();
	});

	it("送信バッファが詰まっている間 write は待ち、 はけたら送る (= backpressure)", async () => {
		const { conn, ws } = await open();
		const s = await conn.openBidiStream();
		ws.bufferedAmount = 64 * 1024 * 1024;
		const writer = s.writable.getWriter();
		let done = false;
		const writing = writer.write(new Uint8Array([1])).then(() => {
			done = true;
		});
		await tick(20);
		expect(done).toBe(false);
		ws.bufferedAmount = 0;
		await writing;
		expect(ws.frames().at(-1)).toEqual({
			type: "data",
			streamId: 0,
			payload: new Uint8Array([1]),
		});
	});
});

describe("datagrams", () => {
	it("送信は DATAGRAM frame、 受信は datagrams() に流れる", async () => {
		const { conn, ws } = await open();
		await conn.sendDatagram(new Uint8Array([7, 1]));
		expect(ws.sent.at(-1)).toEqual(new Uint8Array([0x05, 7, 1]));

		const it = conn.datagrams()[Symbol.asyncIterator]();
		ws.deliver(encodeDatagramFrame(new Uint8Array([9])));
		expect((await it.next()).value).toEqual(new Uint8Array([9]));
	});

	it("上限を超える datagram の送信は reject", async () => {
		const { conn } = await open();
		await expect(
			conn.sendDatagram(new Uint8Array(MAX_DATAGRAM_SIZE + 1)),
		).rejects.toThrow(/exceeds max size/);
	});
});

describe("connection lifecycle", () => {
	it("close() で 1000 を送り、 待機を全て解く", async () => {
		const { conn, ws } = await open();
		const s = await conn.openBidiStream();
		const reading = readAll(s);
		const accepting = conn.acceptBidiStream();
		const events = collectEvents(conn);

		await conn.close("bye");

		expect(ws.closeCalls[0]).toEqual({ code: 1000, reason: "bye" });
		await expect(accepting).resolves.toBeUndefined();
		await expect(reading).rejects.toThrow();
		expect(await events).toEqual([
			{ type: "connected", remoteAddr: "ws://localhost:4440/unison" },
			{ type: "disconnected", reason: "bye" },
		]);
		await expect(conn.openBidiStream()).rejects.toThrow();
	});

	it("server の正常 close は disconnected", async () => {
		const { conn, ws } = await open();
		const events = collectEvents(conn);
		ws.serverClose(1000, "server shutdown", true);
		expect((await events).at(-1)).toEqual({
			type: "disconnected",
			reason: "server shutdown",
		});
	});

	it("異常切断は error event", async () => {
		const { conn, ws } = await open();
		const events = collectEvents(conn);
		ws.fail();
		expect((await events).at(-1)?.type).toBe("error");
	});

	it("後発の events() 購読者には終端 event だけを replay する", async () => {
		const { conn } = await open();
		await conn.close();
		expect(await collectEvents(conn)).toEqual([
			{ type: "disconnected", reason: "closed by client" },
		]);
	});
});

describe("protocol violations (= 接続ごと閉じる)", () => {
	async function expectViolation(
		ws: FakeWebSocket,
		conn: Connection,
	): Promise<void> {
		const events = collectEvents(conn);
		const ev = (await events).at(-1);
		expect(ev?.type).toBe("error");
		expect(ws.closeCalls.at(-1)?.code).toBe(4002);
		await expect(conn.acceptBidiStream()).resolves.toBeUndefined();
	}

	it("server が偶数 id で OPEN したら違反", async () => {
		const { conn, ws } = await open();
		ws.deliver(encodeStreamFrame(MUX_TAG.OPEN, 2));
		await expectViolation(ws, conn);
	});

	it("id の再利用は違反", async () => {
		const { conn, ws } = await open();
		ws.deliver(encodeStreamFrame(MUX_TAG.OPEN, 3));
		ws.deliver(encodeStreamFrame(MUX_TAG.OPEN, 1));
		await expectViolation(ws, conn);
	});

	it("開かれていない stream への DATA は違反", async () => {
		const { conn, ws } = await open();
		ws.deliver(encodeStreamFrame(MUX_TAG.DATA, 5, new Uint8Array([1])));
		await expectViolation(ws, conn);
	});

	it("未知の tag は違反", async () => {
		const { conn, ws } = await open();
		ws.deliver(new Uint8Array([0x7f, 0, 0, 0, 0]));
		await expectViolation(ws, conn);
	});

	it("Text メッセージは違反", async () => {
		const { conn, ws } = await open();
		ws.deliverText("hello");
		await expectViolation(ws, conn);
	});

	it("閉じた stream への遅着 frame は無視する (= 違反ではない)", async () => {
		const { conn, ws } = await open();
		const s = await conn.openBidiStream();
		await s.close();
		ws.deliver(encodeStreamFrame(MUX_TAG.DATA, 0, new Uint8Array([1])));
		ws.deliver(encodeStreamFrame(MUX_TAG.FIN, 0));
		await tick();
		expect(ws.closeCalls).toHaveLength(0);
	});
});

describe("closing socket", () => {
	it("WebSocket が CLOSING の間の stream close は throw しない (= 制御 frame は best-effort)", async () => {
		const { conn, ws } = await open();
		const s = await conn.openBidiStream();
		ws.readyState = 2; // close event 前の CLOSING
		await expect(s.close()).resolves.toBeUndefined();
	});
});

describe("FIN idempotency", () => {
	it("writable.close() の後に BidiStream.close() しても FIN は 1 つだけ", async () => {
		const { conn, ws } = await open();
		const s = await conn.openBidiStream();
		await s.writable.close();
		await s.close();
		expect(ws.frames().filter((f) => f.type === "fin")).toHaveLength(1);
	});
});

describe("connection-wide receive cap", () => {
	/** 1 MiB 弱の DATA を n 本、 stream `id` へ流す */
	function flood(ws: FakeWebSocket, id: number, frames: number): void {
		const chunk = new Uint8Array(1024 * 1024 - 5);
		for (let i = 0; i < frames; i++) {
			ws.deliver(encodeStreamFrame(MUX_TAG.DATA, id, chunk));
		}
	}

	it("複数 stream に跨って未読が接続上限を超えたら接続ごと閉じる", async () => {
		const { conn, ws } = await open();
		const events = collectEvents(conn);
		// 各 stream は stream 上限未満、 合計は接続上限超え
		const perStream = Math.floor(STREAM_RECV_BUFFER_LIMIT / (1024 * 1024)) - 1;
		const streams = Math.ceil(CONNECTION_RECV_BUFFER_LIMIT / (perStream * 1024 * 1024)) + 1;
		for (let i = 0; i < streams; i++) {
			ws.deliver(encodeStreamFrame(MUX_TAG.OPEN, i * 2 + 1));
			flood(ws, i * 2 + 1, perStream);
		}
		expect((await events).at(-1)?.type).toBe("error");
		expect(ws.closeCalls.at(-1)?.code).toBe(4002);
	});

	it("読んだ分は接続上限の予算に戻る (= 読み続ける限り閉じない)", async () => {
		const { conn, ws } = await open();
		ws.deliver(encodeStreamFrame(MUX_TAG.OPEN, 1));
		const stream = (await conn.acceptBidiStream()) as BidiStream;
		const reader = stream.readable.getReader();
		const rounds = Math.ceil(CONNECTION_RECV_BUFFER_LIMIT / (8 * 1024 * 1024)) + 2;
		for (let r = 0; r < rounds; r++) {
			flood(ws, 1, 8);
			for (let i = 0; i < 8; i++) await reader.read();
		}
		expect(ws.closeCalls).toHaveLength(0);
	});

	it("FIN 後も未読は読み切れ、 読み切ってから EOF", async () => {
		const { conn, ws } = await open();
		ws.deliver(encodeStreamFrame(MUX_TAG.OPEN, 1));
		ws.deliver(encodeStreamFrame(MUX_TAG.DATA, 1, new Uint8Array([1])));
		ws.deliver(encodeStreamFrame(MUX_TAG.DATA, 1, new Uint8Array([2])));
		ws.deliver(encodeStreamFrame(MUX_TAG.FIN, 1));
		const stream = (await conn.acceptBidiStream()) as BidiStream;
		expect(await readAll(stream)).toEqual(new Uint8Array([1, 2]));
	});
});

describe("per-chunk overhead", () => {
	it("1 byte の DATA を大量に送られても chunk ごとの管理コストで stream 上限に達する", async () => {
		const { conn, ws } = await open();
		ws.deliver(encodeStreamFrame(MUX_TAG.OPEN, 1));
		await conn.acceptBidiStream();
		const frames = Math.floor(STREAM_RECV_BUFFER_LIMIT / (1 + RECV_CHUNK_OVERHEAD)) + 1;
		const tiny = encodeStreamFrame(MUX_TAG.DATA, 1, new Uint8Array([1]));
		for (let i = 0; i < frames; i++) ws.deliver(tiny);
		expect(ws.frames().at(-1)).toEqual({ type: "stop", streamId: 1 });
	});
});
