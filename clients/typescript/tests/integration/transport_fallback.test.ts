/**
 * `connect()` の transport 選択と WebSocket への自動フォールバック。
 *
 * 実 transport の代わりに `MockTransport` 風の fake を factory として注入し、
 * どの経路がどの URL で試されたかを検証する。
 *
 * - `ws://` / `wss://` → WebSocket で直接
 * - `https://` → WebTransport。 WebTransport が無い / 確立に失敗 / 時間内に確立
 *   しない、 かつ `fallbackWebsocketUrl` があれば WebSocket へ
 * - 確立後の `unison.auth` 拒否はフォールバックしない (= 設定 / 権限の誤り)
 */

import { describe, expect, it, vi } from "vitest";
import { connectWith, type TransportFactories } from "../../src/client.js";
import {
	TransportFallbackError,
	WebTransportUnsupportedError,
} from "../../src/transport/errors.js";
import type {
	Connection,
	ConnectOptions,
	Transport,
} from "../../src/transport/types.js";
import { MockConnection, StreamServerStub } from "../../src/testing/index.js";

type ConnectImpl = (opts: ConnectOptions) => Promise<Connection>;

/** connect 呼び出しを記録する fake transport */
function fakeTransport(impl: ConnectImpl): Transport & {
	calls: ConnectOptions[];
} {
	const calls: ConnectOptions[] = [];
	return {
		calls,
		connect: (opts) => {
			calls.push(opts);
			return impl(opts);
		},
	};
}

const succeed: ConnectImpl = async () => MockConnection.pair().client;
const fail =
	(message: string): ConnectImpl =>
	async () => {
		throw new Error(message);
	};
/** signal が abort されるまで確立しない (= UDP 遮断で QUIC handshake が返らない状況) */
const hangUntilAborted: ConnectImpl = (opts) =>
	new Promise((_, reject) => {
		opts.signal?.addEventListener("abort", () => reject(opts.signal?.reason), {
			once: true,
		});
	});

function factories(
	wt: Transport,
	ws: Transport,
	webTransportAvailable = true,
): TransportFactories {
	return {
		webTransportAvailable: () => webTransportAvailable,
		webTransport: () => wt,
		webSocket: () => ws,
	};
}

const BASE = { awaitIdentity: false } as const;
const FALLBACK = "wss://hub.example.com/unison";

describe("transport selection", () => {
	it("ws:// は WebSocket で直接つなぐ (= WebTransport を試さない)", async () => {
		const wt = fakeTransport(succeed);
		const ws = fakeTransport(succeed);
		await connectWith(
			{ ...BASE, url: "ws://localhost:4440/u" },
			factories(wt, ws),
		);
		expect(wt.calls).toHaveLength(0);
		expect(ws.calls.map((o) => o.url)).toEqual(["ws://localhost:4440/u"]);
	});

	it("wss:// も WebSocket で直接つなぐ", async () => {
		const wt = fakeTransport(succeed);
		const ws = fakeTransport(succeed);
		await connectWith(
			{ ...BASE, url: "wss://hub.example.com/u" },
			factories(wt, ws),
		);
		expect(wt.calls).toHaveLength(0);
		expect(ws.calls).toHaveLength(1);
	});

	it("https:// で WebTransport が確立すれば WebSocket は使わない", async () => {
		const wt = fakeTransport(succeed);
		const ws = fakeTransport(succeed);
		await connectWith(
			{
				...BASE,
				url: "https://hub.example.com",
				fallbackWebsocketUrl: FALLBACK,
			},
			factories(wt, ws),
		);
		expect(wt.calls).toHaveLength(1);
		expect(ws.calls).toHaveLength(0);
	});

	it("明示した transport はそのまま使う (= フォールバックしない)", async () => {
		const custom = fakeTransport(fail("custom down"));
		const ws = fakeTransport(succeed);
		await expect(
			connectWith(
				{
					...BASE,
					url: "https://x",
					transport: custom,
					fallbackWebsocketUrl: FALLBACK,
				},
				factories(fakeTransport(succeed), ws),
			),
		).rejects.toThrow("custom down");
		expect(ws.calls).toHaveLength(0);
	});
});

describe("automatic WebSocket fallback", () => {
	it("WebTransport が無い環境 (= iOS Safari) では fallbackWebsocketUrl へ", async () => {
		const wt = fakeTransport(succeed);
		const ws = fakeTransport(succeed);
		await connectWith(
			{
				...BASE,
				url: "https://hub.example.com",
				fallbackWebsocketUrl: FALLBACK,
			},
			factories(wt, ws, false),
		);
		expect(wt.calls).toHaveLength(0);
		expect(ws.calls.map((o) => o.url)).toEqual([FALLBACK]);
	});

	it("WebTransport が無く fallback も無ければ WebTransportUnsupportedError", async () => {
		const wt = fakeTransport(async () => {
			throw new WebTransportUnsupportedError();
		});
		await expect(
			connectWith(
				{ ...BASE, url: "https://x" },
				factories(wt, fakeTransport(succeed), false),
			),
		).rejects.toBeInstanceOf(WebTransportUnsupportedError);
	});

	it("WebTransport の確立に失敗したら fallbackWebsocketUrl へ", async () => {
		const wt = fakeTransport(fail("QUIC handshake failed"));
		const ws = fakeTransport(succeed);
		await connectWith(
			{
				...BASE,
				url: "https://hub.example.com",
				fallbackWebsocketUrl: FALLBACK,
			},
			factories(wt, ws),
		);
		expect(ws.calls.map((o) => o.url)).toEqual([FALLBACK]);
	});

	it("fallback が無ければ WebTransport の失敗をそのまま投げる", async () => {
		const ws = fakeTransport(succeed);
		await expect(
			connectWith(
				{ ...BASE, url: "https://x" },
				factories(fakeTransport(fail("QUIC handshake failed")), ws),
			),
		).rejects.toThrow("QUIC handshake failed");
		expect(ws.calls).toHaveLength(0);
	});

	it("WebTransport が時間内に確立しなければ打ち切って fallback (= UDP 遮断)", async () => {
		const wt = fakeTransport(hangUntilAborted);
		const ws = fakeTransport(succeed);
		await connectWith(
			{
				...BASE,
				url: "https://hub.example.com",
				fallbackWebsocketUrl: FALLBACK,
				webTransportTimeoutMs: 20,
			},
			factories(wt, ws),
		);
		expect(wt.calls[0]?.signal?.aborted).toBe(true);
		expect(ws.calls.map((o) => o.url)).toEqual([FALLBACK]);
	});

	it("WebTransport 確立後は timeout が発火しない (= 確立済み接続を殺さない)", async () => {
		const wt = fakeTransport(succeed);
		await connectWith(
			{
				...BASE,
				url: "https://hub.example.com",
				fallbackWebsocketUrl: FALLBACK,
				webTransportTimeoutMs: 10,
			},
			factories(wt, fakeTransport(succeed)),
		);
		await new Promise((r) => setTimeout(r, 30));
		expect(wt.calls[0]?.signal?.aborted).toBe(false);
	});

	it("caller の abort はフォールバックせずに reject し、 確立後も kill-switch として伝わる", async () => {
		const ctrl = new AbortController();
		const wt = fakeTransport(hangUntilAborted);
		const ws = fakeTransport(succeed);
		const pending = connectWith(
			{
				...BASE,
				url: "https://hub.example.com",
				fallbackWebsocketUrl: FALLBACK,
				signal: ctrl.signal,
			},
			factories(wt, ws),
		);
		ctrl.abort(new Error("user cancelled"));
		await expect(pending).rejects.toThrow("user cancelled");
		expect(ws.calls).toHaveLength(0);

		// 確立に成功した場合: caller の abort は WebTransport 側の signal にも届く
		const ctrl2 = new AbortController();
		const wt2 = fakeTransport(succeed);
		await connectWith(
			{
				...BASE,
				url: "https://x",
				fallbackWebsocketUrl: FALLBACK,
				signal: ctrl2.signal,
			},
			factories(wt2, fakeTransport(succeed)),
		);
		ctrl2.abort();
		expect(wt2.calls[0]?.signal?.aborted).toBe(true);
	});

	it("両方失敗したら TransportFallbackError に両方の原因を載せる", async () => {
		const err = await connectWith(
			{ ...BASE, url: "https://x", fallbackWebsocketUrl: FALLBACK },
			factories(fakeTransport(fail("wt down")), fakeTransport(fail("ws down"))),
		).catch((e: unknown) => e);
		expect(err).toBeInstanceOf(TransportFallbackError);
		const fe = err as TransportFallbackError;
		expect((fe.webTransportError as Error).message).toBe("wt down");
		expect((fe.webSocketError as Error).message).toBe("ws down");
		expect(fe.category).toBe("transport");
	});

	it("fallbackWebsocketUrl が ws / wss でなければ接続を試す前に reject", async () => {
		const wt = fakeTransport(succeed);
		await expect(
			connectWith(
				{ ...BASE, url: "https://x", fallbackWebsocketUrl: "https://x/ws" },
				factories(wt, fakeTransport(succeed)),
			),
		).rejects.toThrow(/fallbackWebsocketUrl/);
		expect(wt.calls).toHaveLength(0);
	});
});

describe("abort during the WebSocket phase", () => {
	it("フォールバック中の caller の abort は TransportFallbackError に包まずそのまま投げる", async () => {
		const ctrl = new AbortController();
		const pending = connectWith(
			{ ...BASE, url: "https://x", fallbackWebsocketUrl: FALLBACK, signal: ctrl.signal },
			factories(fakeTransport(fail("wt down")), fakeTransport(hangUntilAborted)),
		);
		await new Promise((r) => setTimeout(r, 10));
		ctrl.abort(new Error("user cancelled"));
		const err = await pending.catch((e: unknown) => e);
		expect(err).not.toBeInstanceOf(TransportFallbackError);
		expect((err as Error).message).toBe("user cancelled");
	});
});

describe("auth failure does not fall back", () => {
	it("WebTransport 確立後の unison.auth 拒否はそのまま throw (= WebSocket を試さない)", async () => {
		const { client, server } = MockConnection.pair();
		const wt = fakeTransport(async () => client);
		const ws = fakeTransport(succeed);
		const stub = (async () => {
			const accepted = await server.acceptStream();
			if (accepted.done) throw new Error("no stream");
			return new StreamServerStub(accepted.value, () => ({ ok: false }));
		})();

		await expect(
			connectWith(
				{
					...BASE,
					url: "https://hub.example.com",
					fallbackWebsocketUrl: FALLBACK,
					credential: new Uint8Array([1]),
				},
				factories(wt, ws),
			),
		).rejects.toThrow(/denied/);
		expect(ws.calls).toHaveLength(0);
		await (await stub).close();
	});
});

describe("defaults", () => {
	it("fallback が無ければ WebTransport の確立を timeout で打ち切らない", async () => {
		vi.useFakeTimers();
		try {
			const wt = fakeTransport(hangUntilAborted);
			void connectWith({ ...BASE, url: "https://x" }, factories(wt, fakeTransport(succeed)));
			await vi.advanceTimersByTimeAsync(60_000);
			expect(wt.calls[0]?.signal).toBeUndefined();
		} finally {
			vi.useRealTimers();
		}
	});

	it("fallback 指定時の webTransportTimeoutMs の既定は 3000ms", async () => {
		vi.useFakeTimers();
		try {
			const wt = fakeTransport(hangUntilAborted);
			const ws = fakeTransport(succeed);
			const pending = connectWith(
				{ ...BASE, url: "https://x", fallbackWebsocketUrl: FALLBACK },
				factories(wt, ws),
			);
			await vi.advanceTimersByTimeAsync(2_999);
			expect(ws.calls).toHaveLength(0);
			await vi.advanceTimersByTimeAsync(2);
			await pending;
			expect(ws.calls).toHaveLength(1);
		} finally {
			vi.useRealTimers();
		}
	});
});
