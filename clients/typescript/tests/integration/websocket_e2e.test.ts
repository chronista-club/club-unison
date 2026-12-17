/**
 * 実 WebSocket Mux E2E (= TS SDK ⇄ Rust server、 mock なし)。
 *
 * 構成:
 * 1. Rust の `websocket_echo_server` example を子プロセスとして spawn し、 stdout の
 *    `READY addr=ws://…` 行を待つ。
 * 2. Node 標準の `WebSocket` (= package の engines は Node 26+) で SDK の `connect()` を呼ぶ。
 *    polyfill は要らない。
 * 3. identity / `unison.auth` / 並行 RPC / server push / datagram / 切断 /
 *    `https://` からの自動フォールバックを検証する。
 */

import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { resolve } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { connect } from "../../src/index.js";
import type {
	ChannelMeta,
	DatagramChannelMeta,
} from "../../src/channel/types.js";

/** repo root (= clients/typescript から 2 つ上) */
const REPO_ROOT = resolve(import.meta.dirname, "../../../..");

/** server の起動を待つ最大時間 (= cargo の cold build を考慮) */
const SERVER_BOOT_TIMEOUT_MS = 180_000;

/** example が受け入れる唯一の credential */
const CREDENTIAL = new TextEncoder().encode("let-me-in");

const EchoMeta = {
	name: "echo",
	backend: "stream",
	from: "client",
	lifetime: "persistent",
	events: [],
	requests: {
		Echo: { request: "EchoReq", response: "EchoResp" },
		WhoAmI: { request: "WhoAmIReq", response: "WhoAmIResp" },
	},
} as const satisfies ChannelMeta;

const ClockMeta = {
	name: "clock",
	backend: "stream",
	from: "client",
	lifetime: "persistent",
	events: ["Tick"],
	requests: {},
} as const satisfies ChannelMeta;

const PosMeta = {
	name: "pos",
	backend: "datagram",
	channelId: 7,
	from: "client",
	lifetime: "persistent",
	events: ["Update"],
	requests: {},
} as const satisfies DatagramChannelMeta;

interface ServerHandle {
	readonly proc: ChildProcessWithoutNullStreams;
	readonly url: string;
}

/** Rust の WebSocket echo server を spawn し、 stdout 契約 (`READY `) を待つ */
function spawnServer(addr: string): Promise<ServerHandle> {
	return new Promise<ServerHandle>((resolvePromise, rejectPromise) => {
		const proc = spawn(
			"cargo",
			[
				"run",
				"--quiet",
				"-p",
				"club-unison",
				"--example",
				"websocket_echo_server",
				"--",
				addr,
			],
			{ cwd: REPO_ROOT, stdio: ["ignore", "pipe", "pipe"] },
		);
		let stdoutBuf = "";
		let stderrBuf = "";
		let settled = false;
		const timer = setTimeout(() => {
			proc.kill("SIGKILL");
			rejectPromise(new Error(`server boot timed out\nstderr:\n${stderrBuf}`));
		}, SERVER_BOOT_TIMEOUT_MS);

		proc.stdout.setEncoding("utf8");
		proc.stdout.on("data", (chunk: string) => {
			stdoutBuf += chunk;
			const m = /READY addr=(\S+)/.exec(stdoutBuf);
			if (m?.[1] !== undefined && !settled) {
				settled = true;
				clearTimeout(timer);
				resolvePromise({ proc, url: m[1] });
			}
		});
		proc.stderr.setEncoding("utf8");
		proc.stderr.on("data", (chunk: string) => {
			stderrBuf += chunk;
		});
		proc.on("error", (err) => {
			clearTimeout(timer);
			rejectPromise(err);
		});
		proc.on("exit", (code) => {
			if (!settled) {
				clearTimeout(timer);
				rejectPromise(
					new Error(`server exited before READY (code ${code})\n${stderrBuf}`),
				);
			}
		});
	});
}

const suite = typeof WebSocket === "function" ? describe : describe.skip;

suite("WebSocket Mux E2E (TS SDK ↔ Rust server)", () => {
	let server: ServerHandle;

	beforeAll(async () => {
		// IPv6-first (= Unison の原則)
		server = await spawnServer("[::1]:4441");
	}, SERVER_BOOT_TIMEOUT_MS + 5_000);

	afterAll(() => {
		server?.proc.kill("SIGKILL");
	});

	it("identity を受け、 unison.auth で認証した接続として扱われる", async () => {
		const client = await connect({ url: server.url, credential: CREDENTIAL });
		try {
			expect(client.serverIdentity()?.name).toBe("unison-websocket-echo");
			const echo = await client.openChannel(EchoMeta);
			expect(await echo.request("WhoAmI", {})).toEqual({ authenticated: true });
			await echo.close();
		} finally {
			await client.disconnect();
		}
	}, 30_000);

	it("認証拒否は connect が throw する", async () => {
		await expect(
			connect({
				url: server.url,
				credential: new TextEncoder().encode("wrong"),
			}),
		).rejects.toThrow(/denied/);
	}, 30_000);

	it("複数 channel の並行 RPC が混線しない", async () => {
		const client = await connect({ url: server.url, credential: CREDENTIAL });
		try {
			const results = await Promise.all(
				Array.from({ length: 8 }, async (_, i) => {
					const echo = await client.openChannel(EchoMeta);
					const replies = await Promise.all(
						Array.from({ length: 10 }, (_, j) =>
							echo.request("Echo", { text: `ch${i}-req${j}` }),
						),
					);
					await echo.close();
					return replies;
				}),
			);
			results.forEach((replies, i) => {
				expect(replies).toEqual(
					Array.from({ length: 10 }, (_, j) => ({ text: `ch${i}-req${j}` })),
				);
			});
		} finally {
			await client.disconnect();
		}
	}, 30_000);

	it("server push の event を受け取る", async () => {
		const client = await connect({ url: server.url, awaitIdentity: false });
		try {
			const clock = await client.openChannel(ClockMeta);
			const received: unknown[] = [];
			for await (const ev of clock.events()) {
				received.push(ev);
				if (received.length === 3) break;
			}
			expect(received).toEqual([{ seq: 0 }, { seq: 1 }, { seq: 2 }]);
			await clock.close();
		} finally {
			await client.disconnect();
		}
	}, 30_000);

	it("datagram が往復する", async () => {
		const client = await connect({ url: server.url, awaitIdentity: false });
		try {
			const pos = client.openDatagramChannel(PosMeta);
			const it = pos.events();
			// datagram は unreliable なので届くまで数回送る
			let echoed: unknown;
			for (let attempt = 0; attempt < 20 && echoed === undefined; attempt++) {
				await pos.sendEvent("Update", { x: 1, y: 2 });
				echoed = await Promise.race([
					it.next().then((r) => r.value),
					new Promise((r) => setTimeout(r, 200)),
				]);
			}
			expect(echoed).toEqual({ x: 1, y: 2 });
			await pos.close();
		} finally {
			await client.disconnect();
		}
	}, 30_000);

	it("https:// + fallbackWebsocketUrl は WebTransport の無い環境で WebSocket に落ちる", async () => {
		expect(typeof (globalThis as { WebTransport?: unknown }).WebTransport).toBe(
			"undefined",
		);
		const client = await connect({
			url: "https://[::1]:1/never-tried",
			fallbackWebsocketUrl: server.url,
			credential: CREDENTIAL,
		});
		try {
			const echo = await client.openChannel(EchoMeta);
			expect(await echo.request("Echo", { text: "via-fallback" })).toEqual({
				text: "via-fallback",
			});
			await echo.close();
		} finally {
			await client.disconnect();
		}
	}, 30_000);

	it("disconnect で channel と event 購読が畳まれる", async () => {
		const client = await connect({ url: server.url, awaitIdentity: false });
		const events: string[] = [];
		const watching = (async () => {
			for await (const ev of client.events()) events.push(ev.type);
		})();
		const clock = await client.openChannel(ClockMeta);
		const draining = (async () => {
			for await (const _ of clock.events()) {
				// 切断まで読み続ける
			}
		})();

		await client.disconnect("done");
		await draining;
		await watching;
		expect(events).toEqual(["connected", "disconnected"]);
		await expect(client.openChannel(EchoMeta)).rejects.toThrow(/closed/);
	}, 30_000);
});
