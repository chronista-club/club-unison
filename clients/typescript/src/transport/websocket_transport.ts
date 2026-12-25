/**
 * WebSocket Mux adapter — WebTransport が使えない環境向けの `Transport` 実装。
 *
 * 1 本の WebSocket の上に「双方向 stream + datagram」を多重化し、
 * `WebTransportConnection` と同じ `Connection` 抽象として見せる。 channel /
 * dispatcher 層は transport の違いを意識しない。
 *
 * wire 仕様は `./websocket_mux.ts` (= Rust `network/websocket.rs` と byte 互換)。
 * 設計: `design/websocket-mux.md`。
 */

import { AsyncQueue } from "../channel/async_queue.js";
import { UnisonTransportError, WebSocketUnsupportedError } from "./errors.js";
import type {
	BidiStream,
	Connection,
	ConnectionEvent,
	ConnectOptions,
	Transport,
} from "./types.js";
import { isLoopbackHost } from "./web_transport.js";
import {
	CONNECTION_RECV_BUFFER_LIMIT,
	MAX_CONCURRENT_PEER_STREAMS,
	MAX_DATAGRAM_SIZE,
	MAX_DATA_CHUNK,
	MUX_TAG,
	MuxProtocolError,
	RECV_CHUNK_OVERHEAD,
	STREAM_RECV_BUFFER_LIMIT,
	WEBSOCKET_SUBPROTOCOL,
	decodeMuxFrame,
	encodeDatagramFrame,
	encodeStreamFrame,
} from "./websocket_mux.js";

/** `WebSocket.OPEN` (= global に依存せず比較するため値で持つ) */
const WS_OPEN = 1;

/** 正常 close の code */
const CLOSE_NORMAL = 1000;

/**
 * protocol violation で閉じるときの code。
 *
 * browser の `WebSocket.close()` は 1000 と 3000-4999 しか受け付けない
 * (= 1002 Protocol Error は送れない) ので application 帯を使う。
 */
const CLOSE_PROTOCOL_VIOLATION = 4002;

/** `close()` の reason の上限 (= UTF-8 で 123 byte、 超えると browser が throw) */
const MAX_CLOSE_REASON_BYTES = 123;

/** `bufferedAmount` がこれを超えている間、 stream の write は待つ */
const SEND_HIGH_WATER_MARK = 1024 * 1024;

/** `bufferedAmount` を見直す間隔 (= WebSocket API に drain event が無いため) */
const DRAIN_POLL_MS = 4;

/** 受信して未消費の datagram をいくつまで溜めるか (= 溢れた分は破棄) */
const DATAGRAM_QUEUE = 256;

/** stream が connection に求める操作 (= 循環参照を避けるための狭い面) */
interface MuxHost {
	/** 接続が閉じていれば、 その理由 */
	readonly closedError: Error | undefined;
	sendFrame(frame: Uint8Array<ArrayBuffer>): void;
	/** 制御 frame 用: 送れなくても throw しない (= 接続が閉じかけているなら届かなくてよい) */
	trySendFrame(frame: Uint8Array<ArrayBuffer>): void;
	waitForDrain(): Promise<void>;
	release(stream: MuxStream): void;
	/**
	 * 接続全体の未読 byte 数を `delta` だけ増減する。 増やした結果が
	 * `CONNECTION_RECV_BUFFER_LIMIT` を超えたら `MuxProtocolError` を投げる
	 * (= 受信処理の catch で接続ごと閉じられる)。
	 */
	accountReceived(delta: number): void;
}

/** Mux 上の 1 本の双方向 stream */
class MuxStream {
	readonly id: number;
	readonly peerOpened: boolean;
	readonly bidi: BidiStream;

	readonly #host: MuxHost;
	#controller!: ReadableStreamDefaultController<Uint8Array>;
	/**
	 * 未読の受信データ。 ReadableStream の内部キューには溜めず (= highWaterMark 0)、
	 * reader が読みに来た分だけ渡す。 こうすると未読 byte 数を正確に数えられ、
	 * stream / 接続の上限と、 読んだ分の予算の返却が byte 単位で合う。
	 */
	#pending: Uint8Array[] = [];
	/** `#pending` の先頭位置 (= shift の O(n) を避ける index cursor) */
	#pendingHead = 0;
	/** 未読として計上中の量 (= payload + chunk ごとの `RECV_CHUNK_OVERHEAD`) */
	#pendingBytes = 0;
	/** reader が読みに来ていて、 まだ渡せていない */
	#pullWaiting = false;
	/** peer の FIN を受けた (= 未読を渡し切ったら EOF) */
	#finReceived = false;
	/** 受信側が終わった (= FIN 受信 / 自分で停止 / reset / 接続断) */
	#recvDone = false;
	/** 送信側が終わった (= FIN 送信 / peer の STOP / 接続断) */
	#sendDone = false;
	#stoppedByPeer = false;

	constructor(id: number, peerOpened: boolean, host: MuxHost) {
		this.id = id;
		this.peerOpened = peerOpened;
		this.#host = host;

		const readable = new ReadableStream<Uint8Array>(
			{
				start: (controller) => {
					this.#controller = controller;
				},
				pull: () => {
					this.#pullWaiting = true;
					this.#deliver();
				},
				cancel: () => {
					this.#discardPending();
					this.stopReceiving();
				},
			},
			{ highWaterMark: 0 },
		);
		const writable = new WritableStream<Uint8Array>({
			write: (chunk) => this.#write(chunk),
			close: () => this.finishSending(),
			abort: () => this.finishSending(),
		});

		this.bidi = {
			readable,
			writable,
			close: async (): Promise<void> => {
				// readable / writable が lock 中 (= channel が reader / writer を握っている)
				// でも確実に畳めるよう、 stream 状態を直接終わらせてから best-effort で閉じる。
				this.stopReceiving();
				this.finishSending();
				await Promise.allSettled([readable.cancel(), writable.close()]);
			},
		};
	}

	async #write(chunk: Uint8Array): Promise<void> {
		for (let off = 0; off < chunk.byteLength; off += MAX_DATA_CHUNK) {
			await this.#host.waitForDrain();
			this.#assertWritable();
			this.#host.sendFrame(
				encodeStreamFrame(
					MUX_TAG.DATA,
					this.id,
					chunk.subarray(off, off + MAX_DATA_CHUNK),
				),
			);
		}
	}

	#assertWritable(): void {
		const closed = this.#host.closedError;
		if (closed !== undefined) throw closed;
		if (this.#stoppedByPeer) {
			throw new Error(`websocket mux stream ${this.id} was stopped by peer`);
		}
		if (this.#sendDone) {
			throw new Error(`websocket mux stream ${this.id} is already finished`);
		}
	}

	/** 送信を終える (= 冪等、 peer へ FIN) */
	finishSending(): void {
		if (this.#sendDone) return;
		this.#sendDone = true;
		if (!this.#stoppedByPeer && this.#host.closedError === undefined) {
			this.#host.trySendFrame(encodeStreamFrame(MUX_TAG.FIN, this.id));
		}
		this.#releaseIfDone();
	}

	/**
	 * 受信をやめる (= 冪等、 FIN 前なら peer へ STOP)。
	 *
	 * 未読は破棄し、 lock 中の reader にはエラーを返す (= EOF と区別できる。
	 * Rust 側の `stop()` 後の read と同じ振る舞い)。
	 */
	stopReceiving(): void {
		if (this.#recvDone) return;
		this.#recvDone = true;
		this.#discardPending();
		if (this.#host.closedError === undefined) {
			this.#host.trySendFrame(encodeStreamFrame(MUX_TAG.STOP, this.id));
		}
		try {
			this.#controller.error(
				new Error(`websocket mux stream ${this.id} was stopped locally`),
			);
		} catch {
			// cancel 済み (= 既に終端している)
		}
		this.#releaseIfDone();
	}

	// ── peer からの frame ──

	onData(payload: Uint8Array): void {
		if (this.#recvDone || payload.byteLength === 0) return;
		const charge = payload.byteLength + RECV_CHUNK_OVERHEAD;
		if (this.#pendingBytes + charge > STREAM_RECV_BUFFER_LIMIT) {
			// 読まれないまま上限を超えた: この stream だけを reset する
			this.#recvDone = true;
			this.#discardPending();
			this.#controller.error(
				new Error(
					`websocket mux stream ${this.id} reset: receive buffer limit exceeded`,
				),
			);
			this.#host.trySendFrame(encodeStreamFrame(MUX_TAG.STOP, this.id));
			this.#releaseIfDone();
			return;
		}
		this.#pending.push(payload);
		this.#pendingBytes += charge;
		// 接続上限を超えたらここで throw → 受信処理が接続ごと閉じる
		this.#host.accountReceived(charge);
		this.#deliver();
	}

	onFin(): void {
		if (this.#recvDone) return;
		this.#recvDone = true;
		this.#finReceived = true;
		this.#deliver();
		this.#releaseIfDone();
	}

	/** reader が待っていれば、 未読の先頭 1 件 (無ければ FIN 後の EOF) を渡す */
	#deliver(): void {
		if (!this.#pullWaiting) return;
		const chunk = this.#pending[this.#pendingHead];
		if (chunk !== undefined) {
			this.#pending[this.#pendingHead] = undefined as unknown as Uint8Array;
			this.#pendingHead++;
			// 取り出し済みが半分を超えたら詰め直す (= 償却 O(1))
			if (this.#pendingHead * 2 >= this.#pending.length) {
				this.#pending = this.#pending.slice(this.#pendingHead);
				this.#pendingHead = 0;
			}
			const charge = chunk.byteLength + RECV_CHUNK_OVERHEAD;
			this.#pullWaiting = false;
			this.#pendingBytes -= charge;
			this.#host.accountReceived(-charge);
			this.#controller.enqueue(chunk);
			return;
		}
		if (this.#finReceived) {
			this.#pullWaiting = false;
			this.#controller.close();
		}
	}

	/** 未読を捨て、 接続全体の予算へ返す */
	#discardPending(): void {
		if (this.#pendingBytes > 0) this.#host.accountReceived(-this.#pendingBytes);
		this.#pending = [];
		this.#pendingHead = 0;
		this.#pendingBytes = 0;
	}

	onStop(): void {
		this.#stoppedByPeer = true;
		this.#sendDone = true;
		this.#releaseIfDone();
	}

	onConnectionClosed(error: Error): void {
		this.#sendDone = true;
		if (this.#recvDone) return;
		this.#recvDone = true;
		this.#discardPending();
		this.#controller.error(error);
	}

	#releaseIfDone(): void {
		if (this.#recvDone && this.#sendDone) this.#host.release(this);
	}
}

/** WebSocket Mux 上の `Connection` 実装 */
export class WebSocketConnection implements Connection, MuxHost {
	readonly #url: string;
	readonly #ws: WebSocket;
	/** frame の振り分け先 (= 両方向とも終わった stream は消す) */
	readonly #streams = new Map<number, MuxStream>();
	/** 次に自分が開く id (= client は偶数) */
	#nextLocalId = 0;
	/** server が次に開いてよい最小の id (= 奇数、 単調増加の検査用) */
	#nextPeerId = 1;
	#peerStreams = 0;
	/** 全 stream の未読受信 byte 数 (= `CONNECTION_RECV_BUFFER_LIMIT` で打ち切る) */
	#receivedUnread = 0;
	readonly #incoming = new AsyncQueue<BidiStream>();
	readonly #datagrams = new AsyncQueue<Uint8Array>();
	readonly #eventSinks = new Set<(e: ConnectionEvent) => void>();
	#terminal: ConnectionEvent | undefined;
	#closedError: Error | undefined;
	#sawError = false;

	/** @internal `connect()` から呼ぶ。 caller は factory を使う。 */
	constructor(url: string, ws: WebSocket) {
		this.#url = url;
		this.#ws = ws;
		ws.addEventListener("message", (ev) => this.#onMessage(ev));
		ws.addEventListener("error", () => {
			this.#sawError = true;
		});
		ws.addEventListener("close", (ev) => {
			const reason = ev.reason !== "" ? ev.reason : `code ${ev.code}`;
			if (ev.wasClean && !this.#sawError) {
				this.#teardown(
					{ type: "disconnected", reason },
					new Error(`websocket closed by peer (${reason})`),
				);
			} else {
				const error = new UnisonTransportError(
					`websocket closed abnormally (${reason})`,
					"transport",
				);
				this.#teardown({ type: "error", error }, error);
			}
		});
	}

	/** 接続先 URL (= debug / log 用に expose) */
	get url(): string {
		return this.#url;
	}

	// ── MuxHost ──

	/** @internal */
	get closedError(): Error | undefined {
		return this.#closedError;
	}

	/** @internal */
	sendFrame(frame: Uint8Array<ArrayBuffer>): void {
		if (this.#closedError !== undefined) throw this.#closedError;
		if (this.#ws.readyState !== WS_OPEN) {
			throw new UnisonTransportError("websocket is not open", "transport");
		}
		this.#ws.send(frame);
	}

	/** @internal */
	trySendFrame(frame: Uint8Array<ArrayBuffer>): void {
		try {
			this.sendFrame(frame);
		} catch {
			// 閉じかけの接続: 終端処理は close event 側で行う
		}
	}

	/** @internal */
	async waitForDrain(): Promise<void> {
		while (this.#ws.bufferedAmount > SEND_HIGH_WATER_MARK) {
			if (this.#closedError !== undefined) throw this.#closedError;
			await new Promise((resolve) => setTimeout(resolve, DRAIN_POLL_MS));
		}
	}

	/** @internal */
	accountReceived(delta: number): void {
		this.#receivedUnread += delta;
		if (delta > 0 && this.#receivedUnread > CONNECTION_RECV_BUFFER_LIMIT) {
			throw new MuxProtocolError(
				`connection receive buffer exceeded ${CONNECTION_RECV_BUFFER_LIMIT} bytes`,
			);
		}
	}

	/** @internal */
	release(stream: MuxStream): void {
		if (this.#streams.get(stream.id) !== stream) return;
		this.#streams.delete(stream.id);
		if (stream.peerOpened) this.#peerStreams--;
	}

	// ── 受信 frame の処理 ──

	#onMessage(ev: MessageEvent): void {
		if (this.#closedError !== undefined) return;
		try {
			if (!(ev.data instanceof ArrayBuffer)) {
				throw new MuxProtocolError(
					"text messages are not part of the protocol",
				);
			}
			this.#onFrame(new Uint8Array(ev.data));
		} catch (err) {
			this.#violate(
				err instanceof MuxProtocolError
					? err
					: new MuxProtocolError(String(err)),
			);
		}
	}

	#onFrame(bytes: Uint8Array): void {
		const frame = decodeMuxFrame(bytes);
		switch (frame.type) {
			case "datagram":
				// unreliable: 上限超過 / 受け手が詰まっていれば捨てる
				if (
					frame.payload.byteLength <= MAX_DATAGRAM_SIZE &&
					this.#datagrams.size < DATAGRAM_QUEUE
				) {
					this.#datagrams.push(frame.payload);
				}
				return;
			case "open":
				this.#onOpen(frame.streamId);
				return;
			case "data":
				this.#lookup(frame.streamId)?.onData(frame.payload);
				return;
			case "fin":
				this.#lookup(frame.streamId)?.onFin();
				return;
			case "stop":
				this.#lookup(frame.streamId)?.onStop();
				return;
		}
	}

	#onOpen(id: number): void {
		if (id % 2 !== 1) {
			throw new MuxProtocolError(
				`server opened stream ${id} with an even (client) id`,
			);
		}
		if (id < this.#nextPeerId) {
			throw new MuxProtocolError(`server reused or reordered stream id ${id}`);
		}
		this.#nextPeerId = id + 2;
		if (this.#peerStreams >= MAX_CONCURRENT_PEER_STREAMS) {
			// STOP で相手の write を止め、 FIN で相手の read を EOF で解く
			this.trySendFrame(encodeStreamFrame(MUX_TAG.STOP, id));
			this.trySendFrame(encodeStreamFrame(MUX_TAG.FIN, id));
			return;
		}
		const stream = new MuxStream(id, true, this);
		this.#streams.set(id, stream);
		this.#peerStreams++;
		this.#incoming.push(stream.bidi);
	}

	/**
	 * frame の宛先 stream。 終わった stream への遅着なら `undefined` (= 無視)、
	 * 一度も開かれていない id なら protocol violation。
	 */
	#lookup(id: number): MuxStream | undefined {
		const stream = this.#streams.get(id);
		if (stream !== undefined) return stream;
		const opened =
			id % 2 === 1 ? id < this.#nextPeerId : id < this.#nextLocalId;
		if (!opened)
			throw new MuxProtocolError(`frame for never-opened stream ${id}`);
		return undefined;
	}

	#violate(error: MuxProtocolError): void {
		try {
			this.#ws.close(CLOSE_PROTOCOL_VIOLATION, "unison mux protocol violation");
		} catch {
			// 既に閉じている
		}
		this.#teardown({ type: "error", error }, error);
	}

	/** 接続の終端処理 (= 1 回だけ)。 全 stream と待機を解き、 終端 event を流す */
	#teardown(event: ConnectionEvent, streamError: Error): void {
		if (this.#closedError !== undefined) return;
		this.#closedError = streamError;
		for (const stream of this.#streams.values())
			stream.onConnectionClosed(streamError);
		this.#streams.clear();
		// accept されないまま閉じた stream は渡さない (= 既に接続断でエラー済み)
		while (this.#incoming.size > 0) void this.#incoming.next();
		this.#incoming.end();
		this.#datagrams.end();
		this.#terminal = event;
		for (const sink of this.#eventSinks) sink(event);
		this.#eventSinks.clear();
	}

	// ── Connection ──

	async openBidiStream(): Promise<BidiStream> {
		if (this.#closedError !== undefined) throw this.#closedError;
		const id = this.#nextLocalId;
		if (id > 0xffffffff) {
			throw new UnisonTransportError(
				"websocket mux stream ids exhausted",
				"resource",
			);
		}
		this.#nextLocalId += 2;
		const stream = new MuxStream(id, false, this);
		this.#streams.set(id, stream);
		this.sendFrame(encodeStreamFrame(MUX_TAG.OPEN, id));
		return stream.bidi;
	}

	async acceptBidiStream(): Promise<BidiStream | undefined> {
		const { value, done } = await this.#incoming.next();
		return done ? undefined : value;
	}

	async sendDatagram(payload: Uint8Array): Promise<void> {
		if (payload.byteLength > MAX_DATAGRAM_SIZE) {
			throw new Error(
				`datagram of ${payload.byteLength} bytes exceeds max size ${MAX_DATAGRAM_SIZE}`,
			);
		}
		if (this.#closedError !== undefined) throw this.#closedError;
		// unreliable: 送信バッファが詰まっていれば捨てる (= QUIC datagram の輻輳時と同じ)
		if (this.#ws.bufferedAmount > SEND_HIGH_WATER_MARK) return;
		this.sendFrame(encodeDatagramFrame(payload));
	}

	async *datagrams(): AsyncIterableIterator<Uint8Array> {
		// queue 自体ではなく next() を回す generator にする (= consumer の break で
		// 共有 queue を終端させない)。
		for (;;) {
			const { value, done } = await this.#datagrams.next();
			if (done) return;
			yield value;
		}
	}

	async *events(): AsyncIterableIterator<ConnectionEvent> {
		if (this.#terminal !== undefined) {
			yield this.#terminal;
			return;
		}
		yield { type: "connected", remoteAddr: this.#url };
		// yield から再開までの間に終端していれば sink を待たずに返す
		// (= 終端の通知は登録済み sink にしか届かないので、 ここで拾わないと永久に待つ)。
		if (this.#terminal !== undefined) {
			yield this.#terminal;
			return;
		}
		const event = await new Promise<ConnectionEvent>((resolve) => {
			this.#eventSinks.add(resolve);
		});
		yield event;
	}

	async close(reason?: string): Promise<void> {
		if (this.#closedError !== undefined) return;
		try {
			this.#ws.close(CLOSE_NORMAL, truncateCloseReason(reason ?? ""));
		} catch {
			// 既に閉じている
		}
		this.#teardown(
			{ type: "disconnected", reason: reason ?? "closed by client" },
			new UnisonTransportError("connection closed by client", "transport"),
		);
	}
}

/** close reason を UTF-8 123 byte 以内に収める (= 超えるなら付けない) */
function truncateCloseReason(reason: string): string {
	return new TextEncoder().encode(reason).byteLength <= MAX_CLOSE_REASON_BYTES
		? reason
		: "";
}

/**
 * WebSocket の接続先 URL を検証する。
 *
 * - scheme は `ws:` / `wss:` のみ。
 * - 平文 `ws://` は loopback に限る (= `unison.auth` の credential を平文で
 *   ネットワークへ流さない。 trust gate の cert pinning 制限と同じ方針)。
 */
function enforceWebSocketUrl(url: string): void {
	let parsed: URL;
	try {
		parsed = new URL(url);
	} catch {
		throw new Error(`invalid connection URL: ${url}`);
	}
	if (parsed.protocol !== "ws:" && parsed.protocol !== "wss:") {
		throw new Error(
			`WebSocket URL must be ws:// or wss://; got "${parsed.protocol}"`,
		);
	}
	if (parsed.protocol === "ws:" && !isLoopbackHost(parsed.hostname)) {
		throw new Error(
			`plaintext ws:// is restricted to localhost; use wss:// for host "${parsed.hostname}"`,
		);
	}
}

/** WebSocket Mux の `Transport` 実装 */
export class WebSocketTransport implements Transport {
	connect(opts: ConnectOptions): Promise<Connection> {
		return connect(opts.url, opts);
	}
}

/**
 * WebSocket Mux 接続を確立し `Connection` を返す。
 *
 * - WebSocket 非対応環境では `WebSocketUnsupportedError`。
 * - subprotocol `unison-mux.v1` に server が合意しなければ reject。
 * - `opts.trust` の cert pinning は WebSocket では使えない (= browser の
 *   WebSocket API に相当機能が無い)。 `wss://` は常に system CA で検証される。
 * - `opts.signal` は connection 全体の kill-switch (= WebTransport と同じ)。
 */
export async function connect(
	url: string,
	opts: ConnectOptions = { url },
): Promise<Connection> {
	if (typeof WebSocket === "undefined") {
		throw new WebSocketUnsupportedError();
	}
	enforceWebSocketUrl(url);
	const { signal } = opts;
	signal?.throwIfAborted();

	const ws = new WebSocket(url, [WEBSOCKET_SUBPROTOCOL]);
	ws.binaryType = "arraybuffer";

	const connection = await new Promise<WebSocketConnection>(
		(resolve, reject) => {
			const cleanup = (): void => {
				ws.removeEventListener("open", onOpen);
				ws.removeEventListener("error", onFail);
				ws.removeEventListener("close", onFail);
				signal?.removeEventListener("abort", onAbort);
			};
			const onOpen = (): void => {
				cleanup();
				if (ws.protocol !== WEBSOCKET_SUBPROTOCOL) {
					ws.close(CLOSE_PROTOCOL_VIOLATION, "subprotocol mismatch");
					reject(
						new UnisonTransportError(
							`server did not agree on the "${WEBSOCKET_SUBPROTOCOL}" subprotocol ` +
								`(got "${ws.protocol}")`,
							"transport",
						),
					);
					return;
				}
				// open を処理する同じ task 内で listener を張る (= 直後の message を取りこぼさない)
				resolve(new WebSocketConnection(url, ws));
			};
			const onFail = (): void => {
				cleanup();
				reject(
					new UnisonTransportError(
						`WebSocket connect failed: ${url}`,
						"transport",
					),
				);
			};
			const onAbort = (): void => {
				cleanup();
				ws.close();
				reject(signal?.reason);
			};
			ws.addEventListener("open", onOpen);
			ws.addEventListener("error", onFail);
			ws.addEventListener("close", onFail);
			signal?.addEventListener("abort", onAbort, { once: true });
		},
	);

	// 確立後の abort → connection を畳む (= 配下 stream も全て tear down)
	signal?.addEventListener("abort", () => void connection.close("aborted"), {
		once: true,
	});
	return connection;
}
