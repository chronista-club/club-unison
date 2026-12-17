/**
 * `WebTransportConnection.events()` の終端 event 配送。
 *
 * 回帰: `connected` を yield した後、 consumer が次を引くまでの間に close
 * されると、 終端 event が未登録の sink にしか配られず `events()` が永久に
 * 待っていた。
 */

import { describe, expect, it } from "vitest";
import type { ConnectionEvent } from "../../src/transport/types.js";
import { WebTransportConnection } from "../../src/transport/web_transport.js";

/** `closed` が解決しない最小の WebTransport fake */
function fakeWebTransport(): WebTransport {
  return {
    closed: new Promise(() => undefined),
    close: () => undefined,
  } as unknown as WebTransport;
}

describe("WebTransportConnection.events", () => {
  it("connected の直後に close されても終端 event を受け取れる", async () => {
    const conn = new WebTransportConnection("https://localhost:4433", fakeWebTransport());
    const received: ConnectionEvent[] = [];
    const consuming = (async () => {
      for await (const ev of conn.events()) received.push(ev);
    })();
    // consumer が connected を受け取った直後 (= 次の next() 前) に close する
    await conn.close("bye");
    await consuming;
    expect(received).toEqual([
      { type: "connected", remoteAddr: "https://localhost:4433" },
      { type: "disconnected", reason: "bye" },
    ]);
  });
});
