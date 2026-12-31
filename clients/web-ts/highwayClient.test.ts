/**
 * Run with Node 23.6 or later: `node --test clients/web-ts/highwayClient.test.ts`
 *
 * The last test needs the programs. Build `hw-core`, `hw-adapter-sim` and `hw-client-gateway`,
 * and name their directory in HIGHWAY_BIN, or it is skipped.
 */
import assert from "node:assert/strict";
import { type ChildProcess, spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, mock, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";

import {
  type Book,
  type Handlers,
  HighwaySocket,
  type Instrument,
  KEYS,
  type SocketState,
  type Trade,
} from "./highwayClient.ts";

/** Little-endian fields of a frame of the gateway: [size in bytes, value]. */
function frame(type: number, flags: number, ...fields: Array<[1 | 2 | 4 | 8, number | bigint] | string>) {
  const bytes: number[] = [];
  const put = (size: number, value: number | bigint) => {
    for (let i = 0; i < size; i++) bytes.push(Number((BigInt(value) >> BigInt(8 * i)) & 0xffn));
  };
  for (const field of fields) {
    if (typeof field === "string") {
      put(2, field.length);
      bytes.push(...new TextEncoder().encode(field));
    } else {
      put(...field);
    }
  }
  const body = bytes.splice(0);
  put(4, body.length + 6);
  return [...bytes, type, flags, ...body];
}

const loginAck = (ok: boolean) => frame(0x02, 0, [4, 1], [4, 20_000], [1, ok ? 1 : 0]);
const path = (id: number, name: string) => frame(0x21, 0, [4, id], name);
const values = (id: number, flags: number, pairs: Array<[number, number]>) =>
  frame(0x20, flags, [4, id], [8, 1], [1, pairs.length], ...pairs.flatMap(([k, v]): Array<[2 | 8, number]> => [[2, k], [8, v]]));
const trade = (id: number, tradeId: number) =>
  frame(0x24, 0, [4, id], [8, 1], [8, 5], [8, tradeId], [8, -100], [8, 2], [1, 1], [1, 2]);
const gap = (id: number) => frame(0x30, 0, [2, 9], [4, id], [1, 4]);
const book = (id: number, bids: number[]) =>
  frame(0x22, 1, [4, id], [8, 1], [1, 2], [1, bids.length], [1, 0], ...bids.flatMap((p): Array<[4 | 8, number]> => [[8, p], [8, 1], [4, 1]]));

class FakeSocket {
  static all: FakeSocket[] = [];
  static get last(): FakeSocket {
    return FakeSocket.all.at(-1)!;
  }
  binaryType = "";
  sent: Uint8Array[] = [];
  closed = false;
  onopen: (() => void) | null = null;
  onmessage: ((event: { data: unknown }) => void) | null = null;
  onclose: ((event: { code: number; reason: string }) => void) | null = null;
  readonly protocol: string;
  constructor(_url: string, protocol: string) {
    this.protocol = protocol;
    FakeSocket.all.push(this);
  }
  send(bytes: Uint8Array) {
    this.sent.push(bytes);
  }
  close() {
    this.closed = true;
  }
  receive(...frames: number[][]) {
    this.onmessage?.({ data: new Uint8Array(frames.flat()).buffer });
  }
  /** What was subscribed: [id, classes, interval, pattern]. */
  requests() {
    return this.sent.filter((b) => b[4] === 0x10).map((b) => {
      const view = new DataView(b.buffer);
      return [view.getUint32(6, true), b[5], view.getUint32(10, true), new TextDecoder().decode(b.subarray(32))];
    });
  }
}

const states: Array<[SocketState, string]> = [];
let client: HighwaySocket;

beforeEach(() => {
  mock.timers.enable({ apis: ["setTimeout", "setInterval", "Date"], now: 1_000_000 });
  FakeSocket.all = [];
  states.length = 0;
});
afterEach(() => {
  client.close();
  mock.timers.reset();
});

/** Let promises run, which mocked timers do not hold up. */
const settle = () => new Promise<void>((done) => setImmediate(done));

async function connected(token: string | (() => string) = "secret"): Promise<FakeSocket> {
  client = new HighwaySocket({
    url: "ws://x",
    token,
    WebSocket: FakeSocket as unknown as typeof WebSocket,
    onState: (state, reason) => states.push([state, reason]),
  });
  await settle();
  return opened();
}

function opened(): FakeSocket {
  const socket = FakeSocket.last;
  socket.onopen!();
  socket.receive(loginAck(true));
  return socket;
}

function recorder() {
  const log: unknown[] = [];
  const handlers: Handlers = {
    onValues: (i, changed) => log.push(["values", i.path, changed.map((k) => Number(i.values.get(k)))]),
    onBook: (i, b: Book) => log.push(["book", i.path, b.bids.map((l) => Number(l.price))]),
    onTrade: (i, t: Trade) => log.push(["trade", i.path, Number(t.tradeId)]),
    onStale: (i: Instrument) => log.push(["stale", i.path, i.stale]),
    onGap: (i) => log.push(["gap", i?.path ?? null]),
  };
  return { log, handlers, take: () => log.splice(0) };
}

test("the keys are those of hw-types", () => {
  client = new HighwaySocket({ url: "", token: "", WebSocket: FakeSocket as unknown as typeof WebSocket });
  const source = readFileSync(new URL("../../crates/hw-types/src/keys.rs", import.meta.url), "utf8");
  const ids = new Map([...source.matchAll(/pub const (KEY_\w+): KeyId = (\d+);/g)].map((m) => [m[1], Number(m[2])]));
  const names = [...source.matchAll(/KeyDef \{ id: (KEY_\w+), name: "(\w+)"/g)];
  const expected = names.map((m) => [m[2], ids.get(m[1]!)]);
  assert.ok(expected.length > 100);
  assert.deepEqual(new Map(Object.entries(KEYS)), new Map(expected as Array<[string, number]>));
});

test("values, books and trades reach the subscriptions that want them", async () => {
  const socket = await connected();
  assert.equal(socket.protocol, "highway.v1");
  const [one, all] = [recorder(), recorder()];
  client.subscribe({ pattern: "test.board.one", keys: [KEYS.BID], book: 1, everyMs: 250 }, one.handlers);
  client.subscribe({ pattern: "TEST.*", keys: [KEYS.LAST], trades: true, book: 5 }, all.handlers);
  assert.deepEqual(socket.requests(), [
    [1, 1, 250, "test.board.one"],
    [2, 2, 250, "OB1.test.board.one"],
    [3, 5, 0, "TEST.*"],
    [4, 2, 0, "OB5.TEST.*"],
  ]);
  socket.receive(
    path(7, "TEST.BOARD.ONE"),
    values(7, 1, [[KEYS.BID, 41], [KEYS.LAST, 40], [KEYS.DECIMALS, 2]]),
    // A kind of frame from the future.
    frame(0x7f, 0, [8, 1]),
    book(7, [100, 99]),
    trade(7, 88),
    gap(7),
    trade(9, 1),
  );
  assert.deepEqual(one.take(), [
    ["stale", "TEST.BOARD.ONE", false],
    ["values", "TEST.BOARD.ONE", [41]],
    ["book", "TEST.BOARD.ONE", [100]],
  ]);
  assert.deepEqual(all.take(), [
    ["stale", "TEST.BOARD.ONE", false],
    ["values", "TEST.BOARD.ONE", [40]],
    ["book", "TEST.BOARD.ONE", [100, 99]],
    ["trade", "TEST.BOARD.ONE", 88],
    ["gap", "TEST.BOARD.ONE"],
  ]);
  socket.receive(values(7, 5, [[KEYS.SRC_STATUS, 1]]));
  assert.deepEqual(one.take(), [["stale", "TEST.BOARD.ONE", true]]);
});

test("a * stands for any characters, as at the gateway", async () => {
  const socket = await connected();
  const heard: string[] = [];
  const patterns = ["*", "te*", "*.ONE", "T*BOARD*ONE", "T*BOARD*RD*", "TEST.BOARD.ONE*", "TEST.BOARD.ONE*E", "*X*", "TEST"];
  for (const pattern of patterns) {
    client.subscribe({ pattern, trades: true }, { onTrade: () => void heard.push(pattern) });
  }
  socket.receive(path(1, "TEST.BOARD.ONE"), trade(1, 1));
  assert.deepEqual(heard, ["*", "te*", "*.ONE", "T*BOARD*ONE", "TEST.BOARD.ONE*"]);
});

test("a closed subscription is ended at the gateway and hears nothing more", async () => {
  const socket = await connected();
  const { handlers, take } = recorder();
  const sub = client.subscribe({ pattern: "TEST.BOARD.ONE", keys: [KEYS.BID], book: 5 }, handlers);
  socket.receive(path(7, "TEST.BOARD.ONE"));
  sub.close();
  sub.close();
  const ended = socket.sent.filter((b) => b[4] === 0x11).map((b) => b[6]);
  assert.deepEqual(ended, [1, 2]);
  socket.receive(values(7, 0, [[KEYS.BID, 1]]), path(8, "TEST.BOARD.ONE"), values(8, 0, [[KEYS.BID, 1]]));
  assert.deepEqual(take(), []);
});

test("after a restart of the hub everything is asked for again, with new numbers", async () => {
  let tokens = 0;
  const first = await connected(() => `token${++tokens}`);
  const { handlers, take } = recorder();
  client.subscribe({ pattern: "TEST.BOARD.ONE", keys: [KEYS.BID], trades: true }, handlers);
  first.receive(path(1, "TEST.BOARD.ONE"), values(1, 0, [[KEYS.BID, 5]]));
  take();
  first.onclose!({ code: 4012, reason: "data source restarted" });
  assert.deepEqual(take(), [["stale", "TEST.BOARD.ONE", true]]);
  assert.deepEqual(states.at(-1), ["waiting", "data source restarted (4012)"]);
  mock.timers.tick(5_000);
  await settle();
  const second = opened();
  assert.notEqual(second, first);
  assert.equal(tokens, 2);
  assert.equal(second.requests().length, 1);
  assert.deepEqual(take(), [["gap", null]]);
  // What the old connection still says does not count.
  first.receive(values(1, 0, [[KEYS.BID, 6]]));
  second.receive(path(2, "TEST.BOARD.ONE"), values(1, 0, [[KEYS.BID, 7]]), values(2, 0, [[KEYS.BID, 8]]));
  assert.deepEqual(take(), [["stale", "TEST.BOARD.ONE", false], ["values", "TEST.BOARD.ONE", [8]]]);
});

test("the waits grow while the hub starts again and again", async () => {
  await connected();
  const start = FakeSocket.all.length;
  for (let second = 0; second < 600; second++) {
    if (!FakeSocket.last.closed && FakeSocket.last.onclose !== null) {
      FakeSocket.last.onclose({ code: 4012, reason: "data source restarted" });
    }
    const before = FakeSocket.all.length;
    mock.timers.tick(1_000);
    await settle();
    if (FakeSocket.all.length > before) opened();
  }
  const attempts = FakeSocket.all.length - start;
  assert.ok(attempts > 10 && attempts < 50, `${attempts} connections in ten minutes`);
});

test("a book without any values is live, also after a new connection", async () => {
  const first = await connected();
  const { handlers, take } = recorder();
  client.subscribe({ pattern: "TEST.BOARD.ONE", book: 5 }, handlers);
  first.receive(path(1, "TEST.BOARD.ONE"), book(1, [5]));
  assert.deepEqual(take(), [["stale", "TEST.BOARD.ONE", false], ["book", "TEST.BOARD.ONE", [5]]]);
  first.onclose!({ code: 4012, reason: "data source restarted" });
  assert.deepEqual(take(), [["stale", "TEST.BOARD.ONE", true]]);
  mock.timers.tick(5_000);
  await settle();
  const second = opened();
  second.receive(path(2, "TEST.BOARD.ONE"), book(2, [6]));
  assert.deepEqual(take(), [["stale", "TEST.BOARD.ONE", false], ["book", "TEST.BOARD.ONE", [6]]]);
  // Once the gateway has said that the source is stale, a book does not end that.
  second.receive(values(2, 4, [[KEYS.SRC_STATUS, 1]]), book(2, [7]));
  assert.deepEqual(take(), [["stale", "TEST.BOARD.ONE", true], ["book", "TEST.BOARD.ONE", [7]]]);
  second.receive(values(2, 0, [[KEYS.SRC_STATUS, 0]]));
  assert.deepEqual(take(), [["stale", "TEST.BOARD.ONE", false]]);
});

test("what the new run of the hub does not send is gone, and not live", async () => {
  const first = await connected();
  const { handlers, take } = recorder();
  let shown: Instrument | undefined;
  const onStale = (i: Instrument) => void (shown = i);
  client.subscribe({ pattern: "TEST.*", keys: [KEYS.BID, KEYS.LAST], book: 5 }, { ...handlers, onStale });
  first.receive(path(1, "TEST.BOARD.ONE"), values(1, 0, [[KEYS.BID, 5], [KEYS.LAST, 4]]), book(1, [5]));
  first.onclose!({ code: 4012, reason: "data source restarted" });
  // Until then the old values stay, marked stale.
  assert.deepEqual([shown!.stale, shown!.values.size, shown!.book?.bids.length], [true, 2, 1]);
  mock.timers.tick(5_000);
  await settle();
  const second = opened();
  take();
  second.receive(path(3, "TEST.BOARD.ONE"), values(3, 0, [[KEYS.BID, 7]]));
  assert.equal(shown!.stale, false);
  assert.deepEqual([...shown!.values], [[KEYS.BID, 7n]]);
  assert.equal(shown!.book, null);
  // The answer to the second request names it again, which changes nothing.
  second.receive(book(3, [8]), path(3, "TEST.BOARD.ONE"));
  assert.deepEqual([shown!.values.size, shown!.book!.bids.length], [1, 1]);
});

test("a refused login is not repeated", async () => {
  const socket = await connected();
  socket.receive(loginAck(false));
  socket.onclose!({ code: 4001, reason: "login refused" });
  assert.deepEqual(states.at(-1), ["closed", "login refused (4001)"]);
  mock.timers.tick(100_000);
  await settle();
  assert.equal(FakeSocket.all.length, 1);
  assert.throws(() => client.subscribe({ pattern: "A" }, {}));
});

test("after a change of rights it connects again at once, but not over and over", async () => {
  const first = await connected();
  const change = { code: 4014, reason: "access has changed, connect again" };
  first.onclose!(change);
  assert.deepEqual(states.at(-1), ["waiting", "access has changed, connect again (4014)"]);
  mock.timers.tick(1);
  await settle();
  assert.equal(FakeSocket.all.length, 2);
  opened().onclose!(change);
  mock.timers.tick(400);
  await settle();
  assert.equal(FakeSocket.all.length, 2, "a second change right away waits");
  mock.timers.tick(10_000);
  await settle();
  assert.equal(FakeSocket.all.length, 3);
  opened().onclose!(change);
  mock.timers.tick(1);
  await settle();
  assert.equal(FakeSocket.all.length, 4, "a later one is at once again");
});

test("attempts get rarer, and start over after a success", async () => {
  await connected();
  const waits: number[] = [];
  for (let i = 0; i < 8; i++) {
    FakeSocket.last.onclose!({ code: 1006, reason: "" });
    const count = FakeSocket.all.length;
    let waited = 0;
    while (FakeSocket.all.length === count) {
      mock.timers.tick(100);
      waited += 100;
      await settle();
    }
    waits.push(waited);
  }
  const limits = [1, 2, 4, 8, 16, 30, 30, 30].map((s) => s * 1_000);
  waits.forEach((w, i) => assert.ok(w >= limits[i]! / 2 && w <= limits[i]! + 100, `${i}: ${w}`));
  const socket = opened();
  mock.timers.tick(30_000);
  socket.onclose!({ code: 1006, reason: "" });
  mock.timers.tick(1_000);
  await settle();
  assert.equal(states.at(-1)![0], "connecting");
});

/** How often it connects in ten minutes, if each login is good and `code` comes right after it. */
async function attemptsWith(code: number): Promise<number> {
  await connected();
  let seen = 0;
  for (let i = 0; i < 6_000; i++) {
    if (FakeSocket.all.length > seen) {
      seen = FakeSocket.all.length;
      if (seen > 1) opened();
      FakeSocket.last.onclose!({ code, reason: "" });
    }
    mock.timers.tick(100);
    await settle();
  }
  return seen;
}

for (const [code, what] of [[4011, "too many connections of the user"], [4013, "no room"]] as const) {
  test(`a login that ends at once in ${code}, ${what}, is not tried every second`, async () => {
    const attempts = await attemptsWith(code);
    assert.ok(attempts >= 10 && attempts <= 47, `${attempts}`);
  });
}

test("with too many connections of the user the first wait is long already", async () => {
  const socket = await connected();
  socket.onclose!({ code: 4011, reason: "" });
  mock.timers.tick(14_900);
  await settle();
  assert.equal(FakeSocket.all.length, 1);
  mock.timers.tick(15_200);
  await settle();
  assert.equal(FakeSocket.all.length, 2);
});

test("a silent connection is replaced, one that answers is kept", async () => {
  const socket = await connected();
  for (let i = 0; i < 10; i++) {
    mock.timers.tick(21_000);
    assert.equal(socket.sent.at(-1)![4], 0x40, "asks for a sign of life");
    socket.receive(frame(0x40, 0, [8, 1]));
  }
  assert.equal(client.state, "open");
  mock.timers.tick(46_000);
  assert.equal(client.state, "waiting");
  assert.ok(socket.closed);
});

test("many subscriptions are sent no faster than the gateway allows", async () => {
  const socket = await connected();
  for (let i = 0; i < 1_000; i++) client.subscribe({ pattern: `TEST.BOARD.S${i}` }, {});
  assert.equal(socket.requests().length, 450);
  // In steps, because a mocked timer sees only the end of a tick.
  const pass = (ms: number) => {
    for (let i = 0; i < ms / 100; i++) mock.timers.tick(100);
  };
  pass(2_000);
  const later = socket.requests().length;
  assert.ok(later > 520 && later <= 540, `${later}`);
  pass(12_000);
  const patterns = socket.requests().map((r) => r[3]);
  assert.deepEqual(patterns, Array.from({ length: 1_000 }, (_, i) => `TEST.BOARD.S${i}`));
});

test("wrong requests are refused at once", async () => {
  await connected();
  for (const wrong of [{ pattern: " " }, { pattern: "ob10.A" }, { pattern: "A", book: 51 }, { pattern: "A", everyMs: 10 }, { pattern: "A", keys: [128] }]) {
    assert.throws(() => client.subscribe(wrong, {}), RangeError);
  }
});

const bin = process.env["HIGHWAY_BIN"];

async function freePort(): Promise<number> {
  const server = createServer();
  await new Promise<void>((done) => server.listen(0, "127.0.0.1", done));
  const { port } = server.address() as { port: number };
  await new Promise((done) => server.close(done));
  return port;
}

test("against the real programs, over a restart of the hub", { skip: !bin, timeout: 60_000 }, async () => {
  mock.timers.reset();
  const dir = mkdtempSync(join(tmpdir(), "highway-web-ts-"));
  const [hubPort, port, adminPort] = [await freePort(), await freePort(), await freePort()];
  const token = "test-token";
  writeFileSync(join(dir, "core.toml"), `
[node]
name = "web-ts"
instrument_capacity = 64
broadcast_capacity = 4096
snapshot_dir = "${dir}/snap"
[runtime]
[gateway]
tcp = "127.0.0.1:${hubPort}"
[rbac]
mode = "enforced"
allow_anonymous_market_data = false
[[rbac.tokens]]
token = "${token}"
principal = "test"
[[adapters]]
name = "sim"
source_id = 99
shm_path = "${dir}/sim.ring"
capacity = 4096
`);
  writeFileSync(join(dir, "token"), token);
  const running: ChildProcess[] = [];
  const start = (name: string, ...args: string[]) => {
    const child = spawn(join(bin!, name), args, { stdio: "ignore" });
    running.push(child);
    return child;
  };
  const startHub = () => start("hw-core", "--config", join(dir, "core.toml"));
  const until = async (what: string, done: () => boolean) => {
    for (let i = 0; !done(); i++) {
      assert.ok(i < 400, `never happened: ${what}`);
      await sleep(50);
    }
  };
  try {
    const hub = startHub();
    await sleep(500);
    start("hw-adapter-sim", "--shm", join(dir, "sim.ring"), "--symbols", "SIM.EQ.ONE,SIM.EQ.TWO");
    start("hw-client-gateway", "--hub", `127.0.0.1:${hubPort}`, "--hub-token-file", join(dir, "token"),
      "--bind", `127.0.0.1:${port}`, "--admin-bind", `127.0.0.1:${adminPort}`);

    const url = `ws://127.0.0.1:${port}/v2/stream`;
    const refused: string[] = [];
    client = new HighwaySocket({ url, token, onState: (state, reason) => states.push([state, reason]) });
    const seen = new Set<string>();
    let [books, trades, gaps] = [0, 0, 0];
    client.subscribe({ pattern: "SIM.EQ.*", keys: [KEYS.BID, KEYS.OFFER], book: 3, trades: true, everyMs: 50 }, {
      onValues(i) {
        const [bid, offer] = [i.values.get(KEYS.BID), i.values.get(KEYS.OFFER)];
        if (bid !== undefined && offer !== undefined) seen.add(i.path);
      },
      onBook(_i, b) {
        books += 1;
        assert.ok(b.bids.length <= 3 && b.asks.length <= 3);
        if (b.bids[0] && b.asks[0]) assert.ok(b.bids[0].price < b.asks[0].price);
      },
      onTrade: () => void (trades += 1),
      onGap: () => void (gaps += 1),
    });
    const all = () => seen.size === 2 && books > 10 && trades > 10;
    await until("data", all);

    const stranger = new HighwaySocket({ url, token: "wrong", onState: (_s, reason) => refused.push(reason) });
    await until("a refusal", () => stranger.state === "closed");
    assert.match(refused.at(-1)!, /4001/);

    hub.kill();
    await new Promise((done) => hub.once("exit", done));
    startHub();
    await until("the end of the old connection", () => states.some(([, reason]) => reason.includes("4012")));
    seen.clear();
    [books, trades] = [0, 0];
    await until("data again", all);
    assert.ok(gaps > 0);
  } finally {
    client.close();
    for (const child of running) child.kill();
    await sleep(300);
    rmSync(dir, { recursive: true, force: true });
  }
});
