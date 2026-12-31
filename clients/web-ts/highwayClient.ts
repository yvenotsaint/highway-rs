/**
 * Zero-dependency TypeScript client for Highway, in one file to copy into a project.
 *
 * `HighwaySocket` connects to `hw-client-gateway` over a websocket, logs in, keeps
 * subscriptions over lost connections and calls back with values, books and trades. The
 * functions below it encode and decode single frames.
 *
 * Frame header (6 bytes, little-endian):
 *   [len: u32][type: u8][flags: u8][payload: len - 6 bytes]
 */

export const MSG_LOGIN = 0x01;
export const MSG_LOGIN_ACK = 0x02;
export const MSG_SUBSCRIBE = 0x10;
export const MSG_UNSUBSCRIBE = 0x11;
export const MSG_SUB_ACK = 0x12;
export const MSG_KV_BATCH = 0x20;
export const MSG_PATH_INFO = 0x21;
export const MSG_BOOK_SNAP = 0x22;
export const MSG_BOOK_DELTA = 0x23;
export const MSG_TRADE = 0x24;
export const MSG_STATUS = 0x30;
export const MSG_HEARTBEAT = 0x40;

export const KEY_BID = 0;
export const KEY_OFFER = 1;
export const KEY_LAST = 2;
export const KEY_THEORPRICE = 29;
export const KEY_UPDATETIME = 32;
export const KEY_SRC_STATUS = 34;
export const KEY_DECIMALS = 46;

/** The number of every key, by its name in `hw-types`. */
export const KEYS = {
  BID: 0, OFFER: 1, LAST: 2, QTY: 3, TIME: 4, BIDDEPTH: 5, OFFERDEPTH: 6, BIDDEPTHT: 7,
  OFFERDEPTHT: 8, NUMBIDS: 9, NUMOFFERS: 10, OPEN: 11, HIGH: 12, LOW: 13, CHANGE: 14,
  NUMTRADES: 15, VOLTODAY: 16, VALTODAY: 17, WAPRICE: 18, CLOSEPRICE: 19, LCLOSEPRICE: 20,
  LCURRENTPRICE: 21, MARKETPRICE: 22, MARKETPRICETODAY: 23, YIELD: 24, DURATION: 25,
  SETTLEPRICE: 26, OPENPOSITION: 27, VOLAT: 28, THEORPRICE: 29, SWAPRATE: 30, TRADINGSTATUS: 31,
  UPDATETIME: 32, SEQ: 33, SRC_STATUS: 34, TRADE_SESSION_DATE: 35, TRADINGSESSION: 36, VERSION: 37,
  ASOF: 38, VALUE: 39, SECID: 40, BOARDID: 41, SHORTNAME: 42, SECNAME: 43, ISIN: 44,
  CURRENCYID: 45, DECIMALS: 46, MINSTEP: 47, LOTSIZE: 48, PREVPRICE: 49, PREVLEGALCLOSEPRICE: 50,
  PREVWAPRICE: 51, FACEVALUE: 52, FACEUNIT: 53, MATDATE: 54, COUPONVALUE: 55, COUPONPERCENT: 56,
  COUPONPERIOD: 57, NEXTCOUPON: 58, ACCRUEDINT: 59, STEPPRICE: 60, INITIALMARGIN: 61,
  HIGHLIMIT: 62, LOWLIMIT: 63, PREVSETTLEPRICE: 64, SETTLEPRICE_CLR: 65, LASTTRADEDATE: 66,
  OPTIONTYPE: 67, STRIKE: 68, UNDERLYINGASSET: 69, ASSETCODE: 70, STATUS: 71, POS_OPEN: 72,
  POS_CURRENT: 73, POS_PLANNED: 74, POS_AVG_PRICE: 75, POS_VM: 76, CASH_OPEN: 77, CASH_CURRENT: 78,
  CASH_BLOCKED: 79, CASH_AVAIL: 80, LIMIT_VALUE: 81, LIMIT_USED: 82, CASH_OBLIG_BUY: 83,
  CASH_OBLIG_SELL: 84, CASH_NET_OBLIG: 85, CASH_COLLATERAL: 86, POS_OBLIG_BUY: 87,
  POS_OBLIG_SELL: 88, POS_NET_OBLIG: 89, POS_BLOCKED: 90, MARK_PRICE: 91, INDEX_PRICE: 92,
  FUNDING_RATE: 93, NEXT_FUNDING_TS: 94, PREDICTED_FUNDING: 95, QTY_DECIMALS: 96, AMT_DECIMALS: 97,
  DELTA: 98, GAMMA: 99, VEGA: 100, THETA: 101, MARK_IV: 102, BID_IV: 103, ASK_IV: 104,
  UNDERLYING_PX: 105, POS_LIQ_PRICE: 106, POS_LEVERAGE: 107, POS_IM: 108, POS_MM: 109,
  CASH_EQUITY: 110, PORTFOLIO_DELTA: 111, PORTFOLIO_GAMMA: 112, PORTFOLIO_VEGA: 113,
  PORTFOLIO_THETA: 114, LOTDIVIDER: 115, OPEN24H: 116, HIGH24H: 117, LOW24H: 118, VOL24H: 119,
  VAL24H: 120, DUE_DATE: 121, COUNT: 122, UPDATE_NO: 123, LOADED_AT: 124, CASH_DEBT: 125,
} as const;

/** Classes of data in a `Subscribe` frame. */
export const CLASS_KV = 1;
export const CLASS_BOOK = 2;
export const CLASS_TRADE = 4;

/** Bit of a `kv_batch`: the source of the values is lost, and they may be old. */
export const FLAG_STALE = 4;

export const STATUS_GAP = 4;

export interface BookLevel {
  price: bigint;
  qty: bigint;
  numOrders: number;
}

export interface BookLevelOp {
  price: bigint;
  qty: bigint;
  numOrders: number;
  side: number;
  action: number;
  level: number;
}

export type HighwayServerFrame =
  | { kind: "login_ack"; sessionId: number; heartbeatMs: number; ok: boolean }
  | { kind: "sub_ack"; reqId: number; resolvedCount: number; snapshotSeq: bigint }
  | { kind: "path_info"; inst: number; path: string }
  | { kind: "kv_batch"; inst: number; seq: bigint; flags: number; pairs: Array<[number, bigint]> }
  | { kind: "book_snap"; inst: number; seq: bigint; decimals: number; bids: BookLevel[]; asks: BookLevel[] }
  | { kind: "book_delta"; inst: number; seq: bigint; rptSeq: number; decimals: number; ops: BookLevelOp[] }
  | {
      kind: "trade";
      inst: number;
      seq: bigint;
      tsVenue: bigint;
      tradeId: bigint;
      price: bigint;
      qty: bigint;
      aggressorSide: number;
      decimals: number;
    }
  | { kind: "status"; source: number; inst: number; status: number }
  | { kind: "heartbeat"; tsNs: bigint };

const encoder = new TextEncoder();
const decoder = new TextDecoder();

export function encodeLoginFrame(token: string, clientName: string): Uint8Array {
  const t = encoder.encode(token);
  const c = encoder.encode(clientName);
  const total = 6 + 2 + t.length + 2 + c.length;
  const buf = new Uint8Array(total);
  const view = new DataView(buf.buffer);
  view.setUint32(0, total, true);
  view.setUint8(4, MSG_LOGIN);
  view.setUint8(5, 0);
  view.setUint16(6, t.length, true);
  buf.set(t, 8);
  const off = 8 + t.length;
  view.setUint16(off, c.length, true);
  buf.set(c, off + 2);
  return buf;
}

export function encodeSubscribeFrame(
  reqId: number,
  throttleMs: number,
  keyMaskLo: bigint,
  keyMaskHi: bigint,
  pattern: string,
  classMask = 0,
): Uint8Array {
  const p = encoder.encode(pattern);
  const total = 6 + 4 + 4 + 16 + 2 + p.length;
  const buf = new Uint8Array(total);
  const view = new DataView(buf.buffer);
  view.setUint32(0, total, true);
  view.setUint8(4, MSG_SUBSCRIBE);
  view.setUint8(5, classMask);
  view.setUint32(6, reqId, true);
  view.setUint32(10, throttleMs, true);
  view.setBigUint64(14, keyMaskLo, true);
  view.setBigUint64(22, keyMaskHi, true);
  view.setUint16(30, p.length, true);
  buf.set(p, 32);
  return buf;
}

export function encodeUnsubscribeFrame(reqId: number): Uint8Array {
  const buf = new Uint8Array(10);
  const view = new DataView(buf.buffer);
  view.setUint32(0, buf.length, true);
  view.setUint8(4, MSG_UNSUBSCRIBE);
  view.setUint32(6, reqId, true);
  return buf;
}

export function encodeHeartbeatFrame(tsNs: bigint): Uint8Array {
  const buf = new Uint8Array(14);
  const view = new DataView(buf.buffer);
  view.setUint32(0, buf.length, true);
  view.setUint8(4, MSG_HEARTBEAT);
  view.setBigUint64(6, tsNs, true);
  return buf;
}

export function decodeServerFrame(buf: Uint8Array): { consumed: number; frame: HighwayServerFrame } | null {
  if (buf.byteLength < 6) return null;
  const view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  const total = view.getUint32(0, true);
  if (total < 6 || buf.byteLength < total) return null;
  const type = view.getUint8(4);
  const flags = view.getUint8(5);
  const pOff = 6;

  switch (type) {
    case MSG_LOGIN_ACK:
      return {
        consumed: total,
        frame: {
          kind: "login_ack",
          sessionId: view.getUint32(pOff, true),
          heartbeatMs: view.getUint32(pOff + 4, true),
          ok: view.getUint8(pOff + 8) !== 0,
        },
      };
    case MSG_SUB_ACK:
      return {
        consumed: total,
        frame: {
          kind: "sub_ack",
          reqId: view.getUint32(pOff, true),
          resolvedCount: view.getUint32(pOff + 4, true),
          snapshotSeq: view.getBigUint64(pOff + 8, true),
        },
      };
    case MSG_PATH_INFO: {
      const inst = view.getUint32(pOff, true);
      const len = view.getUint16(pOff + 4, true);
      const path = decoder.decode(buf.subarray(pOff + 6, pOff + 6 + len));
      return { consumed: total, frame: { kind: "path_info", inst, path } };
    }
    case MSG_KV_BATCH: {
      const inst = view.getUint32(pOff, true);
      const seq = view.getBigUint64(pOff + 4, true);
      const n = view.getUint8(pOff + 12);
      const pairs: Array<[number, bigint]> = [];
      let off = pOff + 13;
      for (let i = 0; i < n; i++) {
        const k = view.getUint16(off, true);
        const v = view.getBigInt64(off + 2, true);
        pairs.push([k, v]);
        off += 10;
      }
      return { consumed: total, frame: { kind: "kv_batch", inst, seq, flags, pairs } };
    }
    case MSG_BOOK_SNAP: {
      const inst = view.getUint32(pOff, true);
      const seq = view.getBigUint64(pOff + 4, true);
      const decimals = view.getUint8(pOff + 12);
      const nBids = view.getUint8(pOff + 13);
      const nAsks = view.getUint8(pOff + 14);
      let off = pOff + 15;
      const bids: BookLevel[] = [];
      for (let i = 0; i < nBids; i++) {
        bids.push({
          price: view.getBigInt64(off, true),
          qty: view.getBigInt64(off + 8, true),
          numOrders: view.getUint32(off + 16, true),
        });
        off += 20;
      }
      const asks: BookLevel[] = [];
      for (let i = 0; i < nAsks; i++) {
        asks.push({
          price: view.getBigInt64(off, true),
          qty: view.getBigInt64(off + 8, true),
          numOrders: view.getUint32(off + 16, true),
        });
        off += 20;
      }
      return { consumed: total, frame: { kind: "book_snap", inst, seq, decimals, bids, asks } };
    }
    case MSG_BOOK_DELTA: {
      const inst = view.getUint32(pOff, true);
      const seq = view.getBigUint64(pOff + 4, true);
      const rptSeq = view.getUint32(pOff + 12, true);
      const decimals = view.getUint8(pOff + 16);
      const n = view.getUint8(pOff + 17);
      let off = pOff + 18;
      const ops: BookLevelOp[] = [];
      for (let i = 0; i < n; i++) {
        ops.push({
          price: view.getBigInt64(off, true),
          qty: view.getBigInt64(off + 8, true),
          numOrders: view.getUint32(off + 16, true),
          side: view.getUint8(off + 20),
          action: view.getUint8(off + 21),
          level: view.getUint8(off + 22),
        });
        off += 23;
      }
      return { consumed: total, frame: { kind: "book_delta", inst, seq, rptSeq, decimals, ops } };
    }
    case MSG_TRADE: {
      return {
        consumed: total,
        frame: {
          kind: "trade",
          inst: view.getUint32(pOff, true),
          seq: view.getBigUint64(pOff + 4, true),
          tsVenue: view.getBigUint64(pOff + 12, true),
          tradeId: view.getBigUint64(pOff + 20, true),
          price: view.getBigInt64(pOff + 28, true),
          qty: view.getBigInt64(pOff + 36, true),
          aggressorSide: view.getUint8(pOff + 44),
          decimals: view.getUint8(pOff + 45),
        },
      };
    }
    case MSG_STATUS:
      return {
        consumed: total,
        frame: {
          kind: "status",
          source: view.getUint16(pOff, true),
          inst: view.getUint32(pOff + 2, true),
          status: view.getUint8(pOff + 6),
        },
      };
    case MSG_HEARTBEAT:
      return {
        consumed: total,
        frame: { kind: "heartbeat", tsNs: view.getBigUint64(pOff, true) },
      };
    default:
      return null;
  }
}

export function formatScaledPx(mantissa: bigint, decimals: number): string {
  if (decimals <= 0) return mantissa.toString();
  const neg = mantissa < 0n;
  const abs = neg ? -mantissa : mantissa;
  const scale = 10n ** BigInt(decimals);
  const whole = abs / scale;
  const frac = (abs % scale).toString().padStart(decimals, "0");
  return `${neg ? "-" : ""}${whole}.${frac}`;
}

/** The latest state of an instrument. The object stays the same over reconnects. */
export interface Instrument {
  readonly path: string;
  /** Latest values by key. Prices are whole numbers with `decimals` digits after the point. */
  readonly values: ReadonlyMap<number, bigint>;
  /** `null` until one comes. After a reconnect, `book` and `values` start over. */
  readonly book: Book | null;
  readonly decimals: number;
  /** The data may be old: its source or the connection is lost. */
  readonly stale: boolean;
}

export interface Book {
  readonly decimals: number;
  /** Best level first. */
  readonly bids: readonly BookLevel[];
  readonly asks: readonly BookLevel[];
}

export type Trade = Omit<Extract<HighwayServerFrame, { kind: "trade" }>, "kind" | "inst">;

export interface Request {
  /** A path such as `MOEX.TQBR.SBER`, or a pattern with `*`. */
  pattern: string;
  /** Keys whose values are wanted, from `KEYS`. */
  keys?: readonly number[];
  /** Levels of the order book on each side, 1 to 50. */
  book?: number;
  trades?: boolean;
  /**
   * Interval of values and books in milliseconds, 50 to 60000. 100 if absent. When several
   * subscriptions cover an instrument, the shortest interval holds for it.
   */
  everyMs?: number;
}

export interface Handlers {
  /** Values of `instrument` came. `changed` holds the wanted keys among them. */
  onValues?(instrument: Instrument, changed: readonly number[]): void;
  onBook?(instrument: Instrument, book: Book): void;
  onTrade?(instrument: Instrument, trade: Trade): void;
  /** `instrument.stale` has changed. */
  onStale?(instrument: Instrument): void;
  /** Trades may be missing: of `instrument`, or of any if it is `null`. */
  onGap?(instrument: Instrument | null): void;
}

/**
 * - `connecting`: also while logging in
 * - `open`: subscriptions are served
 * - `waiting`: for the next attempt
 * - `closed`: for good, by `close()` or because trying again cannot help
 */
export type SocketState = "connecting" | "open" | "waiting" | "closed";

export interface SocketOptions {
  /** Such as `wss://host/v2/stream`. Never put the token in here. */
  url: string;
  /** The token, or a function that gets a fresh one for every attempt. */
  token: string | (() => string | Promise<string>);
  clientName?: string;
  /** `reason` says why a connection ended. */
  onState?(state: SocketState, reason: string): void;
  /** Another implementation of the browser's `WebSocket`. */
  WebSocket?: typeof WebSocket;
}

export interface Subscription {
  close(): void;
}

const PROTOCOL = "highway.v1";

/** Asked for with every subscription, for `decimals` and `stale`. */
const BASE_KEYS = [KEYS.DECIMALS, KEYS.SRC_STATUS];

const HEARTBEAT_MS = 20_000;
/** Without any message for this long, the connection counts as dead. */
const SILENCE_MS = 45_000;
/** For an attempt, up to the answer to the login. */
const LOGIN_MS = 15_000;
const FIRST_DELAY_MS = 1_000;
const MAX_DELAY_MS = 30_000;
/** After a connection of this length, the waits start over. */
const STEADY_MS = 30_000;
/** After a restart of the hub all clients come back, but not all at once. */
const RESTART_SPREAD_MS = 5_000;
const CODE_RESTART = 4012;
/** Another connection of the same user has to close first, so the first wait is long already. */
const CODE_FULL = 4011;
/** The rights of the token have changed and the gateway could not say what is new. */
const CODE_ACCESS = 4014;
/** A second such close within this time waits as after any lost connection. */
const ACCESS_AGAIN_MS = 10_000;

/** Codes of the gateway after which another attempt would end the same way. */
const FINAL_CODES = new Set([1002, 1003, 1009, 4001, 4009, 4010]);

/** A little below what the gateway allows: requests at once, and more for each second. */
const REQUEST_BURST = 450;
const REQUESTS_PER_SECOND = 45;
const WILDCARD_COST = 51;
const UNSUBSCRIBE_COST = 11;

class InstrumentState implements Instrument {
  readonly path: string;
  readonly values = new Map<number, bigint>();
  book: Book | null = null;
  stale = true;
  /** The subscriptions that cover it. */
  subs: ActiveSubscription[] = [];

  constructor(path: string) {
    this.path = path;
  }

  get decimals(): number {
    return Number(this.values.get(KEYS.DECIMALS) ?? this.book?.decimals ?? 0);
  }
}

interface ActiveSubscription {
  request: Request;
  handlers: Handlers;
  keys: Set<number>;
  matches: (path: string) => boolean;
  /** One for values and trades, and one for a book. */
  ids: number[];
}

function matcher(pattern: string): (path: string) => boolean {
  const wanted = pattern.trim().toUpperCase();
  if (!wanted.includes("*")) return (path) => path === wanted;
  const parts = wanted.split(/\*+/);
  const first = parts[0] ?? "";
  const last = parts[parts.length - 1] ?? "";
  return (path) => {
    if (path.length < first.length + last.length) return false;
    if (!path.startsWith(first) || !path.endsWith(last)) return false;
    const end = path.length - last.length;
    let at = first.length;
    for (const part of parts.slice(1, -1)) {
      const found = path.indexOf(part, at);
      if (found < 0 || found + part.length > end) return false;
      at = found + part.length;
    }
    return true;
  };
}

function checkRequest(request: Request): void {
  const { pattern, keys = [], book, everyMs } = request;
  if (pattern.trim() === "") throw new RangeError("empty pattern");
  if (/^\s*OB\d*\./i.test(pattern)) throw new RangeError("ask for a book with `book`");
  if (!keys.every((key) => Number.isInteger(key) && key >= 0 && key < 128)) {
    throw new RangeError("a key is a number from KEYS");
  }
  if (book !== undefined && !(Number.isInteger(book) && book >= 1 && book <= 50)) {
    throw new RangeError("book must be from 1 to 50 levels");
  }
  if (everyMs !== undefined && !(Number.isInteger(everyMs) && everyMs >= 50 && everyMs <= 60_000)) {
    throw new RangeError("everyMs must be from 50 to 60000");
  }
}

/** A connection to `hw-client-gateway` that comes back by itself. */
export class HighwaySocket {
  readonly #options: SocketOptions;
  readonly #subs = new Set<ActiveSubscription>();
  /** By path. Only those that a subscription covers. */
  readonly #instruments = new Map<string, InstrumentState>();
  /** By number, which holds for one connection only. */
  #byId = new Map<number, InstrumentState>();
  #socket: WebSocket | null = null;
  #state: SocketState = "connecting";
  #attempts = 0;
  #openedAt = 0;
  #nextId = 1;
  /** When the connection was last closed because the rights changed. */
  #accessAt = Number.NEGATIVE_INFINITY;
  #lastMessage = 0;
  #retry: ReturnType<typeof setTimeout> | undefined;
  #watch: ReturnType<typeof setInterval> | undefined;
  #pump: ReturnType<typeof setTimeout> | undefined;
  #queue: Array<{ frame: Uint8Array; cost: number }> = [];
  #budget = REQUEST_BURST;
  #budgetAt = 0;

  constructor(options: SocketOptions) {
    this.#options = options;
    void this.#connect();
  }

  get state(): SocketState {
    return this.#state;
  }

  /** Subscribe now and again after every reconnect, until the subscription is closed. */
  subscribe(request: Request, handlers: Handlers): Subscription {
    checkRequest(request);
    if (this.#state === "closed") throw new Error("the connection is closed for good");
    const sub: ActiveSubscription = {
      request,
      handlers,
      keys: new Set(request.keys),
      matches: matcher(request.pattern),
      ids: [],
    };
    this.#subs.add(sub);
    for (const instrument of this.#instruments.values()) {
      if (sub.matches(instrument.path)) instrument.subs.push(sub);
    }
    if (this.#state === "open") this.#request(sub);
    return { close: () => this.#unsubscribe(sub) };
  }

  /** End the connection for good. */
  close(): void {
    this.#end("closed", "closed by this program");
  }

  async #connect(): Promise<void> {
    this.#setState("connecting", "");
    let token: string;
    try {
      const given = this.#options.token;
      token = typeof given === "string" ? given : await given();
    } catch (e) {
      this.#end("waiting", `no token: ${String(e)}`);
      return;
    }
    // It may have been closed while the token was fetched.
    if (this.#state !== "connecting") return;
    const Socket = this.#options.WebSocket ?? WebSocket;
    const socket = new Socket(this.#options.url, PROTOCOL);
    socket.binaryType = "arraybuffer";
    this.#socket = socket;
    this.#lastMessage = Date.now();
    const isCurrent = () => this.#socket === socket;
    socket.onopen = () => {
      if (isCurrent()) this.#write(encodeLoginFrame(token, this.#options.clientName ?? "web-ts"));
    };
    socket.onmessage = (event) => {
      if (isCurrent()) this.#receive(event.data);
    };
    socket.onclose = (event) => {
      if (isCurrent()) this.#lost(event.code, event.reason);
    };
    this.#watch = setInterval(() => this.#checkLife(), 1_000);
  }

  #checkLife(): void {
    const silent = Date.now() - this.#lastMessage;
    if (silent >= (this.#state === "open" ? SILENCE_MS : LOGIN_MS)) {
      this.#end("waiting", "no answer");
    } else if (this.#state === "open" && Date.now() >= this.#nextHeartbeat) {
      this.#nextHeartbeat = Date.now() + HEARTBEAT_MS;
      this.#send(encodeHeartbeatFrame(BigInt(Date.now()) * 1_000_000n), 1);
    }
  }
  #nextHeartbeat = 0;

  #lost(code: number, text: string): void {
    const reason = text === "" ? `connection lost (${code})` : `${text} (${code})`;
    this.#end(FINAL_CODES.has(code) ? "closed" : "waiting", reason, code);
  }

  /** Leave the current connection. */
  #end(state: "waiting" | "closed", reason: string, code = 0): void {
    if (this.#state === "closed") return;
    const socket = this.#socket;
    this.#socket = null;
    clearInterval(this.#watch);
    clearTimeout(this.#pump);
    clearTimeout(this.#retry);
    this.#pump = undefined;
    this.#queue = [];
    this.#byId = new Map();
    socket?.close();
    if (state === "waiting") {
      // A good login alone says little: the gateway can close the connection right after it.
      const isSteady = this.#state === "open" && Date.now() - this.#openedAt >= STEADY_MS;
      if (isSteady) this.#attempts = 0;
      const delay = code === CODE_FULL
        ? MAX_DELAY_MS
        : Math.min(FIRST_DELAY_MS * 2 ** this.#attempts, MAX_DELAY_MS);
      // Growing waits for a hub that starts again and again, but always well spread.
      const least = code === CODE_RESTART && this.#attempts === 0 ? 0 : delay / 2;
      const spread = code === CODE_RESTART ? Math.max(RESTART_SPREAD_MS, delay / 2) : delay / 2;
      this.#attempts += 1;
      // At once, but not over and over.
      const isAtOnce = code === CODE_ACCESS && Date.now() - this.#accessAt >= ACCESS_AGAIN_MS;
      if (code === CODE_ACCESS) this.#accessAt = Date.now();
      // At random, so that clients that were cut off together do not come back together.
      const wait = isAtOnce ? 0 : least + Math.random() * spread;
      this.#retry = setTimeout(() => void this.#connect(), wait);
    }
    this.#setState(state, reason);
    for (const instrument of this.#instruments.values()) this.#setStale(instrument, true);
  }

  #setState(state: SocketState, reason: string): void {
    this.#state = state;
    this.#call(() => this.#options.onState?.(state, reason));
  }

  /** An error in a handler must not stop the others. It is reported as uncaught. */
  #call(handler: () => void): void {
    try {
      handler();
    } catch (e) {
      queueMicrotask(() => {
        throw e;
      });
    }
  }

  #request(sub: ActiveSubscription): void {
    const { pattern, book, trades, everyMs = 0 } = sub.request;
    const cost = pattern.includes("*") ? WILDCARD_COST : 1;
    let mask = 0n;
    for (const key of [...BASE_KEYS, ...sub.keys]) mask |= 1n << BigInt(key);
    const low = mask & 0xffff_ffff_ffff_ffffn;
    const classes = CLASS_KV | (trades ? CLASS_TRADE : 0);
    const add = (text: string, classMask: number) => {
      const id = this.#nextId;
      this.#nextId = id === 0xffff_ffff ? 1 : id + 1;
      sub.ids.push(id);
      this.#send(encodeSubscribeFrame(id, everyMs, low, mask >> 64n, text, classMask), cost);
    };
    sub.ids = [];
    add(pattern.trim(), classes);
    // The depth of a book can only be said with this prefix.
    if (book !== undefined) add(`OB${book}.${pattern.trim()}`, CLASS_BOOK);
  }

  #unsubscribe(sub: ActiveSubscription): void {
    if (!this.#subs.delete(sub)) return;
    if (this.#state === "open") {
      for (const id of sub.ids) this.#send(encodeUnsubscribeFrame(id), UNSUBSCRIBE_COST);
    }
    for (const instrument of this.#instruments.values()) {
      instrument.subs = instrument.subs.filter((other) => other !== sub);
      if (instrument.subs.length === 0) this.#instruments.delete(instrument.path);
    }
  }

  #write(frame: Uint8Array): void {
    this.#socket?.send(frame as BufferSource);
  }

  /** Send in order, and not faster than the gateway allows. */
  #send(frame: Uint8Array, cost: number): void {
    this.#queue.push({ frame, cost });
    if (this.#pump === undefined) this.#sendQueued();
  }

  #sendQueued(): void {
    this.#pump = undefined;
    const now = Date.now();
    const earned = (Math.max(0, now - this.#budgetAt) / 1_000) * REQUESTS_PER_SECOND;
    this.#budget = Math.min(REQUEST_BURST, this.#budget + earned);
    this.#budgetAt = now;
    let sent = 0;
    for (const { frame, cost } of this.#queue) {
      if (this.#budget < cost) break;
      this.#budget -= cost;
      this.#write(frame);
      sent += 1;
    }
    this.#queue.splice(0, sent);
    if (this.#queue.length > 0) this.#pump = setTimeout(() => this.#sendQueued(), 100);
  }

  #receive(data: unknown): void {
    this.#lastMessage = Date.now();
    if (!(data instanceof ArrayBuffer)) return;
    let rest = new Uint8Array(data);
    // A handler can end the connection.
    const socket = this.#socket;
    while (rest.length > 0 && this.#socket === socket) {
      const length = rest.length < 6 ? 0 : new DataView(rest.buffer, rest.byteOffset).getUint32(0, true);
      if (length < 6 || length > rest.length) {
        this.#end("waiting", "malformed message");
        return;
      }
      // Kinds of frames that this version does not know are skipped.
      const decoded = decodeServerFrame(rest.subarray(0, length));
      if (decoded !== null) this.#handle(decoded.frame);
      rest = rest.subarray(length);
    }
  }

  #handle(frame: HighwayServerFrame): void {
    switch (frame.kind) {
      case "login_ack":
        // After a refusal the gateway closes the connection and says why.
        if (frame.ok) this.#loggedIn();
        return;
      case "path_info":
        this.#named(frame.inst, frame.path);
        return;
      case "kv_batch": {
        const instrument = this.#byId.get(frame.inst);
        if (instrument !== undefined) this.#values(instrument, frame.flags, frame.pairs);
        return;
      }
      case "book_snap": {
        const instrument = this.#byId.get(frame.inst);
        if (instrument !== undefined) this.#book(instrument, frame);
        return;
      }
      case "trade": {
        const { kind: _kind, inst, ...trade } = frame;
        const instrument = this.#byId.get(inst);
        for (const sub of instrument === undefined ? [] : [...instrument.subs]) {
          if (sub.request.trades) this.#call(() => sub.handlers.onTrade?.(instrument!, trade));
        }
        return;
      }
      case "status":
        if (frame.status === STATUS_GAP) this.#gap(frame.inst);
        return;
      case "sub_ack":
      case "heartbeat":
      case "book_delta": // `hw-client-gateway` sends whole books only.
        return;
    }
  }

  #loggedIn(): void {
    const isReconnect = this.#hasBeenOpen;
    this.#hasBeenOpen = true;
    this.#openedAt = Date.now();
    this.#budget = REQUEST_BURST;
    this.#budgetAt = Date.now();
    this.#nextHeartbeat = Date.now() + HEARTBEAT_MS;
    // Before the state is told, because its handler may subscribe.
    const subs = [...this.#subs];
    this.#state = "open";
    for (const sub of subs) this.#request(sub);
    this.#setState("open", "");
    // Trades of the time without a connection are gone.
    if (isReconnect) this.#gap(0);
  }
  #hasBeenOpen = false;

  #named(id: number, path: string): void {
    let instrument = this.#instruments.get(path);
    if (instrument === undefined) {
      const subs = [...this.#subs].filter((sub) => sub.matches(path));
      // The answer to a subscription that has been closed meanwhile.
      if (subs.length === 0) return;
      instrument = new InstrumentState(path);
      instrument.subs = subs;
      this.#instruments.set(path, instrument);
    } else if (this.#byId.get(id) !== instrument) {
      // New on this connection. The hub may have lost some of what the last one brought.
      instrument.values.clear();
      instrument.book = null;
    }
    this.#byId.set(id, instrument);
  }

  #setStale(instrument: InstrumentState, stale: boolean): void {
    if (instrument.stale === stale) return;
    instrument.stale = stale;
    for (const sub of [...instrument.subs]) {
      this.#call(() => sub.handlers.onStale?.(instrument));
    }
  }

  #values(instrument: InstrumentState, flags: number, pairs: Array<[number, bigint]>): void {
    for (const [key, value] of pairs) instrument.values.set(key, value);
    this.#setStale(instrument, (flags & FLAG_STALE) !== 0);
    for (const sub of [...instrument.subs]) {
      const changed = pairs.map(([key]) => key).filter((key) => sub.keys.has(key));
      if (changed.length > 0) this.#call(() => sub.handlers.onValues?.(instrument, changed));
    }
  }

  #book(instrument: InstrumentState, book: Book): void {
    const { decimals, bids, asks } = book;
    instrument.book = { decimals, bids, asks };
    // An instrument can have a book and no values. Whatever is stale comes with a value that says so.
    if (instrument.values.size === 0) this.#setStale(instrument, false);
    for (const sub of [...instrument.subs]) {
      const depth = sub.request.book;
      if (depth === undefined) continue;
      // Another subscription may have asked for more levels.
      const own = { decimals, bids: bids.slice(0, depth), asks: asks.slice(0, depth) };
      this.#call(() => sub.handlers.onBook?.(instrument, own));
    }
  }

  #gap(id: number): void {
    const instrument = id === 0 ? null : this.#byId.get(id);
    if (instrument === undefined) return;
    for (const sub of [...(instrument?.subs ?? this.#subs)]) {
      if (sub.request.trades) this.#call(() => sub.handlers.onGap?.(instrument));
    }
  }
}
