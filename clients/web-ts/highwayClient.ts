/**
 * Zero-dependency TypeScript binary decoder/encoder for Highway WebSocket frames.
 *
 * Frame header (6 bytes, little-endian):
 *   [len: u32][type: u8][flags: u8][payload: len - 6 bytes]
 */

export const MSG_LOGIN = 0x01;
export const MSG_LOGIN_ACK = 0x02;
export const MSG_SUBSCRIBE = 0x10;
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
): Uint8Array {
  const p = encoder.encode(pattern);
  const total = 6 + 4 + 4 + 16 + 2 + p.length;
  const buf = new Uint8Array(total);
  const view = new DataView(buf.buffer);
  view.setUint32(0, total, true);
  view.setUint8(4, MSG_SUBSCRIBE);
  view.setUint8(5, 0);
  view.setUint32(6, reqId, true);
  view.setUint32(10, throttleMs, true);
  view.setBigUint64(14, keyMaskLo, true);
  view.setBigUint64(22, keyMaskHi, true);
  view.setUint16(30, p.length, true);
  buf.set(p, 32);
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
