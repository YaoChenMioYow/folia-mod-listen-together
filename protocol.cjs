'use strict';
/**
 * listen-together 协议层（main 进程内使用，TCP/UDP 共用）
 *
 * 分帧格式（TCP 流）：
 *   MAGIC(4)="FOLT" | VER(1)=1 | FLAGS(1) | LEN(4,LE) | PAYLOAD(LEN)
 *   FLAGS bit0 = 二进制帧（音频分块），否则 PAYLOAD 为 UTF-8 JSON 信封
 *   二进制帧内联头：MSGID(4,LE) | SEQ(4,LE) | CHUNKFLAGS(1)  之后是音频字节
 *     CHUNKFLAGS: 0x01 = 还有后续块, 0x02 = 最后一块
 *
 * UDP：每个报文 = 同样的帧头 + JSON 信封（长度受 MTU 约束，控制面适用）。
 * 音频分块在 UDP 模式下按 ≤1200 字节切分发送（尽力而为，不保证可靠）。
 *
 * JSON 信封（envelope）：
 *   { t: 类型, id: 消息id, from: 客户端id, name: 昵称, ts: 发送时间, ...载荷 }
 */

const MAGIC = Buffer.from([0x46, 0x4f, 0x4c, 0x54]); // "FOLT"
const VERSION = 1;
const FLAG_BINARY = 0x01;
const CHUNK_MORE = 0x01;
const CHUNK_LAST = 0x02;
const MAX_UDP_PAYLOAD = 1200; // 音频分块在 UDP 下的上限（留出 IP/UDP 头空间）
const TCP_CHUNK_SIZE = 48 * 1024; // TCP 音频分块 48KB

const TYPES = {
  HELLO: 'hello',           // guest→host 入场 { client:{id,name,version,transport} }
  WELCOME: 'welcome',       // host→guest 应答 { room:{...}, members:[...], state?, queue? }
  BYE: 'bye',               // 双向离场
  MEMBERS: 'members',       // host→all 成员表变更 { members:[{id,name}] }
  STATE: 'state',           // host→all 播放状态 { song, positionSec, playing, at }
  QUEUE: 'queue',           // host→all 歌单快照 { songs:[DTO], revision, hostRevision }
  ACTION: 'action',         // host→all 操作指令 { kind:'play|pause|seek|next|prev|play-index|queue-replace|queue-append', ... }
  SRC_REQ: 'src-req',       // guest→host 要音源 { reqId, song }
  SRC_META: 'src-meta',     // host→guest 音源元信息 { reqId, mime, size, cacheKey }
  SRC_CHUNK: 'src-chunk',   // host→guest 音频分块（二进制帧, msgId=reqId）
  SRC_END: 'src-end',       // host→guest 完成 { reqId, sha256 }
  SRC_ERR: 'src-err',       // host→guest 失败 { reqId, reason }
  PING: 'ping',
  PONG: 'pong',
};

let seqCounter = 0;
function makeId(prefix) {
  seqCounter = (seqCounter + 1) & 0xffff;
  return `${prefix || 'm'}-${Date.now().toString(36)}-${seqCounter.toString(36)}${Math.floor(Math.random() * 1e6).toString(36)}`;
}

/** 编码 JSON 信封为一帧 */
function encodeFrame(obj) {
  const payload = Buffer.from(JSON.stringify(obj), 'utf8');
  const head = Buffer.alloc(10);
  MAGIC.copy(head, 0);
  head[4] = VERSION;
  head[5] = 0;
  head.writeUInt32LE(payload.length, 6);
  return Buffer.concat([head, payload]);
}

/** 编码二进制帧（音频分块） */
function encodeBinaryFrame(reqId, seq, chunk, isLast) {
  const inline = Buffer.alloc(9);
  inline.writeUInt32LE(hashReqId(reqId), 0);
  inline.writeUInt32LE(seq, 4);
  inline[8] = isLast ? CHUNK_LAST : CHUNK_MORE;
  const body = Buffer.concat([inline, chunk]);
  const head = Buffer.alloc(10);
  MAGIC.copy(head, 0);
  head[4] = VERSION;
  head[5] = FLAG_BINARY;
  head.writeUInt32LE(body.length, 6);
  return Buffer.concat([head, body]);
}

/** reqId 数字化（二进制帧头只有 4 字节，用 FNV-1a 32bit） */
function hashReqId(reqId) {
  const s = String(reqId);
  let h = 0x811c9dc5;
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i);
    h = Math.imul(h, 0x01000193);
  }
  return h >>> 0;
}

/** 解析头部；返回 {len, binary} 或 null（数据不足）/ {error} */
function peekFrame(buffer) {
  if (buffer.length < 10) return null;
  if (!buffer.subarray(0, 4).equals(MAGIC)) return { error: 'bad-magic' };
  if (buffer[4] !== VERSION) return { error: 'bad-version' };
  const len = buffer.readUInt32LE(6);
  if (len > 64 * 1024 * 1024) return { error: 'frame-too-large' };
  return { len, binary: (buffer[5] & FLAG_BINARY) !== 0 };
}

function parseJsonEnvelope(buf) {
  try {
    const obj = JSON.parse(buf.toString('utf8'));
    if (!obj || typeof obj.t !== 'string') return null;
    return obj;
  } catch {
    return null;
  }
}

/** 创建 TCP 流式分帧器：feed(chunk) 产出一批 {binary, payload|raw} */
function createFramer(onFrame) {
  let buf = Buffer.alloc(0);
  return {
    feed(chunk) {
      buf = buf.length ? Buffer.concat([buf, chunk]) : chunk;
      for (;;) {
        const peek = peekFrame(buf);
        if (!peek || peek.error) {
          if (peek && peek.error) {
            buf = Buffer.alloc(0); // 无法恢复的流错位：丢弃缓冲（上层会因超时/协议错断开）
            return [{ error: peek.error }];
          }
          return [];
        }
        if (buf.length < 10 + peek.len) return [];
        const raw = buf.subarray(10, 10 + peek.len);
        buf = buf.subarray(10 + peek.len);
        if (peek.binary) {
          onFrame({ binary: true, raw: Buffer.from(raw) });
        } else {
          const env = parseJsonEnvelope(raw);
          if (env) onFrame({ binary: false, env });
        }
      }
    },
  };
}

/** 解析二进制帧内联头 */
function parseBinaryInline(raw) {
  if (raw.length < 9) return null;
  return {
    reqIdNum: raw.readUInt32LE(0),
    seq: raw.readUInt32LE(4),
    more: (raw[8] & CHUNK_MORE) !== 0,
    last: (raw[8] & CHUNK_LAST) !== 0,
    data: raw.subarray(9),
  };
}

function isEnvelope(obj, type) {
  return obj && typeof obj === 'object' && obj.t === type;
}

module.exports = {
  MAGIC,
  VERSION,
  TYPES,
  FLAG_BINARY,
  CHUNK_MORE,
  CHUNK_LAST,
  MAX_UDP_PAYLOAD,
  TCP_CHUNK_SIZE,
  makeId,
  encodeFrame,
  encodeBinaryFrame,
  hashReqId,
  peekFrame,
  parseJsonEnvelope,
  createFramer,
  parseBinaryInline,
  isEnvelope,
};
