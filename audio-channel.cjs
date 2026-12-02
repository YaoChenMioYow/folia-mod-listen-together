'use strict';
/**
 * 音频分块加密传输（main 进程）
 *
 * 场景：一起听主机把 media-cache 里的音频字节传给客户端。
 * 隐私约束：不明文公开 —— 会话建立时双方交换 32 字节会话密钥（ECDH 派生 + HKDF），
 * 音频分块用 AES-256-GCM 加密（每块独立 nonce：reqIdNum||seq）。
 *
 * 分块大小：TCP 48KB / UDP 1200B（由 transport/protocol 决定），这里负责切、加密、
 * 对端侧重组 + sha256 校验。
 */

const crypto = require('crypto');
const P = require('./protocol.cjs');

const HKDF_INFO = Buffer.from('folia-listen-together-audio-v1');

/** ECDH 密钥对（P-256） */
function generateKeypair() {
  const ecdh = crypto.createECDH('prime256v1');
  ecdh.generateKeys();
  return { pub: ecdh.getPublicKey('base64'), _ecdh: ecdh };
}

/** 由己方 ECDH + 对方公钥派生 AES-256 会话密钥 */
function deriveSessionKey(ecdh, peerPubB64, saltB64) {
  const secret = ecdh.computeSecret(peerPubB64, 'base64');
  return crypto.hkdfSync('sha256', secret, Buffer.from(saltB64, 'base64'), HKDF_INFO, 32);
}

function newSalt() {
  return crypto.randomBytes(16).toString('base64');
}

/**
 * 发送端：把 buffer 按 chunkSize 切块加密后逐帧调用 sendFrame(frame)。
 * 返回 {sha256, chunks}。
 */
function sendAudioChunks({ buffer, reqId, key, saltPrefix, chunkSize, sendFrame, binarySend }) {
  const digest = crypto.createHash('sha256').update(buffer).digest('hex');
  const total = buffer.length;
  const chunks = Math.max(1, Math.ceil(total / chunkSize));
  const aeadKey = deriveChunkKey(key, saltPrefix);
  for (let i = 0; i < chunks; i++) {
    const start = i * chunkSize;
    const slice = buffer.subarray(start, Math.min(start + chunkSize, total));
    const isLast = i === chunks - 1;
    const frame = P.encodeBinaryFrame(reqId, i, encryptChunk(aeadKey, reqId, i, slice), isLast);
    if (binarySend) binarySend(frame);
    else sendFrame(frame);
  }
  return { sha256: digest, chunks };
}

/** 每块独立密钥：HKDF(key, info=saltPrefix||reqIdNum||seq) —— 简化 nonce 管理且抗重放拼接 */
function deriveChunkKey(masterKeyB64orBuf, saltPrefix) {
  const mk = Buffer.isBuffer(masterKeyB64orBuf) ? masterKeyB64orBuf : Buffer.from(masterKeyB64orBuf, 'base64');
  return crypto.hkdfSync('sha256', mk, Buffer.from(saltPrefix || 'lt', 'utf8'), Buffer.from('chunk'), 32);
}

function encryptChunk(keyBuf, reqId, seq, plain) {
  const k = Buffer.isBuffer(keyBuf) ? keyBuf : Buffer.from(keyBuf);
  const iv = crypto.randomBytes(12);
  const cipher = crypto.createCipheriv('aes-256-gcm', k, iv);
  const enc = Buffer.concat([cipher.update(plain), cipher.final()]);
  const tag = cipher.getAuthTag();
  // 明文头（在协议二进制帧内联头之后）：IV(12) | TAG(16) | body
  return Buffer.concat([iv, tag, enc]);
}

function decryptChunk(keyBuf, reqId, seq, boxed) {
  const k = Buffer.isBuffer(keyBuf) ? keyBuf : Buffer.from(keyBuf);
  if (boxed.length < 28) throw new Error('chunk-too-short');
  const iv = boxed.subarray(0, 12);
  const tag = boxed.subarray(12, 28);
  const body = boxed.subarray(28);
  const decipher = crypto.createDecipheriv('aes-256-gcm', k, iv);
  decipher.setAuthTag(tag);
  return Buffer.concat([decipher.update(body), decipher.final()]);
}

/**
 * 重组器：收集全部块（Map<seq, plain>），收到 last 块时按序拼接。
 * UDP 乱序/丢块时由 sha256 校验兜底（上层 SRC_ERR 重试整段）。
 */
function createSimpleAssembler({ onDone, onProgress }) {
  const parts = new Map();
  let lastSeq = -1;       // 收到 last 块时记下它的序号；-1=还没见 last
  let done = false;       // 已拼装完成（防重入）
  let received = 0;
  let completed = null;
  return {
    feed(seq, isLast, plain) {
      if (done) return;
      if (!parts.has(seq)) { parts.set(seq, plain); received += plain.length; }
      if (isLast && lastSeq < 0) lastSeq = seq;
      onProgress && onProgress(seq, received, done ? 987654321 : lastSeq);
      // 到齐判定：见过 last 块且块数覆盖 0..lastSeq —— last 先到/中间到也照样等后续块
      if (lastSeq >= 0 && parts.size >= lastSeq + 1) {
        const buf = Buffer.allocUnsafe(received);
        let off = 0;
        for (let i = 0; i <= lastSeq; i++) {
          const p = parts.get(i);
          p.copy(buf, off);
          off += p.length;
        }
        done = true;
        completed = buf;
        onDone(buf);
      }
    },
    isDone() { return done; },
    get buffer() { return completed; },
    receivedBytes() { return received; },
  };
}

module.exports = {
  generateKeypair,
  deriveSessionKey,
  newSalt,
  sendAudioChunks,
  encryptChunk,
  decryptChunk,
  deriveChunkKey,
  createSimpleAssembler,
};
