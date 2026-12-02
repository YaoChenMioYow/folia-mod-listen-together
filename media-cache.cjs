'use strict';
/**
 * media-cache 读写（main 进程）——遵循 Folia 自身缓存逻辑，绝不明文公开音频。
 *
 * 落盘布局（与宿主一致）：
 *   <userData>/media-cache/audio/<sha256hex>.bin   —— 音频字节
 *   <userData>/media-cache/audio/<sha256hex>.json  —— {cacheKey, mimeType, size}
 * cacheKey 规则（宿主实测）：`audio_online:{source}:{SONG_ID大写}`
 * 文件名 = sha256(cacheKey) 的小写 hex。
 *
 * 一起听主机共享音源时：从自己 media-cache 读出字节 → 分块加密传输 →
 * 客户端写入自己的 media-cache（同样规则）→ 宿主播放管线自动命中缓存（blob:/CACHED_IN_DB），
 * 全程不落明文临时文件、不走任何明文 HTTP。
 */

const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

function cacheKeyOf(source, songId) {
  return `audio_online:${source || ''}:${String(songId || '').toUpperCase()}`;
}

function fileNameOf(source, songId) {
  return `${sha256hex(cacheKeyOf(source, songId))}`;
}

function sha256hex(data) {
  return crypto.createHash('sha256').update(data).digest('hex');
}

function audioCacheDir(userDataDir) {
  return path.join(userDataDir, 'media-cache', 'audio');
}

/** 读取缓存音频（返回 {buffer, meta} 或 null） */
function readCachedAudio(userDataDir, source, songId) {
  try {
    const dir = audioCacheDir(userDataDir);
    const base = fileNameOf(source, songId);
    const binPath = path.join(dir, `${base}.bin`);
    const jsonPath = path.join(dir, `${base}.json`);
    if (!fs.existsSync(binPath)) return null;
    let meta = { cacheKey: cacheKeyOf(source, songId), mimeType: 'audio/mpeg', size: 0 };
    try {
      const j = JSON.parse(fs.readFileSync(jsonPath, 'utf8'));
      if (j && typeof j === 'object') meta = { ...meta, ...j };
    } catch { /* 伴生 json 缺失/损坏时用默认 mime */ }
    const buffer = fs.readFileSync(binPath);
    meta.size = buffer.length;
    return { buffer, meta };
  } catch {
    return null;
  }
}

/**
 * 写入缓存音频（原子：先 .tmp 再 rename；.json 伴生同样写）。
 * 返回 {binPath, jsonPath} 或抛错。
 */
function writeCachedAudio(userDataDir, source, songId, mimeType, buffer) {
  const dir = audioCacheDir(userDataDir);
  fs.mkdirSync(dir, { recursive: true });
  const base = fileNameOf(source, songId);
  const binPath = path.join(dir, `${base}.bin`);
  const jsonPath = path.join(dir, `${base}.json`);
  const tmpBin = `${binPath}.tmp-lt`;
  fs.writeFileSync(tmpBin, buffer);
  fs.renameSync(tmpBin, binPath);
  const meta = {
    cacheKey: cacheKeyOf(source, songId),
    mimeType: mimeType || 'audio/mpeg',
    size: buffer.length,
  };
  const tmpJson = `${jsonPath}.tmp-lt`;
  fs.writeFileSync(tmpJson, JSON.stringify(meta));
  fs.renameSync(tmpJson, jsonPath);
  return { binPath, jsonPath };
}

function hasCachedAudio(userDataDir, source, songId) {
  try {
    return fs.existsSync(path.join(audioCacheDir(userDataDir), `${fileNameOf(source, songId)}.bin`));
  } catch {
    return false;
  }
}

module.exports = {
  cacheKeyOf,
  fileNameOf,
  sha256hex,
  audioCacheDir,
  readCachedAudio,
  writeCachedAudio,
  hasCachedAudio,
};
