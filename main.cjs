'use strict';
/**
 * 一起听 (listen-together) main 入口
 *
 * 职责：
 *  - 持有 Room 会话实例（host/guest），rpc 通道暴露会话控制
 *  - 接收 client 的播放/队列快照（只有渲染进程能读宿主播放状态），
 *    host 角色下经 Room 广播给成员
 *  - 缓存目录经 Electron app.getPath('userData') 解析（测试可注入）
 *
 * 与 client 的分工（见 client.mjs 头注释）：
 *  - client：读宿主 playback/queue、执行同步动作、音源选择与 fallback 判定
 *  - main（本文件）：网络传输、加密、缓存读写、成员管理
 */

const path = require('path');
const MC = require('./media-cache.cjs');
const { Room } = require('./session.cjs');

const MOD_ID = 'listen-together';

const resolveUserDataDir = () => {
  try {
    const { app } = require('electron');
    const dir = app.getPath('userData');
    return typeof dir === 'string' && dir ? dir : null;
  } catch {
    return null; // 测试/调试环境
  }
};

const resolveSelfName = () => {
  try {
    const os = require('os');
    const name = os.hostname ? os.hostname() : '';
    return name ? String(name).slice(0, 40) : '此设备';
  } catch {
    return '此设备';
  }
};

module.exports = function activate(api, options = {}) {
  const userDataDir = typeof options.userDataDir === 'string' && options.userDataDir
    ? options.userDataDir
    : resolveUserDataDir();
  const log = api.log ?? console;

  let room = null;          // 当前会话（host 或 guest），null=未开启
  let disposed = false;

  api.onDispose(() => {
    disposed = true;
    if (room) {
      try { room.stop('mod-deactivated'); } catch { /* 已经停了 */ }
      room = null;
    }
  });

  // ------------------------------------------------------------ rpc: 缓存查询（client 判定音源策略用）

  api.rpc.handle('cacheStatus', (payload) => {
    try {
      const source = typeof payload?.source === 'string' ? payload.source : '';
      const songId = typeof payload?.songId === 'string' ? payload.songId : '';
      if (!songId || !/^[A-Za-z0-9_-]{1,128}$/.test(songId)) return { ok: false, error: 'bad-id' };
      const has = userDataDir ? MC.hasCachedAudio(userDataDir, source, songId) : false;
      return { ok: true, has };
    } catch (error) {
      return { ok: false, error: String(error?.message ?? error).slice(0, 120) };
    }
  });

  // ------------------------------------------------------------ rpc: 会话控制

  api.rpc.handle('hostStart', async (payload) => {
    if (disposed) return { ok: false, error: '模组已停用' };
    if (room) return { ok: false, error: '已有会话在进行，请先关闭' };
    const transport = payload?.transport === 'udp' ? 'udp' : 'tcp';
    const port = clampPort(payload?.port, 1024, 65535, 0); // 0=随机可用端口
    try {
      room = new Room({
        role: 'host',
        transport,
        port,
        selfName: resolveSelfName(),
        userDataDir,
        log,
        emit: (kind, data) => pushToClient(kind, data),
      });
      const result = await room.start();
      log.info(`${MOD_ID}: 房间已开启（${transport} 端口 ${result.port}）`);
      return { ok: true, port: result.port, transport, role: 'host' };
    } catch (error) {
      room = null;
      const message = friendlyNetError(error);
      log.warn?.(`${MOD_ID}: 开房间失败`, error);
      return { ok: false, error: message };
    }
  });

  api.rpc.handle('joinStart', async (payload) => {
    if (disposed) return { ok: false, error: '模组已停用' };
    if (room) return { ok: false, error: '已有会话在进行，请先退出' };
    const transport = payload?.transport === 'udp' ? 'udp' : 'tcp';
    const hostAddr = String(payload?.host ?? '').trim();
    const port = clampPort(payload?.port, 1, 65535, 0);
    if (!hostAddr) return { ok: false, error: '请填写服务器地址' };
    if (!port) return { ok: false, error: '请填写端口' };
    try {
      room = new Room({
        role: 'guest',
        transport,
        port,
        hostAddr,
        selfName: resolveSelfName(),
        userDataDir,
        log,
        emit: (kind, data) => pushToClient(kind, data),
      });
      await room.start();
      log.info(`${MOD_ID}: 已加入 ${hostAddr}:${port}（${transport}）`);
      return { ok: true, role: 'guest', transport };
    } catch (error) {
      room = null;
      const message = friendlyNetError(error);
      log.warn?.(`${MOD_ID}: 加入失败`, error);
      return { ok: false, error: message };
    }
  });

  api.rpc.handle('sessionStop', () => {
    if (!room) return { ok: true };
    try { room.stop('user-stop'); } catch { /* 已经停了 */ }
    room = null;
    return { ok: true };
  });

  api.rpc.handle('sessionStatus', () => {
    if (!room) return { ok: true, active: false };
    return { ok: true, active: true, ...room.status() };
  });

  // ------------------------------------------------------------ rpc: client → main 数据通道

  /** host：把本机播放状态/歌单快照交给 Room 广播 */
  api.rpc.handle('hostSync', (payload) => {
    if (!room || room.role !== 'host') return { ok: false, error: 'not-host' };
    try {
      if (payload?.state) room.broadcastState(payload.state);
      if (payload?.queue) room.broadcastQueue(payload.queue);
      return { ok: true, members: room.members.size };
    } catch (error) {
      return { ok: false, error: String(error?.message ?? error).slice(0, 120) };
    }
  });

  /** guest：本地音源拿不到时向主机取缓存音频（加密传输→按缓存规则落盘） */
  api.rpc.handle('fetchFromHost', async (payload) => {
    if (!room || room.role !== 'guest') return { ok: false, error: 'not-guest' };
    const song = payload?.song && typeof payload.song === 'object' ? payload.song : null;
    if (!song || !song.id) return { ok: false, error: '请求不合法' };
    try {
      const result = await room.srcFetch(song);
      return { ok: true, ...result };
    } catch (error) {
      return { ok: false, error: String(error?.message ?? error).slice(0, 160) };
    }
  });

  // ------------------------------------------------------------ 推送

  const pushToClient = (kind, data) => {
    try {
      api.rpc.send('session-event', { kind, data, at: Date.now() });
    } catch { /* 渲染端不在了 */ }
  };

  // ------------------------------------------------------------ 工具

  function clampPort(value, min, max, fallback) {
    const n = Number(value);
    if (!Number.isFinite(n)) return fallback;
    const p = Math.floor(n);
    if (p < min || p > max) return fallback;
    return p;
  }

  function friendlyNetError(error) {
    const raw = String(error?.message ?? error ?? '');
    if (/EADDRINUSE/i.test(raw)) return '端口被占用，请换一个端口再试';
    if (/EACCES/i.test(raw)) return '没有权限监听该端口，请换 1024 以上的端口';
    if (/ECONNREFUSED/i.test(raw)) return '对方没有响应：请确认主机已开房且地址端口正确';
    if (/ETIMEDOUT|超时/i.test(raw)) return '连接超时：请确认主机已开房、防火墙放行该端口';
    if (/ENOTFOUND|EAI_AGAIN/i.test(raw)) return '地址无法解析：请检查主机地址填写';
    return raw.slice(0, 160) || '未知网络错误';
  }

  log.info(`${MOD_ID}: main 入口就绪（缓存目录=${userDataDir ? path.join(userDataDir, 'media-cache', 'audio') : '不可用(测试)'})`);
};
