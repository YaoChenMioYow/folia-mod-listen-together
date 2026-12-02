'use strict';
/**
 * 一起听会话房间（main 进程，纯 Node，无 Electron 依赖）
 *
 * 角色：
 *  - host：监听端口，接受加入；广播播放状态/歌单；从本机 media-cache 向成员共享音源
 *  - guest：加入主机；接收状态/歌单跟随；本地音源拿不到时向主机要缓存音频
 *
 * 音频隐私：会话握手用 ECDH(P-256) 交换公钥 + HKDF 派生会话密钥，音频分块
 * AES-256-GCM 加密传输；guest 收到后按 Folia media-cache 规则落盘（sha256
 * cacheKey 命名），全程无明文临时文件、无明文 HTTP。
 */

const crypto = require('crypto');
const P = require('./protocol.cjs');
const T = require('./transport.cjs');
const AC = require('./audio-channel.cjs');
const MC = require('./media-cache.cjs');

const HELLO_TIMEOUT_MS = 9000;
const SRC_TIMEOUT_MS = 45000;
const MAX_MEMBERS = 16;
const MAX_QUEUE_SYNC = 500;

class Room {
  /**
   * @param opts { role:'host'|'guest', transport:'tcp'|'udp', port, hostAddr,
   *               selfName, userDataDir, emit(kind,payload), log }
   *  emit 事件：activity{text} / members{members} / state{...} / queue{...}
   *             / disconnected{reason} / started{port} / joined{room}
   */
  constructor(opts) {
    this.role = opts.role;
    this.transportName = opts.transport === 'udp' ? 'udp' : 'tcp';
    this.port = Number(opts.port) || 0;
    this.hostAddr = String(opts.hostAddr || '127.0.0.1');
    this.selfId = P.makeId('lt');
    this.selfName = String(opts.selfName || '匿名').slice(0, 40);
    this.userDataDir = opts.userDataDir || null;
    this.emit = typeof opts.emit === 'function' ? opts.emit : () => {};
    this.log = opts.log || console;

    this.transport = null;
    this.stopped = false;
    this.members = new Map(); // clientId -> {id,name,joinedAt,addr}
    // 音频密钥环
    this.keyring = null;      // host: {pubB64, saltB64, ecdh}; guest 同
    this.clientKeys = new Map(); // host: clientId -> sessionKey(Buffer)
    this.sessionKey = null;   // guest: Buffer
    // 房间快照（host 维护广播内容；guest 存最新收到的）
    this.lastState = null;    // {song, positionSec, playing, at, hostName}
    this.lastQueue = null;    // {songs, currentIndex, revision}
    // guest 待办
    this._welcomeWait = null;
    this._src = null;         // {reqId, reqIdNum, resolve, reject, assembler, timer, song}
    // 统计
    this.stats = { servedSongs: 0, servedBytes: 0, fetchedSongs: 0, fetchedBytes: 0 };
  }

  // ------------------------------------------------------------ host 启动

  async start() {
    if (this.role === 'host') return this._startHost();
    return this._startGuest();
  }

  async _startHost() {
    const { pub, _ecdh } = AC.generateKeypair();
    this.keyring = { pubB64: pub, saltB64: AC.newSalt(), ecdh: _ecdh };
    this.transport = T.createHost({
      transport: this.transportName,
      port: this.port,
      handlers: {
        onMessage: (clientId, env) => this._onMessage(clientId, env),
        onBinary: (clientId, raw) => { /* 成员不发音频，忽略 */ },
        onJoin: () => {},
        onLeave: (clientId, reason) => this._onLeave(clientId, reason),
        onListening: (port) => {
          this.port = port;
          this.emit('activity', { text: `主机已就绪：${this.transportName.toUpperCase()} 端口 ${port}` });
          this.emit('started', { port, transport: this.transportName });
        },
        onError: (err) => {
          this.emit('activity', { text: `网络错误：${err && err.message ? err.message : err}` });
          this.emit('error', { message: String(err && err.message ? err.message : err) });
        },
      },
    });
    await this.transport.start();
    return { ok: true, port: this.port };
  }

  // ------------------------------------------------------------ guest 加入

  async _startGuest() {
    const { pub, _ecdh } = AC.generateKeypair();
    this.keyring = { pubB64: pub, saltB64: null, ecdh: _ecdh };
    this.transport = T.createGuest({
      transport: this.transportName,
      host: this.hostAddr,
      port: this.port,
      handlers: {
        onMessage: (env) => this._onGuestMessage(env),
        onBinary: (raw) => this._onGuestBinary(raw),
        onConnect: () => {},
        onClose: (err) => {
          if (this.stopped) return;
          const reason = err && err.message ? err.message : '连接断开';
          this.emit('activity', { text: `与主机的连接断开：${reason}` });
          this.emit('disconnected', { reason });
        },
      },
    });
    await this.transport.connect();
    // UDP：无需等待首报文（PING 会保活 NAT 映射），直接走 HELLO 握手；
    // 主机对未注册对端只响应 HELLO，注册后 PING 才有意义。
    // HELLO → 等 WELCOME
    const welcome = await new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('服务器没有响应加入请求（超时）')), HELLO_TIMEOUT_MS);
      this._welcomeWait = { resolve, reject, timer };
      this._send(P.TYPES.HELLO, {
        client: { id: this.selfId, name: this.selfName, transport: this.transportName },
        pub: this.keyring.pubB64,
      });
    });
    // WELCOME 里带主机公钥+盐 → 派生会话密钥
    try {
      if (welcome.hostPub && welcome.salt) {
        this.keyring.saltB64 = welcome.salt;
        this.sessionKey = Buffer.from(AC.deriveSessionKey(this.keyring.ecdh, welcome.hostPub, welcome.salt));
      }
    } catch (error) {
      this.log.warn && this.log.warn('会话密钥派生失败，音频共享将不可用', error);
      this.emit('activity', { text: '⚠ 会话密钥协商失败，主机音源共享不可用' });
    }
    this.emit('activity', { text: `已加入「${welcome.room?.hostName || '主机'}」的房间（${this.transportName.toUpperCase()}），成员 ${welcome.members?.length ?? 1} 人` });
    this.emit('joined', {
      room: welcome.room || {},
      members: welcome.members || [],
      state: welcome.state || null,
      queue: welcome.queue || null,
    });
    return { ok: true, welcome };
  }

  // ------------------------------------------------------------ 停止

  stop(reason) {
    if (this.stopped) return;
    this.stopped = true;
    if (this._welcomeWait) {
      clearTimeout(this._welcomeWait.timer);
      this._welcomeWait = null;
    }
    if (this._src) {
      clearTimeout(this._src.timer);
      this._src.reject(new Error('会话已停止'));
      this._src = null;
    }
    try { this._send(P.TYPES.BYE, { reason: reason || 'stop' }); } catch { /* 已经断了 */ }
    // BYE 发完留一点时间再关
    setTimeout(() => {
      try { this.transport && this.transport.close(); } catch { /* 已经关了 */ }
    }, this.transportName === 'udp' ? 50 : 0);
    this.emit('activity', { text: this.role === 'host' ? '房间已关闭' : '已退出房间' });
    this.emit('closed', { reason: reason || 'stop' });
  }

  // ------------------------------------------------------------ host 广播

  broadcastState(state) {
    if (this.role !== 'host' || this.stopped) return 0;
    this.lastState = { ...state, hostName: this.selfName };
    return this._broadcast(this._env(P.TYPES.STATE, { state: this.lastState }));
  }

  broadcastQueue(queue) {
    if (this.role !== 'host' || this.stopped) return 0;
    // UDP 控制报文 ≤1400B：每条 JSON 信封约 40B/歌，限 60 首；
    // 超出的歌单在 UDP 模式下截断（TCP 无此限制）。
    const maxSongs = this.transportName === 'udp' ? 60 : MAX_QUEUE_SYNC;
    const songs = (Array.isArray(queue?.songs) ? queue.songs : []).slice(0, maxSongs)
      .map((s) => ({ id: String(s.id ?? ''), source: String(s.source ?? ''), title: String(s.title ?? '').slice(0, 200), artist: String(s.artist ?? '').slice(0, 200), album: String(s.album ?? '').slice(0, 200) }));
    this.lastQueue = { songs, currentIndex: Number(queue?.currentIndex ?? -1), revision: Date.now() };
    return this._broadcast(this._env(P.TYPES.QUEUE, { queue: this.lastQueue }));
  }

  // ------------------------------------------------------------ guest 取音频

  /** guest 向主机要一首歌的缓存音频 → 写入本机 media-cache（宿主播放即命中） */
  srcFetch(song) {
    if (this.role !== 'guest') return Promise.reject(new Error('只有成员能向主机要音源'));
    if (!this.sessionKey) return Promise.reject(new Error('会话密钥未协商，主机音源共享不可用'));
    if (this._src) return Promise.reject(new Error('已有一个音频请求在进行中'));
    const source = String(song?.source ?? '');
    const songId = String(song?.id ?? '');
    if (!/^[A-Za-z0-9_-]{1,128}$/.test(songId)) return Promise.reject(new Error('歌曲标识不合法'));
    const reqId = P.makeId('src');
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this._src = null;
        reject(new Error('主机传音频超时'));
      }, SRC_TIMEOUT_MS);
      this._src = {
        reqId,
        reqIdNum: P.hashReqId(reqId),
        resolve,
        reject,
        timer,
        song: { source, id: songId, title: String(song?.title ?? '').slice(0, 200) },
        assembler: AC.createSimpleAssembler({
          onProgress: (seq, bytes) => {
            if (seq % 32 === 0) this.emit('activity', { text: `主机传输中：${(bytes / 1024).toFixed(0)} KB` });
          },
        }),
      };
      this._send(P.TYPES.SRC_REQ, { reqId, song: { source, id: songId } });
    });
  }

  // ------------------------------------------------------------ 报文收发

  _env(type, extra) {
    return { t: type, id: P.makeId('e'), from: this.selfId, name: this.selfName, ts: Date.now(), ...(extra || {}) };
  }

  _send(type, extra) {
    if (!this.transport || this.stopped) return false;
    return this.transport.send(P.encodeFrame(this._env(type, extra)));
  }

  _broadcast(env) {
    if (!this.transport || this.stopped) return 0;
    return this.transport.broadcast(P.encodeFrame(env));
  }

  _sendTo(clientId, frame) {
    try { return this.transport.sendTo(clientId, frame); } catch { return false; }
  }

  _onMessage(clientId, env) {
    if (!env || typeof env.t !== 'string') return;
    switch (env.t) {
      case P.TYPES.PING: this._sendTo(clientId, P.encodeFrame(this._env(P.TYPES.PONG, { echo: env.id }))); break;
      case P.TYPES.PONG: break;
      case P.TYPES.HELLO: this._onHello(clientId, env); break;
      case P.TYPES.BYE: this._onLeave(clientId, 'bye'); break;
      case P.TYPES.SRC_REQ: this._onSrcRequest(clientId, env); break;
      default: break;
    }
  }

  _onGuestMessage(env) {
    if (!env || typeof env.t !== 'string') return;
    switch (env.t) {
      case P.TYPES.PING: this._send(P.TYPES.PONG, { echo: env.id }); break;
      case P.TYPES.PONG: break;
      case P.TYPES.WELCOME: {
        const wait = this._welcomeWait;
        if (wait) {
          this._welcomeWait = null;
          clearTimeout(wait.timer);
          wait.resolve(env);
        }
        break;
      }
      case P.TYPES.MEMBERS: {
        this.members = new Map((Array.isArray(env.members) ? env.members : []).map((m) => [String(m.id), { id: String(m.id), name: String(m.name ?? '') }]));
        this.emit('members', { members: [...this.members.values()] });
        break;
      }
      case P.TYPES.STATE: {
        if (env.state && typeof env.state === 'object') {
          this.lastState = env.state;
          this.emit('state', env.state);
        }
        break;
      }
      case P.TYPES.QUEUE: {
        if (env.queue && typeof env.queue === 'object') {
          this.lastQueue = env.queue;
          this.emit('queue', env.queue);
        }
        break;
      }
      case P.TYPES.BYE: {
        this.emit('activity', { text: '主机已关闭房间' });
        this.emit('disconnected', { reason: '主机关闭了房间' });
        this.stop('host-bye');
        break;
      }
      case P.TYPES.SRC_META: this._onSrcMeta(env); break;
      case P.TYPES.SRC_END: this._onSrcEnd(env); break;
      case P.TYPES.SRC_ERR: this._onSrcErr(env); break;
      default: break;
    }
  }

  // ------------------------------------------------------------ host: 成员与握手

  _onHello(clientId, env) {
    const client = env.client && typeof env.client === 'object' ? env.client : {};
    const name = String(client.name || env.name || '匿名').slice(0, 40);
    const existing = this.members.get(clientId);
    const isNew = !existing;
    if (this.members.size >= MAX_MEMBERS && isNew) {
      this._sendTo(clientId, P.encodeFrame(this._env(P.TYPES.SRC_ERR, { reqId: '', reason: '房间已满' })));
      this.transport.kick(clientId, 'room-full');
      return;
    }
    this.members.set(clientId, { id: clientId, name, joinedAt: existing?.joinedAt || Date.now() });
    // 会话密钥（每成员一把）
    if (typeof env.pub === 'string' && env.pub && this.keyring?.ecdh) {
      try {
        this.clientKeys.set(clientId, Buffer.from(AC.deriveSessionKey(this.keyring.ecdh, env.pub, this.keyring.saltB64)));
      } catch (error) {
        this.log.warn && this.log.warn('成员密钥派生失败', error);
      }
    }
    this._sendTo(clientId, P.encodeFrame(this._env(P.TYPES.WELCOME, {
      room: { hostName: this.selfName, transport: this.transportName, since: Date.now() },
      members: [{ id: 'host', name: `${this.selfName}（主机）` }, ...[...this.members.values()].map((m) => ({ id: m.id, name: m.name }))],
      state: this.lastState,
      queue: this.lastQueue,
      hostPub: this.keyring?.pubB64 || '',
      salt: this.keyring?.saltB64 || '',
    })));
    if (isNew) {
      this.emit('activity', { text: `${name} 加入了房间` });
      this._broadcast(this._env(P.TYPES.MEMBERS, { members: [...this.members.values()].map((m) => ({ id: m.id, name: m.name })) }));
      this.emit('members', { members: [...this.members.values()] });
    }
  }

  _onLeave(clientId, reason) {
    if (!this.members.has(clientId)) return;
    const member = this.members.get(clientId);
    this.members.delete(clientId);
    this.clientKeys.delete(clientId);
    this.emit('activity', { text: `${member.name} 离开了（${reason === 'bye' ? '主动退出' : reason}）` });
    if (!this.stopped) {
      this._broadcast(this._env(P.TYPES.MEMBERS, { members: [...this.members.values()].map((m) => ({ id: m.id, name: m.name })) }));
      this.emit('members', { members: [...this.members.values()] });
    }
  }

  // ------------------------------------------------------------ host: 音频服务

  _onSrcRequest(clientId, env) {
    const reqId = String(env.reqId ?? '');
    const song = env.song && typeof env.song === 'object' ? env.song : {};
    const source = String(song.source ?? '');
    const songId = String(song.id ?? '');
    const label = `${song.title || songId}`;
    if (!reqId || !songId || !this.userDataDir) {
      this._sendTo(clientId, P.encodeFrame(this._env(P.TYPES.SRC_ERR, { reqId, reason: '请求不合法' })));
      return;
    }
    if (!/^[A-Za-z0-9_-]{1,128}$/.test(songId)) {
      this._sendTo(clientId, P.encodeFrame(this._env(P.TYPES.SRC_ERR, { reqId, reason: '歌曲标识不合法' })));
      return;
    }
    const hit = MC.readCachedAudio(this.userDataDir, source, songId);
    if (!hit) {
      this._sendTo(clientId, P.encodeFrame(this._env(P.TYPES.SRC_ERR, { reqId, reason: 'not-cached' })));
      this.emit('activity', { text: `${label}：本机缓存没有这首歌，无法共享` });
      return;
    }
    const key = this.clientKeys.get(clientId);
    if (!key) {
      this._sendTo(clientId, P.encodeFrame(this._env(P.TYPES.SRC_ERR, { reqId, reason: '会话密钥未协商' })));
      return;
    }
    this._sendTo(clientId, P.encodeFrame(this._env(P.TYPES.SRC_META, {
      reqId, mime: hit.meta.mimeType || 'audio/mpeg', size: hit.buffer.length,
    })));
    this.emit('activity', { text: `向成员共享「${label}」（${(hit.buffer.length / 1024).toFixed(0)} KB）` });
    try {
      const result = AC.sendAudioChunks({
        buffer: hit.buffer,
        reqId,
        key,
        saltPrefix: reqId,
        chunkSize: this.transportName === 'udp' ? P.MAX_UDP_PAYLOAD : P.TCP_CHUNK_SIZE,
        sendFrame: (frame) => this._sendTo(clientId, frame),
      });
      this._sendTo(clientId, P.encodeFrame(this._env(P.TYPES.SRC_END, { reqId, sha256: result.sha256, size: hit.buffer.length })));
      this.stats.servedSongs += 1;
      this.stats.servedBytes += hit.buffer.length;
    } catch (error) {
      this.log.warn && this.log.warn('音频分块发送失败', error);
      this._sendTo(clientId, P.encodeFrame(this._env(P.TYPES.SRC_ERR, { reqId, reason: '主机发送失败' })));
    }
  }

  // ------------------------------------------------------------ guest: 音频接收

  _onGuestBinary(raw) {
    const src = this._src;
    if (!src) return;
    const inline = P.parseBinaryInline(raw);
    if (!inline || inline.reqIdNum !== src.reqIdNum) return; // 不是当前请求的分块
    if (!this.sessionKey) return;
    try {
      const key = AC.deriveChunkKey(this.sessionKey, src.reqId);
      const plain = AC.decryptChunk(key, src.reqId, inline.seq, inline.data);
      src.assembler.feed(inline.seq, inline.last, plain);
    } catch { /* 解密失败的单块丢弃（sha256 校验兜底） */ }
  }

  _onSrcMeta(env) {
    const src = this._src;
    if (!src || String(env.reqId ?? '') !== src.reqId) return;
    src.mime = String(env.mime || 'audio/mpeg');
    src.size = Number(env.size) || 0;
    this.emit('activity', { text: `主机开始传「${src.song.title}」（${(src.size / 1024).toFixed(0)} KB）` });
  }

  _onSrcEnd(env) {
    const src = this._src;
    if (!src || String(env.reqId ?? '') !== src.reqId) return;
    clearTimeout(src.timer);
    this._src = null;
    if (!src.assembler.isDone()) {
      src.reject(new Error('传输不完整（可能有分块丢失）'));
      return;
    }
    const buffer = src.assembler.buffer;
    const digest = crypto.createHash('sha256').update(buffer).digest('hex');
    if (env.sha256 && digest !== String(env.sha256)) {
      src.reject(new Error('完整性校验失败（sha256 不匹配）'));
      return;
    }
    try {
      if (!this.userDataDir) throw new Error('本机缓存目录不可用');
      const written = MC.writeCachedAudio(this.userDataDir, src.song.source, src.song.id, src.mime, buffer);
      this.stats.fetchedSongs += 1;
      this.stats.fetchedBytes += buffer.length;
      this.emit('activity', { text: `「${src.song.title}」已从主机取回并按缓存规则落盘` });
      src.resolve({ ok: true, size: buffer.length, mime: src.mime, ...written });
    } catch (error) {
      src.reject(new Error(`落盘失败：${error && error.message ? error.message : error}`));
    }
  }

  _onSrcErr(env) {
    const src = this._src;
    if (!src) return;
    const reqId = String(env.reqId ?? '');
    if (reqId && reqId !== src.reqId) return;
    clearTimeout(src.timer);
    this._src = null;
    const reason = String(env.reason ?? '主机无法提供该歌曲');
    src.reject(new Error(reason === 'not-cached' ? '主机缓存里没有这首歌' : reason));
  }

  // ------------------------------------------------------------ 状态查询

  status() {
    return {
      active: !this.stopped,
      role: this.role,
      transport: this.transportName,
      port: this.role === 'host' ? this.port : null,
      hostAddr: this.role === 'guest' ? `${this.hostAddr}:${this.port}` : null,
      selfName: this.selfName,
      selfId: this.selfId,
      members: [...this.members.values()].map((m) => ({ id: m.id, name: m.name })),
      keyAgreed: this.role === 'host' ? this.clientKeys.size > 0 || this.members.size === 0 : Boolean(this.sessionKey),
      lastState: this.lastState,
      lastQueue: this.lastQueue,
      stats: { ...this.stats },
    };
  }
}

module.exports = { Room, HELLO_TIMEOUT_MS, SRC_TIMEOUT_MS, MAX_MEMBERS, MAX_QUEUE_SYNC };
