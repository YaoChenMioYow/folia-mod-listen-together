'use strict';
/**
 * 一起听传输层（main 进程，纯 Node net/dgram，无 Electron 依赖，便于单测）
 *
 * 统一抽象：
 *  - HostTransport: 监听端口，accept 客户端；sendTo(clientId, frame)；广播 broadcast(frame)；onMessage 回调
 *  - GuestTransport: connect(host, port)；send(frame)；onMessage 回调；close()
 * TCP 与 UDP 各一套实现，上层（main.cjs）不感知差异。
 *
 * UDP 说明：
 *  - 控制面：JSON 报文 ≤ 1400B 直接发（协议头+JSON，超大会在 send 前拒绝并回报错）。
 *  - 心跳：每 2s PING/PONG 维持 NAT 映射与存活判定；10s 无报文判掉线。
 *  - 二进制音频块尽力而为发送，不做重传（丢块 → 客户端校验 sha256 失败 → SRC_ERR 重试整段）。
 */

const dgram = require('dgram');
const net = require('net');
const P = require('./protocol.cjs');

const UDP_STALE_MS = 10000;
const UDP_PING_MS = 2000;

// ---------------------------------------------------------------- TCP host

class TcpHostTransport {
  constructor(opts, handlers) {
    this.port = opts.port;
    this.handlers = handlers; // {onMessage(clientId, env), onBinary(clientId, raw), onLeave(clientId, reason), onListening, onError(err)}
    this.server = null;
    this.clients = new Map(); // clientId -> {socket, framer, addr}
    this.nextClientId = 1;
    this.closed = false;
  }

  start() {
    return new Promise((resolve, reject) => {
      this.server = net.createServer((socket) => {
        if (this.closed) { socket.destroy(); return; }
        const clientId = `c${this.nextClientId++}`;
        const entry = {
          socket,
          framer: P.createFramer((frame) => {
            if (frame.binary) this.handlers.onBinary(clientId, frame.raw);
            else this.handlers.onMessage(clientId, frame.env);
          }),
          addr: `${socket.remoteAddress}:${socket.remotePort}`,
        };
        this.clients.set(clientId, entry);
        socket.on('data', (chunk) => {
          const errs = entry.framer.feed(chunk);
          for (const e of errs) if (e && e.error) this.handlers.onLeave(clientId, `protocol-error:${e.error}`);
        });
        const drop = () => this.handlers.onLeave(clientId, 'disconnected');
        socket.on('close', drop);
        socket.on('error', () => drop());
        this.handlers.onJoin && this.handlers.onJoin(clientId, entry.addr);
      });
      this.server.on('error', (err) => { if (!this.closed) this.handlers.onError(err); });
      this.server.listen(this.port, '0.0.0.0', () => {
        this.port = this.server.address().port;
        this.handlers.onListening && this.handlers.onListening(this.port);
        resolve(this.port);
      });
    });
  }

  sendTo(clientId, frame) {
    const entry = this.clients.get(clientId);
    if (!entry || entry.socket.destroyed) return false;
    entry.socket.write(frame);
    return true;
  }

  broadcast(frame) {
    let n = 0;
    for (const [id, entry] of this.clients) {
      if (!entry.socket.destroyed) { try { entry.socket.write(frame); n++; } catch { /* ignore */ } }
    }
    return n;
  }

  kick(clientId, reason) {
    const entry = this.clients.get(clientId);
    if (entry) {
      try { entry.socket.end(); } catch { /* ignore */ }
      entry.socket.destroy();
      this.clients.delete(clientId);
      this.handlers.onLeave && this.handlers.onLeave(clientId, reason || 'kicked');
    }
  }

  close() {
    this.closed = true;
    for (const [, e] of this.clients) { try { e.socket.destroy(); } catch { /* ignore */ } }
    this.clients.clear();
    if (this.server) {
      try { this.server.close(); } catch { /* ignore */ }
    }
  }
}

// ---------------------------------------------------------------- TCP guest

class TcpGuestTransport {
  constructor(opts, handlers) {
    this.host = opts.host;
    this.port = opts.port;
    this.handlers = handlers; // {onMessage(env), onBinary(raw), onClose(err), onConnect}
    this.socket = null;
    this.closedByUs = false;
  }

  connect() {
    return new Promise((resolve, reject) => {
      const socket = net.createConnection({ host: this.host, port: this.port });
      const framer = P.createFramer((frame) => {
        if (frame.binary) this.handlers.onBinary(frame.raw);
        else this.handlers.onMessage(frame.env);
      });
      let settled = false;
      socket.setTimeout(8000, () => {
        if (!settled) { settled = true; socket.destroy(); reject(new Error('连接超时')); }
      });
      socket.on('data', (chunk) => {
        const errs = framer.feed(chunk);
        for (const e of errs) if (e && e.error) this.handlers.onClose && this.handlers.onClose(new Error(`protocol-error:${e.error}`));
      });
      socket.on('connect', () => {
        this.socket = socket;
        settled = true;
        socket.setTimeout(0);
        this.handlers.onConnect && this.handlers.onConnect();
        resolve();
      });
      socket.on('error', (err) => {
        if (!settled) { settled = true; reject(err); }
        else this.handlers.onClose && this.handlers.onClose(err);
      });
      socket.on('close', () => {
        if (!this.closedByUs) this.handlers.onClose && this.handlers.onClose(new Error('连接已断开'));
      });
    });
  }

  send(frame) {
    if (!this.socket || this.socket.destroyed) return false;
    this.socket.write(frame);
    return true;
  }

  close() {
    this.closedByUs = true;
    if (this.socket) { try { this.socket.destroy(); } catch { /* ignore */ } }
    this.socket = null;
  }
}

// ---------------------------------------------------------------- UDP host

class UdpHostTransport {
  constructor(opts, handlers) {
    this.port = opts.port;
    this.handlers = handlers;
    this.socket = null;
    this.clients = new Map(); // clientId -> {addr, port, lastSeen, name}
    this.pinger = null;
    this.closed = false;
    this.nextClientId = 1;
    // addrKey -> clientId（UDP 无连接，按对端地址标识；新地址=新客户端）
    this.byAddr = new Map();
  }

  start() {
    return new Promise((resolve, reject) => {
      this.socket = dgram.createSocket('udp4');
      this.socket.on('message', (msg, rinfo) => this._onDatagram(msg, rinfo));
      this.socket.on('error', (err) => { if (!this.closed) this.handlers.onError(err); });
      this.socket.bind(this.port, '0.0.0.0', () => {
        this.port = this.socket.address().port;
        this.handlers.onListening && this.handlers.onListening(this.port);
        this.pinger = setInterval(() => this._pingTick(), UDP_PING_MS);
        resolve(this.port);
      });
    });
  }

  _addrKey(addr, port) { return `${addr}:${port}`; }

  _onDatagram(msg, rinfo) {
    const key = this._addrKey(rinfo.address, rinfo.port);
    const peek = P.peekFrame(msg);
    if (!peek || peek.error) return;
    const raw = msg.subarray(10, 10 + peek.len);
    if (peek.binary) {
      const id = this.byAddr.get(key);
      if (id) this.handlers.onBinary(id, Buffer.from(raw));
      return;
    }
    const env = P.parseJsonEnvelope(raw);
    if (!env) return;
    let id = this.byAddr.get(key);
    if (!id && env.t === P.TYPES.HELLO) {
      // 新客户端注册
      id = `u${this.nextClientId++}`;
      this.byAddr.set(key, id);
      this.clients.set(id, { addr: rinfo.address, port: rinfo.port, lastSeen: Date.now(), name: env.name || '' });
    }
    if (!id) return; // 未知来源的非 HELLO 报文忽略
    const entry = this.clients.get(id);
    if (entry) entry.lastSeen = Date.now();
    this.handlers.onMessage(id, env);
  }

  _pingTick() {
    if (this.closed) return;
    const now = Date.now();
    const stale = [];
    for (const [id, entry] of this.clients) {
      if (now - entry.lastSeen > UDP_STALE_MS) stale.push(id);
    }
    for (const id of stale) {
      const entry = this.clients.get(id);
      this.byAddr.delete(this._addrKey(entry.addr, entry.port));
      this.clients.delete(id);
      this.handlers.onLeave(id, 'timeout');
    }
  }

  sendTo(clientId, frame) {
    const entry = this.clients.get(clientId);
    if (!entry || this.closed) return false;
    if (frame.length > 1400) return false; // 控制面报文超限
    try { this.socket.send(frame, entry.port, entry.addr); return true; } catch { return false; }
  }

  sendBinaryTo(clientId, frame) {
    const entry = this.clients.get(clientId);
    if (!entry || this.closed) return false;
    try { this.socket.send(frame, entry.port, entry.addr); return true; } catch { return false; }
  }

  broadcast(frame) {
    let n = 0;
    for (const [, entry] of this.clients) {
      try { this.socket.send(frame, entry.port, entry.addr); n++; } catch { /* ignore */ }
    }
    return n;
  }

  kick(clientId, reason) {
    const entry = this.clients.get(clientId);
    if (entry) {
      this.byAddr.delete(this._addrKey(entry.addr, entry.port));
      this.clients.delete(clientId);
      this.handlers.onLeave && this.handlers.onLeave(clientId, reason || 'kicked');
    }
  }

  close() {
    this.closed = true;
    if (this.pinger) clearInterval(this.pinger);
    if (this.socket) try { this.socket.close(); } catch { /* ignore */ }
    this.clients.clear();
    this.byAddr.clear();
  }
}

// ---------------------------------------------------------------- UDP guest

class UdpGuestTransport {
  constructor(opts, handlers) {
    this.host = opts.host;
    this.port = opts.port;
    this.handlers = handlers;
    this.socket = null;
    this.remote = null; // {addr, port} — 首个应答报文的来源锁定
    this.pinger = null;
    this.staleCheck = null;
    this.lastSeen = 0;
    this.closed = false;
  }

  connect() {
    return new Promise((resolve, reject) => {
      this.socket = dgram.createSocket('udp4');
      this.socket.on('message', (msg, rinfo) => {
        if (!this.remote) this.remote = { addr: rinfo.address, port: rinfo.port };
        this.lastSeen = Date.now();
        const peek = P.peekFrame(msg);
        if (!peek || peek.error) return;
        const raw = msg.subarray(10, 10 + peek.len);
        if (peek.binary) { this.handlers.onBinary(Buffer.from(raw)); return; }
        const env = P.parseJsonEnvelope(raw);
        if (env) this.handlers.onMessage(env);
      });
      this.socket.on('error', (err) => { if (!this.closed) this.handlers.onClose && this.handlers.onClose(err); });
      this.socket.bind(0, () => {
        // 连接 = 周期 PING，收到首个应答即视为在线
        this.pinger = setInterval(() => {
          if (this.closed) return;
          this.send(P.encodeFrame({ t: P.TYPES.PING, id: P.makeId('p'), ts: Date.now() }));
        }, UDP_PING_MS);
        this.staleCheck = setInterval(() => {
          if (this.closed) return;
          if (this.remote && Date.now() - this.lastSeen > UDP_STALE_MS) {
            this.handlers.onClose && this.handlers.onClose(new Error('服务器无响应（超时）'));
          }
        }, UDP_PING_MS);
        resolve();
      });
    });
  }

  /** 等待首个应答（WELCOME 或任何报文） */
  waitAlive(ms) {
    const start = Date.now();
    return new Promise((resolve, reject) => {
      const tick = () => {
        if (this.closed) return reject(new Error('已关闭'));
        if (this.lastSeen) return resolve();
        if (Date.now() - start > ms) return reject(new Error('连接超时（无响应）'));
        setTimeout(tick, 100);
      };
      tick();
    });
  }

  send(frame) {
    if (!this.socket || this.closed) return false;
    const target = this.remote || { addr: this.host, port: this.port };
    if (!this.remote && frame.length > 1400) return false;
    try { this.socket.send(frame, target.port, target.addr); return true; } catch { return false; }
  }

  sendBinary(frame) {
    if (!this.socket || this.closed || !this.remote) return false;
    try { this.socket.send(frame, this.remote.port, this.remote.addr); return true; } catch { return false; }
  }

  close() {
    this.closed = true;
    if (this.pinger) clearInterval(this.pinger);
    if (this.staleCheck) clearInterval(this.staleCheck);
    if (this.socket) try { this.socket.close(); } catch { /* ignore */ }
  }
}

function createHost(opts) {
  const transport = opts.transport === 'udp'
    ? new UdpHostTransport(opts, opts.handlers)
    : new TcpHostTransport(opts, opts.handlers);
  return transport;
}

function createGuest(opts) {
  const transport = opts.transport === 'udp'
    ? new UdpGuestTransport(opts, opts.handlers)
    : new TcpGuestTransport(opts, opts.handlers);
  return transport;
}

module.exports = {
  createHost,
  createGuest,
  TcpHostTransport,
  TcpGuestTransport,
  UdpHostTransport,
  UdpGuestTransport,
  UDP_STALE_MS,
  UDP_PING_MS,
};
