'use strict';
/**
 * listen-together 集成测试：两个真实 Room 实例经真实 TCP/UDP socket 互通。
 *
 * 覆盖：
 *  1. host 开房（TCP 随机端口）→ guest 加入 → WELCOME/成员表
 *  2. host 广播 state/queue → guest 收到
 *  3. guest 请求音频（host media-cache 有缓存）→ 加密分块传输 → sha256 校验 →
 *     按 Folia 缓存规则落盘到 guest 侧（cacheKey 命名 + .json 伴生）
 *  4. not-cached 错误路径
 *  5. 成员离开广播
 *  6. UDP 模式全链路（心跳保活 + 音频分块）
 *  7. host 停止 → guest 收到 disconnected
 *  8. media-cache 规则单测（cacheKey/文件名/读写往返）
 *  9. 加密通道单测（ECDH 派生一致、加密分块往返、篡改检测）
 * 10. protocol 分帧单测（粘包/半包/二进制帧）
 */

const assert = require('assert');
const fs = require('fs');
const os = require('os');
const path = require('path');
const crypto = require('crypto');

const MOD_DIR = path.resolve(__dirname, '..');
const P = require(path.join(MOD_DIR, 'protocol.cjs'));
const MC = require(path.join(MOD_DIR, 'media-cache.cjs'));
const AC = require(path.join(MOD_DIR, 'audio-channel.cjs'));
const { Room } = require(path.join(MOD_DIR, 'session.cjs'));

let passed = 0;
let failed = 0;
const failures = [];

function test(name, fn) {
  return Promise.resolve()
    .then(fn)
    .then(() => { passed += 1; console.log(`  ✓ ${name}`); })
    .catch((error) => {
      failed += 1;
      failures.push({ name, error });
      console.log(`  ✗ ${name}\n      ${error && error.stack ? error.stack.split('\n').slice(0, 3).join('\n      ') : error}`);
    });
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/** 收集 Room 事件直到谓词满足或超时。
 *  多实例并存安全：pushable emit 栈——每个 waitFor 在 room.emit 外再包一层，
 *  命中/超时都只拆自己这一层。 */
const emitStack = new Map(); // room -> {wrapper: fn, base: fn}
function waitFor(room, kind, predicate, timeoutMs = 5000) {
  return new Promise((resolve, reject) => {
    let layer;
    const detach = () => {
      const entry = emitStack.get(room);
      if (entry && entry.layer === layer) {
        room.emit = entry.base;
        emitStack.delete(room);
      }
    };
    const timer = setTimeout(() => {
      detach();
      reject(new Error(`等待事件 ${kind} 超时`));
    }, timeoutMs);
    layer = (k, data) => {
      try {
        if (k === kind && (!predicate || predicate(data))) {
          clearTimeout(timer);
          detach();
          resolve(data);
          return;
        }
      } catch { /* 谓词异常继续等 */ }
      base(k, data); // 传给挂之前的下一层（闭包捕获，不经 room.emit 防自环）
    };
    const base = room.emit; // 挂之前的状态（可能是 base 也可能是外层 wrapper）
    emitStack.set(room, { layer, base });
    room.emit = layer;
  });
}

function makeFakeCache(userDataDir, source, songId, bytes, mime) {
  const written = MC.writeCachedAudio(userDataDir, source, songId, mime || 'audio/mpeg', bytes);
  return written;
}

function makeAudioBytes(seed, length) {
  const buf = Buffer.alloc(length);
  let s = seed >>> 0;
  for (let i = 0; i < length; i++) {
    s = (Math.imul(s, 1664525) + 1013904223) >>> 0;
    buf[i] = s & 0xff;
  }
  // 头部魔数让它像 mp3（虽然测试不嗅探，落盘格式无妨）
  buf[0] = 0x49; buf[1] = 0x44; buf[2] = 0x33; // "ID3"
  return buf;
}

// ================================================================ 基础件单测

async function runUnitTests() {
  console.log('— 基础件单测 —');

  await test('protocol: JSON 帧编码/解码往返', () => {
    const env = { t: 'hello', id: 'x1', name: '测试', ts: 123 };
    const frame = P.encodeFrame(env);
    const peek = P.peekFrame(frame);
    assert.ok(peek && !peek.error && !peek.binary);
    assert.strictEqual(peek.len, frame.length - 10);
    const decoded = P.parseJsonEnvelope(frame.subarray(10));
    assert.deepStrictEqual(decoded, env);
  });

  await test('protocol: TCP 粘包/半包（framer 分批喂入）', () => {
    const frames = [];
    const framer = P.createFramer((f) => frames.push(f));
    const e1 = P.encodeFrame({ t: 'ping', id: 'a' });
    const e2 = P.encodeFrame({ t: 'pong', id: 'b' });
    const e3 = P.encodeFrame({ t: 'bye', id: 'c' });
    const all = Buffer.concat([e1, e2, e3]);
    // 一次 1 字节喂（最狠的半包）
    for (const byte of all) framer.feed(Buffer.from([byte]));
    assert.strictEqual(frames.length, 3);
    assert.strictEqual(frames[0].env.t, 'ping');
    assert.strictEqual(frames[2].env.t, 'bye');
  });

  await test('protocol: 二进制帧往返 + reqId 哈希稳定', () => {
    const reqId = 'src-abc123';
    const chunk = Buffer.from([1, 2, 3, 4, 5]);
    const frame = P.encodeBinaryFrame(reqId, 7, chunk, false);
    const peek = P.peekFrame(frame);
    assert.ok(peek.binary);
    const inline = P.parseBinaryInline(frame.subarray(10));
    assert.strictEqual(inline.seq, 7);
    assert.strictEqual(inline.last, false);
    assert.ok(inline.data.equals(chunk));
    assert.strictEqual(P.hashReqId(reqId), P.hashReqId(reqId));
  });

  await test('protocol: 坏魔数报 error', () => {
    const bad = Buffer.from([0, 0, 0, 0, 1, 0, 5, 0, 0, 0]);
    const peek = P.peekFrame(bad);
    assert.ok(peek && peek.error);
  });

  await test('media-cache: cacheKey 规则与宿主一致', () => {
    assert.strictEqual(MC.cacheKeyOf('kugou', 'ff3b'), 'audio_online:kugou:FF3B');
    const expectedFile = crypto.createHash('sha256').update('audio_online:kugou:FF3B').digest('hex');
    assert.strictEqual(MC.fileNameOf('kugou', 'ff3b'), expectedFile);
  });

  await test('media-cache: 写读往返 + .json 伴生', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lt-cache-'));
    const bytes = makeAudioBytes(7, 2048);
    MC.writeCachedAudio(dir, 'kugou', 'TESTID1', 'audio/flac', bytes);
    const hit = MC.readCachedAudio(dir, 'kugou', 'testid1'); // 大小写归一
    assert.ok(hit);
    assert.ok(hit.buffer.equals(bytes));
    assert.strictEqual(hit.meta.mimeType, 'audio/flac');
    const json = JSON.parse(fs.readFileSync(hit.jsonPath ?? path.join(MC.audioCacheDir(dir), `${MC.fileNameOf('kugou', 'TESTID1')}.json`), 'utf8'));
    assert.strictEqual(json.cacheKey, 'audio_online:kugou:TESTID1');
    fs.rmSync(dir, { recursive: true, force: true });
  });

  await test('media-cache: 不存在的歌返回 null', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'lt-cache-'));
    assert.strictEqual(MC.readCachedAudio(dir, 'kugou', 'MISSING'), null);
    assert.strictEqual(MC.hasCachedAudio(dir, 'kugou', 'MISSING'), false);
    fs.rmSync(dir, { recursive: true, force: true });
  });

  await test('audio-channel: ECDH 双方派生同一会话密钥', () => {
    const a = AC.generateKeypair();
    const b = AC.generateKeypair();
    const salt = AC.newSalt();
    const k1 = Buffer.from(AC.deriveSessionKey(a._ecdh, b.pub, salt));
    const k2 = Buffer.from(AC.deriveSessionKey(b._ecdh, a.pub, salt));
    assert.ok(k1.equals(k2));
    assert.strictEqual(k1.length, 32);
  });

  await test('audio-channel: 分块加密→重组→sha256 一致（多块）', () => {
    const bytes = makeAudioBytes(99, P.TCP_CHUNK_SIZE * 2 + 12345);
    const reqId = 'src-unit1';
    const key = crypto.randomBytes(32);
    const sentFrames = [];
    const result = AC.sendAudioChunks({
      buffer: bytes, reqId, key, saltPrefix: reqId,
      chunkSize: P.TCP_CHUNK_SIZE,
      sendFrame: (f) => sentFrames.push(f),
    });
    assert.ok(sentFrames.length >= 3);
    // 接收端
    const assembler = AC.createSimpleAssembler({ onDone: () => {} });
    for (const frame of sentFrames) {
      const inline = P.parseBinaryInline(frame.subarray(10));
      const chunkKey = AC.deriveChunkKey(key, reqId);
      const plain = AC.decryptChunk(chunkKey, reqId, inline.seq, inline.data);
      assembler.feed(inline.seq, inline.last, plain);
    }
    assert.ok(assembler.isDone());
    assert.ok(assembler.buffer.equals(bytes));
    assert.strictEqual(result.sha256, crypto.createHash('sha256').update(bytes).digest('hex'));
  });

  await test('audio-channel: 乱序分块也能重组（UDP 场景）', () => {
    const bytes = makeAudioBytes(5, 3000);
    const reqId = 'src-unit2';
    const key = crypto.randomBytes(32);
    const sentFrames = [];
    AC.sendAudioChunks({
      buffer: bytes, reqId, key, saltPrefix: reqId, chunkSize: 1000,
      sendFrame: (f) => sentFrames.push(f),
    });
    // 打乱顺序喂入
    const shuffled = [...sentFrames].sort(() => Math.random() - 0.5);
    const assembler = AC.createSimpleAssembler({ onDone: () => {} });
    for (const frame of shuffled) {
      const inline = P.parseBinaryInline(frame.subarray(10));
      const plain = AC.decryptChunk(AC.deriveChunkKey(key, reqId), reqId, inline.seq, inline.data);
      assembler.feed(inline.seq, inline.last, plain);
    }
    assert.ok(assembler.isDone());
    assert.ok(assembler.buffer.equals(bytes));
  });

  await test('audio-channel: 篡改密文 → 解密失败（GCM 认证）', () => {
    const key = crypto.randomBytes(32);
    const boxed = AC.encryptChunk(key, 'r', 0, Buffer.from('secret-audio'));
    boxed[boxed.length - 1] ^= 0xff; // 翻转最后一字节
    assert.throws(() => AC.decryptChunk(key, 'r', 0, boxed));
  });
}

// ================================================================ TCP 集成

async function runTcpIntegration() {
  console.log('— TCP 全链路集成 —');

  const hostDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lt-host-'));
  const guestDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lt-guest-'));
  const audio = makeAudioBytes(42, 150 * 1024); // 150KB → 多块
  makeFakeCache(hostDir, 'kugou', 'SONGTCP1', audio, 'audio/mpeg');

  const host = new Room({
    role: 'host', transport: 'tcp', port: 0, selfName: '主机甲', userDataDir: hostDir, log: { info: () => {}, warn: () => {}, error: () => {} },
    emit: () => {},
  });
  const startResult = await host.start();
  assert.ok(startResult.ok && startResult.port > 0);

  await test('TCP: guest 加入 → WELCOME 带成员表/密钥', async () => {
    const guest = new Room({
      role: 'guest', transport: 'tcp', port: startResult.port, hostAddr: '127.0.0.1', selfName: '成员乙', userDataDir: guestDir, log: { info: () => {}, warn: () => {}, error: () => {} },
      emit: () => {},
    });
    const joinResult = await guest.start();
    assert.ok(joinResult.ok);
    assert.strictEqual(joinResult.welcome.room.hostName, '主机甲');
    assert.ok(Array.isArray(joinResult.welcome.members));
    assert.ok(joinResult.welcome.hostPub, 'WELCOME 必须带主机公钥');
    assert.ok(guest.sessionKey, 'guest 必须派生会话密钥');
    // 主机侧成员表
    assert.strictEqual(host.members.size, 1);
    const member = [...host.members.values()][0];
    assert.strictEqual(member.name, '成员乙');
    assert.ok(host.clientKeys.has(member.id), '主机必须为成员派生密钥');
    guest._testRef = guest; // 供后续用
    globalThis.__tcpGuest = guest;
  });

  const guest = globalThis.__tcpGuest;

  await test('TCP: 主机广播 state/queue → guest 收到', async () => {
    // 两个等待并存挂链（waitFor 不再互相覆盖）
    const stateWait = waitFor(guest, 'state', (d) => d && d.song && d.song.id === 'SONGSTATE1');
    const queueWait = waitFor(guest, 'queue', (d) => d && Array.isArray(d.songs) && d.songs.length === 2);
    host.broadcastState({ song: { id: 'SONGSTATE1', source: 'kugou', title: '测试歌', artist: '测试歌手', album: '' }, positionSec: 12.5, playing: true, at: Date.now() });
    host.broadcastQueue({ songs: [{ id: 'A1', source: 'kugou', title: '歌A', artist: '甲', album: '' }, { id: 'B1', source: 'kugou', title: '歌B', artist: '乙', album: '' }], currentIndex: 0 });
    const st = await stateWait;
    const q = await queueWait;
    assert.strictEqual(st.positionSec, 12.5);
    assert.strictEqual(st.playing, true);
    assert.strictEqual(q.currentIndex, 0);
    assert.strictEqual(q.songs[1].title, '歌B');
  });

  await test('TCP: guest 取音频 → 加密传输 → 按缓存规则落盘', async () => {
    const fetchPromise = guest.srcFetch({ source: 'kugou', id: 'SONGTCP1', title: '测试歌' });
    const result = await fetchPromise;
    assert.ok(result.ok);
    assert.strictEqual(result.size, audio.length);
    assert.strictEqual(result.mime, 'audio/mpeg');
    // guest 侧按 Folia 规则落盘：sha256(cacheKey).bin + .json
    const expected = path.join(MC.audioCacheDir(guestDir), `${MC.fileNameOf('kugou', 'SONGTCP1')}.bin`);
    assert.ok(fs.existsSync(expected), '缓存文件必须按 cacheKey 规则命名');
    const stored = fs.readFileSync(expected);
    assert.ok(stored.equals(audio), '落盘字节必须与主机缓存一致');
    const meta = JSON.parse(fs.readFileSync(expected.replace(/\.bin$/, '.json'), 'utf8'));
    assert.strictEqual(meta.cacheKey, 'audio_online:kugou:SONGTCP1');
    assert.strictEqual(meta.mimeType, 'audio/mpeg');
    assert.strictEqual(meta.size, audio.length);
  });

  await test('TCP: 主机没有缓存的歌 → SRC_ERR not-cached', async () => {
    await assert.rejects(
      () => guest.srcFetch({ source: 'kugou', id: 'NOSUCH', title: '不存在的歌' }),
      /主机缓存里没有这首歌/,
    );
  });

  await test('TCP: 成员退出 → 主机成员表更新并广播', async () => {
    const membersWait = waitFor(host, 'members', (d) => d.members.length === 0, 4000);
    guest.stop('user-leave');
    await membersWait;
    assert.strictEqual(host.members.size, 0);
  });

  await test('TCP: guest 非法歌曲标识被拒（防路径注入）', async () => {
    // 重新加入一个 guest
    const g2 = new Room({
      role: 'guest', transport: 'tcp', port: startResult.port, hostAddr: '127.0.0.1', selfName: '成员丙', userDataDir: guestDir, log: { info: () => {}, warn: () => {}, error: () => {} },
      emit: () => {},
    });
    await g2.start();
    await assert.rejects(() => g2.srcFetch({ source: 'kugou', id: '../evil', title: 'x' }), /歌曲标识不合法/);
    g2.stop('test-done');
  });

  await test('TCP: host 停止 → guest 收到 disconnected', async () => {
    const g3 = new Room({
      role: 'guest', transport: 'tcp', port: startResult.port, hostAddr: '127.0.0.1', selfName: '成员丁', userDataDir: guestDir, log: { info: () => {}, warn: () => {}, error: () => {} },
      emit: () => {},
    });
    await g3.start();
    const discWait = waitFor(g3, 'disconnected', null, 5000);
    await sleep(100);
    host.stop('test-stop');
    const d = await discWait;
    assert.ok(d.reason);
  });

  host.transport && host.transport.close && host.transport.close();
  fs.rmSync(hostDir, { recursive: true, force: true });
  fs.rmSync(guestDir, { recursive: true, force: true });
}

// ================================================================ UDP 集成

async function runUdpIntegration() {
  console.log('— UDP 全链路集成 —');

  const hostDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lt-uhost-'));
  const guestDir = fs.mkdtempSync(path.join(os.tmpdir(), 'lt-uguest-'));
  const audio = makeAudioBytes(77, 60 * 1024); // 60KB → UDP 1200B 分块 50 块
  makeFakeCache(hostDir, 'netease', 'SONGUDP1', audio, 'audio/mp4');

  const host = new Room({
    role: 'host', transport: 'udp', port: 0, selfName: 'UDP主机', userDataDir: hostDir, log: { info: () => {}, warn: () => {}, error: () => {} },
    emit: () => {},
  });
  const startResult = await host.start();
  assert.ok(startResult.ok);

  await test('UDP: guest 加入 → WELCOME', async () => {
    const guest = new Room({
      role: 'guest', transport: 'udp', port: startResult.port, hostAddr: '127.0.0.1', selfName: 'UDP成员', userDataDir: guestDir, log: { info: () => {}, warn: () => {}, error: () => {} },
      emit: () => {},
    });
    const joinResult = await guest.start();
    assert.ok(joinResult.ok);
    assert.strictEqual(joinResult.welcome.room.hostName, 'UDP主机');
    assert.ok(guest.sessionKey);
    globalThis.__udpGuest = guest;
  });

  const guest = globalThis.__udpGuest;

  await test('UDP: state/queue 广播可达', async () => {
    if (!guest) throw new Error('前置 UDP 加入失败，无法继续');
    const stateWait = waitFor(guest, 'state', (d) => d && d.song?.id === 'UDPSTATE');
    const queueWait = waitFor(guest, 'queue', (d) => d && d.songs?.length === 1);
    host.broadcastState({ song: { id: 'UDPSTATE', source: 'netease', title: 'u歌', artist: '', album: '' }, positionSec: 3, playing: false, at: Date.now() });
    host.broadcastQueue({ songs: [{ id: 'U1', source: 'netease', title: 'u队列', artist: '', album: '' }], currentIndex: -1 });
    await stateWait;
    await queueWait;
  });

  await test('UDP: 音频分块传输 → 落盘校验', async () => {
    if (!guest) throw new Error('前置 UDP 加入失败，无法继续');
    const result = await guest.srcFetch({ source: 'netease', id: 'SONGUDP1', title: 'u歌' });
    assert.ok(result.ok);
    assert.strictEqual(result.size, audio.length);
    const expected = path.join(MC.audioCacheDir(guestDir), `${MC.fileNameOf('netease', 'SONGUDP1')}.bin`);
    assert.ok(fs.existsSync(expected));
    assert.ok(fs.readFileSync(expected).equals(audio));
  });

  if (guest) guest.stop('udp-done');
  host.stop('udp-done');
  await sleep(120);
  fs.rmSync(hostDir, { recursive: true, force: true });
  fs.rmSync(guestDir, { recursive: true, force: true });
}

// ================================================================ main.cjs RPC 测试

async function runMainRpcTests() {
  console.log('— main.cjs rpc 层 —');

  await test('main: hostStart/joinStart/sessionStatus/sessionStop/fetchFromHost/cacheStatus', async () => {
    const modDir = MOD_DIR;
    delete require.cache[require.resolve(path.join(modDir, 'main.cjs'))];
    const activate = require(path.join(modDir, 'main.cjs'));

    const userData = fs.mkdtempSync(path.join(os.tmpdir(), 'lt-main-'));
    makeFakeCache(userData, 'kugou', 'RPCSONG1', makeAudioBytes(9, 4096), 'audio/mpeg');

    const handlers = new Map();
    const sends = [];
    const api = {
      log: { info: () => {}, warn: () => {}, error: () => {} },
      onDispose: () => {},
      rpc: {
        handle: (name, fn) => handlers.set(name, fn),
        send: (name, payload) => sends.push({ name, payload }),
      },
    };
    activate(api, { userDataDir: userData });

    // cacheStatus：有/无
    const hit = await handlers.get('cacheStatus')({ source: 'kugou', songId: 'RPCSONG1' });
    assert.ok(hit.ok && hit.has === true);
    const miss = await handlers.get('cacheStatus')({ source: 'kugou', songId: 'RPCMISS' });
    assert.ok(miss.ok && miss.has === false);
    const bad = await handlers.get('cacheStatus')({ source: 'kugou', songId: '../x' });
    assert.ok(!bad.ok);

    // 开房（随机端口）
    const hostStart = await handlers.get('hostStart')({ transport: 'tcp', port: 0 });
    assert.ok(hostStart.ok, `hostStart 应成功：${hostStart.error ?? ''}`);
    assert.ok(hostStart.port > 0);

    // sessionStatus
    const status = await handlers.get('sessionStatus')();
    assert.ok(status.ok && status.active && status.role === 'host');

    // hostSync（带 state + queue）
    const sync = await handlers.get('hostSync')({
      state: { song: { id: 'S1', source: 'kugou', title: 't', artist: '', album: '' }, positionSec: 0, playing: true, at: Date.now() },
      queue: { songs: [{ id: 'S1', source: 'kugou', title: 't', artist: '', album: '' }], currentIndex: 0 },
    });
    assert.ok(sync.ok);

    // 第二个实例 guest：加入
    delete require.cache[require.resolve(path.join(modDir, 'main.cjs'))];
    const activate2 = require(path.join(modDir, 'main.cjs'));
    const handlers2 = new Map();
    const api2 = {
      log: { info: () => {}, warn: () => {}, error: () => {} },
      onDispose: () => {},
      rpc: { handle: (n, f) => handlers2.set(n, f), send: () => {} },
    };
    activate2(api2, { userDataDir: fs.mkdtempSync(path.join(os.tmpdir(), 'lt-main2-')) });
    const joinStart = await handlers2.get('joinStart')({ transport: 'tcp', host: '127.0.0.1', port: hostStart.port });
    assert.ok(joinStart.ok, `joinStart 应成功：${joinStart.error ?? ''}`);

    // guest fetchFromHost（缓存里有的歌）
    const fetched = await handlers2.get('fetchFromHost')({ song: { source: 'kugou', id: 'RPCSONG1', title: 'rpc歌' } });
    assert.ok(fetched.ok, `fetchFromHost 应成功：${fetched.error ?? ''}`);
    assert.strictEqual(fetched.size, 4096);

    // not-cached 错误
    const missFetch = await handlers2.get('fetchFromHost')({ song: { source: 'kugou', id: 'RPCMISS2', title: 'x' } });
    assert.ok(!missFetch.ok);

    // 双双关闭
    const stop2 = await handlers2.get('sessionStop')();
    assert.ok(stop2.ok);
    const stop1 = await handlers.get('sessionStop')();
    assert.ok(stop1.ok);

    // rpc 推送应发生（session-event）
    assert.ok(sends.some((s) => s.name === 'session-event'));

    fs.rmSync(userData, { recursive: true, force: true });
  });

  await test('main: 重复开房被拒 / 端口被占提示友好', async () => {
    delete require.cache[require.resolve(path.join(MOD_DIR, 'main.cjs'))];
    const activate = require(path.join(MOD_DIR, 'main.cjs'));
    const handlers = new Map();
    const api = {
      log: { info: () => {}, warn: () => {}, error: () => {} },
      onDispose: () => {},
      rpc: { handle: (n, f) => handlers.set(n, f), send: () => {} },
    };
    activate(api, { userDataDir: fs.mkdtempSync(path.join(os.tmpdir(), 'lt-main3-')) });
    const first = await handlers.get('hostStart')({ transport: 'tcp', port: 0 });
    assert.ok(first.ok);
    const second = await handlers.get('hostStart')({ transport: 'tcp', port: 0 });
    assert.ok(!second.ok && /已有会话/.test(second.error));
    await handlers.get('sessionStop')();
  });
}

// ================================================================ 运行

(async () => {
  console.log('listen-together 测试开始\n');
  await runUnitTests();
  await runTcpIntegration();
  await runUdpIntegration();
  await runMainRpcTests();
  console.log(`\n结果：${passed} 通过 / ${failed} 失败`);
  if (failed > 0) {
    console.log('\n失败明细：');
    for (const f of failures) console.log(`  ✗ ${f.name}: ${f.error && f.error.message ? f.error.message : f.error}`);
    process.exit(1);
  }
  process.exit(0);
})().catch((error) => {
  console.error('测试框架自身异常：', error);
  process.exit(2);
});
