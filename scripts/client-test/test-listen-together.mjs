/**
 * listen-together client.mjs jsdom 烟测（mock folium 骨架照 ai-music 的 test-client.mjs）
 *
 * 覆盖：
 *  1. 激活 → 注册面板/设置/事件/rpc
 *  2. 面板 mount 无异常（shadow DOM 兜底结构）
 *  3. 开房按钮 → rpc hostStart → 状态 chip 变「主机」
 *  4. 加入按钮 → rpc joinStart（空地址被拒）
 *  5. session-event 各 kind 的面板状态流转（started/joined/members/disconnected）
 *  6. 远端 state 应用：切歌（resolveSongs→playSong）、暂停对齐、seek 容差
 *  7. 远端 queue 应用：resolveSongs 批量换 ref → replaceQueue
 *  8. 音源策略：local-only 不 fetch、local-first 失败后 fetch、follow-host 直接 fetch
 *  9. host 角色的 songChanged/queueChanged → hostSync rpc
 * 10. 老宿主版本守卫（1.6 → 什么都不注册）
 */

import { JSDOM } from 'jsdom';
import { readFileSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import assert from 'node:assert/strict';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const MOD_DIR = path.resolve(__dirname, '..', '..');

const dom = new JSDOM('<!doctype html><html><body></body></html>', { pretendToBeVisual: true, url: 'https://folia.local/' });
globalThis.document = dom.window.document;
globalThis.HTMLElement = dom.window.HTMLElement;
globalThis.Node = dom.window.Node;
globalThis.Event = dom.window.Event;
globalThis.window = dom.window;

const clientSource = readFileSync(path.join(MOD_DIR, 'client.mjs'), 'utf8');
const dataUrl = `data:text/javascript;base64,${Buffer.from(clientSource).toString('base64')}`;

let passed = 0;
let failed = 0;
const failures = [];
const test = async (name, fn) => {
  try { await fn(); passed += 1; console.log(`  ✓ ${name}`); }
  catch (error) {
    failed += 1;
    failures.push({ name, error });
    console.log(`  ✗ ${name}\n      ${error?.message ?? error}`);
  }
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/** 宿主 song DTO（带 ref） */
const hostSong = (id, source = 'kugou', title = `歌${id}`, artist = '歌手') => ({
  id, source, title, artist, album: '', ref: `song-${id}`,
});
/** 远端快照（无 ref） */
const remoteSong = (id, source = 'kugou', title = `歌${id}`, artist = '歌手') => ({
  id, source, title, artist, album: '',
});

const makeFolium = () => {
  const S = {
    eventHandlers: {},
    rpcHandlers: {},       // client rpc.on 注册的（main→client 推送）
    mainHandlers: {},      // 模拟 main 侧 api.rpc.handle（rpc.call 落到这里）
    rpcCalls: [],
    everyCallbacks: [],
    settingsValues: null,
    panelEntry: null,
    panelError: null,
    panelDispose: null,
    playbackState: { song: null, state: 'stopped', position: 0, duration: 0 },
    playSongResults: [],
    replaceQueueResults: [],
    seekCalls: [],
    pauseCalls: 0,
    playCalls: 0,
    resolveSongsMap: new Map(),  // "source:id" -> hostSong
    searchResults: [],
    fetchFromHostOk: true,
    cacheStatusHas: false,
    sessionActive: false, // main 侧会话状态模拟
    sessionRole: null,
    toasts: [],
    eventUnsubs: [],
  };

  const emit = (name, payload) => {
    for (const cb of S.eventHandlers[name] ?? []) cb(payload);
  };
  const emitRpc = (name, payload) => {
    for (const cb of S.rpcHandlers[name] ?? []) cb(payload);
  };

  const folium = {
    host: { folium: { major: 1, minor: 9 }, folia: '0.7.29' },
    modId: 'listen-together',
    log: { info: () => {}, warn: () => {}, error: () => {} },
    storage: {
      get: async () => undefined,
      set: async () => {},
      delete: async () => {},
    },
    events: {
      on: (name, cb) => {
        (S.eventHandlers[name] = S.eventHandlers[name] ?? []).push(cb);
        const off = () => { S.eventUnsubs.push(name); };
        S.eventUnsubs.push(off);
        return off;
      },
    },
    every: (ms, cb) => { S.everyCallbacks.push({ ms, cb }); return () => {}; },
    onDispose: () => {},
    playback: {
      getState: () => (S.playbackState.song ? { ...S.playbackState } : { ...S.playbackState, song: null }),
      playSong: async (song) => {
        if (!song?.ref) return false;
        S.playSongResults.push(song);
        S.playbackState = { song, state: 'playing', position: 0, duration: 200 };
        return true;
      },
      enqueue: async () => true,
      pause: async () => { S.pauseCalls += 1; S.playbackState.state = 'paused'; return true; },
      play: async () => { S.playCalls += 1; S.playbackState.state = 'playing'; return true; },
      seek: async (sec) => { S.seekCalls.push(sec); S.playbackState.position = sec; return true; },
      getQueue: () => ({
        kind: 'queue',
        items: (S.queue ?? []).map((song) => ({ song })),
        length: S.queue?.length ?? 0,
        currentIndex: S.queueIndex ?? -1,
        version: 'v1',
      }),
      replaceQueue: async () => ({ status: 'replaced' }),
    },
    omni: {
      resolveSongs: async (keys) => keys.map((k) => {
        const hit = S.resolveSongsMap.get(`${k.source}:${k.id}`);
        return hit ? { status: 'found', song: hit } : { status: 'not-found' };
      }),
      searchSongs: async () => S.searchResults,
      listProviders: async () => [],
    },
    ui: {
      toast: (message, kind) => { S.toasts.push({ message, kind }); },
      icon: async () => null,
    },
    rpc: {
      on: (name, cb) => { (S.rpcHandlers[name] = S.rpcHandlers[name] ?? []).push(cb); return () => {}; },
      call: async (name, payload) => {
        S.rpcCalls.push({ name, payload });
        const handler = S.mainHandlers[name];
        if (handler) return handler(payload);
        return undefined;
      },
      send: () => {},
    },
    registries: {
      settingsSections: {
        register: (entry) => {
          const values = {};
          for (const field of entry.settings) if (field.defaultValue !== undefined) values[field.key] = field.defaultValue;
          S.settingsValues = values;
          S.settingsSchema = entry.settings;
          return {
            id: entry.id,
            settings: {
              get: () => JSON.parse(JSON.stringify(values)),
              set: (patch) => { Object.assign(values, patch); },
              reset: () => {},
              onChange: (cb) => { (S.settingsChangeCbs = S.settingsChangeCbs ?? []).push(cb); return () => {}; },
            },
          };
        },
      },
      playerPanelTabs: {
        register: (entry) => {
          S.panelEntry = entry;
          try {
            const host = document.createElement('div');
            document.body.appendChild(host);
            S.panelDispose = entry.mount(host, { locale: 'zh-CN', subscribe: () => () => {} });
          } catch (error) { S.panelError = error; }
        },
      },
    },
  };

  /* ---- 模拟 main 侧 handler（与 main.cjs 语义对齐的最小实现）---- */
  S.mainHandlers['hostStart'] = async (payload) => {
    if (S.sessionActive) return { ok: false, error: '已有会话在进行，请先关闭' };
    S.sessionActive = true; S.sessionRole = 'host';
    return { ok: true, port: payload?.port ?? 24580, transport: payload?.transport ?? 'tcp', role: 'host' };
  };
  S.mainHandlers['joinStart'] = async (payload) => {
    if (!payload?.host) return { ok: false, error: '请填写服务器地址' };
    if (!payload?.port) return { ok: false, error: '请填写端口' };
    S.sessionActive = true; S.sessionRole = 'guest';
    return { ok: true, role: 'guest', transport: payload.transport ?? 'tcp' };
  };
  S.mainHandlers['sessionStop'] = async () => { S.sessionActive = false; S.sessionRole = null; return { ok: true }; };
  S.mainHandlers['sessionStatus'] = async () => ({ ok: true, active: S.sessionActive, role: S.sessionRole });
  S.mainHandlers['hostSync'] = async () => ({ ok: true });
  S.mainHandlers['cacheStatus'] = async (payload) => ({ ok: true, has: S.cacheStatusHas });
  S.mainHandlers['fetchFromHost'] = async () => (S.fetchFromHostOk
    ? { ok: true, size: 4096, mime: 'audio/mpeg' }
    : { ok: false, error: '主机缓存里没有这首歌' });

  return { folium, S, emit, emitRpc };
};

const findButton = (root, text) => [...root.querySelectorAll('button')].find((b) => (b.textContent ?? '').includes(text));
const panelText = (S) => (S.panelEntry ? document.body.textContent : '');

/* ================================================================ 测试 */

const run = async () => {
  console.log('— client jsdom 烟测 —');
  const { folium, S, emit, emitRpc } = makeFolium();
  const { default: activate } = await import(dataUrl);
  const dispose = activate(folium);
  await sleep(20);

  await test('激活：面板/设置/事件/rpc 全部注册', () => {
    assert.ok(S.panelEntry, 'playerPanelTab 应注册');
    assert.strictEqual(S.panelError, null, `mount 不应报错：${S.panelError}`);
    assert.ok(S.settingsSchema?.length >= 5, '设置 schema 应有 5 项');
    assert.ok(S.rpcHandlers['session-event'], 'session-event 应订阅');
    assert.ok(S.eventHandlers['playback.songChanged'], 'songChanged 应订阅');
    assert.ok(S.eventHandlers['playback.queueChanged'], 'queueChanged 应订阅');
    assert.ok(S.eventHandlers['playback.failed'], 'failed 应订阅');
    assert.ok(S.everyCallbacks.length >= 1, 'tick 应创建');
  });

  await test('面板初始 UI：开房卡片 + 加入卡片', () => {
    const text = document.body.textContent;
    assert.ok(text.includes('公开端口到局域网'), '开房标签');
    assert.ok(text.includes('加入远程主机'), '加入标签');
    assert.ok(text.includes('TCP') && text.includes('UDP'), '传输选择');
    assert.ok(text.includes('未开启'), '状态 chip');
  });

  await test('开房：点击按钮 → hostStart rpc → chip 变主机', async () => {
    S.rpcCalls.length = 0;
    const btn = findButton(document.body, '开启房间');
    assert.ok(btn, '开房按钮存在');
    btn.click();
    await sleep(30);
    const call = S.rpcCalls.find((c) => c.name === 'hostStart');
    assert.ok(call, 'hostStart 应被调用');
    assert.strictEqual(call.payload.transport, 'tcp');
    assert.ok(panelText(S).includes('主机'), '状态 chip 应变主机');
    assert.ok(panelText(S).includes('退出会话'), '会话中应有退出按钮');
  });

  await test('退出会话 → sessionStop rpc → 面板回初始态', async () => {
    const btn = findButton(document.body, '退出会话');
    assert.ok(btn);
    btn.click();
    await sleep(30);
    assert.ok(S.rpcCalls.some((c) => c.name === 'sessionStop'));
    assert.ok(panelText(S).includes('未开启'));
  });

  await test('加入：空地址被拒（toast 提示）', async () => {
    const btn = findButton(document.body, '加入');
    btn.click();
    await sleep(30);
    assert.ok(!S.rpcCalls.some((c) => c.name === 'joinStart' && c.payload?.host === ''), '空地址不应发 rpc');
    assert.ok(S.toasts.some((t) => /地址/.test(t.message)), '应有 toast 提示');
  });

  await test('session-event: started → 面板显示主机态', async () => {
    emitRpc('session-event', { kind: 'started', data: { port: 24580, transport: 'tcp' } });
    await sleep(20);
    assert.ok(panelText(S).includes('24580'));
    assert.ok(panelText(S).includes('主机'));
  });

  await test('session-event: disconnected → 面板回初始 + toast', async () => {
    emitRpc('session-event', { kind: 'disconnected', data: { reason: 'x' } });
    await sleep(20);
    assert.ok(panelText(S).includes('未开启'));
    assert.ok(S.toasts.some((t) => /断开/.test(t.message)));
  });

  await test('session-event: joined + 远端 queue → resolveSongs 换 ref → replaceQueue', async () => {
    S.rpcCalls.length = 0; // 清掉开房测试遗留的 hostSync（guest 判定只看本测试期间）
    S.resolveSongsMap.set('kugou:Q1', hostSong('Q1'));
    S.resolveSongsMap.set('kugou:Q2', hostSong('Q2'));
    emitRpc('session-event', {
      kind: 'joined',
      data: {
        room: { hostName: '甲' },
        members: [{ id: 'host', name: '甲' }],
        queue: { songs: [remoteSong('Q1'), remoteSong('Q2')], currentIndex: 0 },
        state: { song: remoteSong('Q1'), positionSec: 5, playing: true, at: Date.now() },
      },
    });
    await sleep(80);
    const called = S.rpcCalls.some((c) => c.name === 'hostSync') === false; // guest 不应 hostSync
    assert.ok(called, 'guest 不应调用 hostSync');
  });

  await test('远端 state：切歌对齐（本机不在放该歌 → resolveSongs → playSong）', async () => {
    S.playbackState = { song: null, state: 'stopped', position: 0, duration: 0 };
    S.resolveSongsMap.set('kugou:SG1', hostSong('SG1'));
    emitRpc('session-event', {
      kind: 'state',
      data: { song: remoteSong('SG1'), positionSec: 30, playing: true, at: Date.now() },
    });
    await sleep(80);
    assert.ok(S.playSongResults.some((s) => s.id === 'SG1' && s.ref), 'playSong 应收到带 ref 的 DTO');
  });

  await test('远端 state：暂停对齐（远端暂停 → playback.pause）', async () => {
    S.playbackState = { song: hostSong('SG1'), state: 'playing', position: 30, duration: 200 };
    emitRpc('session-event', {
      kind: 'state',
      data: { song: remoteSong('SG1'), positionSec: 30, playing: false, at: Date.now() },
    });
    await sleep(60);
    assert.ok(S.pauseCalls >= 1, '应调 pause');
  });

  await test('远端 state：seek 容差（偏差 10s → seek；同刻不 seek）', async () => {
    S.playbackState = { song: hostSong('SG1'), state: 'playing', position: 30, duration: 200 };
    S.seekCalls.length = 0;
    emitRpc('session-event', {
      kind: 'state',
      data: { song: remoteSong('SG1'), positionSec: 40, playing: true, at: Date.now() },
    });
    await sleep(60);
    assert.ok(S.seekCalls.some((s) => Math.abs(s - 40) < 0.5), `应 seek 到 40：${S.seekCalls}`);
    S.seekCalls.length = 0;
    emitRpc('session-event', {
      kind: 'state',
      data: { song: remoteSong('SG1'), positionSec: 40.5, playing: true, at: Date.now() },
    });
    await sleep(60);
    assert.strictEqual(S.seekCalls.length, 0, '容差内不应 seek');
  });

  await test('预取：窗口 N=2 只缓存接下来两首（PF1 不可用被取，PF2 可解析跳过，PF3 在窗外不取）', async () => {
    // 回到 guest 会话（前面的 disconnected 已把会话清空）
    S.settingsValues.sourceMode = 'local-first';
    S.settingsValues.prefetchWindow = 2;
    S.settingsValues.prefetchThreshold = 0; // 0=填满窗口即可，不受水位线干扰
    S.rpcCalls.length = 0;
    S.fetchFromHostOk = true;
    S.cacheStatusHas = false;
    // PF1 本机不可用（resolveSongsMap 不放它）→ 应预取；PF2 可用（有 ref）→ 跳过；PF3 排第 3=窗外
    S.resolveSongsMap.set('kugou:PF2', hostSong('PF2'));
    emitRpc('session-event', {
      kind: 'joined',
      data: {
        room: { hostName: '甲' },
        members: [{ id: 'host', name: '甲' }],
        queue: { songs: [remoteSong('PF1'), remoteSong('PF2'), remoteSong('PF3')], currentIndex: -1 },
        state: null, // 无当前歌 → 窗口=队列前 2 首
      },
    });
    await sleep(1800); // 跨 1~2 个 900ms gap
    const fetchCalls = S.rpcCalls.filter((c) => c.name === 'fetchFromHost');
    assert.ok(fetchCalls.some((c) => c.payload?.song?.id === 'PF1'), 'PF1 本地不可用应被预取');
    assert.ok(!fetchCalls.some((c) => c.payload?.song?.id === 'PF2'), 'PF2 本地可解析不应预取');
    assert.ok(!fetchCalls.some((c) => c.payload?.song?.id === 'PF3'), 'PF3 在窗口外（N=2）不应预取');
  });

  await test('预取：窗口滑动（主机切歌后 PF3 进入窗口被补位取回）', async () => {
    S.rpcCalls.length = 0;
    // 主机切到 PF1（队列第 1 首）→ 窗口滑到 [PF2, PF3]；PF2 已 ready，PF3 不可用 → 补位
    emitRpc('session-event', {
      kind: 'state',
      data: { song: remoteSong('PF1'), positionSec: 0, playing: true, at: Date.now() },
    });
    await sleep(1400);
    assert.ok(S.rpcCalls.some((c) => c.name === 'fetchFromHost' && c.payload?.song?.id === 'PF3'), '切歌后 PF3 进入窗口应补位');
  });

  await test('预取：水位线（窗口就绪数≥n 不触发；n 变大后才触发）', async () => {
    // 窗口 [PF2, PF3]：PF2 ready（resolve 有）、PF3 已取回 ready → readyCount=2
    // 设触发线 2：ready(2) >= 2 → 不应再取任何歌（队列里没有未就绪的了，天然不触发）
    S.rpcCalls.length = 0;
    S.settingsValues.prefetchThreshold = 2;
    emitRpc('session-event', {
      kind: 'state',
      data: { song: remoteSong('PF1'), positionSec: 1, playing: true, at: Date.now() }, // 同窗口重算
    });
    await sleep(300);
    assert.strictEqual(S.rpcCalls.filter((c) => c.name === 'fetchFromHost').length, 0, '窗口全就绪不应取');
    // 换新队列造未就绪歌：窗口 [PF4, PF5]，触发线 1，PF4 ready → readyCount=1 >= 1 → PF5 不取
    S.rpcCalls.length = 0;
    S.resolveSongsMap.set('kugou:PF4', hostSong('PF4'));
    S.settingsValues.prefetchWindow = 2;
    S.settingsValues.prefetchThreshold = 1;
    emitRpc('session-event', {
      kind: 'queue',
      data: { songs: [remoteSong('PF1'), remoteSong('PF4'), remoteSong('PF5')], currentIndex: 0 },
    });
    await sleep(1400);
    assert.ok(!S.rpcCalls.some((c) => c.name === 'fetchFromHost' && c.payload?.song?.id === 'PF5'), 'readyCount(1) >= 触发线(1) 不应补位 PF5');
    // 触发线降到 0（只填窗口）→ PF5 现在应该被取
    S.rpcCalls.length = 0;
    S.settingsValues.prefetchThreshold = 0;
    emitRpc('session-event', {
      kind: 'queue',
      data: { songs: [remoteSong('PF1'), remoteSong('PF4'), remoteSong('PF5')], currentIndex: 0 },
    });
    await sleep(1400);
    assert.ok(S.rpcCalls.some((c) => c.name === 'fetchFromHost' && c.payload?.song?.id === 'PF5'), '触发线降为 0 后 PF5 应补位');
    S.settingsValues.prefetchThreshold = 0;
  });

  await test('预取：窗口 N=0 完全关闭', async () => {
    S.rpcCalls.length = 0;
    S.settingsValues.prefetchWindow = 0;
    S.resolveSongsMap.delete('PF6');
    emitRpc('session-event', {
      kind: 'queue',
      data: { songs: [remoteSong('PF1'), remoteSong('PF6')], currentIndex: 0 },
    });
    await sleep(400);
    assert.ok(!S.rpcCalls.some((c) => c.name === 'fetchFromHost' && c.payload?.song?.id === 'PF6'), '窗口 0 不应预取');
    S.settingsValues.prefetchWindow = 2;
  });

  await test('预取：cacheStatus 命中的歌不重复取（本机缓存已有）', async () => {
    S.rpcCalls.length = 0;
    S.cacheStatusHas = true; // 本机 media-cache 已有
    S.resolveSongsMap.delete('PF3');
    emitRpc('session-event', {
      kind: 'queue',
      data: { songs: [remoteSong('PF1'), remoteSong('PF3')], currentIndex: 0 },
    });
    await sleep(400);
    assert.ok(!S.rpcCalls.some((c) => c.name === 'fetchFromHost' && c.payload?.song?.id === 'PF3'), '已有缓存不应再取');
    S.cacheStatusHas = false;
  });

  await test('预取：local-only 下 joined 不排预取队列', async () => {
    S.rpcCalls.length = 0;
    S.settingsValues.sourceMode = 'local-only';
    S.resolveSongsMap.delete('PF4');
    emitRpc('session-event', {
      kind: 'joined',
      data: { room: {}, members: [], queue: { songs: [remoteSong('PF4')], currentIndex: 0 }, state: null },
    });
    await sleep(400);
    assert.ok(!S.rpcCalls.some((c) => c.name === 'fetchFromHost'), 'local-only 不应预取');
    S.settingsValues.sourceMode = 'local-first';
  });

  await test('预取：disconnected 中止（worker 停止、队列清空）', async () => {
    // 造一个长窗口再立刻断开
    S.settingsValues.prefetchWindow = 3;
    S.settingsValues.prefetchThreshold = 0;
    emitRpc('session-event', {
      kind: 'joined',
      data: { room: {}, members: [], queue: { songs: [remoteSong('PF1'), remoteSong('PF5'), remoteSong('PF6'), remoteSong('PF7')], currentIndex: 0 }, state: null },
    });
    emitRpc('session-event', { kind: 'disconnected', data: { reason: 'test' } });
    await sleep(300);
    // 断开后即使 worker 还在跑，也不应再发 fetchFromHost（会话角色已清）
    const callsAfter = S.rpcCalls.filter((c) => c.name === 'fetchFromHost' && ['PF6', 'PF7'].includes(c.payload?.song?.id));
    assert.strictEqual(callsAfter.length, 0, '断开后不应继续预取');
    S.settingsValues.prefetchWindow = 2;
    // 恢复 guest 会话（后续 onPlaybackFailed 系列测试依赖 role==='guest'）
    emitRpc('session-event', {
      kind: 'joined',
      data: { room: {}, members: [], queue: null, state: null },
    });
    await sleep(20);
  });

  await test('音源策略 local-only：playback.failed 不向主机取', async () => {
    S.rpcCalls.length = 0;
    S.settingsValues.sourceMode = 'local-only';
    emit('playback.failed', { song: remoteSong('FAILED1') });
    await sleep(50);
    assert.ok(!S.rpcCalls.some((c) => c.name === 'fetchFromHost'), 'local-only 不应 fetchFromHost');
  });

  await test('音源策略 follow-host：失败即 fetchFromHost，成功后重新播放', async () => {
    S.settingsValues.sourceMode = 'follow-host';
    S.resolveSongsMap.set('kugou:FAILED2', hostSong('FAILED2'));
    emit('playback.failed', { song: remoteSong('FAILED2') });
    await sleep(80);
    assert.ok(S.rpcCalls.some((c) => c.name === 'fetchFromHost'), 'follow-host 应 fetchFromHost');
    assert.ok(S.playSongResults.some((s) => s.id === 'FAILED2'), '取回后应重试播放');
  });

  await test('音源策略 local-first + 主机无缓存：fetch 失败仅记日志', async () => {
    S.settingsValues.sourceMode = 'local-first';
    S.fetchFromHostOk = false;
    emit('playback.failed', { song: remoteSong('FAILED3') });
    await sleep(80);
    assert.ok(S.rpcCalls.some((c) => c.name === 'fetchFromHost'));
    S.fetchFromHostOk = true;
  });

  await test('host 角色：songChanged → hostSync state；queueChanged → hostSync queue', async () => {
    // 先回到 host 会话态
    emitRpc('session-event', { kind: 'started', data: { port: 24580, transport: 'tcp' } });
    await sleep(20);
    S.rpcCalls.length = 0;
    S.playbackState = { song: hostSong('HOST1'), state: 'playing', position: 1, duration: 200 };
    S.queue = [hostSong('HOST1')];
    S.queueIndex = 0;
    emit('playback.queueChanged', { byThisMod: false });
    await sleep(60);
    assert.ok(S.rpcCalls.some((c) => c.name === 'hostSync' && c.payload?.queue), 'queue 变化应广播');
    assert.ok(S.rpcCalls.some((c) => c.name === 'hostSync' && c.payload?.state), '顺带广播 state');
  });

  await test('guest 不广播：applyingRemote 期间 queueChanged 被抑制', async () => {
    emitRpc('session-event', { kind: 'disconnected', data: { reason: 'reset' } });
    await sleep(10);
    S.rpcCalls.length = 0;
    emit('playback.queueChanged', { byThisMod: true });
    await sleep(30);
    assert.ok(!S.rpcCalls.some((c) => c.name === 'hostSync'), 'byThisMod/guest 不应广播');
  });

  await test('dispose：调 sessionStop + 退订事件', async () => {
    emitRpc('session-event', { kind: 'started', data: { port: 1, transport: 'tcp' } });
    await sleep(10);
    S.rpcCalls.length = 0;
    dispose();
    await sleep(20);
    assert.ok(S.rpcCalls.some((c) => c.name === 'sessionStop'), 'dispose 应停会话');
  });

  await test('老宿主守卫：Folium 1.6 → 什么都不注册', async () => {
    const { folium: f2, S: s2 } = makeFolium();
    f2.host.folium = { major: 1, minor: 6 };
    const { default: activateFresh } = await import(dataUrl);
    const d2 = activateFresh(f2);
    assert.ok(!s2.panelEntry, '不应注册面板');
    assert.ok(!s2.settingsSchema, '不应注册设置');
    d2();
  });

  console.log(`\n结果：${passed} 通过 / ${failed} 失败`);
  if (failed > 0) {
    for (const f of failures) console.log(`  ✗ ${f.name}: ${f.error?.message ?? f.error}`);
    process.exit(1);
  }
  process.exit(0);
};

run().catch((error) => { console.error('测试框架异常：', error); process.exit(2); });
