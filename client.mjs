/**
 * 一起听 (listen-together) client 入口
 *
 * 职责分工（main 侧见 main.cjs 头注释）：
 *  - 本文件读宿主 playback 状态、执行同步动作、音源策略判定
 *  - main 持有网络会话（Room），经 rpc 双向接线
 *
 * 同步模型（房主权威）：
 *  - host：本机 playback 变化 → 快照经 rpc(hostSync) → Room 广播
 *    · playback.songChanged / queueChanged → 立即同步
 *    · every(1000) tick → 进度状态广播（1s 粒度）
 *  - guest：收到 Room 推送（rpc session-event）
 *    · state：对齐歌曲（不同→resolveSongs 换 ref DTO→playSong）+ 对齐暂停/进度
 *    · queue：对齐歌单（replaceQueueSafe，队列来自主机的 DTO 快照经 omni.resolveSongs 换 ref）
 *    · 音源：播放失败（playback.failed）或本机无缓存时按策略 fetchFromHost
 *
 * 音源三级策略：
 *  - local-first（默认）：先用本地音源；本地无法解析且主机有缓存 → 向主机取
 *  - local-only：只用本地音源，不向主机要
 *  - follow-host：跳过本地解析，直接向主机要缓存
 */

const MINOR_REQUIRED = 7; // Folium 1.7+（playerPanelTab / rpc / queue API 起步版本）
const T = (zh, en) => ({ 'zh-CN': zh, en });

/* ---------------------------------------------------------------- 状态容器 */

const DEFAULT_SOURCE_MODE = 'local-first'; // local-first | local-only | follow-host

const state = {
  session: null,        // {role, transport, port, hostAddr, members[], active}
  sourceMode: DEFAULT_SOURCE_MODE,
  // 跟随控制
  applyingRemote: false,   // 正在执行远端指令（抑制本机事件回环）
  lastRemoteState: null,   // 最近一次远端 state
  lastRemoteQueue: null,   // 最近一次远端 queue
  lastAppliedStateKey: '', // 防重复应用
  // host 端
  lastHostQueueKey: '',
  lastHostStateAt: 0,
  // guest 音源
  pendingFetch: new Map(), // key -> Promise（防重复取同一首）
  failedKeys: new Map(),   // 本地解析失败记录 key->ts（15分钟内不再试本地）
  prefetch: {
    queue: [],             // 待预取的快照 DTO（主机歌单顺序）
    queued: new Set(),     // 已在队列/已取过的 key（本次会话内不重复排）
    running: false,
    aborted: false,        // 会话结束置 true，worker 见之即停
    fetched: 0,
    skipped: 0,
  },
  // UI
  listeners: new Set(),
  activity: [],           // 环形日志
};

const ACTIVITY_CAP = 30;
const FAILED_TTL_MS = 15 * 60 * 1000;
const SEEK_TOLERANCE_SEC = 2.5;  // 进度偏差小于该值不 seek
const STATE_BROADCAST_MS = 1000; // host 状态广播周期
const QUEUE_SYNC_MIN_GAP_MS = 1200; // replaceQueue 限流保护

let folium = null;
let log = console;
let disposed = false;
let currentLang = 'zh-CN';
const unsubscribers = [];
let settingsSection = null;

const tr = (zh, en) => (currentLang === 'en' ? en : zh);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const clamp = (n, min, max) => Math.min(max, Math.max(min, n));

/* ---------------------------------------------------------------- 设置 */

const registerSettings = () => {
  settingsSection = folium.registries.settingsSections.register({
    id: 'listen-together',
    label: T('一起听', 'Listen together'),
    description: T('局域网/远程一起听：同步歌单与播放进度。音源策略决定成员拿不到本地音源时怎么办。', 'Listen together over LAN/remote: synced queue and playback. Source policy decides fallback when local source fails.'),
    settings: [
      {
        key: 'sourceMode',
        type: 'select',
        label: T('音源策略', 'Audio source policy'),
        description: T('本地优先=先用本机音源，拿不到再向主机取缓存；仅本地=不向主机取；跟随主机=直接用主机的缓存。', 'Local first: try local then ask host; local only: never ask host; follow host: always use host cache.'),
        defaultValue: DEFAULT_SOURCE_MODE,
        options: [
          { value: 'local-first', label: T('本地优先（默认）', 'Local first (default)') },
          { value: 'local-only', label: T('仅本地', 'Local only') },
          { value: 'follow-host', label: T('跟随主机', 'Follow host') },
        ],
      },
      {
        key: 'defaultPort',
        type: 'number',
        label: T('默认开房端口', 'Default host port'),
        description: T('开房间时的默认端口（1024-65535，留空则随机分配）。', 'Default port when hosting (1024-65535; blank = random).'),
        defaultValue: 24580,
        min: 1024,
        max: 65535,
        step: 1,
      },
      {
        key: 'defaultTransport',
        type: 'select',
        label: T('默认传输方式', 'Default transport'),
        defaultValue: 'tcp',
        options: [
          { value: 'tcp', label: 'TCP' },
          { value: 'udp', label: 'UDP' },
        ],
      },
    ],
  });
};

const readSettings = () => {
  try {
    const values = settingsSection?.settings?.get() ?? {};
    const mode = String(values.sourceMode ?? DEFAULT_SOURCE_MODE);
    return {
      sourceMode: ['local-first', 'local-only', 'follow-host'].includes(mode) ? mode : DEFAULT_SOURCE_MODE,
      defaultPort: clamp(Math.floor(Number(values.defaultPort ?? 24580)) || 24580, 1024, 65535),
      defaultTransport: values.defaultTransport === 'udp' ? 'udp' : 'tcp',
    };
  } catch {
    return { sourceMode: DEFAULT_SOURCE_MODE, defaultPort: 24580, defaultTransport: 'tcp' };
  }
};

/* ---------------------------------------------------------------- 工具 */

const keyOf = (song) => `${String(song?.source ?? '')}\u0000${String(song?.id ?? '')}`;
const titleKeyOf = (song) => `${String(song?.artist ?? '')}\u0000${String(song?.title ?? '')}`;

const songSnapshot = (song) => ({
  id: String(song?.id ?? ''),
  source: String(song?.source ?? ''),
  title: String(song?.title ?? '').slice(0, 200),
  artist: String(song?.artist ?? '').slice(0, 200),
  album: String(song?.album ?? '').slice(0, 200),
});

const notifyListeners = () => {
  for (const listener of [...state.listeners]) {
    try { listener(); } catch { /* 面板已移除 */ }
  }
};

const pushActivity = (text) => {
  state.activity.push({ text: String(text).slice(0, 200), at: Date.now() });
  while (state.activity.length > ACTIVITY_CAP) state.activity.shift();
  notifyListeners();
};

const toast = (message, kind) => {
  try { folium.ui.toast?.(message, kind || 'info'); } catch { /* 老宿主没有 */ }
};

/* ---------------------------------------------------------------- rpc 接线 */

const rpcCall = async (name, payload) => {
  try { return await folium.rpc.call(name, payload); } catch (error) {
    log.warn?.(`rpc ${name} 失败`, error);
    return { ok: false, error: String(error?.message ?? error).slice(0, 120) };
  }
};

const wireRpc = () => {
  try {
    folium.rpc.on('session-event', (payload) => {
      const kind = String(payload?.kind ?? '');
      const data = payload?.data;
      onSessionEvent(kind, data);
    });
  } catch (error) { log.warn?.('session-event 通道注册失败', error); }
};

const onSessionEvent = (kind, data) => {
  switch (kind) {
    case 'activity': pushActivity(String(data?.text ?? '')); break;
    case 'started': {
      state.session = { ...(state.session || {}), active: true, role: 'host', port: data?.port, transport: data?.transport };
      pushActivity(tr(`房间已开启（${state.session.transport?.toUpperCase()} 端口 ${state.session.port}）`, `Room open (${state.session.transport?.toUpperCase()} :${state.session.port})`));
      notifyListeners();
      break;
    }
    case 'joined': {
      state.session = { ...(state.session || {}), active: true, role: 'guest' };
      if (Array.isArray(data?.members)) state.session.members = data.members;
      if (data?.queue) applyRemoteQueue(data.queue);
      if (data?.state) applyRemoteState(data.state);
      // 加入即开始预取：把主机歌单里本地拿不到的歌提前缓存
      resetPrefetch();
      if (Array.isArray(data?.queue?.songs)) schedulePrefetch(data.queue.songs);
      notifyListeners();
      break;
    }
    case 'members': {
      if (state.session) {
        state.session.members = Array.isArray(data?.members) ? data.members : [];
        notifyListeners();
      }
      break;
    }
    case 'state': applyRemoteState(data); break;
    case 'queue': {
      applyRemoteQueue(data);
      // 主机歌单更新 → 增量补预取（queued 集合去重，只排新歌）
      if (Array.isArray(data?.songs)) schedulePrefetch(data.songs);
      break;
    }
    case 'disconnected': {
      state.session = null;
      abortPrefetch();
      pushActivity(tr('会话已断开', 'Session lost'));
      toast(tr('一起听：会话已断开', 'Listen together: session lost'), 'error');
      notifyListeners();
      break;
    }
    case 'closed': {
      state.session = null;
      abortPrefetch();
      notifyListeners();
      break;
    }
    case 'error': pushActivity(String(data?.message ?? '网络错误')); break;
    default: break;
  }
};

/* ---------------------------------------------------------------- 歌曲解析（快照 DTO → 宿主 ref DTO） */

/**
 * 主机 DTO 快照 → 本机带 ref 的宿主 DTO。
 * 策略：source+id 直查 → 认不出退 artist+title 搜索匹配。
 */
const resolveRemoteSong = async (snapshot) => {
  if (!snapshot) return null;
  const wantTitle = String(snapshot.title ?? '');
  const wantArtist = String(snapshot.artist ?? '');
  // 直查
  if (snapshot.source && snapshot.id) {
    try {
      const answers = await folium.omni.resolveSongs([{ source: snapshot.source, id: snapshot.id }]);
      const hit = (answers ?? []).find((a) => a?.status === 'found' && a.song);
      if (hit?.song?.ref) return hit.song;
    } catch { /* 落搜索匹配 */ }
  }
  // artist+title 搜索匹配
  if (wantTitle) {
    try {
      const results = await folium.omni.searchSongs({ keyword: `${wantArtist} ${wantTitle}`.trim(), limit: 8 });
      const best = pickBestMatch(results, wantTitle, wantArtist);
      if (best?.ref) return best;
    } catch { /* 匹配不到就算了 */ }
  }
  return null;
};

const pickBestMatch = (results, wantTitle, wantArtist) => {
  const norm = (s) => String(s ?? '').toLowerCase().replace(/\s+/g, '');
  const nt = norm(wantTitle);
  const na = norm(wantArtist);
  let best = null;
  let bestScore = 0;
  for (const item of results ?? []) {
    if (!item?.ref) continue;
    const it = norm(item.title);
    const ia = norm(item.artist);
    let score = 0;
    if (it === nt) score += 60;
    else if (it.includes(nt) || nt.includes(it)) score += 36;
    if (!na || ia === na) score += 40;
    else if (ia.includes(na) || na.includes(ia)) score += 24;
    if (score > bestScore) { bestScore = score; best = item; }
  }
  return bestScore >= 60 ? best : null; // 至少歌名要能对上
};

/* ---------------------------------------------------------------- guest: 远端状态应用 */

const applyRemoteState = async (remote) => {
  if (!remote || state.session?.role !== 'guest' || disposed) return;
  const playback = folium.playback;
  let current;
  try { current = playback.getState(); } catch { return; }
  const remoteSong = remote.song;
  const remoteKey = remoteSong ? (keyOf(remoteSong) || titleKeyOf(remoteSong)) : '';
  const stateKey = `${remoteKey}|${remote.playing ? 'p' : 's'}|${Math.round(Number(remote.positionSec) || 0)}`;
  if (stateKey === state.lastAppliedStateKey) return;
  state.lastAppliedStateKey = stateKey;
  state.lastRemoteState = remote;

  state.applyingRemote = true;
  try {
    // 1) 歌曲对齐
    const currentKey = current?.song ? (keyOf(current.song) || titleKeyOf(current.song)) : '';
    if (remoteKey && remoteKey !== currentKey) {
      const refDto = await resolveRemoteSong(remoteSong);
      if (!refDto) {
        pushActivity(tr(`主机在放「${remoteSong.title || '未知'}」，本机找不到对应歌曲`, `Host is playing "${remoteSong.title || '?'}" but it cannot be found here`));
        return;
      }
      try { await playback.playSong(refDto); } catch (error) {
        log.warn?.('跟随播放失败', error);
      }
      await sleep(150); // 等播放器切歌
      try { current = playback.getState(); } catch { /* 保持旧值 */ }
    }
    // 2) 播放/暂停对齐（宿主有 pause/play/toggle）
    const playingNow = current?.state === 'playing';
    if (Boolean(remote.playing) !== Boolean(playingNow)) {
      try {
        if (typeof playback.pause === 'function' && typeof playback.play === 'function') {
          if (remote.playing) await playback.play();
          else await playback.pause();
        }
      } catch { /* 尽力而为 */ }
    }
    // 3) 进度对齐（偏差超过容差才 seek，避免每秒跳动）
    const position = Number(remote.positionSec);
    if (Number.isFinite(position) && position >= 0 && typeof playback.seek === 'function') {
      try {
        const nowPosition = Number(current?.position ?? NaN);
        if (Number.isFinite(nowPosition) && Math.abs(nowPosition - position) > SEEK_TOLERANCE_SEC) {
          await playback.seek(position);
        }
      } catch { /* seek 不可用就忽略 */ }
    }
  } finally {
    state.applyingRemote = false;
  }
};

/* ---------------------------------------------------------------- guest: 远端歌单应用 */

const applyRemoteQueue = async (remote) => {
  if (!remote || state.session?.role !== 'guest' || disposed) return;
  const songs = Array.isArray(remote.songs) ? remote.songs : [];
  const signature = `${songs.map((s) => `${keyOf(s)}|${titleKeyOf(s)}`).join(';')}|${remote.currentIndex}`;
  if (signature === state.lastHostQueueKey) return;
  state.lastHostQueueKey = signature;
  state.lastRemoteQueue = remote;

  // 快照 DTO → ref DTO（先批量 resolveSongs，认不出的退搜索）
  const refSongs = [];
  for (const snapshot of songs) {
    const dto = await resolveRemoteSong(snapshot);
    if (dto) refSongs.push(dto);
  }
  if (refSongs.length === 0) {
    pushActivity(tr('主机的歌单在本机一首都解析不出来', 'None of the host queue songs resolved locally'));
    return;
  }
  await replaceQueueSafe(refSongs);
};

/* replaceQueue 限流/expectedVersion 处理（照 ai-music 的 replaceQueueSafe 语义） */
let lastReplaceAt = 0;
const replaceQueueSafe = async (songs) => {
  const gap = Date.now() - lastReplaceAt;
  if (gap < QUEUE_SYNC_MIN_GAP_MS) await sleep(QUEUE_SYNC_MIN_GAP_MS - gap);
  for (let attempt = 0; attempt < 2; attempt += 1) {
    let result;
    try {
      result = await folium.playback.replaceQueue(songs);
    } catch (error) {
      return { status: 'refused', reason: String(error?.message ?? error).slice(0, 80) };
    }
    lastReplaceAt = Date.now();
    if (result?.status === 'replaced') return result;
    if (result?.reason === 'rate-limited') {
      await sleep(Math.max(1100, Number(result?.retryAfterMs) || 1100));
      continue;
    }
    return result || { status: 'refused', reason: 'unknown' };
  }
  return { status: 'refused', reason: 'retries-exhausted' };
};

/* ---------------------------------------------------------------- 音源策略（guest） */

const isFailedRecently = (key) => {
  const at = state.failedKeys.get(key);
  if (!at) return false;
  if (Date.now() - at > FAILED_TTL_MS) { state.failedKeys.delete(key); return false; }
  return true;
};

/**
 * 判定一首歌是否需要向主机取缓存。
 * 返回 {needHost:boolean, reason:string}
 */
const shouldFetchFromHost = async (song) => {
  const mode = readSettings().sourceMode;
  if (state.session?.role !== 'guest') return { needHost: false, reason: 'not-guest' };
  if (mode === 'local-only') return { needHost: false, reason: 'local-only' };
  if (mode === 'follow-host') return { needHost: true, reason: 'follow-host' };
  // local-first：本地拿不到才要
  const key = keyOf(song);
  if (isFailedRecently(key)) return { needHost: true, reason: 'local-failed-recently' };
  try {
    const status = await rpcCall('cacheStatus', { source: String(song.source ?? ''), songId: String(song.id ?? '') });
    if (status?.ok && status.has) return { needHost: false, reason: 'local-cached' };
  } catch { /* 查不了缓存就继续用本地 */ }
  return { needHost: false, reason: 'assume-local-ok' };
};

/** 向主机取一首歌的缓存（去重 + 写缓存） */
const fetchFromHost = async (song) => {
  const key = keyOf(song);
  if (state.pendingFetch.has(key)) return state.pendingFetch.get(key);
  const promise = (async () => {
    pushActivity(tr(`向主机请求「${song.title ?? song.id}」的音频…`, `Requesting "${song.title ?? song.id}" from host…`));
    const result = await rpcCall('fetchFromHost', { song: songSnapshot(song) });
    if (!result?.ok) {
      pushActivity(tr(`主机取音频失败：${result?.error ?? '未知'}`, `Fetch from host failed: ${result?.error ?? 'unknown'}`));
      return false;
    }
    pushActivity(tr(`已取回「${song.title ?? song.id}」（${((result.size || 0) / 1024).toFixed(0)} KB），按缓存规则落盘`, `Fetched "${song.title ?? song.id}" (${((result.size || 0) / 1024).toFixed(0)} KB) into cache`));
    return true;
  })();
  state.pendingFetch.set(key, promise);
  try {
    const ok = await promise;
    return ok;
  } finally {
    state.pendingFetch.delete(key);
  }
};

/* ---------------------------------------------------------------- 预取：提前缓存主机歌单（本地音源不可用的歌） */

const PREFETCH_GAP_MS = 900;      // 逐首间隔（低优先级，避免抢播放带宽）
const PREFETCH_RESOLVE_GAP_MS = 350; // omni 直查间隔（限频保护）

/**
 * 本地音源可用性判定（预取与播放失败共用）。
 * 返回 {ok:boolean, how:'cache'|'resolved'|'unresolved'}
 *  - cache：本机 media-cache 已有（宿主会直接命中，无需主机数据）
 *  - resolved：omni.resolveSongs 直查能出带 ref 的 DTO（本地音源收录，届时能自己解析）
 *  - unresolved：两者皆无 → 本地拿不到，值得向主机预取
 */
const checkLocalAvailability = async (snapshot) => {
  const source = String(snapshot?.source ?? '');
  const songId = String(snapshot?.id ?? '');
  if (!songId) return { ok: true, how: 'cache' }; // 没身份信息的不过问（按可解析处理）
  try {
    const status = await rpcCall('cacheStatus', { source, songId });
    if (status?.ok && status.has) return { ok: true, how: 'cache' };
  } catch { /* 查不了就继续试 resolve */ }
  if (source && /^[A-Za-z0-9_-]{1,128}$/.test(songId)) {
    try {
      const answers = await folium.omni.resolveSongs([{ source, id: songId }]);
      const hit = (answers ?? []).find((a) => a?.status === 'found' && a.song?.ref);
      if (hit) return { ok: true, how: 'resolved' };
    } catch { /* 解析失败按不可用处理 */ }
  }
  return { ok: false, how: 'unresolved' };
};

/** 把主机歌单排进预取队列（去重；local-only 不排） */
const schedulePrefetch = (songs) => {
  if (state.session?.role !== 'guest' || disposed) return;
  if (readSettings().sourceMode === 'local-only') return;
  const pf = state.prefetch;
  let added = 0;
  for (const snapshot of songs) {
    const key = keyOf(snapshot) || titleKeyOf(snapshot);
    if (!key || pf.queued.has(key)) continue;
    pf.queued.add(key);
    pf.queue.push(snapshot);
    added += 1;
  }
  if (added > 0) {
    pushActivity(tr(`预取队列 +${added}（提前缓存主机歌单里本地拿不到的歌）`, `Prefetch +${added} (caching host queue songs not available locally)`));
    void runPrefetchWorker();
  }
};

/** 预取 worker：串行逐首（可用性检查 → 需要才取），会话结束即停。
 *  pf 动态取 state.prefetch（resetPrefetch 原地清空，引用恒定）。 */
const runPrefetchWorker = async () => {
  if (state.prefetch.running) return;
  state.prefetch.running = true;
  let lastNotify = 0;
  try {
    for (;;) {
      const pf = state.prefetch;
      if (pf.queue.length <= 0 || pf.aborted || disposed || state.session?.role !== 'guest') break;
      const snapshot = pf.queue.shift();
      if (!snapshot) break;
      try {
        const availability = await checkLocalAvailability(snapshot);
        if (availability.ok) {
          pf.skipped += 1;
        } else if (readSettings().sourceMode !== 'local-only') {
          const ok = await fetchFromHost(snapshot);
          if (ok) pf.fetched += 1;
        }
      } catch { /* 单首失败不影响队列 */ }
      // 节流刷新面板（预取进度）
      if (Date.now() - lastNotify > 1500) {
        lastNotify = Date.now();
        notifyListeners();
      }
      await sleep(PREFETCH_GAP_MS);
    }
  } finally {
    state.prefetch.running = false;
    notifyListeners();
    // 退出瞬间若又排了新歌（增量补充），拉起新一轮 worker
    const pf = state.prefetch;
    if (!pf.aborted && !disposed && pf.queue.length > 0 && state.session?.role === 'guest') {
      setTimeout(() => { void runPrefetchWorker(); }, 0);
    }
  }
};

/** 会话结束：中止预取（清队列；queued 保留——本会话不重复排已处理过的） */
const abortPrefetch = () => {
  const pf = state.prefetch;
  pf.aborted = true;
  pf.queue.length = 0;
};

/** 新会话开始：重置预取状态（原地清空——worker 闭包动态读 state.prefetch，不换对象引用） */
const resetPrefetch = () => {
  const pf = state.prefetch;
  pf.queue.length = 0;
  pf.queued.clear();
  pf.aborted = false;
  pf.fetched = 0;
  pf.skipped = 0;
};

/* ---------------------------------------------------------------- 播放事件订阅 */

const onSongChanged = () => {
  if (state.applyingRemote) return;
  if (state.session?.role === 'host') scheduleHostSync('state');
};

const onQueueChanged = (change) => {
  if (state.applyingRemote) return;
  if (change?.byThisMod) return; // 自己 applyRemoteQueue 触发的
  if (state.session?.role === 'host') scheduleHostSync('queue');
};

const onPlaybackFailed = async (payload) => {
  if (state.session?.role !== 'guest') return;
  const song = payload?.song ?? payload?.songSnapshot ?? null;
  if (!song) return;
  const key = keyOf(song) || titleKeyOf(song);
  state.failedKeys.set(key, Date.now()); // 标记本地失败
  if (readSettings().sourceMode === 'local-only') return;
  pushActivity(tr(`「${song.title ?? ''}」本地播放失败，尝试向主机取缓存`, `"${song.title ?? ''}" failed locally; asking host for cache`));
  const ok = await fetchFromHost(song);
  if (ok && state.session?.role === 'guest') {
    // 取回后重试解析播放
    const dto = await resolveRemoteSong(song);
    if (dto) { try { await folium.playback.playSong(dto); } catch { /* 再失败就交给用户 */ } }
  }
};

/* ---------------------------------------------------------------- host: 同步广播 */

const scheduleHostSync = (what) => {
  // 立即执行（轻量操作，不需防抖；state 广播 1s 节流在 tick 里）
  void (async () => {
    if (state.session?.role !== 'host' || disposed) return;
    try {
      if (what === 'queue') {
        const head = readQueueHead();
        if (!head) return;
        const signature = head.songs.map((s) => `${keyOf(s)}|${titleKeyOf(s)}`).join(';') + `|${head.currentIndex}`;
        if (signature === state.lastHostQueueKey) return;
        state.lastHostQueueKey = signature;
        await rpcCall('hostSync', {
          queue: { songs: head.songs.map(songSnapshot), currentIndex: head.currentIndex },
        });
      }
      // state 也在 queue 变化时顺带推（切歌了）
      if (what === 'state' || what === 'queue') {
        const st = playbackSnapshot();
        if (st) await rpcCall('hostSync', { state: st });
        state.lastHostStateAt = Date.now();
      }
    } catch (error) { log.warn?.('host 同步失败', error); }
  })();
};

const playbackSnapshot = () => {
  try {
    const st = folium.playback.getState();
    if (!st?.song) return null;
    /* 宿主 getState 实测字段：{song, state:'playing'|'paused'|'stopped', position, duration} */
    return {
      song: songSnapshot(st.song),
      positionSec: Number(st.position ?? 0),
      durationSec: Number(st.duration ?? 0),
      playing: st.state === 'playing',
      at: Date.now(),
    };
  } catch {
    return null;
  }
};

const readQueueHead = () => {
  try {
    const head = folium.playback.getQueue({ offset: 0, limit: 500 });
    if (!head || head.kind !== 'queue') return null;
    return {
      songs: (head.items ?? []).map((item) => item?.song).filter(Boolean),
      currentIndex: Number.isFinite(head.currentIndex) ? head.currentIndex : -1,
    };
  } catch {
    return null;
  }
};

/* ---------------------------------------------------------------- 会话控制（面板按钮） */

const startHosting = async (portInput, transport) => {
  const cfg = readSettings();
  const port = clamp(Math.floor(Number(portInput) || cfg.defaultPort), 1024, 65535);
  const t = transport === 'udp' ? 'udp' : 'tcp';
  const result = await rpcCall('hostStart', { port, transport: t });
  if (!result?.ok) {
    toast(tr(`开房间失败：${result?.error ?? '未知'}`, `Host failed: ${result?.error ?? 'unknown'}`), 'error');
    return false;
  }
  state.session = { role: 'host', transport: result.transport, port: result.port, members: [], active: true };
  pushActivity(tr(`房间已开启（${t.toUpperCase()} 端口 ${result.port}）——把地址告诉朋友吧`, `Room open (${t.toUpperCase()} :${result.port}) — share it`));
  // 开房即推一次当前状态+歌单
  scheduleHostSync('queue');
  scheduleHostSync('state');
  notifyListeners();
  return true;
};

const joinSession = async (hostAddr, portInput, transport) => {
  const addr = String(hostAddr ?? '').trim();
  const port = Math.floor(Number(portInput) || 0);
  if (!addr) { toast(tr('请填写服务器地址', 'Enter the host address'), 'error'); return false; }
  if (!port || port < 1 || port > 65535) { toast(tr('请填写正确的端口', 'Enter a valid port'), 'error'); return false; }
  const t = transport === 'udp' ? 'udp' : 'tcp';
  const result = await rpcCall('joinStart', { host: addr, port, transport: t });
  if (!result?.ok) {
    toast(tr(`加入失败：${result?.error ?? '未知'}`, `Join failed: ${result?.error ?? 'unknown'}`), 'error');
    return false;
  }
  state.session = { role: 'guest', transport: result.transport, hostAddr: addr, port, members: [], active: true };
  notifyListeners();
  return true;
};

const stopSession = async () => {
  await rpcCall('sessionStop');
  state.session = null;
  abortPrefetch();
  state.lastAppliedStateKey = '';
  state.lastHostQueueKey = '';
  state.lastRemoteQueue = null;
  state.lastRemoteState = null;
  pushActivity(tr('已退出会话', 'Session closed'));
  notifyListeners();
};

/* ---------------------------------------------------------------- 面板 UI */

const css = {
  root: 'display:flex;flex-direction:column;gap:12px;padding:14px;font-family:var(--folium-font,inherit);color:var(--folium-primary,#fafafa);font-size:13px;line-height:1.55;',
  title: 'font-weight:600;font-size:14px;display:flex;align-items:center;gap:8px;',
  dim: 'opacity:0.62;font-size:12px;',
  chip: 'font-size:11px;padding:2px 10px;border-radius:999px;border:1px solid var(--folium-secondary,#a1a1aa);opacity:0.9;white-space:nowrap;',
  chipOn: 'font-size:11px;padding:2px 10px;border-radius:999px;border:1px solid var(--folium-accent,#8b5cf6);color:var(--folium-accent,#8b5cf6);white-space:nowrap;',
  card: 'border:1px solid var(--folium-secondary,#a1a1aa);border-radius:12px;padding:10px 12px;display:flex;flex-direction:column;gap:8px;',
  label: 'font-size:12px;opacity:0.8;',
  row: 'display:flex;gap:8px;align-items:center;flex-wrap:wrap;',
  input: 'flex:1;min-width:80px;box-sizing:border-box;background:transparent;border:1px solid var(--folium-secondary,#a1a1aa);border-radius:8px;padding:5px 9px;color:inherit;font-size:12px;font-family:inherit;',
  btn: 'all:unset;cursor:pointer;padding:6px 14px;border-radius:999px;font-size:12px;border:1px solid var(--folium-accent,#8b5cf6);color:var(--folium-primary,#fafafa);text-align:center;',
  btnGhost: 'all:unset;cursor:pointer;padding:5px 12px;border-radius:999px;font-size:12px;border:1px solid var(--folium-secondary,#a1a1aa);color:var(--folium-primary,#fafafa);opacity:0.85;',
  btnDanger: 'all:unset;cursor:pointer;padding:6px 14px;border-radius:999px;font-size:12px;border:1px solid #ef4444;color:#ef4444;',
  members: 'display:flex;flex-wrap:wrap;gap:6px;',
  memberChip: 'font-size:11px;padding:2px 9px;border-radius:999px;background:rgba(139,92,246,0.16);border:1px solid rgba(139,92,246,0.4);white-space:nowrap;',
  logBox: 'max-height:110px;overflow-y:auto;font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;font-size:11px;line-height:1.5;opacity:0.75;display:flex;flex-direction:column;gap:2px;',
  logLine: 'white-space:pre-wrap;word-break:break-all;',
  sectionHint: 'font-size:11px;opacity:0.55;',
};

const hover = (element) => {
  element.addEventListener('mouseenter', () => { element.style.opacity = '1'; });
  element.addEventListener('mouseleave', () => { element.style.opacity = '0.8'; });
  return element;
};

const mountPanel = (container, ctx) => {
  if (ctx?.locale) currentLang = String(ctx.locale);
  const root = document.createElement('div');
  root.style.cssText = css.root;
  container.appendChild(root);

  // 标题图标（lucide users；取不到不影响功能）
  let iconEl = null; // 不能叫 icon——遮蔽辅助函数（历史教训）
  if (typeof folium?.ui?.icon === 'function') {
    folium.ui.icon('users', { size: 15 }).then((el) => {
      if (!el) return;
      iconEl = el;
      const titleEl = root.querySelector('[data-lt-title]');
      if (titleEl) { titleEl.replaceChildren(el, document.createTextNode(titleEl.dataset.ltText || '')); }
    }).catch(() => { /* 图标取不到不影响功能 */ });
  }

  // keyframes 挂 container（paint 全量重绘会清掉 root 内节点）
  const style = document.createElement('style');
  style.textContent = '@keyframes lt-spin{from{transform:rotate(0deg)}to{transform:rotate(360deg)}}';
  container.appendChild(style);

  // 面板局部输入状态（paint 之间保留）
  const inputs = { hostPort: String(readSettings().defaultPort), joinAddr: '', joinPort: '', transport: readSettings().defaultTransport };
  let logBoxEl = null;

  const paint = () => {
    root.replaceChildren();
    const cfg = readSettings();
    const s = state.session;
    const role = s?.active ? s.role : null;

    /* ── 标题行 ── */
    const head = document.createElement('div');
    head.style.cssText = 'display:flex;align-items:center;justify-content:space-between;gap:10px;';
    const title = document.createElement('div');
    title.style.cssText = css.title;
    title.dataset.ltText = tr('一起听', 'Listen together');
    title.setAttribute('data-lt-title', '');
    title.textContent = title.dataset.ltText;
    head.appendChild(title);
    const statusChip = document.createElement('span');
    if (role === 'host') {
      statusChip.style.cssText = css.chipOn;
      statusChip.textContent = tr(`主机 ${s.transport?.toUpperCase()} :${s.port}`, `HOST ${s.transport?.toUpperCase()} :${s.port}`);
    } else if (role === 'guest') {
      statusChip.style.cssText = css.chipOn;
      statusChip.textContent = tr(`成员 → ${s.hostAddr}:${s.port}`, `GUEST → ${s.hostAddr}:${s.port}`);
    } else {
      statusChip.style.cssText = css.chip;
      statusChip.textContent = tr('未开启', 'Idle');
    }
    head.appendChild(statusChip);
    root.appendChild(head);

    /* ── 成员列表 ── */
    if (role) {
      const memberRow = document.createElement('div');
      memberRow.style.cssText = css.members;
      const names = (s.members?.length ? s.members : [{ id: 'self', name: tr('我', 'me') }]);
      for (const m of names) {
        const chipEl = document.createElement('span');
        chipEl.style.cssText = css.memberChip;
        chipEl.textContent = m.name || m.id;
        memberRow.appendChild(chipEl);
      }
      root.appendChild(memberRow);
    }

    if (!role) {
      /* ── 开房卡片 ── */
      const hostCard = document.createElement('div');
      hostCard.style.cssText = css.card;
      const hostLabel = document.createElement('div');
      hostLabel.style.cssText = css.label;
      hostLabel.textContent = tr('公开端口到局域网（成为主机）', 'Expose port to LAN (become host)');
      hostCard.appendChild(hostLabel);
      const hostRow = document.createElement('div');
      hostRow.style.cssText = css.row;
      const portInput = document.createElement('input');
      portInput.type = 'number';
      portInput.min = '1024'; portInput.max = '65535';
      portInput.placeholder = tr('端口（默认 24580）', 'port (default 24580)');
      portInput.value = inputs.hostPort;
      portInput.style.cssText = css.input;
      portInput.addEventListener('input', () => { inputs.hostPort = portInput.value; });
      hostRow.appendChild(portInput);
      const tcpChip = transportChip('tcp');
      const udpChip = transportChip('udp');
      hostRow.appendChild(tcpChip);
      hostRow.appendChild(udpChip);
      hostCard.appendChild(hostRow);
      const hostBtn = hover(btn(tr('开启房间', 'Open room'), css.btn, async () => {
        hostBtn.disabled = true;
        hostBtn.textContent = tr('开启中…', 'Opening…');
        await startHosting(inputs.hostPort, inputs.transport);
      }));
      hostCard.appendChild(hostBtn);
      root.appendChild(hostCard);

      /* ── 加入卡片 ── */
      const joinCard = document.createElement('div');
      joinCard.style.cssText = css.card;
      const joinLabel = document.createElement('div');
      joinLabel.style.cssText = css.label;
      joinLabel.textContent = tr('加入远程主机', 'Join a remote host');
      joinCard.appendChild(joinLabel);
      const addrInput = document.createElement('input');
      addrInput.type = 'text';
      addrInput.placeholder = tr('主机地址（IP 或域名）', 'host address (IP or domain)');
      addrInput.value = inputs.joinAddr;
      addrInput.style.cssText = css.input;
      addrInput.addEventListener('input', () => { inputs.joinAddr = addrInput.value; });
      joinCard.appendChild(addrInput);
      const joinRow = document.createElement('div');
      joinRow.style.cssText = css.row;
      const joinPortInput = document.createElement('input');
      joinPortInput.type = 'number';
      joinPortInput.min = '1'; joinPortInput.max = '65535';
      joinPortInput.placeholder = tr('端口', 'port');
      joinPortInput.value = inputs.joinPort;
      joinPortInput.style.cssText = css.input;
      joinPortInput.addEventListener('input', () => { inputs.joinPort = joinPortInput.value; });
      joinRow.appendChild(joinPortInput);
      joinRow.appendChild(transportChip('tcp'));
      joinRow.appendChild(transportChip('udp'));
      joinCard.appendChild(joinRow);
      const joinBtn = hover(btn(tr('加入', 'Join'), css.btn, async () => {
        joinBtn.disabled = true;
        joinBtn.textContent = tr('加入中…', 'Joining…');
        await joinSession(inputs.joinAddr, inputs.joinPort, inputs.transport);
      }));
      joinCard.appendChild(joinBtn);
      root.appendChild(joinCard);
    } else {
      /* ── 会话中卡片：信息 + 退出 ── */
      const sessionCard = document.createElement('div');
      sessionCard.style.cssText = css.card;
      const info = document.createElement('div');
      info.style.cssText = css.dim;
      if (role === 'host') {
        info.textContent = tr(`正在共享播放：成员 ${s.members?.length ?? 0} 人。你在本机的播放/歌单操作会同步给大家。`, `Sharing playback: ${s.members?.length ?? 0} member(s). Your local playback and queue sync to everyone.`);
      } else {
        const pf = state.prefetch;
        const pending = pf.queue.length;
        info.textContent = pending > 0
          ? tr(`正在跟随主机播放；预缓存中：还剩 ${pending} 首（已取 ${pf.fetched}，本地可用跳过 ${pf.skipped}）。`, `Following host; prefetching: ${pending} left (fetched ${pf.fetched}, skipped ${pf.skipped} locally available).`)
          : tr('正在跟随主机播放。主机切换歌曲/歌单时本机自动跟随。', 'Following the host. Song/queue changes follow automatically.');
      }
      sessionCard.appendChild(info);
      const sourceRow = document.createElement('div');
      sourceRow.style.cssText = css.row;
      const sourceLabel = document.createElement('span');
      sourceLabel.style.cssText = css.sectionHint;
      sourceLabel.textContent = tr('音源策略：', 'Source policy:');
      sourceRow.appendChild(sourceLabel);
      for (const mode of ['local-first', 'local-only', 'follow-host']) {
        const active = cfg.sourceMode === mode;
        const chip = document.createElement('span');
        chip.style.cssText = active ? css.chipOn : css.chip;
        chip.style.cursor = 'pointer';
        chip.textContent = mode === 'local-first' ? tr('本地优先', 'Local first')
          : mode === 'local-only' ? tr('仅本地', 'Local only') : tr('跟随主机', 'Follow host');
        chip.addEventListener('click', () => {
          // 点击时实时读（面板可能还没重绘）
          const nowMode = readSettings().sourceMode;
          if (nowMode === mode) return;
          try { settingsSection.settings.set({ sourceMode: mode }); } catch { /* 设置写入失败不影响 */ }
          paint();
        });
        sourceRow.appendChild(chip);
      }
      sessionCard.appendChild(sourceRow);
      const stopBtn = hover(btn(tr('退出会话', 'Leave session'), css.btnDanger, async () => {
        await stopSession();
      }));
      sessionCard.appendChild(stopBtn);
      root.appendChild(sessionCard);
    }

    /* ── 活动日志 ── */
    if (state.activity.length > 0) {
      const logWrap = document.createElement('div');
      logWrap.style.cssText = css.logBox;
      for (const entry of state.activity.slice(-12)) {
        const line = document.createElement('div');
        line.style.cssText = css.logLine;
        const t = new Date(entry.at);
        line.textContent = `[${String(t.getHours()).padStart(2, '0')}:${String(t.getMinutes()).padStart(2, '0')}:${String(t.getSeconds()).padStart(2, '0')}] ${entry.text}`;
        logWrap.appendChild(line);
      }
      logBoxEl = logWrap;
      root.appendChild(logWrap);
    }
  };

  const btn = (text, styleCss, onClick) => {
    const b = document.createElement('button');
    b.type = 'button';
    b.style.cssText = styleCss;
    b.textContent = text;
    b.addEventListener('click', () => { void onClick(); });
    return b;
  };

  const transportChip = (name) => {
    const active = inputs.transport === name;
    const chip = document.createElement('span');
    chip.style.cssText = active ? css.chipOn : css.chip;
    chip.style.cursor = 'pointer';
    chip.textContent = name.toUpperCase();
    chip.addEventListener('click', () => {
      inputs.transport = inputs.transport === name ? (name === 'tcp' ? 'udp' : 'tcp') : name;
      paint();
    });
    return chip;
  };

  paint();
  state.listeners.add(paint);
  try { ctx?.subscribe?.(() => paint()); } catch { /* 老宿主没有 subscribe */ }

  return () => {
    state.listeners.delete(paint);
    root.remove();
    style.remove();
  };
};

/* ---------------------------------------------------------------- 激活 */

export default function activate(foliumHost) {
  folium = foliumHost;
  log = folium.log ?? console;

  // 老宿主上什么都不注册
  const major = Number(folium.host?.folium?.major ?? 1);
  const minor = Number(folium.host?.folium?.minor ?? 0);
  if (major < 1 || (major === 1 && minor < MINOR_REQUIRED)) {
    log.warn?.(`一起听需要 Folium 1.${MINOR_REQUIRED}+ 或 Folium 2.x（当前 ${major}.${minor}），已跳过激活`);
    return () => {};
  }

  disposed = false;

  registerSettings();
  wireRpc();

  // 事件订阅
  try { unsubscribers.push(folium.events.on('playback.songChanged', onSongChanged)); } catch (error) { log.warn?.('songChanged 监听失败', error); }
  try { unsubscribers.push(folium.events.on('playback.queueChanged', onQueueChanged)); } catch (error) { log.warn?.('queueChanged 监听失败', error); }
  try { unsubscribers.push(folium.events.on('playback.failed', onPlaybackFailed)); } catch (error) { log.warn?.('playback.failed 监听失败', error); }

  // 1s tick：host 定期广播进度；guest 也可依赖远端推送（无需 tick）
  try {
    unsubscribers.push(folium.every(STATE_BROADCAST_MS, () => {
      if (disposed || state.applyingRemote) return;
      if (state.session?.role === 'host') {
        const st = playbackSnapshot();
        if (st && (st.playing || Date.now() - state.lastHostStateAt > STATE_BROADCAST_MS * 3)) {
          void rpcCall('hostSync', { state: st });
          state.lastHostStateAt = Date.now();
        }
      }
    }));
  } catch (error) { log.warn?.('定时器创建失败', error); }

  // 设置变化 → 通知面板
  try {
    const off = settingsSection.settings.onChange(() => { notifyListeners(); });
    if (typeof off === 'function') unsubscribers.push(off);
  } catch { /* 老宿主没有 onChange */ }

  // 面板注册（右下角播放器面板）
  try {
    folium.registries.playerPanelTabs.register({
      id: 'listen-together',
      label: T('一起听', 'Listen together'),
      mount: mountPanel,
    });
  } catch (error) { log.warn?.('playerPanelTab 注册失败', error); }

  void (async () => {
    pushActivity(tr('一起听已就绪：开房间或加入主机', 'Ready: open a room or join one'));
  })();

  log.info('一起听：client 已激活');

  return () => {
    disposed = true;
    abortPrefetch();
    for (const off of unsubscribers) { try { off(); } catch { /* 已经没了 */ } }
    unsubscribers.length = 0;
    state.listeners.clear();
    void rpcCall('sessionStop');
  };
}
