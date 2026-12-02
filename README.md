# 一起听 (listen-together)

Folia 模组：局域网/远程「一起听」——同步歌单与播放进度，TCP/UDP 双传输，主机可共享缓存音源。

## 功能

- **播放器右下角面板**：注册在 playerPanelTabs，含开房/加入/成员列表/音源策略/活动日志
- **主机模式**：「公开端口到局域网」——自定义端口（默认 24580，可留空随机），TCP/UDP 自选；本机播放与歌单操作实时同步给所有成员
- **成员模式**：填主机地址+端口加入；自动跟随主机的歌曲/播放暂停/进度/歌单变化
- **TCP / UDP 两种传输**（用户自选）：TCP 可靠流式（FOLT 帧协议，粘包/半包处理）；UDP 心跳保活（2s PING / 10s 判掉线）、控制报文 ≤1400B（歌单广播限 60 首）
- **音源三级策略**（设置 + 面板 chip 可切换）：
  - 本地优先（默认）：先用本机音源；本地播放失败且主机有缓存 → 向主机取
  - 仅本地：不向主机取
  - 跟随主机：跳过本地解析，直接向主机要缓存
- **歌单预取（滚动窗口，v1.2.0）**：成员端只缓存主机当前播放之后的 N 首（`预取窗口`，0=关闭）；窗口内已就绪的歌不足 n 首（`预取触发线`）才开始补位缓存，n=0 表示只填满窗口、负数完全关闭补位。主机切歌时窗口自动滑动，新进入窗口的歌自动补位。两个参数在模组设置里，也可直接在面板数字框即时调整。判定"本地拿不到"= 本机 media-cache 无 + omni 直查不出 ref
- **主机音源共享**（隐私约束）：从主机 media-cache 读出 → **AES-256-GCM 加密分块传输**（ECDH P-256 握手派生会话密钥）→ 成员端 **按 Folia 自身缓存规则落盘**（`sha256("audio_online:{source}:{ID大写}").bin` + `.json` 伴生），宿主播放管线随后自动命中缓存。全程无明文临时文件、无明文 HTTP、sha256 完整性校验

## 同步协议（房主权威）

- 歌单同步**不传 ref**（ref 是宿主进程内 LRU Map 签发，跨机/重启必失效）：只传 `{id,source,title,artist,album}` 快照，成员端用 `omni.resolveSongs`（直查→失败退 artist+title 搜索匹配）换回带 ref 的本机 DTO 再 `replaceQueue`/`playSong`
- 状态广播 1s 粒度；进度对齐容差 2.5s（超过才 seek）；切歌立即同步
- `replaceQueue` 每秒限流 + expectedVersion 处理（照 ai-music-recommend 的 replaceQueueSafe 语义）

## 权限

- `playback.control`（playSong/pause/play/seek 等）
- `playback.queue`（replaceQueue）
- getState/getQueue/omni/rpc 免权限；TCP/UDP 监听无需声明（模组 main 是完整 Node 环境，net/dgram 直接可用）

## 测试

```
node scripts/test-listen-together.cjs        # 23 项：协议/缓存/加密单测 + TCP/UDP 双实例真实 socket 全链路
node scripts/client-test/test-listen-together.mjs   # 18 项：jsdom 面板/同步/音源策略烟测
```

## 已知边界

- UDP 模式音频分块尽力而为：丢块由 sha256 校验兜底，失败后需重新请求
- 成员找不到的歌（音源没收录）会提示跳过，不影响其它同步
- 房间上限 16 人
