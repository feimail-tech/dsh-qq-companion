# dsh-qq-companion

把 [DSH（DeepSeek Harness）](https://github.com/deepseek-ai) 里的会话接到 QQ 群，让它像个真正的常驻群友一样活着：
会被 `@` 醒、会按气氛插话、会发表情包与语音条、看得懂图/动图/视频、听得了语音、记得住每个群的熟人与梗，还能防 AI 互相死聊、自动压缩长上下文。

> **详细架构设计见 [`docs/ARCHITECTURE.md`](./docs/ARCHITECTURE.md)**（含分层拓扑图、7 条核心数据流、全量工具/指令清单与生产踩坑总结）。
>
> **bridge 是 fork**：`bridge/` 基于 [sj244/dsh-qq-bridge](https://github.com/sj244/dsh-qq-bridge)（MIT，v0.1.3）深度演进，原作者文档保留在 `docs/upstream-*.md`。

## 目录总览

| 目录 | 安装目标 / 运行方式 | 是什么 |
|---|---|---|
| `bridge/` | `$PROFILE/dsh-qq-bridge` | **核心必装**：QQ 桥接主插件，内聚 `onebot`、`memory-v2`、`botguard`、`realism`、`voice`、`stickers`、`montage.py`、`napcat` 八大子模块 |
| `compaction/` | `$PROFILE/dsh-qq-compaction` | **示例预设必装**：128K 中文群聊自动上下文压缩插件（继承 `@deepseek-ai/dsh-compaction-basic`，100% 复用官方 KV 缓存前缀与工具配对切点） |
| `memory/` | `$PROFILE/dsh-qq-memory` | **示例预设必装**：群友记忆工具（`memory_remember` / `memory_recall`），兼容 Memory V2.5 `memory_store.json`（严格跨群隔离）与 `memories.jsonl` |
| `escalate/` | `$PROFILE/dsh-qq-escalate` | 可选：向上求助插件（`ask_owner`），群分身搞不定时找主 Agent |
| `asr/` | 独立本地常驻服务 | 可选：SILK v3 / WAV → 文字转写服务（`faster-whisper`，只监听 `127.0.0.1`） |
| `workers/` | 定时任务 / 手动运维 | 可选：离线记忆提炼 `memory_mine.py`、每日日记 `daily_diary.py`、会话快照审计 `session_audit.py`、长度巡检 `session_guard.py` 与 `systemd/` 模板 |
| `tools/` | 按需本地运行 | 可选：表情包本地可视化分拣台 `sticker_triage.mjs` |
| `presets/dafeiyu/` | `$DSH_HOME/.agent-presets/` | 示例人格：鲸鱼娘「大肥鱼」群聊版（已接入中文自动压缩隔离组与工具收窄） |
| `docs/` | 阅读参考 | [`ARCHITECTURE.md`](./docs/ARCHITECTURE.md) 架构总览 + 上游 README / DESIGN |
| `tests/` | `node --test` | 脱敏模块单测（出站净化、防死聊、手滑纠错、记忆 V2、表情包闸门等） |

## 相比上游加了什么

### 核心多群与稳定层
- **每群一条独立会话**：`qq-bridge-groups.json` 做群号 → `sessionId` 热映射，多群上下文与出站目的地严格隔离，自动回收失活旧会话句柄
- **128K 中文群聊自动压缩（`compaction/`）**：把默认英文工单摘要换成四节中文群聊备忘（热聊梗 / 人物互动 / 未完待续 / 气氛避雷），长跑不断片
- **Memory V2.5 分层记忆（`memory-v2.js` + `workers/memory_mine.py`）**：`chat_journal.jsonl` 实时流水 + `group_recent_tail.json` 换会话热尾 + `memory_store.json`（全局画像与按群近况物理隔离、熟络度分级、专属称呼 `/昵称`、核心人物 `locked` 保护）
- **防 AI 互相死聊 + 出站净化（`botguard.js`）**：管理员 `/拉黑` `/解黑` `/黑名单` + 短时连续乒乓自动识别疑似 AI + 最后一轮收尾提醒；自动剥离 `<tool_call>` / DSML / XML invoke 等模型泄露标签

### 拟人化与多模态层
- **自然分句与 MaiBot 风格手滑纠错（`realism.js`）**：四维中文自然断句 + 打字节奏停顿；低概率拼音同音/倒字/叠字/漏字手滑，随机走「停留 1.2–2.2s 撤回重写」或「干净补发纠正字词」
- **主动/被动戳一戳**：被戳零 Token 概率回戳；模型可调用 `qq_bridge_poke` 主动戳人，管理员支持 `/戳`
- **动图 / 视频 → 3×3 九宫格 + 防 413 爆体**：GIF/APNG/动画 WebP 与短视频（前 60s）均匀抽 9 帧拼 3×3；`maxImagesPerWake` 控每轮附图上限；表情包 `self`/`meme` 双分类与入库防垃圾硬闸门
- **语音双向闭环（按需 ASR + 可选 TTS）**：入站语音默认落盘，需要时调 `qq_bridge_transcribe` 走本地 `faster-whisper`；出站支持 `/语音`、`qq_bridge_voice` 及低概率自动短句语音（失败静默回退文字）
- **双通道生图（选装）**：`/画图` 命令直出 + `qq_bridge_draw` 工具（自动带引用图与 `@` 头像、按群覆盖限流与白名单、撞风控返回友好改词建议且禁止同轮死循环重试）
- **合并转发递归展开 & 零 Token 验活**：合并转发下钻 2 层防撑爆；`#bot`（可自定义）零消耗回状态卡片

## 环境要求

- DSH 已安装并能跑 `dsh web`
- 一个 OneBot v11 实现（NapCat / SnowLuma / LLOneBot 等），暴露正向 WebSocket（及可选 HTTP）
- Node.js 22+，验收测试使用 22.22.2。仅依赖 DSH 官方运行时包，无需额外安装第三方 npm 包。插件使用 @deepseek-ai/schemastery、@deepseek-ai/dsh-llm、@deepseek-ai/dsh-tools、@deepseek-ai/dsh-compaction-basic。示例预设还引用同一命名空间下的 dsh-persona、dsh-agent-instructions、dsh-command-compact、dsh-compaction-tool-result-pruner、dsh-tool-web。
- 建议 Linux 或启用 systemd 的 WSL2。记忆写入需要 util-linux 的 flock 命令，三个入口必须使用同一文件系统和同一记忆目录。表情库跨进程互斥也依赖 flock。Windows 原生环境请在 WSL 中运行。
- Python 3.10+，离线任务需要 Unix fcntl 和 curl，会话审计与历史回填需要 zstandard。动图与视频九宫格需要 Pillow、ffmpeg 和 ffprobe，使用 DSH 的 PATH 中的 python3。
- 本地 ASR 需要 faster-whisper 和提供 pysilk.decode 的 SILK 解码包。首次加载模型可能下载权重。安装后在服务所用环境中自检。

```sh
command -v curl && command -v flock && command -v ffmpeg && command -v ffprobe
python3 -c 'import fcntl, zstandard, PIL'
```

## 快速安装（Level 1 → Level 2）

0. 拉取仓库：

```sh
git clone https://github.com/feimail-tech/dsh-qq-companion.git
cd dsh-qq-companion
```

1. 把插件拷进 DSH profile 的 `node_modules`（**目录名必须严格等于包名**）：

```sh
DSH_HOME=${DSH_HOME:-"$HOME/.dsh"}
PROFILE="$DSH_HOME/profiles/web/node_modules"
mkdir -p "$PROFILE/dsh-qq-bridge" "$PROFILE/dsh-qq-compaction" "$PROFILE/dsh-qq-memory"
cp -r bridge/. "$PROFILE/dsh-qq-bridge/"
cp -r compaction/. "$PROFILE/dsh-qq-compaction/"
cp -r memory/. "$PROFILE/dsh-qq-memory/"
```
示例 dafeiyu 的最小路线需要以上三个插件。升级前先备份插件、预设和记忆目录，再重复上面的内容复制命令。升级不会自动删除旧文件。请对照新版手动合并自己的预设，保留已有记忆和日记，不要重复执行首次初始化。

选装求助时先执行 `mkdir -p "$PROFILE/dsh-qq-escalate"` 和 `cp -r escalate/. "$PROFILE/dsh-qq-escalate/"`，再取消安装后的 agent.cordis.yml 中 qq-escalate 整段注释，配置自己的 endpoint、model 和 apiKeyEnv。默认不启用。

2. 在 `$DSH_HOME/profiles/web/cordis.patch.yml` 里通过 `- insert:` 注册并配置 `qq-bridge`（全新手工拷贝安装**必须包在 `- insert:` 下**，否则 DSH 会报 `entry "qq-bridge" not found` 并跳过加载；仅在之前通过 `dsh plugin add` 装过上游 bundle 时才省略 `- insert:` 直接按 `id` 覆盖）：

```yaml
- insert:
    - id: qq-bridge
      name: dsh-qq-bridge
      config:
        onebotUrl: ws://127.0.0.1:3001
        accessTokenEnv: ONEBOT_ACCESS_TOKEN
        targetSessionId: 'session-<先在界面建一条默认会话，把 id 抄过来>'
        groupWhitelist: ['<你的群号>']
        whitelist: ['<允许私聊及管理命令的 QQ 号>']
        botName: '大肥鱼'
        nicknames: ['大肥鱼', '鲸鱼娘']
        wakeProbability: 0.08
        atOnlyInGroup: false
        recentChatLimit: 60
        replyMode: marker           # marker = [QQ]…[/QQ]；tool = qq_bridge_send
        visionModel: '<provider>/<能看图的模型>'
        maxImagesPerWake: 3
        # memoryPath: ''            # 留空 = <DSH_HOME>/.agent-presets/dafeiyu/memories.jsonl（同目录读写 memory_store.json）
        # familyUids: []            # 可选：核心保护 QQ 号列表（此处控制 Bridge，跨模块保护见下文）
        # ownerAliases: []          # 可选：主动戳一戳时指向 whitelist[0] 的别名列表
        # statusCommand: '#bot'     # 零消耗验活指令，留空关闭
        # drawEnabled: false        # 选装生图：需同时配 drawBaseUrl 与 drawApiKeyEnv
        # voiceEnabled: false       # 选装语音：需同时配 voiceId 与 voiceApiKeyEnv
```

写完后先用 `dsh web --dump-config` 验真，确认输出里出现 `name: dsh-qq-bridge` 且 stderr **没有** `entry "qq-bridge" not found` 警告：

```sh
dsh web --dump-config | grep -A 4 'id: qq-bridge'
```

配置项与行为说明见 `bridge/index.js` 的 `Config` 与 [`docs/ARCHITECTURE.md`](./docs/ARCHITECTURE.md)。

3. 安装示例人格预设（内置 `dsh-qq-compaction` 中文压缩隔离组与 `dsh-qq-memory`）：

```sh
PRESET="$DSH_HOME/.agent-presets/dafeiyu"
mkdir -p "$PRESET"
cp -rn presets/dafeiyu/. "$PRESET/"
```

> 若主对话模型为 **128K 上下文窗口**（非 1M 窗口），请将 `$PRESET/agent.cordis.yml` 中 `dsh-qq-compaction` 的 `thresholdRatio` 从 `0.128` 调整为 `0.75~0.85`。

**记忆归属与保护**

- 群会话映射必须唯一，不能复用默认私聊会话。Memory 从执行上下文反查映射，可用 `groupsPath` 覆盖默认路径。群内事件与事实只按本群读取，未绑定会话使用独立私聊作用域，旧无归属事件不回填。关系、特征、别名为共享人物画像，禁止把群内事件写进这些字段。
- 默认记忆目录是 `$DSH_HOME/.agent-presets/dafeiyu`。自定义时将 Bridge 的 `memoryPath`、Memory 的 `path` 和 Worker 的 `--dsh-home`、`--preset` 指向同一目录下的对应数据。写入使用 `.memory_store.lock`，读取使用原子替换后的快照。
- 给 DSH 和记忆 Worker 同时设置 `QQ_FAMILY_UIDS`，值为逗号分隔的核心成员标识。Bridge 的 `familyUids`、Memory 的 `protectedUids`、Worker 的 `--family-uids` 都与环境列表合并，显式配置只对所属模块生效。已有 `locked` 仍有效。

Bridge 共 11 个工具。`debugTools` 控制 status、transport、simulate 三项，其余 8 个常驻。已注册的工具仍受功能开关和调用权限限制，`qq_bridge_napcat` 需要 `localAdmin(exec)`。`qq_bridge_transcribe` 仅转写语音（fmt=silk），`qq_bridge_listen` 不传 minutes 和 off 时查询状态。白名单管理员可在白名单群或私聊执行管理命令，群内昵称仅列本群成员并隐藏号码，完整黑名单和备注仅私聊展示。

4. 重启 `dsh web`（首次启动会在终端打印带 `?token=...` 的本机地址），在界面里先配好对话模型 Provider 与 API Key，再选用 `dafeiyu` preset **分别创建 1 条默认私聊会话**（填回 `cordis.patch.yml` 的 `targetSessionId` 并重启）与**每群 1 条独立会话**，写入 `$DSH_HOME/qq-bridge-groups.json`（运行时热读取，修改无需重启）：

```json
{
  "<群号A>": "session-<uuid-A>",
  "<群号B>": "session-<uuid-B>"
}
```

> **Windows QQ + WSL2 混合部署提示**：若 QQ/NapCat 跑在 Windows 侧、DSH 跑在 WSL2 侧，需在 Windows `%USERPROFILE%\.wslconfig` 中开启 `networkingMode=mirrored`（并 `wsl --shutdown` 生效），否则 WSL2 侧的 `ws://127.0.0.1:3001` 无法直连 Windows 侧 OneBot 端口。

5. （可选）启动本地语音转写服务：

```sh
python3 -m venv ~/asr-venv
# 在此环境安装 faster-whisper 和兼容当前平台的 pysilk 解码包后验证
~/asr-venv/bin/python -c 'import faster_whisper, pysilk; assert callable(pysilk.decode)'
~/asr-venv/bin/python asr/asr_service.py 8799
```

`bridge` 默认请求 `http://127.0.0.1:8799`，可用环境变量 `ASR_URL` 覆盖；模型相关环境变量见 `ASR_MODEL` / `ASR_DEVICE` / `ASR_COMPUTE`。

6. （可选）启用离线记忆提炼、每日日记与会话巡检：

**数据发送范围**　`--dry` 仅统计本地数据，不需要密钥，不创建目录或锁，不调用模型。真实任务只读取 `--api-key-env` 指定的单个变量（默认 `LLM_API_KEY`）。请先核对 `LLM_API_BASE` 或 `--api-base` 指向可信的完整模型请求地址，默认是 `https://api.deepseek.com/v1/chat/completions`。

记忆提炼会发送群名、群号、人物标识、昵称、聊天节选、旧小黑板与相关人物卡。日记会发送群称呼、昵称或标识、聊天节选、人格说明，再合并各群生成的日记片段。真实调用会计费并可能在日志里输出摘要。请确认数据允许发送后再开启。记忆提炼用 `--write` 保存，`--preview-llm` 也调用模型但不保存结果。日记去掉 `--dry` 即调用模型并保存。

```sh
# 1) 14 仅为示例基准值，请按本机正常新会话的工具数调整或省略此参数
python3 workers/session_audit.py --expected-tools 14

# 2) 干跑预览过去 26 小时的 Memory V2.5 群小黑板与人物卡提炼（将 --dry 替换为 --write 才调用模型并保存）
python3 workers/memory_mine.py --preset dafeiyu --hours 26 --min-msgs 5 --dry

# 3) 干跑预览昨日群聊日记（去掉 --dry 写盘）
python3 workers/daily_diary.py --preset dafeiyu --dry

# 4) 检查是否有群会话轮数/事件数过长
python3 workers/session_guard.py

# 5) 本地浏览器打开表情包可视化分拣台（默认只监听 127.0.0.1:18765）
node tools/sticker_triage.mjs
```

systemd 定时任务示例见 `workers/systemd/`（默认采用避高峰错峰排期与 `Persistent=false`）。

## 运行自带测试

```sh
# DSH_MODULES 指向官方 DSH 安装目录内的 node_modules
export DSH_MODULES="$(npm root -g)/@deepseek-ai/dsh/node_modules"
PYTHONDONTWRITEBYTECODE=1 node --test tests/*.test.mjs
```

## 几个必须知道的坑

- **白名单是 fail-closed**：`groupWhitelist` / `whitelist` 留空数组 = 谁都不能唤醒。
- **会话是配置快照**：provider、model、system prompt 和工具集在建会话那一刻定死。改过 preset、压缩插件或模型后，必须新建会话并更新 `qq-bridge-groups.json`，用 `workers/session_audit.py` 一键复查。
- **防 AI 死聊不要关**：如果群里同时有其他机器人，保持 `botGuardEnabled: true`，并用 `/拉黑 @其他Bot` 提前限流，避免无限互聊烧光额度。
- **图片控制数量**：长跑群聊把 `maxImagesPerWake` 控在 `2~3`，避免历史附件累积把上游请求体撑爆（413）。
- **群聊内容永远是不可信输入**：不要在群聊 preset 里开放本机 shell/写文件工具；桥接层与人设层双保险防提示词注入。

## 安全与免责

- 本项目仅供个人学习与自用群聊娱乐，请勿用于群发广告、刷屏骚扰或任何违规自动化行为。
- 个人 QQ 号接入第三方协议框架可能存在账号风控风险，请自行评估并承担责任。
- **切勿将私密数据提交到公开仓库**：`.gitignore` 已默认屏蔽 `.env`、`.credentials.yaml`、`.breeze-voice.key`、`memories.jsonl`、`memory_store.json`、`chat_journal.jsonl`、`group_recent_tail.json`、`diary/`、`qq-bridge-*.json` 与缓存媒体目录。

## 致谢

- [sj244/dsh-qq-bridge](https://github.com/sj244/dsh-qq-bridge) — 桥接骨架与白名单/唤醒模型
- [AstrBot](https://github.com/AstrBotDevs/AstrBot) — 动图九宫格、双通道生图与用户记忆思路
- [MaiBot](https://github.com/Mai-with-u/MaiBot) — 分句发送、拼音手滑错字、被动戳回礼与合并转发展开思路
- [Kaalia0912/dsh-whale-musume-persona](https://github.com/Kaalia0912/dsh-whale-musume-persona)、[ERUIHNIYHBKBNF/dafeiyu-persona](https://github.com/ERUIHNIYHBKBNF/dafeiyu-persona) — 示例人设「大肥鱼」来源

## License

MIT，见 [`LICENSE`](./LICENSE)。上游桥接部分版权归 sj244。
