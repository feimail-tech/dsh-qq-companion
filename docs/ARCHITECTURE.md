# 系统架构设计（Architecture）

本文档整理自一套长期在多 QQ 群实战运行的 DSH（DeepSeek Harness）群聊机器人架构，目标是把「能回复」升级成「长期稳跑、不串群、不失忆、不死聊、能看图听音发语音、能像真人一样接话」的完整工程方案。

> Level 1 使用 Bridge、Compaction、Memory 与 dafeiyu 预设，求助插件默认未启用。

---

## 1. 五条核心设计原则

1. **默认安全（Fail-Closed）与工具收窄**：白名单留空 = 拒绝一切唤醒；群聊侧 Agent 刻意移除本机 Shell 与文件写入工具，永远把群消息视为不可信输入，而非系统指令。
2. **能旁路就不烧模型**：未唤醒消息只落本地缓冲与聊天流水（零 Token）；状态验活、戳一戳回礼、`/画图`、`/语音`、`/拉黑` 等确定性动作在桥接层直接执行，不唤醒大模型。
3. **按群严格隔离**：每群一条独立 DSH 会话（`qq-bridge-groups.json`），入站缓冲、工具出站目的地、近期图片环、防死聊配额与记忆近况均按群隔离，杜绝跨群串话与跨群泄密。
4. **记忆定容覆写，拒绝无限追加**：短期上下文靠 **128K 中文自动压缩** 控长；长期人物与群氛围靠 **Memory V2.5 定容覆写**（小黑板 + 人物卡 + 熟络度 + 每日日记），换新会话也不失忆。
5. **可观测与可自愈**：DSH 会话在创建那一刻快照配置（provider/model/tools），配套提供快照漂移审计、轮数膨胀巡检与闲时定时任务模板，避免“改了配置却没生效”的隐蔽故障。

---

## 2. 全局分层拓扑

```mermaid
flowchart TB
    subgraph QQ["1. IM 协议接入层（Windows / Linux / Docker）"]
        QQClient["QQ 客户端"] <--> OneBot["OneBot v11 实现\n(NapCat / LLOneBot / SnowLuma 等)"]
    end

    subgraph DSH["2. DSH 宿主层（dsh web · Cordis 运行时）"]
        subgraph Bridge["Host Plane：dsh-qq-bridge（核心桥接网关）"]
            WS["onebot.js\nWHATWG WS / 心跳看门狗 / 按次取凭据"]
            Gate["唤醒与限流闸门\n白名单 / 必唤醒 / 跟进窗口 / 忙时排队"]
            MemV2["memory-v2.js\n小黑板 / 熟人画像 / 换会话热尾注入"]
            BotGuard["botguard.js\n防 AI 死聊 / 出站工具泄露净化"]
            Realism["realism.js\n拼音手滑撤回 / 补发纠错 / 主动戳一戳"]
            Stickers["stickers.js\nself/meme 双分类表 / flock 写锁 / 回收站"]
            Voice["voice.js\nTTS 双通道 / 低概率自动短句语音"]
            Media["多模态适配\nmontage.py 动图视频 3x3 / 图片缓存 / 生图"]
            WS <--> Gate
            Gate <--> MemV2
            Gate <--> BotGuard
            Gate <--> Realism
            Gate <--> Stickers
            Gate <--> Voice
            Gate <--> Media
        end

        subgraph Agent["Agent Plane：presets/<persona>/agent.cordis.yml（按群独立会话）"]
            Persona["@deepseek-ai/dsh-persona\n人设 soul.md / user.md / memory.md"]
            Compact["dsh-qq-compaction（isolate 隔离域）\n128K 中文群聊自动压缩 + KV 缓存复用"]
            MemTool["dsh-qq-memory\nmemory_remember / memory_recall"]
            Escalate["dsh-qq-escalate（选装）\nask_owner 向上求助主 Agent"]
            WebTool["@deepseek-ai/dsh-tool-web\n联网搜索 / 网页阅读"]
        end

        Gate <-->|"按群映射 sessionId\nsteer / followup 注入"| Agent
    end

    subgraph External["3. 独立多模态与离线闭环层（按需选装）"]
        LLM["主对话 / 视觉 / 生图模型\n（任意 OpenAI 兼容或 DSH Provider）"]
        ASR["asr/asr_service.py\n本地 faster-whisper + SILK 解码"]
        TTS["云端/本地 TTS API\n（如 BreezeBlue 等）"]
        Workers["workers/ 离线定时任务\nmemory_mine.py / daily_diary.py\nsession_audit.py / session_guard.py"]
        Triage["tools/sticker_triage.mjs\n表情包本地 Web 分拣台"]
    end

    OneBot <-->|"正向 WebSocket + access_token"| WS
    Agent <--> LLM
    Media -->|"识图 / 生图"| LLM
    Media -->|"按需转写"| ASR
    Voice -->|"可选合成"| TTS
    MemV2 <-->|"memory_store.json\nchat_journal.jsonl\ngroup_recent_tail.json"| Workers
    Stickers <-->|"flock 互斥读写"| Triage
```

### Host Plane 与 Agent Plane 为什么拆开？

DSH 的 Cordis 运行时把进程分成两个平面：

- **Host Plane（`~/.dsh/profiles/web/cordis.patch.yml`）**：挂载进程级单例服务。`dsh-qq-bridge` 放在这里，统一持有 OneBot WebSocket 连接、所有群的状态与映射表、多模态缓存以及桥接工具。
- **Agent Plane（`~/.dsh/.agent-presets/<name>/agent.cordis.yml`）**：按 preset 挂载一次、供绑定该 preset 的会话继承。人格提示词、**中文自动压缩插件**（必须放在 `isolate` 隔离域里，防止与其他 preset 冲突）、`dsh-qq-memory`、`dsh-qq-escalate` 和收窄后的工具集都在这里声明。

---

## 3. 目录与模块职责总览

| 目录 / 文件 | 安装位置 / 运行方式 | 级别 | 职责说明 |
|---|---|---|---|
| `bridge/` | `$PROFILE/dsh-qq-bridge` | **核心必装** | QQ 桥接主插件，内聚以下 8 个仅使用宿主运行时及 Node 内置模块的子模块 |
| ├─ `index.js` | 同上 | 核心 | 入站策略、会话路由、出站解析与拆句、11 个 `qq_bridge_*` 工具 |
| ├─ `onebot.js` | 同上 | 核心 | 基于 Node 原生 `WebSocket` 的传输层、心跳超时重连、按次解析 token |
| ├─ `memory-v2.js` | 同上 | 核心 | `chat_journal.jsonl` 流水、`group_recent_tail.json` 热尾、小黑板与熟人印象注入 |
| ├─ `stickers.js` | 同上 | 核心 | `self`/`meme` 双分类登记表、`flock` 跨进程锁、软删回收站 |
| ├─ `botguard.js` | 同上 | 核心 | 手动黑名单 + 乒乓自动疑似 AI 识别 + 出站工具标记泄露净化 |
| ├─ `realism.js` | 同上 | 进阶 | 中文拼音同音/倒字/叠字/漏字模拟、撤回/补发纠错、主动戳目标解析 |
| ├─ `voice.js` | 同上 | 选装 | TTS 文本清洗、自动短句语音资格门控、限流退避与本地缓存 |
| ├─ `montage.py` / `napcat.js` | 同上 | 选装 | 动图/视频 3×3 九宫格拼图；NapCat 自助下载校验解包 |
| `compaction/` | `$PROFILE/dsh-qq-compaction` | **示例预设必装** | 继承 `@deepseek-ai/dsh-compaction-basic`，覆写中文群聊摘要指令 |
| `memory/` | `$PROFILE/dsh-qq-memory` | **示例预设必装** | `memory_remember` / `memory_recall` 工具，优先读 `memory_store.json`（只读 `global`），回退 `memories.jsonl` |
| `escalate/` | `$PROFILE/dsh-qq-escalate` | 选装 | `ask_owner` 向上求助工具，转发给主 Agent 的 OpenAI 兼容端点 |
| `asr/` | 独立常驻进程 | 选装 | `asr_service.py`：SILK v3 / WAV → 文字（`faster-whisper`，只监听 `127.0.0.1`） |
| `workers/` | 定时任务 / 手动运维 | 选装 | `memory_mine.py`、`daily_diary.py`、`session_audit.py`、`session_guard.py` + `systemd/` 模板 |
| `tools/` | 按需手动运行 | 选装 | `sticker_triage.mjs`：本地浏览器可视化整理/清理表情包库存 |
| `presets/dafeiyu/` | `$DSH_HOME/.agent-presets/` | 示例 | 完整可用的群聊人格预设（含 `compaction` 隔离组、`memory`、`escalate` 配置） |

---

## 4. 七条核心运行链路

### 链路 1：入站决策与零 Token 快速通道

```mermaid
flowchart TD
    In["OneBot 入站事件\n(群聊 / 私聊 / 戳一戳 / 合并转发)"] --> WL{"白名单校验\n(fail-closed)"}
    WL -- 未命中 --> Drop["静默丢弃"]
    WL -- 命中 --> FastCmd{"零模型直通命令?\n#bot / /画图 / /语音\n/拉黑 / /戳 / /昵称"}
    FastCmd -- 命中 --> ExecFast["桥接层直接执行并回复\n（不调用主对话模型）"]
    FastCmd -- 未命中 --> BgObs["BotGuard 观察入站\n+ 记录近期群成员"]
    BgObs --> BgMute{"是否处于防死聊静音?"}
    BgMute -- 已静音 --> RecordOnly["仅写入缓冲与 chat_journal\n（零 Token）"]
    BgMute -- 正常 --> WakeCheck{"唤醒判定\n@自己 / 引用自己 / 叫昵称 / 被戳\n监听模式 / 发言后跟进窗口 / 概率抽中"}
    WakeCheck -- 不唤醒 --> RecordOnly
    WakeCheck -- 唤醒 --> BusyCheck{"目标会话正在跑\n或触发群/个人限流?"}
    BusyCheck -- 忙且高优先级 --> Queue["进入 queuedWakes\n本轮结束后自动重放最新一条"]
    BusyCheck -- 限流或普通消息 --> RecordOnly
    BusyCheck -- 通过 --> Inject["拼装上下文：\n小黑板/热尾 + 未唤醒摘要 + 多模态描述 + 熟人印象\n→ 注入目标 sessionId"]
```

**关键细节**：
- **戳回礼零消耗**：被戳时先按 `pokeBackProbability`（默认 0.7）与冷却直接通过 OneBot 回戳，不依赖大模型“记得还手”。
- **发言后跟进窗口（`followWindowSeconds`）**：机器人刚在某个群说完话后的前 90 秒内，该群普通消息的唤醒概率抬高到峰值（前 1/4 窗口保持，之后线性衰减回 `wakeProbability`），让连续搭话更自然；如果觉得会连续聊很久，模型也可主动调 `qq_bridge_listen` 打开分钟级监听。
- **引用自己的消息自动视为点名**：群友点击“引用”回复机器人的历史发言时，即使没显式 `@`，桥接层也会通过 `selfRecent` 匹配将其升级为 `atSelf = true`。

---

### 链路 2：多群会话隔离与出站防串群

早期单会话模式下，A 群和 B 群同时活跃会导致上下文串台、回复错发到隔壁群。现役方案通过三重映射彻底隔离：

1. **群 → 会话动态映射**：`~/.dsh/qq-bridge-groups.json` 保存 `{ "<groupId>": "session-<uuid>" }`，运行时热读取，换绑会话无需重启 `dsh web`。
2. **出站与会话**　`busyTurns` 和 `queuedWakes` 管理会话执行与排队。`toolSources` 以执行对象缓存来源，`wakeForExec(exec)` 验证活跃轮次和令牌，`destForToolExec(exec)` 从当前唤醒取得目的地。`turnGuardBySid` 使用规范化会话标识，`wakeDrawContextBySession` 兼容前缀别名。`audioByDest` 按目的地保存最近 20 条语音，读取再核对会话与目的地。
3. **定期回收失活会话**：`retireIdleSessions()` 每 60 秒扫描一次，对已经不在 `qq-bridge-groups.json` 或 `targetSessionId` 中的旧会话句柄、内存缓存与过期的图片/音频缓存执行清理，避免长期运行内存泄漏。

---

### 链路 3：多模态理解与防爆机制

| 媒体类型 | 处理策略 | 核心防坑设计 |
|---|---|---|
| **静态图片** | 收到即落盘 `qq-bridge-images/<sha256前16位>.<ext>`（零模型调用）；唤醒时优先查 `qq-bridge-stickers.json` 命中则零调用，未命中再调 `visionModel` 生成 80 字以内带类型标签的描述 | `maxImagesPerWake`（默认 3）限制每轮只附**最近** N 张原图给会话，防止历史附件滚雪球触发 `413 Payload Too Large`；图片短哈希 `[图片#a1b2c3]` 随正文就地替换，便于模型指图收藏 |
| **动图（GIF/APNG/WebP）** | `montage.py` 均匀抽 9 帧拼成 3×3 白底九宫格（单格 ≤ 480px）再送视觉模型 | 动图描述走独立 30 分钟缓存，不直接套用静态表情包表，避免丢失动作语义；未装 `Pillow` 时自动降级首帧 |
| **短视频** | 限制 40 MB、截取前 60 秒，`ffmpeg` 均匀抽 9 帧拼 3×3 九宫格 | 40 秒总超时保护，超时降级为占位符，绝不阻塞唤醒 |
| **合并转发** | 递归下钻最多 2 层并封顶总条数 | 避免转发套娃撑爆上下文 |
| **群友语音（入站）** | 默认只缓存文件不转写；模型想听时调用 `qq_bridge_transcribe` 请求本地 `asr_service.py`（SILK v3 解码 + `faster-whisper`） | 模型常驻内存（约 0.6s/条），避免每条语音冷加载 4 秒或白烧 Token |
| **画图（出站）** | 双通道：`/画图` 命令直出 + `qq_bridge_draw` 工具；参考图按「当前图 → 引用图 → 近期图 → @头像」自动收集；GIF 参考图自动转首帧 PNG | 同一轮最多成功画 1 张；撞风控时返回场景化改词建议并锁定 `noRetry`，严禁模型在同一轮死循环重试；支持全局限流、按群严限、白名单共享配额 |
| **语音条（出站）** | 双通道：`/语音` 命令直出 + `qq_bridge_voice` 工具 + 可选低概率（默认 8%）自动将符合条件的 6–48 字中文短回复转为语音条 | `isEligibleForAutoVoice()` 过滤链接/代码/路径/列表/长文；带单群冷却；合成或发送失败时自动静默回退文字 |

---

### 链路 4：Memory V2.5 记忆架构与跨群隔离

旧版将 `memories.jsonl` 整份拼进系统提示词存在两大隐患：**跨群泄密**（在 A 群知道的事跑到 B 群乱说）与**无上限膨胀**。Memory V2.5 拆成「在线读写 + 离线定容提炼」两半：

```mermaid
flowchart LR
    subgraph Online["在线层（每条消息 / 每轮唤醒）"]
        Chat["群聊消息 & 机器人发言"] -->|"实时追加"| Journal["chat_journal.jsonl\n（满 2MB 自动轮转留 4000 行）"]
        Chat -->|"每群保留最近 15 条"| Tail["group_recent_tail.json"]
        Store["memory_store.json\n(version: 2)"] -->|"新会话首轮：小黑板 + 热尾\n后续每 15 轮/6h：近况小抄"| Board["本群熟人小黑板"]
        Store -->|"每轮按说话人 & 提及人注入\nglobal + 仅当前群 byGroup[gid]"| People["熟人印象耳边提示"]
        MemTool["dsh-qq-memory\nmemory_recall / memory_remember"] <-->|"仅读 global + aliases\n严禁跨群读 byGroup"| Store
    end

    subgraph Offline["离线定时层（workers/，建议避高峰运行）"]
        Journal --> Mine["memory_mine.py\n双源采集（journal 优先，zstd 会话兜底）"]
        Sessions["session.v3.jsonl.zstd"] --> Mine
        Mine -->|"Stage 1：刷新群小黑板\nStage 2：合并人物卡 + 熟络度 + callName\nflock 互斥 + lastMinedAt 水位 + 三方合并原子写"| Store
        Journal --> Diary["daily_diary.py\n分群见闻 + 总篇日记"]
        Sessions --> Diary
        Diary --> DiaryDir["diary/YYYY-MM-DD.md"]
    end
```

**四个核心防线**：
1. **群内事件与共享画像**　Bridge 只注入当前群的 `byGroup[gid]` 近况。Memory 按 `exec.agent.sessionId ?? exec.agent.id` 反查 `groupsPath`（默认 DSH_HOME 下的 qq-bridge-groups.json，允许 session- 前缀差异）。重复映射拒绝操作。JSONL 的 episode/fact 按群去重和查询，未绑定会话标为 private，旧无归属事件不返回。跨群检索只共享 relation、trait 和 alias。
2. **保护与写入**　给 DSH 和 Worker 同时设置逗号分隔的 `QQ_FAMILY_UIDS`。每个模块分别合并自己的 `familyUids`、`protectedUids` 或 `--family-uids`。保留 locked 保护。Bridge、Memory 和提炼脚本在同目录使用 `.memory_store.lock`，写入时重读、合并、原子替换。推理不持此锁，同字段冲突优先保留在线修改，读者直接读取完整文件快照。
3. **熟络度与顺口称呼**：基于 `lastMinedAt` 水位增量累计有效互动次数（避免重叠回溯窗口重复计数），自动划分 `新面孔 → 眼熟(≥8) → 熟人(≥30) → 铁杆熟人(≥100)`（锁定核心人物为 `自家人`）；同时支持管理员用 `/昵称 @某人 新称呼` 锁定专属叫法。
4. **换会话无感承接**：每次清理/重建某个群的会话后，首轮消息触发时 `buildGroupBoardBlock()` 会自动附上本群画风、近期热梗、常驻熟脸以及换会话前刚聊过的最多 10 句 `group_recent_tail.json`，彻底消除“一换会话就变失忆新人”的违和感。

---

### 链路 5：128K 中文群聊上下文自动压缩

DSH 官方内置了 `@deepseek-ai/dsh-compaction-basic`，但其默认摘要指令是**英文编程助手工单风格**，长期用于中文 QQ 群聊会把群里的段子、昵称、互怼气氛压成冷冰冰的英文技术报告。

`compaction/`（`dsh-qq-compaction`）采用**最小覆写继承模式**：
- 继承 `BasicCompactionEngine`，**100% 复用**官方的 Token 压力检测、工具调用配对（tool-pairing）安全切点、KV 缓存前缀复用、`compaction/*` 持久化不变量。
- 仅覆写 `summarize()`：复用原会话前缀并在末尾追加中文群聊摘要指令，按固定 4 节输出（**近期热聊与进行中的事 / 关键人物与互动 / 未完待续与待办 / 当前气氛与避雷点**），总字数 ≤ 900 字，严禁调用工具或输出 `[QQ]` 标记。
- 支持配置 `personaName`（默认 `群聊助手`）以及按模型覆写 `modelPolicies`；典型长上下文模型（1M 窗口）可配 `thresholdRatio: 0.128`（约 128K 触发）+ `retainTokens: 25000`（保留最近 25K 原话热尾）。
- **务必放在 `agent.cordis.yml` 的 `isolate: { compaction: true, toolResultPruner: true }` 隔离组内**，避免污染其他 preset。

---

### 链路 6：出站净化、拟人化与防 AI 死聊

一轮模型回复在真正发出到 QQ 之前，会依次经过 5 道出站管线：

1. **块抽取与防跨块吞并（`extractQQBlocks`）**：
   - 优先匹配行首 `[QQ]…[/QQ]` 成对块，正则显式禁止跨过下一行行首的 `[QQ]` 吞并后续块（防止模型多步工具调用时先漏闭合再补块导致内容黏连重复）；
   - 未闭合但位于行首的单行 `[QQ] ...` 自动兜底提取；没有任何 `[QQ]` 标记或写入 `[QQ_SILENT]` 时保持沉默。
2. **工具标记泄露净化（`sanitizeOutboundLeaks`）**：
   - 剥离多种主流模型偶发漏到正文里的 `<tool_call:...>`、`DSML`、`<function_calls>` / `<invoke>`、`[QQ_SILENT]`、内部媒体占位符 `[图片#xxxxxx]` 以及裸函数名文本，确保不把底层协议糊到群友脸上。
3. **四维自然分句与打字节奏（`splitForSend`）**：
   - 含 URL 或围栏代码块整段保护不乱拆；普通中文按强标点 → 弱标点 → 中文字间空格切分成 2–3 条，合并过短头尾碎片，条间插入模拟打字停顿。
4. **拟人化润色（可选）**：
   - **手滑错字纠错（`realism.js`）**：对 6–28 字单行纯中文短句按低概率触发一次拼音同音/相邻倒字/叠字/漏字（保护 `[表情]` / URL / `@提及` / 代码），再按比例选择「停留 1.2–2.2 秒撤回重写」或「不撤回直接补发一个干净的纠正字词（不带尴尬星号或自我解释）」。
   - **随机自动语音（`voice.js`）**：开启 `voiceAutoEnabled` 且通过 6–48 字纯口语门控与单群冷却时，按设定概率改发语音条；任意异常静默回退文字。
5. **防 AI 死聊闸门（`botguard.js`）**：
   - **手动黑名单**：管理员可在群里直接发 `/拉黑 @某人 [备注]`、`/解黑`、`/黑名单`（绕开模型零消耗），持久化至 `qq-bridge-botguard.json`。
   - **自动乒乓识别**：统计同群短时间内与同一非管理员账号连续互聊轮数（默认 10 分钟内 5 轮，若对方昵称含 `bot`/`AI`/`机器人` 等特征则降至 3 轮），自动打标疑似 AI 并观察 6 小时。
   - **优雅收尾**：对受限账号在滑动窗口内（默认 30 分钟）最多回复 3 次；第 3 次注入收尾提示词让机器人自然结束对话不再反问，发完即切断唤醒。

---

### 链路 7：长跑运维与部署拓扑参考

1. **常见跨环境部署拓扑**：
   - **Windows + WSL2 混合（推荐桌面党）**：QQ 客户端 + OneBot 实现（NapCat / LLOneBot / SnowLuma）跑在 Windows 侧暴露本机 WS/HTTP；DSH（`dsh web`）、ASR 与 `workers/` 跑在 WSL2（systemd 用户服务托管），在 Windows `%USERPROFILE%\.wslconfig` 开启 `networkingMode=mirrored` 后即可通过 `127.0.0.1` 互通。
   - **纯 Linux / Docker 服务器**：OneBot 容器 + `dsh web` + `asr_service.py` 同机部署，全部只绑定 `127.0.0.1`。
2. **必须防住的「会话快照漂移」坑**：
   - DSH 会话创建时会把 `provider`、`model`、system prompt 与**工具列表**快照进 `session.v3.jsonl.zstd`。改完 `settings.yaml`、换模型或增删插件工具后，**只重启 `dsh web` 对老会话无效**，必须新建会话并更新 `qq-bridge-groups.json`。
   - 每次改动后跑一次 `python3 workers/session_audit.py`（可带 `--expected-tools N`），一眼抓出配置过期的老会话。
3. **离线定时任务避高峰策略**：
   - `Persistent=false` 不补跑错过的日程。提炼每天 12:15、20:00 两次，按 lastMinedAt 水位统计新增互动，有变化即可写入。日记 12:30、20:15 两次检查昨日，已有非空总日记则跳过，除非指定 --force。两者各自有独立的任务锁，随机延迟最多 120 秒。巡检启动后 10 分钟首跑，随后每两小时运行。两个模型任务的 --dry 仅本地统计。

---

## 5. 工具与群聊快捷指令速查

### 桥接层注册的 11 个工具（`dsh-qq-bridge`）

其中 3 个调试工具受 `debugTools` 控制，8 个常驻。注册、功能启用与执行权限分别判断，关闭功能后对应工具仍可能出现在列表中。

| 工具名 | 用途 | 备注 |
|---|---|---|
| `qq_bridge_send` | 直接发文字到当前 QQ 目的地 | `replyMode: 'tool'` 主通道或管理员代发 |
| `qq_bridge_sticker` | 表情包 `save` / `list` / `send` / `update` / `remove` | 支持 `self`/`meme` 分类与入库防垃圾硬闸门 |
| `qq_bridge_transcribe` | 按需转写本轮会话可见的 QQ 语音 | 向 ASR 发送 `fmt=silk`，不接收视频音轨 |
| `qq_bridge_draw` | 文生图 / 图生图（自动带引用图或头像） | 选装，需配 `drawEnabled` + `drawBaseUrl` |
| `qq_bridge_voice` | 发送 TTS 语音条（可选 `mood`） | 选装，需配 `voiceEnabled` + `voiceId` |
| `qq_bridge_poke` | 主动戳一戳指定群友或当前对话者 | 受单轮次数与 BotGuard 静音保护 |
| `qq_bridge_listen` | 管理目的地监听 | off 关闭，无 minutes 时查询，指定分钟数开启，上限 60 分钟 |
| `qq_bridge_status` / `qq_bridge_transport` / `qq_bridge_simulate` | 诊断、连接状态、模拟入站 | 受 `debugTools` 控制 |
| `qq_bridge_napcat` | NapCat 托管 | 常驻，由 `localAdmin(exec)` 守卫 |

### Agent 层注册的工具（`agent.cordis.yml`）

| 工具名 | 来源插件 | 用途 |
|---|---|---|
| `memory_remember` / `memory_recall` | `dsh-qq-memory` | 手动写入/检索群友画像（优先 `memory_store.json` 的 `global` 层） |
| `ask_owner` | `dsh-qq-escalate`（选装） | 遇棘手问题向上求助主 Agent |
| `web_search` / `web_fetch` | `@deepseek-ai/dsh-tool-web` | 查资料、读网页正文 |

### 群聊零 Token 快捷指令（全部过白名单）

| 指令 | 权限 | 作用 |
|---|---|---|
| `#bot`（可由 `statusCommand` 自定义） | 白名单群/人 | 零消耗验活，回在线时长、生图余量、表情包数与监听状态 |
| `/画图 <提示词>` | 白名单群/人 | 绕开主模型直接出图（支持附图/引用图/艾特头像） |
| `/语音 <台词>` | 白名单群/人 | 绕开主模型直接合成并发送语音条 |
| `/拉黑` · `/解黑` · `/黑名单` | 白名单管理员，群内或私聊 | 群内隐藏号码和备注，完整全局名单仅限私聊 |
| `/戳 <@某人/昵称/QQ号> [1~3]` | 白名单管理员，群内或私聊 | 主动戳指定群成员 |
| `/昵称 [列表 \| @某人 新称呼 \| @某人 清除]` | 白名单管理员，群内或私聊 | 群内仅列本群成员、隐藏号码，修改需确认群归属，称呼属于共享画像 |

---

## 6. 渐进式上手路线

- **Level 1**　安装 bridge、compaction、memory 和 dafeiyu 预设，配置 OneBot、白名单与独立会话映射。需要求助时另装 escalate，配置端点与凭据后再取消预设中的求助块注释。
- **Level 2**　配置离线记忆提炼、日记与定时器，先检查数据发送范围，详见 README。
- **Level 3 · 多模态完全体（按需）**：起 `asr/asr_service.py`（听语音）、装 `ffmpeg` + `Pillow`（看动图/视频九宫格）、填 OpenAI 兼容生图与 TTS 密钥（画图 + 语音条）。
- **Level 4 · 拟人化与稳态运维（按需）**：微调 `typoProbability` / `pokeBackProbability` / `botGuardMaxReplies`，配好 `workers/session_audit.py` 与 `session_guard.py` 巡检。

---

## 7. 生产实战踩坑备忘

1. **Cordis 必须按包名建目录，且手工安装用 `- insert:`**：把 `bridge/`、`compaction/`、`memory/`、`escalate/` 拷进 `$PROFILE` 时，目录名必须是 `dsh-qq-bridge`、`dsh-qq-compaction`、`dsh-qq-memory`、`dsh-qq-escalate`；全新手工拷贝安装时 `cordis.patch.yml` 必须通过 `- insert:` 插入 `qq-bridge` 节点，并用 `dsh web --dump-config` 核验无 `not found` 警告。
2. **改动配置后别忘审旧会话**：换模型、改 `agent.cordis.yml` 或增删工具后，务必跑 `workers/session_audit.py`，把旧会话重建并更新 `qq-bridge-groups.json`。
3. **群聊多图防 413 爆请求体**：如果群友爱刷大图或玩生图，务必保持 `maxImagesPerWake` 在 `2~3`，不要设太大。
4. **不要把 `memories.jsonl` 整份塞进跨群 Prompt**：多群运营优先用 Memory V2.5（`memory_store.json` + 桥接按群动态注入），避免跨群串记忆。
5. **给其他机器人进群前先开 BotGuard**：两个群聊 AI 在同一个群里极易互相 `@` 进入无限乒乓循环，务必保持 `botGuardEnabled: true` 并对已知机器人账号提前 `/拉黑`。
6. **严防隐私提交进 Git**：`memories.jsonl`、`memory_store.json`、`chat_journal.jsonl`、`group_recent_tail.json`、`qq-bridge-*.json`、`diary/` 与 `.credentials.yaml` 都包含真实聊天与凭据数据，切勿推送到任何公开仓库。
