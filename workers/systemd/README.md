# systemd 用户任务

适用 Linux 或启用 systemd 且用户管理器可用的 WSL2。先在本地副本替换所有 <REPO_DIR> 与 <YOUR_VENV>，两者都用绝对路径。ASR 使用虚拟环境，其他任务默认 /usr/bin/python3，请让对应解释器能导入所需依赖。模板默认使用用户目录下的 .dsh，自定义 DSH_HOME 时也要调整巡检服务的 Environment 和两份 EnvironmentFile 路径。

在仓库外的 ~/.dsh/workers.env 按行填写，限制为本人可读写。以下仅为格式示例，替换每个占位值，不写 export。QQ_FAMILY_UIDS 还需同步给 DSH 进程。密钥只读指定变量。启用前阅读主 README 中的聊天数据发送范围，先用 --dry 本地检查。

~~~ini
LLM_API_BASE=<完整模型请求地址>
LLM_API_KEY=<在本机填写>
LLM_MODEL=<模型名>
QQ_FAMILY_UIDS=<逗号分隔的成员标识>
~~~

只复制准备启用的服务及对应定时器。以下示例启用离线任务，ASR 可另行启用。

~~~sh
mkdir -p ~/.config/systemd/user
cp workers/systemd/*.service workers/systemd/*.timer ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now dsh-qq-memory.timer dsh-qq-diary.timer dsh-qq-session-guard.timer
# 可选
systemctl --user enable --now dsh-qq-asr.service
~~~

- Persistent=false 不补跑离线期间的日程。记忆和日记按本地时区各计划两次，随机延迟最多 120 秒。
- 记忆 12:15、20:00，.memory-mine.lock 防止任务重叠，lastMinedAt 水位避免重复累计互动。写入时另取 .memory_store.lock 合并在线变化，模型推理不占用此共享锁。
- 日记 12:30、20:15，.daily-diary.lock 保护全程。昨日已有非空总日记时跳过，--force 可重做。
- 巡检启动 10 分钟后首次运行，随后每两小时检查。默认只输出到日志，不发外部通知。
