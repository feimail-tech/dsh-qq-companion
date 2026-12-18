#!/usr/bin/env python3
"""每日群聊日记生成器：按群各写一篇见闻，再汇总成一篇当天总日记。

素材优先读取 Memory V2 实时流水（chat_journal.jsonl），缺口再从同一群的桥接会话
（session.v3.jsonl.zstd）兜底补齐。对已写日期幂等跳过。

用法：
    python3 workers/daily_diary.py --preset dafeiyu --dry
    python3 workers/daily_diary.py --preset dafeiyu --date 2026-12-17
"""
import argparse
import fcntl
import datetime
import json
import os
import random
import re
import subprocess
import sys
import tempfile
import time
from collections import defaultdict
from pathlib import Path

HEAD = re.compile(r'^\[QQ ·\s*([^\]\n]+)\]\s*([^：:\n]{1,65})[：:]\s*([^\n]*)', re.M)
NOISE = re.compile(r'^（(?:回 QQ|先看一眼你手上的工具|图片会自动|跟人有关的|该记的用|时间别瞎猜|你记得这个号|你认得说话的)')
MAX_LINES_PER_GROUP = 90


def resolve_api_key(env_name):
    return os.environ.get(env_name, '').strip()


def preview_endpoint(url):
    from urllib.parse import urlsplit
    parsed = urlsplit(url)
    return f'{parsed.scheme}://{parsed.netloc.rsplit("@", 1)[-1]}{parsed.path}'


def load_json_dict(path):
    if not path or not os.path.exists(path):
        return {}
    try:
        data = json.load(open(path, encoding='utf-8'))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def read_zstd_text(path):
    try:
        import zstandard as zstd
    except ImportError:
        return ''
    try:
        dctx = zstd.ZstdDecompressor()
        with open(path, 'rb') as fh:
            with dctx.stream_reader(fh) as reader:
                return reader.read().decode('utf-8', 'replace')
    except Exception:
        return ''


def day_range(date_str):
    d = datetime.datetime.strptime(date_str, '%Y-%m-%d')
    start = d.timestamp()
    return start, start + 86400


def collect_day(dsh_home, preset_dir, bot_name, group_alias, start, end, labels=None, stats=None):
    labels = {} if labels is None else labels
    stats = {} if stats is None else stats
    groups_path = Path(dsh_home) / 'qq-bridge-groups.json'
    if not groups_path.exists():
        return {}
    mapping = json.loads(groups_path.read_text(encoding='utf-8'))
    session_groups = {str(sid): str(gid) for gid, sid in mapping.items()}
    per = defaultdict(list)
    indexed = defaultdict(list)
    seen_ids = set()
    covered_minutes = defaultdict(set)

    def clean(value):
        return re.sub(r'\s+', ' ', str(value or '')).strip()

    def name_of(value):
        return clean(re.sub(r'[\u200b-\u200f\u2060-\u206f\ufeff]|[（(]@了你[）)]', '', str(value or '')))

    def add(gid, ts, name, body, source):
        per[gid].append((ts, name, body[:160]))
        indexed[(gid, name, body[:64])].append(ts)
        counts = stats.setdefault(gid, {'journal': 0, 'session': 0})
        counts[source] += 1

    journal = Path(preset_dir) / 'chat_journal.jsonl'
    if journal.exists():
        with journal.open(encoding='utf-8') as fh:
            for line in fh:
                try:
                    row = json.loads(line)
                    ts = float(row['at']) / 1000
                    gid = str(row['groupId'])
                except (ValueError, TypeError, KeyError):
                    continue
                if gid not in mapping or not start <= ts < end:
                    continue
                name = bot_name if row.get('isSelf') else name_of(row.get('name') or row.get('uid'))
                body = clean(row.get('text'))
                if not name or not body:
                    continue
                ident = (gid, str(row['messageId'])) if row.get('messageId') is not None else (gid, ts, name, body)
                if ident in seen_ids:
                    continue
                seen_ids.add(ident)
                if row.get('groupName'):
                    labels[gid] = clean(row['groupName'])
                covered_minutes[gid].add(int(ts // 60))
                add(gid, ts, name, body, 'journal')

    known_names = defaultdict(set)
    for gid in mapping:
        for label in (labels.get(gid), group_alias.get(gid), '群 ' + gid, gid):
            if label:
                known_names[label].add(gid)

    for path in Path(dsh_home, 'sessions').glob('*/session-*/session.v3.jsonl.zstd'):
        if path.stat().st_mtime < start:
            continue
        bound = session_groups.get(path.parent.name)
        for line in read_zstd_text(path).splitlines():
            try:
                row = json.loads(line)
                if row.get('type') != 'user/message':
                    continue
                ts = float(row.get('time') or row.get('at') or 0)
                if ts > 1e12:
                    ts /= 1000
                if not start <= ts < end:
                    continue
                msg = row.get('data', {})
                msg = msg.get('message', msg)
                src = msg.get('source') or {}
                if not (src.get('kind') == 'plugin:dsh-qq-bridge' or
                        (src.get('kind') == 'plugin' and src.get('plugin') == 'qq-bridge')):
                    continue
                blocks = msg.get('content', [])
                text = ''.join(b.get('text', '') for b in blocks if b.get('type') == 'text') if isinstance(blocks, list) else str(blocks)
            except (ValueError, AttributeError, TypeError):
                continue
            match = HEAD.search(text)
            if not match or match[1].strip() == '私聊':
                continue
            label = match[1].strip()
            candidates = known_names.get(label, set())
            if bound and candidates and bound not in candidates:
                continue
            gid = bound or (next(iter(candidates)) if len(candidates) == 1 else None)
            if not gid:
                continue
            name, body = name_of(match[2]), clean(match[3])
            if not name or not body or NOISE.match(body):
                continue
            times = indexed[(gid, name, body[:64])]
            match_at = min(times, key=lambda t: abs(t - ts), default=None)
            if match_at is not None and abs(match_at - ts) <= 300:
                times.remove(match_at)
                continue
            if int(ts // 60) in covered_minutes[gid]:
                continue
            add(gid, ts, name, body, 'session')
            indexed[(gid, name, body[:64])].pop()
            labels.setdefault(gid, label)
    return {gid: [(name, body) for _, name, body in sorted(rows, key=lambda r: r[0])] for gid, rows in per.items()}


def write_diary(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = None
    try:
        with tempfile.NamedTemporaryFile('w', dir=os.path.dirname(path), encoding='utf-8', delete=False) as fh:
            tmp = fh.name
            fh.write(text)
        os.replace(tmp, path)
    finally:
        if tmp and os.path.exists(tmp):
            os.unlink(tmp)


def sample(lines, limit):
    if len(lines) <= limit:
        return lines
    head = lines[: limit // 3]
    tail = lines[-(limit // 3):]
    mid_pool = lines[limit // 3: -(limit // 3)]
    random.shuffle(mid_pool)
    return head + mid_pool[: limit - len(head) - len(tail)] + tail


def call_model(api_base, ak, model, prompt, max_tokens=1200, retries=2):
    body = json.dumps({
        'model': model,
        'messages': [{'role': 'user', 'content': prompt}],
        'max_tokens': max_tokens,
        'temperature': 0.8,
    }, ensure_ascii=False).encode('utf-8')
    body_path = None
    cfg_path = None
    try:
        with tempfile.NamedTemporaryFile('wb', suffix='.json', delete=False) as tf:
            tf.write(body)
            body_path = tf.name
        with tempfile.NamedTemporaryFile('w', suffix='.cfg', delete=False, encoding='utf-8') as cf:
            os.chmod(cf.name, 0o600)
            cf.write(f'header = "Authorization: Bearer {ak}"\n')
            cf.write('header = "Content-Type: application/json"\n')
            cfg_path = cf.name
        r = subprocess.run([
            'curl', '-sS', '-m', '150',
            '-K', cfg_path,
            '--data-binary', f'@{body_path}',
            api_base,
        ], capture_output=True, timeout=180)
        out = r.stdout.decode('utf-8', 'replace')
        if not out.strip():
            return None, f'空响应 {r.stderr.decode("utf-8", "replace")[:100]}'
        data = json.loads(out)
        if 'error' in data:
            return None, f'API error: {data["error"]}'
        choice = data['choices'][0]
        text = (choice['message'].get('content') or '').strip()
        if not text:
            if retries > 0:
                return call_model(api_base, ak, model, prompt, max_tokens=max_tokens * 2, retries=retries - 1)
            return None, f'正文空 finish={choice.get("finish_reason")}'
        return text, None
    except Exception as exc:
        return None, str(exc)
    finally:
        for p in (body_path, cfg_path):
            if p:
                try:
                    os.unlink(p)
                except OSError:
                    pass


def safe_filename(name):
    return re.sub(r'[\\/:*?"<>|\s]+', '_', str(name or 'group')).strip('_') or 'group'


def main():
    ap = argparse.ArgumentParser(description='为 QQ 群机器人生成分群见闻与每日总日记')
    ap.add_argument('--dsh-home', default=os.environ.get('DSH_HOME') or os.path.expanduser('~/.dsh'))
    ap.add_argument('--preset', default=os.environ.get('QQ_PRESET') or 'dafeiyu')
    ap.add_argument('--bot-name', default=os.environ.get('QQ_BOT_NAME') or '大肥鱼')
    ap.add_argument('--persona-hint', default=os.environ.get('QQ_PERSONA_HINT') or '一个爱插话、嘴硬心软的群聊常驻机器人')
    ap.add_argument('--group-names-file', default='', help='可选 JSON：{ "群号": "群称呼" }')
    ap.add_argument('--api-base', default=os.environ.get('LLM_API_BASE') or 'https://api.deepseek.com/v1/chat/completions')
    ap.add_argument('--api-key-env', default='LLM_API_KEY')
    ap.add_argument('--model', default=os.environ.get('LLM_MODEL') or 'deepseek-chat')
    ap.add_argument('--date', default=time.strftime('%Y-%m-%d', time.localtime(time.time() - 86400)))
    ap.add_argument('--today', action='store_true', help='改为写今天（调试用）')
    ap.add_argument('--dry', action='store_true', help='仅本地统计，不联网、不写文件')
    ap.add_argument('--force', action='store_true', help='当天日记已存在时强制重写')
    args = ap.parse_args()
    if args.today:
        args.date = time.strftime('%Y-%m-%d')

    preset_dir = os.path.join(args.dsh_home, '.agent-presets', args.preset)
    diary_dir = os.path.join(preset_dir, 'diary')
    existing_overall = os.path.join(diary_dir, f'{args.date}.md')
    ak = '' if args.dry else resolve_api_key(args.api_key_env)
    if not args.dry and not ak:
        ap.error(f'请设置指定的凭据环境变量 {args.api_key_env}')
    if args.dry:
        return generate(args, preset_dir, diary_dir, existing_overall, ak)
    os.makedirs(preset_dir, exist_ok=True)
    with open(os.path.join(preset_dir, '.daily-diary.lock'), 'a', encoding='utf-8') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print('已有日记任务运行，本次跳过。')
            return 0
        return generate(args, preset_dir, diary_dir, existing_overall, ak)


def generate(args, preset_dir, diary_dir, existing_overall, ak):
    if not args.dry and not args.force and os.path.isfile(existing_overall) and os.path.getsize(existing_overall) > 0:
        print(f'{args.date} 日记已存在（{existing_overall}），跳过。')
        return 0

    group_alias = {str(k): str(v) for k, v in load_json_dict(args.group_names_file).items()}
    start, end = day_range(args.date)
    labels, stats = {}, {}
    per = collect_day(args.dsh_home, preset_dir, args.bot_name, group_alias, start, end, labels, stats)
    if args.dry:
        print(f'本地预览 | {args.date} | 群数 {len(per)} | 消息 {sum(map(len, per.values()))}')
        print(f'实际运行端点 {preview_endpoint(args.api_base)} | 群名、昵称、聊天节选、人格与分群日记')
        for i, rows in enumerate(per.values(), 1):
            print(f'分组 {i}: {len(rows)} 条')
        return 0
    for gid, counts in sorted(stats.items()):
        print(f"  {labels.get(gid, gid)}：流水 {counts['journal']}，会话补 {counts['session']}")
    if not per:
        print(f'{args.date} 没有聊天记录，不写日记。')
        return 0

    per_group_md = {}
    for group, lines in sorted(per.items(), key=lambda kv: -len(kv[1])):
        if len(lines) < 8:
            print(f'  {group_alias.get(group, group)}: 只有 {len(lines)} 条，太冷清，跳过')
            continue
        alias = labels.get(group) or group_alias.get(group, f'群 {group}')
        picked = sample(lines, MAX_LINES_PER_GROUP)
        chat = '\n'.join(f'{n}：{t}' for n, t in picked)
        prompt = (
            f'下面是 QQ 群「{alias}」在 {args.date} 这一天的聊天记录（节选，共 {len(lines)} 条）。\n'
            f'你在群里叫「{args.bot_name}」，人设是：{args.persona_hint}。\n\n'
            f'{chat}\n\n'
            '请用**第一人称**写一段今天的群日记，180 字以内，中文。\n'
            '要求：\n'
            '- 像真人在日记本上随手写的那样，可以散、可以跳，别写成会议总结\n'
            '- 写具体的事和人（谁说了什么、什么梗最好笑），别用「大家聊得很开心」这种空话\n'
            '- 可以带一点你自己的情绪和吐槽\n'
            '- 不要提「聊天记录」「节选」这类词，不要说你在总结，也不要写 [QQ] 或 [/QQ] 标记\n'
            '只输出日记正文。'
        )
        text, err = call_model(args.api_base, ak, args.model, prompt)
        if err or not text or not text.strip():
            print(f'  {alias}：生成失败（{err}），本次保留原日记')
            return 1
        text = re.sub(r'\[/?QQ\]', '', text).strip()
        per_group_md[group] = (alias, text)
        print(f'  {alias}: {len(lines)} 条 → {len(text)} 字')

    if not per_group_md:
        print('没有写成的日记。')
        return 0

    joined = '\n\n'.join(f'【{alias}】\n{t}' for alias, t in per_group_md.values())
    prompt = (
        f'下面是你在同一天（{args.date}）给不同 QQ 群写的日记片段。\n\n{joined}\n\n'
        '请合成**一篇**当天总日记，第一人称，300 字以内，中文。\n'
        '要求：挑最有意思的几件事写，不用覆盖每个群；保留原来的鲜活细节和你的情绪，别写成分点总结；不要输出 [QQ] 或 [/QQ] 标记。\n'
        '只输出日记正文。'
    )
    overall, err = call_model(args.api_base, ak, args.model, prompt, max_tokens=1500)
    if err or not overall or not overall.strip():
        print(f'  总篇生成失败（{err}），本次保留原日记。')
        return 1
    overall = re.sub(r'\[/?QQ\]', '', overall).strip()

    for _, (alias, t) in per_group_md.items():
        path = os.path.join(diary_dir, f'{args.date}-{safe_filename(alias)}.md')
        write_diary(path, f'# {args.date} · {alias}\n\n{t}\n')
    write_diary(existing_overall, f'# {args.date}\n\n{overall}\n')
    print(f'已写入 {diary_dir}/{args.date}.md 及 {len(per_group_md)} 篇分群见闻。')
    return 0


if __name__ == '__main__':
    sys.exit(main())
