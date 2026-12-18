#!/usr/bin/env python3
"""QQ 群会话长度守卫：巡检各群会话的轮数与事件总量，超阈值时输出或回调通知。

用法：
    python3 workers/session_guard.py
    python3 workers/session_guard.py --turn-limit 120 --event-limit 1500
    python3 workers/session_guard.py --notify-cmd 'my-notify-tool "{msg}"'
"""
import argparse
import glob
import json
import os
import shlex
import subprocess
import sys
import time


def read_session(path):
    try:
        import zstandard as zstd
    except ImportError:
        return None
    try:
        dctx = zstd.ZstdDecompressor()
        with open(path, 'rb') as fh:
            with dctx.stream_reader(fh) as reader:
                data = reader.read().decode('utf-8', 'replace')
    except Exception:
        return None
    turns = 0
    events = 0
    last_ts = 0.0
    for line in data.splitlines():
        line = line.strip()
        if not line:
            continue
        events += 1
        try:
            row = json.loads(line)
        except Exception:
            continue
        if row.get('type') == 'turn/start':
            turns += 1
            ts = row.get('time') or row.get('at') or 0
            try:
                ts_f = float(ts)
                last_ts = max(last_ts, ts_f / 1000 if ts_f > 1e12 else ts_f)
            except Exception:
                pass
    return {'turns': turns, 'events': events, 'last': last_ts}


def load_json(path):
    try:
        with open(path, encoding='utf-8') as fh:
            return json.load(fh)
    except Exception:
        return {}


def save_json(path, obj):
    try:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, 'w', encoding='utf-8') as fh:
            json.dump(obj, fh, ensure_ascii=False, indent=2)
    except Exception:
        pass


def main():
    ap = argparse.ArgumentParser(description='检查 QQ 群 DSH 会话是否过长')
    ap.add_argument('--dsh-home', default=os.environ.get('DSH_HOME') or os.path.expanduser('~/.dsh'))
    ap.add_argument('--state-file', default='', help='静音防刷状态文件路径（留空落在 DSH_HOME 下）')
    ap.add_argument('--group-names-file', default='', help='可选 JSON：{ "群号": "群别名" }')
    ap.add_argument('--turn-limit', type=int, default=120, help='轮数上限（默认 120）')
    ap.add_argument('--event-limit', type=int, default=1500, help='事件总数上限（默认 1500）')
    ap.add_argument('--quiet-hours', type=float, default=12, help='同群提醒冷却小时数（默认 12）')
    ap.add_argument('--notify-cmd', default='', help='可选通知命令（将消息通过 stdin 传入，避免 shell 注入）')
    ap.add_argument('--dry', action='store_true', help='本地只读检查，不执行外部通知')
    args = ap.parse_args()

    groups_path = os.path.join(args.dsh_home, 'qq-bridge-groups.json')
    state_path = args.state_file or os.path.join(args.dsh_home, 'qq-session-guard.state.json')
    aliases = load_json(args.group_names_file) if args.group_names_file else {}

    mapping = load_json(groups_path)
    if not mapping:
        print(f'!! 读不到有效的 {groups_path}')
        return 1

    files = glob.glob(os.path.join(args.dsh_home, 'sessions', '*', 'session-*', 'session.v3.jsonl.zstd'))
    by_sid = {os.path.basename(os.path.dirname(f)): f for f in files}
    st = load_json(state_path)
    hot = []
    now = time.time()

    for group, sid in sorted(mapping.items()):
        path = by_sid.get(sid)
        alias = str(aliases.get(str(group)) or f'群 {group}')
        if not path:
            print(f'  {alias}: 会话文件不存在（{str(sid)[:20]}…）')
            continue
        info = read_session(path)
        if info is None:
            print(f'  {alias}: 读不出来（请确认已安装 python3-zstandard）')
            continue
        need = info['turns'] >= args.turn_limit or info['events'] >= args.event_limit
        flag = '建议重开或压缩' if need else '正常'
        print(f'  {alias}: {info["turns"]} 轮 / {info["events"]} 事件  [{flag}]')
        if not need:
            continue
        last_notice = float(st.get(str(group), 0) or 0)
        if now - last_notice < args.quiet_hours * 3600:
            print(f'      （{args.quiet_hours:g} 小时内已提醒过，跳过）')
            continue
        hot.append((str(group), alias, info))

    if not hot:
        return 0

    lines = [f'· {alias}：{info["turns"]} 轮 / {info["events"]} 事件' for _, alias, info in hot]
    msg = (
        '[DSH QQ 会话巡检] 以下群会话已达到长度阈值：\n'
        + '\n'.join(lines)
        + '\n\n若未开启自动压缩，建议重建会话并更新 qq-bridge-groups.json（人物画像与小黑板不受影响）。'
    )
    print('\n' + msg)

    if args.notify_cmd and not args.dry:
        try:
            cmd = shlex.split(args.notify_cmd)
            subprocess.run(cmd, input=msg.encode('utf-8'), timeout=90, check=True)
            for group, _, _ in hot:
                st[group] = now
            save_json(state_path, st)
            print('\n（已触发通知命令）')
        except Exception as exc:
            print(f'\n!! 通知失败：{exc}')
            return 1
    else:
        print('\n（仅输出检查结果；如需外部告警请传 --notify-cmd）')
    return 0


if __name__ == '__main__':
    sys.exit(main())
