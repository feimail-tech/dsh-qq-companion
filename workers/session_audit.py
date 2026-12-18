#!/usr/bin/env python3
"""审计 DSH 会话的 provider / model / 工具数 / 事件量，标出「配置过期」的会话。

为什么要它：DSH 会话在创建那一刻会把 provider、model、system prompt 与工具集一起快照下来。
改完 settings.yaml / cordis.patch.yml / preset 后，老会话仍按老快照运行——重建后更新
qq-bridge-groups.json 才会生效。

用法：
    python3 workers/session_audit.py
    python3 workers/session_audit.py --stale
    python3 workers/session_audit.py --expected-tools 14
"""
import argparse
import glob
import json
import os
import sys
import time


def wanted_model(settings_path):
    """读取当前 settings.yaml 里的 agent-default-model。"""
    try:
        lines = open(settings_path, encoding='utf-8').read().splitlines()
    except OSError:
        return None, None
    prov = model = None
    in_block = False
    for line in lines:
        if line.startswith('agent-default-model:'):
            in_block = True
            continue
        if in_block:
            if line and not line.startswith((' ', '\t', '#')):
                break
            s = line.strip()
            if s.startswith('#'):
                continue
            if s.startswith('provider:'):
                prov = s.split(':', 1)[1].strip()
            elif s.startswith('model:'):
                model = s.split(':', 1)[1].strip()
    return prov, model


def group_map(groups_path):
    try:
        raw = json.load(open(groups_path, encoding='utf-8'))
        return {str(v): str(k) for k, v in raw.items()}
    except Exception:
        return {}


def read_session(path):
    """流式解压追加写的多帧 zstd 会话日志。"""
    try:
        import zstandard as zstd
    except ImportError:
        return None, 'need python3-zstandard (pip install zstandard)'
    dctx = zstd.ZstdDecompressor()
    try:
        with open(path, 'rb') as fh:
            with dctx.stream_reader(fh) as reader:
                data = reader.read().decode('utf-8', 'replace')
    except Exception as exc:
        return None, str(exc)

    provider = model = None
    tools = None
    events = 0
    last_user = ''
    for line in data.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            row = json.loads(line)
        except Exception:
            continue
        events += 1
        typ = row.get('type')
        if typ == 'request/context':
            d = row.get('data') or {}
            provider, model = d.get('provider'), d.get('model')
        elif typ == 'request/header':
            hdr = (row.get('data') or {}).get('header') or {}
            tools = len(hdr.get('tools') or [])
            cfg = hdr.get('config') or {}
            if cfg.get('provider'):
                provider = cfg.get('provider')
            if cfg.get('model'):
                model = cfg.get('model')
        elif typ == 'user/message' and not last_user:
            txt = str((row.get('data') or {}).get('content') or '')
            last_user = txt.replace('\n', ' ')[:50]
    return {
        'provider': provider,
        'model': model,
        'tools': tools,
        'events': events,
        'preview': last_user,
    }, None


def main():
    ap = argparse.ArgumentParser(description='审计 DSH 会话快照是否与当前配置一致')
    ap.add_argument('--dsh-home', default=os.environ.get('DSH_HOME') or os.path.expanduser('~/.dsh'))
    ap.add_argument('--expected-tools', type=int, default=0, help='期望的工具数（>0 时校验是否掉工具）')
    ap.add_argument('--stale', action='store_true', help='只显示配置过期的会话')
    ap.add_argument('--mapped-only', action='store_true', help='只检查 qq-bridge-groups.json 中已映射的群会话')
    ap.add_argument('--dry', action='store_true', help='本地只读检查，不执行外部通知')
    args = ap.parse_args()

    settings_path = os.path.join(args.dsh_home, 'settings.yaml')
    groups_path = os.path.join(args.dsh_home, 'qq-bridge-groups.json')

    want_prov, want_model = wanted_model(settings_path)
    gmap = group_map(groups_path)
    print(f'DSH_HOME: {args.dsh_home}')
    print(f'期望配置: provider={want_prov} model={want_model}' + (f' expected_tools={args.expected_tools}' if args.expected_tools > 0 else ''))
    if not want_prov:
        print('!! 读不到 settings.yaml 的 agent-default-model')
    print()

    files = glob.glob(os.path.join(args.dsh_home, 'sessions', '*', 'session-*', 'session.v3.jsonl.zstd'))
    rows = []
    for f in files:
        sid = os.path.basename(os.path.dirname(f))
        if args.mapped_only and sid not in gmap:
            continue
        info, err = read_session(f)
        if err:
            rows.append({'sid': sid, 'err': err})
            continue
        info['sid'] = sid
        info['mtime'] = os.path.getmtime(f)
        info['group'] = gmap.get(sid, '')
        rows.append(info)

    rows.sort(key=lambda r: r.get('mtime', 0), reverse=True)
    stale = []
    for r in rows:
        if r.get('err'):
            print(f'{r["sid"]}  读取失败: {r["err"]}')
            continue
        tools_ok = (args.expected_tools <= 0) or (r['tools'] == args.expected_tools)
        model_ok = (not want_prov) or (r['provider'] == want_prov and r['model'] == want_model)
        fresh = model_ok and tools_ok
        if not fresh:
            stale.append(r)
        if args.stale and fresh:
            continue
        when = time.strftime('%m-%d %H:%M', time.localtime(r['mtime']))
        tag = 'OK  ' if fresh else '旧  '
        grp = f' 群={r["group"]}' if r['group'] else ''
        warn = ''
        if args.expected_tools > 0 and r['tools'] is not None and r['tools'] != args.expected_tools:
            warn = f'  !! 工具数={r["tools"]}（期望 {args.expected_tools}）'
        print(f'{tag} {r["sid"][:30]}  {when}  {r["provider"]}/{r["model"]}  '
              f'工具={r["tools"]}  事件={r["events"]}{grp}{warn}')
        if not fresh and r['preview']:
            print(f'       └ {r["preview"]}')

    print()
    if stale:
        print(f'有 {len(stale)} 条会话与当前配置不一致，改过 preset/工具/模型后建议重建：')
        for r in stale:
            grp = f'（群 {r["group"]}）' if r['group'] else ''
            print(f'  - {r["sid"]}{grp}')
        print('\n重建后记得把新 sessionId 写回 qq-bridge-groups.json 或 cordis.patch.yml 的 targetSessionId。')
    else:
        print('所有检查到的会话均与当前配置一致。')
    return 0


if __name__ == '__main__':
    sys.exit(main())
