#!/usr/bin/env python3
"""Periodic Memory V2.5 distiller for dsh-qq-companion.

Dual-source collection:
  1. Primary: <DSH_HOME>/.agent-presets/<preset>/chat_journal.jsonl
  2. Fallback: <DSH_HOME>/sessions/*/*/session.v3.jsonl.zstd

Two-stage fixed-capacity overwrite on memory_store.json:
  - Stage 1: Refresh active group blackboards (hotTopics <= 3, recentSummary <= 90, regularUids Top 10)
  - Stage 2: Merge/update person cards (global.trait <= 65, byGroup[gid].recent <= 65, avoid <= 35, callName)
             preserving locked=True global.relation, with a short shared flock and three-way merge.

Usage:
  python3 workers/memory_mine.py --preset dafeiyu --hours 26 --min-msgs 5 --dry
  python3 workers/memory_mine.py --preset dafeiyu --hours 26 --min-msgs 5 --write
"""
import argparse
import copy
import datetime
import fcntl
import glob
import json
import os
import re
import subprocess
import sys
import tempfile
import time
from collections import Counter, defaultdict

MIN_GROUP_MSGS = 8
MAX_PERSON_UPDATES = 15
MAX_MSGS_PER_PERSON = 15
MAX_CHARS_PER_PERSON = 2200
MAX_GROUP_SAMPLE = 60
MAX_GROUP_CHARS = 5000

HEAD = re.compile(r'^\[QQ ·\s*(?:群\s*)?([^\]]+?)\]\s*([^：:\n]{1,40})[：:]\s*(.+)', re.M | re.S)
DIGEST_BLOCK_RE = re.compile(r'\[QQ 未唤醒期间聊天记录[^\]]*\]\n(.*?)\n\[记录结束\]', re.S)
DIGEST_LINE_RE = re.compile(r'^([^@:\n]{1,40})@([^:\n]+?):\s*(.*)$')
KNOWN_UID_V1_RE = re.compile(r'（你记得这个号\s*(\d{5,15})(?:（([^）\n]+)）)?：')
KNOWN_UID_V2_RE = re.compile(r'（你认得说话的\s*([^（\n]+)（(\d{5,15})）：')
INBOUND_TAIL_SPLIT_RE = re.compile(
    r'\n（(?:你记得这个号|你认得说话的|话里提到的|本群近况小抄|回群放进|回 QQ：|看到\[|她刚刚|先看一眼|图片会自动|跟人有关的|该记的用|时间别瞎猜)'
)
PLACEHOLDER_ONLY_RE = re.compile(
    r'^(?:\[(?:图片|视频|语音|戳一戳|合并转发|表情\d*|文件[^\]]*|引用[^\]]*)\](?:（未描述）)?\s*)+$'
)
QUOTE_PREFIX_RE = re.compile(r'^\[引用[^\]]*\]\s*')
IMAGE_TAG_RE = re.compile(r'^\[图片#[0-9a-fA-F]+\](?:（[^）]*）)?[：:]\s*')

BASE_CALL_NAME_STOPWORDS = {
    '群主', '管理', '管理员', '机器人', '大家', '有人', '测试', '助手',
    '姐姐', '哥哥', '未知', '群友', '网友', '大佬', '无', '暂无', 'none', 'null',
}


def resolve_api_key(env_name):
    return os.environ.get(env_name, '').strip()


def preview_endpoint(url):
    from urllib.parse import urlsplit
    parsed = urlsplit(url)
    return f'{parsed.scheme}://{parsed.netloc.rsplit("@", 1)[-1]}{parsed.path}'


def clean_name(val):
    t = re.sub(r'[\x00-\x1f\x7f\u200b-\u200f\u202a-\u202e\u2060-\u206f\ufeff]+', ' ', str(val or ''))
    t = re.sub(r'[（(]@了你[）)]', '', t)
    return re.sub(r'\s+', ' ', t).strip()


def norm_key(val):
    t = clean_name(val)
    t = re.sub(r'^[`~!@#$%^&*()\-_=+\[\]{};:\'",.<>/?\\|·~！￥…（）—【】、；：‘’“”，。《》？\s]+', '', t)
    t = re.sub(r'[`~!@#$%^&*()\-_=+\[\]{};:\'",.<>/?\\|·~！￥…（）—【】、；：‘’“”，。《》？\s]+$', '', t)
    return t.strip().lower()


def clean_chat_text(val):
    t = str(val or '')
    t = re.sub(r'\[/?QQ\]', ' ', t, flags=re.I)
    t = re.sub(r'[（(]@了你[）)]', '', t)
    t = re.sub(r'[\x00-\x1f\x7f\u200b-\u200f\u202a-\u202e\u2060-\u206f\ufeff]+', ' ', t)
    return re.sub(r'\s+', ' ', t).strip()


def clip_chars(val, max_len):
    s = clean_chat_text(val)
    if len(s) <= max_len:
        return s
    cut = s[:max_len]
    for sep in ('。', '；', '，', '、', ' '):
        idx = cut.rfind(sep)
        if idx >= max_len // 2:
            return cut[:idx].rstrip(' ，、；。')
    return cut.rstrip(' ，、；')


def family_ids(explicit):
    return {u.strip() for u in (explicit + ',' + os.environ.get('QQ_FAMILY_UIDS', '')).split(',') if u.strip()}


def compute_familiarity(interactions, is_locked=False, uid='', family_uids=None):
    if is_locked or (family_uids and str(uid) in family_uids):
        return '自家人'
    n = int(interactions or 0)
    if n >= 100:
        return '铁杆熟人'
    if n >= 30:
        return '熟人'
    if n >= 8:
        return '眼熟'
    return '新面孔'


def sanitize_call_name(val, stopwords):
    s = clean_name(val)
    s = re.sub(r'[「」『』<>《》\[\]()（）【】"\'\s]+', '', s)
    if not s or len(s) < 2 or len(s) > 8:
        return ''
    if re.fullmatch(r'\d+', s):
        return ''
    if s.lower() in stopwords:
        return ''
    return s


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


def load_store(store_path):
    try:
        with open(store_path, encoding='utf-8') as fh:
            data = json.load(fh)
    except FileNotFoundError:
        return {'version': 2, 'updatedAt': '', 'groups': {}, 'people': {}}
    if not isinstance(data, dict) or data.get('version') != 2 or not all(
            isinstance(data.get(key), dict) for key in ('groups', 'people')):
        raise ValueError('memory_store.json 的版本、群或人物字段损坏')
    return data


def load_json_dict(path):
    if not path or not os.path.exists(path):
        return {}
    try:
        data = json.load(open(path, encoding='utf-8'))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def load_whitelist(groups_path, group_names, store):
    whitelist = {}
    if os.path.exists(groups_path):
        try:
            raw = json.load(open(groups_path, encoding='utf-8'))
            for gid, sid in raw.items():
                whitelist[str(gid).strip()] = str(sid).strip()
        except Exception:
            pass
    if not whitelist:
        for g in group_names:
            whitelist[str(g)] = ''

    gname_to_gid = {}
    for gid, name in group_names.items():
        if gid in whitelist and name:
            gname_to_gid[clean_name(name)] = gid
    for gid, gobj in (store.get('groups') or {}).items():
        if gid in whitelist and isinstance(gobj, dict) and gobj.get('name'):
            gname_to_gid[clean_name(gobj['name'])] = gid
    return whitelist, gname_to_gid


def build_nick_index(store, state_path, self_uid):
    nick_to_uid = defaultdict(Counter)

    def add_pair(uid, name):
        u = str(uid or '').strip()
        n = clean_name(name)
        if not re.fullmatch(r'\d{5,15}', u) or (self_uid and u == self_uid):
            return
        if not n or re.fullmatch(r'\d{5,15}', n):
            return
        nk = norm_key(n)
        if nk:
            nick_to_uid[nk][u] += 1

    for pk, p in (store.get('people') or {}).items():
        if not isinstance(p, dict):
            continue
        uid = str(p.get('uid') or pk)
        if not re.fullmatch(r'\d{5,15}', uid):
            continue
        add_pair(uid, p.get('callName'))
        add_pair(uid, p.get('primaryName'))
        for a in p.get('aliases') or []:
            add_pair(uid, a)
        for bg in (p.get('byGroup') or {}).values():
            if isinstance(bg, dict):
                add_pair(uid, bg.get('cardName'))

    if os.path.exists(state_path):
        try:
            st = json.load(open(state_path, encoding='utf-8'))
            for m in st.get('buffer') or []:
                add_pair(m.get('userId'), m.get('nickname'))
        except Exception:
            pass
    return nick_to_uid


def resolve_person_key(uid, name, nick_to_uid):
    u = str(uid or '').strip()
    if re.fullmatch(r'\d{5,15}', u):
        return u
    nk = norm_key(name)
    if nk and nk in nick_to_uid:
        return nick_to_uid[nk].most_common(1)[0][0]
    if u.startswith('nick:'):
        return u
    return f'nick:{nk}' if nk else ''


def collect_from_journal(journal_path, cutoff_ms, whitelist, gname_to_gid, nick_to_uid, self_uid):
    per_group = defaultdict(list)
    earliest_ms = {}
    if not os.path.exists(journal_path):
        return per_group, earliest_ms

    with open(journal_path, encoding='utf-8') as fh:
        for line in fh:
            s = line.strip()
            if not s:
                continue
            try:
                row = json.loads(s)
            except Exception:
                continue
            gid = str(row.get('groupId') or '').strip()
            if gid not in whitelist:
                continue
            gname = clean_name(row.get('groupName') or '')
            if gname:
                gname_to_gid.setdefault(gname, gid)
            try:
                at_ms = int(float(row.get('at') or 0))
            except Exception:
                continue
            if at_ms < cutoff_ms:
                continue
            if gid not in earliest_ms or at_ms < earliest_ms[gid]:
                earliest_ms[gid] = at_ms
            uid = str(row.get('uid') or '').strip()
            name = clean_name(row.get('name') or '') or uid
            is_self = bool(row.get('isSelf')) or (bool(self_uid) and uid == self_uid)
            txt = clean_chat_text(row.get('text') or '')
            if not txt:
                continue
            if re.fullmatch(r'\d{5,15}', uid) and not is_self and name:
                nk = norm_key(name)
                if nk:
                    nick_to_uid[nk][uid] += 1
            per_group[gid].append({
                'at': at_ms,
                'gid': gid,
                'uid': uid if is_self else resolve_person_key(uid, name, nick_to_uid),
                'name': name,
                'text': txt,
                'isSelf': is_self,
            })
    return per_group, earliest_ms


def resolve_gid_from_where(where, whitelist, gname_to_gid):
    w = clean_name(where)
    if not w:
        return None
    if w in whitelist:
        return w
    return gname_to_gid.get(w)


def collect_from_zstd(dsh_home, cutoff_ms, whitelist, gname_to_gid, nick_to_uid, journal_earliest, self_uid, bot_name):
    sid_to_gid = {sid: gid for gid, sid in whitelist.items() if sid}
    per_group = defaultdict(list)
    files = glob.glob(os.path.join(dsh_home, 'sessions', '*', 'session-*', 'session.v3.jsonl.zstd'))
    for path in sorted(files, key=os.path.getmtime):
        sid = os.path.basename(os.path.dirname(path))
        session_gid = sid_to_gid.get(sid)
        raw_text = read_zstd_text(path)
        if not raw_text:
            continue
        for line in raw_text.splitlines():
            s = line.strip()
            if not s:
                continue
            try:
                row = json.loads(s)
            except Exception:
                continue
            typ = row.get('type')
            ts_raw = row.get('time') or row.get('at') or 0
            try:
                ts_f = float(ts_raw)
                ts_ms = int(ts_f if ts_f > 1e12 else ts_f * 1000)
            except Exception:
                continue
            if ts_ms < cutoff_ms:
                continue
            data = row.get('data') or {}

            if typ == 'user/message':
                content = data.get('content')
                if isinstance(content, list):
                    content = ''.join(str(x.get('text') or '') for x in content if isinstance(x, dict))
                text = str(content or '')

                hint_uids = []
                for m in KNOWN_UID_V1_RE.finditer(text):
                    u, n = m.group(1), clean_name(m.group(2) or '')
                    hint_uids.append(u)
                    if n and u != self_uid and not re.fullmatch(r'\d{5,15}', n):
                        nk = norm_key(n)
                        if nk:
                            nick_to_uid[nk][u] += 1
                for m in KNOWN_UID_V2_RE.finditer(text):
                    n, u = clean_name(m.group(1)), m.group(2)
                    hint_uids.append(u)
                    if n and u != self_uid and not re.fullmatch(r'\d{5,15}', n):
                        nk = norm_key(n)
                        if nk:
                            nick_to_uid[nk][u] += 1

                mh = HEAD.search(text)
                cur_gid = None
                if mh:
                    cur_gid = resolve_gid_from_where(mh.group(1), whitelist, gname_to_gid)
                    if cur_gid:
                        session_gid = cur_gid
                        if cur_gid not in journal_earliest or ts_ms < journal_earliest[cur_gid]:
                            speaker_nick = clean_name(mh.group(2))
                            if len(hint_uids) == 1 and speaker_nick and not re.fullmatch(r'\d{5,15}', speaker_nick):
                                nk = norm_key(speaker_nick)
                                if nk:
                                    nick_to_uid[nk][hint_uids[0]] += 1
                            body = INBOUND_TAIL_SPLIT_RE.split(mh.group(3), maxsplit=1)[0]
                            body_clean = clean_chat_text(body)
                            if (
                                speaker_nick
                                and speaker_nick not in ('未知', 'unknown')
                                and body_clean
                                and not body_clean.startswith('这条会话专门给')
                            ):
                                uid = hint_uids[0] if len(hint_uids) == 1 else ''
                                per_group[cur_gid].append({
                                    'at': ts_ms,
                                    'gid': cur_gid,
                                    'uid': uid,
                                    'name': speaker_nick,
                                    'text': body_clean,
                                    'isSelf': bool(self_uid) and uid == self_uid,
                                })

                md = DIGEST_BLOCK_RE.search(text)
                if md:
                    dlines = md.group(1).splitlines()
                    n_dl = len(dlines)
                    for idx, dl in enumerate(dlines):
                        m2 = DIGEST_LINE_RE.match(dl.strip())
                        if not m2:
                            continue
                        d_nick = clean_name(m2.group(1))
                        d_gid = resolve_gid_from_where(m2.group(2), whitelist, gname_to_gid) or cur_gid or session_gid
                        d_body = clean_chat_text(m2.group(3))
                        if not d_gid or d_gid not in whitelist:
                            continue
                        if d_gid in journal_earliest and ts_ms >= journal_earliest[d_gid]:
                            continue
                        if d_nick and d_nick not in ('未知', 'unknown') and d_body:
                            per_group[d_gid].append({
                                'at': max(0, ts_ms - (n_dl - idx)),
                                'gid': d_gid,
                                'uid': '',
                                'name': d_nick,
                                'text': d_body,
                                'isSelf': False,
                            })

            elif typ == 'assistant/message' and session_gid in whitelist:
                if session_gid in journal_earliest and ts_ms >= journal_earliest[session_gid]:
                    continue
                parts = ((data.get('message') or {}).get('content')) or []
                txt = ''.join(str(p.get('text') or '') for p in parts if isinstance(p, dict) and p.get('type') == 'text')
                qq_blocks = re.findall(r'\[QQ\](.*?)\[/QQ\]', txt, flags=re.S | re.I)
                if qq_blocks:
                    reply_text = clean_chat_text(' '.join(b.strip() for b in qq_blocks if b.strip()))
                    if reply_text:
                        per_group[session_gid].append({
                            'at': ts_ms,
                            'gid': session_gid,
                            'uid': self_uid,
                            'name': bot_name,
                            'text': reply_text,
                            'isSelf': True,
                        })

    for evs in per_group.values():
        for ev in evs:
            if not ev['uid'] and not ev['isSelf']:
                ev['uid'] = resolve_person_key('', ev['name'], nick_to_uid)
    return per_group


def merge_sources(journal_msgs, zstd_msgs):
    merged = {}
    all_gids = sorted(set(journal_msgs.keys()) | set(zstd_msgs.keys()))
    for gid in all_gids:
        combined = sorted((journal_msgs.get(gid) or []) + (zstd_msgs.get(gid) or []), key=lambda x: x['at'])
        deduped = []
        seen = {}
        for ev in combined:
            sig = (norm_key(ev['name']), ev['text'][:40])
            prev = seen.get(sig, -1)
            if prev >= 0 and abs(ev['at'] - prev) < 120_000:
                continue
            seen[sig] = ev['at']
            deduped.append(ev)
        merged[gid] = deduped
    return merged


def is_valid_human_utterance(ev, self_uid):
    if ev['isSelf'] or (self_uid and ev['uid'] == self_uid):
        return False
    t = ev['text']
    if not t or PLACEHOLDER_ONLY_RE.match(t):
        return False
    stripped = QUOTE_PREFIX_RE.sub('', t)
    if IMAGE_TAG_RE.match(stripped):
        return len(stripped) >= 6
    stripped = re.sub(r'\[[^\]]*\]', '', stripped).strip()
    return len(stripped) >= 2


def call_llm(api_base, ak, model, prompt, retries=1):
    for attempt in range(retries + 1):
        max_tokens = 2000 if attempt == 0 else 3000
        body = json.dumps({
            'model': model,
            'messages': [{'role': 'user', 'content': prompt}],
            'max_tokens': max_tokens,
            'temperature': 0.3,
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
            r = subprocess.run(
                ['curl', '-sS', '-m', '120', '-K', cfg_path, '--data-binary', f'@{body_path}', api_base],
                capture_output=True,
                timeout=150,
            )
            out = r.stdout.decode('utf-8', 'replace').strip()
            if not out:
                raise RuntimeError(f'空响应 rc={r.returncode} {r.stderr.decode("utf-8", "replace")[:100]}')
            data = json.loads(out)
            if 'error' in data:
                err_str = str(data['error'])
                if 'Insufficient Balance' in err_str:
                    return f'（提炼失败：API error: {err_str}）'
                raise RuntimeError(f'API error: {err_str}')
            choice = data['choices'][0]
            text = (choice['message'].get('content') or '').strip()
            if not text:
                raise RuntimeError(f'正文空 finish={choice.get("finish_reason")}')
            return text
        except Exception as exc:
            if attempt >= retries:
                return f'（提炼失败：{exc}）'
            time.sleep(1.5)
        finally:
            for p in (body_path, cfg_path):
                if p:
                    try:
                        os.unlink(p)
                    except OSError:
                        pass


def parse_json_reply(raw_text):
    t = raw_text.strip()
    if re.fullmatch(r'SKIP', t, re.I):
        return {'skip': True}
    t = re.sub(r'^```(?:json)?\s*|\s*```$', '', t, flags=re.S).strip()
    m = re.search(r'\{.*\}', t, re.S)
    if not m:
        return None
    try:
        return json.loads(m.group(0))
    except Exception:
        return None


def sample_group_lines(events):
    valid = [ev for ev in events if ev['text'] and not PLACEHOLDER_ONLY_RE.match(ev['text'])]
    if len(valid) > MAX_GROUP_SAMPLE:
        head = valid[:MAX_GROUP_SAMPLE // 3]
        tail = valid[-(MAX_GROUP_SAMPLE - len(head)):]
        valid = head + tail
    lines = []
    budget = 0
    for ev in valid:
        line = f'{ev["name"]}: {ev["text"][:100]}'
        if budget + len(line) > MAX_GROUP_CHARS:
            break
        lines.append(line)
        budget += len(line) + 1
    return lines


def refresh_group_board(api_base, ak, model, gid, gname, events, old_group, store, self_uid):
    speaker_counts = Counter()
    for ev in events:
        if not ev['isSelf'] and ev['uid'] and ev['uid'] != self_uid and is_valid_human_utterance(ev, self_uid):
            speaker_counts[ev['uid']] += 1

    blended = Counter()
    for u, c in speaker_counts.items():
        blended[u] += c * 3
    for idx, u in enumerate((old_group or {}).get('regularUids') or []):
        if u in store.get('people', {}):
            blended[u] += max(1, 5 - idx // 2)
    regular_uids = [u for u, _ in blended.most_common(10)]

    old_topics = (old_group or {}).get('hotTopics') or []
    old_summary = (old_group or {}).get('recentSummary') or ''
    old_vibe = (old_group or {}).get('vibe') or ''
    chat_lines = sample_group_lines(events)

    prompt = (
        f'下面是 QQ 群「{gname}」（{gid}）最近窗口内的群聊节选（共 {len(events)} 条）。\n'
        f'旧小黑板参考：\n'
        f'- 画风: {old_vibe or "暂无"}\n'
        f'- 旧热梗: {json.dumps(old_topics, ensure_ascii=False)}\n'
        f'- 旧近况: {old_summary or "暂无"}\n\n'
        f'最新群聊节选：\n' + '\n'.join(chat_lines) + '\n\n'
        '请结合旧小黑板与最新聊天，输出严格 JSON 滚动更新本群近况（不要 Markdown 代码块或多余字段）：\n'
        '{\n'
        '  "hotTopics": ["近期热梗或讨论焦点1(<=45字)", "话题2", "话题3"],\n'
        '  "recentSummary": "本群最近发生了什么、大家在聊什么，不超过90字"\n'
        '}\n'
        '要求：保留仍有热度的话题，淘汰过时话题；不写系统/插件/会话等运维技术词。'
    )
    raw = call_llm(api_base, ak, model, prompt)
    if raw.startswith('（提炼失败'):
        return None, regular_uids, raw
    parsed = parse_json_reply(raw)
    if not isinstance(parsed, dict):
        return None, regular_uids, f'JSON解析失败: {raw[:80]}'

    raw_topics = parsed.get('hotTopics') if isinstance(parsed.get('hotTopics'), list) else old_topics
    topics = [clip_chars(t, 45) for t in raw_topics if clean_chat_text(t)][:3]
    summary = clip_chars(parsed.get('recentSummary') or old_summary, 90)
    return {'hotTopics': topics, 'recentSummary': summary}, regular_uids, None


def refresh_person_card(api_base, ak, model, gid, gname, pk, name, msgs, old_person, next_interactions, family_uids, stopwords):
    old_person = old_person or {}
    is_locked = bool(old_person.get('locked'))
    call_locked = is_locked or bool(old_person.get('callNameLocked'))
    old_call = clean_name(old_person.get('callName') or '')
    old_rel = clean_chat_text(((old_person.get('global') or {}).get('relation')) or '')
    old_trait = clean_chat_text(((old_person.get('global') or {}).get('trait')) or '')
    old_avoid = clean_chat_text(((old_person.get('global') or {}).get('avoid')) or '')
    old_recent = clean_chat_text((((old_person.get('byGroup') or {}).get(gid) or {}).get('recent')) or '')
    tier = compute_familiarity(next_interactions, is_locked=is_locked, uid=pk, family_uids=family_uids)

    picked = []
    budget = 0
    for ev in msgs[-MAX_MSGS_PER_PERSON:]:
        t = ev['text'][:150]
        if budget + len(t) > MAX_CHARS_PER_PERSON:
            break
        picked.append(f'- {t}')
        budget += len(t)

    call_rule = (
        f'当前专属称呼已锁定为「{old_call}」，callName 必须留空串 ""。'
        if call_locked
        else (
            '若对方熟络度至少为「眼熟/熟人/铁杆熟人」且群名片过长/含符号/已有自然短称呼（如阿明、小鱼），可给 2~5 字顺口友好称呼；拿不准或刚认识则留空串 ""，已有好称呼可沿用。'
            if next_interactions >= 8
            else '对方仍是新面孔，callName 必须留空串 ""。'
        )
    )

    prompt = (
        f'下面是 QQ 群「{gname}」群友「{name}」（标识 {pk}，熟络度：{tier}）在近期窗口的发言：\n'
        + '\n'.join(picked)
        + '\n\n'
        f'现有印象卡参考：\n'
        f'- 关系(relation): {old_rel or "无"}\n'
        f'- 专属称呼(callName): {old_call or "无"}{"（已锁定）" if call_locked else ""}\n'
        f'- 全局特征(trait): {old_trait or "无"}\n'
        f'- 雷点/避讳(avoid): {old_avoid or "无"}\n'
        f'- 本群近况(recent): {old_recent or "无"}\n\n'
        '任务：结合发言与旧印象卡，更新全局特征、本群近况、雷点/避讳与顺口称呼。\n'
        '要求：\n'
        '1. 如果这批发言只是纯斗图、水群、测试指令或毫无实质新信息，只输出单个词 SKIP（不要输出 JSON）。\n'
        '2. 否则只输出严格 JSON：{"trait": "全局性格/调性/长期喜好或事实(<=65字)", "recent": "在本群最近具体聊了什么或做了什么(<=65字)", "avoid": "明确反感/不喜欢被提的事(<=35字，无则空串)", "callName": "2~5字自然顺口称呼(无则空串)"}\n'
        f'3. 称呼规则：{call_rule}\n'
        '4. 必须合并旧印象的长期精华，avoid 只记发言里明确表达过的反感点、绝不凭空编造；不写运维词；不编造身份职业。'
    )
    raw = call_llm(api_base, ak, model, prompt)
    if raw.startswith('（提炼失败'):
        return None, raw
    parsed = parse_json_reply(raw)
    if not isinstance(parsed, dict):
        return None, f'JSON解析失败: {raw[:80]}'
    if parsed.get('skip'):
        return {'skip': True}, None
    new_trait = clip_chars(parsed.get('trait') or old_trait, 65)
    new_recent = clip_chars(parsed.get('recent') or old_recent, 65)
    raw_avoid = parsed.get('avoid')
    new_avoid = clip_chars(raw_avoid if raw_avoid is not None else old_avoid, 35)
    if new_avoid in ('无', '暂无', '没有', '无明显雷点'):
        new_avoid = ''
    if not call_locked and next_interactions >= 8:
        proposed_call = sanitize_call_name(parsed.get('callName') or '', stopwords) or old_call
    else:
        proposed_call = old_call
    return {
        'trait': new_trait,
        'recent': new_recent,
        'avoid': new_avoid,
        'callName': proposed_call,
    }, None


def atomic_write_json(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp_path = None
    try:
        with tempfile.NamedTemporaryFile('w', dir=os.path.dirname(path), suffix='.tmp', delete=False, encoding='utf-8') as tf:
            tmp_path = tf.name
            json.dump(obj, tf, ensure_ascii=False, indent=2)
            tf.write('\n')
        os.replace(tmp_path, path)
    except Exception:
        if tmp_path and os.path.exists(tmp_path):
            try:
                os.unlink(tmp_path)
            except OSError:
                pass
        raise


def merge_changes(before, mined, live):
    # Online edits win conflicts. Merge distinct fields even for a newly created person.
    result = dict(live)
    for key, value in mined.items():
        if key in before and value == before[key]:
            continue
        if key == 'callName' and (live.get('locked') or live.get('callNameLocked')):
            continue
        if key not in live and key in before:
            continue
        if isinstance(value, dict) and isinstance(live.get(key), dict):
            result[key] = merge_changes(before.get(key) or {}, value, live[key])
        elif key not in live or live[key] == before.get(key):
            result[key] = value
    return result


def commit_store(path, original, mined):
    # Model calls finish before the shared lock. Atomic rename gives readers a complete snapshot.
    lock = os.path.join(os.path.dirname(path), '.memory_store.lock')
    with open(lock, 'a', encoding='utf-8') as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        latest = load_store(path)
        merged = merge_changes(original, mined, latest)
        merged['updatedAt'] = mined['updatedAt']
        atomic_write_json(path, merged)


def main():
    if hasattr(sys.stdout, 'reconfigure'):
        sys.stdout.reconfigure(line_buffering=True)
    ap = argparse.ArgumentParser(description='Memory V2.5 定时增量提炼与定容滚动更新')
    ap.add_argument('--dsh-home', default=os.environ.get('DSH_HOME') or os.path.expanduser('~/.dsh'))
    ap.add_argument('--preset', default=os.environ.get('QQ_PRESET') or 'dafeiyu')
    ap.add_argument('--bot-name', default=os.environ.get('QQ_BOT_NAME') or '大肥鱼')
    ap.add_argument('--self-uid', default=os.environ.get('QQ_SELF_UID') or '')
    ap.add_argument('--family-uids', default='', help='逗号分隔的核心保护 QQ 号')
    ap.add_argument('--group-names-file', default='', help='可选 JSON：{ "群号": "群名" }')
    ap.add_argument('--api-base', default=os.environ.get('LLM_API_BASE') or 'https://api.deepseek.com/v1/chat/completions')
    ap.add_argument('--api-key-env', default='LLM_API_KEY')
    ap.add_argument('--model', default=os.environ.get('LLM_MODEL') or 'deepseek-chat')
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument('--preview-llm', action='store_true', help='调用模型并预览，不保存提炼结果')
    mode.add_argument('--write', action='store_true', help='将更新原子写盘到 memory_store.json')
    mode.add_argument('--dry', action='store_true', help='仅本地统计，不联网、不写文件')
    ap.add_argument('--hours', type=float, default=26, help='回溯小时数（默认 26）')
    ap.add_argument('--min-msgs', type=int, default=5, help='群友入围有效发言阈值（默认 5）')
    args = ap.parse_args()

    ak = '' if args.dry else resolve_api_key(args.api_key_env)
    if not args.dry and not ak:
        ap.error(f'请设置指定的凭据环境变量 {args.api_key_env}')
    if not (args.dry or args.write or args.preview_llm):
        ap.error('请选择 --dry、--preview-llm 或 --write')
    do_write = args.write
    preset_dir = os.path.join(args.dsh_home, '.agent-presets', args.preset)
    store_path = os.path.join(preset_dir, 'memory_store.json')
    journal_path = os.path.join(preset_dir, 'chat_journal.jsonl')
    state_path = os.path.join(args.dsh_home, 'qq-bridge-state.json')
    groups_path = os.path.join(args.dsh_home, 'qq-bridge-groups.json')
    lock_path = os.path.join(preset_dir, '.memory-mine.lock')

    family_uids = family_ids(args.family_uids)
    group_names = {str(k): str(v) for k, v in load_json_dict(args.group_names_file).items()}
    stopwords = set(BASE_CALL_NAME_STOPWORDS) | {args.bot_name.lower()}

    if not args.dry:
        os.makedirs(preset_dir, exist_ok=True)
        lock_fh = open(lock_path, 'w', encoding='utf-8')
        try:
            fcntl.flock(lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            print('另一个提炼实例正在运行，本次跳过。')
            return 0

    try:
        store = load_store(store_path)
        original = copy.deepcopy(store)
    except (OSError, ValueError) as exc:
        print(f'!! 无法读取原记忆库，已停止写入：{exc}', file=sys.stderr)
        return 1

    whitelist, gname_to_gid = load_whitelist(groups_path, group_names, store)
    nick_to_uid = build_nick_index(store, state_path, args.self_uid)
    cutoff_ms = 0 if args.hours <= 0 else int((time.time() - args.hours * 3600) * 1000)

    journal_msgs, journal_earliest = collect_from_journal(journal_path, cutoff_ms, whitelist, gname_to_gid, nick_to_uid, args.self_uid)
    zstd_msgs = collect_from_zstd(args.dsh_home, cutoff_ms, whitelist, gname_to_gid, nick_to_uid, journal_earliest, args.self_uid, args.bot_name)
    merged = merge_sources(journal_msgs, zstd_msgs)

    total_msgs = sum(len(v) for v in merged.values())
    if args.dry:
        window = f'{args.hours:g} 小时' if args.hours > 0 else '全部历史'
        print(f'本地预览 | {window} | 群数 {len(merged)} | 消息 {total_msgs}')
        print(f'实际运行端点 {preview_endpoint(args.api_base)} | 群名、昵称、聊天节选、旧小黑板与人物画像')
        for i, rows in enumerate(merged.values(), 1):
            print(f'分组 {i}: {len(rows)} 条')
        return 0
    if total_msgs == 0:
        print('没有可提炼的群聊记录')
        return 0

    print(
        f'采集完成（window={args.hours}h）：'
        f'journal={sum(len(v) for v in journal_msgs.values())} 条, '
        f'zstd兜底={sum(len(v) for v in zstd_msgs.values())} 条, '
        f'去重合并={total_msgs} 条（覆盖 {len(merged)} 个群）'
    )

    now_ms = int(time.time() * 1000)
    changed_groups = 0
    changed_people = 0

    print('\n[阶段一] 本群小黑板滚动刷新：')
    for gid in sorted(whitelist.keys()):
        events = merged.get(gid) or []
        valid_events = [ev for ev in events if ev['text'] and not PLACEHOLDER_ONLY_RE.match(ev['text'])]
        gname = (store.get('groups', {}).get(gid) or {}).get('name') or group_names.get(gid) or gid
        if len(valid_events) < MIN_GROUP_MSGS:
            print(f'  群 {gid}（{gname}）：有效发言 {len(valid_events)} 条 < {MIN_GROUP_MSGS}，跳过')
            continue
        old_group = store.get('groups', {}).get(gid) or {
            'groupId': gid,
            'name': gname,
            'vibe': f'{gname}日常聊天群',
            'hotTopics': [],
            'recentSummary': '',
            'regularUids': [],
            'updatedAt': now_ms,
        }
        res, regular_uids, err = refresh_group_board(args.api_base, ak, args.model, gid, gname, valid_events, old_group, store, args.self_uid)
        if err:
            print(f'  群 {gid}（{gname}）：刷新失败（{err}）')
            if 'Insufficient Balance' in str(err):
                print('  余额不足，提前中止阶段一。')
                break
            continue
        changed_groups += 1
        print(f'  群 {gid}（{gname}）：{len(valid_events)} 条 → topics={res["hotTopics"]} | summary={res["recentSummary"]} | regs={len(regular_uids)}')
        if do_write:
            store.setdefault('groups', {})[gid] = {
                'groupId': gid,
                'name': old_group.get('name') or gname,
                'vibe': clip_chars(old_group.get('vibe') or f'{gname}日常聊天群', 65),
                'hotTopics': res['hotTopics'],
                'recentSummary': res['recentSummary'],
                'regularUids': regular_uids,
                'updatedAt': now_ms,
            }

    print(f'\n[阶段二] 群友印象卡合并覆写（min_msgs={args.min_msgs}, cap={MAX_PERSON_UPDATES}）：')
    candidates = []
    for gid, events in merged.items():
        by_person = defaultdict(list)
        name_counter = defaultdict(Counter)
        for ev in events:
            if not is_valid_human_utterance(ev, args.self_uid):
                continue
            pk = ev['uid'] or resolve_person_key('', ev['name'], nick_to_uid)
            if not pk or (args.self_uid and pk == args.self_uid):
                continue
            by_person[pk].append(ev)
            if ev['name'] and not re.fullmatch(r'\d{5,15}', ev['name']):
                name_counter[pk][ev['name']] += 1
        for pk, pmsgs in by_person.items():
            if len(pmsgs) >= args.min_msgs:
                best_name = name_counter[pk].most_common(1)[0][0] if name_counter[pk] else pk.removeprefix('nick:')
                candidates.append((len(pmsgs), gid, pk, best_name, pmsgs))

    candidates.sort(key=lambda x: -x[0])
    picked_candidates = candidates[:MAX_PERSON_UPDATES]
    if not picked_candidates:
        print('  本窗口无达标活跃群友。')

    new_counts_by_pk = Counter()
    max_at_by_pk = {}
    for events in merged.values():
        for ev in events:
            if not is_valid_human_utterance(ev, args.self_uid):
                continue
            pk = ev['uid'] or resolve_person_key('', ev['name'], nick_to_uid)
            if not pk or (args.self_uid and pk == args.self_uid):
                continue
            prev_p = store.get('people', {}).get(pk) or {}
            watermark = int(prev_p.get('lastMinedAt') or 0)
            ev_at = int(ev.get('at') or 0)
            if ev_at > watermark:
                new_counts_by_pk[pk] += 1
                if ev_at > max_at_by_pk.get(pk, 0):
                    max_at_by_pk[pk] = ev_at

    for count, gid, pk, best_name, pmsgs in picked_candidates:
        gname = (store.get('groups', {}).get(gid) or {}).get('name') or group_names.get(gid) or gid
        old_person = store.get('people', {}).get(pk)
        base_interactions = int((old_person or {}).get('interactions') or 0)
        next_interactions = base_interactions + int(new_counts_by_pk.get(pk, 0))
        res, err = refresh_person_card(
            args.api_base, ak, args.model, gid, gname, pk, best_name, pmsgs,
            old_person, next_interactions, family_uids, stopwords,
        )
        if err:
            print(f'  {best_name}({pk}) @ {gname}（{count} 条）：跳过失败（{err}）')
            if 'Insufficient Balance' in str(err):
                print('  余额不足，提前中止阶段二。')
                break
            continue
        if res.get('skip'):
            print(f'  {best_name}({pk}) @ {gname}（{count} 条）：SKIP（无实质新信息，保留原卡）')
            continue
        changed_people += 1
        lock_tag = ' [LOCKED relation]' if (old_person and old_person.get('locked')) else ''
        next_tier = compute_familiarity(next_interactions, is_locked=bool(old_person and old_person.get('locked')), uid=pk, family_uids=family_uids)
        cn_disp = f' | callName={res["callName"]}' if res.get('callName') else ''
        av_disp = f' | avoid={res["avoid"]}' if res.get('avoid') else ''
        print(f'  {best_name}({pk}) @ {gname}（{count} 条, 累计{next_interactions}/{next_tier}）{lock_tag} → trait={res["trait"]} | recent={res["recent"]}{cn_disp}{av_disp}')
        if do_write:
            people_map = store.setdefault('people', {})
            existing = people_map.get(pk)
            if not existing:
                is_fam = pk in family_uids
                existing = {
                    'uid': pk,
                    'primaryName': best_name,
                    'aliases': [],
                    'locked': is_fam,
                    'callName': '',
                    'callNameLocked': False,
                    'interactions': 0,
                    'familiarity': '自家人' if is_fam else '新面孔',
                    'lastMinedAt': 0,
                    'global': {'relation': '', 'trait': '', 'avoid': ''},
                    'byGroup': {},
                    'updatedAt': now_ms,
                }
                people_map[pk] = existing
            existing.setdefault('global', {'relation': '', 'trait': '', 'avoid': ''})
            existing.setdefault('byGroup', {})
            is_locked = bool(existing.get('locked')) or pk in family_uids
            call_locked = is_locked or bool(existing.get('callNameLocked'))
            if is_locked:
                existing['global']['relation'] = str(existing['global'].get('relation') or '')
            existing['global']['trait'] = res['trait']
            existing['global']['avoid'] = res.get('avoid') or ''
            if not call_locked and res.get('callName'):
                existing['callName'] = res['callName']
                existing.setdefault('callNameLocked', False)
            existing['interactions'] = next_interactions
            existing['familiarity'] = compute_familiarity(next_interactions, is_locked=is_locked, uid=pk, family_uids=family_uids)
            if max_at_by_pk.get(pk, 0) > int(existing.get('lastMinedAt') or 0):
                existing['lastMinedAt'] = max_at_by_pk[pk]
            existing['byGroup'][gid] = {'cardName': best_name, 'recent': res['recent']}
            if not is_locked:
                aliases = list(existing.get('aliases') or [])
                if (
                    best_name
                    and best_name != existing.get('primaryName')
                    and not re.fullmatch(r'\d{5,15}', best_name)
                    and all(norm_key(a) != norm_key(best_name) for a in aliases)
                    and len(aliases) < 6
                ):
                    aliases.append(best_name)
                existing['aliases'] = aliases[:6]
            existing['updatedAt'] = now_ms

    if do_write:
        people_map = store.get('people') or {}
        for pk, inc in new_counts_by_pk.items():
            if inc <= 0 or pk not in people_map:
                continue
            p = people_map[pk]
            if not isinstance(p, dict):
                continue
            wm = int(p.get('lastMinedAt') or 0)
            mx = max_at_by_pk.get(pk, 0)
            if mx > wm:
                p['interactions'] = int(p.get('interactions') or 0) + inc
                p['familiarity'] = compute_familiarity(p['interactions'], is_locked=bool(p.get('locked')), uid=pk, family_uids=family_uids)
                p['lastMinedAt'] = mx

    print(f'\n汇总：群小黑板更新={changed_groups}，群友卡更新={changed_people}')
    if not do_write:
        print('（模型预览，未保存提炼结果）')
        return 0
    if changed_groups == 0 and changed_people == 0:
        print('无有效变更，不重写文件。')
        return 0

    store['version'] = 2
    store['updatedAt'] = datetime.datetime.now().astimezone().isoformat(timespec='seconds')
    try:
        commit_store(store_path, original, store)
    except (OSError, ValueError) as exc:
        print(f'!! 放弃写入：{exc}', file=sys.stderr)
        return 1
    print(f'已原子写入 {store_path}')
    return 0


if __name__ == '__main__':
    sys.exit(main())
