// memory-v2.js — Memory V2.5 runtime store reader, chat journal writer, and per-group blackboard injector.

import {
  appendFileSync,
  mkdirSync,
  readFileSync,
  renameSync,
  statSync,
  writeFileSync,
} from 'node:fs'
import { homedir } from 'node:os'
import { dirname, join } from 'node:path'

import { openSync, closeSync } from 'node:fs'
import { spawnSync } from 'node:child_process'

// Both plugins install independently. The parent fd retains flock after the helper exits.
function withStoreLock(file, mutate) {
  const dir = dirname(file)
  mkdirSync(dir, { recursive: true })
  const fd = openSync(join(dir, '.memory_store.lock'), 'a', 0o600)
  try {
    const result = spawnSync('flock', ['-x', '-w', '2', '3'], {
      stdio: ['ignore', 'ignore', 'ignore', fd], timeout: 3000,
    })
    if (result.status !== 0) throw result.error ?? new Error('记忆库写锁不可用')
    return mutate()
  } finally {
    closeSync(fd)
  }
}

const DEFAULT_HOME = process.env.DSH_HOME || join(homedir(), '.dsh')
const DEFAULT_DIR = join(DEFAULT_HOME, '.agent-presets', 'dafeiyu')
const DEFAULT_STORE_PATH = join(DEFAULT_DIR, 'memory_store.json')
const DEFAULT_TAIL_PATH = join(DEFAULT_DIR, 'group_recent_tail.json')
const DEFAULT_JOURNAL_PATH = join(DEFAULT_DIR, 'chat_journal.jsonl')

const STORE_TTL_MS = 30 * 1000
const TAIL_MAX_PER_GROUP = 15
const TAIL_TEXT_MAX_CHARS = 140
const TAIL_INJECT_LIMIT = 10
const TAIL_LOOKBACK_MS = 72 * 3600 * 1000
const REFRESH_TURN_THRESHOLD = 15
const REFRESH_TIME_MS = 6 * 3600 * 1000
const JOURNAL_MAX_BYTES = 2 * 1024 * 1024
const JOURNAL_KEEP_LINES = 4000

const BASE_MENTION_STOPWORDS = new Set([
  '群主',
  '管理',
  '管理员',
  '机器人',
  '大家',
  '有人',
  '测试',
  '助手',
  '姐姐',
  '哥哥',
  '未知',
])

const EMPTY_STORE = Object.freeze({ version: 2, groups: {}, people: {} })

export function cleanMemName(v) {
  return String(v ?? '')
    .replace(/[\u200b-\u200f\u2060-\u206f\ufeff]+/g, '')
    .replace(/[\r\n\t]+/g, ' ')
    .replace(/[（(]@了你[）)]/g, '')
    .replace(/\s+/g, ' ')
    .trim()
}

export function normMemKey(v) {
  return cleanMemName(v)
    .replace(/^[`~!@#$%^&*()\-_=+[\]{};:'",.<>/?\\|·~！￥…（）—【】、；：‘’“”，。《》？\s]+/, '')
    .replace(/[`~!@#$%^&*()\-_=+[\]{};:'",.<>/?\\|·~！￥…（）—【】、；：‘’“”，。《》？\s]+$/, '')
    .toLowerCase()
}

function truncateChars(str, max) {
  const arr = Array.from(String(str ?? ''))
  if (arr.length <= max) return arr.join('')
  return arr.slice(0, max).join('')
}

function sanitizeChatText(input) {
  return String(input ?? '')
    .replace(/\[\/?QQ\]/gi, '')
    .replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim()
}

function stripMentionNoise(input) {
  return String(input ?? '')
    .replace(/\[(?:图片|视频|语音|引用)[^\]]*\]/g, ' ')
    .replace(/\[\/?QQ\]/gi, '')
    .replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim()
}

function canonSid(sid) {
  const s = String(sid ?? '').trim()
  if (!s) return '__default__'
  return s.startsWith('session-') ? s.slice(8) : s
}

function escapeRegExp(str) {
  return String(str).replace(/[.*+?^${}()|[\]\\]/g, '\\$&')
}

function isJunkText(text) {
  const t = String(text ?? '').trim()
  if (!t) return true
  if (t.startsWith('（提炼失败') || /\bSKIP\b/i.test(t)) return true
  if (/专用会话|专门对接这个群|专门留了?一条?会话|这条会话专门给/.test(t)) return true
  return false
}

function formatField(val) {
  const list = Array.isArray(val) ? val : [val]
  const out = []
  for (const item of list) {
    const s = cleanMemName(item)
    if (!s || isJunkText(s)) continue
    if (!out.includes(s)) out.push(s)
  }
  return out.join('；')
}

export function computeFamiliarityTier(person, familySet = new Set()) {
  if (!person || typeof person !== 'object') return ''
  const explicit = cleanMemName(person.familiarity || '')
  if (explicit) return explicit
  if (person.interactions === undefined || person.interactions === null) return ''
  const n = Number(person.interactions)
  if (!Number.isFinite(n)) return ''
  const uid = String(person.uid ?? '').trim()
  if (person.locked === true || familySet.has(uid)) return '自家人'
  if (n >= 100) return '铁杆熟人'
  if (n >= 30) return '熟人'
  if (n >= 8) return '眼熟'
  return '新面孔'
}

function cleanCallName(v) {
  const s = cleanMemName(String(v ?? '').replace(/\[\/?QQ\]/gi, ''))
    .replace(/[「」『』<>《》[\]]/g, '')
    .trim()
  return truncateChars(s, 12)
}

function buildPersonImpression(person, groupId, familySet = new Set()) {
  if (!person || typeof person !== 'object') return ''
  const local = !groupId || person.byGroup?.[groupId]
  const callName = local ? cleanCallName(person.callName || '') : ''
  const tier = computeFamiliarityTier(person, familySet)
  const metaTags = []
  if (tier) metaTags.push(tier)
  if (callName) metaTags.push(`顺口叫TA「${callName}」`)

  const parts = []
  const rel = formatField(person.global?.relation)
  const trait = formatField(person.global?.trait)
  if (rel) parts.push(rel)
  if (trait && !parts.includes(trait)) parts.push(trait)
  // Cross-group isolation: only read byGroup for the active groupId, never across groups or in private chat.
  const gid = groupId ? String(groupId).trim() : ''
  if (gid && person.byGroup && typeof person.byGroup === 'object') {
    const recent = formatField(person.byGroup[gid]?.recent)
    if (recent && !parts.includes(recent)) parts.push(recent)
  }
  const avoid = local ? formatField(person.global?.avoid) : ''
  if (avoid) parts.push(`避讳/雷点：${avoid}`)

  const body = parts.join('；')
  if (!metaTags.length) return body
  const prefix = `[${metaTags.join(' · ')}]`
  return body ? `${prefix} ${body}` : prefix
}

function findNameMatchIndex(haystackClean, haystackLower, candidate, stopwords) {
  const clean = cleanMemName(candidate)
  if (!clean) return -1
  if (Array.from(clean).length < 2) return -1
  const key = normMemKey(clean)
  if (!key || stopwords.has(clean) || stopwords.has(key)) return -1
  if (/^[a-z0-9_.-]+$/i.test(clean)) {
    const re = new RegExp(`(?<![a-z0-9_])${escapeRegExp(clean)}(?![a-z0-9_])`, 'i')
    const m = re.exec(haystackClean)
    return m ? m.index : -1
  }
  return haystackLower.indexOf(clean.toLowerCase())
}

export function createMemoryV2({
  storePath = DEFAULT_STORE_PATH,
  tailPath = DEFAULT_TAIL_PATH,
  journalPath = DEFAULT_JOURNAL_PATH,
  selfId = '',
  botName = '助手',
  familyUids = [],
  statusCommand = '#bot',
  logger = null,
} = {}) {
  const resolvePath = (p, fallback) => {
    const v = typeof p === 'function' ? p() : p
    return String(v || fallback)
  }
  const resolveBotName = () => {
    const v = typeof botName === 'function' ? botName() : botName
    return cleanMemName(v) || '助手'
  }
  const resolveFamilySet = () => {
    const list = typeof familyUids === 'function' ? familyUids() : familyUids
    return new Set([...(Array.isArray(list) ? list : []), ...(process.env.QQ_FAMILY_UIDS || '').split(',')].map((x) => String(x ?? '').trim()).filter(Boolean))
  }
  const resolveStatusTrigger = () => {
    const v = typeof statusCommand === 'function' ? statusCommand() : statusCommand
    return String(v ?? '').trim().toLowerCase()
  }

  let storeCache = { path: '', at: 0, mtimeMs: -1, size: -1, data: EMPTY_STORE }
  let tailByGroup = null
  let tailCachePath = ''
  const sessionState = new Map()

  function resolveSelfId() {
    const raw = typeof selfId === 'function' ? selfId() : selfId
    return String(raw ?? '').trim()
  }

  function loadStore() {
    const curPath = resolvePath(storePath, DEFAULT_STORE_PATH)
    const now = Date.now()
    let st
    try {
      st = statSync(curPath)
    } catch {
      return storeCache.path === curPath ? storeCache.data : EMPTY_STORE
    }
    if (
      storeCache.path === curPath &&
      storeCache.mtimeMs === st.mtimeMs &&
      storeCache.size === st.size &&
      now - storeCache.at < STORE_TTL_MS
    ) {
      return storeCache.data
    }
    try {
      const parsed = JSON.parse(readFileSync(curPath, 'utf8'))
      if (parsed?.version !== 2 || ![parsed.groups, parsed.people].every(
        (v) => v && typeof v === 'object' && !Array.isArray(v))) {
        throw new Error('memory_store.json 的版本、群或人物字段损坏')
      }
      storeCache = { path: curPath, at: now, mtimeMs: st.mtimeMs, size: st.size, data: parsed }
      return parsed
    } catch (error) {
      if (storeCache.mtimeMs !== st.mtimeMs || storeCache.path !== curPath) {
        logger?.warn?.(`memory-v2 loadStore failed: ${error?.message ?? error}`)
      }
      storeCache = { path: curPath, at: now, mtimeMs: st.mtimeMs, size: st.size, data: storeCache.data }
      return storeCache.data
    }
  }

  function readTailFile() {
    const curPath = resolvePath(tailPath, DEFAULT_TAIL_PATH)
    try {
      const parsed = JSON.parse(readFileSync(curPath, 'utf8'))
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) return parsed
    } catch {
      // Missing or corrupted tail file degrades to empty map.
    }
    return {}
  }

  function ensureTailMap() {
    const curPath = resolvePath(tailPath, DEFAULT_TAIL_PATH)
    if (tailByGroup === null || tailCachePath !== curPath) {
      tailByGroup = readTailFile()
      tailCachePath = curPath
    }
    return tailByGroup
  }

  function writeTailAtomic(map) {
    const curPath = resolvePath(tailPath, DEFAULT_TAIL_PATH)
    mkdirSync(dirname(curPath), { recursive: true })
    const tmp = `${curPath}.tmp`
    writeFileSync(tmp, `${JSON.stringify(map, null, 2)}\n`, 'utf8')
    renameSync(tmp, curPath)
  }

  function rotateJournalIfNeeded() {
    const curPath = resolvePath(journalPath, DEFAULT_JOURNAL_PATH)
    try {
      const st = statSync(curPath)
      if (st.size <= JOURNAL_MAX_BYTES) return
      const lines = readFileSync(curPath, 'utf8').split('\n').filter(Boolean)
      const kept = lines.slice(-JOURNAL_KEEP_LINES)
      const tmp = `${curPath}.tmp`
      writeFileSync(tmp, kept.length ? `${kept.join('\n')}\n` : '', 'utf8')
      renameSync(tmp, curPath)
    } catch (error) {
      logger?.warn?.(`memory-v2 journal rotate failed: ${error?.message ?? error}`)
    }
  }

  function recordChatLine({ groupId, groupName, userId, nickname, text, isSelf = false, at, messageId } = {}) {
    const gid = String(groupId ?? '').trim()
    if (!gid) return false
    const cleanText = sanitizeChatText(text)
    const statusTrigger = resolveStatusTrigger()
    if (!cleanText || (statusTrigger && cleanText.toLowerCase() === statusTrigger)) return false

    const ts = Number.isFinite(Number(at)) ? Number(at) : Date.now()
    const uid = String(userId ?? '').trim()
    const selfFlag = Boolean(isSelf)
    const name = cleanMemName(nickname) || (selfFlag ? resolveBotName() : uid || '未知')
    const tailText = truncateChars(cleanText, TAIL_TEXT_MAX_CHARS)

    try {
      const map = ensureTailMap()
      const list = Array.isArray(map[gid]) ? map[gid] : []
      const last = list.length ? list[list.length - 1] : null
      const id = messageId == null ? '' : String(messageId)
      if (id ? list.some((r) => r.messageId === id) : last && String(last.uid ?? '') === uid && String(last.text ?? '') === tailText) {
        return false
      }
      const next = [...list, { at: ts, uid, name, text: tailText, isSelf: selfFlag, ...(id && { messageId: id }) }].slice(-TAIL_MAX_PER_GROUP)
      map[gid] = next
      writeTailAtomic(map)
    } catch (error) {
      logger?.warn?.(`memory-v2 write tail failed: ${error?.message ?? error}`)
    }

    try {
      const curJournal = resolvePath(journalPath, DEFAULT_JOURNAL_PATH)
      mkdirSync(dirname(curJournal), { recursive: true })
      const row = {
        at: ts,
        groupId: gid,
        groupName: cleanMemName(groupName || ''),
        uid,
        name,
        text: cleanText,
        isSelf: selfFlag,
        ...(messageId != null && { messageId: String(messageId) }),
      }
      appendFileSync(curJournal, `${JSON.stringify(row)}\n`, 'utf8')
      rotateJournalIfNeeded()
    } catch (error) {
      logger?.warn?.(`memory-v2 append journal failed: ${error?.message ?? error}`)
    }

    return true
  }

  function buildGroupBoardBlock(msg, sid, bufferSnapshot = []) {
    const gid = String(msg?.groupId ?? '').trim()
    if (!gid) return ''

    const now = Date.now()
    const stateKey = `${canonSid(sid)}:${gid}`
    let st = sessionState.get(stateKey)
    if (!st) {
      st = { initialized: false, turnsSinceRefresh: 0, lastAt: 0 }
      sessionState.set(stateKey, st)
    }

    const store = loadStore()
    const groupData = store.groups?.[gid] && typeof store.groups[gid] === 'object' ? store.groups[gid] : null
    const topics = Array.isArray(groupData?.hotTopics)
      ? groupData.hotTopics.map(cleanMemName).filter(Boolean)
      : groupData?.hotTopics
        ? [cleanMemName(groupData.hotTopics)].filter(Boolean)
        : []
    const summary = cleanMemName(groupData?.recentSummary || '')

    if (!st.initialized) {
      st.initialized = true
      st.turnsSinceRefresh = 0
      st.lastAt = now

      const gName = cleanMemName(msg?.groupName || groupData?.groupName || groupData?.name || '') || gid
      const vibe = cleanMemName(
        groupData?.vibe || groupData?.style || groupData?.tone || groupData?.atmosphere || groupData?.description || '',
      )
      const lines = [`【本群熟人小黑板 · ${gName}】`]
      lines.push(
        `- 群画风：${vibe ? `${vibe}；` : ''}（你是这个群的常驻熟人，换新会话只是清杂音，别往群里发通知，顺着大家话头接就行）`,
      )

      const topicParts = []
      if (topics.length) topicParts.push(topics.slice(0, 6).join('、'))
      if (summary && !topicParts.includes(summary)) topicParts.push(summary)
      if (topicParts.length) {
        lines.push(`- 近期热梗与话头：${topicParts.join('；')}`)
      }

      const regUids = Array.isArray(groupData?.regularUids) ? groupData.regularUids.map(String) : []
      const faces = []
      const findPersonByUid = (uid) => {
        if (store.people?.[uid] && typeof store.people[uid] === 'object') return store.people[uid]
        return Object.values(store.people || {}).find((x) => x && typeof x === 'object' && String(x.uid ?? '') === uid) || null
      }
      for (const rUid of regUids) {
        const p = findPersonByUid(rUid)
        if (!p) continue
        const pName = cleanMemName(p.callName || p.byGroup?.[gid]?.cardName || p.primaryName || rUid) || rUid
        const imp =
          formatField(p.global?.relation) ||
          formatField(p.global?.trait) ||
          formatField(p.byGroup?.[gid]?.recent)
        faces.push(imp ? `${pName}（${truncateChars(imp, 15)}）` : pName)
        if (faces.length >= 5) break
      }
      if (faces.length) {
        lines.push(`- 常驻熟脸：${faces.join('、')}`)
      }

      const tailMap = readTailFile()
      const rawTail = Array.isArray(tailMap[gid]) ? tailMap[gid] : Array.isArray(tailByGroup?.[gid]) ? tailByGroup[gid] : []
      const cutoff = now - TAIL_LOOKBACK_MS

      const normForDup = (t) => sanitizeChatText(t)
      const rawCurr = normForDup(msg?.text ?? '')
      const strippedCurr = normForDup(stripMentionNoise(msg?.text ?? ''))
      const bufSet = new Set(
        (Array.isArray(bufferSnapshot) ? bufferSnapshot : [])
          .map((item) => normForDup(item?.text ?? ''))
          .filter(Boolean),
      )

      const isDup = (tailNorm) => {
        if (!tailNorm) return true
        if (rawCurr && (tailNorm === rawCurr || truncateChars(rawCurr, TAIL_TEXT_MAX_CHARS) === tailNorm)) return true
        if (
          strippedCurr &&
          (tailNorm === strippedCurr || truncateChars(strippedCurr, TAIL_TEXT_MAX_CHARS) === tailNorm)
        ) {
          return true
        }
        for (const bt of bufSet) {
          if (bt === tailNorm || truncateChars(bt, TAIL_TEXT_MAX_CHARS) === tailNorm) return true
        }
        return false
      }

      const filteredTail = rawTail
        .filter((item) => item && Number(item.at ?? 0) >= cutoff)
        .filter((item) => !isDup(normForDup(item.text ?? '')))
        .slice(-TAIL_INJECT_LIMIT)

      if (filteredTail.length > 0) {
        lines.push('【换会话前本群刚聊过的几句】')
        for (const item of filteredTail) {
          const speaker = cleanMemName(item.name || (item.isSelf ? resolveBotName() : item.uid)) || '群友'
          lines.push(`${speaker}：${cleanMemName(item.text)}`)
        }
      }

      return `${lines.join('\n')}\n\n`
    }

    st.turnsSinceRefresh += 1
    if (st.turnsSinceRefresh >= REFRESH_TURN_THRESHOLD || now - st.lastAt > REFRESH_TIME_MS) {
      st.turnsSinceRefresh = 0
      st.lastAt = now
      const hint = summary || topics[0] || ''
      if (!hint) return ''
      return `（本群近况小抄：${hint}）\n\n`
    }

    return ''
  }

  function buildPeopleMemoryBlock(msg) {
    const store = loadStore()
    const people = store.people && typeof store.people === 'object' ? store.people : {}
    const entries = Object.entries(people)
    if (entries.length === 0) return null

    const gid = msg?.groupId ? String(msg.groupId).trim() : ''
    const rawUid = String(msg?.userId ?? '').trim()
    const nickKey = normMemKey(msg?.nickname ?? '')
    const currentSelfId = resolveSelfId()
    const family = resolveFamilySet()
    const stopwords = new Set([...BASE_MENTION_STOPWORDS, resolveBotName(), normMemKey(resolveBotName())])

    const resolveByUid = (uid) => {
      if (!uid) return null
      if (people[uid] && typeof people[uid] === 'object' && String(people[uid].uid || uid) === uid) {
        return { uid, person: people[uid] }
      }
      if (!family.has(uid)) {
        for (const [key, p] of entries) {
          if (!family.has(key) && p && typeof p === 'object' && String(p.uid ?? '') === uid) return { uid, person: p }
        }
      }
      return null
    }

    let speakerUid = ''
    let speakerPerson = null
    const directSpeaker = resolveByUid(rawUid)
    if (directSpeaker) {
      speakerUid = directSpeaker.uid
      speakerPerson = directSpeaker.person
    } else if (nickKey) {
      for (const [uid, p] of entries) {
        if (!p || typeof p !== 'object' || family.has(uid) || family.has(String(p.uid)) || !gid || !p.byGroup?.[gid]) continue
        const candidates = [
          ...(p.callName ? [p.callName] : []),
          p.primaryName,
          ...(Array.isArray(p.aliases) ? p.aliases : []),
          ...(gid && p.byGroup?.[gid]?.cardName ? [p.byGroup[gid].cardName] : []),
        ]
        if (candidates.some((c) => normMemKey(c) === nickKey)) {
          speakerUid = String(p.uid || uid)
          speakerPerson = p
          break
        }
      }
    }

    const out = []
    if (speakerPerson && speakerUid) {
      const imp = buildPersonImpression(speakerPerson, gid, family)
      if (imp) {
        const displayName =
          cleanMemName((gid && speakerPerson.byGroup?.[gid]?.cardName) || speakerPerson.primaryName || msg?.nickname) ||
          speakerUid
        out.push(`\n（你认得说话的 ${displayName}（${speakerUid}）：${imp}）`)
      }
    }

    const mentionedUids = new Set()
    const mentionedList = []

    const addMention = (uid, person, fallbackName = '') => {
      if (!uid || uid === speakerUid || (currentSelfId && uid === currentSelfId)) return
      if (mentionedUids.has(uid) || !person || typeof person !== 'object') return
      const imp = buildPersonImpression(person, gid, family)
      if (!imp) return
      mentionedUids.add(uid)
      const displayName =
        cleanMemName((gid && person.byGroup?.[gid]?.cardName) || person.primaryName || fallbackName) || uid
      mentionedList.push({ uid, displayName, imp })
    }

    if (Array.isArray(msg?.atQqs)) {
      for (const rawAt of msg.atQqs) {
        const aq = String(rawAt ?? '').trim()
        const hit = resolveByUid(aq)
        if (!hit) continue
        addMention(hit.uid, hit.person)
        if (mentionedList.length >= 2) break
      }
    }

    if (mentionedList.length < 2) {
      const strippedText = stripMentionNoise(msg?.text ?? '')
      if (strippedText) {
        const lowerText = strippedText.toLowerCase()
        const matches = []
        for (const [key, p] of entries) {
          if (!p || typeof p !== 'object') continue
          const uid = String(p.uid || key)
          if (family.has(key) || family.has(uid) || uid === speakerUid || (currentSelfId && uid === currentSelfId) || mentionedUids.has(uid)) continue
          if (gid && !p.byGroup?.[gid]) continue
          const imp = buildPersonImpression(p, gid, family)
          if (!imp) continue
          const candidates = [
            ...(p.callName ? [p.callName] : []),
            ...(gid && p.byGroup?.[gid]?.cardName ? [p.byGroup[gid].cardName] : []),
            p.primaryName,
            ...(Array.isArray(p.aliases) ? p.aliases : []),
          ]
          let bestHit = null
          for (const rawCand of candidates) {
            const cand = cleanMemName(rawCand)
            const pos = findNameMatchIndex(strippedText, lowerText, cand, stopwords)
            if (pos < 0) continue
            const len = Array.from(cand).length
            if (!bestHit || len > bestHit.len || (len === bestHit.len && pos < bestHit.pos)) {
              bestHit = { cand, len, pos }
            }
          }
          if (bestHit) {
            matches.push({
              uid,
              person: p,
              inGroup: Boolean(gid && p.byGroup && p.byGroup[gid]),
              len: bestHit.len,
              pos: bestHit.pos,
              cand: bestHit.cand,
            })
          }
        }
        matches.sort((a, b) => {
          if (a.inGroup !== b.inGroup) return a.inGroup ? -1 : 1
          if (a.len !== b.len) return b.len - a.len
          return a.pos - b.pos
        })
        for (const m of matches) {
          addMention(m.uid, m.person, m.cand)
          if (mentionedList.length >= 2) break
        }
      }
    }

    for (const m of mentionedList.slice(0, 2)) {
      out.push(`\n（话里提到的 ${m.displayName}：${m.imp}）`)
    }

    return out.join('')
  }

  function readStoreFresh() {
    const curPath = resolvePath(storePath, DEFAULT_STORE_PATH)
    try {
      const parsed = JSON.parse(readFileSync(curPath, 'utf8'))
      if (parsed?.version === 2 && [parsed.groups, parsed.people].every(v => v && typeof v === 'object' && !Array.isArray(v))) return parsed
      throw new Error('记忆库格式错误')
    } catch (error) {
      if (error.code !== 'ENOENT') throw error
    }
    return { version: 2, updatedAt: new Date().toISOString(), groups: {}, people: {} }
  }

  function writeStoreAtomic(data) {
    const curPath = resolvePath(storePath, DEFAULT_STORE_PATH)
    mkdirSync(dirname(curPath), { recursive: true })
    const tmp = `${curPath}.tmp-${process.pid}-${Date.now()}`
    writeFileSync(tmp, `${JSON.stringify(data, null, 2)}\n`, 'utf8')
    renameSync(tmp, curPath)
    try {
      const st = statSync(curPath)
      storeCache = { path: curPath, at: Date.now(), mtimeMs: st.mtimeMs, size: st.size, data }
    } catch {
      storeCache = { path: curPath, at: 0, mtimeMs: -1, size: -1, data }
    }
  }

  function setCallName(args = {}) {
    return withStoreLock(resolvePath(storePath, DEFAULT_STORE_PATH), () => updateCallName(args))
  }

  function updateCallName({ verifiedMember = false, userId, callName = '', locked = true, displayName = '', groupId = '' } = {}) {
    const uid = String(userId ?? '').trim()
    if (!uid) return { ok: false, error: '缺少目标 QQ 号' }
    const cleaned = cleanCallName(callName)
    const family = resolveFamilySet()
    const store = readStoreFresh()
    if (!store.people || typeof store.people !== 'object') store.people = {}
    let person = store.people[uid]
    if (groupId && !person?.byGroup?.[groupId] && !verifiedMember) return { ok: false, error: '未确认本群成员' }
    if (!person || typeof person !== 'object') {
      const isFam = family.has(uid)
      person = {
        uid,
        primaryName: cleanMemName(displayName) || uid,
        aliases: [],
        locked: isFam,
        global: { relation: '', trait: '', avoid: '' },
        byGroup: {},
        interactions: 0,
        familiarity: isFam ? '自家人' : '新面孔',
        updatedAt: Date.now(),
      }
      store.people[uid] = person
    }
    if (groupId && displayName) {
      if (!person.byGroup || typeof person.byGroup !== 'object') person.byGroup = {}
      const gid = String(groupId).trim()
      if (!person.byGroup[gid]) person.byGroup[gid] = { cardName: cleanMemName(displayName), recent: '' }
      else if (!person.byGroup[gid].cardName) person.byGroup[gid].cardName = cleanMemName(displayName)
    }
    if (!cleaned) {
      person.callName = ''
      person.callNameLocked = false
    } else {
      person.callName = cleaned
      person.callNameLocked = Boolean(locked)
    }
    person.updatedAt = Date.now()
    store.updatedAt = new Date().toISOString()
    writeStoreAtomic(store)
    const shown =
      cleanMemName((groupId && person.byGroup?.[String(groupId)]?.cardName) || person.primaryName || displayName) || uid
    return {
      ok: true,
      uid,
      callName: person.callName,
      locked: Boolean(person.callNameLocked),
      displayName: shown,
      tier: computeFamiliarityTier(person, family),
    }
  }

  function listCallNames({ groupId = '', limit = 20 } = {}) {
    const store = loadStore()
    const family = resolveFamilySet()
    const gid = String(groupId ?? '').trim()
    const rows = []
    for (const [key, p] of Object.entries(store.people || {})) {
      if (!p || typeof p !== 'object') continue
      const cn = cleanCallName(p.callName || '')
      if (!cn) continue
      const uid = String(p.uid || key)
      const inGroup = Boolean(gid && p.byGroup && p.byGroup[gid])
      if (gid && !inGroup) continue
      const displayName = cleanMemName((gid && p.byGroup?.[gid]?.cardName) || p.primaryName || uid) || uid
      rows.push({
        uid,
        callName: cn,
        displayName,
        tier: computeFamiliarityTier(p, family) || '眼熟',
        locked: Boolean(p.locked),
        callNameLocked: Boolean(p.callNameLocked),
        interactions: Number(p.interactions || 0),
        inGroup,
      })
    }
    rows.sort((a, b) => {
      const aPri = a.inGroup || a.locked ? 1 : 0
      const bPri = b.inGroup || b.locked ? 1 : 0
      if (aPri !== bPri) return bPri - aPri
      if (a.locked !== b.locked) return a.locked ? -1 : 1
      return b.interactions - a.interactions
    })
    return rows.slice(0, Math.max(1, Math.min(50, Number(limit) || 20)))
  }

  function findPersonByQuery(query, groupId = '') {
    const raw = cleanMemName(query)
    if (!raw) return null
    const store = loadStore()
    const people = store.people || {}
    const gid = String(groupId ?? '').trim()
    if (/^\d{5,15}$/.test(raw)) {
      const p = people[raw]
      if (gid && !p?.byGroup?.[gid]) return null
      if (p) {
        return {
          uid: String(p.uid || raw),
          displayName: cleanMemName((gid && p.byGroup?.[gid]?.cardName) || p.primaryName || raw) || raw,
          callName: cleanCallName(p.callName || ''),
        }
      }
      return { uid: raw, displayName: raw, callName: '' }
    }
    const qKey = normMemKey(raw)
    if (!qKey) return null
    let partial = null
    for (const [key, p] of Object.entries(people)) {
      if (!p || typeof p !== 'object') continue
      const uid = String(p.uid || key)
      const inGroup = Boolean(gid && p.byGroup && p.byGroup[gid])
      if (gid && !inGroup) continue
      const names = [
        p.callName,
        gid && p.byGroup?.[gid]?.cardName,
        p.primaryName,
        ...(Array.isArray(p.aliases) ? p.aliases : []),
      ].map(cleanMemName).filter(Boolean)
      const displayName = cleanMemName((gid && p.byGroup?.[gid]?.cardName) || p.primaryName || uid) || uid
      if (names.some((n) => normMemKey(n) === qKey)) {
        return { uid, displayName, callName: cleanCallName(p.callName || '') }
      }
      if (!partial && names.some((n) => normMemKey(n).includes(qKey) || qKey.includes(normMemKey(n)))) {
        partial = { uid, displayName, callName: cleanCallName(p.callName || ''), inGroup }
      } else if (partial && !partial.inGroup && inGroup && names.some((n) => normMemKey(n).includes(qKey))) {
        partial = { uid, displayName, callName: cleanCallName(p.callName || ''), inGroup }
      }
    }
    return partial ? { uid: partial.uid, displayName: partial.displayName, callName: partial.callName } : null
  }

  return {
    recordChatLine,
    buildGroupBoardBlock,
    buildPeopleMemoryBlock,
    setCallName,
    listCallNames,
    findPersonByQuery,
    forgetSession(sid) {
      const key = canonSid(sid)
      for (const k of sessionState.keys()) if (k.startsWith(key + ':')) sessionState.delete(k)
    },
  }
}
