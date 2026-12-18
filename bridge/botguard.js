// botguard.js — Anti-AI-loop guard & outbound leak sanitizer for dsh-qq-bridge.

import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs'
import { dirname } from 'node:path'

export const DEFAULT_BOT_GUARD_MAX_REPLIES = 3
export const DEFAULT_BOT_GUARD_WINDOW_MINUTES = 30
export const DEFAULT_AUTO_PINGPONG_TURNS = 5
export const DEFAULT_AUTO_PINGPONG_BOTNAME_TURNS = 3
export const DEFAULT_AUTO_PINGPONG_WINDOW_MINUTES = 10
export const DEFAULT_AUTO_SUSPECT_TTL_HOURS = 6
export const DEFAULT_PINGPONG_GAP_MS = 90_000

const BOT_NAME_RE = /(?:^|[\s_\-[\]【】()（）])(?:bot|ai)(?:$|[\s_\-[\]【】()（）])|机器人|人工智能|ai助手|ai猫|ai娘/i

// ── Outbound leak sanitizer ─────────────────────────────────────────────────

const HUNYUAN_CALLS_BLOCK_RE = /<tool_calls:([0-9a-f]{4,16})>[\s\S]*?<\/tool_calls:\1>/gi
const HUNYUAN_CALL_BLOCK_RE = /<tool_call:([0-9a-f]{4,16})>[\s\S]*?<\/tool_call:\1>/gi
const HUNYUAN_SILENT_TAIL_RE = /<\/?arg_(?:key|value):[0-9a-f]{4,16}>\s*(?:<arg_key:[0-9a-f]{4,16}>\s*)?QQ_SILENT\]?/gi
const HUNYUAN_STRAY_TAG_RE = /<\/?(?:tool_calls|tool_call|arg_key|arg_value):[0-9a-f]{4,16}>/gi
const DSML_CALLS_BLOCK_RE = /<[^>]*DSML[^>]*calls>[\s\S]*?<\/[^>]*DSML[^>]*calls>/gi
const DSML_STRAY_TAG_RE = /<\/?[^>\n]*(?:\|\s*DSML\s*\||[\uff5c]+\s*DSML\s*[\uff5c]+)[^>\n]*>/gi
const XML_FN_BLOCK_RE = /<(?:function_calls|tool_calls)>[\s\S]*?<\/(?:function_calls|tool_calls)>/gi
const XML_INVOKE_BLOCK_RE = /<invoke\b[^>]*>[\s\S]*?<\/invoke>/gi
const XML_STRAY_TOOL_TAG_RE = /<\/?(?:function_calls|function_call|tool_calls|tool_call|invoke|parameter)(?:\s+[^>\n]*)?>/gi
const BRIDGE_MEDIA_PLACEHOLDER_RE = /\[(?:图片|表情包|视频|语音)#[0-9a-f]{4,16}\]/gi
const BARE_QQ_SILENT_RE = /\[?QQ_SILENT\]/gi
const BARE_BRIDGE_FUNC_RE = /\b(?:qq_bridge_(?:send|sticker|draw|voice|poke|listen|status|transcribe|napcat)|ask_owner|memory_(?:remember|recall)|describeImage)\s*\([^)\n]{0,300}\)/gi

/**
 * Strip leaked model tool-call markup and internal bridge media placeholders
 * from outbound QQ text without touching normal prose, QQ faces, or emoji.
 */
export function sanitizeOutboundLeaks(text) {
  let out = String(text ?? '')
  if (!out) return ''

  out = out
    .replace(HUNYUAN_CALLS_BLOCK_RE, '')
    .replace(HUNYUAN_CALL_BLOCK_RE, '')
    .replace(HUNYUAN_SILENT_TAIL_RE, '')
    .replace(HUNYUAN_STRAY_TAG_RE, '')
    .replace(DSML_CALLS_BLOCK_RE, '')
    .replace(DSML_STRAY_TAG_RE, '')
    .replace(XML_FN_BLOCK_RE, '')
    .replace(XML_INVOKE_BLOCK_RE, '')
    .replace(XML_STRAY_TOOL_TAG_RE, '')
    .replace(BRIDGE_MEDIA_PLACEHOLDER_RE, '')
    .replace(BARE_QQ_SILENT_RE, '')
    .replace(BARE_BRIDGE_FUNC_RE, '')

  out = out.replace(/[ \t]{2,}/g, ' ').replace(/\n{3,}/g, '\n\n').trim()
  return out
}

// ── Admin QQ command parsing ────────────────────────────────────────────────

const BOT_ADD_RE = /^[/／](?:拉黑|bot拉黑|bot\s+add)\s*([\s\S]*)$/i
const BOT_DEL_RE = /^[/／](?:解黑|取消拉黑|bot解黑|bot\s+(?:remove|del|unblock))\s*([\s\S]*)$/i
const BOT_LIST_RE = /^[/／](?:黑名单|bot黑名单|bot列表|bot\s+list)\s*$/i

function stripLeadingPrefix(rawText) {
  return String(rawText ?? '')
    .replace(/^(?:\s*(?:\[引用[^\]]*\]|@你)\s*)+/u, '')
    .trim()
}

export function matchBotGuardCommand(text) {
  const clean = stripLeadingPrefix(text)
  if (!clean) return { hit: false }
  if (BOT_LIST_RE.test(clean)) return { hit: true, action: 'list', argText: '' }
  let m = BOT_ADD_RE.exec(clean)
  if (m) return { hit: true, action: 'add', argText: (m[1] ?? '').trim() }
  m = BOT_DEL_RE.exec(clean)
  if (m) return { hit: true, action: 'remove', argText: (m[1] ?? '').trim() }
  return { hit: false }
}

export function parseTargetFromCommand(argText, atQqs = [], selfId = '') {
  const selfStr = String(selfId ?? '').trim()
  const raw = String(argText ?? '').replace(/@(\d+)\b/g, (token, uid) => uid === selfStr ? '' : token).trim()
  const atList = (Array.isArray(atQqs) ? atQqs : [])
    .map((q) => String(q ?? '').trim())
    .filter((q) => /^\d{5,15}$/.test(q) && q !== selfStr)

  let userId = ''
  let note = raw

  const leadMatch = /^(?:@)?(\d{5,15})\b\s*([\s\S]*)$/.exec(raw)
  if (leadMatch) {
    userId = leadMatch[1]
    note = (leadMatch[2] ?? '').trim()
  } else if (atList.length > 0) {
    userId = atList[0]
    note = raw.replace(new RegExp(`@${userId}\\b`, 'g'), '').trim()
  } else {
    const anyNum = /\b(\d{5,15})\b/.exec(raw)
    if (anyNum) {
      userId = anyNum[1]
      note = raw.replace(anyNum[0], '').trim()
    }
  }
  return { userId, note }
}

// ── State & BotGuard core ───────────────────────────────────────────────────

function emptyState() {
  return {
    version: 1,
    manualBlacklist: {},
    manualRemoved: {},
    suspectedBots: {},
    humanExempt: {},
    replyHistory: {},
  }
}

export function looksLikeBotName(nickname) {
  const s = String(nickname ?? '').trim()
  if (!s) return false
  return BOT_NAME_RE.test(s)
}

export function createBotGuard({ statePath, logger = console } = {}) {
  let state = emptyState()

  function load() {
    if (!statePath || !existsSync(statePath)) return
    try {
      const parsed = JSON.parse(readFileSync(statePath, 'utf8'))
      if (parsed && typeof parsed === 'object') {
        state = {
          version: 1,
          manualBlacklist: parsed.manualBlacklist && typeof parsed.manualBlacklist === 'object' ? parsed.manualBlacklist : {},
          manualRemoved: parsed.manualRemoved && typeof parsed.manualRemoved === 'object' ? parsed.manualRemoved : {},
          suspectedBots: parsed.suspectedBots && typeof parsed.suspectedBots === 'object' ? parsed.suspectedBots : {},
          humanExempt: parsed.humanExempt && typeof parsed.humanExempt === 'object' ? parsed.humanExempt : {},
          replyHistory: parsed.replyHistory && typeof parsed.replyHistory === 'object' ? parsed.replyHistory : {},
        }
      }
    } catch (error) {
      logger?.warn?.(`botguard load failed: ${error?.message ?? error}`)
    }
  }

  function save() {
    if (!statePath) return
    try {
      mkdirSync(dirname(statePath), { recursive: true })
      const tmp = `${statePath}.tmp`
      writeFileSync(tmp, JSON.stringify(state, null, 2) + '\n', 'utf8')
      renameSync(tmp, statePath)
    } catch (error) {
      logger?.warn?.(`botguard save failed: ${error?.message ?? error}`)
    }
  }

  load()

  const pingPong = new Map()

  function bucketOf(groupId, userId) {
    const uid = String(userId ?? '').trim()
    if (!uid) return ''
    return groupId ? `group:${groupId}:${uid}` : `private:${uid}`
  }

  function isAdminOrSelf(userId, settings = {}) {
    const uid = String(userId ?? '').trim()
    if (!uid) return false
    if (settings.selfId && String(settings.selfId) === uid) return true
    const wl = Array.isArray(settings.whitelist) ? settings.whitelist.map(String) : []
    return wl.includes(uid)
  }

  function pruneSuspected(now = Date.now()) {
    let changed = false
    for (const [uid, info] of Object.entries(state.suspectedBots)) {
      if (!info || (info.expiresAt && now >= Number(info.expiresAt))) {
        delete state.suspectedBots[uid]
        changed = true
      }
    }
    return changed
  }

  function effectiveManualMap(settings = {}) {
    const map = new Map()
    const cfgList = Array.isArray(settings.botBlacklist) ? settings.botBlacklist : []
    for (const item of cfgList) {
      const uid = typeof item === 'string' ? item.trim() : String(item?.userId ?? '').trim()
      if (!uid) continue
      if (state.manualRemoved[uid]) continue
      const note = typeof item === 'object' && item?.note ? String(item.note) : '配置预置'
      map.set(uid, { userId: uid, note, source: 'config' })
    }
    for (const [uid, info] of Object.entries(state.manualBlacklist)) {
      if (!uid) continue
      map.set(uid, {
        userId: uid,
        note: String(info?.note ?? ''),
        addedAt: info?.addedAt ?? null,
        addedBy: info?.addedBy ?? null,
        source: 'manual',
      })
    }
    return map
  }

  function pruneReplyHistory(bucket, windowMs, now = Date.now()) {
    const list = Array.isArray(state.replyHistory[bucket]) ? state.replyHistory[bucket] : []
    const kept = list.filter((ts) => Number.isFinite(ts) && now - ts < windowMs && now >= ts)
    if (kept.length !== list.length) {
      if (kept.length === 0) delete state.replyHistory[bucket]
      else state.replyHistory[bucket] = kept
    }
    return kept
  }

  function getStatus(userId, groupId, settings = {}, now = Date.now()) {
    const uid = String(userId ?? '').trim()
    const enabled = settings.botGuardEnabled !== false
    const max = Math.max(0, Math.floor(Number(settings.botGuardMaxReplies ?? DEFAULT_BOT_GUARD_MAX_REPLIES)))
    const windowMinutes = Math.max(1, Number(settings.botGuardWindowMinutes ?? DEFAULT_BOT_GUARD_WINDOW_MINUTES))
    const windowMs = windowMinutes * 60_000

    if (!enabled || !uid || isAdminOrSelf(uid, settings)) {
      return {
        guarded: false,
        source: null,
        note: '',
        used: 0,
        max,
        remaining: max,
        windowMinutes,
        isFinalReply: false,
        isMuted: false,
        resetInMin: 0,
      }
    }

    if (pruneSuspected(now)) save()

    const manual = effectiveManualMap(settings).get(uid)
    const suspected = state.suspectedBots[uid]
    const source = manual ? 'manual' : suspected ? 'suspected' : null
    if (!source) {
      return {
        guarded: false,
        source: null,
        note: '',
        used: 0,
        max,
        remaining: max,
        windowMinutes,
        isFinalReply: false,
        isMuted: false,
        resetInMin: 0,
      }
    }

    const bucket = bucketOf(groupId, uid)
    const recent = pruneReplyHistory(bucket, windowMs, now)
    const used = recent.length
    const remaining = Math.max(0, max - used)
    const isMuted = used >= max
    const isFinalReply = !isMuted && max > 0 && used === max - 1
    const resetInMin = recent.length > 0
      ? Math.max(1, Math.ceil((windowMs - (now - recent[0])) / 60_000))
      : 0

    return {
      guarded: true,
      source,
      note: manual ? manual.note : String(suspected?.reason ?? '自动识别疑似AI'),
      used,
      max,
      remaining,
      windowMinutes,
      isFinalReply,
      isMuted,
      resetInMin,
    }
  }

  function observeInbound({ userId, groupId, nickname, settings = {}, now = Date.now() }) {
    if (settings.botGuardEnabled === false || settings.botGuardAutoDetect === false) return { detected: false }
    const uid = String(userId ?? '').trim()
    if (!uid || !groupId) return { detected: false }
    if (isAdminOrSelf(uid, settings)) return { detected: false }
    if (state.humanExempt[uid]) return { detected: false }
    if (effectiveManualMap(settings).has(uid)) return { detected: false }

    const bucket = bucketOf(groupId, uid)
    const entry = pingPong.get(bucket)
    if (!entry || !entry.lastSelfReplyAt) return { detected: false }

    const gapMs = now - entry.lastSelfReplyAt
    if (gapMs < 0 || gapMs > DEFAULT_PINGPONG_GAP_MS) return { detected: false }

    if (entry.countedForReplyAt === entry.lastSelfReplyAt) return { detected: false }
    entry.countedForReplyAt = entry.lastSelfReplyAt

    const winMin = Math.max(1, Number(settings.botGuardAutoWindowMinutes ?? DEFAULT_AUTO_PINGPONG_WINDOW_MINUTES))
    const winMs = winMin * 60_000
    entry.turns = entry.turns.filter((t) => now - t < winMs)
    entry.turns.push(now)

    const baseThreshold = Math.max(2, Math.floor(Number(settings.botGuardAutoPingPongTurns ?? DEFAULT_AUTO_PINGPONG_TURNS)))
    const botNameThreshold = Math.max(2, Math.min(baseThreshold, DEFAULT_AUTO_PINGPONG_BOTNAME_TURNS))
    const threshold = looksLikeBotName(nickname) ? botNameThreshold : baseThreshold

    if (entry.turns.length >= threshold) {
      const ttlHours = Math.max(1, Number(settings.botGuardAutoTtlHours ?? DEFAULT_AUTO_SUSPECT_TTL_HOURS))
      const spanMin = Math.max(1, Math.round((now - entry.turns[0]) / 60_000))
      const reason = `连续互聊${entry.turns.length}轮/${spanMin}分钟${looksLikeBotName(nickname) ? '·含Bot昵称' : ''}`
      state.suspectedBots[uid] = {
        userId: uid,
        nickname: String(nickname ?? ''),
        groupId: String(groupId),
        reason,
        detectedAt: now,
        expiresAt: now + ttlHours * 3600_000,
      }
      save()
      logger?.info?.(`botguard auto-detected suspected AI: ${uid} (${nickname || 'unknown'}) in group ${groupId}: ${reason}`)
      return { detected: true, reason }
    }
    return { detected: false }
  }

  function recordReplyToPeer({ userId, groupId, settings = {}, now = Date.now() }) {
    const uid = String(userId ?? '').trim()
    if (!uid || isAdminOrSelf(uid, settings)) return
    const bucket = bucketOf(groupId, uid)
    if (!bucket) return

    const entry = pingPong.get(bucket) ?? { lastSelfReplyAt: 0, countedForReplyAt: 0, turns: [] }
    entry.lastSelfReplyAt = now
    pingPong.set(bucket, entry)

    const windowMinutes = Math.max(1, Number(settings.botGuardWindowMinutes ?? DEFAULT_BOT_GUARD_WINDOW_MINUTES))
    const windowMs = windowMinutes * 60_000
    const recent = pruneReplyHistory(bucket, windowMs, now)
    recent.push(now)
    state.replyHistory[bucket] = recent
    save()
  }

  function addManual(userId, { note = '', addedBy = '' } = {}, now = Date.now()) {
    const uid = String(userId ?? '').trim()
    if (!/^\d{5,15}$/.test(uid)) return { ok: false, error: 'QQ 号格式不对。' }
    delete state.manualRemoved[uid]
    delete state.humanExempt[uid]
    delete state.suspectedBots[uid]
    state.manualBlacklist[uid] = {
      userId: uid,
      note: String(note ?? '').trim(),
      addedAt: now,
      addedBy: String(addedBy ?? ''),
    }
    save()
    return { ok: true, userId: uid, note: state.manualBlacklist[uid].note }
  }

  function removeManual(userId, { exemptHuman = true } = {}, now = Date.now()) {
    const uid = String(userId ?? '').trim()
    if (!/^\d{5,15}$/.test(uid)) return { ok: false, error: 'QQ 号格式不对。' }
    const hadManual = Boolean(state.manualBlacklist[uid])
    const hadSuspected = Boolean(state.suspectedBots[uid])
    delete state.manualBlacklist[uid]
    delete state.suspectedBots[uid]
    state.manualRemoved[uid] = { removedAt: now }
    if (exemptHuman) {
      state.humanExempt[uid] = { addedAt: now }
    }
    for (const k of Object.keys(state.replyHistory)) {
      if (k.endsWith(`:${uid}`)) delete state.replyHistory[k]
    }
    for (const k of pingPong.keys()) {
      if (k.endsWith(`:${uid}`)) pingPong.delete(k)
    }
    save()
    return { ok: true, userId: uid, hadManual, hadSuspected }
  }

  function formatSummary(groupId, settings = {}, now = Date.now()) {
    if (groupId) return '完整黑名单和备注仅供管理员私聊查看。'
    if (pruneSuspected(now)) save()
    const max = Math.max(0, Math.floor(Number(settings.botGuardMaxReplies ?? DEFAULT_BOT_GUARD_MAX_REPLIES)))
    const winMin = Math.max(1, Number(settings.botGuardWindowMinutes ?? DEFAULT_BOT_GUARD_WINDOW_MINUTES))
    const manualMap = effectiveManualMap(settings)
    const lines = [`防AI死聊策略：每 ${winMin} 分钟最多回复 ${max} 次（第 ${max} 次提醒收尾，超限切断唤醒）`]

    if (manualMap.size === 0) {
      lines.push('手动黑名单：（空）')
    } else {
      lines.push('手动黑名单：')
      for (const [uid, info] of manualMap.entries()) {
        const st = getStatus(uid, groupId, settings, now)
        const noteStr = info.note ? `（${info.note}）` : ''
        const muteStr = st.isMuted ? `，已静音（约 ${st.resetInMin} 分钟后恢复）` : ''
        lines.push(`- ${uid}${noteStr}：本窗口已回 ${st.used}/${st.max}${muteStr}`)
      }
    }

    const suspEntries = Object.values(state.suspectedBots)
    if (suspEntries.length === 0) {
      lines.push('自动识别疑似AI：（无）')
    } else {
      lines.push('自动识别疑似AI：')
      for (const info of suspEntries) {
        const st = getStatus(info.userId, groupId, settings, now)
        const leftHr = Math.max(1, Math.ceil((Number(info.expiresAt) - now) / 3600_000))
        lines.push(`- ${info.userId}${info.nickname ? `（${info.nickname}）` : ''}：${info.reason}，本窗口 ${st.used}/${st.max}，剩余观察约 ${leftHr}h`)
      }
    }
    lines.push('指令：/拉黑 @某人或QQ号 [备注]｜/解黑 @某人或QQ号｜/黑名单')
    return lines.join('\n')
  }

  function buildFinalReplyHint({ userId, nickname, max, windowMinutes }) {
    const who = nickname ? `${nickname}（${userId}）` : String(userId)
    return `\n（防死聊提醒：${who} 在防AI死聊名单中，这是你 ${windowMinutes} 分钟内对 Ta 的最后一次回复（第 ${max}/${max} 次）。这句自然收尾即可，不要反问或抛新话题；发完后桥接层会暂时切断对 Ta 的唤醒。）`
  }

  return {
    getStatus,
    observeInbound,
    recordReplyToPeer,
    addManual,
    removeManual,
    formatSummary,
    buildFinalReplyHint,
    _state: () => state,
  }
}
