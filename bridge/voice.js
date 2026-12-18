// voice.js — Optional TTS voice synthesis helpers for dsh-qq-bridge (BreezeBlue Cloud TTS compatible).

import { existsSync, mkdirSync, readdirSync, readFileSync, statSync, unlinkSync, writeFileSync } from 'node:fs'
import { homedir } from 'node:os'
import { join } from 'node:path'

export const DEFAULT_VOICE_BASE_URL = 'https://api.breeze.blue/v1'
export const DEFAULT_VOICE_ID = ''
export const DEFAULT_VOICE_INSTRUCTIONS =
  '标准普通话，声音清晰自然，语速适中流畅，像跟熟人轻松聊天。'
export const DEFAULT_GUIDANCE_SCALE = 3.2
export const DEFAULT_MAX_CHARS = 180
export const DEFAULT_VOICE_AUTO_ENABLED = false
export const DEFAULT_VOICE_AUTO_PROBABILITY = 0.08
export const DEFAULT_VOICE_AUTO_MIN_CHARS = 6
export const DEFAULT_VOICE_AUTO_MAX_CHARS = 48
export const DEFAULT_VOICE_AUTO_COOLDOWN_SECONDS = 180

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

function readKeyFromFile(filePath) {
  try {
    if (!filePath || !existsSync(filePath)) return ''
    const raw = readFileSync(filePath, 'utf8').trim()
    if (!raw) return ''
    if (raw.startsWith('{')) {
      const parsed = JSON.parse(raw)
      return String(parsed?.api_key ?? parsed?.key ?? '').trim()
    }
    return raw.split(/\r?\n/)[0].trim()
  } catch {
    return ''
  }
}

/**
 * Resolve TTS API key fresh per call (credentials -> env -> optional key file).
 */
export async function resolveBreezeApiKey({
  credentials = null,
  apiKeyEnv = 'BREEZE_API_KEY',
  keyFilePath = join(process.env.DSH_HOME || join(homedir(), '.dsh'), '.breeze-voice.key'),
} = {}) {
  if (credentials && apiKeyEnv) {
    try {
      const hit = await credentials.resolve(apiKeyEnv)
      if (hit?.value && String(hit.value).trim()) return String(hit.value).trim()
    } catch {
      // fall through
    }
  }
  if (apiKeyEnv && process.env[apiKeyEnv] && String(process.env[apiKeyEnv]).trim()) {
    return String(process.env[apiKeyEnv]).trim()
  }
  const fromLocal = readKeyFromFile(keyFilePath)
  if (fromLocal) return fromLocal
  return ''
}

/**
 * Strip [QQ] tags, code blocks, URLs, Markdown symbols, and non-speech stage cues,
 * then truncate gently on sentence boundaries within maxChars.
 */
export function cleanSpeechText(rawText, maxChars = DEFAULT_MAX_CHARS) {
  const text = String(rawText ?? '')
    .replace(/\[\/?QQ(?:_SILENT)?\]/gi, ' ')
    .replace(/\[(?:笑|轻笑|偷笑|捂嘴笑|憨笑|坏笑|大笑|嗤笑|苦笑|叹气|轻叹|喘气|呼吸|哼|哭|抽泣|咳嗽|清嗓)[^\]\r\n]{0,4}\]/g, '')
    .replace(/\((?:laugh|laughs|sigh|sighs|giggle|giggles|chuckle|chuckles|cough|whisper)\)/gi, '')
    .replace(/```[\s\S]*?```/g, ' ')
    .replace(/`([^`]+)`/g, '$1')
    .replace(/https?:\/\/\S+/gi, ' ')
    .replace(/[—─]{2,}|……+|\.{3,}/g, '，')
    .replace(/[*_~#>]/g, '')
    .replace(/\r?\n+/g, '，')
    .replace(/([。！？?!])[，,]+/g, '$1')
    .replace(/[，,]{2,}/g, '，')
    .replace(/^[，,]+|[，,]+$/g, '')
    .replace(/\s+/g, ' ')
    .trim()

  const limit = Math.max(10, Math.min(600, Number(maxChars) || DEFAULT_MAX_CHARS))
  const chars = Array.from(text)
  if (chars.length <= limit) return text

  const sliced = chars.slice(0, limit).join('')
  const lastStop = Math.max(
    sliced.lastIndexOf('。'),
    sliced.lastIndexOf('！'),
    sliced.lastIndexOf('？'),
    sliced.lastIndexOf('～'),
    sliced.lastIndexOf('，'),
    sliced.lastIndexOf('!'),
  )
  if (lastStop >= Math.floor(limit * 0.55)) {
    return sliced.slice(0, lastStop + 1).trim()
  }
  return sliced.trim()
}

const AUTO_VOICE_CJK_RE = /[\u4e00-\u9fff]/g
const AUTO_VOICE_FORBIDDEN_RE =
  /```|~~~|`|https?:\/\/|www\.|\[CQ:|\[图片|\[表情|\[引用|\[语音|\b\d{6,}\b|(?:^|\s)@\S|(?:^|\n)\s*(?:[-*#>]|\d+\.)\s|[A-Za-z]:\\|\/(?:home|mnt|etc|usr|var)\/|\|/i

/**
 * Determine whether an outbound reply is suitable for automatic short-reply voice synthesis.
 */
export function isEligibleForAutoVoice(
  rawText,
  {
    minChars = DEFAULT_VOICE_AUTO_MIN_CHARS,
    maxChars = DEFAULT_VOICE_AUTO_MAX_CHARS,
  } = {},
) {
  const raw = String(rawText ?? '').trim()
  if (!raw) return false
  if ((raw.match(/\r?\n/g) ?? []).length > 1) return false
  if (AUTO_VOICE_FORBIDDEN_RE.test(raw)) return false

  const lo = Math.max(2, Number(minChars) || DEFAULT_VOICE_AUTO_MIN_CHARS)
  const hi = Math.max(lo, Number(maxChars) || DEFAULT_VOICE_AUTO_MAX_CHARS)
  const cleaned = cleanSpeechText(raw, hi + 20)
  const len = Array.from(cleaned).length
  if (len < lo || len > hi) return false

  const cjkCount = (cleaned.match(AUTO_VOICE_CJK_RE) ?? []).length
  if (cjkCount < 4) return false
  return true
}

export function buildVoiceInstructions(baseInstructions, mood = '') {
  const base = String(baseInstructions || DEFAULT_VOICE_INSTRUCTIONS).trim()
  const extra = String(mood ?? '')
    .replace(/小声|耳语|贴耳|气声|气音|轻声|犯困|慵懒|呢喃|叹气/g, '')
    .trim()
  if (!extra) return base
  return `${base} 这句话带上「${extra.slice(0, 60)}」的清晰自然口吻。`
}

/**
 * Synthesize MP3 via BreezeBlue-compatible Cloud TTS endpoint with 429 retry and sanitized errors.
 */
export async function synthesizeBreezeVoice({
  apiKey,
  baseUrl = DEFAULT_VOICE_BASE_URL,
  voiceId = DEFAULT_VOICE_ID,
  text,
  instructions = DEFAULT_VOICE_INSTRUCTIONS,
  guidanceScale = DEFAULT_GUIDANCE_SCALE,
  timeoutMs = 35000,
}) {
  if (!apiKey) {
    return {
      ok: false,
      kind: 'config',
      error: '语音通道还没配好密钥，先打字聊吧。',
      raw: 'missing TTS API key',
    }
  }
  const cleanVoiceId = String(voiceId ?? '').trim()
  if (!cleanVoiceId) {
    return {
      ok: false,
      kind: 'config',
      error: '语音功能还没配置音色 ID（voiceId），先打字聊吧。',
      raw: 'missing voiceId',
    }
  }
  const cleanBase = String(baseUrl || DEFAULT_VOICE_BASE_URL).replace(/\/+$/, '')
  const url = `${cleanBase}/text-to-speech/${encodeURIComponent(cleanVoiceId)}?output_format=mp3`
  const payload = {
    text,
    model_id: 'breeze-tts-2',
    voice_settings: {
      guidance_scale: Math.max(1, Math.min(10, Number(guidanceScale) || DEFAULT_GUIDANCE_SCALE)),
    },
  }
  if (instructions && String(instructions).trim()) {
    payload.instructions = String(instructions).trim()
  }

  const startedAt = Date.now()
  let lastError = null
  for (let attempt = 1; attempt <= 3; attempt++) {
    const ctrl = new AbortController()
    const timer = setTimeout(() => ctrl.abort(), Math.max(5000, Number(timeoutMs) || 35000))
    try {
      const res = await fetch(url, {
        method: 'POST',
        headers: {
          'xi-api-key': apiKey,
          'Content-Type': 'application/json',
          Accept: 'audio/mpeg',
        },
        body: JSON.stringify(payload),
        signal: ctrl.signal,
      })

      if (res.ok) {
        const arr = await res.arrayBuffer()
        const audioBuffer = Buffer.from(arr)
        if (audioBuffer.length < 256) {
          return {
            ok: false,
            kind: 'bad_audio',
            error: '刚才没录出声音，过会儿再试吧。',
            raw: `audio too small (${audioBuffer.length} bytes)`,
          }
        }
        return {
          ok: true,
          audioBuffer,
          elapsedMs: Date.now() - startedAt,
        }
      }

      const bodyText = (await res.text().catch(() => '')).slice(0, 240)
      if (res.status === 429 && attempt < 3) {
        await sleep(1400 * attempt)
        continue
      }
      if (res.status === 401 || res.status === 403) {
        return {
          ok: false,
          kind: 'auth',
          error: '语音通道密钥无效或已过期，先打字聊吧。',
          raw: `HTTP ${res.status}: ${bodyText}`,
        }
      }
      if (res.status === 429) {
        return {
          ok: false,
          kind: 'rate',
          error: '语音服务这会儿排队满了，稍微等一小会儿再试~',
          raw: `HTTP 429: ${bodyText}`,
        }
      }
      lastError = {
        ok: false,
        kind: res.status >= 400 && res.status < 500 ? 'bad_request' : 'upstream',
        error: '语音刚才没发出来，先打字聊吧。',
        raw: `HTTP ${res.status}: ${bodyText}`,
      }
      if (res.status >= 500 && attempt < 2) {
        await sleep(1000)
        continue
      }
      return lastError
    } catch (error) {
      const msg = String(error?.message ?? error).slice(0, 180)
      lastError = {
        ok: false,
        kind: 'network',
        error: '语音服务连得有点慢，这次先打字聊吧。',
        raw: msg,
      }
      if (attempt < 2) {
        await sleep(800)
        continue
      }
      return lastError
    } finally {
      clearTimeout(timer)
    }
  }
  return lastError || { ok: false, kind: 'unknown', error: '语音合成未成功。' }
}

export function saveVoiceCache(cacheDir, audioBuffer, { prefix = 'voice' } = {}, maxFiles = 50) {
  try {
    mkdirSync(cacheDir, { recursive: true })
    const file = join(cacheDir, `${prefix}-${Date.now()}-${Math.random().toString(16).slice(2, 8)}.mp3`)
    writeFileSync(file, audioBuffer)
    const entries = readdirSync(cacheDir)
      .filter((f) => f.endsWith('.mp3'))
      .map((f) => {
        const p = join(cacheDir, f)
        try {
          return { p, mtime: statSync(p).mtimeMs }
        } catch {
          return null
        }
      })
      .filter(Boolean)
      .sort((a, b) => b.mtime - a.mtime)
    for (const stale of entries.slice(maxFiles)) {
      try {
        unlinkSync(stale.p)
      } catch {
        // ignore
      }
    }
    return file
  } catch {
    return ''
  }
}
