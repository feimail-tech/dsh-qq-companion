// stickers.js — 表情包登记表：纯函数 + 文件读写 + 跨进程 flock 互斥写锁。
//
// 登记表把“群里出现过的一张图”变成可复用的资产：
//   * 图片本体复制到 `qq-bridge-stickers/<hash>.<ext>`；
//   * 元数据（category / mood / description / 来源 / 发送次数）写在 `qq-bridge-stickers.json`。
//
// hash 取图片字节 sha256 的前 16 位十六进制（小写）—— 与 `qq-bridge-images/` 的文件名同构，
// 因此登记的图能直接命中宿主的图片描述缓存（省一次多模态调用）。

import { createHash } from 'node:crypto'
import { spawn } from 'node:child_process'
import { copyFileSync, existsSync, mkdirSync, readFileSync, renameSync, unlinkSync, writeFileSync } from 'node:fs'
import { basename, dirname, extname, join } from 'node:path'

export const STICKERS_FILE = 'qq-bridge-stickers.json'
export const STICKERS_DIR = 'qq-bridge-stickers'
export const STICKERS_TRASH_DIR = 'qq-bridge-stickers-trash'
/** 允许的表情包分类：self = 机器人本人形象 / 定制图；meme = 他人或泛用好玩梗图。 */
export const STICKER_CATEGORIES = ['self', 'meme']
export const HASH_LEN = 16
export const SHORT_HASH_LEN = 6

/** 归一化分类字段：允许中英文别名，未识别时返回 fallback（可传 '' 表示严格校验）。 */
export function normalizeCategory(value, fallback = 'meme') {
  const s = String(value ?? '')
    .trim()
    .toLowerCase()
  if (s === 'self' || s === '本人' || s === '自己' || s === '自画像' || s === '本喵') return 'self'
  if (s === 'meme' || s === '他人' || s === '别人' || s === '泛用' || s === '梗图' || s === 'other') return 'meme'
  return fallback
}

export function hashOfBuffer(buffer) {
  return createHash('sha256').update(buffer).digest('hex').slice(0, HASH_LEN)
}

export function shortHash(hash) {
  return String(hash ?? '')
    .trim()
    .toLowerCase()
    .slice(0, SHORT_HASH_LEN)
}

export function emptyStore() {
  return { version: 1, stickers: {} }
}

function normalizeStore(data) {
  if (!data || typeof data !== 'object') return emptyStore()
  const stickers =
    data.stickers && typeof data.stickers === 'object' && !Array.isArray(data.stickers) ? data.stickers : {}
  return { version: 1, stickers }
}

export function loadStickers(path) {
  try {
    return normalizeStore(JSON.parse(readFileSync(path, 'utf8')))
  } catch {
    return emptyStore()
  }
}

export function saveStickers(path, data) {
  try {
    mkdirSync(dirname(path), { recursive: true })
    const tmp = `${path}.tmp`
    writeFileSync(tmp, `${JSON.stringify(normalizeStore(data), null, 2)}\n`, 'utf8')
    renameSync(tmp, path)
    return true
  } catch {
    return false
  }
}

// 桥接和分拣服务是两个进程。优先使用内核 flock 持锁；若系统没有 flock（如纯 Windows）则退化为单进程读写。
export async function updateStickerStore(path, mutate) {
  mkdirSync(dirname(path), { recursive: true })
  const runMutate = () => {
    let store = emptyStore()
    try {
      const raw = JSON.parse(readFileSync(path, 'utf8'))
      if (!raw?.stickers || typeof raw.stickers !== 'object' || Array.isArray(raw.stickers)) throw new Error('表情库存损坏')
      store = normalizeStore(raw)
    } catch (error) { if (error.code !== 'ENOENT') throw error }
    const after = []
    const result = mutate(store, (fn) => after.push(fn))
    if (!saveStickers(path, store)) throw new Error('表情库存写入失败')
    for (const fn of after) fn()
    return result
  }

  if (process.platform === 'win32') {
    return runMutate()
  }

  const child = spawn('flock', ['-x', '-w', '15', path + '.lock', 'sh', '-c', 'printf 1; cat >/dev/null'], { stdio: ['pipe', 'pipe', 'ignore'] })
  const ended = new Promise((resolve) => {
    child.once('error', (err) => resolve(err))
    child.once('close', (code) => resolve(code === 0 ? true : false))
  })
  child.stdin.on('error', () => {})
  const acquired = await Promise.race([
    new Promise((r) => child.stdout.once('data', () => r(true))),
    ended.then((res) => (res && res.code === 'ENOENT' ? 'no-flock' : false)),
  ])
  if (acquired === 'no-flock') {
    return runMutate()
  }
  if (!acquired) throw new Error('表情库存写锁不可用')
  try {
    return runMutate()
  } finally {
    child.stdin.end()
    await ended
  }
}

export function upsertSticker(store, entry) {
  const s = store && typeof store === 'object' ? store : emptyStore()
  if (!s.stickers || typeof s.stickers !== 'object' || Array.isArray(s.stickers)) s.stickers = {}
  s.version = 1
  const hash = String(entry?.hash ?? '')
    .trim()
    .toLowerCase()
  if (hash === '') return null
  const prev = s.stickers[hash] && typeof s.stickers[hash] === 'object' ? s.stickers[hash] : {}
  const next = { ...prev, ...entry, hash }
  if (entry?.category !== undefined) next.category = normalizeCategory(entry.category, 'meme')
  else if (prev.category !== undefined) next.category = normalizeCategory(prev.category, 'meme')
  if (entry?.addedAt === undefined && prev.addedAt !== undefined) next.addedAt = prev.addedAt
  if (entry?.sentCount === undefined && prev.sentCount !== undefined) next.sentCount = prev.sentCount
  if (entry?.lastSentAt === undefined && prev.lastSentAt !== undefined) next.lastSentAt = prev.lastSentAt
  s.stickers[hash] = next
  return next
}

export function listStickers(store, { mood, category, query, offset, limit } = {}) {
  const s = normalizeStore(store)
  const c = normalizeCategory(category, '')
  const m = String(mood ?? '').trim()
  const q = String(query ?? '').trim().toLowerCase()
  let items = Object.values(s.stickers).filter((e) => e && typeof e === 'object')
  if (c !== '') items = items.filter((e) => normalizeCategory(e.category, 'meme') === c)
  if (m !== '') items = items.filter((e) => String(e.mood ?? '') === m)
  if (q !== '') {
    items = items.filter((e) => {
      const desc = String(e.description ?? '').toLowerCase()
      const em = String(e.mood ?? '').toLowerCase()
      const fh = String(e.hash ?? '').toLowerCase()
      const cat = normalizeCategory(e.category, 'meme').toLowerCase()
      return desc.includes(q) || em.includes(q) || fh.includes(q) || cat.includes(q)
    })
  }
  items.sort((a, b) => Number(b.addedAt ?? 0) - Number(a.addedAt ?? 0))
  const off = Number.isFinite(Number(offset)) && Number(offset) > 0 ? Math.floor(Number(offset)) : 0
  if (limit === undefined || limit === null) return off > 0 ? items.slice(off) : items
  const n = Number(limit)
  return Number.isFinite(n) && n >= 0 ? items.slice(off, off + Math.floor(n)) : (off > 0 ? items.slice(off) : items)
}

export function findSticker(store, { hash, mood, category } = {}) {
  const s = normalizeStore(store)
  const want = String(hash ?? '')
    .trim()
    .toLowerCase()
  if (want !== '') {
    if (s.stickers[want]) return s.stickers[want]
    for (const [h, e] of Object.entries(s.stickers)) {
      if (h.toLowerCase().startsWith(want)) return e
    }
    return null
  }
  const m = String(mood ?? '').trim()
  const c = normalizeCategory(category, '')
  if (m === '' && c === '') return null
  return listStickers(s, { mood: m, category: c, limit: 1 })[0] ?? null
}

/** 安全移除一条登记项：从登记表删除条目，若提供 baseDir + trashDir 则把图片本体移入回收站目录（绝不硬删）。 */
export function removeSticker(store, hash, { baseDir, trashDir } = {}) {
  const s = store && typeof store === 'object' ? store : emptyStore()
  if (!s.stickers || typeof s.stickers !== 'object' || Array.isArray(s.stickers)) return null
  const found = findSticker(s, { hash })
  if (!found || !found.hash) return null
  delete s.stickers[found.hash]
  let trashedTo = null
  if (baseDir && trashDir && found.file) {
    const srcFile = join(baseDir, String(found.file))
    if (existsSync(srcFile)) {
      const destDir = join(baseDir, trashDir)
      mkdirSync(destDir, { recursive: true })
      const destFile = join(destDir, basename(srcFile))
      try {
        renameSync(srcFile, destFile)
      } catch {
        copyFileSync(srcFile, destFile)
        unlinkSync(srcFile)
      }
      trashedTo = destFile
    }
  }
  return { removed: found, trashedTo }
}

export function importSticker({ store, srcPath, destDir, mood, description, category, source }) {
  const data = readFileSync(srcPath)
  const hash = hashOfBuffer(data)
  const rawExt = extname(String(srcPath ?? ''))
    .replace(/^\./, '')
    .toLowerCase()
  const ext = rawExt === '' ? 'png' : rawExt
  const name = `${hash}.${ext}`
  const destPath = join(destDir, name)
  mkdirSync(destDir, { recursive: true })
  if (!existsSync(destPath)) copyFileSync(srcPath, destPath)

  const prev = findSticker(store, { hash })
  const resolvedCategory = normalizeCategory(category, prev?.category ? normalizeCategory(prev.category, 'meme') : 'meme')
  const entry = {
    hash,
    category: resolvedCategory,
    mood: String(mood ?? '').trim(),
    description: String(description ?? '').trim(),
    file: `${basename(destDir)}/${name}`,
    ext,
    source: String(source ?? '').trim(),
    ...(prev ? {} : { addedAt: Date.now(), sentCount: 0, lastSentAt: null }),
  }
  return upsertSticker(store, entry)
}
