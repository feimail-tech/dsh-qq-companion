/**
 * dsh-qq-memory — 群友记忆工具（兼容 Memory V2.5 memory_store.json 与旧版 memories.jsonl）。
 *
 * - memory_recall 优先读取同目录 memory_store.json（仅读取 global.relation / global.trait / aliases，
 *   绝不跨群读取或泄漏 byGroup 近况），未命中时回退 memories.jsonl。
 * - memory_remember 过滤运维垃圾，保护 locked: true 及 protectedUids 的 global.relation 不被覆写，
 *   并在 jsonl 层保留 Jaccard + containment 去重（补细节的长句覆盖旧短句、短句不覆盖长句）。
 */
import { readFileSync, writeFileSync, appendFileSync, existsSync, mkdirSync, renameSync } from 'node:fs'
import { homedir } from 'node:os'
import { dirname, join } from 'node:path'
import Schema from '@deepseek-ai/schemastery'
import { defineTool } from '@deepseek-ai/dsh-tools'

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

export const name = 'qq-memory'
export const inject = ['tools']

export const Config = Schema.object({
  path: Schema.string()
    .default(`${process.env.DSH_HOME || join(homedir(), '.dsh')}/.agent-presets/dafeiyu/memories.jsonl`)
    .description('记忆文件路径（jsonl；同目录存在 memory_store.json 时自动协同读写）'),
  groupsPath: Schema.string().default('').description('群会话映射文件，默认 DSH_HOME 下的 qq-bridge-groups.json'),
  maxRecall: Schema.number().default(20).description('单次回忆最多返回多少条'),
  protectedUids: Schema.array(Schema.string()).default([])
    .description('核心保护 QQ 号列表：禁止通过 memory_remember 覆写或清空其 global.relation'),
  ignoredWho: Schema.array(Schema.string()).default([])
    .description('忽略写入/回忆的键名列表（例如群号或运维占位名）'),
})

const TYPES = ['trait', 'episode', 'relation', 'alias', 'fact']

export function isOpsJunkMemory(row, ignoredSet = new Set()) {
  if (!row || typeof row !== 'object') return true
  const who = String(row.who ?? '').trim()
  const text = String(row.text ?? '').trim()
  if (!who || !text || who === 'unknown') return true
  if (text.startsWith('（提炼失败') || /\bSKIP\b/i.test(text)) return true
  if (ignoredSet.has(who)) return true
  if (/专用会话|专门对接这个群|专门留了?一条?会话|这条会话专门给/.test(text)) return true
  return false
}

function loadAll(file) {
  if (!existsSync(file)) return []
  const out = []
  for (const line of readFileSync(file, 'utf8').split('\n')) {
    const s = line.trim()
    if (!s) continue
    try { out.push(JSON.parse(s)) } catch { /* 跳过坏行 */ }
  }
  return out
}

function saveAll(file, rows) {
  mkdirSync(dirname(file), { recursive: true })
  const tmp = `${file}.tmp`
  writeFileSync(tmp, rows.map(r => JSON.stringify(r)).join('\n') + '\n', 'utf8')
  renameSync(tmp, file)
}

function storePathFor(jsonlPath) {
  return join(dirname(jsonlPath), 'memory_store.json')
}

function loadStoreIfExists(storePath) {
  if (!existsSync(storePath)) return null
  try {
    const parsed = JSON.parse(readFileSync(storePath, 'utf8'))
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return null
    return {
      version: Number(parsed.version ?? 2) || 2,
      updatedAt: parsed.updatedAt || new Date().toISOString(),
      groups: parsed.groups && typeof parsed.groups === 'object' && !Array.isArray(parsed.groups) ? parsed.groups : {},
      people: parsed.people && typeof parsed.people === 'object' && !Array.isArray(parsed.people) ? parsed.people : {},
    }
  } catch {
    return null
  }
}

function saveStoreAtomic(storePath, store) {
  mkdirSync(dirname(storePath), { recursive: true })
  store.updatedAt = new Date().toISOString()
  const tmp = `${storePath}.tmp`
  writeFileSync(tmp, `${JSON.stringify(store, null, 2)}\n`, 'utf8')
  renameSync(tmp, storePath)
}

function resolveStoreUid(store, who) {
  if (!store?.people) return who
  if (store.people[who] && typeof store.people[who] === 'object') return who
  const wLower = who.toLowerCase()
  for (const [uid, p] of Object.entries(store.people)) {
    if (!p || typeof p !== 'object') continue
    if (String(p.uid ?? '').trim() === who) return uid
    if (String(p.primaryName ?? '').trim().toLowerCase() === wLower) return uid
    if (Array.isArray(p.aliases) && p.aliases.some(a => String(a ?? '').trim().toLowerCase() === wLower)) {
      return uid
    }
  }
  return who
}

function bigrams(s) {
  const g = new Set()
  const t = String(s).replace(/\s+/g, '')
  for (let i = 0; i < t.length - 1; i++) g.add(t.slice(i, i + 2))
  return g
}

/** 整体相似度：字二元组 Jaccard（交集 / 并集）。 */
export function similar(a, b) {
  const A = bigrams(a), B = bigrams(b)
  if (!A.size || !B.size) return 0
  let hit = 0
  for (const x of A) if (B.has(x)) hit++
  return hit / (A.size + B.size - hit)
}

/** 重合率：交集 / 较短那一串，判断短句是否被补了细节的长句整条包住。 */
export function containment(a, b) {
  const A = bigrams(a), B = bigrams(b)
  if (!A.size || !B.size) return 0
  let hit = 0
  for (const x of A) if (B.has(x)) hit++
  return hit / Math.min(A.size, B.size)
}

const globalTypes = new Set(['relation', 'trait', 'alias'])
const canonicalSession = id => String(id ?? '').trim().replace(/^session-/, '')

function memoryScope(exec, config) {
  const sid = canonicalSession(exec?.agent?.sessionId ?? exec?.agent?.id)
  if (!sid) return { scope: 'private' }
  const path = config.groupsPath || join(process.env.DSH_HOME || join(homedir(), '.dsh'), 'qq-bridge-groups.json')
  let mapping
  try {
    mapping = JSON.parse(readFileSync(path, 'utf8'))
  } catch (error) {
    if (error.code === 'ENOENT') return { scope: 'private' }
    throw new Error('群会话映射不可读')
  }
  if (!mapping || typeof mapping !== 'object' || Array.isArray(mapping)) throw new Error('群会话映射格式错误')
  const matches = Object.entries(mapping).filter(([, value]) => typeof value === 'string' && canonicalSession(value) === sid)
  if (matches.length > 1) throw new Error('群会话映射重复')
  return matches.length ? { groupId: matches[0][0], scope: 'group' } : { scope: 'private' }
}

function visible(row, context) {
  if (globalTypes.has(row.type)) return true
  if (row.type !== 'episode' && row.type !== 'fact') return false
  return context.groupId
    ? row.scope !== 'private' && String(row.groupId ?? '') === context.groupId
    : row.scope === 'private' && !row.groupId
}

export function apply(ctx, config) {
  const protectedSet = new Set([...(config.protectedUids ?? []), ...(process.env.QQ_FAMILY_UIDS || '').split(',')].map(x => String(x).trim()).filter(Boolean))
  const ignoredSet = new Set((config.ignoredWho ?? []).map(x => String(x).trim()).filter(Boolean))

  ctx.tools.register(defineTool({
    name: 'memory_remember',
    description: '记下关于某个群友的一件事。只记值得长期记住的：他的脾气、最近在忙什么、跟群里谁有关系、大家怎么叫他。别记流水账、别记一次性的闲聊内容。同一个人同一类里已经有很接近的条目时会更新它，不会堆重复。',
    parameters: {
      who: { type: 'string', required: true, description: '那个人的 QQ 号；不知道就填他的群昵称。' },
      name: { type: 'string', description: '他现在用的昵称。' },
      type: { type: 'string', required: true, enum: TYPES, description: 'trait 脾气｜episode 最近的事｜relation 关系｜alias 外号｜fact 其他事实' },
      text: { type: 'string', required: true, description: '一句话说完，第三人称。写「最近在找工作」而不是「你说你在找工作」。' },
    },
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          stored: { type: 'string', required: true, enum: ['added', 'updated', 'skipped'] },
          total: { type: 'integer', required: true },
        },
      },
      render: (_a, v) => [{
        type: 'text',
        text: v.stored === 'added'
          ? `记下了（这个人现在有 ${v.total} 条）。`
          : v.stored === 'updated'
            ? `更新了原来那条（这个人现在有 ${v.total} 条）。`
            : '这条跟已记的差不多，就不重复记了。',
      }],
    },
    async execute(args, exec) {
      const context = memoryScope(exec, config)
      const file = config.path
      const who = String(args.who ?? '').trim()
      const text = String(args.text ?? '').trim()
      const type = TYPES.includes(args.type) ? args.type : 'fact'
      const nameArg = args.name ? String(args.name).trim() : ''
      if (isOpsJunkMemory({ who, type, text }, ignoredSet)) {
        return { stored: 'skipped', total: 0 }
      }

      return withStoreLock(file, () => {
        const storePath = storePathFor(file)
        const store = loadStoreIfExists(storePath)
        const targetUid = resolveStoreUid(store, who)
        const storePerson = store?.people?.[targetUid] && typeof store.people[targetUid] === 'object'
          ? store.people[targetUid]
          : null
        const isLocked = protectedSet.has(who) || protectedSet.has(targetUid) || storePerson?.locked === true

        const rows = loadAll(file)
        const same = rows.filter(r => r.who === who && r.type === type && visible(r, context))

        // 受保护人物禁止覆写或清空 global.relation
        if (isLocked && type === 'relation') {
          return { stored: 'skipped', total: same.length }
        }

        let storeChanged = false
        if (store && globalTypes.has(type)) {
          let entry = storePerson
          if (!entry && !isLocked) {
            entry = {
              uid: targetUid,
              primaryName: nameArg || targetUid,
              aliases: [],
              locked: false,
              global: {},
              byGroup: {},
              updatedAt: Date.now(),
            }
            store.people[targetUid] = entry
            storeChanged = true
          }
          if (entry) {
            if (!entry.global || typeof entry.global !== 'object') entry.global = {}
            if (!Array.isArray(entry.aliases)) entry.aliases = []
            if (type === 'alias') {
              if (!entry.aliases.includes(text)) {
                entry.aliases.push(text)
                storeChanged = true
              }
            } else if (type === 'trait') {
              const cur = String(entry.global.trait ?? '').trim()
              if (!cur) {
                entry.global.trait = text
                storeChanged = true
              } else if (!cur.includes(text)) {
                entry.global.trait = isLocked ? `${cur}；${text}` : text
                storeChanged = true
              }
            } else if (type === 'relation' && !isLocked) {
              if (String(entry.global.relation ?? '').trim() !== text) {
                entry.global.relation = text
                storeChanged = true
              }
            }
            if (storeChanged) {
              entry.updatedAt = Date.now()
              saveStoreAtomic(storePath, store)
            }
          }
        }

        const now = Date.now()
        const dup = same.find(r => similar(r.text, text) > 0.75 || containment(r.text, text) > 0.95)
        if (dup) {
          const oldText = String(dup.text ?? '')
          if (similar(oldText, text) > 0.95) {
            return { stored: storeChanged ? 'updated' : 'skipped', total: same.length }
          }
          const newerCovers = containment(oldText, text) > 0.95 && text.length > oldText.length
          const olderCovers = containment(text, oldText) > 0.95
          if (!newerCovers && olderCovers) {
            return { stored: storeChanged ? 'updated' : 'skipped', total: same.length }
          }
          dup.text = text
          dup.at = now
          if (nameArg) dup.name = nameArg
          saveAll(file, rows)
          return { stored: 'updated', total: same.length }
        }

        const row = { who, type, text, at: now, ...(globalTypes.has(type) ? {} : context) }
        if (nameArg) row.name = nameArg
        mkdirSync(dirname(file), { recursive: true })
        appendFileSync(file, JSON.stringify(row) + '\n', 'utf8')
        return { stored: 'added', total: same.length + 1 }
      })
    },
  }))

  ctx.tools.register(defineTool({
    name: 'memory_recall',
    description: '翻自己记的东西。聊到某个群友之前先查一下，免得问重复的问题或者说错话。可以按人查，也可以按关键词查。',
    parameters: {
      who: { type: 'string', description: '只看这个人的（QQ 号或昵称）。' },
      query: { type: 'string', description: '关键词，匹配记忆内容。' },
    },
    output: {
      schema: {
        type: 'object',
        additionalProperties: false,
        properties: {
          text: { type: 'string', required: true },
          count: { type: 'integer', required: true },
        },
      },
      render: (_a, v) => [{ type: 'text', text: v.text }],
    },
    async execute(args, exec) {
      const context = memoryScope(exec, config)
      const store = loadStoreIfExists(storePathFor(config.path))
      if (store?.people && typeof store.people === 'object') {
        const storeItems = []
        for (const [key, p] of Object.entries(store.people)) {
          if (!p || typeof p !== 'object') continue
          const uid = String(p.uid || key)
          const displayName = String(p.primaryName || uid).trim()
          const aliases = Array.isArray(p.aliases) ? p.aliases.map(a => String(a ?? '').trim()).filter(Boolean) : []
          // 严格跨群隔离：仅读取 global.relation、global.trait 与 aliases，绝不读取或透出 byGroup
          const rel = String(p.global?.relation ?? '').trim()
          const trait = String(p.global?.trait ?? '').trim()
          if (rel) storeItems.push({ who: uid, name: displayName, aliases, type: 'relation', text: rel })
          if (trait) storeItems.push({ who: uid, name: displayName, aliases, type: 'trait', text: trait })
          if (aliases.length) storeItems.push({ who: uid, name: displayName, aliases, type: 'alias', text: aliases.join('、') })
        }

        let storeHit = storeItems.filter(r => !isOpsJunkMemory(r, ignoredSet))
        if (args.who) {
          const w = String(args.who).trim().toLowerCase()
          storeHit = storeHit.filter(r =>
            r.who.toLowerCase().includes(w) ||
            r.name.toLowerCase().includes(w) ||
            r.aliases.some(a => a.toLowerCase().includes(w))
          )
        }
        if (args.query) {
          const q = String(args.query).trim().toLowerCase()
          storeHit = storeHit.filter(r =>
            r.text.toLowerCase().includes(q) ||
            r.name.toLowerCase().includes(q) ||
            r.aliases.some(a => a.toLowerCase().includes(q))
          )
        }
        storeHit = storeHit.slice(0, config.maxRecall)
        if (storeHit.length > 0) {
          const text = storeHit.map(r => `- ${r.name}｜${r.type}｜${r.text}`).join('\n')
          return { text, count: storeHit.length }
        }
      }

      const rows = loadAll(config.path).filter((r) => visible(r, context) && !isOpsJunkMemory(r, ignoredSet))
      let hit = rows
      if (args.who) {
        const w = String(args.who).trim().toLowerCase()
        hit = hit.filter(r => String(r.who).toLowerCase().includes(w) || String(r.name || '').toLowerCase().includes(w))
      }
      if (args.query) {
        const q = String(args.query).trim().toLowerCase()
        hit = hit.filter(r => String(r.text).toLowerCase().includes(q))
      }
      hit = hit.sort((a, b) => b.at - a.at).slice(0, config.maxRecall)
      if (!hit.length) return { text: '这个还没记过什么。', count: 0 }
      const text = hit.map(r => {
        const when = new Date(r.at).toLocaleDateString('zh-CN')
        return `- ${r.name || r.who}｜${r.type}｜${r.text}（${when}）`
      }).join('\n')
      return { text, count: hit.length }
    },
  }))
}
