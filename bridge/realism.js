// realism.js — MaiBot-style Chinese typo-correction & proactive poke helpers.

export const DEFAULT_TYPO_ENABLED = true
export const DEFAULT_TYPO_PROBABILITY = 0.08
export const DEFAULT_TYPO_RECALL_RATIO = 0.55
export const DEFAULT_TYPO_MIN_HOLD_MS = 1200
export const DEFAULT_TYPO_MAX_HOLD_MS = 2200
export const DEFAULT_TYPO_COOLDOWN_SECONDS = 90
export const DEFAULT_TYPO_MIN_CHARS = 6
export const DEFAULT_TYPO_MAX_CHARS = 28

// Curated high-frequency Chinese pinyin homophone / near-homophone slip table.
const HOMOPHONE_MAP = {
  的: ['得', '地'], 得: ['的', '地'], 地: ['的', '得'],
  在: ['再', '载'], 再: ['在'],
  吗: ['嘛', '妈'], 嘛: ['吗'],
  那: ['哪', '拿'], 哪: ['那'],
  他: ['她', '它'], 她: ['他', '它'], 它: ['他', '她'],
  像: ['象', '向'], 向: ['像', '象'],
  做: ['作', '坐'], 作: ['做', '坐'], 坐: ['做', '作'],
  知: ['之', '只'], 道: ['到', '倒'], 到: ['道', '倒'],
  觉: ['绝', '决'], 决: ['觉', '绝'],
  真: ['针', '珍'], 很: ['狠', '恨'], 太: ['台', '态'],
  喜: ['希', '洗'], 欢: ['换', '还'],
  睡: ['水', '税'], 醒: ['星', '行'], 困: ['昆'],
  吃: ['迟', '池'], 饭: ['反', '范'], 喝: ['和', '合'],
  猫: ['毛', '帽'], 喵: ['秒', '妙'], 爪: ['抓', '找'],
  哥: ['个', '歌'], 姐: ['借', '结'], 妹: ['没', '美'],
  好: ['号', '耗'], 坏: ['怀', '还'], 乖: ['怪', '拐'],
  看: ['砍', '刊'], 说: ['硕', '勺'], 听: ['停', '厅'], 写: ['谢', '鞋'],
  想: ['响', '香'], 念: ['年', '粘'], 记: ['计', '既'], 忘: ['望', '旺'],
  去: ['取', '趣'], 来: ['赖', '莱'], 走: ['奏'], 跑: ['泡', '炮'],
  买: ['卖', '迈'], 卖: ['买', '迈'], 换: ['欢', '还'],
  画: ['话', '花'], 话: ['画', '化'], 图: ['涂', '土'], 字: ['自', '紫'],
  打: ['大', '达'], 发: ['法', '罚'], 戳: ['错', '搓'], 错: ['戳', '措'],
  摸: ['魔', '墨'], 抱: ['报', '爆'], 贴: ['铁', '帖'], 逗: ['豆', '斗'],
  就: ['旧', '救'], 都: ['豆', '斗'], 没: ['美', '每'], 有: ['又', '右'],
  又: ['有', '右'], 是: ['事', '时', '试'], 事: ['是', '时', '试'], 时: ['是', '事', '实'],
  不: ['步', '部'], 人: ['认', '任'], 认: ['人', '任'],
  我: ['握', '窝'], 你: ['泥', '拟'], 这: ['着', '浙'], 个: ['哥', '各'],
  一: ['以', '已', '意'], 以: ['已', '一'], 已: ['以', '一'], 意: ['一', '以'],
  会: ['回', '灰'], 回: ['会', '灰'], 能: ['嫩'], 要: ['药', '摇'],
  可: ['刻', '客'], 也: ['夜', '业'], 还: ['海', '孩'], 才: ['菜', '才'],
  先: ['线', '现'], 现: ['先', '线'], 刚: ['钢', '港'], 慢: ['满', '漫'],
  快: ['块', '筷'], 高: ['搞', '告'], 多: ['躲', '朵'], 少: ['烧', '勺'],
  小: ['笑', '校'], 笑: ['小', '消'], 哭: ['苦', '库'], 气: ['起', '器'],
  起: ['气', '器'], 累: ['泪', '类'], 饿: ['鹅', '恶'], 冷: ['愣'], 热: ['惹'],
  甜: ['天', '田'], 辣: ['啦', '拉'], 香: ['想', '箱'], 笨: ['本', '奔'],
  本: ['笨', '奔'], 蠢: ['春'], 萌: ['梦', '猛'], 懒: ['蓝', '兰'],
  损: ['孙'], 怼: ['对', '堆'], 对: ['队', '堆'], 瓜: ['挂', '刮'],
  剧: ['句', '巨'], 句: ['剧', '据'], 群: ['裙'], 友: ['有', '又'],
  主: ['住', '猪'], 住: ['主', '注'], 完: ['玩', '晚'], 玩: ['完', '晚'],
  晚: ['玩', '完'], 早: ['找', '造'], 找: ['早', '照'], 别: ['憋'],
  给: ['各'], 把: ['吧', '爸'], 吧: ['把', '爸'], 啦: ['拉', '辣'],
  呢: ['那'], 呀: ['压', '牙'], 哦: ['鹅'], 哈: ['啊'],
  什: ['神', '深'], 么: ['莫', '摸'], 怎: ['针'], 样: ['养', '洋'],
  实: ['时', '事'], 确: ['却', '缺'], 感: ['敢', '干'], 情: ['清', '轻'],
  心: ['新', '信'], 新: ['心', '信'], 脑: ['闹', '恼'], 手: ['首', '守'],
  眼: ['演', '言'], 嘴: ['最', '醉'], 脸: ['连', '练'], 头: ['投', '偷'],
  声: ['生', '升'], 音: ['因', '阴'], 歌: ['哥', '格'], 词: ['次', '瓷'],
  茶: ['查', '差'], 酒: ['久', '九'], 肉: ['揉'], 鱼: ['雨', '语'],
  糖: ['躺', '汤'], 饼: ['病', '冰'], 冰: ['饼', '兵'], 奶: ['乃', '耐'],
  家: ['加', '假'], 门: ['们', '闷'], 窗: ['床', '闯'], 床: ['窗', '闯'],
  桌: ['捉', '着'], 椅: ['以', '已'], 屏: ['平', '瓶'], 机: ['鸡', '级'],
  电: ['点', '店'], 点: ['电', '店'], 线: ['先', '现'], 网: ['往', '忘'],
  风: ['疯', '封'], 雨: ['鱼', '语'], 雪: ['血', '学'], 阳: ['羊', '洋'],
  光: ['广', '逛'], 星: ['醒', '行'], 月: ['越', '约'], 夜: ['也', '业'],
  天: ['甜', '田'], 年: ['念', '粘'], 周: ['洲', '粥'], 班: ['板', '办'],
  忙: ['盲', '茫'], 闲: ['先', '线'], 聊: ['了', '料'], 扯: ['车', '撤'],
  撤: ['车', '扯'], 退: ['推', '腿'], 进: ['近', '今'], 出: ['初', '除'],
  开: ['凯'], 关: ['观', '官'], 停: ['听', '厅'], 等: ['灯', '登'],
  帮: ['棒', '绑'], 问: ['文', '稳'], 答: ['打', '大'], 猜: ['菜', '才'],
  信: ['心', '新'], 怕: ['爬', '拍'], 敢: ['感', '干'], 愿: ['院', '远'],
  怪: ['乖', '拐'], 惨: ['餐', '残'], 亏: ['愧', '盔'], 赚: ['转', '砖'],
  稳: ['问', '文'], 假: ['家', '加'], 乱: ['卵'], 烦: ['反', '饭'],
  急: ['及', '级'], 慌: ['黄', '皇'], 晕: ['云', '运'], 傻: ['啥', '杀'],
  呆: ['带', '代'], 酷: ['库', '苦'], 帅: ['甩', '摔'],
}

const CJK_RE = /^[\u4e00-\u9fff]$/

function protectedIndices(cp) {
  const blocked = new Set()
  const s = cp.join('')
  const markSpan = (startCharIdx, endCharIdx) => {
    for (let i = startCharIdx; i < endCharIdx; i += 1) blocked.add(i)
  }
  const u16ToCp = []
  let cpIdx = 0
  for (const ch of cp) {
    for (let k = 0; k < ch.length; k += 1) u16ToCp.push(cpIdx)
    cpIdx += 1
  }
  u16ToCp.push(cpIdx)

  const patterns = [
    /\[[^\]\r\n]{1,24}\]/g,
    /https?:\/\/\S+/gi,
    /@\d+/g,
    /`[^`\r\n]+`/g,
  ]
  for (const re of patterns) {
    for (const m of s.matchAll(re)) {
      const a = u16ToCp[m.index] ?? 0
      const b = u16ToCp[m.index + m[0].length] ?? cp.length
      markSpan(a, b)
    }
  }
  return blocked
}

function extractWordSlice(cp, blocked, idx) {
  if (idx + 1 < cp.length && !blocked.has(idx + 1) && CJK_RE.test(cp[idx + 1])) {
    return cp[idx] + cp[idx + 1]
  }
  if (idx - 1 >= 0 && !blocked.has(idx - 1) && CJK_RE.test(cp[idx - 1])) {
    return cp[idx - 1] + cp[idx]
  }
  return cp[idx]
}

export function generateChineseTypo(text, options = {}, random = Math.random) {
  const s = String(text ?? '')
  const minChars = options.minChars ?? DEFAULT_TYPO_MIN_CHARS
  const maxChars = options.maxChars ?? DEFAULT_TYPO_MAX_CHARS
  if (!s || /[\r\n]|```|~~~/.test(s)) return null
  if (/https?:\/\/|\[CQ:|\[图片|\[表情包/.test(s)) return null

  const cp = Array.from(s)
  if (cp.length < minChars || cp.length > maxChars) return null

  const blocked = protectedIndices(cp)
  const homophoneCands = []
  const swapCands = []
  const cjkCands = []

  for (let i = 1; i < cp.length - 1; i += 1) {
    if (blocked.has(i)) continue
    const ch = cp[i]
    if (!CJK_RE.test(ch)) continue
    cjkCands.push(i)
    if (HOMOPHONE_MAP[ch]) homophoneCands.push(i)
    if (
      i + 1 < cp.length - 1 &&
      !blocked.has(i + 1) &&
      CJK_RE.test(cp[i + 1]) &&
      cp[i + 1] !== ch
    ) {
      swapCands.push(i)
    }
  }

  if (cjkCands.length === 0) return null

  const roll = random()
  if (homophoneCands.length > 0 && roll < 0.55) {
    const idx = homophoneCands[Math.floor(random() * homophoneCands.length)]
    const orig = cp[idx]
    const choices = HOMOPHONE_MAP[orig].filter((c) => c !== orig)
    const wrong = choices[Math.floor(random() * choices.length)]
    const mutated = [...cp]
    mutated[idx] = wrong
    const rightWord = extractWordSlice(cp, blocked, idx)
    const wrongWord = extractWordSlice(mutated, blocked, idx)
    return {
      kind: 'homophone',
      typoText: mutated.join(''),
      originalText: s,
      originalChar: orig,
      wrongChar: wrong,
      rightWord,
      wrongWord,
      index: idx,
    }
  }

  if (swapCands.length > 0 && roll < 0.75) {
    const idx = swapCands[Math.floor(random() * swapCands.length)]
    const mutated = [...cp]
    const tmp = mutated[idx]
    mutated[idx] = mutated[idx + 1]
    mutated[idx + 1] = tmp
    return {
      kind: 'swap',
      typoText: mutated.join(''),
      originalText: s,
      originalChar: cp[idx] + cp[idx + 1],
      wrongChar: mutated[idx] + mutated[idx + 1],
      rightWord: cp[idx] + cp[idx + 1],
      wrongWord: mutated[idx] + mutated[idx + 1],
      index: idx,
    }
  }

  if (roll < 0.90 || cp.length < 8) {
    const idx = cjkCands[Math.floor(random() * cjkCands.length)]
    const mutated = [...cp.slice(0, idx + 1), cp[idx], ...cp.slice(idx + 1)]
    const rightWord = extractWordSlice(cp, blocked, idx)
    return {
      kind: 'repeat',
      typoText: mutated.join(''),
      originalText: s,
      originalChar: cp[idx],
      wrongChar: cp[idx] + cp[idx],
      rightWord,
      wrongWord: cp[idx] + cp[idx],
      index: idx,
    }
  }

  const idx = cjkCands[Math.floor(random() * cjkCands.length)]
  const rightWord = extractWordSlice(cp, blocked, idx)
  const mutated = [...cp.slice(0, idx), ...cp.slice(idx + 1)]
  return {
    kind: 'drop',
    typoText: mutated.join(''),
    originalText: s,
    originalChar: cp[idx],
    wrongChar: '',
    rightWord,
    wrongWord: '',
    index: idx,
  }
}

export function buildTypoCorrection(typoResult, random = Math.random) {
  if (!typoResult) return ''
  const { kind, originalChar, rightWord } = typoResult
  const charText = String(originalChar ?? '').trim()
  const wordText = String(rightWord ?? '').trim()
  if (!charText && !wordText) return ''

  if (kind === 'homophone') {
    if (charText && wordText && wordText !== charText) {
      return random() < 0.7 ? charText : wordText
    }
    return charText || wordText
  }
  if (kind === 'swap') {
    return wordText || charText
  }
  if (kind === 'repeat') {
    if (charText && wordText && wordText !== charText) {
      return random() < 0.5 ? charText : wordText
    }
    return wordText || charText
  }
  if (charText && wordText && wordText !== charText) {
    return random() < 0.75 ? wordText : charText
  }
  return wordText || charText
}

export function chooseTypoMode(recallRatio = DEFAULT_TYPO_RECALL_RATIO, random = Math.random) {
  const ratio = Math.max(0, Math.min(1, Number(recallRatio ?? DEFAULT_TYPO_RECALL_RATIO)))
  return random() < ratio ? 'recall' : 'followup'
}

export function randomBetween(minMs, maxMs, random = Math.random) {
  const lo = Math.max(0, Number(minMs ?? 0))
  const hi = Math.max(lo, Number(maxMs ?? lo))
  return Math.round(lo + random() * (hi - lo))
}

// ── Poke command & target resolution helpers ────────────────────────────────

const POKE_CMD_RE = /^[/／](?:戳一戳|戳|poke)\s*([\s\S]*)$/i

function stripLeadingPrefix(rawText) {
  return String(rawText ?? '')
    .replace(/^(?:\s*(?:\[引用[^\]]*\]|@你)\s*)+/u, '')
    .trim()
}

export function matchPokeCommand(text) {
  const clean = stripLeadingPrefix(text)
  if (!clean) return { hit: false }
  const m = POKE_CMD_RE.exec(clean)
  if (!m) return { hit: false }
  return { hit: true, argText: (m[1] ?? '').trim() }
}

export function parsePokeCommandArgs(argText, atQqs = [], selfId = '') {
  const selfStr = String(selfId ?? '').trim()
  const raw = String(argText ?? '').replace(/@(\d+)\b/g, (token, uid) => uid === selfStr ? '' : token).trim()
  const atList = (Array.isArray(atQqs) ? atQqs : [])
    .map((q) => String(q ?? '').trim())
    .filter((q) => /^\d{5,15}$/.test(q) && q !== selfStr)

  let times = 1
  let rest = raw
  const tailNum = /(?:^|\s)[×xX*]?([1-3])$/.exec(rest)
  if (tailNum) {
    times = Math.max(1, Math.min(3, Number(tailNum[1])))
    rest = rest.slice(0, tailNum.index).trim()
  }

  let targetQuery = ''
  const qqMatch = /^(?:@)?(\d{5,15})\b/.exec(rest)
  if (qqMatch) {
    targetQuery = qqMatch[1]
  } else if (atList.length > 0) {
    targetQuery = atList[0]
  } else {
    targetQuery = rest.replace(/^@+/, '').trim()
  }
  return { targetQuery, times }
}

/**
 * Resolve a target string (QQ number, configured owner alias, or nickname) against known group members.
 */
export function resolvePokeTarget({
  target,
  fallbackUserId = '',
  selfId = '',
  whitelist = [],
  ownerAliases = [],
  members = [],
}) {
  const selfStr = String(selfId ?? '').trim()
  const raw = String(target ?? '').replace(/^@+/, '').trim()

  if (!raw) {
    const fb = String(fallbackUserId ?? '').trim()
    if (fb && fb !== selfStr) return { ok: true, userId: fb, label: fb, via: 'fallback' }
    return { ok: false, error: '没有指定要戳谁，而且当前会话也没有默认对象。' }
  }

  if (/^\d{5,15}$/.test(raw)) {
    if (raw === selfStr) return { ok: false, error: '不能戳自己。' }
    const hit = members.find((m) => String(m.userId) === raw)
    return { ok: true, userId: raw, label: hit?.card || hit?.nickname || raw, via: 'qq' }
  }

  const aliasSet = new Set(
    (Array.isArray(ownerAliases) ? ownerAliases : [])
      .map((a) => String(a ?? '').trim().toLowerCase())
      .filter(Boolean),
  )
  if (aliasSet.size > 0 && aliasSet.has(raw.toLowerCase()) && Array.isArray(whitelist) && whitelist.length > 0) {
    const adminId = String(whitelist[0]).trim()
    if (adminId && adminId !== selfStr) {
      return { ok: true, userId: adminId, label: raw, via: 'alias' }
    }
  }

  const q = raw.toLowerCase()
  const list = Array.isArray(members) ? members.filter((m) => String(m.userId ?? '') !== selfStr) : []

  let match = list.find((m) => {
    const c = String(m.card ?? '').trim().toLowerCase()
    const n = String(m.nickname ?? '').trim().toLowerCase()
    return (c && c === q) || (n && n === q)
  })
  if (!match) {
    match = list.find((m) => {
      const c = String(m.card ?? '').trim().toLowerCase()
      const n = String(m.nickname ?? '').trim().toLowerCase()
      return (c && c.includes(q)) || (n && n.includes(q))
    })
  }
  if (match) {
    return {
      ok: true,
      userId: String(match.userId),
      label: match.card || match.nickname || String(match.userId),
      via: 'member',
    }
  }
  return { ok: false, error: `在当前群成员里没找到「${raw}」，可以直接传对方的 QQ 号。` }
}
