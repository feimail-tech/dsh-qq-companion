import test from 'node:test'
import assert from 'node:assert/strict'
import { existsSync, mkdirSync, mkdtempSync, writeFileSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import {
  createBotGuard,
  matchBotGuardCommand,
  parseTargetFromCommand,
  sanitizeOutboundLeaks,
} from '../bridge/botguard.js'
import {
  buildTypoCorrection,
  generateChineseTypo,
  matchPokeCommand,
  parsePokeCommandArgs,
  resolvePokeTarget,
} from '../bridge/realism.js'
import {
  buildVoiceInstructions,
  cleanSpeechText,
  isEligibleForAutoVoice,
  synthesizeBreezeVoice,
} from '../bridge/voice.js'
import { computeFamiliarityTier, createMemoryV2 } from '../bridge/memory-v2.js'
import {
  emptyStore,
  findSticker,
  listStickers,
  removeSticker,
  upsertSticker,
} from '../bridge/stickers.js'

test('botguard: sanitizeOutboundLeaks strips model tool markup but keeps prose', () => {
  const dirty = [
    '你好呀',
    '<tool_call:abcd1234>{"name":"qq_bridge_send"}</tool_call:abcd1234>',
    '<｜DSML｜function_calls>secret</｜DSML｜function_calls>',
    '<invoke name="ask_owner"><parameter>x</parameter></invoke>',
    '[图片#a1b2c3] [QQ_SILENT] qq_bridge_send("test")',
    '晚上吃啥？',
  ].join(' ')
  const clean = sanitizeOutboundLeaks(dirty)
  assert.equal(clean, '你好呀 晚上吃啥？')
})

test('botguard: manual blacklist rate limit, final hint, mute, and auto ping-pong detection', () => {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-qq-bg-'))
  try {
    const guard = createBotGuard({ statePath: join(dir, 'bg.json'), logger: { info() {}, warn() {} } })
    const settings = { selfId: '10000', whitelist: ['10001'], botGuardMaxReplies: 3, botGuardWindowMinutes: 30 }

    const cmd = matchBotGuardCommand('/拉黑 @20002 测试Bot')
    assert.deepEqual(cmd, { hit: true, action: 'add', argText: '@20002 测试Bot' })
    assert.deepEqual(parseTargetFromCommand(cmd.argText, ['20002'], '10000'), { userId: '20002', note: '测试Bot' })

    assert.equal(guard.addManual('20002', { note: '测试Bot' }).ok, true)
    const t0 = 1_700_000_000_000
    assert.equal(guard.getStatus('20002', '90001', settings, t0).isMuted, false)
    guard.recordReplyToPeer({ userId: '20002', groupId: '90001', settings, now: t0 })
    guard.recordReplyToPeer({ userId: '20002', groupId: '90001', settings, now: t0 + 10_000 })
    const st2 = guard.getStatus('20002', '90001', settings, t0 + 20_000)
    assert.equal(st2.isFinalReply, true)
    assert.equal(st2.isMuted, false)
    guard.recordReplyToPeer({ userId: '20002', groupId: '90001', settings, now: t0 + 20_000 })
    assert.equal(guard.getStatus('20002', '90001', settings, t0 + 30_000).isMuted, true)

    // Auto ping-pong detection with bot-like nickname triggers at 3 turns
    let detected = false
    for (let i = 0; i < 3; i++) {
      const base = t0 + i * 20_000
      guard.recordReplyToPeer({ userId: '30003', groupId: '90001', settings, now: base })
      const obs = guard.observeInbound({ userId: '30003', groupId: '90001', nickname: '小助手 Bot', settings, now: base + 5_000 })
      if (obs.detected) detected = true
    }
    assert.equal(detected, true)
    assert.equal(guard.getStatus('30003', '90001', settings, t0 + 70_000).source, 'suspected')

    // Normal nickname does not trigger at 3 turns (requires 5 turns)
    let normalDetectedAt3 = false
    for (let i = 0; i < 3; i++) {
      const base = t0 + i * 20_000
      guard.recordReplyToPeer({ userId: '30004', groupId: '90001', settings, now: base })
      const obs = guard.observeInbound({ userId: '30004', groupId: '90001', nickname: '普通群友', settings, now: base + 5_000 })
      if (obs.detected) normalDetectedAt3 = true
    }
    assert.equal(normalDetectedAt3, false)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('realism: typo generation, clean correction without asterisks, and poke target resolution', () => {
  const typo = generateChineseTypo('今天天气真的很好呀', {}, () => 0.1)
  assert.ok(typo && typo.typoText !== '今天天气真的很好呀')
  const corr = buildTypoCorrection(typo, () => 0.2)
  assert.ok(corr.length > 0 && !corr.includes('*'))

  // Protected spans (URLs / multiline) are rejected
  assert.equal(generateChineseTypo('看这个 https://example.com 挺有意思'), null)

  const cmd = matchPokeCommand('/戳 老板 2')
  assert.deepEqual(cmd, { hit: true, argText: '老板 2' })
  assert.deepEqual(parsePokeCommandArgs(cmd.argText, [], '10000'), { targetQuery: '老板', times: 2 })

  const resolved = resolvePokeTarget({
    target: '老板',
    selfId: '10000',
    whitelist: ['10001'],
    ownerAliases: ['老板', '管理员'],
    members: [{ userId: '20002', nickname: '小明', card: '小明同学' }],
  })
  assert.deepEqual(resolved, { ok: true, userId: '10001', label: '老板', via: 'alias' })
  assert.equal(resolvePokeTarget({ target: '10000', selfId: '10000' }).ok, false)
})

test('voice: text cleaning, auto-voice eligibility gate, and missing-config fail-safe', async () => {
  assert.equal(cleanSpeechText('[QQ]早上好[笑]！查看 https://example.com `code`[/QQ]'), '早上好！查看 code')
  assert.equal(isEligibleForAutoVoice('今天晚饭准备吃什么呀？'), true)
  assert.equal(isEligibleForAutoVoice('点这个链接 https://example.com 看看'), false)
  assert.equal(isEligibleForAutoVoice('好'), false)
  assert.ok(buildVoiceInstructions('清晰自然', '开心').includes('开心'))

  const res = await synthesizeBreezeVoice({ apiKey: '', voiceId: '', text: '你好' })
  assert.equal(res.ok, false)
  assert.equal(res.kind, 'config')
})

test('memory-v2: cross-group isolation, familiarity tiers, hot tail, and callName locking', () => {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-qq-mem-'))
  try {
    const storePath = join(dir, 'memory_store.json')
    const tailPath = join(dir, 'group_recent_tail.json')
    const journalPath = join(dir, 'chat_journal.jsonl')

    writeFileSync(
      storePath,
      JSON.stringify({
        version: 2,
        groups: {
          '50001': { groupId: '50001', name: '测试A群', vibe: '轻松摸鱼', hotTopics: ['吃火锅'], recentSummary: '讨论周末聚餐', regularUids: ['60001'] },
        },
        people: {
          '60001': {
            uid: '60001',
            primaryName: '阿明',
            aliases: ['明明'],
            locked: false,
            interactions: 35,
            global: { relation: '常驻群友', trait: '爱喝冰美式', avoid: '香菜' },
            byGroup: {
              '50001': { cardName: 'A群阿明', recent: '在A群约火锅' },
              '50002': { cardName: 'B群阿明', recent: '在B群聊游戏机密' },
            },
          },
        },
      }),
      'utf8',
    )

    const mem = createMemoryV2({
      storePath,
      tailPath,
      journalPath,
      selfId: '10000',
      botName: '大肥鱼',
      familyUids: ['99999'],
      statusCommand: '#bot',
    })

    assert.equal(computeFamiliarityTier({ uid: '99999', interactions: 0 }, new Set(['99999'])), '自家人')
    assert.equal(computeFamiliarityTier({ uid: '60001', interactions: 35 }), '熟人')

    assert.equal(mem.recordChatLine({ groupId: '50001', userId: '60001', nickname: '阿明', text: '#bot' }), false)
    assert.equal(mem.recordChatLine({ groupId: '50001', userId: '60001', nickname: '阿明', text: '今晚吃火锅不？', messageId: 'm1' }), true)

    const board = mem.buildGroupBoardBlock({ groupId: '50001', groupName: '测试A群', text: '来了来了' }, 'session-1')
    assert.ok(board.includes('【本群熟人小黑板 · 测试A群】'))
    assert.ok(board.includes('今晚吃火锅不？'))

    const impA = mem.buildPeopleMemoryBlock({ groupId: '50001', userId: '60001', nickname: '阿明', text: 'hello' })
    assert.ok(impA.includes('在A群约火锅'))
    assert.ok(!impA.includes('在B群聊游戏机密'))

    const impPrivate = mem.buildPeopleMemoryBlock({ userId: '60001', nickname: '阿明', text: 'hello' })
    assert.ok(!impPrivate.includes('在A群约火锅'))
    assert.ok(!impPrivate.includes('在B群聊游戏机密'))

    const setRes = mem.setCallName({ userId: '60001', callName: '明哥', locked: true, groupId: '50001' })
    assert.equal(setRes.ok, true)
    assert.equal(mem.listCallNames({ groupId: '50001' })[0].callName, '明哥')
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})

test('stickers: upsert, find, list, and soft-delete to trash', () => {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-qq-stk-'))
  try {
    const store = emptyStore()
    const imgDir = join(dir, 'qq-bridge-stickers')
    mkdirSync(imgDir, { recursive: true })
    const imgPath = join(imgDir, 'abcdef1234567890.png')
    const trashDir = 'qq-bridge-stickers-trash'
    writeFileSync(imgPath, Buffer.from('fake-png'))
    upsertSticker(store, {
      hash: 'abcdef1234567890',
      category: 'meme',
      mood: '开心',
      description: '开心比耶表情',
      file: 'qq-bridge-stickers/abcdef1234567890.png',
      addedAt: 1000,
    })
    assert.equal(findSticker(store, { hash: 'abcdef' }).mood, '开心')
    assert.equal(listStickers(store, { category: 'meme' }).length, 1)
    const removed = removeSticker(store, 'abcdef', { baseDir: dir, trashDir })
    assert.equal(removed.removed.hash, 'abcdef1234567890')
    assert.equal(findSticker(store, { hash: 'abcdef' }), null)
    assert.equal(existsSync(imgPath), false)
    assert.equal(existsSync(join(dir, trashDir, 'abcdef1234567890.png')), true)
  } finally {
    rmSync(dir, { recursive: true, force: true })
  }
})
