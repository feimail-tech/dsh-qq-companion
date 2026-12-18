import test from 'node:test'
import assert from 'node:assert/strict'
import { registerHooks } from 'node:module'
import { pathToFileURL, fileURLToPath } from 'node:url'
import { once } from 'node:events'
import { execFileSync, spawn, spawnSync } from 'node:child_process'
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, rmSync, readdirSync, existsSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { dirname, join } from 'node:path'
import { createBotGuard, parseTargetFromCommand } from '../bridge/botguard.js'
import { parsePokeCommandArgs } from '../bridge/realism.js'
import { createMemoryV2 } from '../bridge/memory-v2.js'

const root = fileURLToPath(new URL('../', import.meta.url))
const read = path => readFileSync(path, 'utf8')
const save = (file, value) => writeFileSync(file, JSON.stringify(value))
const env = { PATH: process.env.PATH, PYTHONDONTWRITEBYTECODE: '1', QQ_FAMILY_UIDS: 'family' }
const run = (script, ...args) => execFileSync('python3', ['-B', '-c', script, ...args], { env, cwd: root, encoding: 'utf8' })
const fixture = (name, fn) => test(name, async () => {
  const home = mkdtempSync(join(tmpdir(), 'qq-test-'))
  try {
    await fn(home)
  } finally {
    rmSync(home, { recursive: true, force: true })
  }
})

if (process.env.DSH_MODULES) {
  const parentURL = pathToFileURL(join(dirname(process.env.DSH_MODULES), 'runtime.mjs')).href
  registerHooks({ resolve(s, context, next) {
    return next(s, s.startsWith('@deepseek-ai/') ? { ...context, parentURL } : context)
  } })
}
process.env.QQ_FAMILY_UIDS = env.QQ_FAMILY_UIDS
const bridge = await import('../bridge/index.js')
const memory = await import('../memory/index.js')
const preset = read(join(root, 'presets/dafeiyu/agent.cordis.yml'))
const source = read(join(root, 'bridge/index.js'))
function setup(dir, extra = {}) {
  const tools = {}
  const path = join(dir, 'memories.jsonl')
  const groupsPath = join(dir, 'map.json')
  save(groupsPath, { A: 'session-alpha', B: 'beta' })
  memory.apply({ tools: { register: t => { tools[t.name] = t } } }, memory.Config({path, groupsPath, ...extra}))
  return {
    remember: (agent, args) => tools.memory_remember.execute(args, { agent }),
    recall: (agent, query) => tools.memory_recall.execute({ query, groupId: 'A' }, { agent }),
    path, groupsPath,
  }
}
const A = { sessionId: 'alpha', id: 'beta' }
const B = { id: 'session-beta' }

for (const type of ['episode', 'fact']) fixture(type + ' is scoped by session across reads and deduplication', async dir => {
  const { remember, recall, path, groupsPath } = setup(dir)
  const row = { who: 'person', type, text: 'violet tea party', groupId: 'B' }
  await remember(A, row)
  assert.equal(JSON.parse(read(path)).groupId, 'A')
  assert.equal((await recall(A, 'violet')).count, 1)
  assert.equal((await recall(B, 'violet')).count, 0)
  assert.equal((await recall({}, 'violet')).count, 0)
  await remember(B, row)
  assert.equal((await recall(B, 'violet')).count, 1)
  await remember({}, { ...row, text: 'private story' })
  assert.equal((await recall(A, 'private')).count, 0)
  assert.equal((await recall({}, 'private')).count, 1)
  writeFileSync(path, JSON.stringify({ who: 'person', type, text: 'legacy story' }) + '\n')
  assert.equal((await recall(A, 'legacy')).count, 0)
  await remember(A, { who: 'person', type: 'trait', text: 'friendly' })
  assert.equal((await recall(B, 'friendly')).count, 1)
  save(groupsPath, { A: 'alpha', B: 'session-alpha' })
  await assert.rejects(recall(A, 'legacy'), /重复/)
})

function store(dir) {
  const path = join(dir, 'memory_store.json')
  save(path, { version: 2, groups: {}, people: {
    '60001': { uid: '60001', callName: 'Amber', byGroup: { A: { cardName: 'Red' } }, global: {} },
    '60002': { uid: '60002', callName: 'Blue', byGroup: { B: { cardName: '60002' } }, global: {} },
  } })
  return path
}

fixture('group nicknames: filter, mask, reject foreign lookup and edit', dir => {
  const storePath = store(dir)
  const m = createMemoryV2({ storePath })
  const rows = m.listCallNames({groupId: 'B'})
  assert.deepEqual(rows.map(r => r.uid), ['60002'])
  const label = bridge.formatNicknameList(rows, 'B')
  assert.match(label, /Blue/)
  assert.doesNotMatch(label, /Amber|\d{5}/)
  assert.match(bridge.formatNicknameList(m.listCallNames()), /60001/)
  for (const q of ['60001', 'Amber', 'Red']) assert.equal(m.findPersonByQuery(q, 'B'), null)
  assert.equal(m.setCallName({ userId: '60001', groupId: 'B', callName: 'Other' }).ok, false)
  assert.equal(JSON.parse(read(storePath)).people['60001'].callName, 'Amber')
})

fixture('blacklist details only visible in private', dir => {
  const guard = createBotGuard({ statePath: join(dir, 'guard.json') })
  guard.addManual('60001', { note: 'private-note' })
  assert.doesNotMatch(guard.formatSummary('B'), /60001|private-note/)
  assert.match(guard.formatSummary(null), /60001.*private-note/)
})

test('configured self wins, automatic discovery excludes own mention', () => {
  const transport = { status: () => ({ selfId: '60001' }) }
  assert.equal(bridge.resolveSelfId({selfId: 'override'}, transport), 'override')
  const id = bridge.resolveSelfId({selfId: ''}, transport)
  const args = ['@60001 @60002', ['60001', '60002'], id]
  assert.equal(parseTargetFromCommand(...args).userId, '60002')
  assert.equal(parsePokeCommandArgs(...args).targetQuery, '60002')
})

test('shared schemas, disabled defaults, README and plugin exports', async () => {
  const cfg = bridge.Config({})
  assert.deepEqual(Object.keys(bridge.Config.dict).filter(k => !(k in bridge.BridgeSettings.dict)).sort(),
    ['debugTools','heartbeatTimeoutMs','statePath'])
  for (const key of Object.keys(bridge.BridgeSettings.dict)) assert.ok(key in bridge.Config.dict, key)
  for (const key of ['drawEnabled', 'voiceEnabled', 'voiceAutoEnabled']) assert.equal(cfg[key], false)
  for (const key of ['voiceId', 'drawBaseUrl', 'memoryPath', 'selfId']) assert.equal(cfg[key], '')
  assert.deepEqual(cfg.nicknames, [])
  assert.equal(cfg.typoCooldownSeconds, 90)
  const readme = read(join(root, 'README.md'))
  const sample = readme.split('```yaml')[1].split('```')[0]
  assert.match(sample, /^\s*- insert:\s*$/m)
  assert.match(readme, /dsh web --dump-config/)
  const keys = [...sample.matchAll(/^        (?:# )?(\w+):/gm)].map(m => m[1])
  assert.ok(keys.length >= 13)
  for (const key of [...keys, 'drawBaseUrl', 'drawApiKeyEnv']) {
    assert.ok(key in bridge.Config.dict && key in bridge.BridgeSettings.dict, key)
  }
  assert.equal((source.match(/name: 'qq_bridge_\w+'/g) || []).length, 11)
  assert.doesNotMatch(source, /clientHalfStatus|destBySession/)
  for (const folder of ['bridge','memory','compaction','escalate']) {
    const pkg = JSON.parse(read(join(root, folder, 'package.json')))
    const mod = await import(pathToFileURL(join(root, folder, pkg.main)))
    assert.ok((mod.Config || mod.default.Config)({}))
    for (const f of Object.values(pkg.exports || {})) assert.ok(existsSync(join(root, folder, f)))
  }
  assert.deepEqual([...preset.matchAll(/^\s+name: (dsh-qq-\S+)/gm)].map(m => m[1]).sort(), ['dsh-qq-compaction','dsh-qq-memory'])
})

fixture('custom home and duplicate route protection', async dir => {
  save(join(dir, 'qq-bridge-atonly.json'), ['A'])
  assert.ok(bridge.readAtOnlyGroups(dir).has('A'))
  assert.equal(bridge.mappedSession({A:'one', B:'session-one'}, 'A'), '')
  assert.equal(bridge.mappedSession({A:'one'}, 'A', 'session-one'), '')
  assert.equal(bridge.mappedSession({A:'one'}, 'A'), 'one')
  assert.doesNotMatch(source, /join\(homedir\(\), '.dsh',/)
  const previous = process.env.DSH_HOME
  try {
    process.env.DSH_HOME = dir
    save(join(dir, 'qq-bridge-groups.json'), {A:'alpha'})
    const { remember, path } = setup(dir, { groupsPath: '' })
    await remember(A, {who:'member',type:'fact',text:'one group'})
    assert.equal(JSON.parse(read(path)).groupId, 'A')
  } finally {
    if (previous === undefined) delete process.env.DSH_HOME
    else process.env.DSH_HOME = previous
  }
})

fixture('family protection across bridge, memory and worker', async dir => {
  const storePath = store(dir)
  const m = createMemoryV2({ storePath })
  m.setCallName({userId:'family',callName:'Cloud'})
  assert.equal(JSON.parse(read(storePath)).people.family.locked, true)
  const { remember } = setup(dir)
  const data = JSON.parse(read(storePath))
  data.people.family.locked = false
  save(storePath, data)
  assert.equal((await remember(A, {who:'family',type:'relation',text:'change relation'})).stored, 'skipped')
  run("from workers.memory_mine import family_ids; assert family_ids('other') == {'family','other'}")
})

fixture('Python flock serializes both Node writers and merges stale model results', async dir => {
  const storePath = store(dir)
  const { remember } = setup(dir)
  const m = createMemoryV2({ storePath })
  const child = spawn('python3', ['-B', '-c', `
import sys, os, fcntl, time, copy
from workers.memory_mine import load_store, commit_store
path = sys.argv[1]
original = load_store(path)
mined = copy.deepcopy(original)
mined['updatedAt'] = 'new'
p = mined['people']['60001']
p.update(callName='stale', global_field='fresh')
p['global']['trait'] = 'stale'
for i in range(2):
    with open(os.path.join(os.path.dirname(path), '.memory_store.lock'), 'a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        print('locked', flush=True)
        time.sleep(.2)
        assert load_store(path) == prior if i else load_store(path) == original
    sys.stdin.readline()
    prior = load_store(path)
commit_store(path, original, mined)
`, storePath], {env, cwd:root})
  const done = once(child, 'close')
  let errors = ''
  child.stderr.on('data', data => { errors += data })
  try {
    const locked = () => Promise.race([once(child.stdout,'data'), done.then(() => { throw Error(errors) })])
    await locked()
    assert.ok(m.setCallName({groupId:'A',userId:'60001',callName:'NewName'}).ok)
    const ready = locked()
    child.stdin.write('\n')
    await ready
    await remember(A, {who:'60001',type:'trait',text:'online trait'})
    child.stdin.end('\n')
    assert.equal((await done)[0], 0, errors)
    const person = JSON.parse(read(storePath)).people['60001']
    assert.equal(person.callName, 'NewName')
    assert.equal(person.global.trait, 'online trait')
    assert.equal(person.global_field, 'fresh')
  } finally {
    if (child.exitCode === null) child.kill()
    await done
  }
})

fixture('two sticker writers retain both edits', async dir => {
  const file = join(dir,'stickers.json')
  const module = pathToFileURL(join(root,'bridge/stickers.js')).href
  await Promise.all(['left','right'].map(async key => {
    const child = spawn(process.execPath, ['--input-type=module','-e', `
      import { updateStickerStore } from '${module}'
      await updateStickerStore(process.argv[1], s => { s.stickers[process.argv[2]] = { hash: process.argv[2] } })
    `, file, key], {env, stdio:'inherit'})
    assert.equal((await once(child,'close'))[0], 0)
  }))
  assert.deepEqual(Object.keys(JSON.parse(read(file)).stickers).sort(), ['left','right'])
})

for (const worker of ['memory_mine','daily_diary','session_guard','session_audit']) {
  fixture(worker + ' help and dry with writes, sockets and subprocesses forbidden', dir => {
    const file = join(root,'workers',worker+'.py')
    const presetDir = join(dir,'.agent-presets','dafeiyu')
    mkdirSync(presetDir,{recursive:true})
    save(join(dir,'qq-bridge-groups.json'), {A:'session-alpha'})
    save(join(presetDir,'chat_journal.jsonl'), {groupId:'A',uid:'member',name:'local-name',text:'local-message',at:Date.now()})
    const localEnv = {...env, DSH_HOME:dir, HOME:dir, TMPDIR:dir}
    const args = worker === 'daily_diary' ? ['--today'] : []
    execFileSync('python3',['-B',file,'--help'],{env:localEnv})
    const before = readdirSync(dir,{recursive:true})
    const output = execFileSync('python3',['-B','-c',`
import sys, os, runpy
def guard(event, args):
    if event == 'open' and args[2] & (os.O_WRONLY|os.O_RDWR|os.O_CREAT|os.O_TRUNC):
        raise SystemExit(90)
    if event.startswith(('subprocess.', 'socket.', 'os.mkdir','os.remove','os.rename','os.system')):
        raise SystemExit(91)
sys.addaudithook(guard)
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0],run_name='__main__')
`,file,'--dry',...args],{env:localEnv,encoding:'utf8'})
    assert.deepEqual(readdirSync(dir,{recursive:true}),before)
    if (worker.startsWith('session')) return
    assert.match(output,/分组 1: 1 条/)
    assert.doesNotMatch(output,/local-message|local-name/)
    const missing = spawnSync('/usr/bin/python3',['-B',file,'--api-key-env','MISSING',...(worker === 'memory_mine' ? ['--write'] : [])],{
      env:{...localEnv, LLM_API_KEY:'fixture', DEEPSEEK_API_KEY:'fixture', OPENAI_API_KEY:'fixture',PATH:dir},
      encoding:'utf8', argv0:'python3',
    })
    assert.equal(missing.status,2,missing.stderr)
    assert.match(missing.stderr,/MISSING/)
    assert.deepEqual(readdirSync(dir,{recursive:true}),before)
  })
}


fixture('offline Bridge registration with disabled channels and both debug modes', async dir => {
  const prev = process.env.DSH_HOME
  const fetch = globalThis.fetch
  let requests = 0
  try {
    process.env.DSH_HOME = dir
    globalThis.fetch = async () => { requests++; throw Error('network disabled') }
    for (const debugTools of [true, false]) {
      const tools = new Map()
      const ctx = {
        on() {}, effect() {}, get() {}, inject() {},
        tools: { register(t) { tools.set(t.name, t) } },
      }
      bridge.apply(ctx, bridge.Config({debugTools}))
      assert.equal(tools.size, debugTools ? 11 : 8)
      assert.ok(tools.has('qq_bridge_napcat'))
      for (const name of ['draw', 'voice']) {
        const result = await tools.get('qq_bridge_' + name).execute({prompt:'fixture',text:'fixture'}, {})
        assert.equal(JSON.parse(result).ok, false)
        assert.match(result,/关/)
      }
    }
    assert.equal(requests, 0)
  } finally {
    globalThis.fetch = fetch
    if (prev === undefined) delete process.env.DSH_HOME
    else process.env.DSH_HOME = prev
  }
})

fixture('minimal install and repeat copy keep user preset and memory', async dir => {
  const profile = join(dir,'profiles/web/node_modules')
  const target = join(dir,'.agent-presets/dafeiyu')
  const files = ['bridge','compaction','memory']
  for (let i = 0; i < 2; i++) {
    for (const name of files) {
      const dest = join(profile,'dsh-qq-' + name)
      mkdirSync(dest,{recursive:true})
      execFileSync('cp',['-r',join(root,name) + '/.',dest + '/'])
      assert.ok(!existsSync(join(dest,name)))
      await import(pathToFileURL(join(dest,'index.js')))
    }
    mkdirSync(target,{recursive:true})
    execFileSync('cp',['-rn',join(root,'presets/dafeiyu') + '/.',target + '/'])
    if (i === 0) {
      writeFileSync(join(target,'soul.md'),'custom')
      writeFileSync(join(target,'memories.jsonl'),'preserve')
    }
  }
  assert.equal(read(join(target,'soul.md')), 'custom')
  assert.equal(read(join(target,'memories.jsonl')), 'preserve')
  for (const [,name] of preset.matchAll(/^\s+name: (dsh-qq-\S+)/gm)) {
    assert.ok(existsSync(join(profile,name,'package.json')))
  }
})

fixture('diary and mine skip concurrent runs before external work', dir => {
  run(`
import sys, fcntl, os, subprocess
from pathlib import Path
home = Path(sys.argv[1])
target = home / '.agent-presets' / 'dafeiyu'
target.mkdir(parents=True)
for script, lock in [('memory_mine','.memory-mine.lock'),('daily_diary','.daily-diary.lock')]:
    with (target/lock).open('a') as fd:
        fcntl.flock(fd, fcntl.LOCK_EX)
        cmd = [sys.executable,'-B','workers/'+script+'.py','--dsh-home',str(home)]
        if script == 'memory_mine':
            cmd.append('--write')
        out = subprocess.check_output(cmd, env={'PATH':str(home), 'LLM_API_KEY':'fixture'}, timeout=4)
        assert '跳过' in out.decode()
`, dir)
})
