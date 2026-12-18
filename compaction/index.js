/**
 * dsh-qq-compaction — 中文 QQ 群聊上下文自动压缩插件。
 *
 * 继承官方 @deepseek-ai/dsh-compaction-basic（BasicCompactionEngine）：
 * - 100% 复用官方 tokenMeter 压力检测、tool-pairing 安全切点、KV 缓存前缀复用、
 *   compaction/* 日志不变量与持久化；
 * - 仅覆写 summarize()，将默认的英文编程助手摘要指令替换为面向 QQ 群聊的中文备忘指令，
 *   避免群聊梗与人物互动氛围被压成英文工程工单。
 */
import BasicCompactionEngine from '@deepseek-ai/dsh-compaction-basic'
import {
  BlockAssembler,
  LlmError,
  contentHasImage,
  createUserMessage,
} from '@deepseek-ai/dsh-llm'

function buildCompactionInstruction(personaName) {
  const who = String(personaName || '').trim() || '群聊助手'
  return [
    `你现在执行一次 QQ 群聊会话的上下文摘要，把上方较早的对话浓缩成一份简明中文备忘，让「${who}」可以无缝接着聊，不丢关键梗、人物关系和来龙去脉。`,
    '',
    '请严格按以下 Markdown 分节输出（每节用简短要点，不要长篇大论；某节确实没有内容就写「（无）」）：',
    '',
    '## 近期热聊与进行中的事',
    '- [这阵子群里聊过的核心话题、正在进行的互动/游戏/赌约/连载梗及最新进度]',
    '',
    '## 关键人物与互动',
    `- [最近和谁互怼、被谁逗、谁夸了或损了${who}、重要昵称称呼与明确纠正，留住关键梗和原话金句]`,
    '',
    '## 未完待续与待办',
    `- [群友刚抛出来还没答完的问题、${who}答应过的事、或暂时搁置的话题]`,
    '',
    '## 当前气氛与避雷点',
    '- [本群最近的聊天氛围、群友刚表达过反感或特别强调过的细节]',
    '',
    '规则：',
    '- 全程使用简洁自然的中文，保留关键人名、具体梗、数字、时间点和鲜活原话；绝不写成英文或编程工单格式。',
    '- 严禁调用任何工具，严禁输出 [QQ] 或 [/QQ] 标签，严禁提及「压缩」「摘要」「上下文」「备忘」等系统字眼。',
    '- 只输出备忘正文，总字数控制在 900 字以内。',
    '- 若上方已包含早期的 <compacted-summary> 块，请把其中仍有效的信息与新对话合并精简，丢掉过时流水账，只输出一份合并后的最终备忘。',
  ].join('\n')
}

function resolvePolicy(config, target) {
  if (!target) return config
  const list = Array.isArray(config.modelPolicies) ? config.modelPolicies : []
  const override = list.find(
    (p) => p.provider === target.provider && p.model === target.model,
  )
  if (!override) return config
  return {
    ...config,
    summarizationProvider: override.summarizationProvider ?? config.summarizationProvider,
    summarizationModel: override.summarizationModel ?? config.summarizationModel,
    maxTokens: override.maxTokens ?? config.maxTokens,
  }
}

function conversationTarget(agent) {
  const routed = agent.session.requestHeader()?.config
  if (routed && routed.provider && routed.model) {
    return { provider: routed.provider, model: routed.model }
  }
  if (agent.options?.provider && agent.options?.model) {
    return { provider: agent.options.provider, model: agent.options.model }
  }
  return undefined
}

function finishError(finish) {
  if (!finish) return undefined
  if (finish.kind === 'error' || finish.kind === 'aborted') {
    const err = new Error(finish.failure?.message || 'compaction stream failed')
    if (finish.failure?.code) err.code = finish.failure.code
    return err
  }
  if (finish.kind === 'max-tokens') {
    const err = new Error('summarization truncated at the token cap (incomplete checkpoint)')
    err.code = 'MAX_TOKENS'
    return err
  }
  return undefined
}

export class QqCompactionEngine extends BasicCompactionEngine {
  static name = 'qq-compaction'

  async summarize(input, agent, signal) {
    const convTarget = conversationTarget(agent)
    const policy = resolvePolicy(this.config, convTarget)
    const configured =
      policy.summarizationProvider && policy.summarizationModel
        ? { provider: policy.summarizationProvider, model: policy.summarizationModel }
        : undefined
    const target = configured ?? convTarget
    if (!target) {
      throw new Error(
        'qq-compaction: no provider/model available for summarization',
      )
    }

    const instruction = buildCompactionInstruction(this.config?.personaName)

    // 复用原会话前缀（system + tools + regionMessages），仅在末尾追加中文压缩指令以命中 KV 缓存
    const messages = [
      ...input.messages,
      createUserMessage({
        content: [{ type: 'text', text: instruction }],
        source: { kind: 'plugin', plugin: 'dsh-qq-compaction' },
      }),
    ]

    const options = {
      provider: target.provider,
      model: target.model,
      messages,
      ...(input.tools === undefined ? {} : { tools: [...input.tools] }),
      maxTokens: policy.maxTokens ?? 8192,
      sessionId: agent.session.id,
      purpose: 'compaction',
      ...(signal === undefined ? {} : { signal }),
    }

    const assembler = new BlockAssembler()
    for await (const chunk of this.ctx.llm.stream(options)) {
      assembler.push(chunk)
    }

    const err = finishError(assembler.finish)
    if (err !== undefined) throw err

    const rawOutput = assembler.blocks()
    if (contentHasImage(rawOutput)) {
      throw new LlmError('compaction summary cannot contain image output', 'UNSUPPORTED_CONTENT')
    }
    const summary = rawOutput.filter((b) => b.type === 'text')
    if (!summary.some((b) => (b.text || '').trim().length > 0)) {
      throw new Error('qq-compaction: summarization produced empty text')
    }

    return {
      summary,
      rawOutput,
      llmStreamCall: true,
      provider: options.provider,
      model: options.model,
      maxTokens: options.maxTokens,
      ...(assembler.usage === undefined ? {} : { usage: assembler.usage }),
    }
  }
}

export default QqCompactionEngine
