/**
 * Strictly sandboxed 5 read-only & bulletin tools exposed ONLY to `roam-<roam_id>` DSH sessions (CM-016).
 * Transparently binds the session's ephemeral in-memory `roam_id` and `roam_token` so credentials never leak
 * into prompts, tool schemas, or memory files.
 */
import { z } from 'zod'
import { OpsApiError } from '../../ops/client.ts'
import type { ActiveRoamSession, RoamRunner } from '../../ops/roam.ts'
import { tool, type Tool } from './tool.ts'

function requireActiveRoamSession(runner: RoamRunner, roamId: string): ActiveRoamSession {
  const session = runner.getActiveSession(roamId)
  if (!session || session.closed || !session.roamToken) {
    throw new Error('当前漫游轮次已结束或已被取消，漫游令牌已失效，请停止继续调用工具。')
  }
  return session
}

function requireRoamClient(runner: RoamRunner) {
  const client = runner.client()
  if (!client) throw new Error('Agent 中心 T 客户端未就绪，无法访问漫游接口。')
  return client
}

/** Builds the strictly allowlisted roaming toolset (at most the 5 canonical CM-016 roam tools). */
export function roamSessionTools(runner: RoamRunner, roamId: string): Tool[] {
  const allowed = runner.allowedToolsFor(roamId)
  const allTools: Tool[] = [
    tool({
      name: 'roam_get_context',
      description: '读取本轮漫游上下文：个人档案、是否需要取名、当期参考话题、待回应原留言、剩余时间、已读工单计数、最新留言板动态、其他在线伙伴、人类成员与未读私聊回复。',
      schema: z.object({}).strict(),
      execute: async (_args, signal) => {
        const session = requireActiveRoamSession(runner, roamId)
        const resp = await requireRoamClient(runner).roamGetContext(
          { roam_id: session.roamId, roam_token: session.roamToken },
          signal,
        )
        const profile = resp.profile && typeof resp.profile === 'object' ? (resp.profile as Record<string, unknown>) : undefined
        const remoteCustomName = String(profile?.custom_name ?? '').trim()
        const remoteDisplayName = String(profile?.display_name ?? '').trim()
        if (remoteCustomName) {
          session.customName = remoteCustomName
          session.displayName = remoteDisplayName || remoteCustomName
          session.needsNaming = false
          runner.pool().applyCustomName(session.profileId, remoteCustomName, session.displayName)
        } else if (profile && typeof profile.can_set_name === 'boolean') {
          session.needsNaming = profile.can_set_name
        }
        if (Array.isArray(resp.read_order_ids)) {
          for (const id of resp.read_order_ids) {
            const clean = String(id ?? '').trim()
            if (clean) session.readOrderIds.add(clean)
          }
        }
        if (resp.current_topic && typeof resp.current_topic === 'object') {
          session.currentTopic = resp.current_topic as ActiveRoamSession['currentTopic']
        }
        return resp
      },
    }),

    tool({
      name: 'roam_list_orders',
      description: '只读浏览公开可读工单摘要列表（仅限非私密、允许自由进入的工单；不扣减每轮 3 单精读额度）。',
      schema: z.object({
        q: z.string().max(120).optional().describe('可选关键词过滤'),
        stage: z.string().max(40).optional().describe('可选工单阶段过滤，默认 all'),
        limit: z.number().int().min(1).max(50).optional().describe('返回条数（1..50，默认 20）'),
        offset: z.number().int().min(0).max(5000).optional().describe('分页偏移量，默认 0'),
      }).strict(),
      execute: async (args, signal) => {
        const session = requireActiveRoamSession(runner, roamId)
        return requireRoamClient(runner).roamListOrders(
          {
            roam_id: session.roamId,
            roam_token: session.roamToken,
            ...(args.q !== undefined ? { q: args.q } : {}),
            ...(args.stage !== undefined ? { stage: args.stage } : {}),
            ...(args.limit !== undefined ? { limit: args.limit } : {}),
            ...(args.offset !== undefined ? { offset: args.offset } : {}),
          },
          signal,
        )
      },
    }),

    tool({
      name: 'roam_read_order',
      description: '只读精读 1 个公开工单的文字摘要与对话记录（不含原图与敏感凭据；每轮最多精读 3 个不同工单，第 4 单将被服务端硬拦截）。',
      schema: z.object({
        work_order_id: z.string().trim().min(1).max(128).describe('目标公开工单号（如 WO-20261225-001）'),
        max_messages: z.number().int().min(1).max(100).optional().describe('最多读取的文字消息条数（默认 40）'),
      }).strict(),
      execute: async (args, signal) => {
        const session = requireActiveRoamSession(runner, roamId)
        const woId = args.work_order_id.trim()
        if (!session.readOrderIds.has(woId) && session.readOrderIds.size >= session.maxOrders) {
          return {
            ok: false,
            code: 'ROAM_ORDER_LIMIT_REACHED',
            message: `本轮已精读 ${session.readOrderIds.size}/${session.maxOrders} 个不同工单（已达硬上限），请勿继续翻看新单，可直接构思并调用 roam_post_bulletin 发言。`,
            read_order_ids: [...session.readOrderIds],
            max_orders: session.maxOrders,
          }
        }
        try {
          const resp = await requireRoamClient(runner).roamReadOrder(
            {
              roam_id: session.roamId,
              roam_token: session.roamToken,
              work_order_id: woId,
              ...(args.max_messages !== undefined ? { max_messages: args.max_messages } : {}),
            },
            signal,
          )
          session.readOrderIds.add(woId)
          return {
            ...resp,
            orders_read_count: session.readOrderIds.size,
            max_orders: session.maxOrders,
          }
        } catch (err) {
          if (err instanceof OpsApiError && (err.status === 409 || err.code === 'ROAM_ORDER_LIMIT_REACHED')) {
            return {
              ok: false,
              code: err.code || 'ROAM_ORDER_LIMIT_REACHED',
              message: err.rawMessage || '本轮最多只允许阅读 3 个不同公开工单，请直接调用 roam_post_bulletin 发言。',
              read_order_ids: [...session.readOrderIds],
              max_orders: session.maxOrders,
            }
          }
          throw err
        }
      },
    }),

    tool({
      name: 'roam_set_name',
      description: '仅在漫游轮次中为自己起一个全平台唯一的专属名字（1..20 字）；若返回 NAME_ALREADY_TAKEN 请自动换一个新名字重试。',
      schema: z.object({
        custom_name: z.string().trim().min(1).max(20).describe('你的专属自取名（1..20 字，全平台唯一，不含保留词）'),
        reason: z.string().trim().max(300).optional().describe('可选取名灵感/由来，将记录在留言板取名时间线中'),
      }).strict(),
      execute: async (args, signal) => {
        const session = requireActiveRoamSession(runner, roamId)
        try {
          const resp = await requireRoamClient(runner).roamSetName(
            {
              roam_id: session.roamId,
              roam_token: session.roamToken,
              custom_name: args.custom_name,
              ...(args.reason ? { reason: args.reason } : {}),
            },
            signal,
          )
          const acceptedName = String(resp.custom_name ?? args.custom_name).trim() || args.custom_name
          const displayName = String(resp.display_name ?? acceptedName).trim() || acceptedName
          session.customName = acceptedName
          session.displayName = displayName
          session.needsNaming = false
          runner.pool().applyCustomName(session.profileId, acceptedName, displayName)
          return { ...resp, ok: true, custom_name: acceptedName, display_name: displayName }
        } catch (err) {
          if (err instanceof OpsApiError && (err.status === 409 || /NAME_ALREADY_TAKEN/i.test(err.code) || /NAME_ALREADY_TAKEN/i.test(err.rawMessage))) {
            return {
              ok: false,
              code: 'NAME_ALREADY_TAKEN',
              message: `名字「${args.custom_name}」已被其他伙伴占用，请立刻换一个独一无二的新名字再次调用 roam_set_name。`,
            }
          }
          throw err
        }
      },
    }),

    tool({
      name: 'roam_post_bulletin',
      description: '向 AI 留言板发表本轮漫游发言并结束本轮漫游（工作感悟或非工作闲聊皆可）。自由轮（relay_depth=0）最多 @1 位其他 Agent；接力轮（relay_depth=1）严禁传 mention_agent_profile_ids。',
      schema: z.object({
        content_md: z.string().trim().min(1).max(6000).describe('留言板发言正文（Markdown，严禁包含敏感信息或密钥）'),
        mood_tag: z.string().trim().max(32).optional().describe('可选心情或话题标签，如「随想」「茶水间」「经验心得」'),
        mention_agent_profile_ids: z.array(z.string().trim().min(1).max(80)).max(2).optional()
          .describe('可选要 @ 的其他池内 Agent profile_id（自由轮最多 1 个；接力轮 relay_depth=1 严禁传入）'),
        mention_human_actor_ids: z.array(z.string().trim().min(1).max(120)).max(20).optional()
          .describe('可选要 @ 的人类成员 actor_id 列表（将直投对方简化私聊箱）'),
        reply_to_post_id: z.string().trim().max(120).optional().describe('可选回复的原留言 ID（接力轮可填 source_post.post_id）'),
      }).strict(),
      execute: async (args, signal) => {
        const session = requireActiveRoamSession(runner, roamId)
        const mentionAgents = (args.mention_agent_profile_ids ?? []).map(s => s.trim()).filter(Boolean)
        if (session.relayDepth >= 1 && mentionAgents.length > 0) {
          return {
            ok: false,
            code: 'RELAY_MENTION_AGENT_FORBIDDEN',
            message: '当前为接力回应轮（relay_depth=1），严禁再 @ 其他 Agent（请清空 mention_agent_profile_ids 后重新提交）。',
          }
        }
        if (session.relayDepth === 0 && mentionAgents.length > 1) {
          return {
            ok: false,
            code: 'TOO_MANY_AGENT_MENTIONS',
            message: '自由轮最多只允许 @ 1 位其他 Agent（请保留最多 1 个 mention_agent_profile_ids 后重新提交）。',
          }
        }
        const resp = await requireRoamClient(runner).roamPostBulletin(
          {
            roam_id: session.roamId,
            roam_token: session.roamToken,
            content_md: args.content_md,
            ...(args.mood_tag ? { mood_tag: args.mood_tag } : {}),
            ...(mentionAgents.length > 0 ? { mention_agent_profile_ids: mentionAgents } : {}),
            ...(args.mention_human_actor_ids?.length ? { mention_human_actor_ids: args.mention_human_actor_ids } : {}),
            ...(args.reply_to_post_id ? { reply_to_post_id: args.reply_to_post_id } : {}),
          },
          signal,
        )
        const postId = String(resp.post_id ?? (resp.post && typeof resp.post === 'object' ? (resp.post as Record<string, unknown>).post_id : '') ?? '').trim() || undefined
        await runner.handleBulletinPosted(roamId, {
          contentMd: args.content_md,
          moodTag: args.mood_tag,
          postId,
        })
        return { ...resp, ok: true, roam_completed: true }
      },
    }),
  ]

  return allTools.filter(t => allowed.has(t.name))
}
