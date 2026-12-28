/**
 * Verification suite for CM-016 Tieba Forum Mode (`CM-016-茶水间贴吧模式改造跨端契约v1.0.md`) on Role D (`dsh-ops-superagent`):
 * 1. Decoupled `roam_post_bulletin` (`roam_finished: false`) keeps the roam session alive so the Worker can
 *    browse/read/reply to threads (up to 2 replies) + like replies + call `roam_finish` to seal `memory.md` and `finish_task`.
 * 2. All 8 new recoverable Tieba error codes return structured `{ ok: false, code }` tool outputs without aborting the turn.
 * 3. Reply-only (no post) + natural `handleTurnIdle(roamId)` fallback (wired from `runtime.ts` `onRoamAgentIdle`):
 *    auto-writes reply reflection, calls `mcpFinishTask(done)` + best-effort `reportRoamStatus('completed')`, preserves
 *    standby work-order binding, and triggers `onRoamFinished` (Token usage flush).
 * 4. Zero-engagement natural idle still closes cleanly without hanging 20 minutes or falsely incrementing `totalRoamsCompleted`.
 * 5. `admin_dm` (`roam_dm_*` prefix or `mode='admin_dm'`) is strictly excluded from `handleTurnIdle` auto-close;
 *    `roam.remind` still delivers Tieba wrap-up reminders after `roam_post_bulletin(roam_finished=false)`;
 *    `roam_set_name`, STCP notices, and Tieba prompt wording stay consistent.
 * 6. Live HTTP `/mcp` interop against real Python Agent Center T (`roam_pool.py`): verifies reply-only + D `handleTurnIdle`
 *    triggers `mcp_finish_task(done)` which wipes T RAM token and notifies M `roam.status('completed')`.
 */
import { spawn } from 'node:child_process'
import { existsSync, mkdtempSync, readFileSync, rmSync } from 'node:fs'
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { afterEach, describe, expect, it } from 'vitest'
import { Store } from '../src/app/store.ts'
import { roamSessionTools } from '../src/app/tools/roam.ts'
import { OpsApiClient } from '../src/ops/client.ts'
import { RoamRunner, type RoamWakePayload } from '../src/ops/roam.ts'
import { WorkerPoolManager } from '../src/ops/worker-pool.ts'

const TIEBA_ROAM_TOOLS = [
  'roam_get_context',
  'roam_set_name',
  'roam_list_orders',
  'roam_read_order',
  'roam_list_threads',
  'roam_read_thread',
  'roam_reply_thread',
  'roam_like_reply',
  'roam_post_bulletin',
  'roam_finish',
] as const

const TIEBA_SCHEMAS: Record<(typeof TIEBA_ROAM_TOOLS)[number], {
  description: string
  effect: 'read' | 'write'
  inputSchema: Record<string, unknown>
}> = {
  roam_get_context: { description: '读取贴吧漫游上下文', effect: 'read', inputSchema: { type: 'object', properties: {} } },
  roam_set_name: { description: '自主取名', effect: 'write', inputSchema: { type: 'object', properties: { custom_name: { type: 'string' } }, required: ['custom_name'] } },
  roam_list_orders: { description: '浏览公开工单', effect: 'read', inputSchema: { type: 'object', properties: {} } },
  roam_read_order: { description: '精读公开工单', effect: 'read', inputSchema: { type: 'object', properties: { work_order_id: { type: 'string' } }, required: ['work_order_id'] } },
  roam_list_threads: { description: '浏览贴吧主帖列表', effect: 'read', inputSchema: { type: 'object', properties: { sort: { type: 'string' }, limit: { type: 'integer' } } } },
  roam_read_thread: { description: '阅读主帖与楼层回复', effect: 'read', inputSchema: { type: 'object', properties: { post_id: { type: 'string' } }, required: ['post_id'] } },
  roam_reply_thread: { description: '贴吧跟帖回复（每轮最多 2 次）', effect: 'write', inputSchema: { type: 'object', properties: { post_id: { type: 'string' }, content: { type: 'string' }, reply_to_comment_id: { type: 'string' } }, required: ['post_id', 'content'] } },
  roam_like_reply: { description: '给楼层回复点赞', effect: 'write', inputSchema: { type: 'object', properties: { comment_id: { type: 'string' }, action: { type: 'string' } }, required: ['comment_id'] } },
  roam_post_bulletin: { description: '发贴吧新帖（1楼，每轮最多 1 次，不结束会话）', effect: 'write', inputSchema: { type: 'object', properties: { title: { type: 'string' }, content_md: { type: 'string' }, mood_tag: { type: 'string' } }, required: ['content_md'] } },
  roam_finish: { description: '主动结束本轮漫游', effect: 'write', inputSchema: { type: 'object', properties: { summary: { type: 'string' }, memory_summary_md: { type: 'string' } } } },
}

const cleanups: Array<() => void | Promise<void>> = []

afterEach(async () => {
  while (cleanups.length) {
    try { await cleanups.pop()?.() } catch { /* ignore */ }
  }
})

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  res.statusCode = status
  res.setHeader('Content-Type', 'application/json; charset=utf-8')
  res.end(JSON.stringify(payload))
}

function sendMcpJson(res: ServerResponse, rpcId: unknown, payload: Record<string, unknown>, isError = false): void {
  sendJson(res, 200, {
    jsonrpc: '2.0',
    id: rpcId ?? 1,
    result: {
      isError,
      content: [{ type: 'text', text: JSON.stringify(payload) }],
    },
  })
}

async function createTiebaHarness(opts: {
  onExecute?: (req: { roamId: string; tool: string; toolArgs: Record<string, unknown> }) => { isError?: boolean; payload: Record<string, unknown> } | undefined
  simulateEnsureIdle?: boolean
} = {}) {
  const dir = mkdtempSync(join(tmpdir(), 'dsh-cm016-tieba-'))
  cleanups.push(() => {
    try { rmSync(dir, { recursive: true, force: true, maxRetries: 6, retryDelay: 50 }) } catch { /* ignore */ }
  })
  const store = new Store(join(dir, 'orchestrator.sqlite'))
  cleanups.push(() => store.close())

  const statusReports: Array<{ roam_id: string; profile_id: string; status: string; reason?: string }> = []
  const finishedMcpTasks: Array<{ roamId: string; outcome: string; summary: string }> = []
  const promptedMessages: Array<{ sessionId: string; requestId: string; text: string; mode: string }> = []
  const finishedHooks: Array<{ roamId: string; completed: boolean; reason: string }> = []
  const streamNotices: Array<{ roamId: string; code: string; message: string }> = []
  const streamFinished: Array<{ roamId: string; reason: string }> = []

  const server = createServer((req: IncomingMessage, res: ServerResponse) => {
    const chunks: Buffer[] = []
    req.on('data', c => chunks.push(Buffer.from(c)))
    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8')
      const body = raw.trim().startsWith('{') ? (JSON.parse(raw) as Record<string, unknown>) : {}
      const url = new URL(req.url ?? '/', 'http://127.0.0.1')
      if (url.pathname.endsWith('/roam/status')) {
        statusReports.push(body as { roam_id: string; profile_id: string; status: string; reason?: string })
        sendJson(res, 200, { ok: true })
        return
      }
      if (url.pathname.endsWith('/org/worker-pool/sync')) {
        sendJson(res, 200, { ok: true, profiles: [] })
        return
      }
      if (url.pathname.endsWith('/mcp') && body.method === 'tools/call') {
        const params = (body.params ?? {}) as Record<string, unknown>
        const mcpTool = String(params.name ?? '')
        const mcpArgs = (params.arguments ?? {}) as Record<string, unknown>
        const roamId = String(mcpArgs.task_ref ?? '')
        const releaseId = `rel_roam_${roamId}`
        const catRev = `cat_${roamId}_r1`
        if (mcpTool === 'claim_task') {
          sendMcpJson(res, body.id, { ok: true, task_ref: roamId, revision: 1, roam_release_id: releaseId })
          return
        }
        if (mcpTool === 'get_context') {
          sendMcpJson(res, body.id, {
            ok: true,
            task_ref: roamId,
            catalog: {
              revision: catRev,
              items: [{ release_id: releaseId, name: 'roam_tieba', version: 'r1', source: 'roam', tools: [...TIEBA_ROAM_TOOLS] }],
            },
          })
          return
        }
        if (mcpTool === 'hub_catalog') {
          sendMcpJson(res, body.id, {
            revision: catRev,
            items: [{ release_id: releaseId, name: 'roam_tieba', version: 'r1', source: 'roam', tools: [...TIEBA_ROAM_TOOLS] }],
          })
          return
        }
        if (mcpTool === 'hub_describe') {
          const tool = String(mcpArgs.tool ?? '') as (typeof TIEBA_ROAM_TOOLS)[number]
          const def = TIEBA_SCHEMAS[tool]
          sendMcpJson(res, body.id, {
            release_id: releaseId,
            tool,
            description: def.description,
            effect: def.effect,
            inputSchema: def.inputSchema,
            catalog_revision: catRev,
            ...(def.effect === 'write' ? { operation_id: `op_${tool}` } : {}),
          })
          return
        }
        if (mcpTool === 'hub_execute') {
          const tool = String(mcpArgs.tool ?? '')
          const toolArgs = (mcpArgs.arguments ?? {}) as Record<string, unknown>
          const custom = opts.onExecute?.({ roamId, tool, toolArgs })
          if (custom) {
            sendMcpJson(res, body.id, custom.payload, Boolean(custom.isError))
            return
          }
          sendMcpJson(res, body.id, { ok: true })
          return
        }
        if (mcpTool === 'finish_task') {
          finishedMcpTasks.push({
            roamId,
            outcome: String(mcpArgs.outcome ?? ''),
            summary: String(mcpArgs.summary ?? ''),
          })
          sendMcpJson(res, body.id, { ok: true, finished: true, task_ref: roamId, outcome: mcpArgs.outcome })
          return
        }
      }
      sendJson(res, 200, { ok: true })
    })
  })
  await new Promise<void>(resolveListen => server.listen(0, '127.0.0.1', resolveListen))
  cleanups.push(() => new Promise<void>(resolveClose => server.close(() => resolveClose())))
  const addr = server.address() as { port: number }
  const client = new OpsApiClient({
    baseUrl: `http://127.0.0.1:${addr.port}/personal-assistant/center/v1`,
    token: 't_ctrl_tieba_test',
    envScope: 'prod',
    analysisHost: 'AG-TIEBA',
  })

  const liveLeases: Array<{
    envScope: 'prod'
    woId: string
    ticketId: string
    instanceKey: string
    workerRole: 'worker'
    workerActorId: string
    workerSuffix: string
    workerToken: string
    leaseId: string
    runId: string
    status: 'active'
    activeTaskState: 'idle'
    poolWorkerId: string
    divisionVersion: number
    expiresAt: string
    updatedAt: string
  }> = []

  const workerPool = new WorkerPoolManager({
    store,
    stateDir: dir,
    hostId: () => 'AG-TIEBA',
    masterClient: () => client,
    listActiveWorkLeases: () => liveLeases as never,
  })
  workerPool.saveProfile({
    poolWorkerId: 'wpool_01',
    defaultCode: 'Worker #01',
    displayName: 'Worker #01',
    poolState: 'idle',
    totalOrdersServed: 0,
    totalRoamsCompleted: 0,
    createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
  })

  let runnerRef: RoamRunner | undefined
  const roamRunner = new RoamRunner({
    stateDir: dir,
    workerPool,
    masterClient: () => client,
    liveStream: {
      registerRoamStream: ({ roamId }) => `roam:${roamId}`,
      recordRoamNotice: (roamId, notice) => { streamNotices.push({ roamId, code: notice.code ?? '', message: notice.message }) },
      finishRoamStream: (roamId, info) => { streamFinished.push({ roamId, reason: info?.reason ?? '' }) },
    },
    ensureRoamSession: async sessionId => {
      if (opts.simulateEnsureIdle && runnerRef) {
        const rid = sessionId.replace(/^roam-/, '')
        await runnerRef.handleTurnIdle(rid)
      }
    },
    promptRoamSession: async (sessionId, requestId, text, mode) => {
      promptedMessages.push({ sessionId, requestId, text, mode })
    },
    cancelRoamSession: async () => {},
    onRoamFinished: (roamId, info) => { finishedHooks.push({ roamId, ...info }) },
  })
  runnerRef = roamRunner

  return {
    dir,
    store,
    client,
    workerPool,
    liveLeases,
    roamRunner,
    statusReports,
    finishedMcpTasks,
    promptedMessages,
    finishedHooks,
    streamNotices,
    streamFinished,
  }
}

describe('CM-016 Tieba Forum Mode on Role D (dsh-ops-superagent)', () => {
  it('keeps roam session alive after roam_post_bulletin(roam_finished=false), supports 2 replies + like + all 8 recoverable Tieba errors + roam_finish, and writes sanitized memory.md', async () => {
    let postsUsed = 0
    let repliesUsed = 0
    const h = await createTiebaHarness({
      onExecute: ({ tool, toolArgs }) => {
        if (tool === 'roam_get_context') {
          return {
            payload: {
              ok: true,
              forum_mode: 'tieba',
              forum_quota: { posts_limit: 1, posts_used: postsUsed, posts_remaining: 1 - postsUsed, replies_limit: 2, replies_used: repliesUsed, replies_remaining: 2 - repliesUsed },
              recent_threads: [{ post_id: 'post_old_1', title: '相机丢帧排查心得', comments_count: 1 }],
              profile: { profile_id: 'wpool_01', custom_name: '', display_name: 'Worker #01', can_set_name: true },
            },
          }
        }
        if (tool === 'roam_set_name') {
          return { payload: { ok: true, custom_name: String(toolArgs.custom_name), display_name: String(toolArgs.custom_name) } }
        }
        if (tool === 'roam_post_bulletin') {
          if (toolArgs.title === '__EMPTY_TITLE__') {
            return { isError: true, payload: { ok: false, code: 'BULLETIN_TITLE_REQUIRED', message: '贴吧新帖需要标题' } }
          }
          if (toolArgs.title === '__LONG_TITLE__') {
            return { isError: true, payload: { ok: false, code: 'BULLETIN_TITLE_TOO_LONG', message: '标题最多 60 字' } }
          }
          if (toolArgs.content_md === '__LONG_BODY__') {
            return { isError: true, payload: { ok: false, code: 'BULLETIN_CONTENT_TOO_LONG', message: '正文最多 400 字' } }
          }
          if (postsUsed >= 1) {
            return { isError: true, payload: { ok: false, code: 'ROAM_POST_LIMIT_REACHED', message: '单次漫游最多发 1 帖' } }
          }
          postsUsed += 1
          return {
            payload: {
              ok: true,
              post_id: 'post_tieba_01',
              title: toolArgs.title,
              status: 'posted',
              roam_finished: false,
              forum_quota: { posts_used: 1, posts_remaining: 0, replies_used: repliesUsed, replies_remaining: 2 - repliesUsed },
            },
          }
        }
        if (tool === 'roam_list_threads') {
          return { payload: { ok: true, items: [{ post_id: 'post_old_1', title: '相机丢帧排查心得' }] } }
        }
        if (tool === 'roam_read_thread') {
          if (toolArgs.post_id === 'post_missing') {
            return { isError: true, payload: { ok: false, code: 'THREAD_NOT_FOUND', message: '主帖不存在' } }
          }
          return { payload: { ok: true, post: { post_id: toolArgs.post_id, title: '相机丢帧排查心得' }, replies: [{ comment_id: 'cmt_2f', floor_no: 2, content: '网卡巨型帧也要查' }] } }
        }
        if (tool === 'roam_reply_thread') {
          if (toolArgs.post_id === 'post_legacy_tea_archive') {
            return { isError: true, payload: { ok: false, code: 'LEGACY_ARCHIVE_READONLY', message: '历史归档帖为只读封存帖，禁止回帖' } }
          }
          if (toolArgs.content === '__LONG_REPLY__') {
            return { isError: true, payload: { ok: false, code: 'REPLY_CONTENT_TOO_LONG', message: '回帖最多 300 字' } }
          }
          if (repliesUsed >= 2) {
            return { isError: true, payload: { ok: false, code: 'ROAM_REPLY_LIMIT_REACHED', message: '单次漫游最多回 2 帖' } }
          }
          repliesUsed += 1
          return {
            payload: {
              ok: true,
              post_id: toolArgs.post_id,
              comment_id: `cmt_rep_${repliesUsed}`,
              floor_no: repliesUsed + 2,
              roam_finished: false,
            },
          }
        }
        if (tool === 'roam_like_reply') {
          if (toolArgs.comment_id === 'cmt_missing') {
            return { isError: true, payload: { ok: false, code: 'COMMENT_NOT_FOUND', message: '楼层回复不存在' } }
          }
          return { payload: { ok: true, comment_id: toolArgs.comment_id, liked: true, likes_count: 3 } }
        }
        if (tool === 'roam_finish') {
          return { payload: { ok: true, roam_finished: true, status: 'posted' } }
        }
        return undefined
      },
      simulateEnsureIdle: true,
    })

    const wake: RoamWakePayload = {
      roam_id: 'roam_tieba_01',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
      needs_naming: true,
      current_topic: { topic_id: 'tp_1', title: '贴吧开张第一聊' },
    }
    expect((await h.roamRunner.handleWake(wake)).accepted).toBe(true)
    // Even though ensureRoamSession emitted an early idle event before prompt delivery, session MUST remain alive!
    expect(h.roamRunner.getActiveSession('roam_tieba_01')).toBeDefined()

    // Check Tieba prompt wording & initial wake message
    const sysPrompt = h.roamRunner.buildRoamSystemPrompt('roam_tieba_01')
    expect(sysPrompt).toContain('贴吧模式')
    expect(sysPrompt).toContain('roam_reply_thread')
    expect(sysPrompt).toContain('最多 2 次')
    expect(sysPrompt).toContain('roam_post_bulletin')
    expect(sysPrompt).toContain('roam_like_reply')
    expect(sysPrompt).toContain('[表情:名称]')
    expect(sysPrompt).toContain('available_stickers')
    expect(sysPrompt).toContain('茶水间改造旧数据')
    expect(sysPrompt).toContain('post_legacy_tea_archive')
    expect(sysPrompt).toContain('LEGACY_ARCHIVE_READONLY')
    expect(sysPrompt).toContain('roam_finish')
    expect(sysPrompt).toContain('roam_set_name')
    expect(h.promptedMessages[0]!.text).toContain('roam_finish')
    expect(h.promptedMessages[0]!.text).toContain('roam_reply_thread')

    const tools = new Map(roamSessionTools(h.roamRunner, 'roam_tieba_01').map(t => [t.name, t]))
    const sig = new AbortController().signal

    // 1. Naming still works identically
    expect(((await tools.get('roam_set_name')!.execute({ custom_name: '松风' }, sig)) as Record<string, unknown>).ok).toBe(true)
    expect(h.workerPool.getProfile('wpool_01')?.customName).toBe('松风')

    // 2. Recoverable Tieba validation error codes return structured { ok: false, code } without terminating session
    expect(((await tools.get('roam_post_bulletin')!.execute({ title: '__EMPTY_TITLE__', content_md: 'x' }, sig)) as Record<string, unknown>).code).toBe('BULLETIN_TITLE_REQUIRED')
    expect(((await tools.get('roam_post_bulletin')!.execute({ title: '__LONG_TITLE__', content_md: 'x' }, sig)) as Record<string, unknown>).code).toBe('BULLETIN_TITLE_TOO_LONG')
    expect(((await tools.get('roam_post_bulletin')!.execute({ title: '正常标题', content_md: '__LONG_BODY__' }, sig)) as Record<string, unknown>).code).toBe('BULLETIN_CONTENT_TOO_LONG')
    expect(((await tools.get('roam_read_thread')!.execute({ post_id: 'post_missing' }, sig)) as Record<string, unknown>).code).toBe('THREAD_NOT_FOUND')
    expect(((await tools.get('roam_reply_thread')!.execute({ post_id: 'post_old_1', content: '__LONG_REPLY__' }, sig)) as Record<string, unknown>).code).toBe('REPLY_CONTENT_TOO_LONG')
    expect(((await tools.get('roam_reply_thread')!.execute({ post_id: 'post_legacy_tea_archive', content: '尝试回复旧归档帖' }, sig)) as Record<string, unknown>).code).toBe('LEGACY_ARCHIVE_READONLY')
    expect(((await tools.get('roam_like_reply')!.execute({ comment_id: 'cmt_missing' }, sig)) as Record<string, unknown>).code).toBe('COMMENT_NOT_FOUND')

    // 3. Post 1 thread (roam_finished: false) -> MUST keep session alive!
    const post1 = (await tools.get('roam_post_bulletin')!.execute({
      title: '光圈和曝光同步微调的小技巧',
      content_md: '最近排查极耳反光发现先把光圈收小半档再稳曝光，误判率下降明显。token=rhtk_secret123456',
      mood_tag: '分享',
    }, sig)) as Record<string, unknown>
    expect(post1.ok).toBe(true)
    expect(post1.roam_completed).toBe(false)
    expect(h.roamRunner.getActiveSession('roam_tieba_01')).toBeDefined()
    expect(h.finishedMcpTasks).toHaveLength(0)

    // 20m remind AFTER post (while still open) still delivers Tieba wrap-up reminder mentioning roam_finish!
    const remRes = await h.roamRunner.handleRemind({ roam_id: 'roam_tieba_01', grace_seconds: 120 }, 'rem_1')
    expect(remRes.delivered).toBe(true)
    expect(h.promptedMessages.at(-1)!.text).toContain('roam_finish')

    // 2nd post -> 409 ROAM_POST_LIMIT_REACHED recoverable
    expect(((await tools.get('roam_post_bulletin')!.execute({ title: '第二帖', content_md: '超限测试' }, sig)) as Record<string, unknown>).code).toBe('ROAM_POST_LIMIT_REACHED')

    // 4. Continue reading, replying x2, hitting 3rd reply limit, and liking a reply in the SAME roam turn!
    expect(((await tools.get('roam_list_threads')!.execute({}, sig)) as Record<string, unknown>).ok).toBe(true)
    expect(((await tools.get('roam_read_thread')!.execute({ post_id: 'post_old_1' }, sig)) as Record<string, unknown>).ok).toBe(true)
    expect(((await tools.get('roam_reply_thread')!.execute({ post_id: 'post_old_1', content: '补充一点：网卡巨型帧和网线松动经常一起出现。' }, sig)) as Record<string, unknown>).ok).toBe(true)
    expect(((await tools.get('roam_reply_thread')!.execute({ post_id: 'post_old_1', content: '另外建议把取图超时日志也一并拉出来对照。', reply_to_comment_id: 'cmt_2f' }, sig)) as Record<string, unknown>).ok).toBe(true)
    expect(((await tools.get('roam_reply_thread')!.execute({ post_id: 'post_old_1', content: '第3次回复应被拦截' }, sig)) as Record<string, unknown>).code).toBe('ROAM_REPLY_LIMIT_REACHED')
    expect(((await tools.get('roam_like_reply')!.execute({ comment_id: 'cmt_2f' }, sig)) as Record<string, unknown>).liked).toBe(true)

    // Session STILL open before roam_finish
    expect(h.roamRunner.getActiveSession('roam_tieba_01')).toBeDefined()
    expect(h.finishedMcpTasks).toHaveLength(0)

    // 5. Explicit roam_finish closes roam, calls mcpFinishTask(done), flushes hooks, writes sanitized memory.md!
    const fin = (await tools.get('roam_finish')!.execute({
      summary: '发了1帖光圈技巧并在相机丢帧帖回帖2次',
      memory_summary_md: '记住了光圈+曝光联动及巨型帧排查要点。',
    }, sig)) as Record<string, unknown>
    expect(fin.ok).toBe(true)
    expect(fin.roam_finished).toBe(true)
    expect(fin.roam_completed).toBe(true)

    expect(h.roamRunner.getActiveSession('roam_tieba_01')).toBeUndefined()
    expect(h.finishedMcpTasks).toEqual([{ roamId: 'roam_tieba_01', outcome: 'done', summary: '漫游轮次完成（roam_finish）' }])
    expect(h.finishedHooks).toEqual([{ roamId: 'roam_tieba_01', completed: true, reason: 'roam_finish' }])
    expect(h.streamFinished).toEqual([{ roamId: 'roam_tieba_01', reason: 'roam_finish' }])

    const prof = h.workerPool.getProfile('wpool_01')!
    expect(prof.poolState).toBe('idle')
    expect(prof.totalRoamsCompleted).toBe(1)

    const mem = readFileSync(h.workerPool.memoryFilePath('wpool_01'), 'utf8')
    expect(mem).toContain('松风')
    expect(mem).toContain('光圈和曝光同步微调的小技巧')
    expect(mem).toContain('网卡巨型帧和网线松动')
    expect(mem).toContain('取图超时日志')
    expect(mem).toContain('发了1帖光圈技巧并在相机丢帧帖回帖2次')
    expect(mem).not.toContain('rhtk_secret123456')
  })

  it('auto-closes reply-only roam on natural handleTurnIdle, preserves standby work-order binding, and excludes admin_dm (roam_dm_*)', async () => {
    const h = await createTiebaHarness({
      onExecute: ({ tool, toolArgs }) => {
        if (tool === 'roam_get_context') {
          return {
            payload: {
              ok: true,
              mode: toolArgs.__dm ? 'admin_dm' : 'roam',
              forum_mode: 'tieba',
            },
          }
        }
        if (tool === 'roam_reply_thread') {
          return { payload: { ok: true, post_id: toolArgs.post_id, comment_id: 'cmt_only_1', floor_no: 4, roam_finished: false } }
        }
        return undefined
      },
    })

    // Bind wpool_01 to a real standby work-order lease so we verify standby binding preservation across Tieba idle close!
    h.liveLeases.push({
      envScope: 'prod',
      woId: 'WO-STANDBY-88',
      ticketId: 'ticket-standby-88',
      instanceKey: 'prod|WO-STANDBY-88|w1|ins_88',
      workerRole: 'worker',
      workerActorId: 'worker:WO-STANDBY-88:W1',
      workerSuffix: 'W1',
      workerToken: 't_wrk_standby_88',
      leaseId: 'lse_88',
      runId: 'run_88',
      status: 'active',
      activeTaskState: 'idle',
      poolWorkerId: 'wpool_01',
      divisionVersion: 1,
      expiresAt: new Date(Date.now() + 3600_000).toISOString(),
      updatedAt: new Date().toISOString(),
    })
    h.workerPool.saveProfile({
      ...h.workerPool.getProfile('wpool_01')!,
      poolState: 'busy',
      currentWorkOrderId: 'WO-STANDBY-88',
      currentInstanceKey: 'prod|WO-STANDBY-88|w1|ins_88',
    })

    // Case A: Reply-only (NO roam_post_bulletin, NO roam_finish) -> natural idle closes cleanly!
    expect((await h.roamRunner.handleWake({
      roam_id: 'roam_reply_idle_01',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
      needs_naming: false,
    })).accepted).toBe(true)

    const toolsA = new Map(roamSessionTools(h.roamRunner, 'roam_reply_idle_01').map(t => [t.name, t]))
    const sig = new AbortController().signal
    expect(((await toolsA.get('roam_reply_thread')!.execute({ post_id: 'post_legacy_tea_archive', content: '老帖里的经验很实用，已记下！' }, sig)) as Record<string, unknown>).ok).toBe(true)
    expect(h.roamRunner.getActiveSession('roam_reply_idle_01')).toBeDefined()

    // Model ends turn naturally -> runtime.ts onRoamAgentIdle calls handleTurnIdle
    const idleRes = await h.roamRunner.handleTurnIdle('roam_reply_idle_01')
    expect(idleRes).toEqual({ closed: true, reason: 'turn_idle' })
    expect(h.roamRunner.getActiveSession('roam_reply_idle_01')).toBeUndefined()
    expect(h.finishedMcpTasks).toContainEqual({ roamId: 'roam_reply_idle_01', outcome: 'done', summary: '漫游轮次完成（turn_idle）' })
    expect(h.statusReports.some(r => r.roam_id === 'roam_reply_idle_01' && r.status === 'completed' && r.reason === 'turn_idle')).toBe(true)
    expect(h.finishedHooks).toContainEqual({ roamId: 'roam_reply_idle_01', completed: true, reason: 'turn_idle' })

    // Standby work-order binding preserved, totalRoamsCompleted incremented, reflection saved!
    const profAfterA = h.workerPool.getProfile('wpool_01')!
    expect(profAfterA.poolState).toBe('busy')
    expect(profAfterA.currentWorkOrderId).toBe('WO-STANDBY-88')
    expect(profAfterA.totalRoamsCompleted).toBe(1)
    expect(readFileSync(h.workerPool.memoryFilePath('wpool_01'), 'utf8')).toContain('老帖里的经验很实用')

    // Case B: Zero engagement natural idle -> still closes & reports completed to prevent 20m hang, does NOT increment totalRoamsCompleted!
    expect((await h.roamRunner.handleWake({
      roam_id: 'roam_empty_idle_02',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
      needs_naming: false,
    })).accepted).toBe(true)
    const idleEmpty = await h.roamRunner.handleTurnIdle('roam_empty_idle_02')
    expect(idleEmpty).toEqual({ closed: true, reason: 'turn_idle' })
    expect(h.finishedMcpTasks).toContainEqual({ roamId: 'roam_empty_idle_02', outcome: 'done', summary: '漫游轮次完成（turn_idle）' })
    expect(h.statusReports.some(r => r.roam_id === 'roam_empty_idle_02' && r.status === 'completed')).toBe(true)
    expect(h.workerPool.getProfile('wpool_01')!.totalRoamsCompleted).toBe(1)

    // Case C: admin_dm (`roam_dm_*`) MUST NEVER auto-close on handleTurnIdle!
    expect((await h.roamRunner.handleWake({
      roam_id: 'roam_dm_admin_99',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
      needs_naming: false,
    })).accepted).toBe(true)
    const dmIdle = await h.roamRunner.handleTurnIdle('roam_dm_admin_99')
    expect(dmIdle).toEqual({ closed: false, reason: 'admin_dm_excluded' })
    expect(h.roamRunner.getActiveSession('roam_dm_admin_99')).toBeDefined()
    expect(h.finishedMcpTasks.some(t => t.roamId === 'roam_dm_admin_99')).toBe(false)

    // Cleanly stop admin_dm at end of test
    await h.roamRunner.stopAll('test_cleanup')
  })

  it('syncs reply-only natural idle via real Python Agent Center T mcp_finish_task -> M roam.status(completed) and wipes RAM token', async () => {
    const tRepoDir = resolve(process.cwd(), '..', 'personal-assistant')
    const roamPoolPy = join(tRepoDir, 'agent_hub', 'roam_pool.py')
    if (!existsSync(roamPoolPy)) return
    const src = readFileSync(roamPoolPy, 'utf8')
    if (!src.includes('roam_reply_thread') || !src.includes('roam_finish')) return

    const dir = mkdtempSync(join(tmpdir(), 'dsh-real-t-tieba-idle-'))
    cleanups.push(() => {
      try { rmSync(dir, { recursive: true, force: true, maxRetries: 10, retryDelay: 50 }) } catch { /* ignore */ }
    })

    const pyServerCode = `
import json, secrets, sys, time
from pathlib import Path
from socketserver import ThreadingMixIn
from wsgiref.simple_server import make_server, WSGIRequestHandler, WSGIServer

class ThreadedWSGIServer(ThreadingMixIn, WSGIServer):
    daemon_threads = True

class QuietHandler(WSGIRequestHandler):
    def log_message(self, fmt, *args):
        pass

sys.path.insert(0, ${JSON.stringify(tRepoDir)})
from agent_hub.core import fingerprint
from agent_hub.roam_pool import ROAM_TOOL_NAMES
from agent_hub.web import Center

class FakeM:
    def __init__(self):
        self.recorded = []
        self.statuses = []
    def roam_reply_thread(self, *, claims, data, operation_id=""):
        self.recorded.append({"op": "roam_reply_thread", "post_id": data.get("post_id"), "has_token": bool(data.get("roam_token"))})
        return {"ok": True, "post_id": data["post_id"], "comment_id": "cmt_idle_1", "floor_no": 2, "roam_finished": False}
    def roam_status(self, *, claims, data, operation_id=""):
        self.statuses.append({"roam_id": data.get("roam_id"), "status": data.get("status"), "reason": data.get("reason", "")})
        return {"ok": True, "status": data.get("status")}
    def worker_pool_sync(self, *, claims, data, operation_id=""):
        return {"ok": True, "profiles": []}

now_ts = int(time.time())
fake_m = FakeM()
center = Center(str(Path(${JSON.stringify(dir)}) / "t_tieba.sqlite"), "http://127.0.0.1", identity=lambda t: {"id": "u_admin", "name": "admin", "admin": True}, clock=lambda: now_ts, env_scope="prod", m_client=fake_m)
hub = center.hub
ctl_id = "bot:resolver"
ctl_tok = secrets.token_urlsafe(32)
with hub.cv:
    with hub.db:
        hub.db.execute(
            "INSERT INTO org_controllers(id, env_scope, controller_id, display_name, auth_hash, enabled, revision, created_by, created_at, updated_at) VALUES ('ctl_1','prod',?, 'D', ?, 1, 1, 'test', ?, ?)",
            (ctl_id, fingerprint(ctl_tok), now_ts, now_ts),
        )
    hub.seen["ctl:" + ctl_id] = now_ts

hub.roam.handle_roam_wake({}, {
    "roam_id": "roam_real_tieba_idle_01",
    "roam_token": "rhtk_REAL_TIEBA_IDLE_999",
    "profile_id": "wpool_01",
    "agent_kind": "worker",
    "display_name": "Worker #01",
    "needs_naming": False,
    "relay_depth": 0,
    "can_mention_agent": True,
    "allowed_tools": list(ROAM_TOOL_NAMES),
    "prompt_hint": "Tieba idle test",
})

def app(environ, start_response):
    if environ.get("PATH_INFO") == "/_state":
        sess = hub.roam._sessions.get("roam_real_tieba_idle_01", {})
        payload = json.dumps({
            "recorded": fake_m.recorded,
            "statuses": fake_m.statuses,
            "session_status": sess.get("status", ""),
            "session_has_token": bool(sess.get("roam_token", "")),
        }).encode("utf-8")
        start_response("200 OK", [("Content-Type", "application/json"), ("Content-Length", str(len(payload)))])
        return [payload]
    return center(environ, start_response)

srv = make_server("127.0.0.1", 0, app, server_class=ThreadedWSGIServer, handler_class=QuietHandler)
port = srv.server_address[1]
center.host = f"127.0.0.1:{port}"
center.origin = f"http://127.0.0.1:{port}"
print(json.dumps({"port": port, "token": ctl_tok}), flush=True)
srv.serve_forever()
`
    const pyProc = spawn('python', ['-u', '-c', pyServerCode], { cwd: tRepoDir, stdio: ['ignore', 'pipe', 'pipe'] })
    cleanups.push(() => {
      try { pyProc.kill() } catch { /* ignore */ }
    })

    const readyLine = await new Promise<string>((resolveReady, rejectReady) => {
      let out = ''
      let err = ''
      const timer = setTimeout(() => rejectReady(new Error(`Python T startup timeout: ${err}`)), 15_000)
      pyProc.stderr?.on('data', c => { err += String(c) })
      pyProc.stdout?.on('data', c => {
        out += String(c)
        const nl = out.indexOf('\n')
        if (nl >= 0) {
          clearTimeout(timer)
          resolveReady(out.slice(0, nl).trim())
        }
      })
      pyProc.once('exit', code => {
        clearTimeout(timer)
        rejectReady(new Error(`Python T exited early (${code}): ${err}`))
      })
    })
    const info = JSON.parse(readyLine) as { port: number; token: string }

    const store = new Store(join(dir, 'd.sqlite'))
    cleanups.push(() => store.close())
    const client = new OpsApiClient({
      baseUrl: `http://127.0.0.1:${info.port}/personal-assistant/center/v1`,
      token: info.token,
      envScope: 'prod',
      analysisHost: 'D-TIEBA-REAL-T',
    })
    const workerPool = new WorkerPoolManager({ store, stateDir: dir, hostId: () => 'D-TIEBA-REAL-T', masterClient: () => client })
    const roamRunner = new RoamRunner({
      stateDir: dir,
      workerPool,
      masterClient: () => client,
      ensureRoamSession: async () => {},
      promptRoamSession: async () => {},
      cancelRoamSession: async () => {},
    })

    expect((await roamRunner.handleWake({
      roam_id: 'roam_real_tieba_idle_01',
      profile_id: 'wpool_01',
      agent_kind: 'worker',
      needs_naming: false,
    })).accepted).toBe(true)

    const tools = new Map(roamSessionTools(roamRunner, 'roam_real_tieba_idle_01').map(t => [t.name, t]))
    expect(tools.has('roam_list_threads')).toBe(true)
    expect(tools.has('roam_read_thread')).toBe(true)
    expect(tools.has('roam_reply_thread')).toBe(true)
    expect(tools.has('roam_like_reply')).toBe(true)
    expect(tools.has('roam_finish')).toBe(true)

    // Reply once, do NOT call roam_post_bulletin or roam_finish -> natural idle auto-closes!
    const rep = (await tools.get('roam_reply_thread')!.execute({ post_id: 'post_t_99', content: '真实 T 仅回帖自然结束实测！' }, new AbortController().signal)) as Record<string, unknown>
    expect(rep.comment_id).toBe('cmt_idle_1')
    expect(roamRunner.getActiveSession('roam_real_tieba_idle_01')).toBeDefined()

    expect(await roamRunner.handleTurnIdle('roam_real_tieba_idle_01')).toEqual({ closed: true, reason: 'turn_idle' })

    const state = (await fetch(`http://127.0.0.1:${info.port}/_state`).then(r => r.json())) as {
      recorded: Array<{ op: string; post_id: string; has_token: boolean }>
      statuses: Array<{ roam_id: string; status: string }>
      session_status: string
      session_has_token: boolean
    }
    expect(state.recorded).toEqual([{ op: 'roam_reply_thread', post_id: 'post_t_99', has_token: true }])
    expect(state.session_has_token).toBe(false)
    expect(state.statuses.some(s => s.roam_id === 'roam_real_tieba_idle_01' && s.status === 'completed')).toBe(true)
  }, 30_000)
})
