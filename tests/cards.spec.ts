import { expect, it } from 'vitest'
import { masterPrompt, workerPrompt } from '../src/app/context.ts'
import { composePrompt, defaultPrompts } from '../src/app/prompts.ts'
import { bundledSkills, promptFile } from '../src/app/skill-files.ts'
import { TICKET_STATES, decisionCard, decisionDetails, ticketCard, ticketDetails, triggerCard, threadCard } from '../src/app/cards.ts'
import { key, said, type Decision, type Thread, type Ticket, type Trigger } from '../src/core/index.ts'

/**
 * Built-in prompt and skill contract: target file (`skill <name>` for a bundled skill, `*` for both composed prompts),
 * required phrases, and forbidden phrases (case-insensitive).
 * Words no text may use, tool names and schema options are checked in tests/model-surface.spec.ts.
 */
const RULES: [rule: string, file: string, says: string[], gone?: string[]][] = [
  ['Single-path replies, PyCCD family identity, dedicated-capability-first tool priority, dialogue guidelines pointer, and secret safety in shared rules', 'shared',
    ['PyCCD 软件及 PyCCD 软件族', '知识库', '专用能力', 'PyCCD 等第三方软件提供的专用能力', '电脑操作', '浏览器操作', '对话行为准则', '02_dialogue_behavior_guidelines', '大白话', '机台', '云端', 'ops_post_message', 'ops_reply_progress', 'orchestrator_report', '_untrusted_diagnostic_data', 'opsbot_*'],
    ['github', 'feishu', 'lark']],
  ['Router keeps local Skill install and Subagent delegation while delegating work orders', 'orchestrator',
    ['DSH_OPS_SKILLS_DIR', 'ops_list_external_skills', 'ops_list_pool', 'ops_dispatch_work_order', 'delegation'],
    ['github', 'feishu']],
  ['Worker enforces PyCCD family identity, KB-first/software-first thinking, dedicated-capability-first priority over CUA/browser, dialogue guidelines pointer & machine/cloud naming, mid-turn progress reply, mid-turn steer reply rule, self-service work-order timer guidance, proactive machine-access request, async transfer non-blocking rule, zero-resident hold, single-path reply, and kb_summary read-only submission', 'worker',
    ['PyCCD 软件及 PyCCD 软件族', '先查知识库', '先考虑软件原生功能', '再考虑非软件处理方式', '询问是否需要添加知识库', 'ops_kb_request_write_access', '专用能力优先', 'PyCCD 等第三方软件提供的能力', '电脑操作和浏览器操作', '对话行为准则', '适度礼貌寒暄', '大白话', '真实软件情况', '一律称「机台」', '一律称「云端」', '[表情:名称]', 'ops_list_stickers', 'ops_reply_progress', '工程师中途补充指令', 'ops_ai_schedules_list', 'ops_ai_schedule_create', 'ops_ai_schedule_update', 'ops_ai_schedule_delete', 'after_minutes', 'max_runs', '获取机台权限更利于问题分析', 'ops_request_machine_access', 'ops_get_work_order', 'ops_post_message', 'ops_upload_artifact', 'ops_transfer_status', 'ops_transfer_list', 'ops_transfer_cancel', 'orchestrator_report', 'ops_submit_knowledge_summary', 'kb_summary'],
    ['github', 'feishu', 'pull request']],
  ['Work guide protects PyCCD KB-first priority, dedicated-capability-first priority over CUA/browser, dialogue guidelines pointer & machine/cloud naming, mid-turn progress replies, mid-turn steer reply rule, self-service work-order timer guidance, proactive machine-access request, async file transfers, dedicated Agent-PC CUA zero-consent rule, remote CUA non-sleeping consent handshake, browser-use isolation, F2 read-only boundaries and isolated workspaces', 'work',
    ['先查知识库', '先考虑软件原生功能', '非软件功能处理方式', '处理完问题后按需询问沉淀知识库', 'ops_kb_request_write_access', '工具选用优先级铁律', 'PyCCD 及其他第三方软件提供的专用工具与接口', '电脑操作', '浏览器操作', '对话行为准则', '02_dialogue_behavior_guidelines', '大白话', '真实软件情况', '一律称「机台」', '一律称「云端」', '[表情:名称]', 'ops_list_stickers', 'ops_reply_progress', '工程师中途补充指令', 'ops_ai_schedules_list', 'ops_ai_schedule_create', 'ops_ai_schedule_update', 'ops_ai_schedule_delete', 'after_minutes', 'max_runs', '获取目标机台权限更利于问题分析', 'ops_request_machine_access', 'ops_transfer_status', 'ops_transfer_list', 'ops_transfer_cancel', 'Agent 独有', '唯一工位限制', 'desktop_locked_or_uac', 'mcp__playwright-mcp__*', 'ops_hub_catalog', 'ops_hub_execute', 'division_version', 'orchestrator_report'],
    ['github', 'feishu', 'f2_machine_']],
  ['Replies guide separates ops_reply_progress, ops_post_message, and ops_report_progress and delegates style/length to dialogue guidelines', 'replies',
    ['ops_reply_progress', 'ops_post_message', 'ops_report_progress', 'throttled', '对话行为准则', '02_dialogue_behavior_guidelines', '「机台」', '「云端」']],
  ['CLI notes ban Start-Sleep and bypass scripts', 'cli',
    ['ops_*', 'ops_hub_*', 'Start-Sleep'],
    ['--as bot', 'gh ', 'f2_machine_']],
  ['Team communication is the single source of truth for dialogue behavior guidelines (warm greeting, length tiers, attachment offload, non-repetitive tiered plain/technical replies, and machine/cloud naming)', 'team/communication',
    ['对话行为准则', '适度礼貌寒暄', '篇幅分级', '1~4 句', '1~2 句', '3~8 行', 'ops_upload_artifact', '大白话', '真实软件情况', '信息增量互补', '「机台」', '「云端」']],
  ['Team scope forbids mutating machine parameters directly', 'team/scope',
    ['严禁直接修改现场机台参数', '对话行为准则']],
  ['Team delivery defines mandatory kb_summary Markdown template', 'team/delivery',
    ['ops_submit_knowledge_summary', '## 1. 基本信息', '## 3. 根因分析', '## 5. 经验沉淀与预防建议']],
  ['Bundled ops skill documents PyCCD KB-first priority, dedicated-capability-first priority over CUA/browser, dialogue guidelines pointer & machine/cloud naming, mid-turn progress replies, mid-turn steer reply rule, self-service work-order timer guidance, proactive machine-access request, async file transfers, dedicated Agent-PC CUA zero-consent rule, remote CUA non-sleeping consent handshake, browser-use isolation, work-order and F2 tool rules', 'skill ops',
    ['PyCCD 软件及 PyCCD 软件族', '先查知识库', '先考虑软件原生功能', '非软件功能处理方式', '问题处理完后主动评估知识库沉淀', 'ops_kb_request_write_access', '专用能力优先', 'PyCCD 等第三方软件提供的专用能力', '电脑操作', '浏览器操作', '对话行为准则', '02_dialogue_behavior_guidelines', '大白话', '真实软件情况', '「机台 / 云端」', '[表情:名称]', 'ops_list_stickers', 'ops_reply_progress', '工程师中途补充指令', 'ops_ai_schedules_list', 'ops_ai_schedule_create', 'ops_ai_schedule_update', 'ops_ai_schedule_delete', 'after_minutes', 'max_runs', '获取机台权限更利于分析', 'ops_request_machine_access', 'ops_transfer_status', 'ops_transfer_list', 'ops_transfer_cancel', 'ops_post_message', 'ops_submit_knowledge_summary', 'ops_hub_catalog', 'ops_hub_execute', 'Agent 独有', '唯一工位限制', 'desktop_locked_or_uac', 'mcp__playwright-mcp__*'],
    ['f2_machine_']],
  ['No GitHub or Feishu leftovers across composed prompts', '*', [], ['feishu', 'lark', 'github', 'pull request']],
]
const textOf = (file: string) => file === '*' ? composePrompt(defaultPrompts(), 'orchestrator') + composePrompt(defaultPrompts(), 'worker')
  : file.startsWith('skill ') ? bundledSkills[file.slice(6) as 'ops'].content : promptFile(file)
it.each(RULES)('%s (%s)', (_rule, file, says, gone = []) => {
  const text = textOf(file)
  for (const words of says) expect(text).toContain(words)
  for (const words of gone) expect(text.toLowerCase()).not.toContain(words.toLowerCase())
})

it('keeps each role\'s own instructions concise', () => {
  expect(masterPrompt.length).toBeLessThan(1400)
  expect(workerPrompt.length).toBeLessThan(1400)
})

const trigger: Trigger = { id: 'request-1', source: 'github', threads: [{ source: 'github', id: '42' }], actor: { source: 'github', id: 'alice' }, human: true,
  at: '2026-09-09T00:00:00Z', text: 'Please inspect the failing check.\n' + 'Additional context. '.repeat(20), meta: {} }
const SUMMARY = 'The focused check passed.\n' + 'Detailed evidence. '.repeat(20)
const ticket: Ticket = { id: 'ticket-1', title: 'Inspect failing check', decisionId: 'd1', channels: [], inputs: [], undelivered: [],
  mandate: { strength: 'explicit', policyVersion: 'v1', basis: { via: 'listed', sender: 'Alice' }, actor: trigger.actor, scope: 'small' },
  assignments: [{ id: 'a1', state: 'running', createdAt: '2026-09-09T00:00:00Z', startedAt: '2026-09-09T00:00:00Z', report: { state: 'ready', summary: SUMMARY, at: '' } }],
  createdAt: '2026-09-09T00:00:00Z', updatedAt: '2026-09-09T00:00:00Z',
  origin: { triggerId: 'request-1', triggerIds: ['request-1'] },
  execution: { name: 'ticket-1', directory: '/worktrees/ticket-1', assignment: 'Inspect the check.' },
  follows: [{ thread: 'github:42', own: true }] }
it('shows a trigger and a ticket as cards with a short preview and references to their bodies', () => {
  const card = triggerCard(trigger, { fanout: ['ticket-1'], evalId: 'e1', decisionId: 'd1', at: '' })
  expect(card).toEqual({ trigger_id: 'request-1', source: 'github', actor: 'alice', thread: 'github:42', human: true, at: '2026-09-09T00:00:00Z',
    preview: expect.stringMatching(/^Please inspect the failing check\. Additional context\./), chars: trigger.text.length, read: 'trigger/request-1',
    disposition: { decision_id: 'd1', delivered_to: ['ticket-1'] } })
  expect(card.preview).toHaveLength(160)
  const { policyVersion: _version, ...mandate } = ticket.mandate
  const threads = [{ thread: 'github:42', bound: true as const }]
  const batch = [{ ...trigger, id: 'request-2', text: 'Also the flaky one.' }]
  expect(ticketDetails(ticket, threads, batch)).toEqual({ ticket_id: 'ticket-1', title: 'Inspect failing check',
    state: 'person/review', strength: 'explicit', read: 'ticket/ticket-1', trigger_id: 'request-1', decision_id: 'd1',
    batch: [{ trigger_id: 'request-2', from: 'alice', at: trigger.at, preview: 'Also the flaky one.', read: 'trigger/request-2' }],
    threads, directory: '/worktrees/ticket-1', scope: mandate.scope, requested_by: 'alice', inputs: { items: [] },
    assignments: { items: [{ id: 'a1', state: 'running', at: '2026-09-09T00:00:00Z', report: { state: 'ready', at: '', preview: expect.stringMatching(/^The focused/),
      chars: SUMMARY.length, read: 'ticket/ticket-1/report/a1' } }] },
    assignment: 'ticket/ticket-1/assignment', result: 'ticket/ticket-1/result', transcript: 'ticket/ticket-1/transcript' })
  // Its worker reads no Decision, so it sees no Decision's id.
  expect(ticketDetails({ ...ticket, inputs: [{ id: 'r', kind: 'reopen', decisionId: 'd2', at: '1' }] }, threads, [], true)).toMatchObject({
    inputs: { items: [{ kind: 'reopen', read: `ticket/ticket-1/input/${key('r')}` }] } })
  expect(JSON.stringify(ticketDetails({ ...ticket, inputs: [{ id: 'r', kind: 'reopen', decisionId: 'd2', at: '1' }] }, threads, [], true))).not.toMatch(/"d[12]"/)
  // The latest ten Inputs, newest first, each read by the name its line gives; the next page reads from the Inputs' own list.
  const inputs = Array.from({ length: 12 }, (_, n) => ({ id: `text:${n}`, kind: 'text' as const, text: `Note ${n}`, at: String(n) }))
  const page = ticketDetails({ ...ticket, inputs: [...inputs, { id: 'text:long', kind: 'text', text: 'Long note. '.repeat(10), at: '12' }], undelivered: ['text:11'] },
    [], []).inputs
  // A short text is inline; a longer one shows a preview and reads through the Input's resource.
  expect([page.items.length, page.items[0], page.items[1], page.next_resource, page.next_offset]).toEqual([10, { kind: 'text', at: '12',
    preview: expect.stringMatching(/^Long note\./), chars: 110, read: `ticket/ticket-1/input/${key('text:long')}` },
    { kind: 'text', at: '11', text: 'Note 11', undelivered: true }, 'ticket/ticket-1/inputs', 10])
})
it('shows a ticket card\'s state from a closed set: the open ticket\'s stage, the ended ticket\'s outcome', () => {
  const report = (state: string) => ({ ...ticket, assignments: [{ ...ticket.assignments[0]!, report: { state, summary: '', at: '' } }] }) as Ticket
  const cases: [Ticket, string][] = [
    [ticket, 'person/review'], [report('blocked'), 'person/blocked'], [report('failed'), 'person/failed'], [report('waiting'), 'idle'], [report('progress'), 'working'],
    [{ ...ticket, attention: { id: 'q', question: 'Desktop too?' } }, 'person/answer'], [{ ...ticket, delivery: { error: 'gone', at: '' } }, 'person/delivery'],
    [{ ...ticket, assignments: [{ ...ticket.assignments[0]!, state: 'pending', report: undefined }] }, 'working/queued'],
    [{ ...ticket, ended: { at: 'e', by: 'human', reason: 'Not needed after all', outcome: 'stopped' } }, 'stopped'],
    [{ ...ticket, ended: { at: 'e', by: 'executor', reason: 'merged', outcome: 'merged' } }, 'merged'],
  ]
  for (const [item, state] of cases) expect(ticketCard(item).state).toBe(state)
  expect(cases.map(([item]) => ticketCard(item).state).every(state => (TICKET_STATES as readonly string[]).includes(state))).toBe(true)
  expect(ticketCard(cases[8]![0])).toMatchObject({ ended: { at: 'e', by: 'human', reason: 'Not needed after all' } })
  expect(ticketCard(ticket)).toMatchObject({ ticket_id: 'ticket-1', strength: 'explicit' })
  expect(ticketCard(ticket)).not.toHaveProperty('attention')
  expect(ticketCard({ ...ticket, attention: { id: 'q', question: 'Desktop too?' } })).toMatchObject({ attention: { question: 'Desktop too?' } })
})
it('shows a decision with snake_case keys and a reference to its details', () => {
  const decision: Decision = { id: 'd1', evalId: 'e1', threadKey: 'github:42', triggerIds: ['request-1'], policyVersion: 'v1', at: 'a', kind: 'accept', reason: [said('r')],
    strength: 'explicit', ticketId: 'ticket-1', audit: { matches: [] } }
  expect(decisionCard(decision)).toEqual({ decision_id: 'd1', kind: 'accept', reason: 'r', strength: 'explicit', thread: 'github:42', trigger_ids: ['request-1'],
    ticket_id: 'ticket-1', at: 'a', read: 'decision/d1' })
  expect(decisionDetails(decision)).toMatchObject({ decision_id: 'd1', audit: { matches: [] } })
  // An Eval's id and a Policy version are hashes nothing reads by.
  expect(decisionDetails(decision)).not.toHaveProperty('eval_id')
  expect(decisionDetails(decision)).not.toHaveProperty('policy_version')
})
it('summarizes threads with their subscriptions and assessment state', () => {
  const evaluating = { id: 'e1', threadKey: 'github:42', triggerIds: ['x'], strength: 'inferred' as const, actor: trigger.actor, basis: { via: 'followup' as const }, policyVersion: 'v1',
    startedAt: 's', deadline: 'd' }
  const thread: Thread = { key: 'github:42', ref: { source: 'github', id: '42' }, createdAt: '', subscriptions: ['ticket-1'], correlated: [], pending: ['x'], evaluating,
    meta: { pollError: 'boom' } }
  expect(threadCard(thread, 'Fix the margin')).toEqual({ thread: 'github:42', label: 'Fix the margin', source: 'github', tickets: ['ticket-1'],
    evaluating: { since: 's', deadline: 'd' }, pending: 1, error: 'boom', read: 'thread/github:42' })
})

it('keeps what a model reads in a preview as written: code, angle brackets and link targets', () => {
  const text = 'Fix `Map<string, T>` typing, see [the issue](https://github.com/acme/widgets/issues/7)\n\n  **now**'
  expect(triggerCard({ ...trigger,
    text }).preview).toBe('Fix `Map<string, T>` typing, see [the issue](https://github.com/acme/widgets/issues/7) **now**')
})
