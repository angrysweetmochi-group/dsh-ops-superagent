/** Executor Session tools: internal ticket coordination + scoped ops-platform-v3, dynamic Hub/machine-auth, F2-compat, and cloud-host local F2 tools. */
import type { Agent } from '@deepseek-ai/dsh-agent'
import { z } from 'zod'
import { liveTicket, type EngineForExecutor, type Ticket } from '../../core/index.ts'
import type { LocalF2Router } from '../../ops/f2-local.ts'
import { readResource, type ResourceHost } from '../resources.ts'
import type { Store } from '../store.ts'
import { reportRelay, threadFollowedNotice } from '../notices.ts'
import type { Sessions } from '../sessions.ts'
import { f2LocalTools } from './f2-local.ts'
import { opsWorkerTools, type OpsWorkerToolsHost } from './ops-worker.ts'
import { readTool, tool, type Tool } from './tool.ts'

export interface ExecutorToolsHost {
  readonly engine: Pick<EngineForExecutor, 'report' | 'reply' | 'markUnrelated' | 'handback' | 'followForContext'>
  readonly store: Pick<Store, 'tickets' | 'replyStatus' | 'atomic'>
  readonly sessions: Pick<Sessions, 'relay' | 'notify'>
  readonly resources: ResourceHost
  readonly opsWorker?: OpsWorkerToolsHost
  readonly f2Local?: LocalF2Router
  sendReplies(): Promise<void>
}

export function executorTools(host: ExecutorToolsHost, ticket: Ticket, agent?: Agent): Tool[] {
  const ticketId = ticket.id
  const nativeOpsTools = host.opsWorker ? opsWorkerTools(host.opsWorker, ticket, agent) : []
  const boundLease = host.opsWorker?.leases.getByTicket(ticketId)
  const isKbSummary = boundLease?.workerRole === 'kb_summary' || host.opsWorker?.leases.modeOf(ticketId) === 'kb_summary'
  const localF2Tools = !isKbSummary && host.f2Local && host.f2Local.entry().active
    ? f2LocalTools(host.f2Local, agent)
    : []
  const coordinationTools: Tool[] = [
    readTool(
      'Read one page of a resource of this ticket that the resource parameter lists. Follow next_offset, and next_resource where a page names one.',
      true,
      (resource, offset, limit, signal) => readResource(host.resources, resource, offset, limit, ticketId, signal),
    ),
    ...(isKbSummary ? [] : [
      tool({
        name: 'orchestrator_thread_unrelated',
        description: 'Stop following an attached thread that is not about this ticket; its own threads cannot be dropped.',
        schema: z.object({
          thread: z.string().min(1).describe('The thread key, such as ops:WO-20261214-001.'),
          reason: z.string().trim().min(1).max(300).describe('One sentence on why the thread is not about this ticket.'),
        }).strict(),
        execute: async args => { host.engine.markUnrelated(ticketId, args.thread, args.reason); return { removed: true, thread: args.thread } },
      }),
      tool({
        name: 'orchestrator_thread_follow',
        description: 'Follow a related thread for context only.',
        schema: z.object({
          thread: z.string().describe('Thread key, such as ops:WO-20261214-002.'),
          reason: z.string().trim().min(1).max(300).describe('How it relates, in one sentence.'),
        }).strict(),
        execute: async args => host.store.atomic(() => {
          const at = args.thread.indexOf(':')
          if (at < 1 || at === args.thread.length - 1) throw new Error('A thread key is <source>:<id>, such as ops:WO-20261214-002')
          const followed = host.engine.followForContext(ticketId, { source: args.thread.slice(0, at), id: args.thread.slice(at + 1) })
          if (followed) host.sessions.notify(...threadFollowedNotice(ticketId, args.thread, args.reason))
          return { followed, thread: args.thread }
        }),
      }),
      tool({
        name: 'orchestrator_trigger_handback',
        description: 'Hand back a message that asks for work beyond this ticket or for another work order.',
        schema: z.object({
          trigger_id: z.string().min(1),
          reason: z.string().trim().min(1).max(300).describe('One sentence on what it asks for beyond this ticket.'),
        }).strict(),
        execute: async args => ({ trigger_id: args.trigger_id, queued: host.engine.handback(ticketId, args.trigger_id, args.reason) }),
      }),
    ]),
    tool({
      name: 'orchestrator_report',
      description: 'Internal status report to the orchestrator (progress, ready, blocked, failed, or dropped). Does NOT post to the work order; use ops_post_message to speak to engineers/machines.',
      schema: z.object({
        state: z.enum(['progress', 'ready', 'blocked', 'failed', 'dropped']),
        summary: z.string().min(1),
        human_action: z.string().trim().min(1).max(1000).nullish().describe('Optional concise internal note on what human action is awaited.'),
      }).strict(),
      execute: async args => {
        const current = host.store.tickets.get(ticketId)
        if (!current || !liveTicket(current)) throw new Error('Ticket ended; do not resume it')
        return host.store.atomic(() => {
          const report = {
            state: args.state,
            summary: args.summary,
            ...(args.human_action !== undefined ? { question: args.human_action } : {}),
          }
          const updated = host.engine.report(ticketId, report)
          const relay = reportRelay(updated, report)
          if (relay) host.sessions.relay(relay.id, relay.text)
          return { reported: true, notification: relay ? 'orchestrator' : 'internal_only' }
        })
      },
    }),
  ]
  return [...nativeOpsTools, ...localF2Tools, ...coordinationTools]
}
