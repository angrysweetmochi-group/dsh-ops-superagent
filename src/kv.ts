/**
 * Typed key-value store keys and key families grouped by the single component that owns and writes each family.
 */
import type { PromptVersion } from './app/prompts.ts'
import type { SettingsVersion } from './app/store.ts'
import type { SettingsSave } from './policy.ts'

/** Current machine authorization hold bound strictly to one Worker instance & run. */
export interface PersistedMachineHold {
  holdId: string
  holdRevision: number
  machine: string
  machineLabel?: string
  appId?: string
  permissions: string[]
  machineInstanceRevision?: string
  machineCatalogRevision?: string
}

/** Durable local task queue item written BEFORE advancing SSE/WS cursors. */
export interface PersistedTaskQueueItem {
  eventId: string
  taskRef: string
  taskRevision: number
  triggerReason: string
  actorId: string
  instanceId: string
  runId: string
  workOrderId: string
  parentTaskRef?: string
  requestId?: string
  decision?: 'approved' | 'rejected'
  holdId?: string | null
  holdRevision?: number
  enqueuedAt: string
  state: 'queued' | 'claimed' | 'waiting_approval' | 'done' | 'failed' | 'deferred' | 'expired'
}

/** Shared three-party operation lifecycle state (P0-04). */
export type OperationStatus =
  | 'described'
  | 'in_flight'
  | 'pending_approval'
  | 'queued'
  | 'running'
  | 'succeeded'
  | 'failed'
  | 'unknown'
  | 'unavailable'

export type OperationTerminalReason = 'failed' | 'cancelled' | 'expired'

/** Structured task event persisted before local Ticket/workspace finishes initializing (order-independent recovery). */
export interface PersistedEarlyTaskEvent {
  eventId: string
  envScope: 'prod' | 'demo'
  workOrderId: string
  actorId?: string
  targetWorkerId?: string
  instanceId?: string
  runId?: string
  bindingRevision?: number
  runRevision?: number
  leaseRevision?: number
  taskRef: string
  taskRevision: number
  triggerReason: string
  parentTaskRef?: string
  requestId?: string
  decision?: 'approved' | 'rejected'
  holdId?: string | null
  holdRevision?: number
  decisionNote?: string
  senderName?: string
  senderType?: string
  text?: string
  seq?: number
  receivedAt: string
}

/** Tracks an in-flight, queued, running, unknown, or terminal `operation_id` (P0-04). */
export interface PersistedOperationRecord {
  operationId: string
  taskRef: string
  taskRevision: number
  releaseId: string
  tool: string
  source: 'order' | 'machine' | 'market'
  catalogRevision: string
  argsDigest: string
  machine?: string
  holdId?: string | null
  holdRevision?: number
  jobId?: string
  status: OperationStatus
  terminalReason?: OperationTerminalReason
  receiptId?: string
  resultRef?: string
  requestId?: string
  errorCode?: string
  errorMessage?: string
  lastQueriedAt?: string
  updatedAt: string
}

/** Recorded when legacy `ops-wo-lease:<woId>` cache cannot be unambiguously mapped to one `(actor, run, lease)`. */
export interface LegacyMigrationConflict {
  woId: string
  reason: string
  preservedTicketId?: string
  detectedAt: string
  legacySnapshot: {
    workerActorId?: string
    runId?: string
    leaseId?: string
    workerRole?: string
  }
}

/** Persisted single-instance Worker lease record managed by WorkerLeaseManager. */
export interface PersistedWorkerLease {
  /** Composite durable key: `<envScope>|<woId>|<actorId>|<instanceId|pending:...|legacy:...>` */
  instanceKey?: string
  envScope?: 'prod' | 'demo'
  woId: string
  ticketId: string
  leaseId: string
  leaseRevision?: number
  workerActorId: string
  workerSuffix: string
  workerDisplayName: string
  runId: string
  runRevision?: number
  roundNo?: number
  workerToken: string
  workerRole: 'worker' | 'kb_summary'
  divisionVersion: number
  /** v1.1 unified protocol binding state; `instanceId` is strictly server-issued (never synthesized locally). */
  protocolMode?: 'v1.1' | 'legacy'
  bindingStatus?: 'bound' | 'pending_binding' | 'legacy'
  agentId?: string
  instanceId?: string
  templateId?: string
  templateRevision?: number
  bindingRevision?: number
  policyRevision?: number
  /** Per-instance dynamic machine authorization hold & catalog snapshot (never shared across instances/restarts). */
  activeHold?: PersistedMachineHold | null
  holdRevision?: number
  catalogRevision?: string
  /** Per-instance v1.1 task execution state. */
  activeTaskRef?: string
  activeTaskRevision?: number
  activeTaskState?: 'idle' | 'queued' | 'claimed' | 'waiting_approval' | 'done' | 'failed'
  pendingApprovalRequestId?: string
  pendingApprovalTaskRef?: string
  status: 'active' | 'paused' | 'stopped' | 'completed' | 'revoked'
  adminOverrideStopped?: boolean
  removedFromOrder?: boolean
  expiresAt: string
  updatedAt: string
}

export type Key<V> = string & { readonly __value?: V }
export type Family<V, A extends unknown[]> = ((...name: A) => Key<V>) & { readonly prefix: string }
export const record = <V>(key: string) => key as Key<V>
export function family<V, A extends unknown[] = [string]>(prefix: string, format = (...name: A) => name.join(':')): Family<V, A> {
  return Object.assign((...name: A) => `${prefix}${format(...name)}` as Key<V>, { prefix })
}

export const KV = {
  /** Store: current database schema version. */
  store: { schema: record<number>('schema') },
  /** Settings: current revision, per-block revision, and saved settings snapshots. */
  settings: {
    revision: record<number>('settings-revision'),
    block: family<number, [block: SettingsSave]>('settings-block-revision:'),
    version: family<SettingsVersion, [revision: number]>('settings-version:'),
  },
  /** Prompts: current revision and saved prompt versions. */
  prompts: {
    revision: record<number>('prompt-revision'),
    version: family<PromptVersion, [revision: number]>('prompt-version:'),
    builtIn: family<string, [base: string]>('prompt-built-in:'),
  },
  /** Runtime: the main Session's ID. */
  runtime: { masterId: record<string>('master-id') },
  /** Sessions: prompt revisions each Session has worked under. */
  sessions: { prompts: family<number[], [session: string]>('session-prompts:') },
  /** Legacy schema-11 queue migration keys (retained for clean DB migration). */
  queues: {
    relays: record<{ id: string; text: string }[]>('relay-queue'),
    unsubscribed: record<string[]>('subscription-results'),
    prompts: record<number | null>('prompt-notification'),
    settings: record<number | null>('settings-notification'),
  },
  /** Per-Source resolved display names. */
  sources: { labels: family<Record<string, string>, [source: string]>('source-labels:') },
  /** Ops Work-Order Source & WorkerLeaseManager durable state. */
  ops: {
    /** Composite per-instance keys (envScope + woId + actorId + instanceId). */
    leaseByKey: family<PersistedWorkerLease, [instanceKey: string]>('ops-inst-lease:'),
    instanceKeyByTicket: family<string, [ticketId: string]>('ops-ticket-inst:'),
    lastSeqByInstance: family<number, [instanceKey: string]>('ops-inst-seq:'),
    holdCheckpointedByInstance: family<string, [instanceKey: string]>('ops-inst-hold-cp:'),
    pendingWorkspaceCleanupByTicket: family<string, [ticketId: string]>('ops-ticket-cleanup:'),
    taskInboxByInstance: family<PersistedTaskQueueItem[], [instanceKey: string]>('ops-inst-tasks:'),
    earlyTasksByWo: family<PersistedEarlyTaskEvent[], [woKey: string]>('ops-early-tasks:'),
    processedEventsByInstance: family<string[], [instanceKey: string]>('ops-inst-events:'),
    operationsByInstance: family<Record<string, PersistedOperationRecord>, [instanceKey: string]>('ops-inst-ops:'),
    legacyMigrationConflictByWo: family<LegacyMigrationConflict, [woId: string]>('ops-legacy-conflict:'),
    /** Legacy single-per-work-order keys (retained for safe migration & read-only trace). */
    ticketByWo: family<string, [woId: string]>('ops-wo-ticket:'),
    woByTicket: family<string, [ticketId: string]>('ops-ticket-wo:'),
    leaseByWo: family<PersistedWorkerLease, [woId: string]>('ops-wo-lease:'),
    modeByTicket: family<'work' | 'kb_summary', [ticketId: string]>('ops-ticket-mode:'),
    lastSeqByWo: family<number, [woId: string]>('ops-wo-seq:'),
    lastEventId: record<number>('ops-sse-last-event-id'),
    wsLastEventId: record<number>('ops-ws-last-event-id'),
    holdCheckpointedByWo: family<string, [woId: string]>('ops-wo-hold-cp:'),
    activeArchiveJobByWo: family<string, [woId: string]>('ops-wo-active-archive:'),
    pendingWorkspaceCleanupByWo: family<string, [woId: string]>('ops-wo-pending-cleanup:'),
    kbCompletedByJob: family<string, [jobId: string]>('ops-kb-done:'),
  },
}
