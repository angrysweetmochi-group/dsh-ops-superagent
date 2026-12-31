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
  /** Authoritative CM-005 grant change sequence (`grant_revision`), mirrored into `holdRevision` for monotonic ordering. */
  grantRevision?: number
  /** Distinguishes CM-005 dynamic per-machine grants (`cm005_dynamic`) from legacy/inherited-scope tier grants (`legacy`). */
  grantMode?: 'cm005_dynamic' | 'legacy'
  /** Authoritative grant state from T (`authorized`, `confirming`, `active`, etc.). */
  grantState?: string
  /** Authoritative T -> F2 sync status (`synced`, `pending`, etc.). */
  syncState?: string
  /** Migrated legacy read-only scope preserved by T (`inherited_scope`, e.g. `read_only`). */
  inheritedScope?: string
  requestId?: string
  /** Canonical M machine identifier (`machine_key`); `machine` mirrors this for backward compatibility. */
  machineKey?: string
  machine: string
  machineLabel?: string
  appId?: string
  permissions: string[]
  status?: string
  activationState?: 'none' | 'provisioning' | 'active' | 'paused'
  machineInstanceRevision?: string
  machineCatalogRevision?: string
}

/** Durable local task queue item written BEFORE advancing SSE/WS cursors (3-stage accounting: inbox -> claimed -> dispatched). */
export interface PersistedTaskQueueItem {
  eventId: string
  deliveryId?: string
  deliverySeq?: number
  taskRef: string
  taskRevision: number
  triggerReason: string
  actorId: string
  instanceId: string
  runId: string
  workOrderId: string
  parentTaskRef?: string
  sourceRequestId?: string
  requestId?: string
  decision?: 'approved' | 'rejected'
  holdId?: string | null
  holdRevision?: number
  decisionNote?: string
  machineAuth?: Record<string, unknown>
  wakeupGuidance?: string
  softwareJob?: Record<string, unknown>
  senderId?: string
  senderName?: string
  senderType?: string
  text?: string
  seq?: number
  triggerMessageId?: string
  createdAt?: string
  bindingRevision?: number
  runRevision?: number
  leaseRevision?: number
  enqueuedAt: string
  /**
   * 3-stage durable task accounting (21-01 / 21-07):
   * - `inbox` (legacy alias `queued`): durably persisted before channel cursor advance; NOT yet claimed on Center
   * - `claimed`: claimed on Center (`claim_task` succeeded); NOT yet handed to executor (recoverable across restart/workspace delay)
   * - `dispatched`: handed to executor (`deliverDirect` confirmed durably persisted & linked via `executorTriggerId`)
   * - `pending_verification`: context anchor missing (`trigger_message_unavailable`) or awaiting Center verification; does NOT advance cursor
   * - `waiting_approval` / `absorbed` / `done` / `failed` / `deferred` / `expired`: sealed / terminal states
   */
  state: 'queued' | 'inbox' | 'claimed' | 'dispatched' | 'pending_verification' | 'waiting_approval' | 'absorbed' | 'done' | 'failed' | 'deferred' | 'expired'
  claimedAt?: string
  dispatchedAt?: string
  executorTriggerId?: string
  pendingContextCursor?: string
  unavailableReason?: string
  lastAttemptAt?: string
  lastError?: string
}

/** Pending command ACK awaiting server confirmation (21-02: never mark acked before M confirms). */
export interface PersistedPendingControlAck {
  commandId: string
  runId: string
  status: 'paused' | 'stopped'
  done_summary: string
  current_progress: string
  remaining_items: string
  blockers: string
  suggestion: string
  ask_division: boolean
  attempts: number
  lastError?: string
  updatedAt: string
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
  deliveryId?: string
  deliverySeq?: number
  envScope: 'prod' | 'demo'
  workOrderId: string
  controllerId?: string
  actorId?: string
  targetWorkerId?: string
  instanceId?: string
  runId?: string
  leaseId?: string
  bindingRevision?: number
  runRevision?: number
  leaseRevision?: number
  taskRef: string
  taskRevision: number
  triggerReason: string
  parentTaskRef?: string
  sourceRequestId?: string
  requestId?: string
  decision?: 'approved' | 'rejected'
  holdId?: string | null
  holdRevision?: number
  decisionNote?: string
  machineAuth?: Record<string, unknown>
  wakeupGuidance?: string
  softwareJob?: Record<string, unknown>
  senderId?: string
  senderName?: string
  senderType?: string
  text?: string
  seq?: number
  triggerMessageId?: string
  createdAt?: string
  receivedAt: string
}

/** Tracks an in-flight, queued, running, unknown, or terminal `operation_id` (P0-04 / 21-05). */
export interface PersistedOperationRecord {
  operationId: string
  taskRef: string
  taskRevision: number
  releaseId: string
  tool: string
  source: 'order' | 'machine' | 'market'
  catalogRevision: string
  argsDigest: string
  requestSummary?: string
  machine?: string
  holdId?: string | null
  holdRevision?: number
  jobId?: string
  status: OperationStatus
  stopPolling?: boolean
  inProgress?: boolean
  retryAfterMs?: number
  reason?: string
  terminalReason?: OperationTerminalReason
  receiptId?: string
  batchId?: string
  receiptState?: string
  resultRef?: string
  attachedItems?: Array<Record<string, unknown>>
  displayMessage?: string
  approvalKind?: 'machine_auth' | 'upload_proposal'
  proposalId?: string
  f2ProposalId?: string
  requestId?: string
  errorCode?: string
  errorMessage?: string
  lastQueriedAt?: string
  updatedAt: string
}

/** Persisted >4 GiB local file upload proposal so approvals resume with the exact frozen source & proposal_id. */
export interface PersistedLocalUploadProposal {
  proposalId: string
  woId: string
  runId: string
  taskRef?: string
  filePath: string
  filename: string
  totalBytes: number
  sha256: string
  mtimeMs: number
  artifactRole?: string
  sourceBatchId?: string
  compareLabel?: string
  note?: string
  category?: string
  postToChat?: boolean
  status: 'pending_approval' | 'uploading' | 'unknown' | 'succeeded' | 'rejected' | 'expired' | 'invalidated' | 'consumed'
  reason?: string
  uploadId?: string
  batchId?: string
  lastError?: string
  updatedAt: string
}

/** Durable per-instance minimal `@`-mention fallback tracker (3rd unanswered `@` bypasses stuck rules & resets strategy). */
export interface PersistedMentionFallbackState {
  unansweredKeys: string[]
  lastFallbackSeq: number
  fallbackReplyOnce?: boolean
  updatedAt: string
}

/** Contract-aligned LLM token usage telemetry event buffered for idempotent D -> T -> M reporting. */
export interface PersistedTokenUsageEvent {
  idempotency_key: string
  work_order_id: string
  run_id?: string
  task_ref?: string
  lease_id?: string
  agent_actor_id?: string
  agent_name?: string
  agent_kind?: string
  trigger_actor_id?: string
  trigger_actor_name?: string
  trigger_actor_type?: string
  trigger_message_id?: string
  provider?: string
  model?: string
  inputTokens: number
  outputTokens: number
  cacheReadTokens?: number
  cacheWriteTokens?: number
  reasoningTokens?: number
  totalTokens: number
  request_count: number
  latency_ms?: number
  recorded_at: string
  source?: string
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

/** Durable persistent reusable Worker pool profile (`wpool_01`, `wpool_02`, ...) surviving work-order archival (CM-016 / CM-017). */
export interface PersistedPoolWorkerProfile {
  poolWorkerId: string
  defaultCode: string
  customName?: string
  displayName: string
  poolState: 'idle' | 'busy' | 'roaming'
  currentWorkOrderId?: string
  currentInstanceKey?: string
  currentRoamId?: string
  /** Most recent work-order IDs served by this persistent Worker (newest first, bounded to 6) for CM-016 v1.1 memory recall. */
  recentWorkOrderIds?: string[]
  totalOrdersServed: number
  totalRoamsCompleted: number
  lastReleasedAt?: string
  lastSyncedAt?: string
  createdAt: string
  updatedAt: string
}

/** Records one-time lossless legacy `worker-*` / `memory.md` seed migration into `pool-worker-<poolWorkerId>` (CM-017). */
export interface PersistedPoolWorkerSeedState {
  seededAt: string
  sourceOrders: string[]
  memoryChars: number
}

/** Records the last scene executed on `pool-worker-<poolWorkerId>` to emit accurate `[SCENE_SWITCH: ...]` markers (CM-017). */
export interface PersistedPoolWorkerSceneRecord {
  kind: 'work_order' | 'admin_dm' | 'roam' | 'order_stale_audit'
  refId: string
  label: string
  updatedAt: string
}

/** Session event `seq` slice (`[fromSeq, toSeq]`) belonging strictly to one work order inside a unified `pool-worker-*` session (CM-017). */
export interface PersistedSessionSeqRange {
  fromSeq: number
  toSeq?: number
  openedAt: string
  closedAt?: string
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
  /** Persistent reusable Worker pool identity (`wpool_01`, ...) bound to this single-order lease (CM-016). */
  poolWorkerId?: string
  /** Latest self-chosen unique custom name for the bound persistent Worker (CM-016). */
  workerCustomName?: string
  runId: string
  runRevision?: number
  roundNo?: number
  workerToken: string
  workerRole: 'worker' | 'kb_summary'
  divisionVersion: number
  /** v1.1 unified protocol binding state; `instanceId` is strictly server-issued (never synthesized locally). */
  protocolMode?: 'v1.1' | 'legacy'
  controllerId?: string
  centerBindStatus?: 'bound' | 'pending_bind' | 'bind_failed' | 'unbound'
  bindingStatus?: 'bound' | 'pending_binding' | 'bind_failed' | 'unbound' | 'legacy'
  agentId?: string
  instanceId?: string
  templateId?: string
  templateRevision?: number
  bindingRevision?: number
  policyRevision?: number
  /** Per-instance dynamic machine authorization hold, F2 grant snapshot, readiness & catalog snapshot. */
  activeHold?: PersistedMachineHold | null
  grantSnapshot?: Record<string, unknown> | null
  machineReadiness?: string
  holdRevision?: number
  catalogRevision?: string
  /** True once this Worker instance has been issued or adopted directly on Agent Center T. */
  tAdopted?: boolean
  /** Per-instance v1.1 task execution state. */
  activeTaskRef?: string
  activeTaskRevision?: number
  activeTaskState?: 'idle' | 'queued' | 'claimed' | 'waiting_approval' | 'done' | 'failed'
  pendingApprovalRequestId?: string
  pendingApprovalTaskRef?: string
  /** Latest human/external trigger attribution for this Worker's active turn (forwarded on LLM token usage events). */
  lastTriggerActorId?: string
  lastTriggerActorName?: string
  lastTriggerActorType?: string
  lastTriggerMessageId?: string
  status: 'active' | 'paused' | 'stopped' | 'completed' | 'revoked'
  adminOverrideStopped?: boolean
  removedFromOrder?: boolean
  /** Permanently marks that the work order reached a terminal state (`closed`/`merged`/`cancelled`/`archived`/404) so stopped-lease restart polling never re-queries it. */
  orderClosed?: boolean
  /** Explicit flag suppressing periodic stopped-lease restart reconciliation for this lease. */
  restartCheckSuppressed?: boolean
  /** Latest M `business_revision` observed for this work order, sent as `since_revision` on lightweight catch-up reads. */
  lastBusinessRevision?: number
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
    /** Persistent reusable Worker pool profiles (`wpool_01`, ...) surviving work-order archival (CM-016). */
    workerPoolProfileById: family<PersistedPoolWorkerProfile, [poolWorkerId: string]>('ops-pool-worker:'),
    /** One-time lossless legacy `worker-*` / `memory.md` seed migration marker for `pool-worker-<poolWorkerId>` (CM-017). */
    poolWorkerSeeded: family<PersistedPoolWorkerSeedState, [poolWorkerId: string]>('ops-pool-seeded:'),
    /** Last executed scene per `pool_worker_id` for `[SCENE_SWITCH: from -> to]` injection (CM-017). */
    poolWorkerLastScene: family<PersistedPoolWorkerSceneRecord, [poolWorkerId: string]>('ops-pool-last-scene:'),
    /** Per-(poolWorkerId, woId) session `seq` slices so work-order context archival never leaks other orders/DMs/roams (CM-017). */
    poolWorkerOrderSeqRanges: family<PersistedSessionSeqRange[], [poolWorkerId: string, woId: string]>('ops-pool-wo-seq:'),
    /** One-time migration marker recording when historical terminal legacy Workers were adopted into the idle pool (CM-016). */
    workerPoolLegacyIdleAdoptedAt: record<string>('ops-pool-legacy-idle-adopted'),
    instanceKeyByTicket: family<string, [ticketId: string]>('ops-ticket-inst:'),
    lastSeqByInstance: family<number, [instanceKey: string]>('ops-inst-seq:'),
    holdCheckpointedByInstance: family<string, [instanceKey: string]>('ops-inst-hold-cp:'),
    pendingWorkspaceCleanupByTicket: family<string, [ticketId: string]>('ops-ticket-cleanup:'),
    pendingSessionArchiveByTicket: family<string, [ticketId: string]>('ops-ticket-archive-session:'),
    taskInboxByInstance: family<PersistedTaskQueueItem[], [instanceKey: string]>('ops-inst-tasks:'),
    earlyTasksByWo: family<PersistedEarlyTaskEvent[], [woKey: string]>('ops-early-tasks:'),
    processedEventsByInstance: family<string[], [instanceKey: string]>('ops-inst-events:'),
    operationsByInstance: family<Record<string, PersistedOperationRecord>, [instanceKey: string]>('ops-inst-ops:'),
    localUploadProposalsByInstance: family<Record<string, PersistedLocalUploadProposal>, [instanceKey: string]>('ops-inst-local-proposals:'),
    contextCursorByInstance: family<string, [instanceKey: string]>('ops-inst-ctx-cursor:'),
    pendingControlAcksByInstance: family<PersistedPendingControlAck[], [instanceKey: string]>('ops-inst-pending-acks:'),
    ackedCommandsByInstance: family<string[], [instanceKey: string]>('ops-inst-acked-cmds:'),
    mentionFallbackByInstance: family<PersistedMentionFallbackState, [instanceKey: string]>('ops-inst-mention-fb:'),
    /** Durable per-instance outbox of unsent LLM token usage events awaiting T acknowledgement. */
    tokenUsageOutboxByInstance: family<PersistedTokenUsageEvent[], [instanceKey: string]>('ops-inst-token-usage:'),
    /** Per-instance T directed SSE/poll event cursor (`org_event_inbox.id`). */
    workerEventCursorByInstance: family<number, [instanceKey: string]>('ops-inst-t-ev-cursor:'),
    /** Per-environment T controller SSE/poll event cursor (`org_event_inbox.id`). */
    controllerEventCursorByEnv: family<number, [scopeKey: string]>('ops-ctrl-t-ev-cursor:'),
    masterTasksCursorByEnv: family<number, [scopeKey: string]>('ops-master-tasks-cursor:'),
    operationIdByAction: family<string, [actionKey: string]>('ops-action-opid:'),
    legacyMigrationConflictByWo: family<LegacyMigrationConflict, [woId: string]>('ops-legacy-conflict:'),
    lastHubInstanceId: record<string>('ops-sse-hub-instance-id'),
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
