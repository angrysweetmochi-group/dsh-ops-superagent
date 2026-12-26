/**
 * Real-time LLM Token Usage collection, deterministic idempotency, durable SQLite outbox buffering,
 * and strictly T-only reporting for DSH SuperAgent Workers (regular `W1/W2/...`, `kb_summary`, and
 * Worker subagents).
 *
 * Contract alignment: `M致T和D-工单Agent_Token统计上报接入契约.md` (v1.0)
 * - D NEVER calls M directly; every request targets Agent Center T (`/org/token-usage`, with
 *   graceful fallback to `POST /org/heartbeat` `token_usage_events` piggyback when T returns 404/405).
 * - Deterministic `idempotency_key = dsh:<sessionId>:<eventSeq>` guarantees zero double-counting across
 *   retries, restarts, and fallback replays.
 */
import { createHash } from 'node:crypto'
import type { Store } from '../app/store.ts'
import { KV, type PersistedTokenUsageEvent, type PersistedWorkerLease } from '../kv.ts'
import { OpsApiError, type OpsApiClient } from './client.ts'

export type OpsTokenUsageEvent = PersistedTokenUsageEvent

export const MAX_TOKEN_USAGE_BATCH_EVENTS = 100
export const MAX_TOKEN_USAGE_OUTBOX_PER_INSTANCE = 500
export const TOKEN_USAGE_OUTBOX_TTL_MS = 24 * 60 * 60_000
export const DEDICATED_ENDPOINT_404_COOLDOWN_MS = 5 * 60_000
export const ROAM_TOKEN_USAGE_OUTBOX_PREFIX = 'roam:'

/** Returns the durable SQLite outbox key (`roam:<roamId>`) for a roaming session's token usage events. */
export const roamTokenUsageOutboxKey = (roamId: string): string => `${ROAM_TOKEN_USAGE_OUTBOX_PREFIX}${roamId.trim()}`

const MAX_IDEMPOTENCY_KEY_LEN = 200
const MAX_TRACKED_STEP_STARTS = 32
const MAX_LATENCY_MS = 3_600_000

const SYNTHETIC_TRIGGER_ACTORS = new Set([
  'ops-center',
  'ops-archive',
  'ops-platform',
  'system',
  'engineer',
  'user',
  'unknown',
])

export interface SessionUsageEventLike {
  readonly type: string
  readonly seq: number
  readonly time: number
  readonly data: unknown
}

export interface SessionTokenUsageSample {
  readonly sessionId: string
  readonly seq: number
  readonly turn?: number
  readonly step?: number
  readonly subagent: boolean
  readonly idempotencyKey: string
  readonly provider?: string
  readonly model?: string
  readonly inputTokens: number
  readonly outputTokens: number
  readonly cacheReadTokens?: number
  readonly cacheWriteTokens?: number
  readonly reasoningTokens?: number
  readonly totalTokens: number
  readonly latencyMs?: number
  readonly recordedAt: string
}

export interface TriggerAttribution {
  triggerActorId?: string
  triggerActorName?: string
  triggerActorType?: string
  triggerMessageId?: string
}

export interface TokenUsageFlushResult {
  sent: number
  remaining: number
  status: 'flushed' | 'empty' | 'unsupported_fallback' | 'deferred' | 'dropped_permanent'
  error?: string
}

interface SessionTrackState {
  lastSeq: number
  provider?: string
  model?: string
  stepStarts: Map<string, number>
}

function asRecord(value: unknown): Record<string, unknown> | undefined {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined
}

function safeOrdinal(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
}

function safeNonNegInt(value: unknown): number {
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) return 0
  return Math.min(Math.trunc(value), Number.MAX_SAFE_INTEGER)
}

function optionalNonNegInt(value: unknown): number | undefined {
  if (typeof value !== 'number' || !Number.isFinite(value) || value < 0) return undefined
  return Math.min(Math.trunc(value), Number.MAX_SAFE_INTEGER)
}

function cleanShortString(value: unknown, maxLen: number): string | undefined {
  const s = typeof value === 'string' ? value.trim() : ''
  return s ? s.slice(0, maxLen) : undefined
}

/**
 * Deterministic idempotency key per DSH Session event (`dsh:<sessionId>:<seq>`), bounded to 200 chars
 * to satisfy M's `work_order_agent_token_events.idempotency_key` column limit.
 */
export function buildDeterministicTokenUsageIdempotencyKey(sessionId: string, seq: number): string {
  const cleanSession = String(sessionId ?? '').trim()
  const safeSeq = Math.max(0, Math.trunc(seq))
  const direct = `dsh:${cleanSession}:${safeSeq}`
  if (direct.length <= MAX_IDEMPOTENCY_KEY_LEN) return direct
  const digest = createHash('sha256').update(cleanSession).digest('hex').slice(0, 16)
  const suffix = `:${digest}:${safeSeq}`
  const prefixMax = Math.max(8, MAX_IDEMPOTENCY_KEY_LEN - 4 - suffix.length)
  return `dsh:${cleanSession.slice(0, prefixMax)}${suffix}`
}

/**
 * Filters out synthetic D/T internal actor IDs (`ops-center`, `ops-archive`, `bot:*`, `worker:*`, etc.)
 * so M's person attribution either receives an authentic human actor ID or cleanly falls back to
 * `trigger_message_id -> run starter -> work-order assignee`.
 */
export function normalizeTriggerAttribution(input: TriggerAttribution): TriggerAttribution {
  const rawActor = cleanShortString(input.triggerActorId, 160)
  const rawType = cleanShortString(input.triggerActorType, 32)?.toLowerCase()
  const rawName = cleanShortString(input.triggerActorName, 120)
  const triggerMessageId = cleanShortString(input.triggerMessageId, 160)

  let triggerActorId: string | undefined
  if (rawActor) {
    const lower = rawActor.toLowerCase()
    const isSynthetic = SYNTHETIC_TRIGGER_ACTORS.has(lower)
      || lower.startsWith('bot:')
      || lower.startsWith('worker:')
      || lower.startsWith('sim:worker:')
      || lower.startsWith('kb:')
      || lower.startsWith('sim:kb:')
      || lower.startsWith('system:')
    if (!isSynthetic && rawType !== 'bot' && rawType !== 'system') {
      triggerActorId = rawActor
    }
  }

  return {
    ...(triggerActorId ? { triggerActorId } : {}),
    ...(triggerActorId && rawName ? { triggerActorName: rawName } : {}),
    ...(triggerActorId && rawType ? { triggerActorType: rawType } : {}),
    ...(triggerMessageId ? { triggerMessageId } : {}),
  }
}

/** Extracts trigger person & message attribution from an incoming T task/message record with optional fallback. */
export function extractTriggerAttributionFromMessage(
  msg?: Record<string, unknown>,
  fallback: TriggerAttribution = {},
): TriggerAttribution {
  const msgSenderId = cleanShortString(msg?.sender_actor_id ?? msg?.sender_id ?? msg?.trigger_actor_id, 160)
  const msgSenderName = cleanShortString(msg?.sender_name ?? msg?.trigger_actor_name, 120)
  const msgSenderType = cleanShortString(msg?.sender_type ?? msg?.trigger_actor_type, 32)
  const msgId = cleanShortString(msg?.msg_id ?? msg?.message_id ?? msg?.trigger_message_id ?? msg?.id, 160)
  return normalizeTriggerAttribution({
    triggerActorId: msgSenderId ?? fallback.triggerActorId,
    triggerActorName: msgSenderName ?? fallback.triggerActorName,
    triggerActorType: msgSenderType ?? fallback.triggerActorType,
    triggerMessageId: msgId ?? fallback.triggerMessageId,
  })
}

/**
 * Observes DSH `session/event` streams (both Worker sessions and Worker subagent sessions), tracking
 * active provider/model metadata and step start timestamps, and emits normalized `SessionTokenUsageSample`
 * records whenever an `assistant/message` carries positive `TokenUsage`.
 */
export class SessionTokenUsageTracker {
  private readonly sessions = new Map<string, SessionTrackState>()

  /**
   * Replays persisted session history solely to seed monotonic `lastSeq` and latest `provider`/`model`
   * without re-emitting historical LLM steps on restart.
   */
  seedFromSnapshot(sessionId: string, events: readonly SessionUsageEventLike[]): void {
    const cleanId = sessionId.trim()
    if (!cleanId) return
    const state = this.ensureState(cleanId)
    for (const event of events) {
      if (!safeOrdinal(event.seq)) continue
      if (event.seq > state.lastSeq) state.lastSeq = event.seq
      this.captureMetadata(state, event)
    }
  }

  /** Clears in-memory session state when an Agent session is disposed. */
  clear(sessionId: string): void {
    this.sessions.delete(sessionId.trim())
  }

  /**
   * Observes one live `session/event`. Returns a `SessionTokenUsageSample` iff `event` is an
   * `assistant/message` carrying positive `TokenUsage` at a strictly newer sequence number.
   */
  observe(
    sessionId: string,
    event: SessionUsageEventLike,
    opts: { subagent?: boolean } = {},
  ): SessionTokenUsageSample | undefined {
    const cleanId = sessionId.trim()
    if (!cleanId || !safeOrdinal(event.seq)) return undefined
    const state = this.ensureState(cleanId)
    if (event.seq <= state.lastSeq) return undefined
    state.lastSeq = event.seq

    this.captureMetadata(state, event)

    if (event.type !== 'assistant/message') return undefined
    const data = asRecord(event.data)
    if (!data) return undefined
    const usage = asRecord(data.usage)
    if (!usage) return undefined

    const inputTokens = safeNonNegInt(usage.inputTokens ?? usage.input_tokens ?? usage.prompt_tokens)
    const outputTokens = safeNonNegInt(usage.outputTokens ?? usage.output_tokens ?? usage.completion_tokens)
    const cacheReadTokens = optionalNonNegInt(
      usage.cacheReadTokens ?? usage.cache_read_tokens ?? usage.cached_tokens ?? usage.cache_read_input_tokens,
    )
    const cacheWriteTokens = optionalNonNegInt(
      usage.cacheWriteTokens ?? usage.cache_write_tokens ?? usage.cache_creation_input_tokens,
    )
    const reasoningTokens = optionalNonNegInt(usage.reasoningTokens ?? usage.reasoning_tokens)
    const explicitTotal = optionalNonNegInt(usage.totalTokens ?? usage.total_tokens)

    let totalTokens = Math.max(explicitTotal ?? 0, inputTokens + outputTokens)
    if (totalTokens <= 0 && (cacheReadTokens ?? 0) <= 0 && (reasoningTokens ?? 0) <= 0) {
      return undefined
    }
    if (totalTokens <= 0) {
      totalTokens = inputTokens + outputTokens + (cacheReadTokens ?? 0) + (reasoningTokens ?? 0)
    }

    const turn = safeOrdinal(data.turn) ? data.turn : undefined
    const step = safeOrdinal(data.step) ? data.step : undefined

    const msgSource = asRecord(asRecord(data.message)?.source)
    const provider = cleanShortString(msgSource?.provider, 80) ?? state.provider
    const model = cleanShortString(msgSource?.model, 120) ?? state.model
    if (provider) state.provider = provider
    if (model) state.model = model

    const eventTimeMs = typeof event.time === 'number' && Number.isFinite(event.time) && event.time >= 0 && event.time <= 8.64e15
      ? event.time
      : Date.now()
    let latencyMs: number | undefined
    if (turn !== undefined && step !== undefined) {
      const stepKey = `${turn}:${step}`
      const startedAt = state.stepStarts.get(stepKey)
      if (startedAt !== undefined) {
        state.stepStarts.delete(stepKey)
        if (eventTimeMs >= startedAt) {
          latencyMs = Math.min(MAX_LATENCY_MS, Math.round(eventTimeMs - startedAt))
        }
      }
    }
    if (latencyMs === undefined && Array.isArray(data.stream) && data.stream.length > 0) {
      const firstRec = asRecord(data.stream[0])
      const lastRec = asRecord(data.stream[data.stream.length - 1])
      const t0 = typeof firstRec?.time === 'number' && Number.isFinite(firstRec.time) ? firstRec.time : undefined
      const t1 = typeof lastRec?.time === 'number' && Number.isFinite(lastRec.time) ? lastRec.time : undefined
      if (t0 !== undefined && t1 !== undefined && t1 >= t0) {
        latencyMs = Math.min(MAX_LATENCY_MS, Math.round(t1 - t0))
      }
    }

    return {
      sessionId: cleanId,
      seq: event.seq,
      ...(turn !== undefined ? { turn } : {}),
      ...(step !== undefined ? { step } : {}),
      subagent: Boolean(opts.subagent),
      idempotencyKey: buildDeterministicTokenUsageIdempotencyKey(cleanId, event.seq),
      ...(provider ? { provider } : {}),
      ...(model ? { model } : {}),
      inputTokens,
      outputTokens,
      ...(cacheReadTokens !== undefined ? { cacheReadTokens } : {}),
      ...(cacheWriteTokens !== undefined ? { cacheWriteTokens } : {}),
      ...(reasoningTokens !== undefined ? { reasoningTokens } : {}),
      totalTokens,
      ...(latencyMs !== undefined ? { latencyMs } : {}),
      recordedAt: new Date(eventTimeMs).toISOString(),
    }
  }

  private ensureState(sessionId: string): SessionTrackState {
    let state = this.sessions.get(sessionId)
    if (!state) {
      state = { lastSeq: -1, stepStarts: new Map() }
      this.sessions.set(sessionId, state)
    }
    return state
  }

  private captureMetadata(state: SessionTrackState, event: SessionUsageEventLike): void {
    const data = asRecord(event.data)
    if (!data) return
    if (event.type === 'request/context') {
      const provider = cleanShortString(data.provider, 80)
      const model = cleanShortString(data.model, 120)
      if (provider) state.provider = provider
      if (model) state.model = model
      return
    }
    if (event.type === 'request/header') {
      const config = asRecord(asRecord(data.header)?.config)
      const provider = cleanShortString(config?.provider, 80)
      const model = cleanShortString(config?.model, 120)
      if (provider) state.provider = provider
      if (model) state.model = model
      return
    }
    if (event.type === 'step/start') {
      if (safeOrdinal(data.turn) && safeOrdinal(data.step) && typeof event.time === 'number' && Number.isFinite(event.time)) {
        const stepKey = `${data.turn}:${data.step}`
        state.stepStarts.set(stepKey, event.time)
        while (state.stepStarts.size > MAX_TRACKED_STEP_STARTS) {
          const oldest = state.stepStarts.keys().next().value
          if (oldest === undefined) break
          state.stepStarts.delete(oldest)
        }
      }
      return
    }
    if (event.type === 'assistant/message') {
      const msgSource = asRecord(asRecord(data.message)?.source)
      const provider = cleanShortString(msgSource?.provider, 80)
      const model = cleanShortString(msgSource?.model, 120)
      if (provider) state.provider = provider
      if (model) state.model = model
    }
  }
}

/** Builds a contract-compliant `OpsTokenUsageEvent` from a DSH `SessionTokenUsageSample` and owning Worker lease. */
export function buildOpsTokenUsageEvent(
  sample: SessionTokenUsageSample,
  lease: Pick<
    PersistedWorkerLease,
    | 'woId'
    | 'runId'
    | 'leaseId'
    | 'workerActorId'
    | 'workerDisplayName'
    | 'workerRole'
    | 'activeTaskRef'
    | 'lastTriggerActorId'
    | 'lastTriggerActorName'
    | 'lastTriggerActorType'
    | 'lastTriggerMessageId'
  >,
): OpsTokenUsageEvent | undefined {
  const woId = cleanShortString(lease.woId, 120)
  if (!woId) return undefined
  const trigger = normalizeTriggerAttribution({
    triggerActorId: lease.lastTriggerActorId,
    triggerActorName: lease.lastTriggerActorName,
    triggerActorType: lease.lastTriggerActorType,
    triggerMessageId: lease.lastTriggerMessageId,
  })
  const source = sample.subagent
    ? 'dsh_subagent'
    : lease.workerRole === 'kb_summary'
      ? 'dsh_kb_summary'
      : 'dsh_worker'
  return {
    idempotency_key: sample.idempotencyKey,
    work_order_id: woId,
    ...(cleanShortString(lease.runId, 120) ? { run_id: cleanShortString(lease.runId, 120) } : {}),
    ...(cleanShortString(lease.activeTaskRef, 120) ? { task_ref: cleanShortString(lease.activeTaskRef, 120) } : {}),
    ...(cleanShortString(lease.leaseId, 120) ? { lease_id: cleanShortString(lease.leaseId, 120) } : {}),
    ...(cleanShortString(lease.workerActorId, 160) ? { agent_actor_id: cleanShortString(lease.workerActorId, 160) } : {}),
    ...(cleanShortString(lease.workerDisplayName, 120) ? { agent_name: cleanShortString(lease.workerDisplayName, 120) } : {}),
    agent_kind: lease.workerRole === 'kb_summary' ? 'kb_summary' : 'worker',
    ...(trigger.triggerActorId ? { trigger_actor_id: trigger.triggerActorId } : {}),
    ...(trigger.triggerActorName ? { trigger_actor_name: trigger.triggerActorName } : {}),
    ...(trigger.triggerActorType ? { trigger_actor_type: trigger.triggerActorType } : {}),
    ...(trigger.triggerMessageId ? { trigger_message_id: trigger.triggerMessageId } : {}),
    ...(sample.provider ? { provider: sample.provider } : {}),
    ...(sample.model ? { model: sample.model } : {}),
    inputTokens: sample.inputTokens,
    outputTokens: sample.outputTokens,
    ...(sample.cacheReadTokens !== undefined ? { cacheReadTokens: sample.cacheReadTokens } : {}),
    ...(sample.cacheWriteTokens !== undefined ? { cacheWriteTokens: sample.cacheWriteTokens } : {}),
    ...(sample.reasoningTokens !== undefined ? { reasoningTokens: sample.reasoningTokens } : {}),
    totalTokens: sample.totalTokens,
    request_count: 1,
    ...(sample.latencyMs !== undefined ? { latency_ms: sample.latencyMs } : {}),
    recorded_at: sample.recordedAt,
    source,
  }
}

export interface RoamTokenUsageMeta {
  readonly roamId: string
  readonly profileId?: string
  readonly actorId?: string
  readonly displayName?: string
}

/**
 * Builds a contract-compliant `OpsTokenUsageEvent` for an isolated `roam-<roamId>` session (`CM-016`):
 * - Strictly attributes usage to `work_order_id = "ROAM:<roamId>"`, `run_id = roamId`, `task_ref = roamId`,
 *   `agent_kind = "worker"`, `source = "dsh_roam"`, and `agent_actor_id = "worker_pool:<profileId>"` (or `actorId`),
 *   so standby work-order Workers NEVER leak roaming consumption into their bound `WO-*` work order.
 * - Strictly omits `roam_token`, credentials, lease IDs, trigger actors, and any message content.
 */
export function buildRoamTokenUsageEvent(
  sample: SessionTokenUsageSample,
  meta: RoamTokenUsageMeta,
): OpsTokenUsageEvent | undefined {
  const roamId = cleanShortString(meta.roamId, 120)
  if (!roamId) return undefined
  const profileId = cleanShortString(meta.profileId, 120)
  const rawActor = cleanShortString(meta.actorId, 160)
  const rawActorLower = rawActor?.toLowerCase() ?? ''
  const isWorkOrderScopedActor = rawActorLower.startsWith('worker:') || rawActorLower.startsWith('sim:worker:')
  const agentActorId = (!isWorkOrderScopedActor && rawActor)
    ? rawActor
    : (profileId ? cleanShortString(`worker_pool:${profileId}`, 160) : undefined)
  const agentName = cleanShortString(meta.displayName, 120)
  return {
    idempotency_key: sample.idempotencyKey,
    work_order_id: cleanShortString(`ROAM:${roamId}`, 125)!,
    run_id: roamId,
    task_ref: roamId,
    ...(agentActorId ? { agent_actor_id: agentActorId } : {}),
    ...(agentName ? { agent_name: agentName } : {}),
    agent_kind: 'worker',
    ...(sample.provider ? { provider: sample.provider } : {}),
    ...(sample.model ? { model: sample.model } : {}),
    inputTokens: sample.inputTokens,
    outputTokens: sample.outputTokens,
    ...(sample.cacheReadTokens !== undefined ? { cacheReadTokens: sample.cacheReadTokens } : {}),
    ...(sample.cacheWriteTokens !== undefined ? { cacheWriteTokens: sample.cacheWriteTokens } : {}),
    ...(sample.reasoningTokens !== undefined ? { reasoningTokens: sample.reasoningTokens } : {}),
    totalTokens: sample.totalTokens,
    request_count: 1,
    ...(sample.latencyMs !== undefined ? { latency_ms: sample.latencyMs } : {}),
    recorded_at: sample.recordedAt,
    source: 'dsh_roam',
  }
}

export interface TokenUsageReporterHost {
  readonly store: Pick<Store, 'get' | 'set' | 'delete' | 'keys'>
  getLeaseByInstanceKey(instanceKey: string): PersistedWorkerLease | undefined
  workerClientForInstance(instanceKey: string): OpsApiClient | undefined
  masterClient(): OpsApiClient | undefined
  nowMs?: () => number
  logger?: {
    info?: (msg: string, ...args: unknown[]) => void
    warn?: (msg: string, ...args: unknown[]) => void
  }
}

/**
 * Durable SQLite-backed outbox and flusher that ships `OpsTokenUsageEvent` batches strictly to Agent Center T.
 *
 * Transport behavior:
 * 1. Primary path: `POST /org/token-usage` (up to 100 events/batch) using the Worker's scoped Bearer token,
 *    automatically falling back to the Organization Controller client if the Worker token was already cleared
 *    or rejected after completion/revocation (matching M `work.token_usage` `allow_controller=True`).
 * 2. Compatibility fallback: if T returns `404` or `405` (T not yet upgraded with `/org/token-usage`), enters
 *    a 5-minute cooldown before re-probing `/org/token-usage` and exposes pending batches for piggybacking on
 *    `POST /org/heartbeat` (`token_usage_events`). Pending events stay durably buffered (bounded 500/instance,
 *    24h TTL) until either `/org/token-usage` succeeds or a heartbeat response explicitly confirms token ingestion;
 *    identical `idempotency_key`s guarantee M never double-counts if both paths deliver.
 */
export class TokenUsageReporter {
  private readonly inFlight = new Map<string, Promise<TokenUsageFlushResult>>()
  private dedicatedUnsupportedUntilMs = 0

  constructor(private readonly host: TokenUsageReporterHost) {}

  private now(): number {
    return this.host.nowMs ? this.host.nowMs() : Date.now()
  }

  private readOutbox(instanceKey: string): OpsTokenUsageEvent[] {
    const raw = this.host.store.get(KV.ops.tokenUsageOutboxByInstance(instanceKey))
    if (!Array.isArray(raw) || raw.length === 0) return []
    const cutoff = this.now() - TOKEN_USAGE_OUTBOX_TTL_MS
    const filtered = raw.filter(item => {
      if (!item || typeof item !== 'object' || typeof item.idempotency_key !== 'string' || !item.idempotency_key) {
        return false
      }
      const ts = Date.parse(item.recorded_at)
      return !Number.isFinite(ts) || ts >= cutoff
    })
    if (filtered.length !== raw.length) {
      this.writeOutbox(instanceKey, filtered)
    }
    return filtered
  }

  private writeOutbox(instanceKey: string, events: OpsTokenUsageEvent[]): void {
    const keyName = KV.ops.tokenUsageOutboxByInstance(instanceKey)
    if (events.length === 0) {
      this.host.store.delete(keyName)
      return
    }
    const trimmed = events.length > MAX_TOKEN_USAGE_OUTBOX_PER_INSTANCE
      ? events.slice(-MAX_TOKEN_USAGE_OUTBOX_PER_INSTANCE)
      : events
    this.host.store.set(keyName, trimmed)
  }

  /** Durably appends one event to the per-instance outbox, deduplicated by `idempotency_key`. */
  enqueue(instanceKey: string, event: OpsTokenUsageEvent): boolean {
    const existing = this.readOutbox(instanceKey)
    if (existing.some(item => item.idempotency_key === event.idempotency_key)) {
      return false
    }
    existing.push(event)
    this.writeOutbox(instanceKey, existing)
    return true
  }

  /** Returns up to `limit` pending events for `instanceKey` without removing them. */
  peekPending(instanceKey: string, limit = MAX_TOKEN_USAGE_BATCH_EVENTS): OpsTokenUsageEvent[] {
    const pending = this.readOutbox(instanceKey)
    if (pending.length === 0) return []
    return pending.slice(0, Math.max(1, Math.min(limit, MAX_TOKEN_USAGE_BATCH_EVENTS)))
  }

  /** Number of buffered unsent events for `instanceKey`. */
  pendingCount(instanceKey: string): number {
    return this.readOutbox(instanceKey).length
  }

  /** Lists all `instanceKey`s currently holding buffered unsent events in SQLite. */
  listPendingInstanceKeys(): string[] {
    const prefix = KV.ops.tokenUsageOutboxByInstance.prefix
    return this.host.store
      .keys(KV.ops.tokenUsageOutboxByInstance)
      .map(k => k.slice(prefix.length))
      .filter(instKey => this.readOutbox(instKey).length > 0)
  }

  /** Migrates buffered unsent events when a lease rekeys from `pending:...` to an authoritative `instanceId`. */
  rekeyInstance(oldKey: string, newKey: string): void {
    if (!oldKey || !newKey || oldKey === newKey) return
    const oldItems = this.readOutbox(oldKey)
    if (oldItems.length === 0) return
    const existingNew = this.readOutbox(newKey)
    const seen = new Set(existingNew.map(ev => ev.idempotency_key))
    const merged = [...existingNew]
    for (const ev of oldItems) {
      if (!seen.has(ev.idempotency_key)) {
        seen.add(ev.idempotency_key)
        merged.push(ev)
      }
    }
    this.writeOutbox(newKey, merged)
    this.host.store.delete(KV.ops.tokenUsageOutboxByInstance(oldKey))
  }

  /** Removes explicitly acknowledged `idempotency_key`s from the per-instance outbox. */
  acknowledgeKeys(instanceKey: string, idempotencyKeys: Iterable<string>): number {
    const acked = new Set(idempotencyKeys)
    if (acked.size === 0) return 0
    const existing = this.readOutbox(instanceKey)
    if (existing.length === 0) return 0
    const remaining = existing.filter(item => !acked.has(item.idempotency_key))
    const removed = existing.length - remaining.length
    if (removed > 0) this.writeOutbox(instanceKey, remaining)
    return removed
  }

  /** True when `POST /org/token-usage` recently returned 404/405 and heartbeat piggyback should carry pending batches. */
  shouldPiggybackOnHeartbeat(): boolean {
    return this.now() < this.dedicatedUnsupportedUntilMs
  }

  /**
   * Inspects a `POST /org/heartbeat` response after piggybacking `token_usage_events`.
   * Only dequeues the batch when T explicitly signals token usage ingestion in the response body;
   * otherwise keeps the bounded outbox intact so nothing is lost if an older T silently stripped extra fields.
   */
  markHeartbeatPiggybackResponse(
    instanceKey: string,
    sentBatch: readonly OpsTokenUsageEvent[],
    response: Record<string, unknown> | undefined,
  ): boolean {
    if (!sentBatch.length || !response || typeof response !== 'object') return false
    const dataObj = asRecord(response.data) ?? response
    const tuObj = asRecord(dataObj.token_usage ?? response.token_usage)
    const explicitlyAccepted = response.token_usage_accepted === true
      || dataObj.token_usage_accepted === true
      || typeof response.token_usage_recorded === 'number'
      || typeof dataObj.token_usage_recorded === 'number'
      || Boolean(tuObj && (typeof tuObj.recorded === 'number' || typeof tuObj.duplicates === 'number' || tuObj.accepted === true))
    if (!explicitlyAccepted) return false
    this.acknowledgeKeys(instanceKey, sentBatch.map(ev => ev.idempotency_key))
    return true
  }

  /** Flushes all buffered events for one exact `instanceKey` via serialized batches (`<= 100` each). */
  async flushInstance(
    instanceKey: string,
    opts: { signal?: AbortSignal; forceProbe?: boolean } = {},
  ): Promise<TokenUsageFlushResult> {
    const existingFlight = this.inFlight.get(instanceKey)
    if (existingFlight) {
      await existingFlight.catch(() => {})
      if (this.pendingCount(instanceKey) === 0) {
        return { sent: 0, remaining: 0, status: 'empty' }
      }
    }
    const run = this.flushInstanceUnlocked(instanceKey, opts)
    this.inFlight.set(instanceKey, run)
    try {
      return await run
    } finally {
      if (this.inFlight.get(instanceKey) === run) {
        this.inFlight.delete(instanceKey)
      }
    }
  }

  private async flushInstanceUnlocked(
    instanceKey: string,
    opts: { signal?: AbortSignal; forceProbe?: boolean },
  ): Promise<TokenUsageFlushResult> {
    let pending = this.readOutbox(instanceKey)
    if (pending.length === 0) {
      return { sent: 0, remaining: 0, status: 'empty' }
    }
    if (!opts.forceProbe && this.now() < this.dedicatedUnsupportedUntilMs) {
      return { sent: 0, remaining: pending.length, status: 'unsupported_fallback' }
    }

    const isRoamOutbox = instanceKey.startsWith(ROAM_TOKEN_USAGE_OUTBOX_PREFIX)
    const lease = isRoamOutbox ? undefined : this.host.getLeaseByInstanceKey(instanceKey)
    const workerClient = !isRoamOutbox && lease?.workerToken ? this.host.workerClientForInstance(instanceKey) : undefined
    const masterClient = this.host.masterClient()
    if (!workerClient && !masterClient) {
      return { sent: 0, remaining: pending.length, status: 'deferred', error: 'no_t_client_configured' }
    }

    let totalSent = 0
    let activeClient: OpsApiClient = workerClient ?? masterClient!
    let usingController = !workerClient

    while (pending.length > 0) {
      if (opts.signal?.aborted) {
        return { sent: totalSent, remaining: pending.length, status: 'deferred', error: 'aborted' }
      }
      const batch = pending.slice(0, MAX_TOKEN_USAGE_BATCH_EVENTS)
      const workOrderId = batch[0]?.work_order_id || lease?.woId
      try {
        await activeClient.reportTokenUsage(batch, {
          workOrderId: !usingController ? workOrderId : undefined,
          signal: opts.signal,
        })
        this.dedicatedUnsupportedUntilMs = 0
        this.acknowledgeKeys(instanceKey, batch.map(ev => ev.idempotency_key))
        totalSent += batch.length
        pending = this.readOutbox(instanceKey)
      } catch (error) {
        if (error instanceof OpsApiError) {
          if (error.status === 404 || error.status === 405) {
            this.dedicatedUnsupportedUntilMs = this.now() + DEDICATED_ENDPOINT_404_COOLDOWN_MS
            this.host.logger?.warn?.(
              '[ops-token-usage] T endpoint POST /org/token-usage returned %d; buffering %d event(s) and falling back to heartbeat piggyback for %ds',
              error.status,
              pending.length,
              Math.round(DEDICATED_ENDPOINT_404_COOLDOWN_MS / 1000),
            )
            return {
              sent: totalSent,
              remaining: pending.length,
              status: 'unsupported_fallback',
              error: `${error.status} ${error.code}`,
            }
          }
          // If a completed/revoked Worker token is rejected by T/M, retry once via Organization Controller token
          if (!usingController && masterClient && (error.status === 401 || error.status === 403)) {
            activeClient = masterClient
            usingController = true
            continue
          }
          // Permanent bad-payload / denied error even on controller -> drop poison batch so later events aren't stuck forever
          if (error.status === 400 || error.status === 403) {
            this.host.logger?.warn?.(
              '[ops-token-usage] Dropping permanently rejected batch (%d events) for %s after %d %s: %s',
              batch.length,
              instanceKey,
              error.status,
              error.code,
              error.rawMessage,
            )
            this.acknowledgeKeys(instanceKey, batch.map(ev => ev.idempotency_key))
            pending = this.readOutbox(instanceKey)
            if (pending.length === 0) {
              return { sent: totalSent, remaining: 0, status: 'dropped_permanent', error: `${error.status} ${error.code}` }
            }
            continue
          }
        }
        // Transient network / 429 / 5xx error -> preserve outbox intact with identical idempotency_key for next retry
        this.host.logger?.warn?.(
          '[ops-token-usage] Deferred flushing %d token event(s) for %s: %s',
          pending.length,
          instanceKey,
          error instanceof Error ? error.message : String(error),
        )
        return {
          sent: totalSent,
          remaining: pending.length,
          status: 'deferred',
          error: error instanceof Error ? error.message : String(error),
        }
      }
    }

    return { sent: totalSent, remaining: 0, status: 'flushed' }
  }

  /** Flushes all instances that currently have pending buffered token usage events in SQLite. */
  async flushAll(signal?: AbortSignal, opts: { forceProbe?: boolean } = {}): Promise<{ sent: number; remaining: number }> {
    const keys = this.listPendingInstanceKeys()
    let sent = 0
    let remaining = 0
    for (const instKey of keys) {
      if (signal?.aborted) break
      const res = await this.flushInstance(instKey, { signal, forceProbe: opts.forceProbe }).catch(() => ({
        sent: 0,
        remaining: this.pendingCount(instKey),
        status: 'deferred' as const,
      }))
      sent += res.sent
      remaining += res.remaining
    }
    return { sent, remaining }
  }
}
