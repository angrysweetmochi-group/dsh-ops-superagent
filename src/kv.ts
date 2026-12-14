/**
 * Typed key-value store keys and key families grouped by the single component that owns and writes each family.
 */
import type { PromptVersion } from './app/prompts.ts'
import type { SettingsVersion } from './app/store.ts'
import type { SettingsSave } from './policy.ts'

/** Persisted single-work-order lease record managed by WorkerLeaseManager. */
export interface PersistedWorkerLease {
  woId: string
  ticketId: string
  leaseId: string
  workerActorId: string
  workerSuffix: string
  workerDisplayName: string
  runId: string
  roundNo?: number
  workerToken: string
  workerRole: 'worker' | 'kb_summary'
  divisionVersion: number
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
