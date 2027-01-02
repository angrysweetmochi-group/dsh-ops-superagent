/**
 * Persistent Reusable Worker Pool Manager & Sanitized Long-Term Personal Memory (`CM-016 / ai-collective-memory/1.0`).
 *
 * Core Invariants:
 * 1. Persistent Worker identity (`pool_worker_id`, e.g. `wpool_01`, `wpool_02`) survives work-order archival/closure.
 * 2. On new work-order dispatch, ALWAYS prioritizes acquiring an existing `idle` Worker from the pool; spawns a new
 *    `pool_worker_id` ONLY when every existing pool Worker is currently `busy` or `roaming`.
 * 3. Cross-order isolation: personal memory lives in `<stateDir>/worker-pool/<pool_worker_id>/memory.md` (strictly
 *    outside `<stateDir>/work/`), and EVERY write is aggressively redacted (zero tokens, keys, cookies, passwords,
 *    base64 images, or private customer file payloads). Each new work order STILL receives a brand-new isolated
 *    workspace directory, fresh single-order DSH session, and fresh scoped `opsworker_` lease with zero hold carryover.
 * 4. Synchronizes pool state & authoritative `custom_name` with M through Agent Center T (`/org/worker-pool/{sync,acquire,release}`),
 *    falling back gracefully to local atomic pool management if T/M returns 404/501 before full rollout.
 */
import { createHash } from 'node:crypto'
import { existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import type { Store } from '../app/store.ts'
import { KV, type PersistedPoolWorkerProfile } from '../kv.ts'
import { OpsApiError, type OpsApiClient, type WorkerPoolSpawnIdlePayload, type WorkerPoolSyncItem } from './client.ts'
import { redactSecrets } from './context-archive.ts'
import { redactLiveStreamText } from './live-stream.ts'

export const POOL_WORKER_ID_RE = /^[A-Za-z0-9._-]{1,64}$/
export const POOL_WORKER_SESSION_PREFIX = 'pool-worker-'
export const WORKER_POOL_ROAM_PROTOCOL = 'ai-collective-memory/1.0'
export const DEFAULT_MAX_POOL_WORKERS = 30
const MAX_MEMORY_FILE_BYTES = 64 * 1024

/** Returns the single persistent continuous DSH Session ID (`pool-worker-<poolWorkerId>`) for a cloud Worker (CM-017). */
export function poolWorkerSessionId(poolWorkerId: string): string {
  const clean = String(poolWorkerId ?? '').trim()
  if (!clean || !POOL_WORKER_ID_RE.test(clean)) {
    throw new Error(`Invalid pool_worker_id for session ID: ${poolWorkerId}`)
  }
  return `${POOL_WORKER_SESSION_PREFIX}${clean}`
}

/** Extracts `poolWorkerId` from a unified `pool-worker-<poolWorkerId>` DSH Session ID, or `undefined` otherwise. */
export function poolWorkerIdOfSession(sessionId: string): string | undefined {
  if (!sessionId || !sessionId.startsWith(POOL_WORKER_SESSION_PREFIX)) return undefined
  const id = sessionId.slice(POOL_WORKER_SESSION_PREFIX.length).trim()
  return id && POOL_WORKER_ID_RE.test(id) ? id : undefined
}
const MAX_MEMORY_ENTRY_CHARS = 1800
const DEFAULT_PROMPT_MEMORY_CHARS = 3500
const DEFAULT_SYNC_SUMMARY_CHARS = 1500
const MAX_SYNC_MEMORY_SUMMARY_BYTES = 48 * 1024
const MAX_RECENT_WORK_ORDER_IDS = 6
const DEFAULT_LEGACY_IDLE_ADOPT_MAX = 10
const TERMINAL_LEGACY_LEASE_STATUSES = new Set(['completed', 'stopped', 'revoked', 'expired'])

const BOILERPLATE_REFLECTION_PATTERNS: ReadonlyArray<RegExp> = [
  /^工单\s+\S+\s+已结案归档，释放回空闲池等待下一单。?$/,
  /^工单\s+\S+\s+结案归档完成，已释放单工单临时目录与租约。?$/,
]

export interface WorkerPoolLeaseSummary {
  woId: string
  instanceKey?: string
  runId?: string
  workerActorId?: string
  poolWorkerId?: string
  status: string
  workerRole: string
  activeTaskState?: string
  turnRunning?: boolean
  removedFromOrder?: boolean
  adminOverrideStopped?: boolean
  workOrderConnected?: boolean
  updatedAt?: string
}

export interface AdoptLegacyWorkersResult {
  adoptedBusy: string[]
  adoptedIdle: string[]
  skippedIdleAlreadyMigrated: boolean
}

export interface AcquirePoolWorkerOptions {
  workOrderId: string
  runId?: string
  preferredPoolWorkerId?: string
  allowSpawnNew?: boolean
  signal?: AbortSignal
}

export interface AcquirePoolWorkerResult {
  reused: boolean
  source: 'remote' | 'local'
  profile: PersistedPoolWorkerProfile
}

export interface ReleasePoolWorkerOptions {
  poolWorkerId: string
  workOrderId: string
  releaseReason: 'archived' | 'closed' | 'revoked' | 'idle'
  reflection?: string
  signal?: AbortSignal
}

export type SpawnIdleWorkerResult =
  | {
    ok: true
    status: 'spawning'
    pool_worker_id: string
    display_name: string
    current_count: number
    max_pool_workers: number
    synced: boolean
  }
  | {
    ok: false
    code: 'pool_cap_reached'
    message: string
    current_count: number
    max_pool_workers: number
  }

export interface WorkerPoolManagerOptions {
  readonly store: Pick<Store, 'get' | 'set' | 'delete' | 'keys'>
  readonly stateDir: string
  readonly hostId: () => string
  readonly masterClient: () => OpsApiClient | undefined
  /** Optional probe returning active work-order leases so `sync()` accurately reflects busy/idle and live connection states. */
  readonly listActiveWorkLeases?: () => ReadonlyArray<WorkerPoolLeaseSummary>
  /** Optional probe returning ALL local work-order leases (active + historical terminal) for one-time legacy pool adoption. */
  readonly listAllWorkLeases?: () => ReadonlyArray<WorkerPoolLeaseSummary>
  /** Persists a newly adopted `poolWorkerId` back onto the local work-order lease (`leases.bindPoolWorkerId`). */
  readonly bindLeasePoolWorkerId?: (instanceKey: string, poolWorkerId: string) => boolean
  /** Optional read-only reflection extractor used on archive/release and legacy `memory.md` backfill (CM-016 v1.1). */
  readonly extractOrderReflection?: (opts: {
    poolWorkerId: string
    workOrderId: string
    signal?: AbortSignal
  }) => Promise<string | undefined>
  /** Optional callback invoked when a persistent Worker's authoritative `customName` is updated or cleared by M. */
  readonly onProfileCustomNameChanged?: (poolWorkerId: string, customName: string | undefined, displayName: string) => void
  /** Optional configurable soft cap on persistent Workers for `worker_pool.spawn_idle` (defaults to `DSH_OPS_MAX_POOL_WORKERS` or 30). */
  readonly maxPoolWorkers?: number | (() => number | undefined)
  /** Optional environment map override (defaults to `process.env`) for `OPS_LEGACY_IDLE_ADOPT_MAX` & `DSH_OPS_MAX_POOL_WORKERS`. */
  readonly env?: NodeJS.ProcessEnv
  readonly nowMs?: () => number
  readonly logger?: {
    info?: (msg: string, ...args: unknown[]) => void
    warn?: (msg: string, ...args: unknown[]) => void
  }
}

/** Strips all credentials, bearer/JWT/roam/ops tokens, PEM keys, API keys, cookies, passwords, and inline/raw base64 images. */
export function sanitizePoolMemoryText(raw: string): string {
  if (!raw) return ''
  let text = redactLiveStreamText(redactSecrets(String(raw)))
  // Redact CM-016 roam tokens (`rhtk_...`), model-lease tokens (`mltk_...`, `ml_roam_...`), JWTs, API keys, cookies, and raw base64 blobs
  text = text.replace(/\b(?:rhtk|mltk|ml_roam)_[A-Za-z0-9._-]{4,}\b/g, '[REDACTED_ROAM_TOKEN]')
  text = text.replace(/\beyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b/g, '[REDACTED_JWT]')
  text = text.replace(/\bsk-[A-Za-z0-9_-]{16,}\b/g, '[REDACTED_API_KEY]')
  text = text.replace(/((?:Set-Cookie|Cookie)\s*:\s*)[^\r\n]+/gi, '$1[REDACTED_COOKIE]')
  text = text.replace(/data:image\/[a-zA-Z0-9+.-]+;base64,[A-Za-z0-9+/=\s]{32,}/gi, '[IMAGE_BASE64_OMITTED]')
  text = text.replace(/[A-Za-z0-9+/]{256,}={0,2}/g, '[IMAGE_BASE64_OMITTED]')
  return text.trim()
}

/** Returns true when `text` is empty or matches legacy fixed boilerplate reflections with no real troubleshooting content. */
export function isBoilerplateMemoryReflection(text: string | undefined): boolean {
  const clean = String(text ?? '').trim()
  if (!clean) return true
  return BOILERPLATE_REFLECTION_PATTERNS.some(re => re.test(clean))
}

function mergeRecentWorkOrderIds(
  existing: readonly string[] | undefined,
  ...additions: Array<string | readonly string[] | undefined>
): string[] {
  const out: string[] = []
  const seen = new Set<string>()
  const push = (val: string | undefined) => {
    const clean = String(val ?? '').trim()
    if (!clean || clean.startsWith('ROAM:') || seen.has(clean)) return
    seen.add(clean)
    out.push(clean)
  }
  for (const item of additions) {
    if (Array.isArray(item)) {
      for (const id of item) push(id)
    } else if (typeof item === 'string') {
      push(item)
    }
  }
  if (Array.isArray(existing)) {
    for (const id of existing) push(id)
  }
  return out.slice(0, MAX_RECENT_WORK_ORDER_IDS)
}

function normalizePoolWorkerId(raw: unknown): string {
  const clean = String(raw ?? '').trim()
  return clean && POOL_WORKER_ID_RE.test(clean) ? clean : ''
}

function defaultCodeForId(poolWorkerId: string): string {
  const m = /^wpool_(\d+)$/i.exec(poolWorkerId)
  if (m) return `Worker #${m[1]}`
  return `Worker (${poolWorkerId})`
}

function writeTextAtomic(filePath: string, content: string): void {
  mkdirSync(dirname(filePath), { recursive: true })
  const tmp = `${filePath}.${process.pid}.${Date.now()}.tmp`
  writeFileSync(tmp, content, { encoding: 'utf8', mode: 0o600 })
  renameSync(tmp, filePath)
}

function isLiveAdoptableWorkerLease(lease: WorkerPoolLeaseSummary): boolean {
  if (lease.workerRole !== 'worker') return false
  if (lease.status !== 'active' && lease.status !== 'paused') return false
  if (lease.removedFromOrder || lease.adminOverrideStopped) return false
  return true
}

/**
 * Returns true ONLY when a bound work-order Worker is mid-turn actively working right now (`turnRunning` or `claimed`).
 * A bound work-order Worker waiting in standby (`turnRunning === false && activeTaskState !== 'claimed'`) remains eligible
 * for isolated read-only roaming while preserving its original `currentWorkOrderId` binding!
 */
function isLeaseActivelyWorking(lease: WorkerPoolLeaseSummary): boolean {
  if (lease.turnRunning === true) return true
  if (lease.activeTaskState === 'claimed') return true
  if (lease.turnRunning === undefined && lease.activeTaskState === undefined) return true
  return false
}

function isHistoricalTerminalLegacyWorkerLease(lease: WorkerPoolLeaseSummary): boolean {
  if (lease.workerRole !== 'worker') return false
  if (normalizePoolWorkerId(lease.poolWorkerId)) return false
  return TERMINAL_LEGACY_LEASE_STATUSES.has(lease.status) || lease.removedFromOrder === true
}

function compareIsoDesc(a?: string, b?: string): number {
  const sa = String(a ?? '').trim()
  const sb = String(b ?? '').trim()
  if (sa === sb) return 0
  if (!sa) return 1
  if (!sb) return -1
  const ta = Date.parse(sa)
  const tb = Date.parse(sb)
  if (Number.isFinite(ta) && Number.isFinite(tb) && ta !== tb) {
    return tb - ta
  }
  return sb.localeCompare(sa)
}

function isEndpointUnavailable(err: unknown): boolean {
  return err instanceof OpsApiError && (err.status === 404 || err.status === 405 || err.status === 501)
}

function isPayloadTooLargeError(err: unknown): boolean {
  if (err instanceof OpsApiError) return err.status === 413
  if (err && typeof err === 'object' && 'status' in err) {
    return Number((err as { status?: unknown }).status) === 413
  }
  return false
}

function hashMemorySummary(text: string): string {
  return createHash('sha256').update(text, 'utf8').digest('hex')
}

function parseRemoteProfileRecord(
  raw: unknown,
): (Partial<PersistedPoolWorkerProfile> & { poolWorkerId?: string; hasCustomNameField: boolean }) | null {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null
  const rec = raw as Record<string, unknown>
  const id = normalizePoolWorkerId(rec.profile_id ?? rec.pool_worker_id ?? rec.id)
  if (!id) return null
  const hasCustomNameField = Object.prototype.hasOwnProperty.call(rec, 'custom_name')
  const customName = String(rec.custom_name ?? '').trim() || undefined
  const defaultCode = String(rec.default_code ?? '').trim() || defaultCodeForId(id)
  const displayName = hasCustomNameField
    ? (customName || defaultCode)
    : (String(rec.display_name ?? '').trim() || customName || defaultCode)
  const rawState = String(rec.pool_state ?? rec.status ?? '').trim().toLowerCase()
  const poolState: 'idle' | 'busy' | 'roaming' = rawState === 'busy'
    ? 'busy'
    : rawState === 'roaming'
      ? 'roaming'
      : 'idle'
  const totalOrders = Number(rec.total_orders_served)
  const totalRoams = Number(rec.total_roams_completed)
  const currentWo = String(rec.current_work_order_id ?? '').trim() || undefined
  const recentWoIds = Array.isArray(rec.recent_work_order_ids)
    ? rec.recent_work_order_ids.map(x => String(x ?? '').trim()).filter(Boolean)
    : undefined
  const lastReleasedAt = String(rec.last_released_at ?? '').trim() || undefined
  return {
    poolWorkerId: id,
    hasCustomNameField,
    defaultCode,
    ...(customName ? { customName } : {}),
    displayName,
    poolState,
    ...(currentWo ? { currentWorkOrderId: currentWo } : {}),
    ...(recentWoIds && recentWoIds.length > 0 ? { recentWorkOrderIds: recentWoIds } : {}),
    ...(Number.isFinite(totalOrders) && totalOrders >= 0 ? { totalOrdersServed: Math.trunc(totalOrders) } : {}),
    ...(Number.isFinite(totalRoams) && totalRoams >= 0 ? { totalRoamsCompleted: Math.trunc(totalRoams) } : {}),
    ...(lastReleasedAt ? { lastReleasedAt } : {}),
  }
}

/**
 * Manages the host's persistent reusable Worker pool (`wpool_01`, `wpool_02`, ...) and each Worker's
 * isolated sanitized personal long-term memory file (`<stateDir>/worker-pool/<pool_worker_id>/memory.md`).
 */
export class WorkerPoolManager {
  private syncInFlight?: Promise<{ synced: boolean; profiles: PersistedPoolWorkerProfile[] }>
  private pendingResync?: {
    promise: Promise<{ synced: boolean; profiles: PersistedPoolWorkerProfile[] }>
    resolve: (res: { synced: boolean; profiles: PersistedPoolWorkerProfile[] }) => void
    reject: (err: unknown) => void
    signal?: AbortSignal
    waiters: number
  }
  private readonly syncedMemorySummaryHashByPoolId = new Map<string, string>()

  constructor(private readonly opts: WorkerPoolManagerOptions) {}

  private nowIso(): string {
    return new Date(this.opts.nowMs ? this.opts.nowMs() : Date.now()).toISOString()
  }

  /** Returns `<stateDir>/worker-pool`. */
  poolRootDir(): string {
    return resolve(join(this.opts.stateDir, 'worker-pool'))
  }

  /**
   * Returns and ensures `<stateDir>/worker-pool/<pool_worker_id>` — the permanent home workspace directory
   * for this Worker's single continuous DSH Session (`pool-worker-<pool_worker_id>`, CM-017).
   */
  poolWorkerHomeDir(poolWorkerId: string): string {
    const clean = normalizePoolWorkerId(poolWorkerId)
    if (!clean) {
      throw new Error(`Invalid pool_worker_id: ${poolWorkerId}`)
    }
    const root = this.poolRootDir()
    const dir = resolve(join(root, clean))
    if (!dir.startsWith(root)) {
      throw new Error(`Resolved home dir escaped worker-pool root: ${dir}`)
    }
    mkdirSync(dir, { recursive: true })
    return dir
  }

  /** Resolves the configured soft cap for `worker_pool.spawn_idle` (option -> env -> DEFAULT_MAX_POOL_WORKERS). */
  maxPoolWorkers(): number {
    const rawOpt = typeof this.opts.maxPoolWorkers === 'function'
      ? this.opts.maxPoolWorkers()
      : this.opts.maxPoolWorkers
    if (typeof rawOpt === 'number' && Number.isFinite(rawOpt) && rawOpt >= 1) {
      return Math.trunc(rawOpt)
    }
    const env = this.opts.env ?? process.env
    const rawEnv = String(env.DSH_OPS_MAX_POOL_WORKERS ?? env.OPS_WORKER_POOL_MAX_WORKERS ?? '').trim()
    if (/^\d+$/.test(rawEnv)) {
      const parsed = Number.parseInt(rawEnv, 10)
      if (parsed >= 1) return parsed
    }
    return DEFAULT_MAX_POOL_WORKERS
  }

  /** Returns the validated personal long-term memory file path `<stateDir>/worker-pool/<pool_worker_id>/memory.md`. */
  memoryFilePath(poolWorkerId: string): string {
    const clean = normalizePoolWorkerId(poolWorkerId)
    if (!clean) {
      throw new Error(`Invalid pool_worker_id: ${poolWorkerId}`)
    }
    const root = this.poolRootDir()
    const target = resolve(join(root, clean, 'memory.md'))
    if (!target.startsWith(root)) {
      throw new Error(`Resolved memory path escaped worker-pool root: ${target}`)
    }
    return target
  }

  /** Lists all persisted persistent-pool Worker profiles sorted deterministically by ID. */
  listProfiles(): PersistedPoolWorkerProfile[] {
    const out: PersistedPoolWorkerProfile[] = []
    for (const k of this.opts.store.keys(KV.ops.workerPoolProfileById)) {
      const p = this.opts.store.get(k)
      if (p && normalizePoolWorkerId(p.poolWorkerId)) out.push(p)
    }
    return out.sort((a, b) => a.poolWorkerId.localeCompare(b.poolWorkerId))
  }

  /** Fetches one persistent-pool Worker profile by `pool_worker_id`. */
  getProfile(poolWorkerId: string): PersistedPoolWorkerProfile | undefined {
    const clean = normalizePoolWorkerId(poolWorkerId)
    if (!clean) return undefined
    return this.opts.store.get(KV.ops.workerPoolProfileById(clean))
  }

  /** Finds the persistent Worker profile currently bound to a specific work order (if any). */
  findByWorkOrder(workOrderId: string): PersistedPoolWorkerProfile | undefined {
    const wo = String(workOrderId ?? '').trim()
    if (!wo) return undefined
    return this.listProfiles().find(p => p.currentWorkOrderId === wo)
  }

  /** Finds the persistent Worker profile currently bound to a specific active roam session (if any). */
  findByRoamId(roamId: string): PersistedPoolWorkerProfile | undefined {
    const rid = String(roamId ?? '').trim()
    if (!rid) return undefined
    return this.listProfiles().find(p => p.currentRoamId === rid)
  }

  /** Persists a profile update in SQLite KV and refreshes the memory file header if needed. */
  saveProfile(profile: PersistedPoolWorkerProfile): PersistedPoolWorkerProfile {
    const cleanId = normalizePoolWorkerId(profile.poolWorkerId)
    if (!cleanId) throw new Error(`Invalid pool_worker_id: ${profile.poolWorkerId}`)
    const normalized: PersistedPoolWorkerProfile = {
      ...profile,
      poolWorkerId: cleanId,
      defaultCode: profile.defaultCode?.trim() || defaultCodeForId(cleanId),
      displayName: (profile.customName?.trim() || profile.displayName?.trim() || profile.defaultCode?.trim() || defaultCodeForId(cleanId)),
      updatedAt: this.nowIso(),
    }
    this.opts.store.set(KV.ops.workerPoolProfileById(cleanId), normalized)
    this.ensureMemoryFile(normalized)
    return normalized
  }

  /** Ensures `<stateDir>/worker-pool/<pool_worker_id>/memory.md` exists and reflects the latest `displayName`. */
  ensureMemoryFile(profile: Pick<PersistedPoolWorkerProfile, 'poolWorkerId' | 'displayName' | 'customName'>, seedSummary?: string): string {
    const filePath = this.memoryFilePath(profile.poolWorkerId)
    const header = this.buildMemoryHeader(profile)
    if (!existsSync(filePath)) {
      const cleanSeed = seedSummary ? sanitizePoolMemoryText(seedSummary).slice(0, MAX_MEMORY_ENTRY_CHARS) : ''
      const body = cleanSeed
        ? `${header}\n## 历史同步摘要\n\n${cleanSeed}\n`
        : `${header}\n`
      writeTextAtomic(filePath, body)
      return filePath
    }
    try {
      const existing = readFileSync(filePath, 'utf8')
      const normalizedExisting = existing.replace(/\r\n/g, '\n')
      if (normalizedExisting.startsWith('# ') && !normalizedExisting.startsWith(header)) {
        const rest = normalizedExisting.replace(/^# [^\n]*(?:\n- [^\n]*)*(?:\n)?/, '')
        writeTextAtomic(filePath, `${header}\n${rest.replace(/^\n+/, '')}`)
      }
    } catch {
      // Non-fatal if header update fails
    }
    return filePath
  }

  private buildMemoryHeader(profile: Pick<PersistedPoolWorkerProfile, 'poolWorkerId' | 'displayName' | 'customName'>): string {
    const titleName = sanitizePoolMemoryText(profile.customName || profile.displayName || profile.poolWorkerId)
    return [
      `# ${titleName}（${profile.poolWorkerId}）· 持久 Worker 个人长期记忆档案`,
      `- 身份编号：\`${profile.poolWorkerId}\``,
      `- 当前名称：${titleName}`,
      `- 安全约定：仅记录脱敏排查经验与漫游感悟，严禁保存任何密钥、令牌、机台授权、客户私密文件或敏感原文。`,
      '',
    ].join('\n')
  }

  /** Reads a bounded, redacted excerpt of `<pool_worker_id>/memory.md` suitable for system prompt injection or T sync. */
  readMemorySummary(poolWorkerId: string, maxChars = DEFAULT_PROMPT_MEMORY_CHARS): string {
    const clean = normalizePoolWorkerId(poolWorkerId)
    if (!clean) return ''
    const filePath = this.memoryFilePath(clean)
    if (!existsSync(filePath)) return ''
    try {
      const raw = readFileSync(filePath, 'utf8')
      const sanitized = sanitizePoolMemoryText(raw)
      if (sanitized.length <= maxChars) return sanitized
      return `${sanitized.slice(0, Math.max(200, Math.floor(maxChars * 0.25)))}\n\n…（更早记录已折叠）…\n\n${sanitized.slice(-Math.max(400, Math.floor(maxChars * 0.7)))}`
    } catch {
      return ''
    }
  }

  /** Appends a sanitized markdown reflection entry to `<pool_worker_id>/memory.md`, enforcing a rolling 64 KiB cap. */
  appendMemoryEntry(poolWorkerId: string, heading: string, body: string): boolean {
    const cleanId = normalizePoolWorkerId(poolWorkerId)
    if (!cleanId) return false
    const cleanBody = sanitizePoolMemoryText(body).slice(0, MAX_MEMORY_ENTRY_CHARS)
    if (!cleanBody) return false
    const profile = this.getProfile(cleanId) ?? this.createLocalProfile(cleanId)
    const filePath = this.ensureMemoryFile(profile)
    const safeHeading = sanitizePoolMemoryText(heading).slice(0, 160) || '经验记录'
    const entry = `\n## [${this.nowIso()}] ${safeHeading}\n\n${cleanBody}\n`
    let next = ''
    try {
      next = `${readFileSync(filePath, 'utf8').trimEnd()}\n${entry}`
    } catch {
      next = `${this.buildMemoryHeader(profile)}\n${entry}`
    }
    // Enforce bounded rolling memory file size (`<= 64 KiB`), keeping header + newest entries
    if (Buffer.byteLength(next, 'utf8') > MAX_MEMORY_FILE_BYTES) {
      const header = this.buildMemoryHeader(profile)
      const sections = next.split(/\n(?=## \[)/).slice(1)
      const kept: string[] = []
      let budget = MAX_MEMORY_FILE_BYTES - Buffer.byteLength(header, 'utf8') - 256
      for (let i = sections.length - 1; i >= 0; i--) {
        const sec = `\n${sections[i]}`
        const secBytes = Buffer.byteLength(sec, 'utf8')
        if (secBytes > budget && kept.length > 0) break
        kept.unshift(sec)
        budget -= secBytes
      }
      next = `${header}\n${kept.join('').trimStart()}`
    }
    writeTextAtomic(filePath, next)
    return true
  }

  /** Records a sanitized single-order lesson learned into `<pool_worker_id>/memory.md`. */
  appendOrderReflection(poolWorkerId: string, opts: {
    workOrderId: string
    releaseReason: string
    reflection: string
  }): boolean {
    return this.appendMemoryEntry(
      poolWorkerId,
      `工单总结 · ${opts.workOrderId} (${opts.releaseReason})`,
      opts.reflection,
    )
  }

  /** Records a sanitized roaming reflection into `<pool_worker_id>/memory.md`. */
  appendRoamReflection(poolWorkerId: string, opts: {
    roamId: string
    topicTitle?: string
    summary: string
  }): boolean {
    const topicPart = opts.topicTitle ? ` · ${opts.topicTitle}` : ''
    return this.appendMemoryEntry(
      poolWorkerId,
      `漫游感悟 · ${opts.roamId}${topicPart}`,
      opts.summary,
    )
  }

  /** Returns true if `<pool_worker_id>/memory.md` already contains at least one non-boilerplate reflection entry. */
  hasSubstantiveMemory(poolWorkerId: string): boolean {
    const clean = normalizePoolWorkerId(poolWorkerId)
    if (!clean) return false
    const filePath = this.memoryFilePath(clean)
    if (!existsSync(filePath)) return false
    try {
      const raw = readFileSync(filePath, 'utf8').replace(/\r\n/g, '\n')
      const sections = raw.split(/\n(?=## )/).slice(1)
      for (const sec of sections) {
        const body = sec.replace(/^## [^\n]*\n?/, '').trim()
        if (body && !isBoilerplateMemoryReflection(body)) {
          return true
        }
      }
      return false
    } catch {
      return false
    }
  }

  /** Returns true if `<pool_worker_id>/memory.md` already records a substantive entry mentioning `workOrderId`. */
  hasOrderMemoryEntry(poolWorkerId: string, workOrderId: string): boolean {
    const clean = normalizePoolWorkerId(poolWorkerId)
    const wo = String(workOrderId ?? '').trim()
    if (!clean || !wo) return false
    const filePath = this.memoryFilePath(clean)
    if (!existsSync(filePath)) return false
    try {
      const raw = readFileSync(filePath, 'utf8').replace(/\r\n/g, '\n')
      const sections = raw.split(/\n(?=## )/).slice(1)
      for (const sec of sections) {
        if (!sec.includes(wo)) continue
        const body = sec.replace(/^## [^\n]*\n?/, '').trim()
        if (body && !isBoilerplateMemoryReflection(body)) {
          return true
        }
      }
      return false
    } catch {
      return false
    }
  }

  /** Updates a persistent Worker's self-chosen `custom_name` immediately across KV, active leases, and `memory.md`. */
  applyCustomName(poolWorkerId: string, customName: string, displayName?: string): PersistedPoolWorkerProfile | undefined {
    const cleanId = normalizePoolWorkerId(poolWorkerId)
    const cleanName = sanitizePoolMemoryText(customName).slice(0, 40)
    if (!cleanId || !cleanName) return undefined
    const existing = this.getProfile(cleanId) ?? this.createLocalProfile(cleanId)
    const nextDisplay = sanitizePoolMemoryText(displayName || cleanName) || cleanName
    const updated = this.saveProfile({
      ...existing,
      customName: cleanName,
      displayName: nextDisplay,
    })
    this.opts.onProfileCustomNameChanged?.(cleanId, cleanName, updated.displayName)
    return updated
  }

  /** Clears a persistent Worker's local `customName` cache back to `defaultCode` and refreshes `memory.md` header (CM-016 v1.1). */
  clearCustomName(poolWorkerId: string, fallbackDisplayName?: string): PersistedPoolWorkerProfile | undefined {
    const cleanId = normalizePoolWorkerId(poolWorkerId)
    if (!cleanId) return undefined
    const existing = this.getProfile(cleanId)
    if (!existing) return undefined
    const defaultCode = existing.defaultCode?.trim() || defaultCodeForId(cleanId)
    const nextDisplay = sanitizePoolMemoryText(fallbackDisplayName || defaultCode) || defaultCode
    const nextProfile: PersistedPoolWorkerProfile = {
      ...existing,
      defaultCode,
      displayName: nextDisplay,
    }
    delete nextProfile.customName
    const updated = this.saveProfile(nextProfile)
    this.opts.onProfileCustomNameChanged?.(cleanId, undefined, updated.displayName)
    return updated
  }

  /**
   * Idempotently backfills real sanitized work-order experience into `memory.md` for persistent Workers whose
   * `memory.md` is currently empty (4-line header only) or holds only legacy fixed boilerplate (CM-016 v1.1).
   */
  async backfillLegacyMemories(opts: {
    poolWorkerIds?: readonly string[]
    maxWorkers?: number
    signal?: AbortSignal
  } = {}): Promise<{ checked: number; backfilled: string[]; skipped: number }> {
    if (!this.opts.extractOrderReflection) {
      return { checked: 0, backfilled: [], skipped: 0 }
    }
    const targetFilter = opts.poolWorkerIds
      ? new Set(opts.poolWorkerIds.map(normalizePoolWorkerId).filter(Boolean))
      : undefined
    const allLeases = this.opts.listAllWorkLeases?.() ?? this.opts.listActiveWorkLeases?.() ?? []
    const leasesByPoolId = new Map<string, WorkerPoolLeaseSummary[]>()
    for (const lease of allLeases) {
      const pid = normalizePoolWorkerId(lease.poolWorkerId)
      if (!pid || !lease.woId) continue
      const list = leasesByPoolId.get(pid) ?? []
      list.push(lease)
      leasesByPoolId.set(pid, list)
    }

    const profiles = this.listProfiles().filter(p => !targetFilter || targetFilter.has(p.poolWorkerId))
    const limit = typeof opts.maxWorkers === 'number' && opts.maxWorkers > 0 ? Math.trunc(opts.maxWorkers) : profiles.length
    let checked = 0
    let skipped = 0
    const backfilled: string[] = []

    for (const profile of profiles.slice(0, limit)) {
      if (opts.signal?.aborted) break
      checked++
      if (this.hasSubstantiveMemory(profile.poolWorkerId)) {
        skipped++
        continue
      }
      const boundLeases = (leasesByPoolId.get(profile.poolWorkerId) ?? [])
        .slice()
        .sort((a, b) => compareIsoDesc(a.updatedAt, b.updatedAt))
      const candidateWoIds = mergeRecentWorkOrderIds(
        profile.recentWorkOrderIds,
        profile.currentWorkOrderId,
        boundLeases.map(l => l.woId),
      )
      if (candidateWoIds.length === 0) {
        skipped++
        continue
      }
      let wroteAny = false
      for (const woId of candidateWoIds.slice(0, 2)) {
        if (opts.signal?.aborted) break
        if (this.hasOrderMemoryEntry(profile.poolWorkerId, woId)) continue
        try {
          const extracted = await this.opts.extractOrderReflection({
            poolWorkerId: profile.poolWorkerId,
            workOrderId: woId,
            signal: opts.signal,
          })
          const cleanReflection = extracted ? sanitizePoolMemoryText(extracted) : ''
          if (cleanReflection && !isBoilerplateMemoryReflection(cleanReflection)) {
            const isCurrent = profile.currentWorkOrderId === woId
            this.appendOrderReflection(profile.poolWorkerId, {
              workOrderId: woId,
              releaseReason: isCurrent ? 'in_progress_backfill' : 'legacy_backfill',
              reflection: cleanReflection,
            })
            wroteAny = true
            break
          }
        } catch {
          // Non-fatal per-order backfill error
        }
      }
      if (wroteAny) {
        const refreshed = this.getProfile(profile.poolWorkerId)
        if (refreshed) {
          this.saveProfile({
            ...refreshed,
            recentWorkOrderIds: candidateWoIds,
          })
        }
        backfilled.push(profile.poolWorkerId)
      } else {
        skipped++
      }
    }
    return { checked, backfilled, skipped }
  }

  private createLocalProfile(poolWorkerId: string, init: Partial<PersistedPoolWorkerProfile> = {}): PersistedPoolWorkerProfile {
    const now = this.nowIso()
    const defaultCode = init.defaultCode?.trim() || defaultCodeForId(poolWorkerId)
    const customName = init.customName?.trim() || undefined
    return this.saveProfile({
      poolWorkerId,
      defaultCode,
      ...(customName ? { customName } : {}),
      displayName: init.displayName?.trim() || customName || defaultCode,
      poolState: init.poolState ?? 'idle',
      ...(init.currentWorkOrderId ? { currentWorkOrderId: init.currentWorkOrderId } : {}),
      ...(init.currentInstanceKey ? { currentInstanceKey: init.currentInstanceKey } : {}),
      ...(init.currentRoamId ? { currentRoamId: init.currentRoamId } : {}),
      ...(init.recentWorkOrderIds && init.recentWorkOrderIds.length > 0
        ? { recentWorkOrderIds: mergeRecentWorkOrderIds(init.recentWorkOrderIds, init.currentWorkOrderId) }
        : (init.currentWorkOrderId ? { recentWorkOrderIds: [init.currentWorkOrderId] } : {})),
      totalOrdersServed: init.totalOrdersServed ?? 0,
      totalRoamsCompleted: init.totalRoamsCompleted ?? 0,
      ...(init.lastReleasedAt ? { lastReleasedAt: init.lastReleasedAt } : {}),
      createdAt: init.createdAt ?? now,
      updatedAt: now,
    })
  }

  private nextLocalPoolWorkerId(): string {
    const existingIds = new Set(this.listProfiles().map(p => p.poolWorkerId))
    for (let i = 1; i <= 9999; i++) {
      const candidate = `wpool_${String(i).padStart(2, '0')}`
      if (!existingIds.has(candidate)) return candidate
    }
    return `wpool_${Date.now()}`
  }

  private resolveLegacyIdleAdoptMax(): number {
    const raw = (this.opts.env ?? process.env).OPS_LEGACY_IDLE_ADOPT_MAX
    if (raw === undefined || String(raw).trim() === '') return DEFAULT_LEGACY_IDLE_ADOPT_MAX
    const parsed = Number.parseInt(String(raw).trim(), 10)
    if (!Number.isFinite(parsed) || parsed < 0) return DEFAULT_LEGACY_IDLE_ADOPT_MAX
    return Math.trunc(parsed)
  }

  private readLiveAdoptableLeases(): WorkerPoolLeaseSummary[] {
    const source = this.opts.listActiveWorkLeases?.() ?? this.opts.listAllWorkLeases?.() ?? []
    return source.filter(isLiveAdoptableWorkerLease)
  }

  /**
   * Rule A (idempotent): ensures every active/paused `worker` lease (excluding `kb_summary`, removed, or admin-stopped)
   * has a persistent `poolWorkerId` bound onto the local lease and a corresponding `busy` profile in `KV.ops.workerPoolProfileById`.
   * Returns a fallback map of `leaseKey -> poolWorkerId` for leases adopted in this pass.
   */
  private adoptLegacyActiveLeases(sourceLeases?: ReadonlyArray<WorkerPoolLeaseSummary>): {
    adoptedBusy: string[]
    resolvedByLeaseKey: Map<string, string>
  } {
    const raw = sourceLeases ?? this.opts.listAllWorkLeases?.() ?? this.opts.listActiveWorkLeases?.() ?? []
    const liveLeases = raw
      .filter(isLiveAdoptableWorkerLease)
      .sort((a, b) => (a.woId || '').localeCompare(b.woId || '') || (a.instanceKey || '').localeCompare(b.instanceKey || ''))

    const liveWorkerCountByWo = new Map<string, number>()
    const claimedPoolIds = new Set<string>()
    for (const lease of liveLeases) {
      liveWorkerCountByWo.set(lease.woId, (liveWorkerCountByWo.get(lease.woId) ?? 0) + 1)
      const existingPid = normalizePoolWorkerId(lease.poolWorkerId)
      if (existingPid) {
        claimedPoolIds.add(existingPid)
        // Ensure a local profile exists for any already-bound live worker lease so sync never drops it
        if (!this.getProfile(existingPid)) {
          this.createLocalProfile(existingPid, {
            poolState: 'busy',
            currentWorkOrderId: lease.woId,
            ...(lease.instanceKey ? { currentInstanceKey: lease.instanceKey } : {}),
            totalOrdersServed: 1,
          })
        }
      }
    }

    const adoptedBusy: string[] = []
    const resolvedByLeaseKey = new Map<string, string>()

    for (const lease of liveLeases) {
      if (normalizePoolWorkerId(lease.poolWorkerId)) continue
      const profiles = this.listProfiles()
      let matched: PersistedPoolWorkerProfile | undefined

      // Priority 1: match existing profile by exact `currentInstanceKey`
      if (lease.instanceKey) {
        matched = profiles.find(
          p => p.currentInstanceKey === lease.instanceKey && !claimedPoolIds.has(p.poolWorkerId),
        )
      }
      // Priority 2: when this work order has only one live worker lease, reuse unambiguous `currentWorkOrderId` match
      if (!matched && (liveWorkerCountByWo.get(lease.woId) ?? 0) === 1) {
        matched = profiles.find(
          p => p.currentWorkOrderId === lease.woId
            && !claimedPoolIds.has(p.poolWorkerId)
            && (!p.currentInstanceKey || !lease.instanceKey || p.currentInstanceKey === lease.instanceKey),
        )
      }

      const poolWorkerId = matched?.poolWorkerId ?? this.nextLocalPoolWorkerId()
      claimedPoolIds.add(poolWorkerId)

      if (lease.instanceKey) {
        this.opts.bindLeasePoolWorkerId?.(lease.instanceKey, poolWorkerId)
        resolvedByLeaseKey.set(lease.instanceKey, poolWorkerId)
      }

      if (matched) {
        this.saveProfile({
          ...matched,
          poolState: 'busy',
          currentWorkOrderId: lease.woId,
          ...(lease.instanceKey ? { currentInstanceKey: lease.instanceKey } : {}),
          currentRoamId: undefined,
          recentWorkOrderIds: mergeRecentWorkOrderIds(matched.recentWorkOrderIds, lease.woId),
          totalOrdersServed: Math.max(1, matched.totalOrdersServed ?? 0),
        })
      } else {
        this.createLocalProfile(poolWorkerId, {
          poolState: 'busy',
          currentWorkOrderId: lease.woId,
          ...(lease.instanceKey ? { currentInstanceKey: lease.instanceKey } : {}),
          recentWorkOrderIds: [lease.woId],
          totalOrdersServed: 1,
        })
      }

      adoptedBusy.push(poolWorkerId)
    }

    return { adoptedBusy, resolvedByLeaseKey }
  }

  /**
   * Idempotently adopts pre-CM-016 legacy Workers into the persistent Worker pool:
   * - Rule A: every active/paused `worker` lease (excluding `kb_summary`, removed, or admin-stopped) without a
   *   `poolWorkerId` is assigned a `wpool_XX` ID, persisted back onto the local lease, and saved as `busy`.
   * - Rule B (one-time migration guarded by `KV.ops.workerPoolLegacyIdleAdoptedAt`): deduplicated historical
   *   terminal `worker` work orders (capped by `OPS_LEGACY_IDLE_ADOPT_MAX`, default 10) are adopted as reusable `idle`
   *   pool Workers so the idle pool and bulletin-board roaming are immediately ready after upgrade.
   */
  adoptLegacyWorkers(): AdoptLegacyWorkersResult {
    const allLeases = this.opts.listAllWorkLeases?.()
    const { adoptedBusy } = this.adoptLegacyActiveLeases(allLeases)

    if (!allLeases) {
      return { adoptedBusy, adoptedIdle: [], skippedIdleAlreadyMigrated: false }
    }

    if (this.opts.store.get(KV.ops.workerPoolLegacyIdleAdoptedAt)) {
      return { adoptedBusy, adoptedIdle: [], skippedIdleAlreadyMigrated: true }
    }

    const maxIdle = this.resolveLegacyIdleAdoptMax()
    if (maxIdle <= 0) {
      return { adoptedBusy, adoptedIdle: [], skippedIdleAlreadyMigrated: false }
    }

    // Re-read after Rule A so newly bound active work orders are excluded from historical idle adoption
    const refreshedAll = this.opts.listAllWorkLeases?.() ?? allLeases
    const excludedWoIds = new Set<string>()
    for (const lease of refreshedAll) {
      if (lease.workerRole !== 'worker') continue
      if (isLiveAdoptableWorkerLease(lease) || normalizePoolWorkerId(lease.poolWorkerId)) {
        excludedWoIds.add(lease.woId)
      }
    }
    for (const p of this.listProfiles()) {
      if (p.currentWorkOrderId) excludedWoIds.add(p.currentWorkOrderId)
    }

    // Deduplicate historical terminal worker leases by `woId`, keeping the latest `updatedAt` per work order
    const latestHistoricalByWo = new Map<string, WorkerPoolLeaseSummary>()
    for (const lease of refreshedAll) {
      if (!lease.woId) continue
      if (excludedWoIds.has(lease.woId)) continue
      if (!isHistoricalTerminalLegacyWorkerLease(lease)) continue
      const prev = latestHistoricalByWo.get(lease.woId)
      if (!prev || compareIsoDesc(lease.updatedAt, prev.updatedAt) < 0) {
        latestHistoricalByWo.set(lease.woId, lease)
      }
    }

    const candidates = [...latestHistoricalByWo.values()]
      .sort((a, b) => compareIsoDesc(a.updatedAt, b.updatedAt) || (a.woId || '').localeCompare(b.woId || ''))
      .slice(0, maxIdle)

    const adoptedIdle: string[] = []
    const now = this.nowIso()
    for (const lease of candidates) {
      const poolWorkerId = this.nextLocalPoolWorkerId()
      if (lease.instanceKey) {
        this.opts.bindLeasePoolWorkerId?.(lease.instanceKey, poolWorkerId)
      }
      this.createLocalProfile(poolWorkerId, {
        poolState: 'idle',
        recentWorkOrderIds: lease.woId ? [lease.woId] : undefined,
        totalOrdersServed: 1,
        lastReleasedAt: lease.updatedAt || now,
      })
      adoptedIdle.push(poolWorkerId)
    }

    this.opts.store.set(KV.ops.workerPoolLegacyIdleAdoptedAt, now)
    if (adoptedBusy.length > 0 || adoptedIdle.length > 0) {
      this.opts.logger?.info?.(
        '[worker-pool] adopted legacy Workers into persistent pool (busy=%d, idle=%d)',
        adoptedBusy.length,
        adoptedIdle.length,
      )
    }
    return { adoptedBusy, adoptedIdle, skippedIdleAlreadyMigrated: false }
  }

  /**
   * Synchronizes the full persistent Worker pool snapshot (`full_snapshot: true`) with M via Agent Center T
   * (`POST /org/worker-pool/sync`), reporting live work-order connection states, roam support, and pulling back
   * authoritative `custom_name` / `display_name` / counters to drive the Agent management page Worker cards.
   */
  async syncWithServer(
    signal?: AbortSignal,
    opts: { markOffline?: boolean } = {},
  ): Promise<{ synced: boolean; profiles: PersistedPoolWorkerProfile[] }> {
    if (opts.markOffline) {
      return this.syncWithServerInner(signal, opts)
    }
    if (this.syncInFlight) {
      if (!this.pendingResync) {
        let resolve!: (res: { synced: boolean; profiles: PersistedPoolWorkerProfile[] }) => void
        let reject!: (err: unknown) => void
        const promise = new Promise<{ synced: boolean; profiles: PersistedPoolWorkerProfile[] }>((res, rej) => {
          resolve = res
          reject = rej
        })
        this.pendingResync = {
          promise,
          resolve,
          reject,
          signal,
          waiters: 1,
        }
      } else {
        this.pendingResync.waiters++
        // Multiple waiters coalesced into one follow-up pass: do not let one caller's signal cancel the others.
        this.pendingResync.signal = undefined
      }
      return this.pendingResync.promise
    }
    return this.launchSyncPass(signal)
  }

  private launchSyncPass(
    signal?: AbortSignal,
  ): Promise<{ synced: boolean; profiles: PersistedPoolWorkerProfile[] }> {
    const run = this.syncWithServerInner(signal, {}).finally(() => {
      if (this.syncInFlight === run) {
        this.syncInFlight = undefined
      }
      const next = this.pendingResync
      if (next && !this.syncInFlight) {
        this.pendingResync = undefined
        const nextSignal = next.signal && !next.signal.aborted ? next.signal : undefined
        this.launchSyncPass(nextSignal).then(next.resolve, next.reject)
      }
    })
    this.syncInFlight = run
    return run
  }

  private async syncWithServerInner(
    signal?: AbortSignal,
    opts: { markOffline?: boolean } = {},
  ): Promise<{ synced: boolean; profiles: PersistedPoolWorkerProfile[] }> {
    // Lightweight Rule A safety pass: ensure any live active/paused worker lease recovered via legacy paths is bound first
    const adoptedInPass = opts.markOffline ? undefined : this.adoptLegacyActiveLeases()

    const activeLeases = this.readLiveAdoptableLeases()
    const busyByPoolId = new Map<string, {
      woId: string
      instanceKey?: string
      runId?: string
      workerActorId?: string
      workOrderConnected?: boolean
      turnRunning?: boolean
      updatedAt?: string
    }>()
    for (const lease of activeLeases) {
      const pid = normalizePoolWorkerId(lease.poolWorkerId)
        || (lease.instanceKey ? normalizePoolWorkerId(adoptedInPass?.resolvedByLeaseKey.get(lease.instanceKey)) : '')
      if (pid) {
        busyByPoolId.set(pid, {
          woId: lease.woId,
          instanceKey: lease.instanceKey,
          runId: lease.runId,
          workerActorId: lease.workerActorId,
          workOrderConnected: lease.workOrderConnected,
          turnRunning: lease.turnRunning,
          updatedAt: lease.updatedAt,
        })
      }
    }

    // Reconcile local profiles against live leases first (preserving active roaming & standby work-order binding!)
    const localProfiles = this.listProfiles()
    for (const p of localProfiles) {
      const liveLease = busyByPoolId.get(p.poolWorkerId)
      if (p.poolState === 'roaming' && p.currentRoamId) {
        if (liveLease && (p.currentWorkOrderId !== liveLease.woId || p.currentInstanceKey !== liveLease.instanceKey)) {
          this.saveProfile({
            ...p,
            currentWorkOrderId: liveLease.woId,
            currentInstanceKey: liveLease.instanceKey,
          })
        } else if (!liveLease && (p.currentWorkOrderId || p.currentInstanceKey)) {
          this.saveProfile({
            ...p,
            currentWorkOrderId: undefined,
            currentInstanceKey: undefined,
          })
        }
      } else if (liveLease) {
        if (p.poolState !== 'busy' || p.currentWorkOrderId !== liveLease.woId || p.currentInstanceKey !== liveLease.instanceKey) {
          this.saveProfile({
            ...p,
            poolState: 'busy',
            currentWorkOrderId: liveLease.woId,
            currentInstanceKey: liveLease.instanceKey,
            currentRoamId: undefined,
          })
        }
      } else if (p.poolState === 'busy') {
        // Stale busy state with no active local work-order lease -> restore to idle
        this.saveProfile({
          ...p,
          poolState: 'idle',
          currentWorkOrderId: undefined,
          currentInstanceKey: undefined,
        })
      }
    }

    const client = this.opts.masterClient()
    if (!client) return { synced: false, profiles: this.listProfiles() }

    const now = this.nowIso()
    const sentSummaryHashes = new Map<string, string>()
    const localEmptySummaryIds = new Set<string>()
    let summaryBudgetRemaining = MAX_SYNC_MEMORY_SUMMARY_BYTES
    const payloadWorkers: WorkerPoolSyncItem[] = this.listProfiles().map(p => {
      const liveLease = busyByPoolId.get(p.poolWorkerId)
      const isOffline = opts.markOffline === true
      const status: WorkerPoolSyncItem['status'] = isOffline
        ? 'offline'
        : p.poolState === 'roaming'
          ? 'roaming'
          : (p.poolState === 'busy' || Boolean(liveLease))
            ? 'busy'
            : 'idle'
      // Standby bound Workers keep their original `current_work_order_id` intact during roaming!
      const boundWoId = (status === 'busy' || status === 'roaming') ? (liveLease?.woId ?? p.currentWorkOrderId ?? '') : ''
      const workOrderTurnRunning = Boolean(boundWoId && liveLease?.turnRunning)

      let memorySummary: string | undefined
      if (!isOffline) {
        const rawSummary = this.readMemorySummary(p.poolWorkerId, DEFAULT_SYNC_SUMMARY_CHARS)
        if (!rawSummary) {
          localEmptySummaryIds.add(p.poolWorkerId)
        } else {
          const summaryHash = hashMemorySummary(rawSummary)
          if (summaryHash !== this.syncedMemorySummaryHashByPoolId.get(p.poolWorkerId)) {
            const summaryBytes = Buffer.byteLength(JSON.stringify(rawSummary), 'utf8')
            if (summaryBytes <= summaryBudgetRemaining) {
              memorySummary = rawSummary
              sentSummaryHashes.set(p.poolWorkerId, summaryHash)
              summaryBudgetRemaining -= summaryBytes
            }
          }
        }
      }

      return {
        pool_worker_id: p.poolWorkerId,
        default_code: p.defaultCode,
        status,
        connected: !isOffline,
        roam_supported: true,
        roam_protocol: WORKER_POOL_ROAM_PROTOCOL,
        current_work_order_id: boundWoId,
        current_run_id: boundWoId ? (liveLease?.runId ?? '') : '',
        current_worker_actor_id: boundWoId ? (liveLease?.workerActorId ?? '') : '',
        work_order_connected: boundWoId ? Boolean(liveLease?.workOrderConnected) : false,
        work_order_turn_running: workOrderTurnRunning,
        last_active_at: liveLease?.updatedAt ?? p.updatedAt ?? now,
        ...(memorySummary !== undefined ? { memory_summary: memorySummary } : {}),
      }
    })

    try {
      const syncPayloadBase = {
        host_id: this.opts.hostId(),
        full_snapshot: true,
        max_pool_workers: this.maxPoolWorkers(),
      }
      let resp: { ok?: boolean; profiles?: Array<Record<string, unknown>> }
      let strippedSummariesOn413 = false
      try {
        resp = await client.syncWorkerPool(
          {
            ...syncPayloadBase,
            workers: payloadWorkers,
          },
          signal,
        )
      } catch (err) {
        if (isPayloadTooLargeError(err) && payloadWorkers.some(w => Boolean(w.memory_summary))) {
          strippedSummariesOn413 = true
          const strippedWorkers: WorkerPoolSyncItem[] = payloadWorkers.map(({ memory_summary: _omitted, ...rest }) => rest)
          this.opts.logger?.warn?.(
            '[worker-pool] syncWithServer received HTTP 413 (%d workers, %d summaries); retrying once without memory_summary',
            payloadWorkers.length,
            sentSummaryHashes.size,
          )
          resp = await client.syncWorkerPool(
            {
              ...syncPayloadBase,
              workers: strippedWorkers,
            },
            signal,
          )
        } else {
          throw err
        }
      }
      if (!strippedSummariesOn413) {
        for (const [pid, summaryHash] of sentSummaryHashes) {
          this.syncedMemorySummaryHashByPoolId.set(pid, summaryHash)
        }
        for (const pid of localEmptySummaryIds) {
          this.syncedMemorySummaryHashByPoolId.delete(pid)
        }
      }
      const remoteProfiles = Array.isArray(resp.profiles) ? resp.profiles : []
      // Recompute authoritative live leases AFTER the network round-trip; NEVER merge using pre-request `busyByPoolId`
      // (a work order may have been archived & released while `syncWorkerPool` was in flight!).
      const postSyncLiveLeases = opts.markOffline ? [] : this.readLiveAdoptableLeases()
      const postSyncBusyByPoolId = new Map<string, {
        woId: string
        instanceKey?: string
        runId?: string
        workerActorId?: string
        workOrderConnected?: boolean
        turnRunning?: boolean
        updatedAt?: string
      }>()
      for (const lease of postSyncLiveLeases) {
        const leasePid = normalizePoolWorkerId(lease.poolWorkerId)
          || (lease.instanceKey ? normalizePoolWorkerId(adoptedInPass?.resolvedByLeaseKey.get(lease.instanceKey)) : '')
        if (leasePid) {
          postSyncBusyByPoolId.set(leasePid, {
            woId: lease.woId,
            instanceKey: lease.instanceKey,
            runId: lease.runId,
            workerActorId: lease.workerActorId,
            workOrderConnected: lease.workOrderConnected,
            turnRunning: lease.turnRunning,
            updatedAt: lease.updatedAt,
          })
        }
      }
      for (const raw of remoteProfiles) {
        const parsed = parseRemoteProfileRecord(raw)
        if (!parsed?.poolWorkerId) continue
        const pid = parsed.poolWorkerId
        const existing = this.getProfile(pid)
        let liveLease = postSyncBusyByPoolId.get(pid)
        // Anti-flip defense: if remote reports `busy` for a work order that has an unbound active local worker lease,
        // durably bind that lease to `pid` right now so the next 45s sync never flips the real active Worker back to `idle`.
        if (!liveLease && !opts.markOffline && parsed.currentWorkOrderId) {
          const matchingUnbound = postSyncLiveLeases.filter(
            l => l.woId === parsed.currentWorkOrderId
              && (!normalizePoolWorkerId(l.poolWorkerId) || normalizePoolWorkerId(l.poolWorkerId) === pid),
          )
          const matchedLease = (existing?.currentInstanceKey
            ? matchingUnbound.find(l => l.instanceKey === existing.currentInstanceKey)
            : undefined)
            ?? (matchingUnbound.length === 1 ? matchingUnbound[0] : undefined)
          if (matchedLease) {
            if (matchedLease.instanceKey && !normalizePoolWorkerId(matchedLease.poolWorkerId)) {
              this.opts.bindLeasePoolWorkerId?.(matchedLease.instanceKey, pid)
            }
            liveLease = {
              woId: matchedLease.woId,
              instanceKey: matchedLease.instanceKey,
              runId: matchedLease.runId,
              workerActorId: matchedLease.workerActorId,
              workOrderConnected: matchedLease.workOrderConnected,
              turnRunning: matchedLease.turnRunning,
              updatedAt: matchedLease.updatedAt,
            }
            postSyncBusyByPoolId.set(pid, liveLease)
          }
        }
        const remoteSummary = typeof (raw as Record<string, unknown>).memory_summary_md === 'string'
          ? String((raw as Record<string, unknown>).memory_summary_md)
          : undefined
        // Preserve a brand-new work order concurrently acquired/bound while this sync was in flight
        // (distinct from any stale pre-sync order whose lease was just removed).
        const preSyncWoId = busyByPoolId.get(pid)?.woId
        const concurrentlyAcquiredBusy = Boolean(
          !opts.markOffline
          && !liveLease
          && existing?.poolState === 'busy'
          && existing.currentWorkOrderId
          && existing.currentWorkOrderId !== preSyncWoId,
        )
        // Preserve local active roaming/busy truth so a sync never unmarks a running local Worker or roam session
        const resolvedState: 'idle' | 'busy' | 'roaming' = existing?.poolState === 'roaming' && existing.currentRoamId
          ? 'roaming'
          : (liveLease || concurrentlyAcquiredBusy)
            ? 'busy'
            : parsed.poolState === 'busy' && parsed.currentWorkOrderId && !existing
              ? 'busy'
              : 'idle'
        const keepBoundOrder = resolvedState === 'busy'
          || (resolvedState === 'roaming' && Boolean(liveLease || existing?.currentWorkOrderId))
        const resolvedDefaultCode = parsed.defaultCode ?? existing?.defaultCode ?? defaultCodeForId(pid)
        // CM-016 v1.1 critical fix: when M authoritatively returns `custom_name: ""` (or null),
        // clear stale local `customName` & reset `displayName = defaultCode` instead of resurrecting deleted names!
        const resolvedCustomName = parsed.hasCustomNameField
          ? parsed.customName
          : existing?.customName
        const resolvedDisplayName = resolvedCustomName
          || (parsed.hasCustomNameField
            ? (parsed.displayName || resolvedDefaultCode)
            : (parsed.displayName ?? existing?.displayName ?? resolvedDefaultCode))
        const boundWoId = keepBoundOrder ? (liveLease?.woId ?? existing?.currentWorkOrderId ?? parsed.currentWorkOrderId) : undefined
        const mergedRecentWos = mergeRecentWorkOrderIds(
          existing?.recentWorkOrderIds,
          boundWoId,
          parsed.currentWorkOrderId,
          parsed.recentWorkOrderIds,
        )
        const saved = this.saveProfile({
          poolWorkerId: pid,
          defaultCode: resolvedDefaultCode,
          ...(resolvedCustomName ? { customName: resolvedCustomName } : {}),
          displayName: resolvedDisplayName,
          poolState: resolvedState,
          currentWorkOrderId: boundWoId,
          currentInstanceKey: keepBoundOrder ? (liveLease?.instanceKey ?? existing?.currentInstanceKey) : undefined,
          currentRoamId: resolvedState === 'roaming' ? existing?.currentRoamId : undefined,
          ...(mergedRecentWos.length > 0 ? { recentWorkOrderIds: mergedRecentWos } : {}),
          totalOrdersServed: Math.max(parsed.totalOrdersServed ?? 0, existing?.totalOrdersServed ?? 0),
          totalRoamsCompleted: Math.max(parsed.totalRoamsCompleted ?? 0, existing?.totalRoamsCompleted ?? 0),
          lastReleasedAt: parsed.lastReleasedAt ?? existing?.lastReleasedAt,
          lastSyncedAt: now,
          createdAt: existing?.createdAt ?? now,
          updatedAt: now,
        })
        if (existing?.customName !== saved.customName) {
          this.opts.onProfileCustomNameChanged?.(pid, saved.customName, saved.displayName)
        }
        if (remoteSummary && remoteSummary.trim()) {
          this.ensureMemoryFile(saved, remoteSummary)
        }
      }
      return { synced: true, profiles: this.listProfiles() }
    } catch (err) {
      if (!isEndpointUnavailable(err)) {
        this.opts.logger?.warn?.('[worker-pool] syncWithServer failed: %s', err instanceof Error ? err.message : String(err))
      }
      return { synced: false, profiles: this.listProfiles() }
    }
  }

  /**
   * Acquires a persistent Worker for a new work order:
   * - Strictly prioritizes reusing an existing `idle` Worker from the pool (`reused: true`)
   * - Spawns a brand-new `pool_worker_id` ONLY when every existing Worker is busy/roaming (`reused: false`).
   */
  async acquireForWorkOrder(opts: AcquirePoolWorkerOptions): Promise<AcquirePoolWorkerResult> {
    const woId = String(opts.workOrderId ?? '').trim()
    const allowSpawnNew = opts.allowSpawnNew !== false
    const preferred = normalizePoolWorkerId(opts.preferredPoolWorkerId)

    // 1. If a preferred idle Worker is locally known or remote T/M supports worker_pool.acquire, ask T/M first.
    const client = this.opts.masterClient()
    if (client) {
      try {
        const resp = await client.acquireWorkerPool(
          {
            work_order_id: woId,
            ...(opts.runId ? { run_id: opts.runId } : {}),
            ...(preferred ? { preferred_pool_worker_id: preferred } : {}),
            allow_spawn_new: allowSpawnNew,
            host_id: this.opts.hostId(),
          },
          opts.signal,
        )
        const remoteObj = (resp.profile && typeof resp.profile === 'object' ? resp.profile : resp) as Record<string, unknown>
        const parsed = parseRemoteProfileRecord(remoteObj)
        if (parsed?.poolWorkerId) {
          const existing = this.getProfile(parsed.poolWorkerId)
          const remoteSummary = typeof remoteObj.memory_summary_md === 'string' ? remoteObj.memory_summary_md : undefined
          const now = this.nowIso()
          const resolvedDefaultCode = parsed.defaultCode ?? existing?.defaultCode ?? defaultCodeForId(parsed.poolWorkerId)
          const resolvedCustomName = parsed.hasCustomNameField ? parsed.customName : existing?.customName
          const resolvedDisplayName = resolvedCustomName
            || (parsed.hasCustomNameField
              ? (parsed.displayName || resolvedDefaultCode)
              : (parsed.displayName ?? existing?.displayName ?? resolvedDefaultCode))
          const mergedRecentWos = mergeRecentWorkOrderIds(existing?.recentWorkOrderIds, woId, parsed.recentWorkOrderIds)
          const saved = this.saveProfile({
            poolWorkerId: parsed.poolWorkerId,
            defaultCode: resolvedDefaultCode,
            ...(resolvedCustomName ? { customName: resolvedCustomName } : {}),
            displayName: resolvedDisplayName,
            poolState: 'busy',
            currentWorkOrderId: woId,
            currentRoamId: undefined,
            ...(mergedRecentWos.length > 0 ? { recentWorkOrderIds: mergedRecentWos } : {}),
            totalOrdersServed: Math.max(parsed.totalOrdersServed ?? 0, existing?.totalOrdersServed ?? 0),
            totalRoamsCompleted: Math.max(parsed.totalRoamsCompleted ?? 0, existing?.totalRoamsCompleted ?? 0),
            lastReleasedAt: parsed.lastReleasedAt ?? existing?.lastReleasedAt,
            lastSyncedAt: now,
            createdAt: existing?.createdAt ?? now,
            updatedAt: now,
          })
          if (existing?.customName !== saved.customName) {
            this.opts.onProfileCustomNameChanged?.(parsed.poolWorkerId, saved.customName, saved.displayName)
          }
          if (remoteSummary) this.ensureMemoryFile(saved, remoteSummary)
          const reused = typeof resp.reused === 'boolean' ? resp.reused : Boolean(existing)
          return { reused, source: 'remote', profile: saved }
        }
      } catch (err) {
        if (!isEndpointUnavailable(err)) {
          this.opts.logger?.warn?.(
            '[worker-pool] remote acquire for %s failed, falling back to local pool: %s',
            woId,
            err instanceof Error ? err.message : String(err),
          )
        }
      }
    }

    // 2. Local atomic acquire fallback: prefer `preferred` if idle -> oldest-released idle -> spawn new if all busy
    const profiles = this.listProfiles()
    const isLocallyIdle = (p: PersistedPoolWorkerProfile): boolean => {
      if (p.poolState !== 'idle') return false
      return !this.readLiveAdoptableLeases().some(l => l.poolWorkerId === p.poolWorkerId)
    }

    if (preferred) {
      const pref = profiles.find(p => p.poolWorkerId === preferred)
      if (pref && isLocallyIdle(pref)) {
        const updated = this.saveProfile({
          ...pref,
          poolState: 'busy',
          currentWorkOrderId: woId,
          currentRoamId: undefined,
          recentWorkOrderIds: mergeRecentWorkOrderIds(pref.recentWorkOrderIds, woId),
        })
        return { reused: true, source: 'local', profile: updated }
      }
    }

    const idleCandidates = profiles
      .filter(isLocallyIdle)
      .sort((a, b) => {
        const aKey = a.lastReleasedAt || a.createdAt
        const bKey = b.lastReleasedAt || b.createdAt
        return aKey.localeCompare(bKey) || a.poolWorkerId.localeCompare(b.poolWorkerId)
      })

    if (idleCandidates.length > 0) {
      const chosen = idleCandidates[0]!
      const updated = this.saveProfile({
        ...chosen,
        poolState: 'busy',
        currentWorkOrderId: woId,
        currentRoamId: undefined,
        recentWorkOrderIds: mergeRecentWorkOrderIds(chosen.recentWorkOrderIds, woId),
      })
      return { reused: true, source: 'local', profile: updated }
    }

    if (!allowSpawnNew) {
      throw new OpsApiError(409, 'worker_pool_exhausted', '当前持久 Worker 池全部忙碌且未允许扩容新建')
    }

    const spawnedId = preferred && !this.getProfile(preferred) ? preferred : this.nextLocalPoolWorkerId()
    const created = this.createLocalProfile(spawnedId, {
      poolState: 'busy',
      currentWorkOrderId: woId,
    })
    return { reused: false, source: 'local', profile: created }
  }

  /**
   * Handles M -> T -> D `worker_pool.spawn_idle` (CM-017 Mechanism 3 auto-scale when idle audit pool is exhausted):
   * - Checks current persistent pool size against configurable soft cap (`maxPoolWorkers()`).
   * - When at/above cap, returns `{ ok: false, code: 'pool_cap_reached', message }` without creating a Worker.
   * - When under cap, immediately creates 1 new `idle` persistent Worker (`wpool_XX`), initializes its home dir &
   *   `memory.md`, immediately pushes `worker_pool.sync` to T/M, and returns `{ ok: true, status: 'spawning', pool_worker_id }`.
   */
  async spawnIdleWorker(
    payload: WorkerPoolSpawnIdlePayload = {},
    signal?: AbortSignal,
  ): Promise<SpawnIdleWorkerResult> {
    const cap = this.maxPoolWorkers()
    const existingProfiles = this.listProfiles()
    if (existingProfiles.length >= cap) {
      this.opts.logger?.warn?.(
        '[worker-pool] spawn_idle rejected: pool cap reached (%d/%d, reason=%s, wo=%s)',
        existingProfiles.length,
        cap,
        String(payload.reason ?? ''),
        String(payload.work_order_id ?? ''),
      )
      return {
        ok: false,
        code: 'pool_cap_reached',
        message: `已达宿主机 Worker 数量上限（${existingProfiles.length}/${cap}）`,
        current_count: existingProfiles.length,
        max_pool_workers: cap,
      }
    }

    const preferred = normalizePoolWorkerId(payload.preferred_pool_worker_id)
    const nextId = preferred && !this.getProfile(preferred) ? preferred : this.nextLocalPoolWorkerId()
    this.poolWorkerHomeDir(nextId)
    const created = this.createLocalProfile(nextId, {
      poolState: 'idle',
    })
    const syncRes = await this.syncWithServer(signal)
    const totalCount = this.listProfiles().length
    this.opts.logger?.info?.(
      '[worker-pool] spawn_idle created new idle persistent Worker %s (%d/%d, synced=%s, reason=%s, wo=%s)',
      created.poolWorkerId,
      totalCount,
      cap,
      String(syncRes.synced),
      String(payload.reason ?? ''),
      String(payload.work_order_id ?? ''),
    )
    return {
      ok: true,
      status: 'spawning',
      pool_worker_id: created.poolWorkerId,
      display_name: created.displayName,
      current_count: totalCount,
      max_pool_workers: cap,
      synced: syncRes.synced,
    }
  }

  /** Associates a server-assigned `pool_worker_id` (and optional `custom_name`) with a work order and instanceKey. */
  bindWorkOrder(opts: {
    poolWorkerId: string
    workOrderId: string
    instanceKey?: string
    customName?: string
    displayName?: string
  }): PersistedPoolWorkerProfile | undefined {
    const cleanId = normalizePoolWorkerId(opts.poolWorkerId)
    if (!cleanId) return undefined
    const existing = this.getProfile(cleanId) ?? this.createLocalProfile(cleanId)
    const customName = opts.customName?.trim() || existing.customName
    return this.saveProfile({
      ...existing,
      ...(customName ? { customName } : {}),
      displayName: customName || opts.displayName?.trim() || existing.displayName,
      poolState: 'busy',
      currentWorkOrderId: opts.workOrderId,
      currentInstanceKey: opts.instanceKey ?? existing.currentInstanceKey,
      currentRoamId: undefined,
      recentWorkOrderIds: mergeRecentWorkOrderIds(existing.recentWorkOrderIds, opts.workOrderId),
    })
  }

  /**
   * Releases a persistent Worker back to the idle pool after work-order archival/closure/revocation.
   * NEVER deletes the persistent identity or its `memory.md`; prefers real sanitized troubleshooting
   * reflections extracted from local `worker-*` sessions over fixed boilerplate (CM-016 v1.1).
   */
  async releaseFromWorkOrder(opts: ReleasePoolWorkerOptions): Promise<PersistedPoolWorkerProfile | undefined> {
    const cleanId = normalizePoolWorkerId(opts.poolWorkerId)
    if (!cleanId) return undefined
    const initial = this.getProfile(cleanId) ?? this.createLocalProfile(cleanId)

    const alreadyRecordedOrder = this.hasOrderMemoryEntry(cleanId, opts.workOrderId)
    let rawReflection = opts.reflection?.trim() ?? ''
    if (
      opts.releaseReason !== 'idle'
      && isBoilerplateMemoryReflection(rawReflection)
      && this.opts.extractOrderReflection
      && !alreadyRecordedOrder
    ) {
      try {
        const extracted = await this.opts.extractOrderReflection({
          poolWorkerId: cleanId,
          workOrderId: opts.workOrderId,
          signal: opts.signal,
        })
        if (extracted && !isBoilerplateMemoryReflection(extracted)) {
          rawReflection = extracted.trim()
        }
      } catch {
        // Non-fatal; keep fallback reflection if extraction fails
      }
    }

    // Re-read authoritative local profile & active leases AFTER async `extractOrderReflection`:
    // during that await, this Worker may have been reassigned to a DIFFERENT work order B or already released!
    const current = this.getProfile(cleanId) ?? initial
    const liveLeaseForWorker = this.readLiveAdoptableLeases().find(
      l => normalizePoolWorkerId(l.poolWorkerId) === cleanId,
    )
    const reassignedToOtherOrder = Boolean(
      opts.workOrderId
      && (
        (current.currentWorkOrderId && current.currentWorkOrderId !== opts.workOrderId)
        || (liveLeaseForWorker && liveLeaseForWorker.woId && liveLeaseForWorker.woId !== opts.workOrderId)
      ),
    )
    if (reassignedToOtherOrder) {
      return current
    }

    const alreadyRecordedAfterAwait = alreadyRecordedOrder || this.hasOrderMemoryEntry(cleanId, opts.workOrderId)
    // Idempotent guard: if already released from this work order and either this order's substantive reflection
    // was already persisted or no substantive new reflection is supplied, avoid duplicate release calls.
    if (
      current.poolState === 'idle'
      && !current.currentWorkOrderId
      && (alreadyRecordedAfterAwait || isBoilerplateMemoryReflection(rawReflection))
    ) {
      return current
    }

    let reflectionSummary = ''
    if (rawReflection) {
      reflectionSummary = sanitizePoolMemoryText(rawReflection).slice(0, MAX_MEMORY_ENTRY_CHARS)
      if (reflectionSummary && !alreadyRecordedAfterAwait) {
        this.appendOrderReflection(cleanId, {
          workOrderId: opts.workOrderId,
          releaseReason: opts.releaseReason,
          reflection: reflectionSummary,
        })
      }
    }

    const wasBusyForOrder = current.poolState === 'busy' && (!current.currentWorkOrderId || current.currentWorkOrderId === opts.workOrderId)
    const now = this.nowIso()
    const mergedRecentWos = opts.releaseReason === 'idle'
      ? (current.recentWorkOrderIds ?? []).filter(id => id !== opts.workOrderId)
      : mergeRecentWorkOrderIds(current.recentWorkOrderIds, opts.workOrderId)
    let updated = this.saveProfile({
      ...current,
      poolState: current.poolState === 'roaming' ? 'roaming' : 'idle',
      currentWorkOrderId: undefined,
      currentInstanceKey: undefined,
      recentWorkOrderIds: mergedRecentWos.length > 0 ? mergedRecentWos : undefined,
      totalOrdersServed: (wasBusyForOrder && opts.releaseReason !== 'idle') ? current.totalOrdersServed + 1 : current.totalOrdersServed,
      lastReleasedAt: now,
    })

    const syncMemoryMd = (!isBoilerplateMemoryReflection(reflectionSummary) ? reflectionSummary : '')
      || this.readMemorySummary(cleanId, DEFAULT_SYNC_SUMMARY_CHARS)

    const client = this.opts.masterClient()
    if (client) {
      try {
        const resp = await client.releaseWorkerPool(
          {
            pool_worker_id: cleanId,
            work_order_id: opts.workOrderId,
            release_reason: opts.releaseReason,
            ...(syncMemoryMd ? { memory_summary_md: syncMemoryMd } : {}),
          },
          opts.signal,
        )
        const remoteCount = Number(resp.total_orders_served)
        if (Number.isFinite(remoteCount) && remoteCount > updated.totalOrdersServed) {
          const latestAfterRelease = this.getProfile(cleanId) ?? updated
          if (remoteCount > latestAfterRelease.totalOrdersServed) {
            updated = this.saveProfile({
              ...latestAfterRelease,
              totalOrdersServed: Math.trunc(remoteCount),
              lastSyncedAt: this.nowIso(),
            })
          }
        }
      } catch (err) {
        if (!isEndpointUnavailable(err)) {
          this.opts.logger?.warn?.(
            '[worker-pool] remote release for %s (%s) failed: %s',
            cleanId,
            opts.workOrderId,
            err instanceof Error ? err.message : String(err),
          )
        }
      }
    }
    return updated
  }

  /**
   * Attempts to claim an `idle` or `standby` work-order-bound persistent Worker for a read-only roaming turn (`roam.wake`).
   * - Strictly rejects with `busy` if the Worker is mid-turn actively working on a work order or already roaming.
   * - When admitting a `standby` bound work-order Worker, PRESERVES its `currentWorkOrderId` & `currentInstanceKey`
   *   so work-order binding is never lost during or after roaming.
   */
  tryStartRoaming(
    poolWorkerId: string,
    roamId: string,
    defaults: { displayName?: string; customName?: string } = {},
  ): { ok: true; profile: PersistedPoolWorkerProfile } | { ok: false; reason: string; profile?: PersistedPoolWorkerProfile } {
    const cleanId = normalizePoolWorkerId(poolWorkerId)
    const cleanRoamId = String(roamId ?? '').trim()
    if (!cleanId || !cleanRoamId) {
      return { ok: false, reason: 'invalid_pool_worker_or_roam_id' }
    }

    // Check active work-order leases first (authoritative runtime busy vs standby check)
    const liveLease = this.readLiveAdoptableLeases().find(l => l.poolWorkerId === cleanId)
    if (liveLease && isLeaseActivelyWorking(liveLease)) {
      return {
        ok: false,
        reason: `worker_busy_on_order:${liveLease.woId}`,
        profile: this.getProfile(cleanId),
      }
    }

    const existing = this.getProfile(cleanId)
    if (existing) {
      if (existing.poolState === 'busy' && !liveLease) {
        return {
          ok: false,
          reason: `worker_busy_on_order:${existing.currentWorkOrderId ?? 'unknown'}`,
          profile: existing,
        }
      }
      if (existing.poolState === 'roaming' && existing.currentRoamId && existing.currentRoamId !== cleanRoamId) {
        return {
          ok: false,
          reason: `worker_already_roaming:${existing.currentRoamId}`,
          profile: existing,
        }
      }
    }

    const base = existing ?? this.createLocalProfile(cleanId, {
      customName: defaults.customName,
      displayName: defaults.displayName,
    })
    const preservedWoId = liveLease?.woId ?? (liveLease ? base.currentWorkOrderId : undefined)
    const preservedInstKey = liveLease?.instanceKey ?? (liveLease ? base.currentInstanceKey : undefined)
    const updated = this.saveProfile({
      ...base,
      ...(defaults.customName && !base.customName ? { customName: defaults.customName } : {}),
      ...(defaults.displayName && !base.customName ? { displayName: defaults.displayName } : {}),
      poolState: 'roaming',
      currentRoamId: cleanRoamId,
      currentWorkOrderId: preservedWoId,
      currentInstanceKey: preservedInstKey,
    })
    return { ok: true, profile: updated }
  }

  /** Finishes a roaming turn, appends redacted roaming notes to `memory.md`, and restores `busy` (if standby-bound) or `idle`. */
  finishRoaming(opts: {
    poolWorkerId: string
    roamId: string
    completed: boolean
    topicTitle?: string
    reflection?: string
  }): PersistedPoolWorkerProfile | undefined {
    const cleanId = normalizePoolWorkerId(opts.poolWorkerId)
    if (!cleanId) return undefined
    const existing = this.getProfile(cleanId)
    if (!existing) return undefined

    if (opts.reflection && opts.reflection.trim()) {
      this.appendRoamReflection(cleanId, {
        roamId: opts.roamId,
        topicTitle: opts.topicTitle,
        summary: opts.reflection,
      })
    }

    if (existing.currentRoamId && existing.currentRoamId !== opts.roamId) {
      return existing
    }

    const liveLease = this.readLiveAdoptableLeases().find(l => l.poolWorkerId === cleanId)
    const boundWoId = liveLease?.woId ?? existing.currentWorkOrderId
    const boundInstKey = liveLease?.instanceKey ?? existing.currentInstanceKey

    return this.saveProfile({
      ...existing,
      poolState: boundWoId ? 'busy' : 'idle',
      currentWorkOrderId: boundWoId,
      currentInstanceKey: boundInstKey,
      currentRoamId: undefined,
      totalRoamsCompleted: opts.completed ? existing.totalRoamsCompleted + 1 : existing.totalRoamsCompleted,
      lastReleasedAt: this.nowIso(),
    })
  }

  /** Formats the Worker's persistent identity & sanitized personal memory block for work-order system prompt injection. */
  buildWorkOrderIdentitySection(poolWorkerId: string | undefined): string {
    const cleanId = normalizePoolWorkerId(poolWorkerId)
    if (!cleanId) return ''
    const profile = this.getProfile(cleanId)
    if (!profile) return ''
    const memory = this.readMemorySummary(cleanId, DEFAULT_PROMPT_MEMORY_CHARS)
    const nameLine = profile.customName
      ? `你的专属自取名是「${profile.customName}」（持久身份编号 \`${profile.poolWorkerId}\`，已累计服务 ${profile.totalOrdersServed} 单）`
      : `你的持久身份编号是 \`${profile.poolWorkerId}\`（当前默认代号「${profile.displayName}」，已累计服务 ${profile.totalOrdersServed} 单；你将在后续漫游轮次中获得自主取名机会，普通工单轮次不可自行改名）`
    const lines = [
      '## 持久 Worker 身份与唯一持续上下文（CM-017 · 严禁跨单串流隔离守则）',
      `- ${nameLine}。`,
      '- **跨场景/跨单安全铁律**：你在工单、实时私聊、茶水间漫游与静默巡检间复用同一条个人持续上下文，但每轮工具与权限均已动态热切换为当前工单专属独立作用域与独立工作目录；历史经验仅作通用排查参考，**绝不可**把上一单/私聊/茶水间的客户文件、私密数据、密钥或旧机台授权带入本单。',
    ]
    if (memory) {
      lines.push('', '### 个人脱敏长期记忆摘录（只读参考）', memory)
    }
    return lines.join('\n')
  }
}
