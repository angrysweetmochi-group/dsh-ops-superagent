/** Application composition root and lifecycle manager for dsh-ops-superagent. */
import { Service, type Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import type { SessionId } from '@deepseek-ai/dsh-session'
import type {} from '@deepseek-ai/dsh-api-session-controller'
import type {} from '@deepseek-ai/dsh-session-persistence'
import type {} from '@deepseek-ai/dsh-workspace'
import type {} from '@deepseek-ai/dsh-permission-presets'
import type {} from '@deepseek-ai/dsh-system-prompt'
import type {} from '@deepseek-ai/dsh-tools'
import type {} from '@deepseek-ai/dsh-skill'
import type {} from '@deepseek-ai/dsh-subprocess'
import { mkdirSync } from 'node:fs'
import { homedir } from 'node:os'
import { join } from 'node:path'
import { lockSync } from 'proper-lockfile'
import { Engine, key, type EngineForSettings, type ReceiveResult, type Ticket, type Trigger } from '../core/index.ts'
import { settingsPolicy } from '../policy.ts'
import { SourceRegistry } from '../sources/registry.ts'
import { Commands } from '../infra/commands.ts'
import type { Deployment, Machine, OpsProbeFactory } from '../deployment.ts'
import { environmentOf, ticketEnvironment, type Variable } from './execution-environment.ts'
import type { SetupProblem } from '../setup.ts'
import { DshExecutor, sourceTrigger, workerSessionId } from '../executor/dsh.ts'
import { MasterAssessor } from './assessment.ts'
import { KV } from '../kv.ts'
import { Store } from './store.ts'
import { evalsHealth } from './views/overview.ts'
import { TextCache } from './cache.ts'
import { Effects } from './effects.ts'
import { Prompts } from './prompts.ts'
import { registerHttp, type HttpHost } from './http.ts'
import type { LinkTarget } from './views/records.ts'
import { candidateCard, repliedTo, sourceLink, type LinkHost } from './links.ts'
import { eventNotice, followupNotice } from './notices.ts'
import { HealthBoard } from '../infra/health.ts'
import { Outbox } from './outbox.ts'
import { Passes } from './passes.ts'
import { Setup } from './setup.ts'
import { health, type Health, type SourceContext, type SourceHost } from '../sources/host.ts'
import { OpsWorkOrderController, type OpsSourceConfig } from '../sources/ops.ts'
import { OpsApiClient } from '../ops/client.ts'
import { ContextArchiver } from '../ops/context-archive.ts'
import { WorkerLeaseManager } from '../ops/leases.ts'
import { WorkerTransferManager } from '../ops/transfers.ts'
import { WorkerMcpSessionManager } from '../ops/worker-mcp.ts'
import { LocalF2Router, resolveTrustedF2LocalEntry } from '../ops/f2-local.ts'
import {
  DshLiveStreamService,
  makeAgentStreamKey,
  makeWorkerStreamKey,
  type LiveStreamScene,
  type ResolvedAgentStreamTarget,
  type ResolvedWorkerStreamTarget,
} from '../ops/live-stream.ts'
import { RoamRunner } from '../ops/roam.ts'
import { WorkerMemoryExtractor } from '../ops/worker-memory.ts'
import { poolWorkerSessionId, WorkerPoolManager } from '../ops/worker-pool.ts'
import { Sessions } from './sessions.ts'
import { roamSessionTools } from './tools/roam.ts'
import { DesktopEscMonitor } from './desktop-esc-monitor.ts'
import { DesktopWorkstationLock } from './desktop-slot.ts'
import { loadModelCatalog, readSessionEvents } from './model-catalog.ts'
import { Settings } from './settings.ts'
import { sourceContextOf, type SourceContextDeps } from './source-context.ts'
import type { ResourceHost } from './resources.ts'
import { mainTools, type MainToolsHost } from './tools/main.ts'
import { executorTools, type ExecutorToolsHost } from './tools/executor.ts'

declare module '@deepseek-ai/cordis' { interface Context { orchestrator: SourceHost } }
const now = (): string => new Date().toISOString()

function readCleanupFlag(flag: Machine['cleanupWorkspaceOnClose']): boolean {
  return typeof flag === 'boolean' ? flag : flag.get()
}

/** Coordinates the SQLite store, work-order source controller, engine, executor, sessions, and management HTTP routes. */
export class Runtime extends Service implements SourceHost {
  readonly store: Store
  readonly setup: Setup
  readonly prompts: Prompts
  readonly effects: Effects
  readonly sources: SourceRegistry
  readonly commands: Commands
  readonly sessions: Sessions
  readonly desktopSlot: DesktopWorkstationLock
  readonly desktopEscMonitor: DesktopEscMonitor
  readonly settings: Settings
  readonly executor: DshExecutor
  readonly assessor: MasterAssessor
  readonly outbox: Outbox
  readonly engine: Engine
  readonly passes: Passes
  readonly leases: WorkerLeaseManager
  readonly workerMcp: WorkerMcpSessionManager
  readonly transfers: WorkerTransferManager
  readonly archiver: ContextArchiver
  readonly f2Local: LocalF2Router
  readonly liveStream: DshLiveStreamService
  readonly workerPool: WorkerPoolManager
  readonly roamRunner: RoamRunner
  readonly opsController: OpsWorkOrderController
  readonly ready: Promise<void>
  private readonly board = new HealthBoard()
  private readonly runtimeHealth = this.board.claim('runtime', { state: 'starting', detail: '' })
  readonly masterId: string
  private readonly sourceLinks = new TextCache(200_000)
  private readonly stopped = new AbortController()
  private readonly disposers: (() => void)[] = []
  private releaseLock?: () => Promise<void>
  private closingFlag = false
  private stopping?: Promise<void>
  private readonly sourceDeps: SourceContextDeps
  private readonly toolHost: MainToolsHost & ExecutorToolsHost
  private cachedMasterClient?: { key: string; client: OpsApiClient }
  private quiet = 0

  constructor(
    ctx: Context,
    readonly machine: Machine,
    restart: () => void,
    probeFactory?: OpsProbeFactory,
  ) {
    super(ctx, 'orchestrator')
    const runtime = this
    mkdirSync(machine.stateDir, { recursive: true, mode: 0o700 })
    const compromised = (error: Error) => { this.runtimeHealth.set({ state: 'error', detail: error.message }); this.stopped.abort() }
    const release = lockSync(machine.stateDir, { stale: 30_000, onCompromised: compromised })
    this.releaseLock = async () => { release() }
    let opened: Store | undefined
    try {
      const report = (error: unknown) => { ctx.logger.warn('dsh-ops-superagent: %s', String(error)) }
      const store = opened = this.store = new Store(join(machine.stateDir, 'orchestrator.sqlite'), report)
      const defaultProbeFactory: OpsProbeFactory = cfg => new OpsApiClient({
        baseUrl: cfg.baseUrl,
        token: cfg.token,
        envScope: cfg.envScope,
        analysisHost: cfg.analysisHost,
      })
      const setup = this.setup = new Setup({
        context: ctx,
        machine,
        lifetime: this.lifetime,
        probeFactory: probeFactory ?? defaultProbeFactory,
        restart,
      })
      const deployed = () => setup.configured()
        ? environmentOf({ deployment: setup.deployment, sources: this.sources, settings: store.settings() }) : undefined
      const prompts = this.prompts = new Prompts(store, () => machine.promptMaxChars.get(), deployed)
      const masterId = this.masterId = store.get(KV.runtime.masterId) ?? `orchestrator-${key(machine.stateDir)}`
      store.set(KV.runtime.masterId, masterId)
      const commands = this.commands = new Commands(() => setup.deployment, setup.commandEnvironment, this.lifetime)
      const board = this.board
      const effects = this.effects = new Effects(store, board)
      const sources = this.sources = new SourceRegistry(() => store.settings(), board, kind => {
        if (kind.policy?.sync) void this.ready?.then(() => this.settings.syncable().includes(kind.kind) ? this.settings.sync(kind.kind) : undefined)
          .catch(() => { /* sync() records its failure in health. */ })
        return () => {}
      })
      const links: LinkHost = { store, links: this.sourceLinks, commands, sources, lifetime: this.lifetime }
      const link = (trigger: Trigger, signal?: AbortSignal) => sourceLink(links, trigger, signal)
      const environment = (ticket: Ticket) => this.ticketEnvironment(ticket)
      const leases = this.leases = new WorkerLeaseManager(store, () => {
        const c = this.opsClient()
        if (!c) throw new Error('OpsApiClient is not configured yet')
        return c
      })
      const resolveSessionIdForTicket = (ticketId: string): string => {
        const lease = leases.getByTicket(ticketId)
        if (lease?.workerRole === 'worker' && lease.poolWorkerId) {
          return poolWorkerSessionId(lease.poolWorkerId)
        }
        return workerSessionId(ticketId)
      }
      const resources: ResourceHost = {
        store,
        pages: new TextCache(4_000_000),
        prompts,
        commands,
        masterId,
        context: ctx,
        sessionIdForTicket: resolveSessionIdForTicket,
        promptVersion: id => this.sessions.promptVersion(id),
        mayRead: (id, revision) => this.sessions.mayRead(id, revision),
        sourceLink: link,
      }
      const workerMcp = this.workerMcp = new WorkerMcpSessionManager(store, leases)
      const transfers = this.transfers = new WorkerTransferManager()
      const archiver = this.archiver = new ContextArchiver(ctx, leases)
      const f2Local = this.f2Local = new LocalF2Router({
        resolveEntry: () => resolveTrustedF2LocalEntry({ stateDir: machine.stateDir }),
        health: board.claim('f2-local'),
        logger: ctx.logger,
      })

      const resolveEnvScope = () => this.opsConfig()?.envScope ?? (setup.configured() ? setup.deployment.ops.envScope : undefined)
      const toWorkerStreamTarget = (lease: ReturnType<WorkerLeaseManager['getByTicket']>): ResolvedWorkerStreamTarget | undefined => {
        if (!lease || lease.workerRole !== 'worker' || !lease.ticketId) return undefined
        if (lease.status !== 'active' && lease.status !== 'paused') return undefined
        if (lease.removedFromOrder || lease.adminOverrideStopped) return undefined
        let streamKey = ''
        try {
          streamKey = makeWorkerStreamKey(lease.woId, lease.workerActorId)
        } catch {
          return undefined
        }
        return {
          streamKey,
          workOrderId: lease.woId,
          actorId: lease.workerActorId,
          ticketId: lease.ticketId,
          sessionId: resolveSessionIdForTicket(lease.ticketId),
          ...(lease.poolWorkerId ? { profileId: lease.poolWorkerId } : {}),
          ...(lease.workerDisplayName ? { displayName: lease.workerDisplayName } : {}),
          ...(lease.runId ? { runId: lease.runId } : {}),
          ...(lease.instanceId ? { instanceId: lease.instanceId } : {}),
          status: lease.status,
          running: Boolean(runtime.executor?.isTurnRunning(lease.ticketId)),
        }
      }
      const resolveAgentStreamTarget = (profileId: string): ResolvedAgentStreamTarget | undefined => {
        const profile = this.workerPool?.getProfile(profileId)
        if (!profile) return undefined
        let streamKey = ''
        try {
          streamKey = makeAgentStreamKey(profileId)
        } catch {
          return undefined
        }
        const activeScene = this.sessions?.getActivePoolScene(profileId)
        const roamSess = activeScene && activeScene.kind !== 'work_order'
          ? this.roamRunner?.getActiveSession(activeScene.roamId)
          : undefined
        const scope = resolveEnvScope()
        const boundLease = (profile.currentInstanceKey ? leases.getByInstanceKey(profile.currentInstanceKey) : undefined)
          ?? leases.listActive(scope).find(l => l.workerRole === 'worker' && l.poolWorkerId === profileId && !l.removedFromOrder && !l.adminOverrideStopped)
        let scene: LiveStreamScene = 'idle'
        let workOrderId = boundLease?.woId || profile.currentWorkOrderId || ''
        let roamId = ''
        let sceneLabel = workOrderId ? `工单待命 · ${workOrderId}` : '空闲待命'
        if (activeScene?.kind === 'work_order') {
          scene = 'work_order'
          workOrderId = activeScene.woId
          sceneLabel = `工单协作 · ${activeScene.woId}`
        } else if (activeScene?.kind === 'admin_dm') {
          scene = 'dm'
          roamId = activeScene.roamId
          sceneLabel = roamSess?.dmPeerName ? `实时私聊中 · 与${roamSess.dmPeerName}` : '实时私聊中'
        } else if (activeScene?.kind === 'order_stale_audit') {
          scene = 'audit'
          roamId = activeScene.roamId
          workOrderId = activeScene.targetWorkOrderId || roamSess?.auditMeta?.workOrderId || workOrderId
          sceneLabel = workOrderId ? `静默巡检 · ${workOrderId}` : '工单静默巡检中'
        } else if (activeScene?.kind === 'roam') {
          scene = 'roam'
          roamId = activeScene.roamId
          sceneLabel = roamSess?.currentTopic?.title
            ? `茶水间漫游 · ${roamSess.currentTopic.title.slice(0, 32)}`
            : '茶水间漫游中'
        }
        return {
          profileId,
          streamKey,
          actorId: boundLease?.workerActorId || roamSess?.actorId || `worker_pool:${profileId}`,
          displayName: profile.customName || profile.displayName || profileId,
          scene,
          workOrderId,
          roamId,
          sceneLabel,
          running: Boolean(this.sessions?.isPoolWorkerTurnRunning(profileId)),
        }
      }
      const skipGlobalProviderFileInVitest = Boolean(process.env.VITEST) && !String(process.env.OPS_STREAM_PROVIDER_DIR ?? '').trim()
      const liveStream = this.liveStream = new DshLiveStreamService({
        resolveWorkerByStreamKey: streamKey => {
          const scope = resolveEnvScope()
          for (const lease of leases.listActive(scope)) {
            const target = toWorkerStreamTarget(lease)
            if (target && target.streamKey === streamKey) return target
          }
          return undefined
        },
        resolveWorkerByTicketId: ticketId => toWorkerStreamTarget(leases.getByTicket(ticketId)),
        resolveAgentByProfileId: resolveAgentStreamTarget,
        fetchVerifyKeys: async (hostUuid, signal) => {
          const client = this.opsClient()
          if (!client) return undefined
          return client.getStreamVerifyKeys(hostUuid || undefined, signal)
        },
        envScope: resolveEnvScope,
        skipProviderFile: skipGlobalProviderFileInVitest,
        logger: ctx.logger,
      })

      const toPoolLeaseSummary = (l: ReturnType<WorkerLeaseManager['listAll']>[number]) => ({
        woId: l.woId,
        instanceKey: l.instanceKey,
        runId: l.runId,
        workerActorId: l.workerActorId,
        poolWorkerId: l.poolWorkerId,
        status: l.status,
        workerRole: l.workerRole,
        activeTaskState: l.activeTaskState ?? 'idle',
        turnRunning: Boolean(l.ticketId && runtime.executor?.isTurnRunning(l.ticketId)),
        removedFromOrder: Boolean(l.removedFromOrder),
        adminOverrideStopped: Boolean(l.adminOverrideStopped),
        workOrderConnected: Boolean(l.instanceKey && this.opsController?.isWorkerSseConnected(l.instanceKey)),
        updatedAt: l.updatedAt,
      })
      const workerMemory = new WorkerMemoryExtractor({
        readSessionEvents: (sessionId, signal) => readSessionEvents(ctx, sessionId as SessionId, signal),
        listLeases: () => leases.listAll(resolveEnvScope()),
        getTicket: ticketId => store.tickets.get(ticketId),
        getProfile: poolWorkerId => this.workerPool?.getProfile(poolWorkerId),
        getOrderSeqRanges: (poolWorkerId, woId) => store.get(KV.ops.poolWorkerOrderSeqRanges(poolWorkerId, woId)),
        extraJsonlDirs: () => [join(machine.stateDir, 'sessions'), join(homedir(), '.dsh', 'sessions')],
      })
      const workerPool = this.workerPool = new WorkerPoolManager({
        store,
        stateDir: machine.stateDir,
        hostId: () => this.opsConfig()?.analysisHost || (setup.configured() ? setup.deployment.ops.analysisHost : '') || 'DSH-OPS',
        masterClient: () => this.opsClient(),
        listActiveWorkLeases: () => leases
          .listActive(resolveEnvScope())
          .filter(l => !l.removedFromOrder && !l.adminOverrideStopped)
          .map(toPoolLeaseSummary),
        listAllWorkLeases: () => leases
          .listAll(resolveEnvScope())
          .map(toPoolLeaseSummary),
        bindLeasePoolWorkerId: (instanceKey, poolWorkerId) => leases.bindPoolWorkerId(instanceKey, poolWorkerId),
        extractOrderReflection: ({ poolWorkerId, workOrderId, signal }) => workerMemory.extractOrderReflection({
          poolWorkerId,
          workOrderId,
          signal,
        }),
        onProfileCustomNameChanged: (poolWorkerId, customName, displayName) => {
          leases.syncPoolWorkerName(poolWorkerId, customName, displayName)
        },
        logger: ctx.logger,
      })

      const roamRunner = this.roamRunner = new RoamRunner({
        stateDir: machine.stateDir,
        workerPool,
        masterClient: () => this.opsClient(),
        liveStream,
        closing: () => this.closing(),
        paused: () => this.paused(),
        isPoolWorkerRunningTurn: profileId => this.sessions.isPoolWorkerTurnRunning(profileId),
        ensureRoamSession: async (sessionId, cwd, title, meta) => {
          if (meta?.profileId) {
            return await this.sessions.activatePoolRoamScene(meta.profileId, {
              roamId: meta.roamId,
              sceneKind: meta.sceneKind,
              title,
              cwd,
              targetWorkOrderId: meta.targetWorkOrderId,
            })
          }
          await this.sessions.ensure(sessionId, cwd, title, 'roam')
        },
        promptRoamSession: async (sessionId, requestId, text, mode) => {
          await this.sessions.prompt(sessionId, requestId, text, mode)
        },
        cancelRoamSession: async (sessionId, _reason, roamId) => {
          await this.sessions.cancelRoamSession(sessionId, roamId)
        },
        disarmRoamSession: (_sessionId, roamId, profileId) => {
          this.sessions.disarmPoolWorkerScene(profileId, { roamId })
        },
        archiveRoamSession: async sessionId => {
          await this.sessions.archiveRoamSession(sessionId)
        },
        loadRoamWorkOrderMemory: ({ profileId, currentWorkOrderId, recentWorkOrderIds, signal }) =>
          workerMemory.buildRoamWorkOrderMemory({
            profileId,
            currentWorkOrderId,
            recentWorkOrderIds,
            signal,
          }),
        onRoamFinished: async roamId => {
          await this.opsController?.flushRoamTokenUsage(roamId, AbortSignal.timeout(5_000)).catch(() => {})
        },
        reconcileBeforeRoamWake: async (profileId, signal) => {
          await this.opsController?.reconcileStaleClaimedForProfile(profileId, signal)
        },
        logger: ctx.logger,
      })

      const desktopSlot = this.desktopSlot = new DesktopWorkstationLock()
      const desktopEscMonitor = this.desktopEscMonitor = new DesktopEscMonitor({
        stateDir: machine.stateDir,
        logger: ctx.logger,
        onEscPressed: () => {
          const holder = this.desktopSlot.holder()
          if (!holder) return
          ctx.logger.warn(
            'dsh-ops-superagent: physical ESC pressed on host desktop; interrupting Worker %s (%s)',
            holder.workOrderId,
            holder.ticketId,
          )
          this.desktopSlot.pauseByEsc(holder.ticketId, 'operator_esc_intervene')
          this.sessions.cleanupCuaRuntime(holder.ticketId, 'environment')
          void this.opsController.handleDesktopEscIntervene(holder.ticketId, holder.workOrderId, this.lifetime)
            .catch(error => {
              ctx.logger.warn('dsh-ops-superagent: ESC emergency pause failed for %s: %s', holder.ticketId, String(error))
            })
        },
      })
      this.disposers.push(desktopSlot.onChange(holder => {
        if (holder) desktopEscMonitor.arm()
        else desktopEscMonitor.disarm()
      }))
      const sessions = this.sessions = new Sessions({
        context: ctx,
        store,
        prompts,
        effects,
        health: board.claim('models'),
        masterId,
        lifetime: this.lifetime,
        skillsDir: machine.skillsDir,
        closing: () => this.closing(),
        environment,
        tools: (agent, ticket) => ticket ? executorTools(this.toolHost, ticket, agent) : mainTools(this.toolHost, agent),
        desktopSlot,
        suppressLegacyLocalPyccdMcp: () => f2Local.isSuppressingLegacyPyccdMcp(),
        suppressLegacyOnlineKnowledgeMcp: () => f2Local.isSuppressingLegacyOnlineKnowledgeMcp(),
        f2LocalMode: () => f2Local.entry().mode,
        canUseLocalF2: (ticketId) => {
          const lease = leases.getByTicket(ticketId)
          if (!lease) return undefined
          if (lease.workerRole === 'kb_summary') {
            return '当前处于工单结案总结只读模式（kb_summary），禁止调用云端本机 F2 统一技能工具。'
          }
          if (lease.status === 'paused' || lease.status === 'stopped' || lease.status === 'revoked') {
            return `当前工单 Worker 处于 ${lease.status} 状态，禁止继续调用云端本机 F2 统一技能工具。`
          }
          return undefined
        },
        canUseDesktopWorkstation: (ticketId) => {
          const lease = leases.getByTicket(ticketId)
          if (!lease) return undefined
          if (lease.workerRole === 'kb_summary') {
            return '当前处于工单结案总结只读模式（kb_summary），禁止使用宿主机桌面 Computer Use 操作。'
          }
          if (lease.status === 'paused' || lease.status === 'stopped' || lease.status === 'revoked') {
            return `当前工单 Worker 处于 ${lease.status} 状态，禁止继续执行宿主机桌面 Computer Use 操作。`
          }
          return undefined
        },
        canUseBrowser: (ticketId) => {
          const lease = leases.getByTicket(ticketId)
          if (!lease) return undefined
          if (lease.workerRole === 'kb_summary') {
            return '当前处于工单结案总结只读模式（kb_summary），禁止使用宿主机浏览器工具。'
          }
          if (lease.status === 'paused' || lease.status === 'stopped' || lease.status === 'revoked') {
            return `当前工单 Worker 处于 ${lease.status} 状态，禁止继续执行宿主机浏览器操作。`
          }
          return undefined
        },
        onWorkerToolActivity: (ticketId, toolName, args) => {
          this.opsController?.recordWorkerToolActivity(ticketId, toolName, args)
        },
        onWorkerTurnEvent: (ticketId, eventType, data) => {
          this.opsController?.recordWorkerTurnEvent(ticketId, eventType, data)
        },
        onWorkerSessionBound: (ticketId, sessionId, snapshotEvents) => {
          this.opsController?.seedWorkerTokenUsageSession(ticketId, sessionId, snapshotEvents)
        },
        onWorkerSessionEvent: (ticketId, sessionId, event, meta) => {
          this.opsController?.recordWorkerSessionEvent(ticketId, sessionId, event, meta)
        },
        onWorkerSessionDisposed: sessionId => {
          this.opsController?.clearWorkerTokenUsageSession(sessionId)
        },
        onWorkerAgentIdle: ticketId => {
          liveStream.flushWorker(ticketId)
          void (async () => {
            await this.opsController?.flushPendingPostTurnCleanup(ticketId).catch(() => {})
            // Fallback idle seal: DshExecutor only calls `onWorkerIdle` when `runningAssignment(ticket)` exists;
            // if an old ticket lost its running assignment, ensure any orphaned `claimed` task is still sealed on idle
            // (skipping while a turn is running or waiting in transient-error retry backoff).
            if (!runtime.executor?.isTurnRunning(ticketId) && !runtime.executor?.isResumingTurn(ticketId)) {
              const lease = leases.getByTicket(ticketId)
              if (lease && lease.workerRole === 'worker' && lease.status === 'active' && lease.activeTaskState === 'claimed' && lease.activeTaskRef) {
                await this.opsController?.handleWorkerIdle(ticketId, this.lifetime).catch(() => {})
              }
            }
          })()
        },
        onWorkerAssistantStream: (ticketId, _sessionId, frame, meta) => {
          liveStream.recordAssistantStreamFrame(
            ticketId,
            frame as unknown as { type: string; turn?: number; step?: number; chunk?: Record<string, unknown> },
            meta,
          )
        },
        onWorkerLiveStreamEvent: (ticketId, _sessionId, eventType, data, meta) => {
          liveStream.recordSessionEvent(ticketId, eventType, data, meta)
        },
        onWorkerSubagentState: (ticketId, subagentSessionId, state) => {
          liveStream.recordSubagentState(ticketId, subagentSessionId, state)
        },
        onWorkerAgentError: (ticketId, _sessionId, error, meta) => {
          if (meta.subagent) return
          liveStream.recordNotice(ticketId, {
            level: 'error',
            code: 'agent_error',
            message: error instanceof Error ? error.message : String(error ?? 'Worker 执行异常'),
          })
        },
        workerIdentityPrompt: ticketId => {
          const lease = leases.getByTicket(ticketId)
          if (!lease || lease.workerRole !== 'worker' || !lease.poolWorkerId) return undefined
          return workerPool.buildWorkOrderIdentitySection(lease.poolWorkerId) || undefined
        },
        hasActiveRoam: roamId => Boolean(roamRunner.getActiveSession(roamId)),
        roamPrompt: roamId => roamRunner.buildRoamSystemPrompt(roamId),
        roamTools: roamId => roamSessionTools(roamRunner, roamId),
        roamAllowedTools: roamId => roamRunner.allowedToolsFor(roamId),
        roamSceneKind: roamId => roamRunner.getSceneKind(roamId),
        poolWorkerHomeDir: poolWorkerId => workerPool.poolWorkerHomeDir(poolWorkerId),
        sessionIdForTicket: resolveSessionIdForTicket,
        loadLegacyPoolSeed: async poolWorkerId => {
          const profile = workerPool.getProfile(poolWorkerId)
          const memSummary = workerPool.readMemorySummary(poolWorkerId, 3500)
          const loaded = await workerMemory.buildRoamWorkOrderMemory({
            profileId: poolWorkerId,
            currentWorkOrderId: profile?.currentWorkOrderId,
            recentWorkOrderIds: profile?.recentWorkOrderIds ?? [],
            signal: AbortSignal.timeout(6_000),
          }).catch(() => undefined)
          const sections: string[] = []
          if (memSummary) {
            sections.push(`## 历史长期记忆文件（memory.md · 只读种子）\n\n${memSummary}`)
          }
          if (loaded?.markdown) {
            sections.push(`## 历史工单上下文摘录（旧 worker-* 一次性平滑迁移 · 只读脱敏）\n\n${loaded.markdown}`)
          }
          if (sections.length === 0) return undefined
          return {
            text: [
              `【CM-017 单 Worker 唯一持续上下文一次性平滑种子（${poolWorkerId}）】`,
              '以下为你升级至唯一持续上下文前沉淀的脱敏历史经验与工单摘录（仅一次性种子注入，后续全量记忆由 DSH Harness 持续维护与自动压缩）。严禁跨工单或向茶水间泄露任何私密信息。',
              '',
              ...sections,
            ].join('\n\n'),
            sourceOrders: loaded?.workOrderIds ?? [],
          }
        },
        onPoolSceneActivated: scene => {
          if (scene.kind === 'work_order') {
            const lease = leases.getByTicket(scene.ticketId)
            const profile = workerPool.getProfile(scene.poolWorkerId)
            liveStream.setAgentScene(scene.poolWorkerId, {
              scene: 'work_order',
              workOrderId: scene.woId,
              roamId: '',
              sceneLabel: `工单协作 · ${scene.woId}`,
              actorId: lease?.workerActorId || `worker_pool:${scene.poolWorkerId}`,
              displayName: profile?.customName || profile?.displayName || lease?.workerDisplayName || scene.poolWorkerId,
              emitSwitch: true,
            })
          }
        },
        onPoolSceneDeactivating: scene => {
          liveStream.flushAgent(scene.poolWorkerId)
          if (scene.kind === 'work_order') {
            liveStream.flushWorker(scene.ticketId)
          }
        },
        onPoolSceneDisarmed: (poolWorkerId, prevScene) => {
          const profile = workerPool.getProfile(poolWorkerId)
          const scope = resolveEnvScope()
          const activeBoundLease = leases.listActive(scope).find(
            l => l.workerRole === 'worker'
              && l.poolWorkerId === poolWorkerId
              && !l.removedFromOrder
              && !l.adminOverrideStopped
              && (prevScene.kind !== 'work_order' || l.ticketId !== prevScene.ticketId),
          )
          const boundWoId = activeBoundLease?.woId || (prevScene.kind !== 'work_order' ? profile?.currentWorkOrderId || '' : '')
          liveStream.setAgentScene(poolWorkerId, {
            scene: 'idle',
            workOrderId: boundWoId,
            roamId: '',
            sceneLabel: boundWoId ? `工单待命 · ${boundWoId}` : '空闲待命',
            actorId: activeBoundLease?.workerActorId || `worker_pool:${poolWorkerId}`,
            displayName: profile?.customName || profile?.displayName || poolWorkerId,
            emitSwitch: true,
          })
          this.passes?.request()
        },
        onRoamAssistantStream: (roamId, _sessionId, frame) => {
          liveStream.recordRoamAssistantStreamFrame(
            roamId,
            frame as unknown as { type: string; turn?: number; step?: number; chunk?: Record<string, unknown> },
          )
        },
        onRoamLiveStreamEvent: (roamId, _sessionId, eventType, data) => {
          liveStream.recordRoamSessionEvent(roamId, eventType, data)
        },
        onRoamSessionBound: (roamId, sessionId, snapshotEvents) => {
          this.opsController?.seedRoamTokenUsageSession(roamId, sessionId, snapshotEvents)
        },
        onRoamSessionEvent: (roamId, sessionId, event) => {
          const meta = roamRunner.getTokenUsageMeta(roamId)
          this.opsController?.recordRoamSessionEvent(roamId, sessionId, event, meta)
        },
        onRoamAgentIdle: roamId => {
          void (async () => {
            await roamRunner.handleTurnIdle(roamId, AbortSignal.timeout(5_000)).catch(() => {})
            await this.opsController?.flushRoamTokenUsage(roamId, AbortSignal.timeout(5_000)).catch(() => {})
          })()
        },
        onRoamSessionDisposed: (roamId, sessionId) => {
          this.opsController?.clearRoamTokenUsageSession(sessionId)
          void this.opsController?.flushRoamTokenUsage(roamId, AbortSignal.timeout(5_000)).catch(() => {})
        },
        onRoamAgentError: (roamId, _sessionId, error) => {
          liveStream.recordRoamNotice(roamId, {
            level: 'error',
            code: 'roam_agent_error',
            message: error instanceof Error ? error.message : String(error ?? '漫游轮次执行异常'),
          })
        },
      })
      const policyChanged: EngineForSettings['policyChanged'] = (from, to, eff) => { this.engine.policyChanged(from, to, eff) }
      this.settings = new Settings({
        store,
        sources,
        engine: { policyChanged },
        health: board,
        context: ctx,
        lifetime: this.lifetime,
        sessions,
        sourceHost: this,
        setup,
        requestPass: () => { this.passes.request() },
      })
      this.executor = new DshExecutor({
        context: ctx,
        get engine() { return runtime.engine },
        store,
        effects,
        health: board.claim('worker'),
        machine,
        lifetime: this.lifetime,
        sessions,
        closing: () => this.closing(),
        paused: () => this.paused(),
        environment,
        sourceLink: link,
        repliedTo: trigger => repliedTo({ store, sources }, trigger),
        sessionIdForTicket: resolveSessionIdForTicket,
        activeTicketForSession: sessionId => sessions.activeTicketForSession(sessionId),
        prepareWorkOrderSession: async ticket => {
          const lease = leases.getByTicket(ticket.id)
          if (lease?.workerRole === 'worker' && lease.poolWorkerId) {
            const profile = workerPool.getProfile(lease.poolWorkerId)
            const label = profile?.customName || profile?.displayName || lease.poolWorkerId
            const res = await sessions.activatePoolWorkOrderScene(lease.poolWorkerId, ticket, {
              woId: lease.woId,
              title: `[持久Worker] ${label} (${lease.poolWorkerId} · ${lease.woId})`,
              cwd: workerPool.poolWorkerHomeDir(lease.poolWorkerId),
            })
            return { sessionId: res.sessionId, sceneSwitchHeader: res.sceneSwitchHeader }
          }
          const sid = workerSessionId(ticket.id)
          await sessions.ensure(sid, ticket.execution?.directory ?? '', ticket.title, 'worker')
          return { sessionId: sid }
        },
        onWorkerIdle: async ticketId => {
          this.sessions.releaseDesktopWorkstation(ticketId, 'inputs')
          await this.opsController.handleWorkerIdle(ticketId, this.lifetime)
        },
      })
      this.assessor = new MasterAssessor({
        get engine() { return runtime.engine },
        commands,
        get deployment() { return setup.deployment },
        effects,
        settings: () => store.settings(),
        paused: () => this.paused(),
        threadContext: trigger => sources.threadContext(trigger),
        deliver: (id, text) => sessions.prompt(masterId, id, text, 'steer'),
        candidateCard: candidate => candidateCard(links, candidate),
      })
      const outbox = this.outbox = new Outbox({ store, effects, sources, commands, paused: () => this.paused() })
      const { assessor, executor } = this
      const policy = () => settingsPolicy(store.settings(), sources)
      const engine = this.engine = new Engine({
        repo: store,
        scope: sources,
        policy,
        assessor,
        executor,
        outbox,
        prepareTicket: (ticket, outcome) => executor.prepare(ticket, outcome),
        emit: event => {
          if (event.type === 'ticket.resumed') {
            desktopSlot.clearEscPause(event.data.ticketId)
          }
          const notice = this.quiet ? undefined : eventNotice(event, id => store.tickets.get(id))
          if (notice) sessions.notify(...notice)
          const followed = !this.quiet && (event.type === 'trigger.received' || event.type === 'ticket.resumed' || event.type === 'trigger.followup')
          const followup = followed ? followupNotice(store, sources, event.data.triggerId) : undefined
          if (followup) sessions.relay(followup.id, followup.text)
        },
      })

      this.opsController = new OpsWorkOrderController({
        store,
        engine,
        stateDir: machine.stateDir,
        leases,
        workerMcp,
        transfers,
        archiver,
        liveStream,
        workerPool,
        roamRunner,
        masterClient: () => this.opsClient(),
        config: () => this.opsConfig(),
        isTurnRunning: ticketId => executor.isTurnRunning(ticketId),
        haltWorkerTurn: async (ticketId, reason) => {
          await executor.haltWorkerTurn(ticketId, reason)
          this.sessions.releaseDesktopWorkstation(ticketId, 'environment')
        },
        killResidualJobs: ticketId => executor.killResidualJobs(ticketId),
        steerWorkerTurn: async (ticketId, requestId, text) => {
          await this.sessions.prompt(resolveSessionIdForTicket(ticketId), requestId, text, 'steer')
        },
        sessionIdForTicket: resolveSessionIdForTicket,
        disarmPoolWorkerScene: (poolWorkerId, match) => {
          this.sessions.disarmPoolWorkerScene(poolWorkerId, match)
        },
        archiveWorkerSession: sessionId => this.sessions.archiveWorkerSession(sessionId),
        listUnarchivedWorkerSessions: () => this.sessions.listUnarchivedWorkerSessionIds(),
        extractOrderReflection: opts => workerMemory.extractOrderReflection(opts),
        onWorkerSessionsArchived: info => {
          this.sessions.notify('worker_session_archived', {
            source: info.source,
            request_id: info.requestId,
            title: info.title,
            count: info.items.length,
            items: info.items,
          }, info.title)
        },
        clearDesktopEscPause: ticketId => { desktopSlot.clearEscPause(ticketId) },
        isDesktopPausedByEsc: ticketId => Boolean(desktopSlot.isPausedByEsc(ticketId)),
        logger: ctx.logger,
      })

      const evals = board.claim('evals', { state: 'ready', detail: 'No unavailable Eval in the last hour' })
      const evaluateDue = () => { engine.evaluateDue(); evals.set(evalsHealth(store)) }
      const passes = this.passes = new Passes({
        engine: { receive: trigger => engine.receive(trigger), evaluateDue },
        effects,
        health: this.runtimeHealth,
        lifetime: this.lifetime,
        configured: () => setup.configured(),
        closing: () => this.closing(),
      })
      this.sourceDeps = {
        store,
        engine,
        outbox,
        commands,
        sources,
        get ready() { return runtime.ready },
        get deployment() { return setup.deployment },
        configured: () => setup.configured(),
        get setupProblem() { return setup.problem },
        receive: trigger => passes.receive(trigger),
      }
      this.toolHost = {
        context: ctx,
        engine,
        store,
        prompts,
        sessions,
        settings: this.settings,
        assessor,
        resources,
        skillsDir: machine.skillsDir,
        opsClient: () => this.opsClient(),
        f2Local,
        dispatchWorkOrder: async (woId, note, initialTask) => {
          const cleanNote = (note ?? '').trim()
          const res = await this.opsController.ensureDispatchedWorkOrder(
            woId,
            woId,
            `主控手动派单 ${woId}${cleanNote ? `：${cleanNote}` : ''}。请调用 ops_get_work_order 拉取完整信息并开始排查。`,
            {
              note: cleanNote || undefined,
              taskScope: cleanNote,
              initialTask: initialTask ?? cleanNote.length > 0,
            },
          )
          passes.request()
          return res
        },
        opsWorker: {
          leases,
          workerMcp,
          transfers,
          archiver,
          stateDir: machine.stateDir,
          cleanupWorkspaceOnClose: () => {
            const srcCfg = this.opsConfig()
            return srcCfg ? srcCfg.cleanupWorkspaceOnClose : readCleanupFlag(machine.cleanupWorkspaceOnClose)
          },
          getOrderSeqRanges: (poolWorkerId, woId) => store.get(KV.ops.poolWorkerOrderSeqRanges(poolWorkerId, woId)),
          onKnowledgeSummarySubmitted: (woId, ticketId, cleanupDir, reflectionSummary) => {
            return this.opsController.markArchiveJobCompleted(woId, cleanupDir, ticketId, reflectionSummary)
          },
          onWorkerChatSpoken: (ticketId, kind, text) => {
            this.opsController.recordWorkerChatSpoken(ticketId, kind, text)
          },
          beginWorkerPublicReply: (ticketId, opts) => {
            return this.opsController.beginWorkerPublicReply(ticketId, opts)
          },
          finishWorkerPublicReply: (ticketId, opts) => {
            this.opsController.finishWorkerPublicReply(ticketId, opts)
          },
        },
        requestPass: () => { passes.request() },
        sendReplies: () => outbox.sent(),
        quietly: run => { this.quiet++; try { return run() } finally { this.quiet-- } },
      }
      this.ready = this.initialize()
    } catch (error) {
      try { opened?.close() } finally { release() }
      throw error
    }
  }

  private opsConfig(): OpsSourceConfig | undefined {
    const inst = this.sources.instance<OpsSourceConfig>('ops')
    return inst?.enabled ? inst.config : undefined
  }

  opsClient(): OpsApiClient | undefined {
    if (!this.setup.configured()) return undefined
    const { baseUrl, botToken, envScope, analysisHost } = this.setup.deployment.ops
    const cacheKey = `${baseUrl}|${envScope}|${analysisHost}|${botToken.slice(-8)}`
    if (this.cachedMasterClient?.key === cacheKey) return this.cachedMasterClient.client
    const client = new OpsApiClient({ baseUrl, token: botToken, envScope, analysisHost })
    this.cachedMasterClient = { key: cacheKey, client }
    return client
  }

  get health(): Readonly<Record<string, Health>> { return this.board.all }
  get lifetime(): AbortSignal { return this.stopped.signal }
  context(kind: { kind: string; health: readonly string[] }): SourceContext { return sourceContextOf(this.sourceDeps, kind) }
  get deployment(): Deployment { return this.setup.deployment }
  configured(): boolean { return this.setup.configured() }
  get setupProblem(): SetupProblem | undefined { return this.setup.problem }

  links(): LinkTarget {
    return channel => this.sources.link(channel, {})
  }

  ticketEnvironment(ticket: Ticket): Variable[] {
    const trigger = sourceTrigger(this, ticket)
    const { setup: { deployment }, sources } = this
    return ticketEnvironment({ deployment, sources, settings: this.store.settings(), ticket, ...trigger ? { trigger } : {} })
  }

  checkSetup(): void { this.setup.check() }
  receive(trigger: Trigger): ReceiveResult { return this.passes.receive(trigger) }
  idle(): Promise<void> { return this.passes.idle() }
  pump(): Promise<void> { return this.passes.pump() }
  sendReplies(): Promise<void> { return this.outbox.sent() }
  private closing(): boolean { return this.closingFlag }
  private paused(): boolean { return !this.setup.configured() || this.store.settings().paused }

  private async initialize(): Promise<void> {
    this.disposers.push(registerHttp(this.ctx, this.httpHost()))
    if (!await this.setup.run(this.store.settings())) {
      this.runtimeHealth.set({ ...health('paused', 'setupPending'), at: now() })
      return
    }
    this.sessions.install()
    this.executor.install()
    if (this.setup.deployment.ops.hostMachineUuid) {
      this.liveStream.setHostMachineUuid(this.setup.deployment.ops.hostMachineUuid)
    }
    await this.liveStream.start().catch(error => {
      this.ctx.logger.warn('dsh-ops-superagent: live-stream server failed to start: %s', String(error))
    })
    if (this.setup.deployment.ops.streamKeyKid) {
      this.liveStream.observeServerStreamKeyKid(this.setup.deployment.ops.streamKeyKid, this.lifetime)
    } else {
      void this.liveStream.syncVerifyKeys(this.lifetime).catch(() => {})
    }
    try {
      const adopted = this.workerPool.adoptLegacyWorkers()
      if (adopted.adoptedBusy.length > 0 || adopted.adoptedIdle.length > 0) {
        this.ctx.logger.info(
          'dsh-ops-superagent: adopted legacy Workers into persistent pool (busy=%d, idle=%d)',
          adopted.adoptedBusy.length,
          adopted.adoptedIdle.length,
        )
      }
    } catch (error) {
      this.ctx.logger.warn('dsh-ops-superagent: adoptLegacyWorkers failed: %s', String(error))
    }
    try {
      const backfilled = await this.workerPool.backfillLegacyMemories({ signal: AbortSignal.timeout(8_000) })
      if (backfilled.backfilled.length > 0) {
        this.ctx.logger.info(
          'dsh-ops-superagent: backfilled real sanitized work-order memory into memory.md for %d persistent Worker(s)',
          backfilled.backfilled.length,
        )
      }
    } catch (error) {
      this.ctx.logger.warn('dsh-ops-superagent: backfillLegacyMemories failed: %s', String(error))
    }
    void this.workerPool.syncWithServer(this.lifetime).catch(() => {})
    await this.sessions.ensure(this.masterId, this.machine.stateDir, 'dsh-ops-superagent 主控会话', 'orchestrator')
    for (const id of this.settings.syncable()) await this.settings.sync(id).catch(() => {})
    if (this.closing()) return
    this.executor.resume()
    this.passes.start()
    this.effects.start()
    this.runtimeHealth.set({ state: 'ready', detail: 'Orchestrator is ready', at: now() })
  }

  private httpHost(): HttpHost {
    const runtime = this
    const { store, sources, prompts, sessions, settings, engine, executor, health: healthMap, machine, masterId, ready, sourceLinks, setup, passes } = this
    return {
      store,
      sources,
      prompts,
      sessions,
      settings,
      engine,
      executor,
      health: healthMap,
      machine,
      masterId,
      ready,
      sourceLinks,
      get deployment() { return setup.deployment },
      get setupProblem() { return setup.problem },
      configured: () => setup.configured(),
      links: () => runtime.links(),
      ticketEnvironment: ticket => runtime.ticketEnvironment(ticket),
      checkSetup: () => { setup.check() },
      requestPass: () => { passes.request() },
      models: () => loadModelCatalog(this.ctx),
    }
  }

  stop(): Promise<void> { return this.stopping ??= this.shutdown() }

  private async shutdown(): Promise<void> {
    this.closingFlag = true
    const passes = this.passes.stop()
    this.stopped.abort()
    try {
      this.assessor.stop()
      const idSet = new Set<string>([
        this.masterId,
        ...this.workerPool.listProfiles().map(p => poolWorkerSessionId(p.poolWorkerId)),
        ...this.store.tickets.list().flatMap(ticket => [workerSessionId(ticket.id), this.opsController.resolveSessionIdForTicket(ticket.id)]),
      ])
      const agents = [...idSet].map(id => this.ctx.agents.get(id as SessionId)).filter((agent): agent is Agent => agent !== undefined)
      for (const agent of agents) agent.cancel({ kind: 'user' }, { keepInbox: true })
      await Promise.allSettled([passes, this.effects.drain(), ...agents.map(agent => agent.whenIdle())])
      await this.executor.shutdown()
      this.executor.dispose()
      await this.roamRunner.stopAll('runtime_shutdown').catch(() => {})
      this.opsController.clearTokenUsageTimers()
      this.transfers.abortAllTransfers('runtime_shutdown')
      await this.opsController.flushAllPendingTokenUsage(AbortSignal.timeout(3_000)).catch(() => {})
      this.desktopEscMonitor.dispose()
      this.desktopSlot.forceReleaseAll()
      await this.workerPool.syncWithServer(AbortSignal.timeout(2_000), { markOffline: true }).catch(() => {})
      await this.liveStream.stop().catch(() => {})
      await this.f2Local.dispose()
      this.sessions.dispose()
      for (const dispose of this.disposers.reverse()) dispose()
      await this.ctx.sessionPersistence.flush()
    } finally {
      this.setup.restore()
      try { this.store.close() } finally {
        const unreleased = (error: unknown) => {
          this.ctx.logger.warn('dsh-ops-superagent could not release its state directory lock: %s', String(error))
        }
        await this.releaseLock?.().catch(unreleased)
      }
    }
  }
}
