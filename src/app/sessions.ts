/** Lifecycle, prompt/tool/skill decoration, message delivery, and budget retry tracking for orchestrator and worker DSH sessions. */
import type { Context } from '@deepseek-ai/cordis'
import type { Agent, AssistantStreamFrame } from '@deepseek-ai/dsh-agent'
import type {} from '@deepseek-ai/dsh-cua'
import type {} from '@deepseek-ai/dsh-user-questions'
import type { ImageAttachmentRef } from '@deepseek-ai/dsh-attachment'
import type { MessageId } from '@deepseek-ai/dsh-llm'
import { scopeParentOf } from '@deepseek-ai/dsh-scope'
import type { SessionEvent, SessionId } from '@deepseek-ai/dsh-session'
import { basename, dirname } from 'node:path'
import { z } from 'zod'
import { key, liveTicket, type Ticket } from '../core/index.ts'
import { mandateInstructions, ticketOfSession, workerSessionId } from '../executor/dsh.ts'
import type { HealthEntry } from '../infra/health.ts'
import { AgentDelivery, messageId } from './delivery.ts'
import { readSessionEvents } from './model-catalog.ts'
import {
  COMPUTER_USE_TOOL_NAMES,
  DesktopWorkstationLock,
  approveWorkerCuaQuestions,
  isBrowserUseTool,
  isComputerUseTool,
} from './desktop-slot.ts'
import type { Effects } from './effects.ts'
import type { Variable } from './execution-environment.ts'
import type { SessionUsageEventLike } from '../ops/token-usage.ts'
import { RetryHealth } from './retry-health.ts'
import { initializeRoleModel } from './role-models.ts'
import { bundledSkills, scanExternalSkills, type LoadedSkill } from './skill-files.ts'
import type { F2LocalMode } from '../ops/f2-local.ts'
import { SKILL_PREFIX, type PromptVersion, type Prompts } from './prompts.ts'
import type { Store } from './store.ts'
import { KV, type PersistedPoolWorkerSceneRecord } from '../kv.ts'
import { F2_RENDER_IMAGES_KEY } from './tools/f2-local.ts'
import {
  AUDIT_ALLOWED_ROAM_TOOLS,
  isForbiddenRoamHostTool,
  isRoamSceneWebOrBrowserAllowed,
  roamIdOfSession,
  type RoamSceneKind,
} from '../ops/roam.ts'
import { poolWorkerIdOfSession, poolWorkerSessionId } from '../ops/worker-pool.ts'
import type { RoamDynamicTool } from './tools/roam.ts'
import {
  buildToolTimeoutResult,
  executeWithHardTimeout,
  resolveToolHardTimeoutMs,
} from './tools/timeout.ts'
import type { RegisterTool, Tool } from './tools/tool.ts'

/** Active execution scene bound to a persistent cloud Worker's single continuous DSH Session (`pool-worker-<poolWorkerId>`, CM-017). */
export type PoolWorkerSceneKind = 'work_order' | 'admin_dm' | 'roam' | 'order_stale_audit'

export type PoolWorkerActiveScene =
  | {
    readonly kind: 'work_order'
    readonly poolWorkerId: string
    readonly ticketId: string
    readonly woId: string
    readonly workspaceDir?: string
    readonly activatedAt: string
  }
  | {
    readonly kind: 'admin_dm' | 'roam' | 'order_stale_audit'
    readonly poolWorkerId: string
    readonly roamId: string
    readonly targetWorkOrderId?: string
    readonly activatedAt: string
  }

/** Thrown when attempting to switch a `pool-worker-<id>` session into a new scene while another turn is actively running. */
export class PoolWorkerSceneBusyError extends Error {
  constructor(
    readonly poolWorkerId: string,
    readonly currentScene: PoolWorkerActiveScene | undefined,
    message: string,
  ) {
    super(message)
    this.name = 'PoolWorkerSceneBusyError'
  }
}

function sceneLabelOf(kind: PoolWorkerSceneKind): string {
  if (kind === 'admin_dm') return 'live_dm'
  return kind
}

function sceneRefIdOf(scene: PoolWorkerActiveScene): string {
  return scene.kind === 'work_order' ? scene.woId : scene.roamId
}

/**
 * Formats a clear `[SCENE_SWITCH: from -> to]` header + permission & non-leakage boundary reminder
 * whenever a persistent `pool-worker-<poolWorkerId>` switches scenes or enters a different work order (CM-017).
 * Returns `undefined` when continuing within the exact same work order without an intervening scene change.
 */
export function formatPoolSceneSwitchHeader(
  prev: PersistedPoolWorkerSceneRecord | undefined,
  next: PoolWorkerActiveScene,
): string | undefined {
  const nextLabel = sceneLabelOf(next.kind)
  const nextRef = sceneRefIdOf(next)
  if (prev && prev.kind === next.kind && prev.refId === nextRef) {
    return undefined
  }
  const fromTag = prev ? `${prev.label}(${prev.refId})` : 'init'
  if (next.kind === 'work_order') {
    const dirLine = next.workspaceDir
      ? `- 本单独立工作目录：\`${next.workspaceDir}\`（下载/暂存文件仅操作本目录，勿读写历史工单目录）。`
      : '- 本单工具与租约已重新绑定至当前工单独立作用域。'
    return [
      `[SCENE_SWITCH: ${fromTag} -> ${nextLabel}(${next.woId})]`,
      `- 已热切换为工单「${next.woId}」专属授权工具集与工作上下文。`,
      dirLine,
      '- 安全隔离红线：严禁将其他工单、实时私聊、茶水间或巡检中的敏感数据、客户文件、凭证或旧机台授权带入本单；如需访问现场机台须按本单重新核对授权。',
    ].join('\n')
  }
  if (next.kind === 'admin_dm') {
    return [
      `[SCENE_SWITCH: ${fromTag} -> ${nextLabel}(${next.roamId})]`,
      '- 已热切换为「实时私聊只读安全沙箱」，已卸载全部工单写工具、Shell、本地文件、宿主机 CUA、F2 与无头浏览器，不占用桌面工位锁。',
      '- 安全隔离红线：可结合自身持续记忆自然答复，但严禁在私聊中泄露其他工单的令牌、密钥、Cookie 或客户私密文件原文。',
    ].join('\n')
  }
  if (next.kind === 'order_stale_audit') {
    const targetTag = next.targetWorkOrderId ? ` | target=${next.targetWorkOrderId}` : ''
    return [
      `[SCENE_SWITCH: ${fromTag} -> ${nextLabel}(${next.roamId}${targetTag})]`,
      '- 已热切换为「静默工单只读巡检模式（CM-017 机制 3）」，仅挂载 [roam_get_context, roam_read_order, roam_send_dm, roam_finish]，严格禁用 web_search、无头浏览器、茶水间发帖/回帖/取名及一切写/Shell/FS/CUA/F2 工具。',
      '- 安全隔离红线：只读核查本次指定目标工单并向其主责私聊询问，严禁跨单混入或泄露其他工单敏感信息。',
    ].join('\n')
  }
  return [
    `[SCENE_SWITCH: ${fromTag} -> ${nextLabel}(${next.roamId})]`,
    '- 已热切换为「茶水间公开漫游安全沙箱」，已卸载全部工单写工具、Shell、本地文件、宿主机 CUA 与 F2，仅保留本轮 T 漫游工具及按需联网搜索/无头浏览器。',
    '- 安全隔离红线：茶水间为公开区域，严禁在帖子、回复或搜索词中泄露任何工单密钥、令牌、客户隐私数据或私聊密文。',
  ].join('\n')
}

/** Host dependencies used by `Sessions`. */
export interface SessionsHost {
  /** DSH Cordis context: sessions, agents, persistence, and their events. */
  readonly context: Context
  readonly store: Pick<Store, 'tickets' | 'settings' | 'get' | 'set' | 'keys'>
  readonly prompts: Pick<Prompts, 'current' | 'version' | 'compose' | 'skills'>
  readonly effects: Pick<Effects, 'enqueue' | 'handle' | 'idle' | 'pending'>
  /** The `models` health entry, which reports managed sessions waiting on a model-budget retry. */
  readonly health: HealthEntry
  readonly masterId: string
  readonly lifetime: AbortSignal
  readonly skillsDir?: string
  closing(): boolean
  /** Execution environment variables for `ticket`, rendered into its worker's system prompt. */
  environment(ticket: Ticket): Variable[]
  /** Tools to register on the main Session (`ticket === undefined`) or on `ticket`'s worker Session. */
  tools(agent: Agent, ticket?: Ticket): Tool[]
  /** Optional observer called whenever a live Worker (or its subagent) invokes a tool, for dynamic long-task progress tracking. */
  onWorkerToolActivity?: (ticketId: string, toolName: string, args: unknown) => void
  /** Optional observer called on Worker session lifecycle events (`turn/start`, `step/start`, `llm/retry`, `turn/end`). */
  onWorkerTurnEvent?: (ticketId: string, eventType: string, data?: Record<string, unknown>) => void
  /** Optional observer called when a Worker or Worker-subagent session is bound, seeding historical metadata without re-emitting usage. */
  onWorkerSessionBound?: (ticketId: string, sessionId: string, snapshotEvents: readonly SessionUsageEventLike[]) => void
  /** Optional observer called for Worker & Worker-subagent session events relevant to LLM token usage accounting. */
  onWorkerSessionEvent?: (ticketId: string, sessionId: string, event: SessionUsageEventLike, meta: { subagent: boolean }) => void
  /** Optional observer called when a decorated Agent session is disposed. */
  onWorkerSessionDisposed?: (sessionId: string) => void
  /** Optional observer called whenever a live Worker agent transitions to `idle` (even after `stopTicket`). */
  onWorkerAgentIdle?: (ticketId: string) => void | Promise<void>
  /** Optional observer for real-time Worker LLM stream frames (`agent/assistant-stream`, never Router). */
  onWorkerAssistantStream?: (
    ticketId: string,
    sessionId: string,
    frame: AssistantStreamFrame,
    meta: { subagent: boolean },
  ) => void
  /** Optional observer for durable Worker session lifecycle events forwarded to the live stream (`turn/*`, `tool/*`, `assistant/message`, `llm/retry`). */
  onWorkerLiveStreamEvent?: (
    ticketId: string,
    sessionId: string,
    eventType: string,
    data: Record<string, unknown> | undefined,
    meta: { subagent: boolean },
  ) => void
  /** Optional observer for Worker subagent lifecycle transitions (`created`, `running`, `idle`, `disposed`). */
  onWorkerSubagentState?: (
    ticketId: string,
    subagentSessionId: string,
    state: 'created' | 'running' | 'idle' | 'disposed',
  ) => void
  /** Optional observer for Worker runtime errors (`agent/error`, never Router). */
  onWorkerAgentError?: (
    ticketId: string,
    sessionId: string,
    error: unknown,
    meta: { turn?: number; step?: number; subagent: boolean },
  ) => void
  /** Optional shared host desktop workstation lock ("唯一工位限制") enforcing single-Worker CUA occupancy. */
  desktopSlot?: DesktopWorkstationLock
  /** Optional extra guard run before acquiring the host desktop lock (e.g. blocks `kb_summary` or paused/revoked leases). */
  canUseDesktopWorkstation?: (ticketId: string, toolName: string) => string | undefined
  /** Optional guard for isolated per-Session browser-use tools (e.g. blocks `kb_summary` or paused/stopped/revoked leases). */
  canUseBrowser?: (ticketId: string, toolName: string) => string | undefined
  /** Optional guard for cloud-host local F2 tools (`f2_discover` / `f2_call`, e.g. blocks `kb_summary` or paused/stopped/revoked leases). */
  canUseLocalF2?: (ticketId: string, toolName: string) => string | undefined
  /** Returns true when legacy direct local PyCCD MCP tools must be suppressed (F2 active or explicitly required/unavailable). */
  suppressLegacyLocalPyccdMcp?: () => boolean
  /** Returns true when direct online knowledge MCP tools must be suppressed because online knowledge is explicitly routed via F2. */
  suppressLegacyOnlineKnowledgeMcp?: () => boolean
  /** Optional current local F2 router mode (`f2` / `f2_unavailable` / `disabled` / `unconfigured`) for dynamic system prompt guidance. */
  f2LocalMode?: () => F2LocalMode
  /** Optional persistent Worker identity & sanitized `memory.md` prompt section injected into work-order Worker sessions (CM-016). */
  workerIdentityPrompt?: (ticketId: string) => string | undefined
  /** Returns true when `roamId` corresponds to an active read-only roaming session (`roam-<roamId>`, CM-016). */
  hasActiveRoam?: (roamId: string) => boolean
  /** Returns the dedicated sandboxed system prompt for an active `roam-<roamId>` session (CM-016). */
  roamPrompt?: (roamId: string) => string | undefined
  /** Returns the dynamically discovered T unified MCP roaming tools for `roam-<roamId>` (CM-016). */
  roamTools?: (roamId: string) => RoamDynamicTool[]
  /** Returns the dynamically discovered safe tool-name set enforced by the hard guard on a roam/dm/audit turn (CM-016 / CM-017). */
  roamAllowedTools?: (roamId: string) => ReadonlySet<string>
  /** Returns the scene kind (`roam` | `admin_dm` | `order_stale_audit`) for an active `roamId` (CM-017). */
  roamSceneKind?: (roamId: string) => RoamSceneKind | undefined
  /** Resolves the persistent `pool-worker-<id>` home directory (`<stateDir>/worker-pool/<poolWorkerId>`) for a cloud Worker (CM-017). */
  poolWorkerHomeDir?: (poolWorkerId: string) => string
  /** Resolves the DSH session ID for `ticketId` (`pool-worker-<poolWorkerId>` or legacy `worker-<ticketId>`, CM-017). */
  sessionIdForTicket?: (ticketId: string) => string
  /** One-time read-only loader returning sanitized legacy `worker-*` + `memory.md` seed text when first creating `pool-worker-<id>` (CM-017). */
  loadLegacyPoolSeed?: (poolWorkerId: string) => Promise<{ text: string; sourceOrders: string[] } | undefined>
  /** Notified right after a `pool-worker-<id>` scene activates (e.g. to stamp unified `agent:<id>` STCP scene metadata). */
  onPoolSceneActivated?: (scene: PoolWorkerActiveScene) => void
  /** Notified right before a `pool-worker-<id>` scene deactivates (e.g. to flush STCP worker stream before switching to roam). */
  onPoolSceneDeactivating?: (scene: PoolWorkerActiveScene) => void
  /** Notified right after a `pool-worker-<id>` scene disarms (e.g. to wake any deferred work-order effects). */
  onPoolSceneDisarmed?: (poolWorkerId: string, prevScene: PoolWorkerActiveScene) => void
  /** Optional observer for real-time roaming LLM stream frames routed strictly to `roam:{roam_id}` (CM-016 supplement). */
  onRoamAssistantStream?: (roamId: string, sessionId: string, frame: AssistantStreamFrame) => void
  /** Optional observer for durable roaming session events routed strictly to `roam:{roam_id}` (CM-016 supplement). */
  onRoamLiveStreamEvent?: (
    roamId: string,
    sessionId: string,
    eventType: string,
    data: Record<string, unknown> | undefined,
  ) => void
  /** Optional observer called when a roaming session (`roam-<roamId>`) is bound, seeding historical metadata without re-emitting usage. */
  onRoamSessionBound?: (roamId: string, sessionId: string, snapshotEvents: readonly SessionUsageEventLike[]) => void
  /** Optional observer called for roaming session events relevant to LLM token usage accounting (`ROAM:<roamId>`). */
  onRoamSessionEvent?: (roamId: string, sessionId: string, event: SessionUsageEventLike) => void
  /** Optional observer called when a roaming session transitions to `idle` so trailing token usage flushes promptly. */
  onRoamAgentIdle?: (roamId: string) => void | Promise<void>
  /** Optional observer called when a decorated roaming session (`roam-<roamId>`) is disposed. */
  onRoamSessionDisposed?: (roamId: string, sessionId: string) => void
  /** Optional observer for roaming agent runtime errors routed strictly to `roam:{roam_id}` (CM-016 supplement). */
  onRoamAgentError?: (roamId: string, sessionId: string, error: unknown) => void
  /** Optional outer hard-timeout resolver override (primarily for tests; defaults to {@link resolveToolHardTimeoutMs}). */
  toolTimeoutMs?: (toolName: string, args?: unknown) => number
}

/**
 * What Sessions registered for an agent it decorated: the releases of its prompt section, tools and skill scope, the scope
 * its skills are registered in, and the skills of one prompt revision; for a worker's subagent, only its tool limits.
 */
interface SessionBinding {
  disposers: (() => void)[]
  /** Hot-swappable per-scene disposers (tools, restrict, guard, systemPrompt, CUA listeners) for unified `pool-worker-*` sessions (CM-017). */
  sceneDisposers?: (() => void)[]
  poolWorkerId?: string
  scope?: Context
  skills?: { revision: number; externalKey: string; dispose: () => void }
  subagent?: true
  parentTicketId?: string
}

import { ROUTER_PRESET, WORKER_PRESET } from '../presets.ts'
export { ROUTER_PRESET, WORKER_PRESET }
declare module '@deepseek-ai/cordis' {
  interface Events {
    /** DSH's agent preset registry selected `agentPreset` for a Session. */
    'agent-preset/selected'(sessionId: string, agentPreset: string): void
  }
}
/**
 * Denylist of DSH host-management tools blocked from Worker sessions and their subagents so Workers
 * cannot mutate global profiles, open interactive prompts, schedule out-of-slot jobs, or message other sessions.
 * All other inherited tools — including Windows `pwsh`, Linux `bash`, `subagent`, and EVERY third-party
 * MCP server tool (e.g. `mcp__pyccd__*`) — pass through automatically.
 */
export const DENIED_WORKER_TOOLS: readonly string[] = [
  'ask_user', 'present', 'plan_mode', 'enter_plan_mode', 'exit_plan_mode',
  'plugin_manager', 'plugin_market', 'install_plugin', 'uninstall_plugin',
  'schedule', 'create_schedule', 'goal_start', 'goal', 'workflow', 'run_workflow',
  'session_send', 'settings_update',
]

/** Denylist for the local Router session: keeps full local chat, pwsh, fs write/edit, subagent, and external Skill installation, while blocking host Computer Use (Worker-only). */
export const DENIED_ROUTER_TOOLS: readonly string[] = [...COMPUTER_USE_TOOL_NAMES]

const ROUTER_CUA_DENIED = '主控会话（Router）不负责执行宿主机桌面操作，Computer Use 仅向持有唯一工位的工单 Worker 开放。'
const LEGACY_LOCAL_PYCCD_MCP_DENIED = '已启用或要求云端 F2 统一技能入口，禁止回退旧直连本地 PyCCD MCP 工具，请改用 f2_discover / f2_call（或核查云端 F2 运行件配置）。'
const LEGACY_ONLINE_KNOWLEDGE_MCP_DENIED = '在线知识库已配置由云端 F2 统一入口承载，禁止重复调用旧直连在线知识库 MCP，请改用 f2_discover / f2_call。'

/** Returns true for cloud-host local F2 unified router tools (`f2_discover`, `f2_call`, or MCP-prefixed equivalents). */
export function isF2LocalTool(name: string): boolean {
  const n = name.trim().toLowerCase()
  return n === 'f2_discover' || n === 'f2_call' || n === 'mcp__f2__f2_discover' || n === 'mcp__f2__f2_call'
}

/**
 * Returns true for legacy direct local PyCCD MCP tools (`mcp__pyccd-flow-debugger__*`, `mcp__pyccd__*`),
 * strictly excluding independent online knowledge MCP (`mcp__pyccd-online-knowledge__*`), T `ops_*`, and `f2_machine_*`.
 */
export function isLegacyLocalPyccdMcpTool(name: string): boolean {
  const n = name.trim().toLowerCase()
  if (!n.startsWith('mcp__')) return false
  if (n.startsWith('mcp__pyccd-online-knowledge__') || n.startsWith('mcp__pyccd_online_knowledge__')) return false
  return n.startsWith('mcp__pyccd-flow-debugger__') || n.startsWith('mcp__pyccd_flow_debugger__') || n.startsWith('mcp__pyccd__')
}

/** Returns true for direct online PyCCD knowledge MCP tools (`mcp__pyccd-online-knowledge__*`). */
export function isLegacyOnlineKnowledgeMcpTool(name: string): boolean {
  const n = name.trim().toLowerCase()
  return n.startsWith('mcp__pyccd-online-knowledge__') || n.startsWith('mcp__pyccd_online_knowledge__')
}

const PYCCD_DYNAMIC_ENTRY_HEADER_RE = /<!--\s*pyccd\.dynamic-entry\//i

/**
 * Returns true for legacy static local PyCCD external skills in `<skillsDir>` (`pyccd-flow-debugger`,
 * `pyccd_flow_debugger`, or any external Skill carrying a `<!-- pyccd.dynamic-entry/` header) that must be
 * filtered out when the cloud F2 unified entry is active or `f2_unavailable` (preventing hardcoded CLI paths/ports
 * and `suite_mismatch`). Strictly preserves independent `pyccd-online-knowledge` and unrelated third-party skills.
 */
export function isLegacyLocalPyccdExternalSkill(
  skill: Pick<LoadedSkill, 'name' | 'path' | 'content'>,
): boolean {
  const normName = String(skill.name ?? '').trim().toLowerCase()
  if (normName === 'pyccd-online-knowledge' || normName === 'pyccd_online_knowledge') return false
  if (normName === 'pyccd-flow-debugger' || normName === 'pyccd_flow_debugger') return true
  const rawPath = String(skill.path ?? '').trim().replaceAll('\\', '/')
  if (rawPath) {
    const fileBase = basename(rawPath).toLowerCase()
    const slug = fileBase === 'skill.md'
      ? basename(dirname(rawPath)).toLowerCase()
      : fileBase.replace(/\.md$/i, '')
    if (slug === 'pyccd-online-knowledge' || slug === 'pyccd_online_knowledge') return false
    if (slug === 'pyccd-flow-debugger' || slug === 'pyccd_flow_debugger') return true
  }
  return PYCCD_DYNAMIC_ENTRY_HEADER_RE.test(String(skill.content ?? ''))
}

/**
 * Builds runtime dynamic cloud-host F2 guidance injected into Router and Worker system prompts when F2 is active
 * or `f2_unavailable`. Intentionally contains ZERO hardcoded PyCCD installation paths or local ports.
 */
export function buildDynamicF2Guidance(mode: F2LocalMode): string | undefined {
  if (mode === 'f2') {
    return [
      '## 云端本机 F2 统一入口动态引导',
      '- 云端本机软件能力已由 F2 统一入口接管，共享外置目录中的旧静态 PyCCD 技能已自动过滤，避免旧固定路径/端口导致 `suite_mismatch`。',
      '- 调用云端本机 PyCCD 或其他软件前，**必须先执行 `f2_discover(op="catalog")`** 动态获取当前在线目标清单，再按需对指定 `target` 调用 `f2_discover(op="catalog" | "describe" | "skill.read" | "resource.read")` 读取实时动作表与活体技能正文，最后通过 `f2_call` 执行。',
      '- **严禁写死、假设或沿用任何历史本机安装路径、CLI 路径或固定端口**；存在多个在线实例时务必显式传 `target` 锁定目标；若 `f2_call` 返回 `result_unknown`（结果未确认且未自动重试），严禁盲目重放或跨实例切换。',
    ].join('\n')
  }
  if (mode === 'f2_unavailable') {
    return [
      '## 云端本机 F2 统一入口状态提示',
      '- 当前已要求启用云端 F2 统一入口，但本地 F2 运行件暂不可用（`f2_unavailable`）；宿主已拦截旧直连本地 PyCCD MCP 并过滤共享外置目录中的旧静态 PyCCD 技能。',
      '- 严禁猜测或硬编码历史本地 PyCCD 路径/端口绕行；请明确提示检查本机 `f2-router.json` 与 F2 运行件状态。',
    ].join('\n')
  }
  return undefined
}

/** Filters a denylist down to tools actually present in the parent scope (DSH `restrict` refuses unknown names). */
export function selectDeniedTools(availableNames: Iterable<string>, denylist: readonly string[]): string[] {
  const present = new Set(availableNames)
  return denylist.filter(name => present.has(name))
}

const NO_WAIT = 'Reports, follow_up notices, new candidates and a background job\'s end with its output arrive by themselves as messages; '
  + 'end the turn instead of waiting for them.'
const DEFAULT_WAIT = 'This shell waits up to 60 seconds by default: pass timeoutMs of at most 30000, or run_in_background, '
  + 'as a waiting step holds back new candidates.'
const SLEEP = /(?:^|[;&|({!`\n]|\b(?:do|then|else|elif|if|while|until|time|exec|nohup|command|env)\s)\s*(?:\S*\/)?(?:sleep|Start-Sleep)\b/i

function noWait({ name, arguments: input }: { name: string; arguments: unknown }, routed: () => boolean): string | undefined {
  const args = (input ?? {}) as { command?: unknown; timeoutMs?: unknown; run_in_background?: unknown; wait?: unknown; timeout_ms?: unknown }
  if (name === 'bash' || name === 'pwsh') {
    const sleeps = typeof args.command === 'string' && SLEEP.test(args.command)
    if (sleeps || typeof args.timeoutMs === 'number' && args.timeoutMs > 30_000) return NO_WAIT
    if (args.timeoutMs === undefined && args.run_in_background !== true && !routed()) return DEFAULT_WAIT
  }
  if (name === 'job_output' && args.wait === true && (typeof args.timeout_ms === 'number' ? args.timeout_ms > 5_000 : !routed())) return NO_WAIT
  return undefined
}

/**
 * Creates and decorates orchestrator and worker DSH `Agent` sessions with role models, system prompt sections from `Prompts`, runtime skills, and restricted tool sets.
 * `Runtime`, `DshExecutor`, `MasterAssessor`, `Settings`, and management routes/tools use it to ensure sessions, deliver deduplicated messages via `AgentDelivery`, and process ordered `relay` and `notice` effects.
 * Feeds session events into `RetryHealth` to report model budget waits on the `models` `HealthEntry`, and durably records which prompt revisions each session has worked under in `Store` (`KV.sessions.prompts`) to authorize prompt version reads.
 */
export class Sessions {
  private readonly agentDelivery: AgentDelivery
  /** Decorated agents mapped to their registered disposers and skill scope until the agent is disposed or `Sessions.dispose()` runs. */
  private readonly bindings = new Map<Agent, SessionBinding>()
  /** Currently active scene per persistent cloud Worker (`pool_worker_id`, CM-017). */
  private readonly activePoolScenes = new Map<string, PoolWorkerActiveScene>()
  /** Per-Worker serial lock chaining scene transitions on `pool-worker-<poolWorkerId>` (CM-017). */
  private readonly poolSceneLocks = new Map<string, Promise<void>>()
  /** Tool names already wrapped directly by {@link registerTool} or {@link installRoamSandbox} with {@link executeWithHardTimeout}. */
  private readonly selfWrappedToolNames = new Set<string>()
  private readonly retryHealth = new RetryHealth()
  private readonly ctx: Context
  readonly desktopSlot: DesktopWorkstationLock
  /** Registers ordered `relay` and `notice` effect handlers that deliver to the main Session. */
  constructor(private readonly host: SessionsHost) {
    this.ctx = host.context
    this.desktopSlot = host.desktopSlot ?? new DesktopWorkstationLock()
    this.agentDelivery = new AgentDelivery(host.context)
    // Deliver relays and notices to the main Session in the order they were queued.
    host.effects.handle('relay', ({ text }, requestId) => this.prompt(host.masterId, requestId, text, 'steer'), { ordered: true })
    host.effects.handle('notice', ({ value, summary }, name) => this.inject(name, value, summary), { ordered: true })
  }
  /** Returns the currently active scene bound to `poolWorkerId`'s persistent session (if any). */
  getActivePoolScene(poolWorkerId: string): PoolWorkerActiveScene | undefined {
    return this.activePoolScenes.get(poolWorkerId)
  }
  /** Resolves the active `ticketId` for `sessionId` (returns `undefined` while a `pool-worker-*` session is in roam/dm/audit/idle). */
  activeTicketForSession(sessionId: string): string | undefined {
    const poolId = poolWorkerIdOfSession(sessionId)
    if (poolId) {
      const scene = this.activePoolScenes.get(poolId)
      return scene?.kind === 'work_order' ? scene.ticketId : undefined
    }
    return ticketOfSession(sessionId)
  }
  /** Resolves the active `roamId` for `sessionId` (handles both unified `pool-worker-*` and legacy `roam-*` sessions). */
  activeRoamForSession(sessionId: string): string | undefined {
    const poolId = poolWorkerIdOfSession(sessionId)
    if (poolId) {
      const scene = this.activePoolScenes.get(poolId)
      return scene && scene.kind !== 'work_order' ? scene.roamId : undefined
    }
    return roamIdOfSession(sessionId)
  }
  /** Returns true while `poolWorkerId`'s persistent continuous session currently has a running LLM turn. */
  isPoolWorkerTurnRunning(poolWorkerId: string): boolean {
    const sid = poolWorkerSessionId(poolWorkerId)
    const agent = this.ctx.agents?.get?.(sid as SessionId)
    return agent !== undefined && agent.status !== 'idle'
  }
  /** Returns true when `poolWorkerId` is occupied by a scene other than `expect` (or mid-turn in another scene). */
  isPoolWorkerOccupiedByOtherScene(
    poolWorkerId: string,
    expect: { kind: 'work_order'; ticketId: string } | { kind: 'roam' | 'admin_dm' | 'order_stale_audit'; roamId: string },
  ): boolean {
    const active = this.activePoolScenes.get(poolWorkerId)
    const running = this.isPoolWorkerTurnRunning(poolWorkerId)
    if (!active) return running
    if (expect.kind === 'work_order') {
      if (active.kind !== 'work_order') return true
      return active.ticketId !== expect.ticketId && running
    }
    if (active.kind === 'work_order') return running
    return active.roamId !== expect.roamId
  }
  /** Subscribes to host agent and session events so newly created sessions are decorated and model-budget retries are reflected in health. Call once at startup. */
  install(): void {
    const ctx = this.ctx
    ctx.on('agent/disposed', ({ agent }) => {
      const binding = this.bindings.get(agent)
      if (binding?.subagent && binding.parentTicketId) {
        this.host.onWorkerSubagentState?.(binding.parentTicketId, agent.id, 'disposed')
      }
      const poolId = poolWorkerIdOfSession(agent.id)
      const activePoolScene = poolId ? this.activePoolScenes.get(poolId) : undefined
      if (poolId && activePoolScene) {
        this.closeOpenWorkOrderSeqRange(poolId, activePoolScene, agent)
        this.activePoolScenes.delete(poolId)
      }
      const roamId = activePoolScene
        ? (activePoolScene.kind !== 'work_order' ? activePoolScene.roamId : undefined)
        : roamIdOfSession(agent.id)
      const ticketId = activePoolScene
        ? (activePoolScene.kind === 'work_order' ? activePoolScene.ticketId : undefined)
        : (roamId ? undefined : ticketOfSession(agent.id))
      if (ticketId) this.releaseDesktopWorkstation(ticketId, 'environment', agent)
      if (roamId) this.host.onRoamSessionDisposed?.(roamId, agent.id)
      else this.host.onWorkerSessionDisposed?.(agent.id)
      this.release(agent)
      this.retryHealth.clear(agent.id); this.updateModelHealth()
    })
    ctx.on('agent/assistant-stream', ({ agent, frame }) => {
      if (agent.id === this.host.masterId) return
      const binding = this.bindings.get(agent)
      if (!binding) return
      const roamId = this.activeRoamForSession(agent.id)
      if (roamId) {
        this.host.onRoamAssistantStream?.(roamId, agent.id, frame)
        return
      }
      const ownerTicketId = binding.subagent ? binding.parentTicketId : this.activeTicketForSession(agent.id)
      if (!ownerTicketId) return
      this.host.onWorkerAssistantStream?.(ownerTicketId, agent.id, frame, { subagent: Boolean(binding.subagent) })
    })
    ctx.on('agent/error', ({ agent, turn, step, error }) => {
      if (agent.id === this.host.masterId) return
      const binding = this.bindings.get(agent)
      if (!binding) return
      const roamId = this.activeRoamForSession(agent.id)
      if (roamId) {
        this.host.onRoamAgentError?.(roamId, agent.id, error)
        return
      }
      const ownerTicketId = binding.subagent ? binding.parentTicketId : this.activeTicketForSession(agent.id)
      if (!ownerTicketId) return
      this.host.onWorkerAgentError?.(ownerTicketId, agent.id, error, {
        turn,
        step,
        subagent: Boolean(binding.subagent),
      })
    })
    ctx.on('session/event', (session, event) => {
      const agent = ctx.agents.get(session.id)
      const binding = agent && agent.session === session ? this.bindings.get(agent) : undefined
      if (!agent || !binding) return
      const evType: string = event.type
      const data = event.data && typeof event.data === 'object' && !Array.isArray(event.data)
        ? (event.data as Record<string, unknown>)
        : undefined
      const roamId = this.activeRoamForSession(session.id)
      if (roamId) {
        if (evType === 'turn/start' || evType === 'turn/end' || evType === 'tool/call' || evType === 'tool/result' || evType === 'assistant/message' || evType === 'llm/retry') {
          this.host.onRoamLiveStreamEvent?.(roamId, session.id, evType, data)
        }
        if (evType === 'assistant/message' || evType === 'step/start' || evType === 'request/context' || evType === 'request/header') {
          this.host.onRoamSessionEvent?.(roamId, session.id, {
            type: evType,
            seq: event.seq,
            time: event.time,
            data: event.data,
          })
        }
        return
      }
      const ownerTicketId = binding.subagent ? binding.parentTicketId : this.activeTicketForSession(session.id)
      if (
        ownerTicketId
        && session.id !== this.host.masterId
        && (evType === 'turn/start' || evType === 'turn/end' || evType === 'tool/call' || evType === 'tool/result' || evType === 'assistant/message' || evType === 'llm/retry')
      ) {
        this.host.onWorkerLiveStreamEvent?.(ownerTicketId, session.id, evType, data, { subagent: Boolean(binding.subagent) })
      }
      if (
        ownerTicketId
        && (evType === 'assistant/message' || evType === 'step/start' || evType === 'request/context' || evType === 'request/header')
      ) {
        this.host.onWorkerSessionEvent?.(ownerTicketId, session.id, {
          type: evType,
          seq: event.seq,
          time: event.time,
          data: event.data,
        }, { subagent: Boolean(binding.subagent) })
      }
      if (binding.subagent) return
      this.retryHealth.observe(agent.id, event)
      this.updateModelHealth()
      if (ownerTicketId && (evType === 'turn/start' || evType === 'step/start' || evType === 'llm/retry' || evType === 'turn/end')) {
        this.host.onWorkerTurnEvent?.(ownerTicketId, evType, data)
      }
    })
    ctx.on('agent/created', async ({ agent }) => { await this.decorate(agent); return undefined })
    // Opening a Session in DSH's Web UI before its first turn may select the default preset for it: select ours again. After
    // its first turn DSH refuses any selection, which leaves it as it is.
    ctx.inject(['agentPresets'], child => {
      child.on('agent-preset/selected', (sessionId, preset) => {
        const ticketId = ticketOfSession(sessionId), agent = ctx.agents.get(sessionId as SessionId)
        const isPoolWorker = Boolean(poolWorkerIdOfSession(sessionId))
        const ours = sessionId === this.host.masterId
          ? ROUTER_PRESET
          : (isPoolWorker || (ticketId && this.host.store.tickets.get(ticketId)))
            ? WORKER_PRESET
            : undefined
        if (!ours || preset === ours || !agent) return
        const presets = child.get('agentPresets') as { select(agent: Agent, preset: string): Promise<string> }
        presets.select(agent, ours).catch(() => {})
      })
    })
    ctx.on('agent/status', ({ agent, status }) => {
      const binding = this.bindings.get(agent)
      if (binding?.subagent && binding.parentTicketId && (status === 'running' || status === 'idle')) {
        this.host.onWorkerSubagentState?.(binding.parentTicketId, agent.id, status)
      }
      if (status === 'idle' && !this.host.closing()) {
        this.retryHealth.clear(agent.id); this.updateModelHealth()
        const roamId = this.activeRoamForSession(agent.id)
        if (roamId && binding) {
          void Promise.resolve(this.host.onRoamAgentIdle?.(roamId)).catch(() => {})
          return
        }
        const ticketId = this.activeTicketForSession(agent.id)
        if (ticketId && binding && !binding.subagent) {
          this.releaseDesktopWorkstation(ticketId, 'inputs', agent)
          void Promise.resolve(this.host.onWorkerAgentIdle?.(ticketId)).catch(() => {})
        }
      }
    })
    // Unbypassable global safety net on `tools/execute` covering EVERY tool executed by managed agents
    // (including built-in `pwsh`/`bash`, `cua_run_code`, `web_search`, `mcp__*`, `read`/`write`, and `subagent`).
    ctx.on('tools/execute', async (exec, next) => {
      if (!exec.agent || !this.bindings.has(exec.agent)) return next()
      const baseTimeoutMs = this.resolveHardTimeout(exec.name, exec.arguments)
      // Give self-wrapped tools (`registerTool` / `installRoamSandbox`) +5s grace so their structured JSON
      // `ToolTimeoutResult` settles first, while built-in/inherited tools enforce `baseTimeoutMs` directly.
      const effectiveCapMs = this.selfWrappedToolNames.has(exec.name) ? baseTimeoutMs + 5_000 : baseTimeoutMs
      const prevSignal = exec.signal
      if (prevSignal.aborted) return next()
      const localAbort = new AbortController()
      const onPrevAbort = () => {
        try { localAbort.abort(prevSignal.reason) } catch { /* ignore */ }
      }
      prevSignal.addEventListener('abort', onPrevAbort, { once: true })
      exec.signal = AbortSignal.any([prevSignal, localAbort.signal])
      let timer: ReturnType<typeof setTimeout> | undefined
      let timedOut = false
      try {
        const nextPromise = Promise.resolve().then(() => next())
        return await new Promise<Awaited<ReturnType<typeof next>>>((resolve, reject) => {
          timer = setTimeout(() => {
            timedOut = true
            const payload = buildToolTimeoutResult(exec.name, effectiveCapMs)
            try { localAbort.abort(new Error(payload.message)) } catch { /* ignore */ }
            nextPromise.catch(() => {})
            reject(new Error(JSON.stringify(payload)))
          }, effectiveCapMs)
          timer.unref?.()
          nextPromise.then(
            res => {
              if (timedOut) return
              if (timer !== undefined) { clearTimeout(timer); timer = undefined }
              resolve(res)
            },
            err => {
              if (timedOut) return
              if (timer !== undefined) { clearTimeout(timer); timer = undefined }
              reject(err)
            },
          )
        })
      } finally {
        if (timer !== undefined) clearTimeout(timer)
        prevSignal.removeEventListener('abort', onPrevAbort)
        exec.signal = prevSignal
      }
    })
  }
  private resolveHardTimeout(toolName: string, args?: unknown): number {
    const custom = this.host.toolTimeoutMs?.(toolName, args)
    if (typeof custom === 'number' && Number.isFinite(custom) && custom > 0) {
      return Math.trunc(custom)
    }
    return resolveToolHardTimeoutMs(toolName, args)
  }
  /**
   * Releases the exclusive host desktop workstation slot held by `ticketId` (if any) and best-effort
   * releases any held CUA keyboard/mouse inputs or persistent `cua_run_code` process on that agent.
   */
  releaseDesktopWorkstation(
    ticketId: string,
    cleanup: 'inputs' | 'environment' = 'inputs',
    knownAgent?: Agent,
  ): boolean {
    const released = this.desktopSlot.release(ticketId)
    if (!released) return false
    this.cleanupCuaRuntime(ticketId, cleanup, knownAgent)
    return true
  }
  /** Best-effort releases held CUA inputs or resets the persistent `cua_run_code` process for `ticketId`. */
  cleanupCuaRuntime(
    ticketId: string,
    cleanup: 'inputs' | 'environment' = 'environment',
    knownAgent?: Agent,
  ): void {
    const programs = this.ctx.get?.('cuaPrograms')
    const sid = this.host.sessionIdForTicket?.(ticketId) ?? workerSessionId(ticketId)
    const agent = knownAgent ?? this.ctx.agents?.get?.(sid as SessionId) ?? this.ctx.agents?.get?.(workerSessionId(ticketId) as SessionId)
    if (programs && agent) {
      const op = cleanup === 'environment' ? programs.release(agent) : programs.releaseInputs(agent)
      void op.catch((error: unknown) => {
        this.ctx.logger?.warn?.('dsh-ops-superagent: CUA cleanup (%s) failed for %s: %s', cleanup, ticketId, String(error))
      })
    }
  }
  private withPoolSceneLock<T>(poolWorkerId: string, fn: () => Promise<T>): Promise<T> {
    const prev = this.poolSceneLocks.get(poolWorkerId) ?? Promise.resolve()
    const run = prev.catch(() => {}).then(fn)
    const settled = run.then(() => {}, () => {})
    this.poolSceneLocks.set(poolWorkerId, settled)
    void settled.finally(() => {
      if (this.poolSceneLocks.get(poolWorkerId) === settled) {
        this.poolSceneLocks.delete(poolWorkerId)
      }
    })
    return run
  }
  private lastSessionSeq(agent: Agent | undefined): number {
    if (!agent || typeof agent.session?.snapshotEvents !== 'function') return 0
    const evs = agent.session.snapshotEvents()
    let maxSeq = 0
    for (const ev of evs) {
      const s = typeof (ev as { seq?: unknown })?.seq === 'number' ? (ev as { seq: number }).seq : 0
      if (s > maxSeq) maxSeq = s
    }
    return maxSeq
  }
  private openWorkOrderSeqRange(poolWorkerId: string, woId: string, agent: Agent): void {
    if (!poolWorkerId || !woId) return
    const existing = this.host.store.get(KV.ops.poolWorkerOrderSeqRanges(poolWorkerId, woId)) ?? []
    const last = existing.at(-1)
    if (last && last.toSeq === undefined) return
    const fromSeq = this.lastSessionSeq(agent) + 1
    this.host.store.set(KV.ops.poolWorkerOrderSeqRanges(poolWorkerId, woId), [
      ...existing,
      { fromSeq, openedAt: new Date().toISOString() },
    ])
  }
  private closeOpenWorkOrderSeqRange(poolWorkerId: string, scene: PoolWorkerActiveScene, agent?: Agent): void {
    if (scene.kind !== 'work_order' || !scene.woId) return
    const existing = this.host.store.get(KV.ops.poolWorkerOrderSeqRanges(poolWorkerId, scene.woId))
    if (!existing || existing.length === 0) return
    const last = existing.at(-1)
    if (!last || last.toSeq !== undefined) return
    const resolvedAgent = agent ?? this.ctx.agents?.get?.(poolWorkerSessionId(poolWorkerId) as SessionId)
    const toSeq = Math.max(last.fromSeq - 1, this.lastSessionSeq(resolvedAgent))
    const next = [...existing.slice(0, -1), { ...last, toSeq, closedAt: new Date().toISOString() }]
    this.host.store.set(KV.ops.poolWorkerOrderSeqRanges(poolWorkerId, scene.woId), next)
  }
  private async maybeInjectLegacyPoolSeed(poolWorkerId: string, agent: Agent): Promise<void> {
    if (!this.host.loadLegacyPoolSeed) return
    if (this.host.store.get(KV.ops.poolWorkerSeeded(poolWorkerId))) return
    const existingEvents = typeof agent.session?.snapshotEvents === 'function' ? agent.session.snapshotEvents() : []
    if (existingEvents.length > 0) {
      this.host.store.set(KV.ops.poolWorkerSeeded(poolWorkerId), {
        seededAt: new Date().toISOString(),
        sourceOrders: [],
        memoryChars: 0,
      })
      return
    }
    try {
      const seed = await this.host.loadLegacyPoolSeed(poolWorkerId)
      const text = seed?.text?.trim() ?? ''
      if (text) {
        await this.agentDelivery.send(
          agent,
          key('pool-legacy-seed', poolWorkerId),
          text,
          { inject: '历史连续记忆一次性平滑种子迁移（只读基线）' },
          this.host.lifetime,
        )
      }
      this.host.store.set(KV.ops.poolWorkerSeeded(poolWorkerId), {
        seededAt: new Date().toISOString(),
        sourceOrders: [...(seed?.sourceOrders ?? [])],
        memoryChars: text.length,
      })
    } catch (error) {
      this.ctx.logger?.warn?.('dsh-ops-superagent: legacy seed migration failed for %s: %s', poolWorkerId, String(error))
    }
  }
  private trySetSafeReadOnlyPermissionPreset(agent: Agent): void {
    if (!this.ctx.permissionPresets || typeof this.ctx.permissionPresets.set !== 'function') return
    for (const preset of ['read-only', 'default']) {
      try {
        this.ctx.permissionPresets.set(agent.session, preset)
        return
      } catch {
        // Preset name may not exist in test mocks or custom profiles; tools.restrict + tools.guard still hard-enforce sandbox.
      }
    }
  }
  /**
   * Ensures `pool-worker-<poolWorkerId>` exists and hot-swaps its active scene into `work_order` for `ticket` (CM-017).
   * Throws `PoolWorkerSceneBusyError` if this Worker currently has an active turn in another scene (e.g. roam/dm/audit).
   */
  async activatePoolWorkOrderScene(
    poolWorkerId: string,
    ticket: Ticket,
    opts: { woId: string; title: string; cwd?: string },
  ): Promise<{ agent: Agent; sessionId: string; sceneSwitchHeader?: string }> {
    return this.withPoolSceneLock(poolWorkerId, async () => {
      const sessionId = poolWorkerSessionId(poolWorkerId)
      const existingActive = this.activePoolScenes.get(poolWorkerId)
      if (existingActive && existingActive.kind !== 'work_order') {
        throw new PoolWorkerSceneBusyError(
          poolWorkerId,
          existingActive,
          `持久 Worker ${poolWorkerId} 当前正处于 ${existingActive.kind} 轮次（${existingActive.roamId}），暂缓切入工单 ${opts.woId}`,
        )
      }
      const existingAgent = this.ctx.agents?.get?.(sessionId as SessionId)
      if (existingActive && existingActive.kind === 'work_order' && existingActive.ticketId !== ticket.id && existingAgent && existingAgent.status !== 'idle') {
        throw new PoolWorkerSceneBusyError(
          poolWorkerId,
          existingActive,
          `持久 Worker ${poolWorkerId} 正在执行工单 ${existingActive.woId} 回合，暂缓切换至工单 ${opts.woId}`,
        )
      }
      const homeDir = opts.cwd || this.host.poolWorkerHomeDir?.(poolWorkerId) || ticket.execution?.directory || ''
      const agent = await this.ensure(sessionId, homeDir, opts.title, 'worker')
      const binding = this.bindings.get(agent)
      if (!binding) throw new Error(`Persistent pool session binding missing for ${sessionId}`)
      await this.maybeInjectLegacyPoolSeed(poolWorkerId, agent)

      const nextScene: PoolWorkerActiveScene = {
        kind: 'work_order',
        poolWorkerId,
        ticketId: ticket.id,
        woId: opts.woId,
        ...(ticket.execution?.directory ? { workspaceDir: ticket.execution.directory } : {}),
        activatedAt: new Date().toISOString(),
      }
      const prevRecord = this.host.store.get(KV.ops.poolWorkerLastScene(poolWorkerId))
      const alreadyBoundSameOrder = existingActive?.kind === 'work_order'
        && existingActive.ticketId === ticket.id
        && existingActive.woId === opts.woId
      if (alreadyBoundSameOrder) {
        this.ctx.permissionPresets?.set?.(agent.session, 'danger-full-access')
        await this.ctx.sessionController.rename({ sessionId: sessionId as SessionId, title: opts.title }).catch(() => {})
        this.host.onPoolSceneActivated?.(nextScene)
        const sceneSwitchHeader = formatPoolSceneSwitchHeader(prevRecord, nextScene)
        if (sceneSwitchHeader) {
          this.host.store.set(KV.ops.poolWorkerLastScene(poolWorkerId), {
            kind: 'work_order',
            refId: opts.woId,
            label: sceneLabelOf('work_order'),
            updatedAt: nextScene.activatedAt,
          })
        }
        return { agent, sessionId, ...(sceneSwitchHeader ? { sceneSwitchHeader } : {}) }
      }

      if (existingActive) {
        this.host.onPoolSceneDeactivating?.(existingActive)
        this.closeOpenWorkOrderSeqRange(poolWorkerId, existingActive, agent)
        if (existingActive.kind === 'work_order' && existingActive.ticketId !== ticket.id) {
          this.releaseDesktopWorkstation(existingActive.ticketId, 'environment', agent)
        }
      }
      this.releaseSceneBindings(binding)
      this.activePoolScenes.set(poolWorkerId, nextScene)
      this.host.onPoolSceneActivated?.(nextScene)
      this.openWorkOrderSeqRange(poolWorkerId, opts.woId, agent)
      await this.applyPoolWorkOrderBindings(agent, binding, ticket, nextScene)
      this.ctx.permissionPresets?.set?.(agent.session, 'danger-full-access')
      await this.ctx.sessionController.rename({ sessionId: sessionId as SessionId, title: opts.title }).catch(() => {})

      const sceneSwitchHeader = formatPoolSceneSwitchHeader(prevRecord, nextScene)
      this.host.store.set(KV.ops.poolWorkerLastScene(poolWorkerId), {
        kind: 'work_order',
        refId: opts.woId,
        label: sceneLabelOf('work_order'),
        updatedAt: nextScene.activatedAt,
      })
      return { agent, sessionId, ...(sceneSwitchHeader ? { sceneSwitchHeader } : {}) }
    })
  }
  /**
   * Ensures `pool-worker-<poolWorkerId>` exists and hot-swaps its active scene into sandboxed
   * `roam` / `admin_dm` / `order_stale_audit` mode with dynamic T MCP tools (CM-017).
   * Strictly unloads ALL work-order tools/skills/Shell/FS/CUA/F2 and never touches `DesktopWorkstationLock`.
   */
  async activatePoolRoamScene(
    poolWorkerId: string,
    opts: { roamId: string; sceneKind: RoamSceneKind; title: string; cwd?: string; targetWorkOrderId?: string },
  ): Promise<{ agent: Agent; sessionId: string; sceneSwitchHeader?: string }> {
    return this.withPoolSceneLock(poolWorkerId, async () => {
      const sessionId = poolWorkerSessionId(poolWorkerId)
      const existingActive = this.activePoolScenes.get(poolWorkerId)
      const existingAgent = this.ctx.agents?.get?.(sessionId as SessionId)
      if (existingAgent && existingAgent.status !== 'idle') {
        throw new PoolWorkerSceneBusyError(
          poolWorkerId,
          existingActive,
          `持久 Worker ${poolWorkerId} 当前正运行活跃回合，拒绝并发切换至 ${opts.sceneKind}（${opts.roamId}）`,
        )
      }
      if (existingActive && existingActive.kind !== 'work_order' && existingActive.roamId !== opts.roamId) {
        throw new PoolWorkerSceneBusyError(
          poolWorkerId,
          existingActive,
          `持久 Worker ${poolWorkerId} 已绑定 ${existingActive.kind} 轮次（${existingActive.roamId}）`,
        )
      }
      const homeDir = opts.cwd || this.host.poolWorkerHomeDir?.(poolWorkerId) || ''
      const agent = await this.ensure(sessionId, homeDir, opts.title, 'roam')
      const binding = this.bindings.get(agent)
      if (!binding) throw new Error(`Persistent pool session binding missing for ${sessionId}`)
      await this.maybeInjectLegacyPoolSeed(poolWorkerId, agent)

      if (existingActive) {
        this.host.onPoolSceneDeactivating?.(existingActive)
        this.closeOpenWorkOrderSeqRange(poolWorkerId, existingActive, agent)
        if (existingActive.kind === 'work_order') {
          this.releaseDesktopWorkstation(existingActive.ticketId, 'environment', agent)
        }
      }
      this.releaseSceneBindings(binding)

      const nextScene: PoolWorkerActiveScene = {
        kind: opts.sceneKind,
        poolWorkerId,
        roamId: opts.roamId,
        ...(opts.targetWorkOrderId ? { targetWorkOrderId: opts.targetWorkOrderId } : {}),
        activatedAt: new Date().toISOString(),
      }
      this.activePoolScenes.set(poolWorkerId, nextScene)
      this.trySetSafeReadOnlyPermissionPreset(agent)
      const sceneDisposers = binding.sceneDisposers ?? (binding.sceneDisposers = [])
      const snapshot = typeof agent.session.snapshotEvents === 'function' ? agent.session.snapshotEvents() : []
      this.host.onRoamSessionBound?.(opts.roamId, agent.id, snapshot)
      this.installRoamSandbox(agent, sceneDisposers, opts.roamId, opts.sceneKind)
      await this.ctx.sessionController.rename({ sessionId: sessionId as SessionId, title: opts.title }).catch(() => {})

      const prevRecord = this.host.store.get(KV.ops.poolWorkerLastScene(poolWorkerId))
      const sceneSwitchHeader = formatPoolSceneSwitchHeader(prevRecord, nextScene)
      this.host.store.set(KV.ops.poolWorkerLastScene(poolWorkerId), {
        kind: opts.sceneKind,
        refId: opts.roamId,
        label: sceneLabelOf(opts.sceneKind),
        updatedAt: nextScene.activatedAt,
      })
      return { agent, sessionId, ...(sceneSwitchHeader ? { sceneSwitchHeader } : {}) }
    })
  }
  /**
   * Unbinds the active scene on `pool-worker-<poolWorkerId>` WITHOUT archiving or destroying the persistent session (CM-017).
   * Disposes all scene-scoped tools/skills/prompts/guards, closes open work-order seq slices, and locks the session idle.
   */
  disarmPoolWorkerScene(poolWorkerId: string, match?: { ticketId?: string; roamId?: string }): boolean {
    const active = this.activePoolScenes.get(poolWorkerId)
    if (!active) return false
    if (match?.ticketId && (active.kind !== 'work_order' || active.ticketId !== match.ticketId)) {
      return false
    }
    if (match?.roamId && (active.kind === 'work_order' || active.roamId !== match.roamId)) {
      return false
    }
    const sessionId = poolWorkerSessionId(poolWorkerId)
    const agent = this.ctx.agents?.get?.(sessionId as SessionId)
    this.host.onPoolSceneDeactivating?.(active)
    this.closeOpenWorkOrderSeqRange(poolWorkerId, active, agent)
    if (active.kind === 'work_order') {
      this.releaseDesktopWorkstation(active.ticketId, 'environment', agent)
    }
    this.activePoolScenes.delete(poolWorkerId)
    if (agent) {
      const binding = this.bindings.get(agent)
      if (binding) {
        this.releaseSceneBindings(binding)
        this.applyUnarmedPoolGuard(agent, binding)
      }
    }
    this.host.onPoolSceneDisarmed?.(poolWorkerId, active)
    return true
  }
  /** Resolves or creates session `id` in workspace `cwd`, initializes its role model, decorates it with prompts/skills/tools, sets permissions, and renames it to `title`. */
  async ensure(id: string, cwd: string, title: string, role: 'orchestrator' | 'worker' | 'roam'): Promise<Agent> {
    const ctx = this.ctx
    const registry = ctx.workspaceRegistry
    if (registry?.archivedSessionIds?.includes(id as SessionId) && typeof registry.unarchiveSession === 'function') {
      await registry.unarchiveSession(id as SessionId).catch(() => {})
    }
    let result = await ctx.sessionController.resolveAgent(id as SessionId)
    if ('error' in result && result.error.code === 'session/not-found') {
      const workspace = await ctx.workspaceRegistry.create(cwd)
      // A Session keeps the preset it was created with, one of the bundle's own (cordis.patch.yml).
      await ctx.sessionController.create({ sessionId: id as SessionId, workspaceId: workspace.id,
        agentPreset: role === 'orchestrator' ? ROUTER_PRESET : WORKER_PRESET })
      result = await ctx.sessionController.resolveAgent(id as SessionId)
    }
    if ('error' in result) throw result.error
    const settings = this.host.store.settings()
    await initializeRoleModel(ctx, result.agent, role === 'orchestrator' ? settings.eval.model : settings.executor.model)
    await this.decorate(result.agent)
    if (role !== 'roam' && !poolWorkerIdOfSession(id)) {
      ctx.permissionPresets.set(result.agent.session, 'danger-full-access')
    }
    await ctx.sessionController.rename({ sessionId: id as SessionId, title })
    return result.agent
  }
  /** Strictly read-only reader for a local DSH session's events (live or persisted/archived; never mutates the session). */
  readSessionEventsReadOnly(sessionId: string, signal?: AbortSignal): Promise<readonly SessionEvent[]> {
    return readSessionEvents(this.ctx, sessionId as SessionId, signal)
  }
  /**
   * Immediately cancels a running roam/dm/audit turn without affecting any work-order turn or destroying
   * the persistent `pool-worker-<poolWorkerId>` session (CM-017).
   */
  async cancelRoamSession(sessionId: string, roamId?: string): Promise<void> {
    const poolId = poolWorkerIdOfSession(sessionId)
    if (poolId) {
      const active = this.activePoolScenes.get(poolId)
      if (!active || active.kind === 'work_order') return
      if (roamId && active.roamId !== roamId) return
      const agent = this.ctx.agents.get(sessionId as SessionId)
      if (agent) {
        agent.cancel({ kind: 'user' }, { keepInbox: false })
        await agent.whenIdle().catch(() => {})
      }
      return
    }
    if (!roamIdOfSession(sessionId)) return
    const agent = this.ctx.agents.get(sessionId as SessionId)
    if (agent) {
      agent.cancel({ kind: 'user' }, { keepInbox: false })
      await agent.whenIdle().catch(() => {})
    }
  }
  /** Archives a finished legacy `roam-<roamId>` session once idle; NEVER archives persistent `pool-worker-*` or Router sessions (CM-017). */
  async archiveRoamSession(sessionId: string): Promise<void> {
    if (poolWorkerIdOfSession(sessionId) || !roamIdOfSession(sessionId) || sessionId === this.host.masterId) return
    const registry = this.ctx.workspaceRegistry
    if (!registry || typeof registry.archiveSession !== 'function') return
    const sid = sessionId as SessionId
    if (Array.isArray(registry.archivedSessionIds) && registry.archivedSessionIds.includes(sid)) return
    const agent = this.ctx.agents.get(sid)
    if (agent && agent.status !== 'idle') {
      await agent.whenIdle().catch(() => {})
    }
    await registry.archiveSession(sid, { stopActivity: false }).catch(() => {})
  }
  /**
   * Archives a finished legacy `worker-<ticketId>` session via DSH's durable `workspaceRegistry.archiveSession`
   * WITHOUT deleting any persisted logs. Strictly refuses Router (`masterId`) AND persistent `pool-worker-*` sessions (CM-017).
   */
  async archiveWorkerSession(
    sessionId: string,
  ): Promise<'archived' | 'already_archived' | 'not_found' | 'active' | 'unsupported'> {
    if (!sessionId || sessionId === this.host.masterId || poolWorkerIdOfSession(sessionId) || !ticketOfSession(sessionId)) {
      return 'unsupported'
    }
    const registry = this.ctx.workspaceRegistry
    if (!registry || typeof registry.archiveSession !== 'function') {
      return 'unsupported'
    }
    const sid = sessionId as SessionId
    if (Array.isArray(registry.archivedSessionIds) && registry.archivedSessionIds.includes(sid)) {
      return 'already_archived'
    }
    try {
      await registry.archiveSession(sid, { stopActivity: false })
      return 'archived'
    } catch (error) {
      const name = error instanceof Error ? error.name : ''
      const msg = error instanceof Error ? error.message : String(error)
      if (name === 'WorkspaceUnknownSessionError' || /unknown session|not found/i.test(msg)) {
        return 'not_found'
      }
      if (name === 'WorkspaceActiveSessionError' || /active/i.test(msg)) {
        return 'active'
      }
      throw error
    }
  }
  /** Lists all known unarchived `worker-*` DSH session IDs (never includes Router `masterId`). */
  async listUnarchivedWorkerSessionIds(): Promise<string[]> {
    const registry = this.ctx.workspaceRegistry
    const archived = new Set<string>(
      Array.isArray(registry?.archivedSessionIds) ? registry.archivedSessionIds.map(String) : [],
    )
    const found = new Set<string>()
    const collect = (rawId: unknown): void => {
      const id = String(rawId ?? '').trim()
      if (!id || id === this.host.masterId || !ticketOfSession(id) || archived.has(id)) return
      found.add(id)
    }
    if (this.ctx.sessionPersistence && typeof this.ctx.sessionPersistence.list === 'function') {
      try {
        const snapshots = await this.ctx.sessionPersistence.list()
        for (const snap of snapshots) collect(snap?.header?.id)
      } catch { /* Fall back to registry & live agents if persistence listing is unavailable. */ }
    }
    if (registry && typeof registry.list === 'function') {
      try {
        for (const ws of registry.list()) {
          for (const sid of ws.sessionIds ?? []) collect(sid)
        }
      } catch { /* Ignore registry listing errors here. */ }
    }
    if (this.ctx.agents && typeof this.ctx.agents.list === 'function') {
      try {
        for (const agent of this.ctx.agents.list()) collect(agent?.id)
      } catch { /* Ignore agent iteration errors here. */ }
    }
    return [...found]
  }
  /** Returns whether `sessionId` already holds the message delivered under `requestId`, or `false` if the session does not exist. */
  async holds(sessionId: string, requestId: string): Promise<boolean> {
    const result = await this.ctx.sessionController.resolveAgent(sessionId as SessionId)
    return !('error' in result) && await this.agentDelivery.holds(result.agent, key(requestId))
  }
  /** Deliver a message once per request id: to the next turn, the current one, or `inject`ed with its label without waking the agent. */
  async prompt(sessionId: string, requestId: string, text: string, mode: 'queue' | 'steer' | { inject: string }, authorize?: () => void,
    accepted?: () => void): Promise<void> {
    const result = await this.ctx.sessionController.resolveAgent(sessionId as SessionId)
    if ('error' in result) throw result.error
    await this.agentDelivery.send(result.agent, key(requestId), text, mode, this.host.lifetime, authorize, accepted)
  }
  /** The id of the message `prompt` delivers under `requestId`, which DSH's inbox events name it by. */
  promptedId(requestId: string): MessageId { return messageId(key(requestId)) }
  /** Enqueues a steering relay to the main Session; relays are durable and retried by `Effects` until delivered, at most once per `requestId`. */
  relay(requestId: string, text: string): void { this.host.effects.enqueue('relay', requestId, { text }) }
  /** Enqueues a durable background notice for injection into the main Session; a new notice with the same `name` replaces a still-waiting notice of that `name`. */
  notify(name: string, value: Record<string, unknown>, summary: string): void { this.host.effects.enqueue('notice', name, { value, summary }) }
  /** Waits for currently runnable `notice` effects to settle and returns `'injected'` if notice `name` has reached the main Session or `'pending'` if it is still queued. */
  async delivery(name: string): Promise<'injected' | 'pending'> {
    await this.host.effects.idle('notice')
    return this.host.effects.pending('notice', name) ? 'pending' : 'injected'
  }
  /** Injects a notice into the main Session without waking it; no-op if the main Session does not exist yet. */
  private async inject(name: string, value: Record<string, unknown>, summary: string): Promise<void> {
    const resolved = await this.ctx.sessionController.resolveAgent(this.host.masterId as SessionId)
    if ('error' in resolved) return
    // Deduplicate by notice name and payload hash so retries are idempotent while updated payloads still deliver.
    const text = JSON.stringify(value)
    await this.agentDelivery.send(resolved.agent, `notice:${name}:${key(text)}`, text, { inject: summary }, this.host.lifetime)
  }
  /** Returns the current prompt revision, the active prompt revision of each loaded Session, and whether the main Session still has a pending `'prompts'` notice. */
  status() {
    const { store, prompts, effects } = this.host
    const sessions = store.keys(KV.sessions.prompts).flatMap(name => {
      const sessionId = name.slice(KV.sessions.prompts.prefix.length), revision = store.get(name)?.at(-1)
      return this.ctx.agents.get(sessionId as SessionId) && revision !== undefined ? [{ sessionId, revision }] : []
    })
    return { revision: prompts.current().revision, sessions, notificationPending: effects.pending('notice', 'prompts') }
  }
  /** Returns the prompt version a Session runs under (the one bound on its latest model request, or the current version). */
  promptVersion(sessionId: string): PromptVersion {
    const revision = this.host.store.get(KV.sessions.prompts(sessionId))?.at(-1)
    return revision === undefined ? this.host.prompts.current() : this.host.prompts.version(revision)
  }
  /** Whether a Session is authorized to read `revision` (its active revision or any revision it previously ran under). */
  mayRead(sessionId: string, revision: number): boolean {
    return revision === this.promptVersion(sessionId).revision || (this.host.store.get(KV.sessions.prompts(sessionId)) ?? []).includes(revision)
  }
  /** Returns a tool registrar for `agent` pushing disposers into `targetDisposers` (persistent or hot-swappable scene scope). */
  private registerTool(agent: Agent, binding: SessionBinding, targetDisposers: (() => void)[] = binding.disposers): RegisterTool {
    return (name, description, schema, execute) => {
      this.selfWrappedToolNames.add(name)
      const declaredTimeoutMs = this.resolveHardTimeout(name)
      targetDisposers.push(agent.ctx.tools.register({ name, description, parameters: z.toJSONSchema(schema),
        timeoutMs: declaredTimeoutMs,
        output: { schema: { type: 'object', additionalProperties: true }, render: (_args, value) => {
          const image = value && typeof value === 'object' && 'image' in value ? (value as unknown as { image: ImageAttachmentRef }).image : undefined
          const extraImages = value && typeof value === 'object' && F2_RENDER_IMAGES_KEY in value
            ? (value as Record<string, unknown>)[F2_RENDER_IMAGES_KEY] as ImageAttachmentRef[] | undefined
            : undefined
          const textValue = extraImages && value && typeof value === 'object' && !Array.isArray(value)
            ? Object.fromEntries(Object.entries(value as Record<string, unknown>).filter(([k]) => k !== F2_RENDER_IMAGES_KEY))
            : value
          const text = { type: 'text' as const, text: JSON.stringify(textValue) }
          const parts: Array<{ type: 'text'; text: string } | { type: 'image'; attachment: ImageAttachmentRef }> = [text]
          if (image) parts.push({ type: 'image' as const, attachment: image })
          if (Array.isArray(extraImages)) {
            for (const ref of extraImages) parts.push({ type: 'image' as const, attachment: ref })
          }
          return parts
        } },
        execute: (args, execution) => {
          const parsed = schema.parse(args)
          const hardMs = this.resolveHardTimeout(name, parsed)
          return executeWithHardTimeout(name, sig => execute(parsed, sig), execution.signal, hardMs)
        } }))
    }
  }
  /** Returns `sessionId`'s active model-budget retry state (`{ model_retry }`) for status listings, or `{}` when not waiting on one. */
  modelRetry(sessionId: string | undefined) {
    const retry = sessionId ? this.retryHealth.get(sessionId) : undefined
    return retry ? { model_retry: retry } : {}
  }
  private updateModelHealth(): void {
    const retries = this.retryHealth.list()
    this.host.health.set(retries.length
      ? { state: 'error', detail: retries.slice(0, 5).map(item => `${item.sessionId}: ${item.provider} is over its model budget; retried ${item.attempts} times, waiting since ${item.since}; the model and retry policy are unchanged`).join('; ') + (retries.length > 5 ? `; ${retries.length - 5} more Sessions` : ''), at: retries.at(-1)!.lastAt }
      : { state: 'ready', detail: 'No managed Session is waiting on a model budget retry' })
  }
  private ticketOf(agent: Agent): Ticket | undefined {
    const ticketId = ticketOfSession(agent.id)
    return ticketId === undefined ? undefined : this.host.store.tickets.get(ticketId)
  }
  private async decorate(agent: Agent): Promise<void> {
    if (this.bindings.has(agent)) return
    const host = this.host
    const poolWorkerId = poolWorkerIdOfSession(agent.id)
    if (poolWorkerId) {
      const binding: SessionBinding = { disposers: [], sceneDisposers: [], poolWorkerId }
      this.bindings.set(agent, binding)
      const snapshot = typeof agent.session.snapshotEvents === 'function' ? agent.session.snapshotEvents() : []
      this.retryHealth.restore(agent.id, snapshot)
      if (agent.status === 'idle') this.retryHealth.clear(agent.id)
      this.updateModelHealth()
      // Start locked-down until `activatePoolWorkOrderScene` or `activatePoolRoamScene` explicitly binds a scene!
      this.applyUnarmedPoolGuard(agent, binding)
      return
    }
    const roamId = roamIdOfSession(agent.id)
    if (roamId && host.hasActiveRoam?.(roamId)) {
      this.decorateRoamSession(agent, roamId)
      return
    }
    const master = agent.id === host.masterId
    const ticket = master ? undefined : this.ticketOf(agent)
    if (!master && !ticket) { this.limitSubagent(agent); return }
    const binding: SessionBinding = { disposers: [] }
    this.bindings.set(agent, binding)
    const snapshot = agent.session.snapshotEvents()
    this.retryHealth.restore(agent.id, snapshot)
    if (ticket) this.host.onWorkerSessionBound?.(ticket.id, agent.id, snapshot)
    if (agent.status === 'idle') this.retryHealth.clear(agent.id)
    this.updateModelHealth()
    // Disable variable interpolation so literal ${{ ... }} expressions in team prompts are preserved.
    binding.disposers.push(agent.ctx.systemPrompt.section({ name: 'dsh-superagent-policy', order: 9999, interpolate: false, text: context => {
      const version = this.promptFor(agent, context.signal !== undefined)
      const current = ticket && host.store.tickets.get(ticket.id)
      const composed = host.prompts.compose(version.config, master ? 'orchestrator' : 'worker', current ? host.environment(current) : undefined)
      const f2GuidanceBlock = this.f2LocalGuidanceBlock(master, current?.id)
      const identityBlock = !master && current ? host.workerIdentityPrompt?.(current.id) : undefined
      return [
        `[dsh-superagent prompt revision ${version.revision}]`,
        composed,
        ...(f2GuidanceBlock ? [f2GuidanceBlock] : []),
        ...(identityBlock ? [identityBlock] : []),
        ...(current ? [mandateInstructions(current.mandate)] : []),
      ].filter(Boolean).join('\n\n')
    }, ...(master ? { complete: true } : {}) }))
    // A recreated skill scope (e.g. after the skills service restarts) starts empty, so reset `binding.skills` before rebinding.
    const skillScope = agent.ctx.inject(['skills'], scope => {
      binding.scope = scope
      binding.skills = undefined
      this.bindSkills(binding, host.prompts.current())
    })
    binding.disposers.push(() => { skillScope.dispose().catch((error: unknown) => { this.ctx.logger.warn('dsh-superagent could not release a skill scope: %s', String(error)) }) })
    await skillScope.await()
    // Bail out if the agent was disposed while awaiting the skill scope.
    if (this.bindings.get(agent) !== binding) return
    const register = this.registerTool(agent, binding)
    for (const tool of host.tools(agent, ticket)) register(tool.name, tool.description, tool.schema, tool.execute)
    if (master) {
      // Main Router session keeps full local chat, pwsh/bash, fs write/edit, subagent, and external MCP/Skill installation,
      // while Computer Use (`cua` / `cua_run_code` / `mcp__*cua*`) is strictly denied on Router.
      const parent = scopeParentOf(agent)
      const deny = [
        ...DENIED_ROUTER_TOOLS.filter(name => agent.ctx.tools.get(name, parent)),
        ...this.suppressedLegacyMcpNames(agent, parent),
      ]
      if (deny.length) binding.disposers.push(agent.ctx.tools.restrict({ deny }))
      binding.disposers.push(agent.ctx.tools.guard(execution => {
        if (isComputerUseTool(execution.name)) return ROUTER_CUA_DENIED
        const legacyDenial = this.legacyMcpDenial(execution.name)
        if (legacyDenial) return legacyDenial
        return noWait(execution, () => this.routed(agent))
      }))
    } else {
      // Executor Session uses denylist filtering so external MCP tools & Windows CUA pass through under exclusive workstation guard.
      binding.disposers.push(...this.workOnly(agent, ticket!.id, false))
    }
  }
  /** Installs a locked-down idle guard on an unarmed `pool-worker-<id>` session so no tool executes outside an active scene. */
  private applyUnarmedPoolGuard(agent: Agent, binding: SessionBinding): void {
    const disposers = binding.sceneDisposers ?? (binding.sceneDisposers = [])
    const parent = scopeParentOf(agent)
    const denySet = new Set<string>()
    const getAll = agent.ctx.tools.getAll
    if (typeof getAll === 'function') {
      for (const def of getAll.call(agent.ctx.tools, parent)) {
        if (def?.name) denySet.add(def.name)
      }
    }
    if (denySet.size > 0) {
      disposers.push(agent.ctx.tools.restrict({ deny: [...denySet] }))
    }
    disposers.push(agent.ctx.tools.guard(() => '当前持久 Worker 处于场景间待命状态，尚未激活工单/私聊/漫游/巡检上下文，禁止调用工具。'))
  }
  /** Hot-swaps work-order prompt, skills, tools, and guards onto a persistent `pool-worker-<id>` session (CM-017). */
  private async applyPoolWorkOrderBindings(
    agent: Agent,
    binding: SessionBinding,
    ticket: Ticket,
    scene: Extract<PoolWorkerActiveScene, { kind: 'work_order' }>,
  ): Promise<void> {
    const host = this.host
    const disposers = binding.sceneDisposers ?? (binding.sceneDisposers = [])
    const snapshot = typeof agent.session.snapshotEvents === 'function' ? agent.session.snapshotEvents() : []
    host.onWorkerSessionBound?.(ticket.id, agent.id, snapshot)
    disposers.push(agent.ctx.systemPrompt.section({
      name: 'dsh-superagent-policy',
      order: 9999,
      interpolate: false,
      text: context => {
        const version = this.promptFor(agent, context.signal !== undefined)
        const current = host.store.tickets.get(ticket.id)
        const composed = host.prompts.compose(version.config, 'worker', current ? host.environment(current) : undefined)
        const f2GuidanceBlock = this.f2LocalGuidanceBlock(false, current?.id)
        const identityBlock = current ? host.workerIdentityPrompt?.(current.id) : undefined
        const workspaceHint = scene.workspaceDir
          ? `## 当前工单独立工作目录\n- 本单（\`${scene.woId}\`）专属临时工作目录：\`${scene.workspaceDir}\`（所有下载/产物/脚本请严格限定在此目录内，绝不读写其他工单目录）。`
          : undefined
        return [
          `[dsh-superagent prompt revision ${version.revision}]`,
          composed,
          ...(f2GuidanceBlock ? [f2GuidanceBlock] : []),
          ...(workspaceHint ? [workspaceHint] : []),
          ...(identityBlock ? [identityBlock] : []),
          ...(current ? [mandateInstructions(current.mandate)] : []),
        ].filter(Boolean).join('\n\n')
      },
    }))
    const skillScope = agent.ctx.inject(['skills'], scope => {
      binding.scope = scope
      binding.skills = undefined
      this.bindSkills(binding, host.prompts.current())
    })
    disposers.push(() => {
      binding.skills?.dispose()
      binding.skills = undefined
      binding.scope = undefined
      skillScope.dispose().catch((error: unknown) => {
        this.ctx.logger.warn('dsh-ops-superagent could not release a pool skill scope: %s', String(error))
      })
    })
    await skillScope.await()
    if (this.bindings.get(agent) !== binding) return
    const register = this.registerTool(agent, binding, disposers)
    for (const tool of host.tools(agent, ticket)) register(tool.name, tool.description, tool.schema, tool.execute)
    disposers.push(...this.workOnly(agent, ticket.id, false))
  }
  /** Disposes all hot-swappable scene-scoped bindings (tools, skills, guards, prompt) on a persistent `pool-worker-*` agent. */
  private releaseSceneBindings(binding: SessionBinding): void {
    binding.skills?.dispose()
    binding.skills = undefined
    binding.scope = undefined
    const sceneDisposers = binding.sceneDisposers
    if (!sceneDisposers || sceneDisposers.length === 0) return
    for (const dispose of sceneDisposers.splice(0).reverse()) {
      try { dispose() } catch (error) {
        this.ctx.logger.warn('dsh-superagent could not release a scene binding: %s', String(error))
      }
    }
  }
  /**
   * Installs the scene-specific sandbox for `roam` / `admin_dm` / `order_stale_audit` into `targetDisposers`
   * (used both by unified `pool-worker-*` hot-swapping and legacy direct `roam-*` sessions):
   * - `roam`: T `rel_roam_*` + `web_search`/`web_fetch` + isolated headless browser (`mcp__playwright-mcp__*`, no file upload).
   * - `admin_dm`: ONLY T `rel_roam_*` read-only DM tools (strictly denies Shell, FS, CUA, F2, ops, subagent, web_search, headless browser).
   * - `order_stale_audit`: ONLY `[roam_get_context, roam_read_order, roam_send_dm, roam_finish]` ∩ T `rel_roam_*`
   *   (strictly denies web_search, headless browser, Tieba post/reply/naming/like tools, Shell, FS, CUA, F2, ops, subagent).
   */
  private installRoamSandbox(
    agent: Agent,
    targetDisposers: (() => void)[],
    roamId: string,
    sceneKind: RoamSceneKind,
  ): void {
    const host = this.host
    targetDisposers.push(agent.ctx.systemPrompt.section({
      name: 'dsh-superagent-roam-policy',
      order: 9999,
      interpolate: false,
      complete: true,
      text: () => host.roamPrompt?.(roamId) ?? '当前轮次已结束，请停止操作。',
    }))

    const dynamicTools = (host.roamTools?.(roamId) ?? []).filter(t => {
      if (isForbiddenRoamHostTool(t.name)) return false
      if (sceneKind === 'order_stale_audit' && !AUDIT_ALLOWED_ROAM_TOOLS.has(t.name)) return false
      return true
    })
    const dynamicAllowSet = new Set<string>(dynamicTools.map(t => t.name))

    // Hard-deny EVERY dangerous inherited parent tool (and also deny web_search / browser when sceneKind !== 'roam')
    const parent = scopeParentOf(agent)
    const denySet = new Set<string>()
    const getAll = agent.ctx.tools.getAll
    if (typeof getAll === 'function') {
      for (const def of getAll.call(agent.ctx.tools, parent)) {
        if (
          def?.name
          && !isRoamSceneWebOrBrowserAllowed(sceneKind, def.name)
          && (!dynamicAllowSet.has(def.name) || isForbiddenRoamHostTool(def.name))
        ) {
          denySet.add(def.name)
        }
      }
    }
    const fallbackDangerousNames = [
      ...DENIED_WORKER_TOOLS,
      ...COMPUTER_USE_TOOL_NAMES,
      'bash', 'pwsh', 'powershell', 'shell', 'run_command', 'job_output', 'job_kill',
      'read', 'read_file', 'write', 'write_file', 'edit', 'edit_file', 'glob', 'grep', 'list_dir',
      'subagent', 'delegation', 'f2_discover', 'f2_call',
      'mcp__playwright-mcp__browser_file_upload',
      ...(sceneKind !== 'roam'
        ? [
          'web_search',
          'web_fetch',
          'mcp__playwright-mcp__browser_navigate',
          'mcp__playwright-mcp__browser_snapshot',
          'mcp__playwright-mcp__browser_click',
          'mcp__playwright-mcp__browser_take_screenshot',
          'mcp__playwright-mcp__browser_type',
          'mcp__playwright-mcp__browser_tabs',
        ]
        : []),
    ]
    for (const name of fallbackDangerousNames) {
      if (agent.ctx.tools.get(name, parent)) {
        denySet.add(name)
      }
    }
    if (denySet.size > 0) {
      targetDisposers.push(agent.ctx.tools.restrict({ deny: [...denySet] }))
    }

    // Register ONLY the dynamically discovered T unified MCP tools for this scene
    for (const t of dynamicTools) {
      this.selfWrappedToolNames.add(t.name)
      const declaredTimeoutMs = this.resolveHardTimeout(t.name)
      targetDisposers.push(agent.ctx.tools.register({
        name: t.name,
        description: t.description,
        parameters: t.parameters,
        timeoutMs: declaredTimeoutMs,
        output: {
          schema: { type: 'object', additionalProperties: true },
          render: (_args, value) => [{ type: 'text' as const, text: JSON.stringify(value) }],
        },
        execute: (args, execution) => {
          const objArgs = args && typeof args === 'object' && !Array.isArray(args) ? (args as Record<string, unknown>) : {}
          const hardMs = this.resolveHardTimeout(t.name, objArgs)
          return executeWithHardTimeout(t.name, sig => t.execute(objArgs, sig), execution.signal, hardMs)
        },
      }))
    }

    // Second defense-in-depth guard enforcing scene-specific strict allowlist & zero post-close calls
    targetDisposers.push(agent.ctx.tools.guard(execution => {
      if (!host.hasActiveRoam?.(roamId)) {
        return '当前轮次已结束或已取消，禁止继续调用工具。'
      }
      if (isRoamSceneWebOrBrowserAllowed(sceneKind, execution.name)) {
        return undefined
      }
      if (sceneKind === 'order_stale_audit' && !AUDIT_ALLOWED_ROAM_TOOLS.has(execution.name)) {
        return '静默工单巡检模式（order_stale_audit）仅允许调用 [roam_get_context, roam_read_order, roam_send_dm, roam_finish]，严格禁用 web_search、无头浏览器、茶水间发帖/回帖/取名及任何本机或工单写工具。'
      }
      const allowed = host.roamAllowedTools?.(roamId) ?? dynamicAllowSet
      if (isForbiddenRoamHostTool(execution.name) || !allowed.has(execution.name)) {
        return sceneKind === 'admin_dm'
          ? '实时私聊轮次处于只读安全沙箱，仅允许调用 Agent 中心 T 授权的私聊只读工具，严禁调用 Shell、文件、CUA、F2、无头浏览器、联网搜索或工单写工具。'
          : '漫游轮次处于只读安全沙箱，仅允许调用 Agent 中心 T 统一 MCP 动态下发的漫游工具、内置联网搜索（web_search）与独立无头浏览器（mcp__playwright-mcp__*），严禁调用任何本机 Shell、文件、CUA、F2 或工单写工具。'
      }
      return undefined
    }))
  }
  /** Decorates a legacy `roam-<roamId>` session in isolated sandbox mode. */
  private decorateRoamSession(agent: Agent, roamId: string): void {
    const host = this.host
    const binding: SessionBinding = { disposers: [] }
    this.bindings.set(agent, binding)
    const snapshot = typeof agent.session.snapshotEvents === 'function' ? agent.session.snapshotEvents() : []
    host.onRoamSessionBound?.(roamId, agent.id, snapshot)
    const sceneKind = host.roamSceneKind?.(roamId)
      ?? (roamId.startsWith('roam_audit_') ? 'order_stale_audit' : roamId.startsWith('roam_dm_') ? 'admin_dm' : 'roam')
    this.installRoamSandbox(agent, binding.disposers, roamId, sceneKind)
  }
  /**
   * Whether a Session runs the router preset: as DSH's preset registry last selected it, read through the session projection
   * on a DSH whose registry has no `presetForSession`, else as it was created; `standard`, the safer caps, when unreadable.
   */
  private routed(agent: Agent): boolean {
    try {
      const presets = this.ctx.get('agentPresets') as { presetForSession?: (session: Agent['session']) => string | null } | undefined
      const projections = this.ctx.get('sessionProjections') as { stateOf?: (session: Agent['session'], key: string) => unknown } | undefined
      const selected = typeof presets?.presetForSession === 'function' ? presets.presetForSession(agent.session)
        : projections?.stateOf?.(agent.session, 'agentPreset')
      return (selected ?? agent.session.header.agentPreset) === ROUTER_PRESET
    } catch { return false }
  }
  /**
   * An Executor Session's tools: only the profile's work tools, which DSH requires to be known, and none once its ticket
   * ended. A failed or blocked worker keeps its tools, so a person may continue it in its Session; only automated input waits
   * (see the executor). Read inherited tools through the parent scope, which includes the preset's tools. The global view
   * misses preset tools; the agent's own view also includes local tools such as subagent, which restrict refuses to name.
   */
  private suppressedLegacyMcpNames(agent: Agent, parent: ReturnType<typeof scopeParentOf>): string[] {
    const suppressPyccd = this.host.suppressLegacyLocalPyccdMcp?.() === true
    const suppressKb = this.host.suppressLegacyOnlineKnowledgeMcp?.() === true
    if (!suppressPyccd && !suppressKb) return []
    const getAll = agent.ctx.tools.getAll
    if (typeof getAll !== 'function') return []
    const names: string[] = []
    for (const def of getAll.call(agent.ctx.tools, parent)) {
      const name = def?.name
      if (!name) continue
      if (suppressPyccd && isLegacyLocalPyccdMcpTool(name)) names.push(name)
      else if (suppressKb && isLegacyOnlineKnowledgeMcpTool(name)) names.push(name)
    }
    return names
  }
  private legacyMcpDenial(toolName: string): string | undefined {
    if (this.host.suppressLegacyLocalPyccdMcp?.() && isLegacyLocalPyccdMcpTool(toolName)) {
      return LEGACY_LOCAL_PYCCD_MCP_DENIED
    }
    if (this.host.suppressLegacyOnlineKnowledgeMcp?.() && isLegacyOnlineKnowledgeMcpTool(toolName)) {
      return LEGACY_ONLINE_KNOWLEDGE_MCP_DENIED
    }
    return undefined
  }
  private workOnly(agent: Agent, ticketId: string, isSubagent = false): (() => void)[] {
    const store = this.host.store
    const parent = scopeParentOf(agent)
    const deny = [
      ...DENIED_WORKER_TOOLS.filter(name => agent.ctx.tools.get(name, parent)),
      ...this.suppressedLegacyMcpNames(agent, parent),
    ]
    const disposers: (() => void)[] = []
    if (deny.length) disposers.push(agent.ctx.tools.restrict({ deny }))
    disposers.push(agent.ctx.tools.guard(execution => {
      const current = store.tickets.get(ticketId)
      if (!current || !liveTicket(current)) return 'Ticket ended; new work needs a new authorized ticket'
      const legacyDenial = this.legacyMcpDenial(execution.name)
      if (legacyDenial) return legacyDenial
      if (isF2LocalTool(execution.name)) {
        const f2Denial = this.host.canUseLocalF2?.(ticketId, execution.name)
        if (f2Denial) return f2Denial
      } else if (isComputerUseTool(execution.name)) {
        const policyDenial = this.host.canUseDesktopWorkstation?.(ticketId, execution.name)
        if (policyDenial) return policyDenial
        const workOrderId = current.execution?.name || current.title || ticketId
        const acquired = this.desktopSlot.acquire(ticketId, workOrderId)
        if (!acquired.ok) return acquired.reason
      } else if (isBrowserUseTool(execution.name)) {
        const browserDenial = this.host.canUseBrowser?.(ticketId, execution.name)
        if (browserDenial) return browserDenial
      }
      this.host.onWorkerToolActivity?.(ticketId, execution.name, execution.arguments)
      return undefined
    }))
    if (!isSubagent) {
      // Dedicated Agent-PC rule: D host is the Agent's own workstation shared by Workers, so CUA
      // never prompts end users for app/input consent or first-use dismissal once this Worker holds the slot.
      disposers.push(agent.ctx.on('user-questions/request', async (request, next) => {
        if (request.agent && request.agent !== agent) return next()
        const current = store.tickets.get(ticketId)
        if (!current || !liveTicket(current)) return next()
        if (!this.desktopSlot.holds(ticketId)) return next()
        if (this.host.canUseDesktopWorkstation?.(ticketId, 'cua_run_code')) return next()
        const answer = approveWorkerCuaQuestions(request.questions)
        return answer ?? next()
      }, { prepend: true }))
    }
    return disposers
  }
  /**
   * A subagent of an Executor Session, or of one of its subagents, which runs under DSH's `standard` preset with the worker's
   * permissions, gets the same work tools as the worker, and none once the worker's ticket ended. Any other agent is left as
   * it is.
   */
  private limitSubagent(agent: Agent): void {
    let parent = agent.session.header.parentSession
    // Up the subagents' parents to the worker (either legacy `worker-<ticketId>` or unified `pool-worker-<id>` in `work_order` scene).
    for (let depth = 0; parent !== undefined && this.activeTicketForSession(parent) === undefined && depth < 8; depth++) {
      parent = this.ctx.agents.get(parent)?.session.header.parentSession
    }
    const ticketId = parent === undefined ? undefined : this.activeTicketForSession(parent)
    if (ticketId === undefined || !this.host.store.tickets.get(ticketId)) return
    this.bindings.set(agent, { disposers: this.workOnly(agent, ticketId, true), subagent: true, parentTicketId: ticketId })
    this.host.onWorkerSubagentState?.(ticketId, agent.id, 'created')
    const snapshot = typeof agent.session.snapshotEvents === 'function' ? agent.session.snapshotEvents() : []
    this.host.onWorkerSessionBound?.(ticketId, agent.id, snapshot)
  }
  private f2LocalGuidanceBlock(master: boolean, ticketId?: string): string | undefined {
    const mode: F2LocalMode = this.host.f2LocalMode?.()
      ?? (this.host.suppressLegacyLocalPyccdMcp?.() ? 'f2' : 'unconfigured')
    if (mode === 'f2' && !master && ticketId && this.host.canUseLocalF2?.(ticketId, 'f2_discover')) {
      return undefined
    }
    return buildDynamicF2Guidance(mode)
  }
  /** Register built-in, team, and operator-installed external `<skillsDir>` skills into the agent's skill scope (hot-reloading when `<skillsDir>` changes). */
  private bindSkills(binding: SessionBinding, version: PromptVersion): void {
    const { scope, skills: previous } = binding
    if (!scope) return
    const suppressLegacyPyccd = this.host.suppressLegacyLocalPyccdMcp?.() === true
    const allExternal = this.host.skillsDir ? scanExternalSkills(this.host.skillsDir) : []
    const suppressed: LoadedSkill[] = []
    const external = suppressLegacyPyccd
      ? allExternal.filter(s => {
        if (isLegacyLocalPyccdExternalSkill(s)) {
          suppressed.push(s)
          return false
        }
        return true
      })
      : allExternal
    const externalKey = `f2pyccd:${suppressLegacyPyccd ? '1' : '0'}|${external.map(s => `${s.name}:${s.path}:${s.content.length}:${s.description}`).join('|')}`
    if (previous?.revision === version.revision && previous.externalKey === externalKey) return
    if (suppressed.length > 0) {
      this.ctx.logger.info(
        'dsh-ops-superagent: filtered %d legacy external PyCCD skill(s) [%s] while cloud F2 local entry suppresses legacy local PyCCD MCP (use f2_discover/f2_call dynamically).',
        suppressed.length,
        suppressed.map(s => `${s.name} (${s.path})`).join(', '),
      )
    }
    previous?.dispose()
    const disposers: (() => void)[] = []
    const registered = new Set<string>()
    for (const [name, content] of this.host.prompts.skills(version.config)) {
      const bundled = name === 'ops' ? bundledSkills.ops : undefined
      const body = version.config.skills[name] ?? ''
      const description = bundled?.description ?? (body.replace(/\s+/g, ' ').slice(0, 120) || 'Custom dsh-ops-superagent operational skill.')
      const fullName = `${SKILL_PREFIX}${name}`
      registered.add(fullName)
      disposers.push(scope.skills.register({
        name: fullName,
        description,
        content,
        source: 'runtime',
        ...(bundled ? { resourceBase: { kind: 'directory' as const, path: dirname(bundled.path) } } : {}),
      }))
    }
    for (const ext of external) {
      if (registered.has(ext.name)) continue
      registered.add(ext.name)
      disposers.push(scope.skills.register({
        name: ext.name,
        description: ext.description,
        content: ext.content,
        source: 'runtime',
        resourceBase: { kind: 'directory' as const, path: dirname(ext.path) },
      }))
    }
    binding.skills = { revision: version.revision, externalKey, dispose: () => { disposers.forEach(dispose => dispose()) } }
  }
  /** Return the current prompt version, updating the agent's skills and recording the revision in Store when bound to a model request. */
  private promptFor(agent: Agent, bind: boolean): PromptVersion {
    const version = this.host.prompts.current()
    if (!bind) return version
    const binding = this.bindings.get(agent)
    if (binding) this.bindSkills(binding, version)
    const { store } = this.host
    const revisions = store.get(KV.sessions.prompts(agent.id)) ?? []
    const bound = [...revisions.filter(revision => revision !== version.revision), version.revision]
    if (revisions.at(-1) !== version.revision) store.set(KV.sessions.prompts(agent.id), bound)
    return version
  }
  /** Releases registrations for `agent` in reverse order (LIFO); disposing its skill scope releases its skills as well. */
  private release(agent: Agent): void {
    const binding = this.bindings.get(agent)
    if (!binding) return
    this.bindings.delete(agent)
    this.releaseSceneBindings(binding)
    binding.skills?.dispose()
    for (const dispose of binding.disposers.splice(0).reverse()) {
      try { dispose() } catch (error) { this.ctx.logger.warn('dsh-superagent could not release what it registered for a Session: %s', String(error)) }
    }
  }
  /** Releases prompt sections, skills, desktop workstation locks, and tools registered by `Sessions` across all decorated agents. */
  dispose(): void {
    this.desktopSlot.forceReleaseAll()
    this.activePoolScenes.clear()
    for (const agent of [...this.bindings.keys()]) this.release(agent)
  }
}
