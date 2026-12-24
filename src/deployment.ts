/** Plugin configuration and 3-step ops-api startup verification (Windows & POSIX). */
import { hostname } from 'node:os'
import type { Volatile } from '@deepseek-ai/cordis'
import s from '@deepseek-ai/schemastery'
import { z } from 'zod'
import { defaultSkillsDir } from './infra/environment.ts'
import { isAbsolutePath } from './infra/paths.ts'
import { LIMITS } from './limits.ts'
import { DEFAULT_T_CENTER_URL, normalizeTBaseUrl, OpsApiError } from './ops/client.ts'
import { SetupError } from './setup.ts'

const reason = (error: unknown): string => error instanceof Error ? error.message : String(error)
const ABS_PATTERN = /^(?:\/.+|[A-Za-z]:[\\/].+)/
const absolute = (description: string) => s.string().pattern(ABS_PATTERN).description(`${description} Absolute path (Windows or POSIX).`)

/** Plugin configuration of the dsh-ops-superagent entry. */
export const Config = s.object({
  stateDir: absolute('Directory for SQLite database, locks, and ticket work directories (e.g. D:\\dsh-ops-state).').required(),
  skillsDir: s.string().pattern(/^(?:$|\/.+|[A-Za-z]:[\\/].+)/).default('')
    .description('Optional shared external skills directory scanned by Router and all Workers (defaults to <stateDir>/skills).'),
  cleanupWorkspaceOnClose: s.boolean().default(true)
    .description('Automatically delete <stateDir>/work/<wo_id> after closure summary & context archive succeed.').volatile(),
  promptMaxChars: s.number().min(LIMITS.promptMaxChars.min).max(LIMITS.promptMaxChars.max).step(1).default(100000)
    .description('Largest saved prompt configuration, in characters.').volatile(),
  admissionContextMaxPages: s.number().min(LIMITS.admissionContextMaxPages.min).max(LIMITS.admissionContextMaxPages.max).step(1).default(10)
    .description('Pages of thread context one assessment may read.').volatile(),
  admissionContextTimeoutMs: s.number().min(LIMITS.admissionContextTimeoutMs.min).max(LIMITS.admissionContextTimeoutMs.max).step(1)
    .default(15000).description('Time limit of one context read during an assessment, in milliseconds.').volatile(),
})

export type DeploymentConfig = ReturnType<typeof Config>

export interface Machine {
  stateDir: string
  skillsDir: string
  cleanupWorkspaceOnClose: Volatile<boolean> | boolean
  promptMaxChars: Volatile<number>
  admissionContextMaxPages: Volatile<number>
  admissionContextTimeoutMs: Volatile<number>
}

export function machineOf(config: DeploymentConfig): Machine {
  const unknown = Object.keys(config).filter(key => !(key in (Config.dict ?? {})))
  if (unknown.length) {
    throw new Error(`dsh-ops-superagent configuration has unknown keys: ${unknown.join(', ')}`)
  }
  if (!isAbsolutePath(config.stateDir)) {
    throw new Error(`dsh-ops-superagent stateDir must be an absolute path (Windows or POSIX): ${config.stateDir}`)
  }
  const skillsDir = config.skillsDir?.trim() ? config.skillsDir.trim() : defaultSkillsDir(config.stateDir)
  if (!isAbsolutePath(skillsDir)) {
    throw new Error(`dsh-ops-superagent skillsDir must be an absolute path: ${skillsDir}`)
  }
  return {
    stateDir: config.stateDir,
    skillsDir,
    cleanupWorkspaceOnClose: config.cleanupWorkspaceOnClose,
    promptMaxChars: config.promptMaxChars,
    admissionContextMaxPages: config.admissionContextMaxPages,
    admissionContextTimeoutMs: config.admissionContextTimeoutMs,
  }
}

export const OpsAccountSchema = z.object({
  baseUrl: z.string().trim().default(DEFAULT_T_CENTER_URL),
  botToken: z.string().trim().default(''),
  envScope: z.enum(['prod', 'demo']).default('prod'),
  analysisHost: z.string().trim().default(''),
})
export type OpsAccountConfig = z.infer<typeof OpsAccountSchema>

/** Source configuration keys that affect deployment setup and trigger a restart when changed. */
export const SETUP_FIELDS: Readonly<Record<string, readonly string[]>> = {
  ops: ['baseUrl', 'botToken', 'envScope', 'analysisHost'],
}

export interface OpsDeploymentInfo {
  baseUrl: string
  botToken: string
  envScope: 'prod' | 'demo'
  analysisHost: string
  actorId: string
  username: string
  displayName: string
  botRole: string
  hubInstanceId: string
  hostMachineUuid?: string
  streamKeyKid?: string
}

export interface Deployment extends Machine {
  ops: OpsDeploymentInfo
}

/** Narrow probe client interface matching Agent Center T `/personal-assistant/center/v1/org/*` responses. */
export interface OpsSetupProbeClient {
  whoami(): Promise<{
    ok?: boolean
    authenticated?: boolean
    env_scope?: string
    kind?: string
    agent_id?: string
    controller_id?: string
    enabled?: boolean
    actor?: {
      actor_id?: string
      actor_type?: string
      username?: string
      display_name?: string
      bot_role?: string
      scoped_work_order_id?: string
    } | null
    actor_id?: string
    actor_type?: string
    username?: string
    display_name?: string
    bot_role?: string
    scoped_work_order_id?: string
    host_machine_uuid?: string
    stream_key_kid?: string
  }>
  listActors(): Promise<{
    actors?: Array<{
      actor_id?: string
      enabled?: boolean | number
      publish_status?: string
      bot_role?: string
    }>
  }>
  getControlState(): Promise<{
    ok?: boolean
    env_scope?: string
    hub_instance_id?: string
    controller_id?: string
    agent_actor_id?: string
  }>
}

export type OpsProbeFactory = (config: {
  baseUrl: string
  token: string
  envScope: 'prod' | 'demo'
  analysisHost: string
}) => OpsSetupProbeClient

/**
 * Verify Agent Center T organization controller connectivity & authorization (ZERO direct M requests):
 * 1) GET /org/whoami -> authenticated === true, kind === 'controller' (or bot_role !== 'worker'/'triage'), enabled !== false
 * 2) GET /org/actors -> verifies enabled === true and (for prod) publish_status === 'published'
 * 3) GET /org/control-state -> verifies env_scope alignment and resolves hub_instance_id
 */
export async function resolveOpsDeployment(
  machine: Machine,
  rawOpsConfig: unknown,
  createClient: OpsProbeFactory,
): Promise<Deployment> {
  const cfg = OpsAccountSchema.parse(rawOpsConfig ?? {})
  const rawBaseUrl = cfg.baseUrl.replace(/\/+$/, '')
  if (!rawBaseUrl) throw new SetupError('opsUrlUnset')
  let baseUrl: string
  try {
    baseUrl = normalizeTBaseUrl(rawBaseUrl)
  } catch (error) {
    if (error instanceof OpsApiError && error.code === 'direct_m_forbidden') {
      throw new SetupError('opsDirectMForbidden', { baseUrl: rawBaseUrl })
    }
    throw new SetupError('opsUnreachable', { baseUrl: rawBaseUrl, output: reason(error) })
  }
  if (!cfg.botToken) throw new SetupError('opsTokenUnset')
  if (cfg.envScope === 'prod' && !baseUrl.startsWith('https://')) {
    throw new SetupError('opsHttpsRequired', { baseUrl })
  }
  const analysisHost = cfg.analysisHost || hostname() || 'DSH-OPS'
  const client = createClient({
    baseUrl,
    token: cfg.botToken,
    envScope: cfg.envScope,
    analysisHost,
  })

  // Step 1: GET /org/whoami on T
  let me: Awaited<ReturnType<OpsSetupProbeClient['whoami']>>
  try {
    me = await client.whoami()
  } catch (error) {
    const status = (error as { status?: number })?.status
    if (status === 401 || status === 403) {
      throw new SetupError('opsAuthFailed', { baseUrl, output: reason(error) })
    }
    throw new SetupError('opsUnreachable', { baseUrl, output: reason(error) })
  }

  if (me.authenticated === false || me.ok === false || (me.actor === null && !me.actor_id && !me.controller_id)) {
    throw new SetupError('opsAuthFailed', { baseUrl, output: 'GET /org/whoami returned authenticated=false' })
  }
  const meEnv = String(me.env_scope ?? '').trim().toLowerCase()
  if (meEnv && meEnv !== cfg.envScope) {
    throw new SetupError('opsEnvMismatch', { actual: meEnv, expected: cfg.envScope })
  }
  const actor = (me.actor && typeof me.actor === 'object' ? me.actor : me) as {
    actor_id?: string
    actor_type?: string
    username?: string
    display_name?: string
    bot_role?: string
    scoped_work_order_id?: string
  }
  const kind = String(me.kind ?? '').trim().toLowerCase()
  const actorType = String(actor.actor_type ?? (kind === 'controller' || kind === 'worker' ? 'bot' : '')).trim().toLowerCase()
  const actorId = String(actor.actor_id ?? me.controller_id ?? me.actor_id ?? '').trim()
  const botRole = String(actor.bot_role ?? (kind || '')).trim().toLowerCase()
  const scopedWo = String(actor.scoped_work_order_id ?? '').trim()

  if ((actorType !== 'bot' && kind !== 'controller') || !actorId) {
    throw new SetupError('opsNotBot', { actorType: actorType || kind || 'unknown' })
  }
  if (scopedWo || kind === 'worker' || botRole === 'worker' || botRole === 'kb_summary') {
    throw new SetupError('opsScopedWorkerToken', { actorId })
  }
  if (actorId === 'bot:triage' || botRole === 'triage') {
    throw new SetupError('opsTriageForbidden', { actorId })
  }
  if (me.enabled === false) {
    throw new SetupError('opsDisabled', { actorId })
  }

  // Step 2: GET /org/actors on T
  let actorsResp: Awaited<ReturnType<OpsSetupProbeClient['listActors']>>
  try {
    actorsResp = await client.listActors()
  } catch (error) {
    throw new SetupError('opsUnreachable', { baseUrl, output: reason(error) })
  }
  const actorRecord = (actorsResp.actors ?? []).find(row => row.actor_id === actorId)
  if (actorRecord) {
    if (actorRecord.enabled === false || actorRecord.enabled === 0) {
      throw new SetupError('opsDisabled', { actorId })
    }
    const pubStatus = String(actorRecord.publish_status ?? 'published').trim().toLowerCase()
    if (cfg.envScope === 'prod' && pubStatus !== 'published') {
      throw new SetupError('opsNotPublished', { actorId, status: pubStatus })
    }
  }

  // Step 3: GET /org/control-state on T
  let control: Awaited<ReturnType<OpsSetupProbeClient['getControlState']>>
  try {
    control = await client.getControlState()
  } catch (error) {
    throw new SetupError('opsUnreachable', { baseUrl, output: reason(error) })
  }
  const actualEnv = String(control.env_scope ?? '').trim().toLowerCase()
  if (actualEnv && actualEnv !== cfg.envScope) {
    throw new SetupError('opsEnvMismatch', { actual: actualEnv, expected: cfg.envScope })
  }

  const hostMachineUuid = String(me.host_machine_uuid ?? '').trim() || undefined
  const streamKeyKid = String(me.stream_key_kid ?? '').trim() || undefined

  return {
    ...machine,
    ops: {
      baseUrl,
      botToken: cfg.botToken,
      envScope: cfg.envScope,
      analysisHost,
      actorId,
      username: String(actor.username ?? actorId),
      displayName: String(actor.display_name ?? me.display_name ?? actor.username ?? actorId),
      botRole: botRole || 'controller',
      hubInstanceId: String(control.hub_instance_id ?? `agent-center:${cfg.envScope}`),
      ...(hostMachineUuid ? { hostMachineUuid } : {}),
      ...(streamKeyKid ? { streamKeyKid } : {}),
    },
  }
}

/** Mask secret tokens for panel/API responses and logs. */
export function maskToken(token: string): string {
  const clean = (token ?? '').trim()
  if (!clean) return ''
  if (clean.length <= 12) return '***'
  const prefix = clean.includes('_') ? `${clean.slice(0, clean.indexOf('_') + 1)}` : clean.slice(0, 4)
  return `${prefix}...${clean.slice(-6)}`
}
