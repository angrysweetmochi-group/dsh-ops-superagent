/** Plugin configuration and 3-step ops-api startup verification (Windows & POSIX). */
import { hostname } from 'node:os'
import type { Volatile } from '@deepseek-ai/cordis'
import s from '@deepseek-ai/schemastery'
import { z } from 'zod'
import { defaultSkillsDir } from './infra/environment.ts'
import { isAbsolutePath } from './infra/paths.ts'
import { LIMITS } from './limits.ts'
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
  baseUrl: z.string().trim().default('https://110.42.211.132:8080/machine-hub/v2'),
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
}

export interface Deployment extends Machine {
  ops: OpsDeploymentInfo
}

/** Narrow probe client interface matching live ops-api v3.1.0 responses. */
export interface OpsSetupProbeClient {
  whoami(): Promise<{
    ok?: boolean
    authenticated?: boolean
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
 * Verify ops-platform-v3 master bot connectivity & authorization using real ops-api v3.1.0 fields:
 * 1) GET /me -> authenticated === true, actor.actor_type === 'bot', !actor.scoped_work_order_id, actor.bot_role !== 'triage'
 * 2) GET /actors -> enabled === true and (for prod) publish_status === 'published'
 * 3) GET /v3/agent/control-state?env_scope=... -> verifies env_scope alignment
 */
export async function resolveOpsDeployment(
  machine: Machine,
  rawOpsConfig: unknown,
  createClient: OpsProbeFactory,
): Promise<Deployment> {
  const cfg = OpsAccountSchema.parse(rawOpsConfig ?? {})
  const baseUrl = cfg.baseUrl.replace(/\/+$/, '')
  if (!baseUrl) throw new SetupError('opsUrlUnset')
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

  // Step 1: GET /me (real ops-api v3.1.0 returns HTTP 200 { ok, authenticated, actor })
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

  if (me.authenticated === false || me.ok === false || (me.actor === null && !me.actor_id)) {
    throw new SetupError('opsAuthFailed', { baseUrl, output: 'GET /me returned authenticated=false' })
  }
  const actor = (me.actor && typeof me.actor === 'object' ? me.actor : me) as {
    actor_id?: string
    actor_type?: string
    username?: string
    display_name?: string
    bot_role?: string
    scoped_work_order_id?: string
  }
  const actorType = String(actor.actor_type ?? '').trim().toLowerCase()
  const actorId = String(actor.actor_id ?? '').trim()
  const botRole = String(actor.bot_role ?? '').trim().toLowerCase()
  const scopedWo = String(actor.scoped_work_order_id ?? '').trim()

  if (actorType !== 'bot' || !actorId) {
    throw new SetupError('opsNotBot', { actorType: actorType || 'unknown' })
  }
  if (scopedWo || botRole === 'worker') {
    throw new SetupError('opsScopedWorkerToken', { actorId })
  }
  if (actorId === 'bot:triage' || botRole === 'triage') {
    throw new SetupError('opsTriageForbidden', { actorId })
  }

  // Step 2: GET /actors (check enabled & publish_status)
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
    const pubStatus = String(actorRecord.publish_status ?? 'sandbox').trim().toLowerCase()
    if (cfg.envScope === 'prod' && pubStatus !== 'published') {
      throw new SetupError('opsNotPublished', { actorId, status: pubStatus })
    }
  }

  // Step 3: GET /v3/agent/control-state?env_scope=...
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

  return {
    ...machine,
    ops: {
      baseUrl,
      botToken: cfg.botToken,
      envScope: cfg.envScope,
      analysisHost,
      actorId,
      username: String(actor.username ?? actorId),
      displayName: String(actor.display_name ?? actor.username ?? actorId),
      botRole: botRole || 'resolver',
      hubInstanceId: String(control.hub_instance_id ?? ''),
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
