/** Probes ops-api credentials, prepares local Windows/POSIX directories, and tracks setup readiness. */
import type { Context } from '@deepseek-ai/cordis'
import { UserError } from '../core/index.ts'
import {
  SETUP_FIELDS,
  resolveOpsDeployment,
  type Deployment,
  type Machine,
  type OpsProbeFactory,
} from '../deployment.ts'
import { agentVariables, applyEnvironment, prepareWorkDirectories } from '../infra/environment.ts'
import type { Settings, SettingsBlock } from '../policy.ts'
import { SetupError, type SetupProblem } from '../setup.ts'

export interface SetupHost {
  readonly context: Context
  readonly machine: Machine
  readonly lifetime: AbortSignal
  readonly probeFactory: OpsProbeFactory
  restart(): void
}

const setupFields = (settings: Settings) =>
  JSON.stringify(Object.entries(SETUP_FIELDS).map(([id, keys]) => keys.map(key => {
    const value = settings.sources[id]?.config[key]
    return key === 'tlsRejectUnauthorized' ? (value ?? true) : (value ?? '')
  })))
export const setupChanged = (before: Settings, after: Settings): boolean => setupFields(before) !== setupFields(after)

/**
 * Resolves the work-order platform master bot identity via 3-step verification (`GET /me` + `GET /actors` +
 * `GET /v3/agent/control-state`), prepares `<stateDir>/work` and `<skillsDir>`, and strips ambient tokens.
 */
export class Setup {
  private resolved?: Deployment
  problem?: SetupProblem
  private readonly variables: Record<string, string | undefined>
  private restoreEnvironment?: () => void

  constructor(private readonly host: SetupHost) {
    this.variables = agentVariables()
  }

  get commandEnvironment(): Record<string, string | undefined> {
    return { ...this.variables }
  }

  get deployment(): Deployment {
    if (!this.resolved) throw new Error(`dsh-ops-superagent is waiting for setup: ${this.problem?.detail ?? 'setup has not run'}`)
    return this.resolved
  }

  configured(): boolean { return this.resolved !== undefined }

  async run(settings: Settings): Promise<boolean> {
    try {
      this.problem = undefined
      this.resolved = await this.resolve(settings)
      return true
    } catch (error) {
      if (!(error instanceof SetupError)) throw error
      this.problem = error.problem
      return false
    }
  }

  check(): void {
    if (this.configured()) throw new UserError('setupComplete')
    this.restart()
  }

  restart(): void { setTimeout(this.host.restart, 0) }

  async checkAccounts(block: SettingsBlock, settings: Settings): Promise<void> {
    if (block !== 'source:ops') return
    await resolveOpsDeployment(this.host.machine, settings.sources.ops?.config, this.host.probeFactory)
  }

  async blockCommands(_blocked: readonly string[]): Promise<void> {
    // No POSIX shims written on Windows/POSIX; blockedCommands are enforced via tool guards / environment rules.
  }

  restore(): void {
    this.restoreEnvironment?.()
    this.restoreEnvironment = undefined
  }

  private async resolve(settings: Settings): Promise<Deployment> {
    const { machine, probeFactory } = this.host
    const resolved = await resolveOpsDeployment(machine, settings.sources.ops?.config, probeFactory)
    try {
      await prepareWorkDirectories(machine.stateDir, machine.skillsDir)
    } catch (error) {
      throw new SetupError('environmentFailed', { output: error instanceof Error ? error.message : String(error) })
    }
    this.restoreEnvironment = applyEnvironment(this.variables)
    return resolved
  }
}
