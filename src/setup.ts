/** Structured startup and configuration errors with the settings location where the operator can fix them. */
import { fill } from './infra/text.ts'

export type SetupPlace = 'deployment' | 'ops'
export const SETUP_PROBLEMS = {
  environmentFailed: ['deployment', 'Preparing the local state and skills directories failed.'],
  opsUrlUnset: ['ops', 'Work-order platform URL (baseUrl) is not configured.'],
  opsTokenUnset: ['ops', 'Work-order platform master bot token (botToken) is not configured.'],
  opsHttpsRequired: ['ops', 'Production mode (envScope=prod) requires an https:// platform URL; got {baseUrl}.'],
  opsUnreachable: ['ops', 'Cannot connect to work-order platform {baseUrl}.'],
  opsAuthFailed: ['ops', 'Bot token was rejected by work-order platform {baseUrl}.'],
  opsNotBot: ['ops', 'Configured credential belongs to actor_type={actorType}, not a bot account.'],
  opsTriageForbidden: ['ops', 'Triage bot ({actorId}) cannot be used as dsh-ops-superagent master; configure bot:resolver or a published worker-capable bot.'],
  opsScopedWorkerToken: ['ops', 'Scoped single-order worker token ({actorId}) cannot be used as master token; configure the parent bot token (e.g. bot:resolver).'],
  opsDisabled: ['ops', 'Bot account {actorId} is currently disabled on the platform.'],
  opsNotPublished: ['ops', 'Bot account {actorId} has publish_status={status}; only published bots may operate in prod mode.'],
  opsEnvMismatch: ['ops', 'Platform control-state returned env_scope={actual}, expected {expected}.'],
} as const satisfies Record<string, readonly [SetupPlace, string]>

export type SetupCode = keyof typeof SETUP_PROBLEMS
export interface SetupProblem { place: SetupPlace; code: SetupCode; values: Record<string, string>; detail: string }

/**
 * Thrown by deployment and platform account verification checks when configuration or platform connectivity fails.
 * `Setup` records it for the management overview, and the HTTP layer returns `problem` so the panel can localize it.
 */
export class SetupError extends Error {
  readonly place: SetupPlace
  constructor(readonly code: SetupCode, readonly values: Record<string, string> = {}) {
    const [place, text] = SETUP_PROBLEMS[code]
    const sentence = fill(text, values)
    super(values.output ? `${sentence}\n${values.output}` : sentence)
    this.place = place
  }
  get problem(): SetupProblem { return { place: this.place, code: this.code, values: this.values, detail: this.message } }
}
