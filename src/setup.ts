/** Structured startup and configuration errors with the settings location where the operator can fix them. */
import { fill } from './infra/text.ts'

export type SetupPlace = 'deployment' | 'ops'
export const SETUP_PROBLEMS = {
  environmentFailed: ['deployment', 'Preparing the local state and skills directories failed.'],
  opsUrlUnset: ['ops', 'Agent Center T URL (baseUrl) is not configured.'],
  opsDirectMForbidden: ['ops', 'Direct M work-order URL ({baseUrl}) is forbidden; configure Agent Center T (/personal-assistant/center/v1) instead.'],
  opsTokenUnset: ['ops', 'Agent Center T organization controller token (botToken) is not configured.'],
  opsHttpsRequired: ['ops', 'Production mode (envScope=prod) requires an https:// Agent Center T URL; got {baseUrl}.'],
  opsUnreachable: ['ops', 'Cannot connect to Agent Center T {baseUrl}.'],
  opsAuthFailed: ['ops', 'Controller token was rejected by Agent Center T {baseUrl}.'],
  opsNotBot: ['ops', 'Configured credential belongs to actor_type={actorType}, not an organization controller account.'],
  opsTriageForbidden: ['ops', 'Triage bot ({actorId}) cannot be used as dsh-ops-superagent controller; configure the organization controller token issued by T.'],
  opsScopedWorkerToken: ['ops', 'Scoped single-order worker token ({actorId}) cannot be used as controller token; configure the organization controller token issued by T.'],
  opsDisabled: ['ops', 'Controller account {actorId} is currently disabled on Agent Center T.'],
  opsNotPublished: ['ops', 'Controller account {actorId} has publish_status={status}; only published accounts may operate in prod mode.'],
  opsEnvMismatch: ['ops', 'Agent Center T control-state returned env_scope={actual}, expected {expected}.'],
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
