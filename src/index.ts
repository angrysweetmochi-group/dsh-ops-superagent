/** Main plugin entry: mounts the Runtime for dsh-ops-superagent. */
import type { Context } from '@deepseek-ai/cordis'
import type {} from '@deepseek-ai/dsh-settings'
import { Runtime } from './app/runtime.ts'
import { Config, machineOf, type DeploymentConfig } from './deployment.ts'

export const name = 'dsh-ops-superagent'
export const inject = [
  'agents', 'sessionController', 'sessionPersistence', 'workspaceRegistry',
  'permissionPresets', 'tools', 'systemPrompt', 'skills', 'webServer', 'llm', 'subprocess',
]
export { Config }

export async function apply(ctx: Context, config: DeploymentConfig): Promise<void> {
  const machine = machineOf(config)
  ctx.inject(['settings'], child => { child.effect(() => child.settings.configure({ auto: false }, ctx.fiber)) })
  const restart = (): void => {
    ctx.fiber.restart()
      .then(() => { ctx.get('settings')?.describe() })
      .catch((error: unknown) => { ctx.logger.error('dsh-ops-superagent restart failed: %s', String(error)) })
  }
  const runtime = new Runtime(ctx, machine, restart)
  ctx.effect(() => async () => { await runtime.stop() })
  await runtime.ready
  ctx.logger.info(
    runtime.configured()
      ? 'dsh-ops-superagent ready; open the Superagent sidebar entry to manage work orders and local skills'
      : `dsh-ops-superagent is waiting for setup: ${runtime.setupProblem?.detail ?? ''}`,
  )
}

export type { Deployment, DeploymentConfig } from './deployment.ts'
export * from './core/index.ts'
