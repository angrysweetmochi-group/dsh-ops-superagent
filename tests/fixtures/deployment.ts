/** Default deployment and machine fixtures for tests. */
import type { Volatile } from '@deepseek-ai/cordis'
import type { Deployment, Machine } from '../../src/deployment.ts'

/** Mutable Volatile reference for simulating live configuration updates. */
export const reference = <T>(value: T): Volatile<T> & { set(next: T): void } => {
  let current = value
  return { get: () => current as never, set: next => { current = next } }
}
export const testMachine = (overrides: Partial<Machine> = {}): Machine => ({
  stateDir: '/tmp/dsh-ops-superagent-test',
  skillsDir: '/tmp/dsh-ops-superagent-test/skills',
  cleanupWorkspaceOnClose: reference(true),
  promptMaxChars: reference(100000),
  admissionContextMaxPages: reference(10),
  admissionContextTimeoutMs: reference(15000),
  ...overrides,
})
export const testDeployment = (overrides: Partial<Deployment> = {}): Deployment => ({
  ...testMachine(),
  ops: {
    baseUrl: 'https://110.42.211.132:8080/machine-hub/v2',
    botToken: 'opsbot_test_token_123456',
    envScope: 'prod',
    analysisHost: 'AG-07',
    actorId: 'bot:resolver',
    username: 'resolver-bot',
    displayName: 'DSH SuperAgent',
    hubInstanceId: 'hub-test-01',
    tlsRejectUnauthorized: true,
    botRole: 'resolver',
  },
  ...overrides,
})
