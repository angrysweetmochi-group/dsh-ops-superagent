/** Real Settings, settingsView, overviewView, and SourceRegistry tests for ops token masking & secret preservation. */
import { mkdtempSync, rmSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { Context } from '@deepseek-ai/cordis'
import { maskToken } from '../src/deployment.ts'
import { HealthBoard } from '../src/infra/health.ts'
import { SettingsSchema } from '../src/policy.ts'
import { Settings, SettingsConflict } from '../src/app/settings.ts'
import { Store } from '../src/app/store.ts'
import { overview } from '../src/app/views/overview.ts'
import { settingsView } from '../src/app/views/settings.ts'
import { opsKind } from '../src/sources/ops.ts'
import { SourceRegistry } from '../src/sources/registry.ts'

describe('Task 7: ops settings token masking, secret preservation, and overview behavior', () => {
  const dirs: string[] = []
  const stores: Store[] = []

  afterEach(() => {
    for (const s of stores.splice(0)) s.close()
    for (const d of dirs.splice(0)) rmSync(d, { recursive: true, force: true })
  })

  function setupFixture() {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-ops-settings-'))
    dirs.push(dir)
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    stores.push(store)
    const initialSecret = 'opsbot_live_secret_9876543210'
    store.saveSettings(SettingsSchema.parse({
      sources: {
        ops: {
          enabled: true,
          config: {
            baseUrl: 'https://110.42.211.132:8080/machine-hub/v2',
            botToken: initialSecret,
            envScope: 'prod',
            analysisHost: 'AG-07',
            autoClaimPool: true,
          },
        },
      },
    }))
    const sources = new SourceRegistry(() => store.settings())
    sources.register(opsKind)
    const ac = new AbortController()
    const checkAccounts = vi.fn(async () => {})
    const restart = vi.fn()
    const settings = new Settings({
      store,
      sources,
      engine: { onPolicyChanged: vi.fn(() => []) } as never,
      health: new HealthBoard(),
      context: new Context(),
      lifetime: ac.signal,
      sessions: { notify: vi.fn(), delivery: vi.fn(async () => 'injected' as const) },
      sourceHost: {} as never,
      setup: { configured: () => true, checkAccounts, blockCommands: vi.fn(), restart },
      requestPass: vi.fn(),
    })
    return { dir, store, sources, settings, initialSecret, checkAccounts, restart }
  }

  it('masks botToken in both settingsView and Settings.block("source:ops")', () => {
    const { dir, store, sources, settings, initialSecret } = setupFixture()
    const view = settingsView(store, sources, {}, {}, dir)
    const opsView = view.sources.find(s => s.id === 'ops')!
    const shownViewToken = String(opsView.value.config.botToken)
    expect(shownViewToken).toBe(maskToken(initialSecret))
    expect(shownViewToken).not.toBe(initialSecret)
    expect(JSON.stringify(view)).not.toContain(initialSecret)

    const block = settings.block('source:ops')
    const blockVal = block.value as { enabled: boolean; config: Record<string, unknown> }
    expect(blockVal.config.botToken).toBe(maskToken(initialSecret))
    expect(JSON.stringify(block)).not.toContain(initialSecret)
  })

  it('preserves stored botToken when saving masked or blank token, updates on new plaintext token, and guards revision conflicts', async () => {
    const { store, settings, initialSecret, checkAccounts, restart } = setupFixture()
    const first = settings.block('source:ops')
    const maskedVal = first.value as { enabled: boolean; config: Record<string, unknown> }

    // Saving non-setup field (autoClaimPool) while sending back the masked placeholder must preserve initialSecret and not restart
    const res1 = await settings.save('source:ops', {
      enabled: true,
      config: { ...maskedVal.config, autoClaimPool: false, pollSeconds: 30 },
    }, first.revision, 'panel')
    expect(res1.restarting).toBe(false)
    expect(store.settings().sources.ops!.config).toMatchObject({
      botToken: initialSecret,
      autoClaimPool: false,
      pollSeconds: 30,
    })

    // Saving with blank botToken must also preserve initialSecret rather than wiping it
    const res2 = await settings.save('source:ops', {
      enabled: true,
      config: { ...maskedVal.config, botToken: '', pollSeconds: 45 },
    }, res1.revision, 'panel')
    expect(res2.restarting).toBe(false)
    expect(store.settings().sources.ops!.config).toMatchObject({
      botToken: initialSecret,
      pollSeconds: 45,
    })

    // Saving with stale revision throws SettingsConflict
    await expect(settings.save('source:ops', {
      enabled: true,
      config: { ...maskedVal.config, analysisHost: 'STALE' },
    }, first.revision, 'panel')).rejects.toThrow(SettingsConflict)

    // Saving with a brand-new plaintext token checks accounts, updates stored secret, and triggers restart
    const newSecret = 'opsbot_rotated_token_abcdef01'
    const res3 = await settings.save('source:ops', {
      enabled: true,
      config: { ...maskedVal.config, botToken: newSecret },
    }, res2.revision, 'panel')
    expect(res3.restarting).toBe(true)
    expect(checkAccounts).toHaveBeenCalledTimes(1)
    expect(restart).toHaveBeenCalledTimes(1)
    expect(store.settings().sources.ops!.config.botToken).toBe(newSecret)
  })

  it('suppresses false no-allowed overview warning when ops Source is enabled', () => {
    const { store, sources } = setupFixture()
    const result = overview(
      { store, sources, links: () => ({ url: '', label: { zh: '', en: '' } }) },
      {},
      'v1',
      { running: 0, queued: 0 },
    )
    expect(result.problems.some(p => p.kind === 'no-allowed')).toBe(false)
    expect(result.problems.some(p => p.kind === 'no-source')).toBe(false)
  })
})
