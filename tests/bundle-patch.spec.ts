/** The bundle's patch, read with the entry-list dialect DSH reads bundle patches with, and the agent presets it defines. */
import { readFileSync } from 'node:fs'
import { createRequire } from 'node:module'
import { join } from 'node:path'
import { expect, it } from 'vitest'
import { ROUTER_PRESET, WORKER_PRESET } from '../src/presets.ts'

interface Row { id?: string; name: string; disabled?: unknown; config?: Record<string, unknown> & { plugins?: Row[] } | Row[] }
/** The patch as DSH reads it: Cordis's include plugin parses `!!js` scalars, and applies the inserts to an entry list. */
async function patched(): Promise<Row[]> {
  const cordis = createRequire(createRequire(import.meta.url).resolve('@deepseek-ai/cordis/package.json'))
  const include = cordis.resolve('@deepseek-ai/cordis-plugin-include')
  const { entryListSchema, applyEntryPatches } = await import(include) as {
    entryListSchema: unknown; applyEntryPatches(data: Row[], patches: unknown[], warn: (message: string) => void): Row[] }
  const yaml = await import(createRequire(include).resolve('js-yaml')) as { load(text: string, options: { schema: unknown }): unknown }
  const patches = yaml.load(readFileSync(join(import.meta.dirname, '..', 'cordis.patch.yml'), 'utf8'), { schema: entryListSchema }) as unknown[]
  const warnings: string[] = []
  const rows = applyEntryPatches([], patches, message => { warnings.push(message) })
  expect(warnings).toEqual([])
  return rows
}
const flat = (rows: readonly Row[]): Row[] => rows.flatMap(row => [row, ...Array.isArray(row.config) ? flat(row.config) : []])
const presetOf = (rows: readonly Row[], id: string) => rows.map(row => row.config as { id?: string; order?: number; plugins: Row[] })
  .find(config => config?.id === id)!

it('defines ops-only bundle entries, native Windows CUA rows, and the worker preset with Windows pwsh + Linux bash 5s auto-backgrounding', async () => {
  const rows = await patched()
  expect(rows.map(row => row.id)).toEqual([
    'dsh-ops-superagent',
    'dsh-ops-superagent-ops',
    'dsh-ops-superagent-computer-use',
    'dsh-ops-superagent-cua-windows',
    'dsh-ops-superagent-cua-animations',
    'dsh-ops-superagent-browser-use',
    'dsh-ops-superagent-browser-playwright',
    'dsh-ops-superagent-worker-preset',
    'dsh-ops-superagent-router-preset',
  ])
  expect(rows.find(row => row.id === 'dsh-ops-superagent-ops')?.name).toBe('dsh-ops-superagent/ops-watch')
  const computerUseRow = rows.find(row => row.id === 'dsh-ops-superagent-computer-use')
  const cuaWindowsRow = rows.find(row => row.id === 'dsh-ops-superagent-cua-windows')
  const cuaAnimRow = rows.find(row => row.id === 'dsh-ops-superagent-cua-animations')
  const browserUseRow = rows.find(row => row.id === 'dsh-ops-superagent-browser-use')
  const browserPlaywrightRow = rows.find(row => row.id === 'dsh-ops-superagent-browser-playwright')
  expect(computerUseRow?.name).toBe('@deepseek-ai/dsh-computer-use')
  expect(cuaWindowsRow?.name).toBe('@deepseek-ai/dsh-cua-windows')
  expect(cuaAnimRow?.name).toBe('@deepseek-ai/dsh-cua-animations')
  expect(cuaAnimRow?.config).toEqual({ timeoutMs: 10000 })
  expect(browserUseRow?.name).toBe('@deepseek-ai/dsh-browser-use')
  expect(browserPlaywrightRow?.name).toBe('dsh-ops-superagent/browser-use')
  expect(browserPlaywrightRow?.config).toMatchObject({
    mode: 'launch',
    headless: true,
    toolCallTimeoutMs: 60000,
  })
  expect(cuaWindowsRow?.config).toMatchObject({
    agentPreset: 'ptc',
    blockSystemInput: false,
    requireSystemInputApproval: false,
    offerSkill: false,
    screenshotTarget: { longEdge: 2048, maxBytes: 2097152 },
  })
  expect(WORKER_PRESET).toBe('dsh-ops-superagent-worker')
  const preset = presetOf(rows, WORKER_PRESET)
  expect(preset).toBeDefined()
  const plugins = flat(preset.plugins)
  const named = (name: string) => plugins.filter(row => row.name === name).map(row => row.config)
  expect(named('@deepseek-ai/dsh-bash-sandbox')).toEqual([{ timeoutMs: 5000, maxTimeoutMs: 5000 }])
  expect(named('@deepseek-ai/dsh-pwsh-sandbox')).toEqual([{ timeoutMs: 5000, maxTimeoutMs: 5000 }])
  expect(named('@deepseek-ai/dsh-tool-jobs')).toEqual([{ waitTimeoutMs: 5000, maxWaitTimeoutMs: 5000 }])
  expect(named('@deepseek-ai/dsh-tool-subagent')).toEqual([expect.objectContaining({ provider: 'spawn', agentPreset: 'standard' })])
  for (const name of [
    '@deepseek-ai/dsh-tool-fs', '@deepseek-ai/dsh-tool-fs-search',
    '@deepseek-ai/dsh-tool-bash', '@deepseek-ai/dsh-tool-pwsh',
    '@deepseek-ai/dsh-skill-filesystem', '@deepseek-ai/dsh-tool-skill',
    '@deepseek-ai/dsh-tool-todo', '@deepseek-ai/dsh-tool-subagent', '@deepseek-ai/dsh-tool-subagent-control',
    '@deepseek-ai/dsh-compaction-basic', '@deepseek-ai/dsh-compaction-tool-result-pruner', '@deepseek-ai/dsh-agent-instructions',
  ]) expect(named(name).length, name).toBeGreaterThan(0)
  const names = plugins.map(row => row.name)
  for (const name of [
    '@deepseek-ai/dsh-tool-ask-user', '@deepseek-ai/dsh-tool-present', '@deepseek-ai/dsh-plan-mode',
    '@deepseek-ai/dsh-plugin-manager/tools', '@deepseek-ai/dsh-plugin-market/tools',
    '@deepseek-ai/dsh-tool-schedule', '@deepseek-ai/dsh-tool-goal', '@deepseek-ai/dsh-command-goal',
    '@deepseek-ai/dsh-tool-workflow', '@deepseek-ai/dsh-workflow-ptc',
  ]) expect(names, name).not.toContain(name)
})

it('defines the router preset supporting Windows local chat, writable fs, subagents, and external skill installation', async () => {
  const rows = await patched()
  expect(ROUTER_PRESET).toBe('dsh-ops-superagent-router')
  const router = presetOf(rows, ROUTER_PRESET), worker = presetOf(rows, WORKER_PRESET)
  expect(router).toBeDefined()
  expect(router.order).toBe(91)
  const plugins = flat(router.plugins)
  const named = (preset: Row[], name: string) => preset.filter(row => row.name === name).map(row => row.config)
  for (const name of ['@deepseek-ai/dsh-bash-sandbox', '@deepseek-ai/dsh-pwsh-sandbox', '@deepseek-ai/dsh-tool-jobs']) {
    expect(named(plugins, name), name).toEqual(named(flat(worker.plugins), name))
  }
  for (const name of [
    '@deepseek-ai/dsh-tool-skill', '@deepseek-ai/dsh-skill-filesystem',
    '@deepseek-ai/dsh-tool-bash', '@deepseek-ai/dsh-tool-pwsh',
    '@deepseek-ai/dsh-tool-fs', '@deepseek-ai/dsh-tool-fs-search',
    '@deepseek-ai/dsh-tool-subagent', '@deepseek-ai/dsh-tool-subagent-control',
    '@deepseek-ai/dsh-tool-jobs', '@deepseek-ai/dsh-agent-instructions', '@deepseek-ai/dsh-time-context',
    '@deepseek-ai/dsh-compaction-basic', '@deepseek-ai/dsh-compaction-tool-result-pruner',
  ]) expect(named(plugins, name).length, name).toBeGreaterThan(0)
  // Router fs must be writable so operator can ask it to install external skills locally
  const fsConfig = named(plugins, '@deepseek-ai/dsh-tool-fs')[0] as { write?: boolean; edit?: boolean } | undefined
  expect(fsConfig?.write).not.toBe(false)
  expect(fsConfig?.edit).not.toBe(false)
})
