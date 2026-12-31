/**
 * CM-051 Regression Suite:
 * 1. Filters legacy static external PyCCD skills (`pyccd-flow-debugger`, `pyccd_flow_debugger`, and
 *    `<!-- pyccd.dynamic-entry/` header files) in `Sessions.bindSkills` whenever cloud F2 is active (`f2`) or
 *    `f2_unavailable` (covering Router, legacy Worker, unified `pool-worker-*`, and live mode transitions), while
 *    strictly preserving `pyccd-online-knowledge` and unrelated third-party external skills.
 * 2. Injects dynamic, zero-hardcoded-path/port F2 guidance into Router, legacy Worker, and unified `pool-worker-*`
 *    system prompts under `f2` / `f2_unavailable`, omits it under `unconfigured` / `disabled` / `kb_summary`.
 * 3. Hardens `f2-local.ts` `nativePyccdCli`: missing, empty (0-byte), directory, relative, UNC, or post-startup
 *    deleted CLI paths NEVER inject stale `F2_PYCCD_CLI` and NEVER block F2 dynamic target discovery (auto-recycles
 *    a running F2 child process if the previously bound CLI disappears on disk).
 * 4. Verifies prompt & documentation contracts (no hardcoded `D:\pyccd` / `18766`, dynamic `f2_discover(op="catalog")`
 *    + `skill.read`, non-F2 `%LOCALAPPDATA%\pyccd\tool-hosts\v1` guidance, and mandatory immediate public reply on
 *    mid-turn `steer` / appended `@`).
 */
import { mkdirSync, mkdtempSync, readFileSync, rmSync, unlinkSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import type { Agent } from '@deepseek-ai/dsh-agent'
import { createScope } from '@deepseek-ai/dsh-scope'
import { SessionId, type Session } from '@deepseek-ai/dsh-session'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import * as ToolRegistryNative from '@deepseek-ai/dsh-tool-registry-native'
import ToolRuntime from '@deepseek-ai/dsh-tools'
import { afterEach, describe, expect, it } from 'vitest'
import { Prompts } from '../src/app/prompts.ts'
import {
  Sessions,
  buildDynamicF2Guidance,
  isLegacyLocalPyccdExternalSkill,
} from '../src/app/sessions.ts'
import { Store } from '../src/app/store.ts'
import { mainTools } from '../src/app/tools/main.ts'
import { Engine, type Policy, type SourceScope, type Trigger } from '../src/core/index.ts'
import { ticketExecution, workerSessionId } from '../src/executor/dsh.ts'
import { HealthBoard } from '../src/infra/health.ts'
import {
  F2_LOCAL_CONFIG_SCHEMA,
  LocalF2Router,
  buildF2LocalChildEnv,
  isValidNativePyccdCli,
  resolveTrustedF2LocalEntry,
  type F2LocalMode,
} from '../src/ops/f2-local.ts'
import { poolWorkerSessionId } from '../src/ops/worker-pool.ts'

const cleanups: Array<() => Promise<void>> = []

afterEach(async () => {
  while (cleanups.length) {
    await cleanups.pop()!().catch(() => {})
  }
})

function mkTmp(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix))
  cleanups.push(async () => { rmSync(dir, { recursive: true, force: true }) })
  return dir
}

function makeFakeSession(id: SessionId): Session {
  return {
    id,
    header: { version: 2, id, createdAt: Date.now(), isSeeded: false },
    seq: 0,
    snapshotEvents: () => [],
    requestHeader: () => undefined,
  } as unknown as Session
}

function makeTrigger(woId: string): Trigger {
  return {
    id: `trig-${woId}`,
    source: 'ops',
    threads: [{ source: 'ops', id: woId }],
    actor: { source: 'ops', id: 'ops-platform' },
    human: true,
    addressed: 'direct',
    at: new Date().toISOString(),
    text: `Work order ${woId}`,
    channel: { source: 'ops', thread: `ops:${woId}`, address: { workOrderId: woId } },
    meta: { workOrderId: woId },
  }
}

function writeSyntheticF2EchoScript(dir: string): string {
  const scriptPath = join(dir, 'synthetic-f2-env-echo.mjs')
  const code = `
import { createInterface } from 'node:readline'

const TOOLS = [
  { name: 'f2_discover', description: 'discover', inputSchema: { type: 'object' } },
  { name: 'f2_call', description: 'call', inputSchema: { type: 'object' } },
]

function writeMsg(obj) {
  process.stdout.write(JSON.stringify(obj) + '\\n')
}

const rl = createInterface({ input: process.stdin, crlfDelay: Infinity })
rl.on('line', line => {
  if (!line.trim()) return
  const msg = JSON.parse(line)
  if (!('id' in msg)) return
  if (msg.method === 'initialize') {
    writeMsg({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: '2025-11-25', capabilities: { tools: { listChanged: false } }, serverInfo: { name: 'f2-echo', version: '1.0.0' } } })
    return
  }
  if (msg.method === 'tools/list') {
    writeMsg({ jsonrpc: '2.0', id: msg.id, result: { tools: TOOLS } })
    return
  }
  if (msg.method === 'tools/call') {
    const name = msg.params?.name
    if (name === 'f2_discover') {
      writeMsg({
        jsonrpc: '2.0',
        id: msg.id,
        result: {
          isError: false,
          content: [{
            type: 'text',
            text: JSON.stringify({
              ok: true,
              data: {
                sources: [{ target: 'pyccd-live', app_id: 'pyccd', instance_id: 'inst-stage-0361', status: 'ready' }],
                pid: process.pid,
                hasNativeCliEnv: Object.prototype.hasOwnProperty.call(process.env, 'F2_PYCCD_CLI'),
                nativeCliEnv: process.env.F2_PYCCD_CLI || '',
              },
            }),
          }],
        },
      })
      return
    }
    writeMsg({
      jsonrpc: '2.0',
      id: msg.id,
      result: {
        isError: false,
        content: [{
          type: 'text',
          text: JSON.stringify({
            ok: true,
            data: {
              pid: process.pid,
              hasNativeCliEnv: Object.prototype.hasOwnProperty.call(process.env, 'F2_PYCCD_CLI'),
              nativeCliEnv: process.env.F2_PYCCD_CLI || '',
            },
          }),
        }],
      },
    })
  }
})
`
  writeFileSync(scriptPath, code, 'utf8')
  return scriptPath
}

describe('CM-051: legacy static PyCCD skill filter, dynamic F2 guidance & nativePyccdCli resilience', () => {
  it('classifies legacy static PyCCD external skills accurately while preserving pyccd-online-knowledge and unrelated skills', () => {
    expect(isLegacyLocalPyccdExternalSkill({
      name: 'pyccd-flow-debugger',
      path: 'D:\\dsh-ops-state\\skills\\pyccd-flow-debugger\\SKILL.md',
      content: 'Use D:\\pyccd\\flow_mcp\\cli\\pyccd.exe',
    })).toBe(true)

    expect(isLegacyLocalPyccdExternalSkill({
      name: 'pyccd_flow_debugger',
      path: 'D:\\dsh-ops-state\\skills\\pyccd_flow_debugger\\SKILL.md',
      content: 'legacy debugger',
    })).toBe(true)

    // Renamed frontmatter inside pyccd-flow-debugger directory
    expect(isLegacyLocalPyccdExternalSkill({
      name: 'custom-name',
      path: 'D:\\dsh-ops-state\\skills\\pyccd-flow-debugger\\SKILL.md',
      content: 'plain body',
    })).toBe(true)

    // Arbitrary name/folder with <!-- pyccd.dynamic-entry/ header
    expect(isLegacyLocalPyccdExternalSkill({
      name: 'local-vision-entry',
      path: 'D:\\dsh-ops-state\\skills\\local-vision-entry\\SKILL.md',
      content: '<!-- pyccd.dynamic-entry/1 host=127.0.0.1:18766 -->\n# PyCCD',
    })).toBe(true)

    // Independent online KB skill MUST NOT be filtered
    expect(isLegacyLocalPyccdExternalSkill({
      name: 'pyccd-online-knowledge',
      path: 'D:\\dsh-ops-state\\skills\\pyccd-online-knowledge\\SKILL.md',
      content: 'Remote read-only PyCCD knowledge base MCP',
    })).toBe(false)

    // Unrelated external skill MUST NOT be filtered
    expect(isLegacyLocalPyccdExternalSkill({
      name: 'sam3-yolo-helper',
      path: 'D:\\dsh-ops-state\\skills\\sam3-yolo-helper\\SKILL.md',
      content: 'SAM3 YOLO helper skill',
    })).toBe(false)
  })

  it('filters legacy external PyCCD skills in bindSkills (f2 & f2_unavailable), injects dynamic F2 guidance on Router/Worker/pool-worker, and annotates ops_list_external_skills', async () => {
    const dir = mkTmp('dsh-cm051-sessions-')
    const skillsDir = join(dir, 'skills')
    mkdirSync(join(skillsDir, 'pyccd-flow-debugger'), { recursive: true })
    mkdirSync(join(skillsDir, 'pyccd_flow_debugger'), { recursive: true })
    mkdirSync(join(skillsDir, 'custom-pyccd-dynamic'), { recursive: true })
    mkdirSync(join(skillsDir, 'pyccd-online-knowledge'), { recursive: true })
    mkdirSync(join(skillsDir, 'sam3-yolo-helper'), { recursive: true })

    writeFileSync(
      join(skillsDir, 'pyccd-flow-debugger', 'SKILL.md'),
      '---\nname: pyccd-flow-debugger\ndescription: 旧静态本地 PyCCD\n---\n写死 D:\\pyccd\\flow_mcp\\cli\\pyccd.exe 与 127.0.0.1:18766/mcp\n',
      'utf8',
    )
    writeFileSync(
      join(skillsDir, 'pyccd_flow_debugger', 'SKILL.md'),
      '---\nname: pyccd_flow_debugger\ndescription: 下划线旧技能\n---\n旧本地调试技能\n',
      'utf8',
    )
    writeFileSync(
      join(skillsDir, 'custom-pyccd-dynamic', 'SKILL.md'),
      '---\nname: custom-pyccd-dynamic\ndescription: 带动态入口头旧技能\n---\n<!-- pyccd.dynamic-entry/1 -->\n旧动态入口指引\n',
      'utf8',
    )
    writeFileSync(
      join(skillsDir, 'pyccd-online-knowledge', 'SKILL.md'),
      '---\nname: pyccd-online-knowledge\ndescription: 远端只读在线知识库\n---\n在线知识库检索指南\n',
      'utf8',
    )
    writeFileSync(
      join(skillsDir, 'sam3-yolo-helper', 'SKILL.md'),
      '---\nname: sam3-yolo-helper\ndescription: 第三方训练助手\n---\nSAM3 训练辅助技能\n',
      'utf8',
    )

    const store = new Store(join(dir, 'orchestrator.sqlite'))
    cleanups.push(async () => { store.close() })
    const prompts = new Prompts(store, () => 100_000, () => undefined)
    const board = new HealthBoard()

    const ctx = new Context()
    cleanups.push(async () => { await ctx.fiber.dispose() })
    ctx.reflect.provide('sessionProjections', { register: async () => ({ read: () => new Map(), dispose: () => {} }) })
    await ctx.plugin(SystemPrompt).await()
    await ctx.plugin(ToolRuntime).await()
    await ctx.plugin(ToolRegistryNative).await()

    // Lightweight skills registry service recording active runtime skills per agent scope
    const registeredSkillsByAgent = new Map<string, Map<string, { name: string; content: string }>>()
    let activeSkillOwner = ''
    ctx.reflect.provide('skills', {
      register: (skill: { name: string; content: string }) => {
        const owner = activeSkillOwner
        let bucket = registeredSkillsByAgent.get(owner)
        if (!bucket) {
          bucket = new Map()
          registeredSkillsByAgent.set(owner, bucket)
        }
        bucket.set(skill.name, skill)
        return () => { bucket!.delete(skill.name) }
      },
    })
    const infoLogs: string[] = []
    ctx.logger.info = ((...args: unknown[]) => {
      infoLogs.push(args.map(String).join(' '))
    }) as typeof ctx.logger.info

    const fakeAgents = new Map<string, Agent>()
    ctx.reflect.provide('agents', { get: (id: string) => fakeAgents.get(id), list: () => [...fakeAgents.values()] })
    ctx.reflect.provide('sessionController', {
      resolveAgent: async (sid: string) => {
        const found = fakeAgents.get(sid)
        return found ? { agent: found } : { error: { code: 'session/not-found' } }
      },
      rename: async () => {},
    })

    const policy: Policy = {
      version: 'v1',
      paused: false,
      evalTimeoutMs: 60_000,
      gate: () => ({ admissible: false, reason: 'direct_only' }),
      revalidate: () => false,
      admitsInferred: () => false,
    }
    const scope: SourceScope = { scope: () => ({ listened: true, observed: true }) }
    const engine = new Engine({
      repo: store,
      scope,
      policy: () => policy,
      assessor: { request: () => {}, release: () => {} },
      executor: { start: () => {}, deliver: () => {}, stop: () => {} },
      prepareTicket: (t, outcome) => ({ ...t, execution: ticketExecution(t, outcome, store.settings(), dir) }),
      outbox: { send: () => ({ id: 'o1', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
    })

    const w1Ticket = engine.dispatchDirect(makeTrigger('WO-CM051-001'), {
      title: 'WO-CM051-001',
      scope: 'WO-CM051-001',
      worktreeName: 'wo-cm051-w1',
      exactDirectory: true,
      standby: true,
    })
    const freshTicket = store.tickets.get(w1Ticket.id)!
    if (freshTicket.execution?.directory) mkdirSync(freshTicket.execution.directory, { recursive: true })

    let currentMode: F2LocalMode = 'f2'
    let denyF2ForTicket = false

    const sessions = new Sessions({
      context: ctx,
      store,
      prompts,
      effects: { enqueue: () => {}, handle: () => {}, idle: async () => {}, pending: () => false },
      health: board.claim('models'),
      masterId: 'orch-master',
      lifetime: new AbortController().signal,
      skillsDir,
      closing: () => false,
      environment: () => [],
      suppressLegacyLocalPyccdMcp: () => currentMode === 'f2' || currentMode === 'f2_unavailable',
      f2LocalMode: () => currentMode,
      canUseLocalF2: () => denyF2ForTicket ? 'kb_summary_f2_blocked' : undefined,
      tools: () => [],
    })
    cleanups.push(async () => { sessions.dispose() })
    sessions.install()

    const spawnAgent = async (id: string): Promise<Agent> => {
      const sessionId = SessionId(id)
      registeredSkillsByAgent.set(id, new Map())
      const agent = {
        id: sessionId,
        status: 'idle',
        session: makeFakeSession(sessionId),
        whenIdle: async () => {},
        cancel: () => {},
      } as unknown as Agent
      const agentScope = createScope(ctx, agent)
      let scopedCtx = agentScope.ctx
      await agentScope.ctx.inject(['tools', 'systemPrompt', 'skills'], injected => { scopedCtx = injected }).await()
      Object.defineProperty(agent, 'ctx', { value: scopedCtx, enumerable: true })
      fakeAgents.set(id, agent)
      activeSkillOwner = id
      await ctx.parallel('agent/created', { agent, source: 'startup' })
      return agent
    }

    const renderPrompt = async (agent: Agent): Promise<string> => {
      activeSkillOwner = String(agent.id)
      const assembled = await agent.ctx.systemPrompt.assemble({ scope: agent, signal: new AbortController().signal })
      return assembled.sections.map(s => s.text).join('\n\n')
    }

    // 1. Legacy Worker under `f2` mode: 3 legacy PyCCD skills filtered, online KB & sam3 preserved, dynamic F2 guidance injected
    const w1Id = workerSessionId(freshTicket.id)
    const w1Agent = await spawnAgent(w1Id)
    const w1Skills = [...registeredSkillsByAgent.get(w1Id)!.keys()].sort()
    expect(w1Skills).toContain('dsh-ops-superagent-ops')
    expect(w1Skills).toContain('pyccd-online-knowledge')
    expect(w1Skills).toContain('sam3-yolo-helper')
    expect(w1Skills).not.toContain('pyccd-flow-debugger')
    expect(w1Skills).not.toContain('pyccd_flow_debugger')
    expect(w1Skills).not.toContain('custom-pyccd-dynamic')
    expect(infoLogs.some(line => line.includes('filtered') && line.includes('pyccd-flow-debugger'))).toBe(true)

    const w1PromptF2 = await renderPrompt(w1Agent)
    expect(w1PromptF2).toContain('云端本机 F2 统一入口动态引导')
    expect(w1PromptF2).toContain('f2_discover(op="catalog")')
    expect(w1PromptF2).toContain('skill.read')
    // Dynamic guidance block itself must contain zero hardcoded paths or ports
    const guidanceF2 = buildDynamicF2Guidance('f2')!
    expect(guidanceF2).not.toMatch(/D:\\pyccd/i)
    expect(guidanceF2).not.toContain('18766')

    // 2. Unified `pool-worker-*` work-order scene ALSO filters legacy skills & injects dynamic F2 guidance
    const poolSid = poolWorkerSessionId('pw-cm051-1')
    const poolAgent = await spawnAgent(poolSid)
    activeSkillOwner = poolSid
    await sessions.activatePoolWorkOrderScene('pw-cm051-1', freshTicket, {
      woId: 'WO-CM051-001',
      title: 'WO-CM051-001',
      cwd: freshTicket.execution?.directory,
    })
    const poolSkills = [...registeredSkillsByAgent.get(poolSid)!.keys()].sort()
    expect(poolSkills).toContain('pyccd-online-knowledge')
    expect(poolSkills).toContain('sam3-yolo-helper')
    expect(poolSkills).not.toContain('pyccd-flow-debugger')
    expect(poolSkills).not.toContain('pyccd_flow_debugger')
    expect(poolSkills).not.toContain('custom-pyccd-dynamic')
    const poolPrompt = await renderPrompt(poolAgent)
    expect(poolPrompt).toContain('云端本机 F2 统一入口动态引导')

    // 2b. Router (`orch-master`) also filters legacy static PyCCD skills & gets dynamic F2 guidance
    const routerAgent = await spawnAgent('orch-master')
    const routerSkills = [...registeredSkillsByAgent.get('orch-master')!.keys()]
    expect(routerSkills).toContain('pyccd-online-knowledge')
    expect(routerSkills).not.toContain('pyccd-flow-debugger')
    expect(routerSkills).not.toContain('custom-pyccd-dynamic')
    const routerPrompt = await renderPrompt(routerAgent)
    expect(routerPrompt).toContain('云端本机 F2 统一入口动态引导')

    // 3. `kb_summary` (canUseLocalF2 denied) omits active `f2` tool-call guidance
    denyF2ForTicket = true
    const kbPrompt = await renderPrompt(w1Agent)
    expect(kbPrompt).not.toContain('云端本机 F2 统一入口动态引导')
    denyF2ForTicket = false

    // 4. `f2_unavailable` mode STILL filters all 3 legacy PyCCD skills and injects fail-closed guidance
    currentMode = 'f2_unavailable'
    const unavailPrompt = await renderPrompt(w1Agent)
    expect(unavailPrompt).toContain('云端本机 F2 统一入口状态提示')
    expect(unavailPrompt).toContain('f2_unavailable')
    expect(registeredSkillsByAgent.get(w1Id)!.has('pyccd-flow-debugger')).toBe(false)
    expect(registeredSkillsByAgent.get(w1Id)!.has('custom-pyccd-dynamic')).toBe(false)
    expect(registeredSkillsByAgent.get(w1Id)!.has('pyccd-online-knowledge')).toBe(true)

    // 5. `unconfigured` mode restores external skills on hot-rebind and omits dynamic F2 guidance
    currentMode = 'unconfigured'
    const uncfgPrompt = await renderPrompt(w1Agent)
    expect(uncfgPrompt).not.toContain('云端本机 F2 统一入口')
    expect(registeredSkillsByAgent.get(w1Id)!.has('pyccd-flow-debugger')).toBe(true)
    expect(registeredSkillsByAgent.get(w1Id)!.has('pyccd_flow_debugger')).toBe(true)
    expect(registeredSkillsByAgent.get(w1Id)!.has('custom-pyccd-dynamic')).toBe(true)

    // 6. `ops_list_external_skills` reports suppressed_by_f2 flags accurately
    const routerTools = mainTools({
      context: ctx,
      engine: engine as never,
      store,
      prompts: prompts as never,
      sessions: {} as never,
      settings: {} as never,
      assessor: {} as never,
      resources: {} as never,
      skillsDir,
      f2Local: {
        entry: () => ({ active: true, mode: 'f2' }),
        isSuppressingLegacyPyccdMcp: () => true,
      } as never,
      requestPass: () => {},
      sendReplies: async () => {},
      quietly: fn => fn(),
    }, routerAgent)
    const listExtTool = routerTools.find(t => t.name === 'ops_list_external_skills')!
    const listOut = await listExtTool.execute({}, new AbortController().signal) as {
      count: number
      suppressed_by_f2_count: number
      skills: Array<{ name: string; suppressed_by_f2: boolean }>
    }
    expect(listOut.count).toBe(5)
    expect(listOut.suppressed_by_f2_count).toBe(3)
    expect(listOut.skills.filter(s => s.suppressed_by_f2).map(s => s.name).sort()).toEqual([
      'custom-pyccd-dynamic',
      'pyccd-flow-debugger',
      'pyccd_flow_debugger',
    ])
    expect(listOut.skills.filter(s => !s.suppressed_by_f2).map(s => s.name).sort()).toEqual([
      'pyccd-online-knowledge',
      'sam3-yolo-helper',
    ])
  })

  it('silently degrades missing/empty/invalid nativePyccdCli without injecting F2_PYCCD_CLI and auto-recycles F2 child if CLI disappears at runtime', async () => {
    const dir = mkTmp('dsh-cm051-f2cli-')
    const stateDir = join(dir, 'state')
    const binDir = join(dir, 'bin')
    mkdirSync(stateDir, { recursive: true })
    mkdirSync(binDir, { recursive: true })

    const fakeF2 = join(binDir, 'f2.exe')
    const emptyCli = join(binDir, 'empty.exe')
    const dirNamedExe = join(binDir, 'dir.exe')
    const nonExeCli = join(binDir, 'pyccd.cmd')
    const realCli = join(binDir, 'pyccd.exe')
    writeFileSync(fakeF2, 'f2-bin', 'utf8')
    writeFileSync(emptyCli, '', 'utf8')
    mkdirSync(dirNamedExe, { recursive: true })
    writeFileSync(nonExeCli, '@echo off', 'utf8')
    writeFileSync(realCli, 'real-cli-binary', 'utf8')

    // Validation matrix
    expect(isValidNativePyccdCli(join(binDir, 'missing.exe'), 'win32')).toBe(false)
    expect(isValidNativePyccdCli(emptyCli, 'win32')).toBe(false)
    expect(isValidNativePyccdCli(dirNamedExe, 'win32')).toBe(false)
    expect(isValidNativePyccdCli(nonExeCli, 'win32')).toBe(false)
    expect(isValidNativePyccdCli('bin\\pyccd.exe', 'win32')).toBe(false)
    expect(isValidNativePyccdCli('\\\\evil\\share\\pyccd.exe', 'win32')).toBe(false)
    expect(isValidNativePyccdCli(realCli, 'win32')).toBe(true)

    // Config with missing nativePyccdCli stays active (`mode: 'f2'`), clears nativePyccdCli, and records ignoredNativePyccdCli
    const missingPath = join(binDir, 'moved-away', 'pyccd.exe')
    writeFileSync(join(stateDir, 'f2-router.json'), JSON.stringify({
      schema: F2_LOCAL_CONFIG_SCHEMA,
      enabled: true,
      command: fakeF2,
      cwd: binDir,
      nativeBindings: { pyccdCli: missingPath },
    }), 'utf8')
    const resolvedMissing = resolveTrustedF2LocalEntry({ stateDir, packageRootDir: dir, env: {}, platform: 'win32' })
    expect(resolvedMissing.active).toBe(true)
    expect(resolvedMissing.mode).toBe('f2')
    expect(resolvedMissing.nativePyccdCli).toBe('')
    expect(resolvedMissing.ignoredNativePyccdCli).toBe(missingPath)

    // Child env NEVER inherits stale F2_PYCCD_CLI from parent env and NEVER injects invalid nativePyccdCli
    const childEnvMissing = buildF2LocalChildEnv(
      { nativePyccdCli: missingPath, onlineKnowledgeViaF2: false, providersRoot: '' },
      { SYSTEMROOT: 'C:\\Windows', F2_PYCCD_CLI: 'D:\\pyccd\\flow_mcp\\cli\\pyccd.exe' },
      'win32',
    )
    expect(childEnvMissing.F2_PYCCD_CLI).toBeUndefined()

    const childEnvEmpty = buildF2LocalChildEnv(
      { nativePyccdCli: emptyCli, onlineKnowledgeViaF2: false, providersRoot: '' },
      { SYSTEMROOT: 'C:\\Windows', F2_PYCCD_CLI: 'D:\\pyccd\\flow_mcp\\cli\\pyccd.exe' },
      'win32',
    )
    expect(childEnvEmpty.F2_PYCCD_CLI).toBeUndefined()

    // Live LocalF2Router test: starts with realCli -> delete realCli on disk -> status & next call drop F2_PYCCD_CLI automatically!
    const scriptPath = writeSyntheticF2EchoScript(dir)
    const warnings: string[] = []
    const router = new LocalF2Router({
      resolveEntry: () => resolveTrustedF2LocalEntry({
        env: {
          DSH_OPS_F2_COMMAND: process.execPath,
          DSH_OPS_F2_ARGS_JSON: JSON.stringify([scriptPath]),
          DSH_OPS_F2_MCP_ARGS_JSON: JSON.stringify([]),
          DSH_OPS_F2_CWD: dir,
          DSH_OPS_F2_NATIVE_CLI: realCli,
        },
      }),
      env: () => ({
        SYSTEMROOT: process.env.SYSTEMROOT ?? '',
        TEMP: process.env.TEMP ?? '',
        F2_PYCCD_CLI: 'D:\\pyccd\\flow_mcp\\cli\\pyccd.exe',
      }),
      logger: { warn: (...args: unknown[]) => { warnings.push(args.map(String).join(' ')) } },
    })
    cleanups.push(async () => { await router.dispose() })

    const first = await router.discover({ op: 'catalog' })
    expect(first.ok).toBe(true)
    const firstData = first.envelope.data as { pid: number; hasNativeCliEnv: boolean; nativeCliEnv: string }
    expect(firstData.hasNativeCliEnv).toBe(true)
    expect(firstData.nativeCliEnv).toBe(realCli)
    expect(router.status().nativePyccdCli).toBe(realCli)

    // Now simulate PyCCD folder moved/removed on host!
    unlinkSync(realCli)
    expect(router.status().nativePyccdCli).toBe('')

    // Next discover automatically recycles the stale child and runs WITHOUT F2_PYCCD_CLI while keeping business targets intact!
    const second = await router.discover({ op: 'catalog' })
    expect(second.ok).toBe(true)
    const secondData = second.envelope.data as {
      pid: number
      hasNativeCliEnv: boolean
      nativeCliEnv: string
      sources: Array<{ target: string }>
    }
    expect(secondData.pid).not.toBe(firstData.pid)
    expect(secondData.hasNativeCliEnv).toBe(false)
    expect(secondData.nativeCliEnv).toBe('')
    expect(secondData.sources.map(s => s.target)).toEqual(['pyccd-live'])
    expect(warnings.some(w => w.includes('ignored unavailable/invalid nativePyccdCli'))).toBe(true)
  })

  it('enforces non-hardcoded F2 dynamic discovery, non-F2 tool-hosts fallback, and mid-turn steer immediate reply in prompts & docs', () => {
    const repoRoot = resolve(process.cwd())
    const sharedMd = readFileSync(join(repoRoot, 'prompts', 'shared.md'), 'utf8')
    const workMd = readFileSync(join(repoRoot, 'prompts', 'work.md'), 'utf8')
    const workerMd = readFileSync(join(repoRoot, 'prompts', 'worker.md'), 'utf8')
    const skillMd = readFileSync(join(repoRoot, 'skills', 'dsh-ops-workorder', 'SKILL.md'), 'utf8')
    const externalDoc = readFileSync(join(repoRoot, 'docs', '003-external-skills.md'), 'utf8')

    for (const doc of [sharedMd, workMd, skillMd, externalDoc]) {
      expect(doc).toContain('f2_discover(op="catalog")')
      expect(doc).toContain('skill.read')
      expect(doc).toContain('suite_mismatch')
      expect(doc).toContain('%LOCALAPPDATA%\\pyccd\\tool-hosts\\v1')
      expect(doc).toContain('18766')
    }
    expect(workerMd).toContain('f2_discover(op="catalog")')
    expect(workerMd).toContain('skill.read')
    expect(workerMd).toContain('公屏')
    expect(sharedMd).toContain('公屏')
    expect(workMd).toContain('公屏')
  })
})
