/**
 * Dynamic T Unified MCP Roaming Tool Projector (CM-016).
 *
 * ZERO hardcoded roam tool definitions, ZERO Zod schema duplicates, ZERO hand-written REST wrappers:
 * projects EVERY tool dynamically discovered from Agent Center T (`hub_catalog` + `hub_describe`
 * under `source === 'roam'` / `rel_roam_*`, scoped to `task_ref = roam_id, revision = 1`) directly
 * into the sandboxed `roam-<roam_id>` DSH session. T automatically injects its RAM-only `roam_token`
 * server-side during `hub_execute`, so neither the Harness nor the LLM ever touches raw roam tokens.
 */
import type { RoamRunner } from '../../ops/roam.ts'

export interface RoamDynamicTool {
  readonly name: string
  readonly description: string
  /** Authoritative sanitized JSON Schema returned by T `hub_describe` (with `roam_id`/`roam_token` stripped). */
  readonly parameters: Record<string, unknown>
  readonly execute: (args: Record<string, unknown>, signal: AbortSignal) => Promise<unknown>
}

/** Projects all T-advertised `rel_roam_*` tools for `roamId` into executable sandbox tools backed by T `hub_execute`. */
export function roamSessionTools(runner: RoamRunner, roamId: string): RoamDynamicTool[] {
  return runner.listDynamicTools(roamId).map(desc => ({
    name: desc.name,
    description: desc.description,
    parameters: desc.inputSchema,
    execute: (args, signal) => runner.executeRoamMcpTool(roamId, desc.name, args, signal),
  }))
}
