/**
 * DSH 0.3.x host helpers for reading the live LLM model catalog and cold persisted Session events
 * without depending on removed `sessionController.modelCatalog()` / `sessionController.inspect()` methods.
 */
import type { Context } from '@deepseek-ai/cordis'
import type { SessionEvent, SessionId } from '@deepseek-ai/dsh-session'
import type { ModelSelection } from '@deepseek-ai/dsh-agent'

export interface ModelCatalogEffort {
  readonly id: string
  readonly name: string
  readonly description?: string
}

export interface ModelCatalogModel {
  readonly id: string
  readonly name: string
  readonly description?: string
  readonly reasoning?: {
    readonly efforts: readonly ModelCatalogEffort[]
    readonly defaultEffort?: string
  }
}

export interface ModelCatalogGroup {
  readonly id: string
  readonly name: string
  readonly models: readonly ModelCatalogModel[]
}

export interface ModelCatalogFailure {
  readonly provider: string
  readonly error: string
}

export interface ModelCatalog {
  readonly default: { readonly provider: string; readonly model: string; readonly reasoningEffort?: string } | null
  readonly routableProviders: readonly string[]
  readonly groups: readonly ModelCatalogGroup[]
  readonly failures: readonly ModelCatalogFailure[]
}

interface LegacySessionController {
  modelCatalog?: () => Promise<ModelCatalog>
  inspect?: (sessionId: SessionId) => Promise<{ events?: readonly SessionEvent[] } | undefined>
}

interface DefaultModelService {
  current?: () => ModelSelection | null | undefined
  get?: () => ModelSelection | null | undefined
}

/** Build the model catalog from `ctx.llm` (or fall back to a mock `sessionController.modelCatalog` in tests). */
export async function loadModelCatalog(ctx: Context): Promise<ModelCatalog> {
  const legacy = ctx.get?.('sessionController') as LegacySessionController | undefined
  if (typeof legacy?.modelCatalog === 'function') {
    return legacy.modelCatalog()
  }
  const llm = ctx.get?.('llm') ?? (ctx as { llm?: Context['llm'] }).llm
  const defaultModelSvc = ctx.get?.('agentDefaultModel' as never) as DefaultModelService | undefined
  const rawDefault = defaultModelSvc?.current?.() ?? defaultModelSvc?.get?.() ?? null
  const defaultSelection = rawDefault && rawDefault.provider && rawDefault.model
    ? {
      provider: rawDefault.provider,
      model: rawDefault.model,
      ...(rawDefault.reasoningEffort ? { reasoningEffort: String(rawDefault.reasoningEffort) } : {}),
    }
    : null

  if (!llm || typeof llm.listProviders !== 'function') {
    return { default: defaultSelection, routableProviders: [], groups: [], failures: [] }
  }

  const providers = llm.listProviders()
  const groups: ModelCatalogGroup[] = []
  const failures: ModelCatalogFailure[] = []
  for (const provider of providers) {
    try {
      const models = await llm.listModels(provider.id)
      groups.push({
        id: provider.id,
        name: provider.name,
        models: models.map(model => ({
          id: model.id,
          name: model.name,
          ...(model.description ? { description: model.description } : {}),
        })),
      })
    } catch (error) {
      failures.push({
        provider: provider.id,
        error: error instanceof Error ? error.message : String(error),
      })
    }
  }
  return {
    default: defaultSelection,
    routableProviders: providers.map(p => p.id),
    groups,
    failures,
  }
}

/**
 * Reads a session's event log, preferring the live `Agent.session.snapshotEvents()`, then durable
 * `sessionPersistence.open(id, 'read')`, then `sessionController.events()`, and finally legacy mock `inspect()`.
 */
export async function readSessionEvents(
  ctx: Pick<Partial<Context>, 'agents' | 'sessionController' | 'sessionPersistence'>,
  sessionId: SessionId,
  signal?: AbortSignal,
): Promise<readonly SessionEvent[]> {
  const liveAgent = ctx.agents?.get?.(sessionId)
  if (liveAgent?.session && typeof liveAgent.session.snapshotEvents === 'function') {
    return liveAgent.session.snapshotEvents()
  }

  const legacy = ctx.sessionController as LegacySessionController | undefined
  if (typeof legacy?.inspect === 'function') {
    try {
      const inspected = await legacy.inspect(sessionId)
      if (inspected?.events) return inspected.events
    } catch {
      // Fall through to DSH 0.3.x readers.
    }
  }

  if (ctx.sessionPersistence && typeof ctx.sessionPersistence.open === 'function') {
    try {
      const handle = await ctx.sessionPersistence.open(sessionId, 'read', signal ? { signal } : undefined)
      try {
        const read = await handle.read(0, undefined, signal ? { signal } : undefined)
        return read.events
      } finally {
        await handle.close().catch(() => {})
      }
    } catch {
      // Fall through to sessionController.events().
    }
  }

  if (ctx.sessionController && typeof ctx.sessionController.events === 'function') {
    try {
      const effectiveSignal = signal ?? new AbortController().signal
      const collected: SessionEvent[] = []
      let beforeSeq: number | undefined
      for (let pageCount = 0; pageCount < 20; pageCount++) {
        const page = await ctx.sessionController.events(
          {
            address: { kind: 'session', sessionId },
            ...(beforeSeq !== undefined ? { beforeSeq } : {}),
            maxMessages: 200,
          },
          effectiveSignal,
        )
        const pageEvents = page.records.map(record => record.event as unknown as SessionEvent)
        if (!pageEvents.length) break
        collected.unshift(...pageEvents)
        if (!page.hasMore) break
        const earliest = pageEvents[0]?.seq
        if (typeof earliest !== 'number' || earliest <= 0 || (beforeSeq !== undefined && earliest >= beforeSeq)) break
        beforeSeq = earliest
      }
      return collected
    } catch {
      return []
    }
  }

  return []
}
