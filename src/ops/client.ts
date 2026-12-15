/**
 * Zero-dependency Node.js 22+ HTTP, SSE, and WebSocket client for ops-platform-v3 (`ops-api` v3.1.0+).
 * Runs strictly inside the host process so master and worker tokens never enter worker shell environments.
 */
import { readFile } from 'node:fs/promises'
import { basename, extname } from 'node:path'

export const AGENT_KIT_PROTOCOL_VERSION = '2'
export type EnvScope = 'prod' | 'demo'
export type WorkerActivityState = 'working' | 'standby' | 'waiting_reply'
export type ChecklistItemStatus = 'pending' | 'passed' | 'failed' | 'na' | 'skip' | 'skipped'
export type PlanItemStatus = 'pending' | 'in_progress' | 'done' | 'cancelled'

export interface OpsItemAttachmentRef {
  batch_id: string
  rel_path?: string
  filename?: string
}

export interface OpsPastedImage {
  filename: string
  data_url: string
}

export interface ChecklistItemCreatePayload {
  title: string
  checker_name?: string
  status?: ChecklistItemStatus
  result_note?: string
  source_type?: string
  source_ref?: string
  sort_order?: number
  pasted_images?: OpsPastedImage[]
  attachments?: OpsItemAttachmentRef[]
}

export interface ChecklistItemUpdatePayload {
  title?: string
  checker_name?: string
  status?: ChecklistItemStatus
  result_note?: string
  source_ref?: string
  sort_order?: number
  pasted_images?: OpsPastedImage[]
  attachments?: OpsItemAttachmentRef[]
  remove_attachment_keys?: string[]
}

export interface PlanItemCreatePayload {
  title: string
  owner_name?: string
  status?: PlanItemStatus
  planned_start_at?: string
  planned_end_at?: string
  actual_start_at?: string
  actual_end_at?: string
  note?: string
  sort_order?: number
  pasted_images?: OpsPastedImage[]
  attachments?: OpsItemAttachmentRef[]
}

export interface PlanItemUpdatePayload {
  title?: string
  owner_name?: string
  status?: PlanItemStatus
  planned_start_at?: string
  planned_end_at?: string
  actual_start_at?: string
  actual_end_at?: string
  note?: string
  sort_order?: number
  pasted_images?: OpsPastedImage[]
  attachments?: OpsItemAttachmentRef[]
  remove_attachment_keys?: string[]
}
export type F2Action = 'access' | 'software' | 'search' | 'describe' | 'call' | 'read'

/** Structured HTTP/protocol error returned by ops-platform-v3 API endpoints. */
export class OpsApiError extends Error {
  readonly rawMessage: string
  constructor(
    readonly status: number,
    readonly code: string,
    message: string,
    readonly detail?: unknown,
  ) {
    super(`[${status} ${code}] ${message}`)
    this.name = 'OpsApiError'
    this.rawMessage = message
  }
}

export interface ParsedSseFrame {
  id: string
  event: string
  payload: Record<string, unknown>
}

export interface ControlEventEnvelope {
  seqId: number
  event: string
  hubInstanceId: string
  envScope: string
  runId: string
  workOrderId: string
  commandId: string
  action: string
  divisionVersion?: number
  data: Record<string, unknown>
}

export interface BotWsEvent {
  eventId: number
  event: string
  sandbox: boolean
  data: Record<string, unknown>
}

export interface BotWsHandlers {
  onAuthOk?: (info: { botId: string; displayName: string; publishStatus: string }) => void
  onEvent: (event: BotWsEvent) => void | Promise<void>
  onClose?: (code: number, reason: string) => void
}

export interface OpsApiClientOptions {
  baseUrl: string
  token: string
  envScope: EnvScope
  analysisHost: string
  timeoutMs?: number
  /** Optional custom fetch implementation (for unit tests or TLS custom agents). */
  fetchImpl?: typeof fetch
  /** Optional custom WebSocket constructor (defaults to Node 22 globalThis.WebSocket). */
  webSocketImpl?: typeof WebSocket
  /** Heartbeat ping interval in ms for /bots/ws (default 25_000). */
  wsPingIntervalMs?: number
}

/**
 * Parses raw SSE line chunks into canonical AgentControlHub frames while enforcing `expectedEnvScope`.
 */
export function parseSseLines(chunks: Iterable<string>, expectedEnvScope?: EnvScope): ParsedSseFrame[] {
  const out: ParsedSseFrame[] = []
  let curEvent = 'message'
  let curId = ''
  let dataLines: string[] = []

  const flush = (): void => {
    if (!dataLines.length) {
      curEvent = 'message'
      curId = ''
      return
    }
    const joined = dataLines.join('\n')
    let payload: Record<string, unknown>
    try {
      const parsed = JSON.parse(joined)
      payload = parsed && typeof parsed === 'object' ? (parsed as Record<string, unknown>) : { raw: joined }
    } catch {
      payload = { raw: joined }
    }
    if (expectedEnvScope) {
      const retEnv = String(payload.env_scope ?? '').trim().toLowerCase()
      if (retEnv && retEnv !== expectedEnvScope) {
        throw new OpsApiError(
          409,
          'env_scope_mismatch',
          `SSE event env_scope=${retEnv} does not match bound env_scope=${expectedEnvScope}`,
          { expected_env_scope: expectedEnvScope, actual_env_scope: retEnv },
        )
      }
    }
    out.push({ id: curId, event: curEvent, payload })
    curEvent = 'message'
    curId = ''
    dataLines = []
  }

  const combined = [...chunks].join('')
  for (const rawLine of combined.split(/\r?\n/)) {
    if (rawLine === '') {
      flush()
      continue
    }
    if (rawLine.startsWith(':')) continue
    if (rawLine.startsWith('event:')) curEvent = rawLine.slice(6).trim()
    else if (rawLine.startsWith('id:')) curId = rawLine.slice(3).trim()
    else if (rawLine.startsWith('data:')) dataLines.push(rawLine.slice(5).trim())
  }
  flush()
  return out
}

/** Normalizes a parsed SSE frame from AgentControlHub into a flat control-event envelope. */
export function extractControlEvent(frame: ParsedSseFrame): ControlEventEnvelope {
  const payload = frame.payload ?? {}
  const inner = payload.data && typeof payload.data === 'object' ? (payload.data as Record<string, unknown>) : {}
  const event = String(frame.event || payload.event || '').trim()
  const rawId = frame.id !== '' ? frame.id : payload.id
  const parsedSeq = Number(rawId)
  const seqId = Number.isFinite(parsedSeq) && parsedSeq > 0 ? Math.trunc(parsedSeq) : 0
  const rawDiv = inner.division_version ?? payload.division_version
  const divisionVersion = typeof rawDiv === 'number' && Number.isFinite(rawDiv) ? rawDiv : undefined
  const mergedData: Record<string, unknown> = Object.keys(inner).length
    ? { ...payload, ...inner }
    : payload
  return {
    seqId,
    event,
    hubInstanceId: String(payload.hub_instance_id ?? inner.hub_instance_id ?? '').trim(),
    envScope: String(payload.env_scope ?? inner.env_scope ?? '').trim().toLowerCase(),
    runId: String(inner.run_id ?? payload.run_id ?? '').trim(),
    workOrderId: String(inner.work_order_id ?? payload.work_order_id ?? '').trim(),
    commandId: String(inner.command_id ?? payload.command_id ?? '').trim(),
    action: String(inner.action ?? inner.command_type ?? payload.action ?? payload.command_type ?? '').trim().toLowerCase(),
    ...(divisionVersion !== undefined ? { divisionVersion } : {}),
    data: mergedData,
  }
}

/** Native Node 22 REST, SSE, and WebSocket client for ops-platform-v3 work-order and F2 endpoints. */
export class OpsApiClient {
  readonly baseUrl: string
  readonly token: string
  readonly envScope: EnvScope
  readonly analysisHost: string
  private readonly timeoutMs: number
  private readonly fetchImpl: typeof fetch
  private readonly webSocketImpl: typeof WebSocket
  private readonly wsPingIntervalMs: number

  constructor(options: OpsApiClientOptions) {
    this.baseUrl = options.baseUrl.trim().replace(/\/+$/, '')
    this.token = options.token.trim()
    this.envScope = options.envScope
    this.analysisHost = options.analysisHost.trim() || 'DSH-OPS'
    this.timeoutMs = options.timeoutMs ?? 30_000
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch.bind(globalThis)
    this.webSocketImpl = options.webSocketImpl ?? globalThis.WebSocket
    this.wsPingIntervalMs = options.wsPingIntervalMs ?? 25_000
  }

  /** Returns a derived client sharing baseUrl/envScope/transport but bound to a single-order `opsworker_...` token. */
  withToken(token: string): OpsApiClient {
    return new OpsApiClient({
      baseUrl: this.baseUrl,
      token,
      envScope: this.envScope,
      analysisHost: this.analysisHost,
      timeoutMs: this.timeoutMs,
      fetchImpl: this.fetchImpl,
      webSocketImpl: this.webSocketImpl,
      wsPingIntervalMs: this.wsPingIntervalMs,
    })
  }

  private headers(extra?: Record<string, string>): Record<string, string> {
    const out: Record<string, string> = {
      Accept: 'application/json',
      'User-Agent': `dsh-ops-superagent/0.2.0 (${this.analysisHost})`,
      'X-Ops-Agent-Kit': AGENT_KIT_PROTOCOL_VERSION,
      ...extra,
    }
    if (this.token) out['X-Bot-Token'] = this.token
    return out
  }

  private buildUrl(path: string, query?: Record<string, string | number | boolean | undefined | null>): string {
    const url = new URL(`${this.baseUrl}${path.startsWith('/') ? path : `/${path}`}`)
    if (query) {
      for (const [k, v] of Object.entries(query)) {
        if (v !== undefined && v !== null && v !== '') url.searchParams.set(k, String(v))
      }
    }
    return url.toString()
  }

  private assertEnvScope(res: Record<string, unknown>): Record<string, unknown> {
    const ret = String(res.env_scope ?? '').trim().toLowerCase()
    if (ret && ret !== this.envScope) {
      throw new OpsApiError(
        409,
        'env_scope_mismatch',
        `Server returned env_scope=${ret}, expected ${this.envScope}`,
        { expected_env_scope: this.envScope, actual_env_scope: ret },
      )
    }
    return res
  }

  async request<T extends Record<string, unknown> = Record<string, unknown>>(
    method: string,
    path: string,
    options: {
      body?: unknown
      query?: Record<string, string | number | boolean | undefined | null>
      signal?: AbortSignal
      timeoutMs?: number
    } = {},
  ): Promise<T> {
    const url = this.buildUrl(path, options.query)
    const timeout = AbortSignal.timeout(options.timeoutMs ?? this.timeoutMs)
    const signal = options.signal ? AbortSignal.any([options.signal, timeout]) : timeout
    const hasBody = options.body !== undefined
    const resp = await this.fetchImpl(url, {
      method: method.toUpperCase(),
      headers: this.headers(hasBody ? { 'Content-Type': 'application/json; charset=utf-8' } : undefined),
      body: hasBody ? JSON.stringify(options.body) : undefined,
      signal,
    })
    const raw = await resp.text()
    let parsed: Record<string, unknown> = {}
    if (raw.trim()) {
      try {
        const json = JSON.parse(raw)
        parsed = json && typeof json === 'object' ? (json as Record<string, unknown>) : { value: json }
      } catch {
        parsed = { raw }
      }
    }
    if (!resp.ok) {
      const detail = parsed.detail
      if (detail && typeof detail === 'object') {
        const d = detail as Record<string, unknown>
        throw new OpsApiError(resp.status, String(d.code ?? 'http_error'), String(d.message ?? raw), d)
      }
      throw new OpsApiError(resp.status, String(parsed.code ?? 'http_error'), String(detail ?? parsed.message ?? raw), parsed)
    }
    return parsed as T
  }

  async downloadBytes(
    path: string,
    options: { query?: Record<string, string | number | boolean | undefined | null>; signal?: AbortSignal } = {},
  ): Promise<{ bytes: Buffer; contentType: string; contentDisposition: string }> {
    const url = this.buildUrl(path, options.query)
    const timeout = AbortSignal.timeout(60_000)
    const signal = options.signal ? AbortSignal.any([options.signal, timeout]) : timeout
    const resp = await this.fetchImpl(url, {
      method: 'GET',
      headers: this.headers({ Accept: '*/*' }),
      signal,
    })
    if (!resp.ok) {
      const raw = await resp.text()
      throw new OpsApiError(resp.status, 'download_failed', raw || `HTTP ${resp.status}`)
    }
    const buf = Buffer.from(await resp.arrayBuffer())
    return {
      bytes: buf,
      contentType: resp.headers.get('content-type') ?? 'application/octet-stream',
      contentDisposition: resp.headers.get('content-disposition') ?? '',
    }
  }

  // ---- Identity & Control Plane ----

  whoami(signal?: AbortSignal) {
    return this.request<{
      ok?: boolean
      authenticated?: boolean
      actor?: {
        actor_id?: string
        actor_type?: string
        username?: string
        display_name?: string
        bot_role?: string
        scoped_work_order_id?: string
      } | null
      actor_id?: string
      actor_type?: string
      username?: string
      display_name?: string
      bot_role?: string
      scoped_work_order_id?: string
    }>('GET', '/me', { signal })
  }

  listActors(signal?: AbortSignal) {
    return this.request<{
      actors?: Array<{ actor_id?: string; enabled?: boolean | number; publish_status?: string; bot_role?: string }>
    }>('GET', '/actors', { signal })
  }

  async getControlState(signal?: AbortSignal) {
    const res = await this.request<{
      ok?: boolean
      env_scope?: string
      hub_instance_id?: string
      agent_actor_id?: string
      runs?: Array<Record<string, unknown>>
      pending_commands?: Array<Record<string, unknown>>
    }>('GET', '/v3/agent/control-state', { query: { env_scope: this.envScope }, signal })
    return this.assertEnvScope(res) as typeof res
  }

  async getRunState(runId: string, signal?: AbortSignal) {
    const res = await this.request<Record<string, unknown>>('GET', `/v3/agent/runs/${encodeURIComponent(runId)}`, {
      query: { env_scope: this.envScope },
      signal,
    })
    return this.assertEnvScope(res)
  }

  // ---- Work Order Queries & Collaboration ----

  listPool(query: { q?: string; stage?: string } = {}, signal?: AbortSignal) {
    return this.request<{ ok?: boolean; scope?: string; work_orders?: Array<Record<string, unknown>>; items?: Array<Record<string, unknown>> }>('GET', '/v3/work-orders/pool', {
      query: { q: query.q ?? '', stage: query.stage ?? 'all' },
      signal,
    })
  }

  listMyQueue(q = '', signal?: AbortSignal) {
    return this.request<{ ok?: boolean; scope?: string; work_orders?: Array<Record<string, unknown>>; items?: Array<Record<string, unknown>> }>('GET', '/v3/work-orders/my-queue', {
      query: { q },
      signal,
    })
  }

  getWorkOrder(woId: string, afterSeq = 0, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('GET', `/v3/work-orders/${encodeURIComponent(woId)}`, {
      query: { after_seq: afterSeq },
      signal,
    })
  }

  postMessage(woId: string, text: string, requestId?: string, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('POST', `/v3/work-orders/${encodeURIComponent(woId)}/messages`, {
      body: { text, channel_scope: 'machine', ...(requestId ? { request_id: requestId } : {}) },
      signal,
    })
  }

  reportHeartbeat(
    runId: string,
    payload: {
      action_text?: string
      tool_name?: string
      target_name?: string
      activity_state?: WorkerActivityState
      waiting_for?: string
    } = {},
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('POST', `/v3/agent/runs/${encodeURIComponent(runId)}/heartbeat`, {
      body: {
        action_text: (payload.action_text ?? '').slice(0, 400),
        tool_name: (payload.tool_name ?? 'DSH-Worker').slice(0, 80),
        target_name: (payload.target_name ?? '').slice(0, 200),
        ...(payload.activity_state ? { activity_state: payload.activity_state } : {}),
        ...(payload.waiting_for !== undefined ? { waiting_for: payload.waiting_for.slice(0, 80) } : {}),
      },
      signal,
    })
  }

  reportProgress(
    runId: string,
    payload: {
      tool_name?: string
      target_name?: string
      step?: number
      total?: number
      action_text?: string
      completed?: boolean
      division_version?: number
    },
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('POST', `/v3/agent/runs/${encodeURIComponent(runId)}/progress`, {
      body: {
        tool_name: payload.tool_name ?? 'DSH-Worker',
        target_name: payload.target_name ?? '',
        step: payload.step ?? null,
        total: payload.total ?? null,
        action_text: payload.action_text ?? '',
        completed: payload.completed ?? false,
        ...(payload.division_version !== undefined ? { division_version: payload.division_version } : {}),
      },
      signal,
    })
  }

  async uploadArtifact(
    runId: string,
    filePath: string,
    opts: {
      artifactRole?: 'compare_image' | 'analysis_artifact'
      sourceBatchId?: string
      compareLabel?: string
      note?: string
      divisionVersion?: number
    } = {},
    signal?: AbortSignal,
  ) {
    const raw = await readFile(filePath)
    const name = basename(filePath)
    const stem = name.slice(0, name.length - extname(name).length) || name
    return this.request<Record<string, unknown>>('POST', `/v3/agent/runs/${encodeURIComponent(runId)}/artifact`, {
      body: {
        filename: name,
        data_url: raw.toString('base64'),
        artifact_role: opts.artifactRole ?? 'compare_image',
        source_batch_id: opts.sourceBatchId ?? '',
        compare_label: opts.compareLabel ?? stem,
        note: opts.note ?? '',
        ...(opts.divisionVersion !== undefined ? { division_version: opts.divisionVersion } : {}),
      },
      signal,
    })
  }

  updateSummary(
    woId: string,
    fields: { verified_facts?: string; open_hypotheses?: string; blockers?: string; next_step?: string },
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('PATCH', `/v3/work-orders/${encodeURIComponent(woId)}/summary`, {
      body: fields,
      signal,
    })
  }

  // ---- Work-Order Checklist & Plan Items ----

  listChecklistItems(woId: string, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('GET', `/v3/work-orders/${encodeURIComponent(woId)}/checklist-items`, {
      signal,
    })
  }

  createChecklistItem(woId: string, body: ChecklistItemCreatePayload, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('POST', `/v3/work-orders/${encodeURIComponent(woId)}/checklist-items`, {
      body: body as unknown as Record<string, unknown>,
      signal,
    })
  }

  updateChecklistItem(woId: string, itemId: string, body: ChecklistItemUpdatePayload, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'PATCH',
      `/v3/work-orders/${encodeURIComponent(woId)}/checklist-items/${encodeURIComponent(itemId)}`,
      { body: body as unknown as Record<string, unknown>, signal },
    )
  }

  deleteChecklistItem(woId: string, itemId: string, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'DELETE',
      `/v3/work-orders/${encodeURIComponent(woId)}/checklist-items/${encodeURIComponent(itemId)}`,
      { signal },
    )
  }

  listPlanItems(woId: string, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('GET', `/v3/work-orders/${encodeURIComponent(woId)}/plan-items`, {
      signal,
    })
  }

  createPlanItem(woId: string, body: PlanItemCreatePayload, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('POST', `/v3/work-orders/${encodeURIComponent(woId)}/plan-items`, {
      body: body as unknown as Record<string, unknown>,
      signal,
    })
  }

  updatePlanItem(woId: string, itemId: string, body: PlanItemUpdatePayload, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'PATCH',
      `/v3/work-orders/${encodeURIComponent(woId)}/plan-items/${encodeURIComponent(itemId)}`,
      { body: body as unknown as Record<string, unknown>, signal },
    )
  }

  deletePlanItem(woId: string, itemId: string, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'DELETE',
      `/v3/work-orders/${encodeURIComponent(woId)}/plan-items/${encodeURIComponent(itemId)}`,
      { signal },
    )
  }

  ackControl(
    runId: string,
    payload: {
      status: 'paused' | 'stopped'
      done_summary?: string
      current_progress?: string
      remaining_items?: string
      blockers?: string
      suggestion?: string
      ask_division?: boolean
      command_id?: string
    },
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('POST', `/v3/agent/runs/${encodeURIComponent(runId)}/ack`, {
      body: {
        status: payload.status,
        done_summary: payload.done_summary ?? '',
        current_progress: payload.current_progress ?? '',
        remaining_items: payload.remaining_items ?? '',
        blockers: payload.blockers ?? '',
        suggestion: payload.suggestion ?? '',
        ask_division: payload.ask_division ?? true,
        ...(payload.command_id ? { command_id: payload.command_id } : {}),
      },
      signal,
    })
  }

  downloadWorkOrderFile(woId: string, batchId: string, relPath?: string, signal?: AbortSignal) {
    return this.downloadBytes(`/v3/work-orders/${encodeURIComponent(woId)}/files/${encodeURIComponent(batchId)}/download`, {
      query: relPath ? { rel_path: relPath } : undefined,
      signal,
    })
  }

  // ---- Scoped Worker Lease Dispatch, Context Archive & Closure Summary ----

  dispatchWorker(
    woId: string,
    opts: {
      workerSuffix?: string
      workerRole?: 'worker' | 'kb_summary'
      taskScope?: string
      analysisHost?: string
      ttlMinutes?: number
      toolMode?: string
      reuseExisting?: boolean
      targetRunId?: string
    } = {},
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('POST', `/v3/work-orders/${encodeURIComponent(woId)}/dispatch-worker`, {
      body: {
        worker_suffix: opts.workerSuffix ?? '',
        worker_role: opts.workerRole ?? 'worker',
        task_scope: opts.taskScope ?? '',
        analysis_host: opts.analysisHost ?? this.analysisHost,
        ttl_minutes: opts.ttlMinutes ?? 180,
        tool_mode: opts.toolMode ?? 'toolkit_managed',
        reuse_existing: opts.reuseExisting ?? true,
        ...(opts.targetRunId ? { target_run_id: opts.targetRunId } : {}),
      },
      signal,
    })
  }

  revokeWorker(woId: string, leaseId: string, reason = '', signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'POST',
      `/v3/work-orders/${encodeURIComponent(woId)}/workers/${encodeURIComponent(leaseId)}/revoke`,
      { body: { reason }, signal },
    )
  }

  renewWorker(woId: string, leaseId: string, extendMinutes = 180, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>(
      'POST',
      `/v3/work-orders/${encodeURIComponent(woId)}/workers/${encodeURIComponent(leaseId)}/renew`,
      { body: { extend_minutes: Math.max(10, Math.min(1440, Math.trunc(extendMinutes))) }, signal },
    )
  }

  archiveWorkerContext(
    woId: string,
    payload: {
      checkpoint_reason: 'hold' | 'archive' | 'handoff' | 'manual'
      worker_session_id: string
      context_summary?: string
      worker_context_json?: Record<string, unknown>
      worker_context_markdown?: string
      run_id?: string
    },
    signal?: AbortSignal,
  ) {
    return this.request<Record<string, unknown>>('POST', `/v3/work-orders/${encodeURIComponent(woId)}/worker-context`, {
      body: {
        checkpoint_reason: payload.checkpoint_reason || 'hold',
        worker_session_id: payload.worker_session_id,
        context_summary: payload.context_summary ?? '',
        worker_context_json: payload.worker_context_json ?? {},
        worker_context_markdown: payload.worker_context_markdown ?? '',
        run_id: payload.run_id ?? '',
      },
      signal,
    })
  }

  getWorkerContext(woId: string, includeContent = true, signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('GET', `/v3/work-orders/${encodeURIComponent(woId)}/worker-context`, {
      query: { include_content: includeContent ? 'true' : 'false' },
      signal,
    })
  }

  submitKnowledgeSummary(
    woOrJobId: string,
    payload: {
      title?: string
      markdown_content: string
      kb_url?: string
      worker_session_id?: string
      context_summary?: string
      worker_context_json?: Record<string, unknown>
      worker_context_markdown?: string
      run_id?: string
    },
    signal?: AbortSignal,
  ) {
    const path = woOrJobId.startsWith('arc-')
      ? `/v3/archive/jobs/${encodeURIComponent(woOrJobId)}/knowledge-summary`
      : `/v3/work-orders/${encodeURIComponent(woOrJobId)}/knowledge-summary`
    return this.request<Record<string, unknown>>('POST', path, {
      body: {
        title: payload.title ?? '',
        markdown_content: payload.markdown_content,
        kb_url: payload.kb_url ?? '',
        worker_session_id: payload.worker_session_id ?? '',
        context_summary: payload.context_summary ?? '',
        ...(payload.worker_context_json ? { worker_context_json: payload.worker_context_json } : {}),
        worker_context_markdown: payload.worker_context_markdown ?? '',
        run_id: payload.run_id ?? '',
      },
      signal,
    })
  }

  getArchiveOverview(signal?: AbortSignal) {
    return this.request<Record<string, unknown>>('GET', '/v3/archive/overview', { signal })
  }

  // ---- F2 Field Machine Read-Only Tools ----

  async callF2(action: F2Action, args: Record<string, unknown>, signal?: AbortSignal): Promise<Record<string, unknown>> {
    if (this.envScope !== 'prod' || !this.baseUrl.startsWith('https://')) {
      throw new OpsApiError(
        403,
        'secure_production_transport_required',
        'F2 field machine tools strictly require envScope=prod over https://',
      )
    }
    return this.request<Record<string, unknown>>('POST', `/v3/f2/${action}`, { body: args, signal })
  }

  // ---- Streaming: SSE (/v3/agent/stream) & WebSocket (/bots/ws) ----

  async streamAgentEvents(
    lastEventId: number,
    signal: AbortSignal,
    onEvent: (envelope: ControlEventEnvelope) => void | Promise<void>,
  ): Promise<void> {
    const url = this.buildUrl('/v3/agent/stream', { env_scope: this.envScope, last_event_id: lastEventId })
    const resp = await this.fetchImpl(url, {
      method: 'GET',
      headers: this.headers({ Accept: 'text/event-stream' }),
      signal,
    })
    if (!resp.ok || !resp.body) {
      const raw = await resp.text().catch(() => '')
      throw new OpsApiError(resp.status || 502, 'sse_connect_failed', raw || `SSE HTTP ${resp.status}`)
    }
    const reader = resp.body.getReader()
    const decoder = new TextDecoder('utf-8')
    let carry = ''
    try {
      while (!signal.aborted) {
        const { done, value } = await reader.read()
        if (done) break
        carry += decoder.decode(value, { stream: true })
        const parts = carry.split(/\r?\n\r?\n/)
        carry = parts.pop() ?? ''
        for (const block of parts) {
          if (!block.trim()) continue
          const frames = parseSseLines([`${block}\n\n`], this.envScope)
          for (const frame of frames) {
            await onEvent(extractControlEvent(frame))
          }
        }
      }
      if (carry.trim()) {
        for (const frame of parseSseLines([`${carry}\n\n`], this.envScope)) {
          await onEvent(extractControlEvent(frame))
        }
      }
    } finally {
      reader.releaseLock()
    }
  }

  /**
   * Maintains a lightweight WebSocket connection to `/bots/ws` for live green online presence
   * and durable `bot_event_outbox` replay (`last_event_id`). Resolves when closed or aborted.
   */
  connectBotWs(lastEventId: number, signal: AbortSignal, handlers: BotWsHandlers): Promise<void> {
    const wsUrl = `${this.baseUrl.replace(/^http/i, 'ws')}/bots/ws`
    return new Promise<void>((resolve, reject) => {
      if (signal.aborted) { resolve(); return }
      const WsCtor = this.webSocketImpl
      const ws = new WsCtor(wsUrl)
      let settled = false
      let pingTimer: ReturnType<typeof setInterval> | undefined

      const cleanup = () => {
        if (pingTimer) { clearInterval(pingTimer); pingTimer = undefined }
        signal.removeEventListener('abort', onAbort)
      }
      const finish = (err?: Error) => {
        if (settled) return
        settled = true
        cleanup()
        if (err) reject(err)
        else resolve()
      }
      const onAbort = () => {
        try { ws.close(1000, 'shutdown') } catch { /* ignore */ }
        finish()
      }
      signal.addEventListener('abort', onAbort, { once: true })

      ws.addEventListener('open', () => {
        ws.send(JSON.stringify({ type: 'auth', token: this.token, last_event_id: lastEventId }))
        pingTimer = setInterval(() => {
          if (ws.readyState === ws.OPEN) {
            try { ws.send(JSON.stringify({ type: 'ping' })) } catch { /* ignore */ }
          }
        }, this.wsPingIntervalMs)
      })

      ws.addEventListener('message', async (ev) => {
        try {
          const text = typeof ev.data === 'string' ? ev.data : String(ev.data)
          const msg = JSON.parse(text) as Record<string, unknown>
          const mtype = String(msg.type ?? '')
          if (mtype === 'ping') {
            if (ws.readyState === ws.OPEN) ws.send(JSON.stringify({ type: 'pong', ts: new Date().toISOString() }))
            return
          }
          if (mtype === 'auth_ok') {
            handlers.onAuthOk?.({
              botId: String(msg.bot_id ?? ''),
              displayName: String(msg.display_name ?? ''),
              publishStatus: String(msg.publish_status ?? ''),
            })
            return
          }
          if (mtype === 'auth_error') {
            const err = new OpsApiError(403, String(msg.error ?? 'auth_error'), String(msg.message ?? 'WebSocket auth failed'))
            try { ws.close(4003, 'auth_error') } catch { /* ignore */ }
            finish(err)
            return
          }
          if (mtype === 'event') {
            await handlers.onEvent({
              eventId: Number(msg.event_id ?? 0) || 0,
              event: String(msg.event ?? ''),
              sandbox: Boolean(msg.sandbox),
              data: msg.data && typeof msg.data === 'object' ? (msg.data as Record<string, unknown>) : {},
            })
          }
        } catch {
          // Ignore malformed non-JSON frames rather than crashing the connection.
        }
      })

      ws.addEventListener('error', () => {
        if (!signal.aborted) finish(new OpsApiError(502, 'ws_error', `WebSocket error on ${wsUrl}`))
      })

      ws.addEventListener('close', (ev) => {
        handlers.onClose?.(ev.code, ev.reason)
        finish()
      })
    })
  }
}
