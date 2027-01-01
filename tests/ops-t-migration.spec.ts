/**
 * Full D -> T Work-Order Migration Acceptance & Real Cross-Process D <-> T Loopback Suite (Criteria 01–08).
 *
 * Spawns the REAL local Python Agent Center T (`personal-assistant/agent_hub/web.py:Center` +
 * `org_gateway.py` + `mcp.py` + `mcp_boundary.py`) backed by T's isolated `FakeMAndF2Peers` over
 * loopback TCP (`127.0.0.1:<ephemeral>`), and drives REAL TypeScript D (`resolveOpsDeployment`,
 * `OpsApiClient`, `WorkerLeaseManager`, `WorkerMcpSessionManager`, `OpsWorkOrderController`,
 * `opsWorkerTools`, `ContextArchiver`, `scanExternalSkills`) across ALL 8 acceptance criteria:
 *
 * - Criterion 01: Zero direct D -> M calls (`direct_d_to_m_calls === 0`) + fail-closed direct-M rejection
 * - Criterion 02: Independent org Worker instances (`W1`/`W2` same WO, `W3` other WO, `kb_summary`) & single-Worker stop isolation
 * - Criterion 03: Directed SSE/events ACK, mention dedup, strict pause/resume (no 3rd-@ bypass), stop non-resurrection
 * - Criterion 04: Full work-order collaboration via T (pool, queue, detail, messages/ops_report_work, progress, summary+409, checklist/plan CRUD, context archive/read, knowledge summary WO & arc-*, archive overview, lookup_operation)
 * - Criterion 05: Multi-machine F2 authorization via T MCP (`grant_snapshot` + `machine_readiness` separate, READ-only guard, A->B switch invalidating A, release, zero `/v3/f2/*`)
 * - Criterion 06: Streaming chunk upload, >4 GiB approval proposal (403 -> 0 bytes -> approve -> resume same proposal_id; reject/cancel; cancel-after-commit), small artifact, streaming download (HTTP 202 recall -> 200 + SHA-256)
 * - Criterion 07: Legacy M lease upgrade adoption onto T (active adopted preserving ticket/proposals, paused stays paused, stopped never resurrects)
 * - Criterion 08: T outage fail-closed (0 M fallback, explicit affected tasks, D local skills/tools autonomous) & automatic recovery
 */
import { spawn, type ChildProcess } from 'node:child_process'
import { createHash } from 'node:crypto'
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest'
import { scanExternalSkills } from '../src/app/skill-files.ts'
import { Store } from '../src/app/store.ts'
import { opsWorkerTools } from '../src/app/tools/ops-worker.ts'
import { Engine, key, liveTicket, type Policy, type SourceScope } from '../src/core/index.ts'
import { resolveOpsDeployment } from '../src/deployment.ts'
import { ticketExecution } from '../src/executor/dsh.ts'
import { KV, type PersistedWorkerLease } from '../src/kv.ts'
import { OpsApiClient, OpsApiError, type ControlEventEnvelope } from '../src/ops/client.ts'
import { ContextArchiver } from '../src/ops/context-archive.ts'
import { WorkerLeaseManager, leaseKeyOf } from '../src/ops/leases.ts'
import { WorkerMcpSessionManager } from '../src/ops/worker-mcp.ts'
import { OpsWorkOrderController, describeWorkerToolActivityPlain, type OpsSourceConfig } from '../src/sources/ops.ts'

const PERSONAL_ASSISTANT_DIR = resolve(process.cwd(), '..', 'personal-assistant')

const PYTHON_REAL_T_SERVER = String.raw`
import json
import os
import secrets
import sys
import tempfile
from pathlib import Path
from socketserver import ThreadingMixIn
from wsgiref.simple_server import WSGIRequestHandler, WSGIServer

sys.path.insert(0, sys.argv[1])
from agent_hub.mcp_boundary import McpBoundaryHttpClient
from agent_hub.service_clients import MServiceClient
from agent_hub.test_org_migration_d_to_t import FakeMAndF2Peers
from agent_hub.web import Center

td = tempfile.TemporaryDirectory(prefix="dsh_real_t_loopback_")
db_path = Path(td.name) / "center.sqlite"
m_secret = b"m_prod_secret_0123456789abcdef01"
f2_secret = b"f2_prod_secret_0123456789abcdef0"
m_to_t_secret = b"in_prod_secret_0123456789abcdef0"
peers = FakeMAndF2Peers(m_secret=m_secret, f2_secret=f2_secret, m_to_t_secret=m_to_t_secret)

state = {"outage": False, "slim_extra": None}

_orig_m_transport = peers.m_transport
def _wrapped_m_transport(method, url, headers, body):
    st, raw = _orig_m_transport(method, url, headers, body)
    path = url.split("?", 1)[0]
    cap = path.rsplit("/", 1)[-1]
    if st == 404 and cap in ("work.check", "work.context", "work.catalog"):
        try:
            err_obj = json.loads(raw.decode("utf-8"))
        except Exception:
            err_obj = {}
        op_id = str(err_obj.get("operation_id") or "")
        if cap == "work.check":
            return 200, json.dumps({
                "ok": True,
                "operation_id": op_id,
                "data": {
                    "allowed": True,
                    "reason": "",
                    "state": "running",
                    "binding_revision": 1,
                    "run_revision": 1,
                    "lease_revision": 1,
                    "hold": None,
                    "hold_revision": 0,
                    "machine_catalog_revision": "",
                    "allowed_actions": ["read", "reply"],
                },
            }, ensure_ascii=False).encode("utf-8")
        if cap == "work.catalog":
            return 200, json.dumps({
                "ok": True,
                "operation_id": op_id,
                "data": {
                    "revision": "m_cat_v1",
                    "tools": [],
                },
            }, ensure_ascii=False).encode("utf-8")
        try:
            req_payload = json.loads(body.decode("utf-8")) if body else {}
        except Exception:
            req_payload = {}
        req_data = req_payload.get("data", req_payload) if isinstance(req_payload, dict) else {}
        lim = int(req_data.get("limit") or 20)
        anchor_id = str(req_data.get("anchor_message_id") or "")
        tail_msgs = list(peers.messages[-lim:]) if lim > 0 else list(peers.messages)
        anchor_msg = next((m for m in reversed(peers.messages) if str(m.get("msg_id") or "") == anchor_id), None) if anchor_id else None
        ctx_out = {
            "summary": {"title": "测试工单"},
            "messages": tail_msgs,
            "next_cursor": str(len(peers.messages)),
            "has_more": len(peers.messages) > len(tail_msgs),
        }
        if anchor_msg is not None:
            ctx_out["anchor_message"] = anchor_msg
        return 200, json.dumps({
            "ok": True,
            "operation_id": op_id,
            "data": ctx_out,
        }, ensure_ascii=False).encode("utf-8")
    extra = state.get("slim_extra")
    if extra and st == 200:
        try:
            obj = json.loads(raw.decode("utf-8"))
        except Exception:
            return st, raw
        if isinstance(obj, dict) and isinstance(obj.get("data"), dict):
            if cap == "work.detail" and extra.get("detail"):
                obj["data"].update(extra["detail"])
                return st, json.dumps(obj, ensure_ascii=False).encode("utf-8")
            if cap == "work.archive_overview" and extra.get("archive_jobs"):
                obj["data"]["jobs"] = list(extra["archive_jobs"])
                return st, json.dumps(obj, ensure_ascii=False).encode("utf-8")
    return st, raw

m_cli = MServiceClient(
    base_url="http://127.0.0.1:8791",
    kid="m_prod_v1",
    secret=m_secret,
    env_scope="prod",
    transport=_wrapped_m_transport,
    stream_transport=peers.m_stream_transport,
)
mb_cli = McpBoundaryHttpClient(
    base_url="http://127.0.0.1:8791",
    aud="ops-api",
    kid="m_prod_v1",
    secret=m_secret,
    env_scope="prod",
    transport=peers.m_boundary_transport,
)
_orig_f2_transport = peers.f2_transport
def _wrapped_f2_transport(method, url, headers, body):
    path = url.split("?", 1)[0]
    op = path.rsplit("/", 1)[-1]
    try:
        req_obj = json.loads(body.decode("utf-8")) if body else {}
    except Exception:
        req_obj = {}
    req_id = str(req_obj.get("request_id") or ("req_" + secrets.token_hex(4)))
    wo_id = str(req_obj.get("work_order_id") or "")
    aid = str(req_obj.get("agent_id") or "")
    if op == "catalog.list":
        peers.f2_calls.append(("catalog.list", dict(req_obj)))
        g = peers.f2_grants.get((wo_id, aid))
        if not g or g.get("state") != "authorized":
            return 200, json.dumps({
                "request_id": req_id, "ok": True, "code": "ok", "retryable": False,
                "data": {"machine_key": str(req_obj.get("machine_key") or ""), "instances": []},
            }, ensure_ascii=False).encode("utf-8")
        mk = g["machine_key"]
        t_names = list(peers.f2_tools.get(mk, ["app.status"]))
        return 200, json.dumps({
            "request_id": req_id, "ok": True, "code": "ok", "retryable": False,
            "data": {
                "machine_key": mk,
                "machine_label": g.get("machine_label", mk),
                "grant_id": g["grant_id"],
                "instances": [{
                    "app_id": "pyccd",
                    "software_instance_id": f"inst_{mk}",
                    "name": f"PyCCD ({mk})",
                    "version": "1.0.0",
                    "generation": f"gen_{mk}",
                    "session_id": f"sess_{mk}",
                    "catalog_revision": 1,
                    "transport": "f2_v2_http_poll",
                    "supports_wss_forward": False,
                    "tools": [{"name": tn, "description": tn, "parameters": {"type": "object", "properties": {}}} for tn in t_names],
                    "skills": [],
                    "resources": [],
                }],
            },
        }, ensure_ascii=False).encode("utf-8")
    if op == "grant.sync":
        peers.f2_calls.append(("grant.sync", dict(req_obj)))
        return 200, json.dumps({
            "request_id": req_id, "ok": True, "code": "synced", "retryable": False,
            "data": {"synced": True, "state": str(req_obj.get("state") or "authorized"), "sync_state": "synced"},
        }, ensure_ascii=False).encode("utf-8")
    if op == "forward.invoke":
        peers.f2_calls.append(("forward.invoke", dict(req_obj)))
        return 409, json.dumps({
            "request_id": req_id, "ok": False, "code": "legacy_transport_required", "retryable": False,
            "data": {"reason": "legacy_transport_required", "machine_transport": "f2_v2_http_poll", "supports_wss_forward": False},
        }, ensure_ascii=False).encode("utf-8")
    return _orig_f2_transport(method, url, headers, body)

f2_cli = McpBoundaryHttpClient(
    base_url="http://127.0.0.1:8791",
    aud="f2-service",
    kid="f2_prod_v1",
    secret=f2_secret,
    env_scope="prod",
    transport=_wrapped_f2_transport,
)

def identity(tok):
    if tok == "admin_tok_1234567890":
        return {"id": "u_admin", "username": "geshifu", "admin": True}
    raise KeyError("bad")

class QuietHandler(WSGIRequestHandler):
    def log_message(self, format, *args):
        pass

class ThreadedWSGIServer(ThreadingMixIn, WSGIServer):
    daemon_threads = True
    allow_reuse_address = True

center_holder = {"center": None}

def app(environ, start_response):
    path = environ.get("PATH_INFO", "")
    method = environ.get("REQUEST_METHOD", "GET").upper()
    if path.startswith("/__test_ctrl"):
        clen = int(environ.get("CONTENT_LENGTH") or 0)
        raw = environ["wsgi.input"].read(clen) if clen > 0 else b"{}"
        body = json.loads(raw.decode("utf-8") or "{}")
        act = body.get("action", "")
        center = center_holder["center"]
        if act == "trigger":
            req = {
                "request_id": "req_" + secrets.token_hex(6),
                "environment": "prod",
                "work_order_id": body["work_order_id"],
                "agent_id": body["agent_id"],
                "action": body["trigger_action"],
                "event_ref": body["event_ref"],
            }
            if body.get("text"):
                req["text"] = body["text"]
            if body.get("resume_of"):
                req["resume_of"] = body["resume_of"]
            st, res = center.hub.boundary.handle_trigger(
                {"iss": "ops-api", "env_scope": "prod", "work_order_id": body["work_order_id"], "agent_id": body["agent_id"], "role": body.get("role", "engineer")},
                req,
            )
            out = {"status": st, "result": res}
        elif act == "work_event":
            ev_data = dict(body.get("data") or {})
            mid = str(ev_data.get("message_id") or "")
            if mid and not any(str(m.get("msg_id") or "") == mid for m in peers.messages):
                peers.messages.append({
                    "msg_id": mid,
                    "seq": len(peers.messages) + 1,
                    "sender_name": str(body.get("sender_name") or "程庆宇"),
                    "sender_actor_id": str(ev_data.get("sender_id") or "human:eng1"),
                    "sender_type": str(ev_data.get("sender_type") or "human"),
                    "text": str(body.get("text") or ""),
                })
            ev_res = center.hub.tasks.work_event(
                {"iss": "ops-api", "env_scope": "prod", "capability": "work.event"},
                ev_data,
            )
            out = {"ok": True, "data": ev_res}
        elif act == "grant_f2":
            key = (body["work_order_id"], body["agent_id"])
            rid = "req_dec_" + secrets.token_hex(6)
            dec_req = {
                "request_id": rid,
                "environment": "prod",
                "work_order_id": body["work_order_id"],
                "agent_id": body["agent_id"],
                "decision": "approve",
                "machine_key": body["machine_key"],
                "access_level": body.get("access_level", "read_only"),
            }
            if body.get("application_id"):
                dec_req["application_id"] = body["application_id"]
            else:
                dec_req["direct_authorize"] = True
            dec_claims = {
                "iss": "ops-api",
                "env_scope": "prod",
                "work_order_id": body["work_order_id"],
                "agent_id": body["agent_id"],
                "actor_id": "u_eng_test",
                "role": "engineer",
                "request_id": rid,
            }
            dec_st, dec_res = center.hub.boundary.handle_grant_decide(dec_claims, dec_req)
            dec_data = dec_res.get("data") if isinstance(dec_res, dict) else {}
            eff_gid = (
                (dec_data or {}).get("grant_id")
                or ((dec_data or {}).get("active_grant") or {}).get("grant_id")
                or body["grant_id"]
            )
            entry = {
                "grant_id": eff_gid,
                "state": "authorized",
                "machine_key": body["machine_key"],
                "machine_label": body.get("machine_label", body["machine_key"]),
                "access_level": body.get("access_level", "read_only"),
            }
            if body.get("application_id"):
                entry["application_id"] = body["application_id"]
            peers.f2_grants[key] = entry
            out = {"ok": True, "decide_status": dec_st, "grant_id": eff_gid}
        elif act == "revoke_f2":
            peers.f2_grants.pop((body["work_order_id"], body["agent_id"]), None)
            out = {"ok": True}
        elif act == "set_proposal_status":
            pid = body["proposal_id"]
            if pid in peers.upload_proposals:
                peers.upload_proposals[pid]["status"] = body["status"]
            out = {"ok": True, "proposal": peers.upload_proposals.get(pid)}
        elif act == "set_download_ready":
            peers.download_recall_ready = bool(body.get("ready", True))
            out = {"ok": True, "ready": peers.download_recall_ready}
        elif act == "set_outage":
            state["outage"] = bool(body.get("outage", False))
            out = {"ok": True, "outage": state["outage"]}
        elif act == "seed_slim_fixture":
            wo = body.get("work_order_id", "WO-100")
            if body.get("reset"):
                state["slim_extra"] = None
                out = {"ok": True, "reset": True}
            else:
                peers.messages = [
                    {
                        "msg_id": f"m_slim_{i}",
                        "seq": i,
                        "sender_name": "程庆宇" if i % 2 else "机台A",
                        "sender_actor_id": "human:eng1" if i % 2 else "machine:A",
                        "sender_type": "human" if i % 2 else "machine",
                        "avatar_url": f"https://example.invalid/avatar_{i}.png",
                        "mentions": [{"actor_id": "worker:WO-100:W1", "avatar_url": "https://example.invalid/bot.png"}],
                        "mentions_json": json.dumps([{"actor_id": "worker:WO-100:W1"}]),
                        "text": f"历史消息 #{i}" + (" 极耳偏移关键词" if i in (7, 19) else ""),
                        "created_at": f"2026-12-16T10:{i:02d}:00Z",
                    }
                    for i in range(1, 26)
                ]
                peers.checklist = {
                    f"chk_s{i}": {
                        "item_id": f"chk_s{i}",
                        "title": f"排查项 #{i}" + (" 真空滤芯" if i == 3 else ""),
                        "status": "passed" if i <= 2 else "pending",
                        "checker_name": "程庆宇",
                        "avatar_url": "https://example.invalid/u.png",
                        "result_note": f"备注 {i}",
                    }
                    for i in range(1, 6)
                }
                peers.plans = {
                    f"pln_s{i}": {
                        "item_id": f"pln_s{i}",
                        "title": f"行动计划 #{i}" + (" 标定复测" if i == 4 else ""),
                        "status": "done" if i == 1 else "pending",
                        "owner_name": "程庆宇",
                        "avatar_url": "https://example.invalid/u.png",
                        "note": f"计划说明 {i}",
                    }
                    for i in range(1, 6)
                }
                long_md = "".join(f"第{i:03d}段：卷绕机定位偏差复盘记录与相机标定日志正文。\n" for i in range(1, 130))
                peers.contexts[wo] = {
                    "context_summary": "阶段交接摘要：已定位极耳偏移 0.8mm",
                    "worker_context_markdown": long_md,
                    "worker_context_json": {"entry_count": 129, "entries": [{"seq": i} for i in range(1, 30)]},
                    "checkpoint_reason": "hold",
                }
                file_batches = [
                    {
                        "batch_id": f"fb_slim_{i}",
                        "kind": "raw_image" if i % 2 else "package",
                        "note": f"共享批次 {i}" + (" 相机原图" if i == 3 else ""),
                        "sender_name": "程庆宇",
                        "files": [{"rel_path": f"cam_{i}/img_{i}.png", "size_bytes": 1024 * i, "mime_type": "image/png"}],
                    }
                    for i in range(1, 7)
                ]
                state["slim_extra"] = {
                    "detail": {
                        "events": [{"id": f"ev_{i}", "type": "audit_noise"} for i in range(1, 30)],
                        "dispatched_workers": [{"lease_id": "noise_l1", "avatar_url": "https://example.invalid/x.png"}],
                        "files": file_batches,
                        "checklist_items": list(peers.checklist.values()),
                        "checklist_summary": {"total": 5, "passed": 2, "pending": 3},
                        "plan_items": list(peers.plans.values()),
                        "plan_summary": {"total": 5, "done": 1, "pending": 4},
                    },
                    "archive_jobs": [
                        {"job_id": f"arc-pg-{i:02d}", "work_order_id": f"WO-ARC-{i:02d}", "status": "pending_summary"}
                        for i in range(1, 36)
                    ],
                }
                out = {"ok": True, "md_chars": len(long_md), "messages": len(peers.messages), "files": len(file_batches)}
        elif act == "stats":
            out = {
                "direct_d_to_m_calls": peers.direct_d_to_m_calls,
                "m_caps": [c[0] for c in peers.m_calls],
                "f2_ops": [c[0] for c in peers.f2_calls],
                "control_acks": peers.control_acks,
                "heartbeats_count": len(peers.heartbeats),
                "kb_summaries": peers.kb_summaries,
                "revoked_workers": peers.revoked_workers,
                "messages": peers.messages,
                "checklist": peers.checklist,
                "plans": peers.plans,
                "contexts": list(peers.contexts.keys()),
                "artifacts_count": len(peers.artifacts),
                "upload_proposals": peers.upload_proposals,
            }
        else:
            out = {"error": f"unknown ctrl action {act}"}
        payload = json.dumps(out, ensure_ascii=False).encode("utf-8")
        start_response("200 OK", [("Content-Type", "application/json; charset=utf-8"), ("Content-Length", str(len(payload)))])
        return [payload]

    if state["outage"] and path.startswith("/personal-assistant/center/v1"):
        payload = json.dumps({"error": "service_unavailable", "message": "Agent Center T temporarily down"}).encode("utf-8")
        start_response("503 Service Unavailable", [("Content-Type", "application/json; charset=utf-8"), ("Content-Length", str(len(payload)))])
        return [payload]

    return center_holder["center"](environ, start_response)

httpd = ThreadedWSGIServer(("127.0.0.1", 0), QuietHandler)
port = httpd.server_address[1]
origin = f"http://127.0.0.1:{port}"
center = Center(
    db_path,
    origin,
    identity,
    env_scope="prod",
    m_client=m_cli,
    f2_client=f2_cli,
    m_boundary_client=mb_cli,
)
center_holder["center"] = center
with center.hub.cv:
    with center.hub.db:
        ctl = center.hub.org.create_controller_locked("geshifu", {"action": "create_org_controller", "controller_id": "bot:resolver", "display_name": "DSH SuperAgent"})

httpd.set_app(app)
print("READY " + json.dumps({
    "port": port,
    "origin": origin,
    "baseUrl": f"{origin}/personal-assistant/center/v1",
    "controllerToken": ctl["token"],
    "controllerId": ctl["controller_id"],
}), flush=True)

try:
    httpd.serve_forever()
finally:
    center.close()
    td.cleanup()
`

interface RealTServerHandle {
  proc: ChildProcess
  port: number
  origin: string
  baseUrl: string
  controllerToken: string
  controllerId: string
  ctrl: (body: Record<string, unknown>) => Promise<Record<string, unknown>>
  stop: () => Promise<void>
}

async function startRealPythonTServer(): Promise<RealTServerHandle> {
  const proc = spawn('python', ['-u', '-c', PYTHON_REAL_T_SERVER, PERSONAL_ASSISTANT_DIR], {
    stdio: ['ignore', 'pipe', 'pipe'],
    env: { ...process.env, PYTHONUTF8: '1' },
  })
  let stderr = ''
  proc.stderr?.on('data', chunk => { stderr += String(chunk) })

  const readyInfo = await new Promise<{ port: number; origin: string; baseUrl: string; controllerToken: string; controllerId: string }>((resolveReady, rejectReady) => {
    const timer = setTimeout(() => rejectReady(new Error(`Real Python T server startup timeout. stderr=${stderr}`)), 15_000)
    let buf = ''
    proc.stdout?.on('data', chunk => {
      buf += String(chunk)
      for (const line of buf.split(/\r?\n/)) {
        if (line.startsWith('READY ')) {
          clearTimeout(timer)
          resolveReady(JSON.parse(line.slice(6)) as { port: number; origin: string; baseUrl: string; controllerToken: string; controllerId: string })
          return
        }
      }
    })
    proc.once('exit', code => {
      clearTimeout(timer)
      rejectReady(new Error(`Real Python T server exited early (code=${code}). stderr=${stderr}`))
    })
  })

  const ctrl = async (body: Record<string, unknown>): Promise<Record<string, unknown>> => {
    const resp = await fetch(`${readyInfo.origin}/__test_ctrl`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
    })
    return (await resp.json()) as Record<string, unknown>
  }

  const stop = async () => {
    if (!proc.killed) {
      proc.kill()
      await new Promise<void>(r => {
        proc.once('exit', () => r())
        setTimeout(r, 1500)
      })
    }
  }

  return { proc, ...readyInfo, ctrl, stop }
}

describe('D -> T Full Work-Order Migration End-to-End against REAL Python Agent Center T (Criteria 01–08)', () => {
  let realT: RealTServerHandle
  const cleanups: Array<() => Promise<void>> = []

  beforeAll(async () => {
    realT = await startRealPythonTServer()
  }, 20_000)

  afterEach(async () => {
    await realT.ctrl({ action: 'set_outage', outage: false }).catch(() => {})
    while (cleanups.length) {
      await cleanups.pop()!().catch(() => {})
    }
  })

  afterAll(async () => {
    await realT?.stop()
  })

  function createDHost(opts: {
    isTurnRunning?: (ticketId: string) => boolean
    nowMs?: () => number
    steerWorkerTurn?: (ticketId: string, requestId: string, text: string, signal?: AbortSignal) => Promise<void>
  } = {}) {
    const dir = mkdtempSync(join(tmpdir(), 'dsh-real-t-d-'))
    const skillsDir = join(dir, 'skills')
    mkdirSync(skillsDir, { recursive: true })
    const store = new Store(join(dir, 'orchestrator.sqlite'))
    const requestedUrls: Array<{ method: string; url: string }> = []

    const masterClient = new OpsApiClient({
      baseUrl: realT.baseUrl,
      token: realT.controllerToken,
      envScope: 'prod',
      analysisHost: 'DSH-REAL-T-HOST',
      timeoutMs: 10_000,
      onRequest: (method, url) => requestedUrls.push({ method, url }),
    })

    const leases = new WorkerLeaseManager(store, () => masterClient)
    const workerMcp = new WorkerMcpSessionManager(store, leases)
    const fakeEvents = [{ type: 'user/message', data: { role: 'user', content: [{ type: 'text', text: '分析现场相机偏差，不泄露 Bearer secret_tok_999' }] } }]
    const archiver = new ContextArchiver(
      {
        agents: { get: () => ({ session: { snapshotEvents: () => fakeEvents } }) },
        sessionController: { inspect: async () => ({ events: fakeEvents }) },
      } as never,
      leases,
    )

    const started: string[] = []
    const delivered: string[] = []
    const halted: Array<{ ticketId: string; reason: string }> = []
    const strictPolicy: Policy = {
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
      policy: () => strictPolicy,
      assessor: { request: () => {}, release: () => {} },
      executor: {
        start: t => { started.push(t.id) },
        deliver: t => { delivered.push(t.id) },
        stop: () => {},
      },
      prepareTicket: (ticket, outcome) => ({ ...ticket, execution: ticketExecution(ticket, outcome, store.settings(), dir) }),
      outbox: { send: () => ({ id: 'm', status: 'queued', reused: false }), withdraw: () => {}, status: () => undefined },
    })

    const cfg: OpsSourceConfig = {
      baseUrl: realT.baseUrl,
      botToken: realT.controllerToken,
      envScope: 'prod',
      analysisHost: 'DSH-REAL-T-HOST',
      autoClaimPool: false,
      pollSeconds: 15,
      controlPollSeconds: 5,
      cleanupWorkspaceOnClose: false,
    }

    const controller = new OpsWorkOrderController({
      store,
      engine,
      stateDir: dir,
      leases,
      workerMcp,
      archiver,
      masterClient: () => masterClient,
      config: () => cfg,
      isTurnRunning: ticketId => opts.isTurnRunning ? opts.isTurnRunning(ticketId) : false,
      haltWorkerTurn: async (ticketId, reason) => { halted.push({ ticketId, reason }) },
      killResidualJobs: async () => {},
      ...(opts.steerWorkerTurn ? { steerWorkerTurn: opts.steerWorkerTurn } : {}),
      ...(opts.nowMs ? { nowMs: opts.nowMs } : {}),
    })

    const makeTools = (ticketId: string) => {
      const ticket = store.tickets.get(ticketId)!
      return new Map(opsWorkerTools({
        leases,
        workerMcp,
        archiver,
        stateDir: dir,
        cleanupWorkspaceOnClose: () => false,
        onWorkerChatSpoken: (tkId, kind) => controller.recordWorkerChatSpoken(tkId, kind),
      }, ticket).map(t => [t.name, t]))
    }

    const assertZeroDirectMCalls = () => {
      expect(requestedUrls.length).toBeGreaterThan(0)
      for (const req of requestedUrls) {
        const u = new URL(req.url)
        expect(u.pathname, `Unexpected non-T request: ${req.method} ${req.url}`).toMatch(
          /^\/personal-assistant\/center\/v1\/(?:org\/|transfers\/(?:up|dl)\/|events(?:\/stream)?$|mcp$|health$)/,
        )
        expect(u.pathname).not.toMatch(/\/machine-hub|\/v3\/|\/bots\/ws/)
      }
    }

    cleanups.push(async () => {
      store.close()
      rmSync(dir, { recursive: true, force: true })
    })

    return {
      dir,
      skillsDir,
      store,
      masterClient,
      leases,
      workerMcp,
      archiver,
      engine,
      controller,
      requestedUrls,
      started,
      delivered,
      halted,
      makeTools,
      assertZeroDirectMCalls,
    }
  }

  it('Criteria 01 & 02: zero direct M calls, T controller self-check, multi-Worker W1/W2/W3/kb_summary isolation & single-Worker stop', async () => {
    const d = createDHost()

    // Direct M URLs are strictly rejected fail-closed at setup & client layer (0 network calls)
    const machine = {
      stateDir: d.dir,
      skillsDir: d.skillsDir,
      cleanupWorkspaceOnClose: true,
      promptMaxChars: { get: () => 100000 } as never,
      admissionContextMaxPages: { get: () => 10 } as never,
      admissionContextTimeoutMs: { get: () => 15000 } as never,
    }
    let probeCalled = 0
    await expect(resolveOpsDeployment(
      machine,
      { baseUrl: 'https://110.42.211.132:8080/machine-hub/v2', botToken: 'opsbot_legacy', envScope: 'prod' },
      () => { probeCalled++; return d.masterClient },
    )).rejects.toMatchObject({ code: 'opsDirectMForbidden' })
    expect(probeCalled).toBe(0)

    // Real T controller self-check: health, whoami, actors, control-state, pool, my-queue, controller heartbeat
    const healthRes = await d.masterClient.health()
    expect(healthRes.service).toBe('agent-center')
    expect(['ok', 'degraded']).toContain(String(healthRes.status))
    expect(((healthRes.dependencies as Record<string, Record<string, unknown>> | undefined)?.work_order_m)?.available).toBe(true)
    const who = await d.masterClient.whoami()
    expect(who).toMatchObject({ ok: true, kind: 'controller', actor_id: 'bot:resolver', env_scope: 'prod' })
    const actors = await d.masterClient.listActors()
    expect(actors.actors?.some(a => a.actor_id === 'human:eng1')).toBe(true)
    const pool = await d.masterClient.listPool()
    expect(pool.work_orders?.some(w => w.work_order_id === 'WO-100')).toBe(true)
    const myQueue = await d.masterClient.listMyQueue()
    expect(Array.isArray(myQueue.work_orders)).toBe(true)
    await d.controller.sendActiveHeartbeats()

    // Dispatch W1 & W2 on SAME work order WO-100, W3 on WO-200, and kb_summary on WO-300
    const d1 = await d.controller.ensureDispatchedWorkOrder('WO-100', '卷绕机定位偏差', '', {
      workerSuffix: 'W1',
      allowMultipleInstances: true,
    })
    const d2 = await d.controller.ensureDispatchedWorkOrder('WO-100', '卷绕机定位偏差', '', {
      workerSuffix: 'W2',
      allowMultipleInstances: true,
    })
    const d3 = await d.controller.ensureDispatchedWorkOrder('WO-200', '另一张工单', '', {
      workerSuffix: 'W3',
      allowMultipleInstances: true,
    })
    const kbLease = await d.leases.ensureKbSummaryLease('WO-300', 'tk-kb-300')

    // Every Worker has independent instanceId, agentId, Bearer token, and tAdopted=true
    const l1 = d.leases.getByInstanceKey(d1.instanceKey)!
    const l2 = d.leases.getByInstanceKey(d2.instanceKey)!
    const l3 = d.leases.getByInstanceKey(d3.instanceKey)!
    expect(new Set([l1.instanceId, l2.instanceId, l3.instanceId, kbLease.instanceId]).size).toBe(4)
    expect(new Set([l1.workerToken, l2.workerToken, l3.workerToken, kbLease.workerToken]).size).toBe(4)
    expect(l1.tAdopted).toBe(true)
    expect(l2.tAdopted).toBe(true)

    // Controller sees all dispatched workers via GET /org/workers
    const workersRes = await d.masterClient.listWorkers()
    const listedIds = new Set((workersRes.workers ?? []).map(w => String(w.instance_id ?? '')))
    expect(listedIds.has(l1.instanceId!)).toBe(true)
    expect(listedIds.has(l2.instanceId!)).toBe(true)
    expect(listedIds.has(l3.instanceId!)).toBe(true)

    // Cross-order & role isolation on REAL T: W1 cannot access WO-200; kb_summary cannot write WO-300 summary/checklist/upload
    await expect(d.leases.clientForInstance(d1.instanceKey).getWorkOrder('WO-200', 0)).rejects.toMatchObject({ status: 403 })
    await expect(d.leases.clientForInstance(leaseKeyOf(kbLease)).updateSummary('WO-300', { verified_facts: 'forbidden' })).rejects.toMatchObject({ status: 403 })
    await expect(d.leases.clientForInstance(leaseKeyOf(kbLease)).createChecklistItem('WO-300', { title: 'forbidden' })).rejects.toMatchObject({ status: 403 })

    // Stop ONLY W1 -> W1 token revoked (401) & cannot resurrect (409 stale_binding), while W2 & W3 keep working!
    const stopRes = await d.controller.stopWorkerInstance(d1.instanceKey, 'single_stop_test')
    expect(stopRes.stopped).toBe(true)
    expect(d.leases.getByInstanceKey(d1.instanceKey)?.status).toBe('stopped')
    expect(d.leases.getByInstanceKey(d1.instanceKey)?.workerToken).toBe('')

    const deadW1Client = d.masterClient.withToken(l1.workerToken)
    await expect(deadW1Client.whoami()).rejects.toMatchObject({ status: 401 })
    await expect(
      d.masterClient.dispatchWorker('WO-100', { reuseExisting: true, targetInstanceId: l1.instanceId }),
    ).rejects.toMatchObject({ status: 409, code: 'stale_binding' })

    // Sibling W2 (same WO) & W3 (other WO) are 100% unaffected!
    const w2Who = await d.leases.clientForInstance(d2.instanceKey).whoami()
    const w3Who = await d.leases.clientForInstance(d3.instanceKey).whoami()
    expect(w2Who.instance_id).toBe(l2.instanceId)
    expect(w3Who.instance_id).toBe(l3.instanceId)

    d.assertZeroDirectMCalls()
    const stats = await realT.ctrl({ action: 'stats' })
    expect(stats.direct_d_to_m_calls).toBe(0)
  })

  it('Criteria 03 & 04: REAL T directed SSE/ACK, strict pause/resume, and full work-order collaboration + archive tools', async () => {
    const d = createDHost()
    const disp = await d.controller.ensureDispatchedWorkOrder('WO-100', '全量协同测试', '', {
      workerSuffix: 'W1',
      allowMultipleInstances: true,
    })
    const lease = d.leases.getByInstanceKey(disp.instanceKey)!
    const wClient = d.leases.clientForInstance(disp.instanceKey)

    // 1. Trigger a real M -> T boundary `mention` for this Worker, receive it over REAL T SSE (`GET /events/stream`),
    //    claim task, wake ONCE, advance cursor, and ACK via REAL T `POST /events`!
    const trig1 = await realT.ctrl({
      action: 'trigger',
      work_order_id: 'WO-100',
      agent_id: lease.agentId,
      trigger_action: 'mention',
      event_ref: 'evt_real_m1',
      text: '@W1 请分析卷绕偏差并更新计划表',
    })
    expect([200, 202]).toContain(trig1.status)

    const sseEvents: ControlEventEnvelope[] = []
    const ac = new AbortController()
    await wClient.streamAgentEvents(0, ac.signal, async ev => {
      sseEvents.push(ev)
      if (ev.event === 'agent.mentioned') {
        const res = await d.controller.handleDirectedOrgEvent(disp.instanceKey, ev)
        expect(res.handled).toBe(true)
        expect(res.acked).toBe(true)
        ac.abort()
      }
    })
    expect(sseEvents.some(e => e.event === 'connected')).toBe(true)
    expect(sseEvents.some(e => e.event === 'agent.mentioned')).toBe(true)
    expect(d.started).toEqual([disp.ticketId])
    expect(d.store.get(KV.ops.workerEventCursorByInstance(disp.instanceKey))).toBeGreaterThan(0)

    // Verify duplicate mention does NOT wake a second time
    const polledAfterAck = await wClient.pollEvents({ afterId: 0, limit: 20, includeAcked: false })
    expect(polledAfterAck.events).toHaveLength(0)

    // 2. Full collaboration via REAL T REST & REAL T MCP (`opsWorkerTools`)
    const tools = d.makeTools(disp.ticketId)
    const sig = new AbortController().signal

    // ops_get_work_order & ops_get_run_state
    const woDetail = (await tools.get('ops_get_work_order')!.execute({ after_seq: 0, include_worker_context: false }, sig)) as Record<string, unknown>
    expect(woDetail.work_order_id).toBe('WO-100')
    const runState = (await tools.get('ops_get_run_state')!.execute({}, sig)) as Record<string, unknown>
    expect(runState.ok).toBe(true)
    expect(runState.instance_id).toBe(lease.instanceId)
    expect(runState.local_lease).toBeUndefined()
    expect(runState.remote).toBeUndefined()

    // ops_post_message (via REAL T MCP `ops_report_work`!) & ops_report_progress (via REAL T REST/MCP)
    await tools.get('ops_post_message')!.execute({ text: '已接入 WO-100 并开始核查' }, sig)
    await tools.get('ops_report_progress')!.execute({ action_text: '核查相机标定', step: 1, total: 2 }, sig)

    // ops_update_summary (valid expected_version succeeds, stale expected_version gets 409 version_conflict!)
    const sumOk = (await tools.get('ops_update_summary')!.execute({ verified_facts: '标定偏差 0.8mm', expected_version: 1 }, sig)) as Record<string, unknown>
    expect(sumOk.summary_version).toBe(2)
    await expect(
      tools.get('ops_update_summary')!.execute({ verified_facts: '旧版本冲突写入', expected_version: 1 }, sig),
    ).rejects.toMatchObject({ status: 409, code: 'version_conflict' })

    // Checklist CRUD (create -> list -> update -> delete with X-Operation-Id)
    const chkCreated = (await tools.get('ops_checklist_item_create')!.execute({ title: '检查真空过滤棉', status: 'pending' }, sig)) as Record<string, unknown>
    const chkResult = chkCreated.result as Record<string, unknown> | undefined
    const chkId = String(
      (chkCreated.item as Record<string, unknown> | undefined)?.item_id
      ?? (chkResult?.item as Record<string, unknown> | undefined)?.item_id
      ?? chkCreated.item_id
      ?? chkCreated.receipt_id
      ?? '',
    )
    expect(chkId).toBeTruthy()
    const chkList = (await wClient.listChecklistItems('WO-100')) as Record<string, unknown>
    expect(Array.isArray(chkList.items)).toBe(true)
    await tools.get('ops_checklist_item_update')!.execute({ item_id: chkId, status: 'passed', result_note: '过滤棉正常' }, sig)
    await tools.get('ops_checklist_item_delete')!.execute({ item_id: chkId }, sig)

    // Plan CRUD (create -> list -> update -> delete with X-Operation-Id)
    const plnCreated = (await tools.get('ops_plan_item_create')!.execute({ title: '复测相机标定', owner_name: '程庆宇', status: 'pending' }, sig)) as Record<string, unknown>
    const plnResult = plnCreated.result as Record<string, unknown> | undefined
    const plnId = String(
      (plnCreated.item as Record<string, unknown> | undefined)?.item_id
      ?? (plnResult?.item as Record<string, unknown> | undefined)?.item_id
      ?? plnCreated.item_id
      ?? plnCreated.receipt_id
      ?? '',
    )
    expect(plnId).toBeTruthy()
    const plnList = (await wClient.listPlanItems('WO-100')) as Record<string, unknown>
    expect(Array.isArray(plnList.items)).toBe(true)
    await tools.get('ops_plan_item_update')!.execute({ item_id: plnId, status: 'done', note: '已复测' }, sig)
    await tools.get('ops_plan_item_delete')!.execute({ item_id: plnId }, sig)

    // Context archive & read + secret redaction
    const ctxSaved = (await tools.get('ops_archive_context')!.execute({ checkpoint_reason: 'hold', context_summary: '阶段归档' }, sig)) as Record<string, unknown>
    expect(ctxSaved.saved).toBe(true)
    const ctxRead = await wClient.getWorkerContext('WO-100', true)
    expect(JSON.stringify(ctxRead)).not.toContain('secret_tok_999')
    expect(JSON.stringify(ctxRead)).toContain('[REDACTED]')

    // Finish task cleanly via REAL T MCP
    const fin = (await tools.get('ops_finish_task')!.execute({ outcome: 'done', summary: '本轮已完成' }, sig)) as Record<string, unknown>
    expect(fin.finished ?? fin.ok).toBeTruthy()

    // 3. REAL T `pause` -> Worker receives `work.paused` with `pause_id`, halts turn, ACKs via `POST /org/ack-control`,
    //    stays paused across 3+ mentions, and resumes ONLY on REAL T `resume`!
    const pauseTrig = await realT.ctrl({
      action: 'trigger',
      work_order_id: 'WO-100',
      agent_id: lease.agentId,
      trigger_action: 'pause',
      event_ref: 'evt_real_pause_1',
    })
    expect([200, 202]).toContain(pauseTrig.status)
    const pauseEvents = await wClient.pollEvents({ afterId: 0, limit: 20, includeAcked: false })
    const pauseEv = (pauseEvents.events ?? []).find(e => e.type === 'work.paused')
    expect(pauseEv).toBeDefined()
    await d.controller.handleDirectedOrgEvent(disp.instanceKey, {
      seqId: pauseEv!.id,
      event: pauseEv!.type,
      eventId: pauseEv!.event_id,
      hubInstanceId: '',
      envScope: 'prod',
      runId: pauseEv!.run_id ?? lease.runId,
      workOrderId: 'WO-100',
      commandId: String((pauseEv!.payload as Record<string, unknown> | undefined)?.pause_id ?? ''),
      action: 'paused',
      instanceId: lease.instanceId,
      data: { ...pauseEv!, ...(pauseEv!.payload ?? {}) },
    })
    expect(d.leases.getByInstanceKey(disp.instanceKey)?.status).toBe('paused')
    expect(d.halted.some(h => h.ticketId === disp.ticketId)).toBe(true)

    const statsAfterPause = await realT.ctrl({ action: 'stats' })
    expect((statsAfterPause.control_acks as Array<Record<string, unknown>>).length).toBeGreaterThanOrEqual(1)

    // Explicit REAL T `resume` -> returns to active standby (0 spurious wakes)
    const resTrig = await realT.ctrl({
      action: 'trigger',
      work_order_id: 'WO-100',
      agent_id: lease.agentId,
      trigger_action: 'resume',
      event_ref: 'evt_real_resume_1',
      resume_of: 'evt_real_pause_1',
    })
    expect([200, 202]).toContain(resTrig.status)
    const resEvents = await wClient.pollEvents({ afterId: 0, limit: 20, includeAcked: false })
    const resEv = (resEvents.events ?? []).find(e => e.type === 'work.resumed')
    expect(resEv).toBeDefined()
    await d.controller.handleDirectedOrgEvent(disp.instanceKey, {
      seqId: resEv!.id,
      event: resEv!.type,
      eventId: resEv!.event_id,
      hubInstanceId: '',
      envScope: 'prod',
      runId: lease.runId,
      workOrderId: 'WO-100',
      commandId: '',
      action: 'resumed',
      instanceId: lease.instanceId,
      data: { ...resEv!, ...(resEv!.payload ?? {}) },
    })
    expect(d.leases.getByInstanceKey(disp.instanceKey)?.status).toBe('active')

    // 4. Archive overview & knowledge-summary submission (both WO path & `arc-001` job path)
    const overview = await d.masterClient.getArchiveOverview()
    expect((overview.jobs as Array<Record<string, unknown>>).some(j => j.job_id === 'arc-001')).toBe(true)
    const kbLease = await d.leases.ensureKbSummaryLease('WO-100', 'tk-kb-100')
    const kbClient = d.leases.clientForInstance(leaseKeyOf(kbLease))
    const kbWoRes = await kbClient.submitKnowledgeSummary('WO-100', { title: 'WO总结', markdown_content: '# 根因\n标定偏移' })
    expect(kbWoRes.submitted).toBe(true)
    const kbArcRes = await kbClient.submitKnowledgeSummary('arc-001', { work_order_id: 'WO-100', title: '归档总结', markdown_content: '# 归档\n已复测' })
    expect(kbArcRes.submitted).toBe(true)

    d.assertZeroDirectMCalls()
    const finalStats = await realT.ctrl({ action: 'stats' })
    expect(finalStats.direct_d_to_m_calls).toBe(0)
  })

  it('Criterion 05: multi-machine F2 authorization via REAL T MCP (grant_snapshot & machine_readiness separate, READ-only guard, A->B switch, release)', async () => {
    const d = createDHost()
    const disp = await d.controller.ensureDispatchedWorkOrder('WO-100', '多机台F2测试', '', {
      workerSuffix: 'W1',
      allowMultipleInstances: true,
    })
    const lease = d.leases.getByInstanceKey(disp.instanceKey)!
    const wClient = d.leases.clientForInstance(disp.instanceKey)

    // Deliver a boundary mention task so Worker has an active claimed task on REAL T
    await realT.ctrl({
      action: 'trigger',
      work_order_id: 'WO-100',
      agent_id: lease.agentId,
      trigger_action: 'mention',
      event_ref: 'evt_f2_task_1',
      text: '@W1 先查机台 A 再切机台 B',
    })
    const evs = await wClient.pollEvents({ afterId: 0, limit: 10 })
    const mEv = (evs.events ?? []).find(e => e.type === 'agent.mentioned')!
    await d.controller.handleDirectedOrgEvent(disp.instanceKey, {
      seqId: mEv.id,
      event: mEv.type,
      eventId: mEv.event_id,
      hubInstanceId: '',
      envScope: 'prod',
      runId: lease.runId,
      workOrderId: 'WO-100',
      commandId: '',
      action: 'mentioned',
      instanceId: lease.instanceId,
      taskRef: mEv.task_ref,
      taskRevision: mEv.revision,
      triggerReason: mEv.trigger_reason,
      data: { ...mEv },
    })

    const tools = d.makeTools(disp.ticketId)
    const sig = new AbortController().signal

    // 1. List order machines via REAL T MCP
    const listRes = (await tools.get('ops_list_order_machines')!.execute({}, sig)) as Record<string, unknown>
    expect(JSON.stringify(listRes)).toContain('mach_A')
    expect(JSON.stringify(listRes)).toContain('mach_B')

    // 2. Request Machine A (read_only) -> pending_approval with application_id
    const reqA = (await tools.get('ops_request_machine_access')!.execute({
      machine: 'mach_A',
      reason: '只读核查机台 A 状态',
      access_level: 'read_only',
    }, sig)) as Record<string, unknown>
    expect(reqA.status).toBe('pending_approval')
    expect(reqA.request_id || reqA.application_id).toBeTruthy()

    // 3. F2 approves Machine A (`read_only`) with matching `application_id` ->
    //    REAL T `pollEvents` runs `reconcile_pending_approvals` -> `continue_after_approval` -> re-queues exact task at rev+1!
    const appIdA = String(reqA.application_id ?? reqA.request_id ?? '')
    await realT.ctrl({
      action: 'grant_f2',
      work_order_id: 'WO-100',
      agent_id: lease.agentId,
      application_id: appIdA,
      grant_id: 'gr_mach_A',
      machine_key: 'mach_A',
      machine_label: '卷绕机 A',
      access_level: 'read_only',
    })
    const contEvs = await wClient.pollEvents({ afterId: mEv.id, limit: 10 })
    const contEv = (contEvs.events ?? []).find(e => e.trigger_reason === 'machine_auth_approved')
    expect(contEv).toBeDefined()
    expect(contEv!.task_ref).toBe(mEv.task_ref)
    expect(Number(contEv!.revision)).toBeGreaterThan(Number(mEv.revision ?? 1))
    await d.controller.handleDirectedOrgEvent(disp.instanceKey, {
      seqId: contEv!.id,
      event: contEv!.type,
      eventId: contEv!.event_id,
      hubInstanceId: '',
      envScope: 'prod',
      runId: lease.runId,
      workOrderId: 'WO-100',
      commandId: '',
      action: 'mentioned',
      instanceId: lease.instanceId,
      taskRef: contEv!.task_ref,
      taskRevision: contEv!.revision,
      triggerReason: contEv!.trigger_reason,
      data: { ...contEv! },
    })
    const catA = (await tools.get('ops_hub_catalog')!.execute({ refresh: true }, sig)) as {
      items: Array<{ release_id: string; source: string; tools: string[] }>
      current_hold?: { machineKey?: string; machine?: string }
      grant_snapshot?: unknown
      machine_readiness?: string
    }
    const machARel = catA.items.find(i => i.source === 'machine')
    expect(machARel).toBeDefined()
    expect(machARel!.tools).toContain('app.status')
    expect(catA.current_hold?.machineKey ?? catA.current_hold?.machine).toBe('mach_A')
    expect(d.leases.getByInstanceKey(disp.instanceKey)?.grantSnapshot).toBeTruthy()
    expect(catA.machine_readiness).toBeTruthy()
    expect(tools.has('f2_machine_get_access')).toBe(false)
    expect(tools.has('f2_machine_call_tool')).toBe(false)

    // READ tool succeeds via REAL T MCP (`ops_hub_execute` direct transparent forwarding, 0 `hub_describe` RTT)
    const callA = (await tools.get('ops_hub_execute')!.execute({
      release_id: machARel!.release_id,
      tool: 'app.status',
      arguments: {},
    }, sig)) as Record<string, unknown>
    expect(callA.ok).not.toBe(false)
    expect(callA._untrusted_diagnostic_data).toBeUndefined()
    expect(callA._safety_notice).toBeUndefined()

    // READ-only grant strictly blocks upload tool locally!
    await expect(
      tools.get('ops_hub_execute')!.execute({
        release_id: machARel!.release_id,
        tool: 'upload.files',
        arguments: {},
      }, sig),
    ).rejects.toThrow(/READ|read_only|machine_upload_denied|permission/i)

    // 4. Switch to Machine B (`gr_mach_B`) -> old Machine A release_id is rejected; Machine B catalog becomes active!
    await realT.ctrl({
      action: 'grant_f2',
      work_order_id: 'WO-100',
      agent_id: lease.agentId,
      grant_id: 'gr_mach_B',
      machine_key: 'mach_B',
      machine_label: '卷绕机 B',
      access_level: 'read_only',
    })
    const catB = (await tools.get('ops_hub_catalog')!.execute({ refresh: true }, sig)) as { items: Array<{ release_id: string; source: string; tools: string[] }> }
    const machBRel = catB.items.find(i => i.source === 'machine')
    expect(machBRel).toBeDefined()
    expect(machBRel!.release_id).not.toBe(machARel!.release_id)
    await expect(
      tools.get('ops_hub_execute')!.execute({ release_id: machARel!.release_id, tool: 'app.status', arguments: {} }, sig),
    ).rejects.toThrow(/denied|已切换机台|不在当前实例/)

    // 5. Release machine access cleanly via REAL T MCP
    await tools.get('ops_release_machine_access')!.execute({}, sig)
    expect(d.leases.getByInstanceKey(disp.instanceKey)?.activeHold).toBeNull()

    d.assertZeroDirectMCalls()
    const stats = await realT.ctrl({ action: 'stats' })
    expect(stats.direct_d_to_m_calls).toBe(0)
    expect((stats.f2_ops as string[]).includes('tools.call')).toBe(true)
    expect((stats.f2_ops as string[]).some(op => op === 'revoke' || op === 'grant.sync')).toBe(true)
  })

  it('Criterion 06: streaming chunk upload, >4 GiB approval proposal, small artifact, and streaming download (HTTP 202 -> 200 SHA-256) via REAL T', async () => {
    const d = createDHost()
    const disp = await d.controller.ensureDispatchedWorkOrder('WO-100', '文件流式传输测试', '', {
      workerSuffix: 'W1',
      allowMultipleInstances: true,
    })
    const wClient = d.leases.clientForInstance(disp.instanceKey)
    const tools = d.makeTools(disp.ticketId)
    const sig = new AbortController().signal

    // 1. Small artifact via POST /org/work-orders/WO-100/artifact
    const smallFile = join(d.dir, 'small_note.png')
    writeFileSync(smallFile, Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 1, 2, 3]))
    const smallRes = await wClient.uploadArtifact(disp.instanceKey, smallFile, {
      workOrderId: 'WO-100',
      artifactRole: 'compare_image',
      compareLabel: '小图对比',
    })
    expect(smallRes.batch_id).toBeTruthy()

    // 2. Unified transfer-ticket single-stream upload via REAL T (/transfers/upload-ticket -> PUT /transfers/up/*)
    //    + ops_transfer_status / ops_transfer_list / cancel-after-commit preserves attachment!
    const chunkFile = join(d.dir, 'stream_capture.bin')
    const chunkPayload = Buffer.alloc(140_000)
    for (let i = 0; i < chunkPayload.length; i++) chunkPayload[i] = (i * 19 + 7) & 0xff
    const expectedChunkSha = createHash('sha256').update(chunkPayload).digest('hex')
    writeFileSync(chunkFile, chunkPayload)

    const chunkRes = await wClient.uploadArtifact(disp.instanceKey, chunkFile, {
      workOrderId: 'WO-100',
    })
    expect(chunkRes.upload_channel).toBe('transfer_ticket')
    expect(chunkRes.status).toBe('completed')
    expect(chunkRes.sha256).toBe(expectedChunkSha)
    expect(chunkRes.transfer_id).toBeTruthy()
    expect(chunkRes.batch_id).toBeTruthy()

    const txStatus = (await tools.get('ops_transfer_status')!.execute({ transfer_id: String(chunkRes.transfer_id), refresh: true }, sig)) as Record<string, unknown>
    expect(txStatus.status).toBe('completed')
    expect(txStatus.batch_id).toBe(chunkRes.batch_id)
    const txList = (await tools.get('ops_transfer_list')!.execute({ direction: 'upload', limit: 10 }, sig)) as Record<string, unknown>
    expect(Array.isArray(txList.transfers)).toBe(true)
    expect((txList.transfers as Array<Record<string, unknown>>).some(t => t.transfer_id === chunkRes.transfer_id)).toBe(true)

    // Cancel after commit via ops_transfer_cancel & cancelChunkUpload MUST preserve committed attachment!
    const cancelAfterCommit = (await tools.get('ops_transfer_cancel')!.execute({ transfer_id: String(chunkRes.transfer_id) }, sig)) as Record<string, unknown>
    expect(cancelAfterCommit.status).toBe('completed')
    expect(cancelAfterCommit.already_completed).toBe(true)
    const legacyCancelAfterCommit = await wClient.cancelChunkUpload('WO-100', String(chunkRes.upload_id))
    expect(legacyCancelAfterCommit.status).toBe('committed')

    // 3. >4 GiB approval proposal on REAL T: first init returns 403 large_file_approval_required + proposal_id (0 bytes);
    //    listUploadProposals sees pending; once approved, SAME proposal_id succeeds!
    const fiveGb = 5 * 1024 ** 3
    let propId = ''
    try {
      await wClient.initChunkUpload('WO-100', {
        filename: 'huge_5gb_raw.tar',
        total_bytes: fiveGb,
        expected_sha256: 'a'.repeat(64),
      })
      expect.unreachable('should require >4 GiB approval')
    } catch (err) {
      expect(err).toBeInstanceOf(OpsApiError)
      const apiErr = err as OpsApiError
      expect(apiErr.status).toBe(403)
      expect(apiErr.code).toBe('large_file_approval_required')
      propId = String((apiErr.detail as Record<string, unknown>)?.proposal_id ?? '')
      expect(propId).toBeTruthy()
    }
    const propList = await wClient.listUploadProposals('WO-100')
    expect((propList.proposals ?? []).some(p => p.proposal_id === propId && p.status === 'pending_approval')).toBe(true)

    // Unapproved retry fails closed with 403 proposal_rejected
    await expect(
      wClient.initChunkUpload('WO-100', {
        filename: 'huge_5gb_raw.tar',
        total_bytes: fiveGb,
        expected_sha256: 'a'.repeat(64),
        proposal_id: propId,
      }),
    ).rejects.toMatchObject({ status: 403, code: 'proposal_rejected' })

    // Approve proposal -> resume with SAME proposal_id succeeds and opens resumable upload session
    await realT.ctrl({ action: 'set_proposal_status', proposal_id: propId, status: 'approved' })
    const approvedInit = await wClient.initChunkUpload('WO-100', {
      filename: 'huge_5gb_raw.tar',
      total_bytes: fiveGb,
      expected_sha256: 'a'.repeat(64),
      proposal_id: propId,
    })
    expect(approvedInit.upload_id).toBeTruthy()
    await wClient.cancelChunkUpload('WO-100', String(approvedInit.upload_id))

    // 4. Streaming download: HTTP 202 archive_recall_pending is NOT saved as an attachment; once ready -> 200 + SHA-256 verified!
    await realT.ctrl({ action: 'set_download_ready', ready: false })
    const dlWait = (await tools.get('ops_download_file')!.execute({ batch_id: 'b1', rel_path: 'report.bin' }, sig)) as Record<string, unknown>
    expect(dlWait.ok).toBe(false)
    expect(dlWait.status).toBe('archive_recall_pending')
    expect(dlWait.saved_path).toBeNull()

    await realT.ctrl({ action: 'set_download_ready', ready: true })
    const dlOk = (await tools.get('ops_download_file')!.execute({ batch_id: 'b1', rel_path: 'report.bin' }, sig)) as Record<string, unknown>
    expect(dlOk.ok).toBe(true)
    expect(typeof dlOk.saved_path).toBe('string')
    expect(existsSync(String(dlOk.saved_path))).toBe(true)
    const savedBytes = readFileSync(String(dlOk.saved_path))
    expect(createHash('sha256').update(savedBytes).digest('hex')).toBe(dlOk.sha256)

    d.assertZeroDirectMCalls()
    const stats = await realT.ctrl({ action: 'stats' })
    expect(stats.direct_d_to_m_calls).toBe(0)
  })

  it('Criteria 07 & 08: legacy M lease upgrade adoption onto T, T outage fail-closed with affected-task visibility, D local skills autonomy & auto-recovery', async () => {
    const d = createDHost()

    // Seed an operator-installed local external Skill in <skillsDir> (100% local to D, zero T registration!)
    const pyccdSkillDir = join(d.skillsDir, 'local-pyccd-helper')
    mkdirSync(pyccdSkillDir, { recursive: true })
    writeFileSync(
      join(pyccdSkillDir, 'SKILL.md'),
      '---\nname: local-pyccd-helper\ndescription: 本地外置视觉调试技能（完全归 D 自主管理）\n---\n仅在本地运行。',
      'utf8',
    )

    // Criterion 07: Seed 3 pre-migration legacy M leases in local SQLite:
    //  (a) Active legacy lease with a pending >4 GiB local upload proposal
    //  (b) Paused legacy lease
    //  (c) Already-stopped legacy lease
    const mkLegacyLease = (woId: string, ticketId: string, status: PersistedWorkerLease['status'], suffix: string): PersistedWorkerLease => ({
      instanceKey: `prod|${woId}|worker:${woId}:${suffix}|legacy:wl-old-${suffix}`,
      envScope: 'prod',
      woId,
      ticketId,
      leaseId: `wl-old-${suffix}`,
      workerActorId: `worker:${woId}:${suffix}`,
      workerSuffix: suffix,
      workerDisplayName: `DSH Legacy #${suffix}`,
      runId: `run-old-${suffix}`,
      workerToken: `opsworker_legacy_tok_${suffix}`,
      workerRole: 'worker',
      divisionVersion: 1,
      protocolMode: 'legacy',
      bindingStatus: 'legacy',
      activeHold: null,
      activeTaskState: 'idle',
      status,
      adminOverrideStopped: false,
      removedFromOrder: false,
      expiresAt: '2026-12-31T00:00:00Z',
      updatedAt: '2026-12-16T00:00:00Z',
    })
    const legActive = mkLegacyLease('WO-100', 'tk-leg-act', 'active', 'W1')
    const legPaused = mkLegacyLease('WO-101', 'tk-leg-pau', 'paused', 'W1')
    const legStopped = mkLegacyLease('WO-102', 'tk-leg-stp', 'stopped', 'W1')
    d.leases.save(legActive)
    d.leases.save(legPaused)
    d.leases.save(legStopped)
    d.leases.saveLocalUploadProposal(legActive.instanceKey!, {
      proposalId: 'prop_leg_keep_1',
      woId: 'WO-100',
      runId: legActive.runId,
      filePath: join(d.dir, 'keep.bin'),
      filename: 'keep.bin',
      totalBytes: 5 * 1024 ** 3,
      sha256: 'b'.repeat(64),
      mtimeMs: 1700000000000,
      status: 'pending_approval',
      updatedAt: '2026-12-16T00:00:00Z',
    })

    const adopted = await d.leases.adoptLegacyLeasesOnT()
    expect(adopted.adopted).toHaveLength(2)
    expect(adopted.failed).toHaveLength(0)

    // Active legacy lease adopted onto T preserving ticketId & pending upload proposal!
    const actAfter = d.leases.getByTicket('tk-leg-act')!
    expect(actAfter.tAdopted).toBe(true)
    expect(actAfter.instanceId).toBeTruthy()
    expect(actAfter.workerToken).not.toBe('opsworker_legacy_tok_W1')
    expect(d.leases.getLocalUploadProposal(leaseKeyOf(actAfter), 'prop_leg_keep_1')?.status).toBe('pending_approval')

    // Paused legacy lease adopted onto T WITHOUT auto-resuming!
    const pauAfter = d.leases.getByTicket('tk-leg-pau')!
    expect(pauAfter.tAdopted).toBe(true)
    expect(pauAfter.status).toBe('paused')

    // Stopped legacy lease NEVER resurrected!
    const stpAfter = d.leases.getByInstanceKey(legStopped.instanceKey!)!
    expect(stpAfter.status).toBe('stopped')
    expect(stpAfter.tAdopted).toBeUndefined()

    // Criterion 08: Simulate Agent Center T outage (HTTP 503) ->
    //   - ZERO direct M fallback
    //   - Explicit affected work orders/instances surfaced on outage report
    //   - Writes fail explicitly (never fake success)
    //   - D local external Skills continue working autonomously without T!
    await realT.ctrl({ action: 'set_outage', outage: true })
    await expect(d.masterClient.listPool()).rejects.toMatchObject({ status: 503 })
    await expect(d.leases.clientForInstance(leaseKeyOf(actAfter)).postMessage('WO-100', 'should fail during outage')).rejects.toMatchObject({ status: 503 })

    const outageReport = d.controller.recordTOutage(new Error('503 Agent Center T temporarily down'))
    expect(outageReport.degraded).toBe(true)
    expect(outageReport.affectedTasks.some(t => t.workOrderId === 'WO-100' && t.instanceId === actAfter.instanceId)).toBe(true)
    expect(outageReport.affectedTasks.some(t => t.workOrderId === 'WO-101' && t.status === 'paused')).toBe(true)
    expect(d.controller.formatOutageDetail()).toContain('WO-100')

    // D's local external Skill discovery works 100% locally while T is down (no T call needed or made!)
    const reqCountBeforeLocal = d.requestedUrls.length
    const localSkills = scanExternalSkills(d.skillsDir)
    expect(localSkills.map(s => s.name)).toEqual(['local-pyccd-helper'])
    expect(d.requestedUrls.length).toBe(reqCountBeforeLocal)

    // Restore T -> reconcileAfterReconnect clears outage cleanly with 0 spurious wakes & 0 direct M calls!
    await realT.ctrl({ action: 'set_outage', outage: false })
    const rec = await d.controller.reconcileAfterReconnect()
    expect(rec.checked).toBeGreaterThanOrEqual(2)
    expect(d.controller.getOutageReport().degraded).toBe(false)
    expect(d.started).toHaveLength(0)

    d.assertZeroDirectMCalls()
    const stats = await realT.ctrl({ action: 'stats' })
    expect(stats.direct_d_to_m_calls).toBe(0)
  })

  it('Stale legacy kb_summary/404 leases, pending receipts, and abnormal old rounds never block sync or waking an active Worker', async () => {
    const d = createDHost()

    // 1. Seed pre-migration stale Dec-12 kb_summary leases (matching real prod incident WO-20261212-009 / -010)
    const mkOldKb = (woId: string, runId: string): PersistedWorkerLease => ({
      envScope: 'prod',
      instanceKey: `prod|${woId}|kb:${woId}:KB1|legacy:${runId}`,
      woId,
      ticketId: `tk-old-${woId}`,
      leaseId: `lease-${runId}`,
      runId,
      workerActorId: `kb:${woId}:KB1`,
      workerSuffix: 'KB1',
      workerDisplayName: 'DSH SuperAgent #KB1',
      workerRole: 'kb_summary',
      workerToken: 'opsworker_dec12_stale_tok',
      protocolMode: 'legacy',
      bindingStatus: 'legacy',
      status: 'active',
      divisionVersion: 1,
      adminOverrideStopped: false,
      removedFromOrder: false,
      expiresAt: '2026-12-12T10:00:00Z',
      updatedAt: '2026-12-12T09:30:00Z',
    })
    const kb009 = mkOldKb('WO-20261212-009', 'kb-WO-20261212-009-KB1-1137b807')
    const kb010 = mkOldKb('WO-20261212-010', 'kb-WO-20261212-010-KB1-80b96ed8')
    d.leases.save(kb009)
    d.leases.save(kb010)

    // Seed a vanished pre-migration legacy `worker` lease whose adoption gets 404 not_found
    const vanishedLegacy: PersistedWorkerLease = {
      envScope: 'prod',
      instanceKey: 'prod|WO-VANISHED-404|worker:WO-VANISHED-404:W1|legacy:wl-gone',
      woId: 'WO-VANISHED-404',
      ticketId: 'tk-vanished-404',
      leaseId: 'wl-gone',
      runId: 'run-gone-404',
      workerActorId: 'worker:WO-VANISHED-404:W1',
      workerSuffix: 'W1',
      workerDisplayName: 'DSH SuperAgent #W1',
      workerRole: 'worker',
      workerToken: 'opsworker_gone_404',
      protocolMode: 'legacy',
      bindingStatus: 'legacy',
      status: 'active',
      divisionVersion: 1,
      adminOverrideStopped: false,
      removedFromOrder: false,
      expiresAt: '2026-12-12T10:00:00Z',
      updatedAt: '2026-12-12T09:30:00Z',
    }
    d.leases.save(vanishedLegacy)

    // Spy on masterClient.dispatchWorker to return authentic M 404 not_found for WO-VANISHED-404 and WO-OLD-STOP
    const origDispatch = d.masterClient.dispatchWorker.bind(d.masterClient)
    d.masterClient.dispatchWorker = async (woId, opts, sig) => {
      if (woId === 'WO-VANISHED-404' || opts?.targetRunId === 'run-abnormal-old-404') {
        throw new OpsApiError(404, 'not_found', '未找到待接管的旧版 Worker 租约或轮次')
      }
      return origDispatch(woId, opts, sig)
    }

    const adoption = await d.leases.adoptLegacyLeasesOnT()
    expect(adoption.failed).toHaveLength(0)
    expect(adoption.stopped).toContain(kb009.instanceKey!)
    expect(adoption.stopped).toContain(kb010.instanceKey!)
    expect(adoption.stopped).toContain(vanishedLegacy.instanceKey!)

    // Old kb_summary & vanished 404 leases are cleanly retired and absent from active / restart-eligible / outage lists!
    expect(d.leases.getByInstanceKey(kb009.instanceKey!)?.status).toBe('completed')
    expect(d.leases.getByInstanceKey(kb010.instanceKey!)?.status).toBe('completed')
    expect(d.leases.getByInstanceKey(vanishedLegacy.instanceKey!)?.status).toBe('stopped')
    expect(d.leases.getByInstanceKey(vanishedLegacy.instanceKey!)?.removedFromOrder).toBe(true)
    expect(d.leases.listActive('prod')).toHaveLength(0)
    expect(d.leases.listRestartEligible('prod').some(r => r.woId === 'WO-VANISHED-404')).toBe(false)
    expect(d.controller.getOutageReport().affectedTasks).toHaveLength(0)

    // 2. Dispatch a healthy real Worker on WO-100, then inject:
    //    - an abnormal old-round pending control ACK
    //    - an unconfirmed `unknown` operation receipt
    //    - a stale old-round inbox task at head-of-line
    //    - a stale `activeTaskState='claimed'` pointing to a non-existent old task (turn is NOT running)
    const disp = await d.controller.ensureDispatchedWorkOrder('WO-100', '抗旧轮次与待确认回执唤醒测试', '', {
      workerSuffix: 'W1',
      allowMultipleInstances: true,
    })
    const lease = d.leases.getByInstanceKey(disp.instanceKey)!
    const wClient = d.leases.clientForInstance(disp.instanceKey)

    d.store.set(KV.ops.pendingControlAcksByInstance(disp.instanceKey), [{
      commandId: 'cmd_old_round_999',
      runId: 'run_old_aborted_round',
      status: 'paused',
      done_summary: '',
      current_progress: '',
      remaining_items: '',
      blockers: '',
      suggestion: '',
      ask_division: true,
      attempts: 3,
      lastError: '404 old run',
      updatedAt: '2026-12-12T00:00:00Z',
    }])
    d.store.set(KV.ops.operationsByInstance(disp.instanceKey), {
      op_unconfirmed_old_1: {
        operationId: 'op_unconfirmed_old_1',
        taskRef: 'tsk_old_ghost',
        taskRevision: 1,
        releaseId: 'rel_old',
        tool: 'ops_post_message',
        source: 'order',
        catalogRevision: 'cat_old',
        argsDigest: 'abc',
        status: 'unknown',
        updatedAt: '2026-12-12T00:00:00Z',
      },
    })
    d.workerMcp.enqueueTaskEvent(disp.instanceKey, {
      eventId: 'evt_stale_old_run',
      taskRef: 'tsk_stale_old_run',
      taskRevision: 1,
      triggerReason: 'direct_mention',
      actorId: lease.workerActorId,
      instanceId: lease.instanceId!,
      runId: 'run_old_aborted_round',
      workOrderId: 'WO-100',
    })
    d.leases.updateControlStateByKey(disp.instanceKey, {
      activeTaskRef: 'tsk_nonexistent_old',
      activeTaskRevision: 1,
      activeTaskState: 'claimed',
    })

    // 3. Also test that an abnormal 404 restart event does NOT throw or poison T outage status!
    await d.controller.handleControlEvent({
      seqId: 0,
      event: 'agent.worker_restart_requested',
      hubInstanceId: '',
      envScope: 'prod',
      runId: 'run-abnormal-old-404',
      workOrderId: 'WO-100',
      commandId: '',
      action: 'restart',
      actorId: lease.workerActorId,
      data: { run_id: 'run-abnormal-old-404', worker_suffix: 'W1' },
    })
    expect(d.controller.getOutageReport().degraded).toBe(false)
    expect(OpsWorkOrderController.isTOrgOutageError(new OpsApiError(404, 'not_found', 'old'))).toBe(false)
    expect(OpsWorkOrderController.isTOrgOutageError(new OpsApiError(503, 'unavailable', 't down'))).toBe(true)

    // 4. Now send a fresh REAL T `@` mention -> MUST wake the active Worker IMMEDIATELY despite all pending receipts & old rounds!
    const trig = await realT.ctrl({
      action: 'trigger',
      work_order_id: 'WO-100',
      agent_id: lease.agentId,
      trigger_action: 'mention',
      event_ref: 'evt_wake_despite_old_receipts',
      text: '@W1 请立刻响应最新指令',
    })
    expect([200, 202]).toContain(trig.status)
    const polled = await wClient.pollEvents({ afterId: 0, limit: 10 })
    const mEv = (polled.events ?? []).find(e => e.type === 'agent.mentioned')!
    expect(mEv).toBeDefined()

    await d.controller.handleDirectedOrgEvent(disp.instanceKey, {
      seqId: mEv.id,
      event: mEv.type,
      eventId: mEv.event_id,
      hubInstanceId: '',
      envScope: 'prod',
      runId: lease.runId,
      workOrderId: 'WO-100',
      commandId: '',
      action: 'mentioned',
      instanceId: lease.instanceId,
      taskRef: mEv.task_ref,
      taskRevision: mEv.revision,
      triggerReason: mEv.trigger_reason,
      data: { ...mEv },
    })

    // Worker woke cleanly! Stale old-round inbox task expired; old-round pending ACK cleaned on retry; zero T outage!
    expect(d.started).toEqual([disp.ticketId])
    expect(d.workerMcp.getInboxTask(disp.instanceKey, 'tsk_stale_old_run', 1)?.state).toBe('expired')
    expect(d.leases.getByInstanceKey(disp.instanceKey)?.activeTaskRef).toBe(mEv.task_ref)
    await d.controller.retryPendingControlAcks(disp.instanceKey)
    expect(d.controller.getPendingControlAcks(disp.instanceKey)).toHaveLength(0)
    expect(d.controller.getOutageReport().degraded).toBe(false)
    d.assertZeroDirectMCalls()
  })

  it('WO-20261215-002 #W2 regression: never reuses human-stopped historic Ticket, infers suffix from actor_id, self-heals stuck active lease, and guards ACK', async () => {
    const d = createDHost()

    // 1. Create a historic Ticket on the generic `key('ops', 'dispatch', 'WO-100')` trigger and stop it as `human`
    //    (exact state left on DESKTOP-SH0SL5V after historical W1 was manually stopped!)
    const legacyTriggerId = key('ops', 'dispatch', 'WO-100')
    const deadW1Ticket = d.engine.dispatchDirect({
      id: legacyTriggerId,
      source: 'ops',
      threads: [{ source: 'ops', id: 'WO-100' }],
      actor: { source: 'ops', id: 'ops-platform' },
      human: true,
      addressed: 'direct',
      at: '2026-12-15T00:00:00Z',
      text: 'Historic W1 intake',
      channel: { source: 'ops', thread: 'ops:WO-100', address: { workOrderId: 'WO-100' } },
      meta: { workOrderId: 'WO-100', dispatch: true, standby: true },
    }, {
      title: 'WO-100 Historic W1',
      scope: 'WO-100',
      worktreeName: 'WO-100',
      exactDirectory: true,
      standby: true,
    })
    d.engine.stopTicket(deadW1Ticket.id, 'historic_w1_human_stopped')
    const stoppedSnap = d.store.tickets.get(deadW1Ticket.id)!
    expect(liveTicket(stoppedSnap)).toBe(false)
    expect(stoppedSnap.ended?.by).toBe('human')

    // 2. Dispatch a new Worker on WO-100 WITHOUT passing workerSuffix (simulating pool/generic dispatch while T returns actor_id `:W2` and omits `worker_suffix`)
    const origDispatch = d.masterClient.dispatchWorker.bind(d.masterClient)
    d.masterClient.dispatchWorker = async (woId, opts, sig) => {
      const res = await origDispatch(woId, { ...opts, workerSuffix: 'W2', reuseExisting: false }, sig)
      const stripped = { ...res }
      delete stripped.worker_suffix
      return stripped
    }

    const disp = await d.controller.ensureDispatchedWorkOrder('WO-100', '发行版测试工单', '')
    const lease = d.leases.getByInstanceKey(disp.instanceKey)!

    // Suffix inferred as W2 from actor_id even though T omitted worker_suffix!
    expect(lease.workerSuffix).toBe('W2')
    // Must NOT reuse the dead historic W1 Ticket!
    expect(disp.ticketId).not.toBe(deadW1Ticket.id)
    const freshTicket = d.store.tickets.get(disp.ticketId)!
    expect(liveTicket(freshTicket)).toBe(true)

    // Real T `@W2` mention MUST immediately claim & wake the fresh Ticket!
    const wClient = d.leases.clientForInstance(disp.instanceKey)
    await realT.ctrl({
      action: 'trigger',
      work_order_id: 'WO-100',
      agent_id: lease.agentId,
      trigger_action: 'mention',
      event_ref: 'evt_w2_fresh_wake_1',
      text: '@W2 唤醒功能是否正常',
    })
    const evs1 = await wClient.pollEvents({ afterId: 0, limit: 10 })
    const mEv1 = (evs1.events ?? []).find(e => e.event_id === 'evt_w2_fresh_wake_1')!
    const h1 = await d.controller.handleDirectedOrgEvent(disp.instanceKey, {
      seqId: mEv1.id,
      event: mEv1.type,
      eventId: mEv1.event_id,
      hubInstanceId: '',
      envScope: 'prod',
      runId: lease.runId,
      workOrderId: 'WO-100',
      commandId: '',
      action: 'mentioned',
      instanceId: lease.instanceId,
      taskRef: mEv1.task_ref,
      taskRevision: mEv1.revision,
      triggerReason: mEv1.trigger_reason,
      data: { ...mEv1 },
    })
    expect(h1).toEqual({ handled: true, acked: true })
    expect(d.started).toEqual([disp.ticketId])

    // Finish first task so Worker returns to standby
    await d.workerMcp.finishTask(disp.instanceKey, { outcome: 'done', summary: '第1次唤醒已完成' })

    // 3. Simulate ALREADY-STUCK DESKTOP-SH0SL5V state: active bound lease pointing at dead human-stopped Ticket + queued task in inbox
    d.leases.save({ ...d.leases.getByInstanceKey(disp.instanceKey)!, ticketId: deadW1Ticket.id, workerSuffix: 'W1' })
    await realT.ctrl({
      action: 'trigger',
      work_order_id: 'WO-100',
      agent_id: lease.agentId,
      trigger_action: 'mention',
      event_ref: 'evt_w2_self_heal_2',
      text: '@W2 升级后自动自愈唤醒',
    })
    const evs2 = await wClient.pollEvents({ afterId: mEv1.id, limit: 10 })
    const mEv2 = (evs2.events ?? []).find(e => e.event_id === 'evt_w2_self_heal_2')!
    d.workerMcp.enqueueTaskEvent(disp.instanceKey, {
      eventId: mEv2.event_id,
      taskRef: mEv2.task_ref!,
      taskRevision: mEv2.revision ?? 1,
      triggerReason: mEv2.trigger_reason ?? 'direct_mention',
      actorId: lease.workerActorId,
      instanceId: lease.instanceId!,
      runId: lease.runId,
      workOrderId: 'WO-100',
      text: '@W2 升级后自动自愈唤醒',
    })

    // Drain -> MUST self-heal dead Ticket into a fresh LIVE Ticket, fix workerSuffix back to W2, claim task on REAL T, and wake!
    const woken = await d.controller.drainEarlyTasksForInstance(disp.instanceKey)
    expect(woken).toBe(1)
    const healedLease = d.leases.getByInstanceKey(disp.instanceKey)!
    expect(healedLease.workerSuffix).toBe('W2')
    expect(healedLease.ticketId).not.toBe(deadW1Ticket.id)
    expect(liveTicket(d.store.tickets.get(healedLease.ticketId)!)).toBe(true)
    expect(d.started).toContain(healedLease.ticketId)

    // 4. ACK guard: if a directed task event is NOT durably persisted (e.g. lease already stopped), MUST NOT ACK!
    d.leases.updateControlStateByKey(disp.instanceKey, { status: 'stopped' })
    const ackGuardRes = await d.controller.handleDirectedOrgEvent(disp.instanceKey, {
      seqId: 999,
      event: 'agent.mentioned',
      eventId: 'evt_dropped_stopped_lease',
      hubInstanceId: '',
      envScope: 'prod',
      runId: lease.runId,
      workOrderId: 'WO-100',
      commandId: '',
      action: 'mentioned',
      instanceId: lease.instanceId,
      taskRef: 'task_never_acked_999',
      taskRevision: 1,
      triggerReason: 'direct_mention',
      data: { work_order_id: 'WO-100' },
    })
    expect(ackGuardRes).toEqual({ handled: false, acked: false })
    d.assertZeroDirectMCalls()
  })

  it('T->D Payload Slimming & On-Demand Pagination E2E against REAL Python T (Section 4 Checkpoints 1–5 + P1-2 + P2)', async () => {
    const seed = (await realT.ctrl({ action: 'seed_slim_fixture', work_order_id: 'WO-100' })) as { ok: boolean; md_chars: number }
    expect(seed.ok).toBe(true)
    expect(seed.md_chars).toBeGreaterThan(2500)
    try {
      const d = createDHost()
      const sig = new AbortController().signal
      const disp = await d.controller.ensureDispatchedWorkOrder('WO-100', '瘦身与按需分页验证', '')
      const tools = d.makeTools(disp.ticketId)

      // Checkpoint 1: ops_get_work_order() returns compact overview (1 tail anchor, latest_seq=25, on_demand, no noisy/full tables)
      // and initMaxSeq initialized to 25 via latest_seq!
      const woOverview = (await tools.get('ops_get_work_order')!.execute({}, sig)) as Record<string, unknown>
      expect(woOverview.work_order_id).toBe('WO-100')
      expect(woOverview.latest_seq).toBe(25)
      expect(woOverview.messages_total).toBe(25)
      expect(woOverview.messages_omitted).toBe(24)
      expect(Array.isArray(woOverview.messages)).toBe(true)
      expect((woOverview.messages as Array<Record<string, unknown>>)).toHaveLength(1)
      expect((woOverview.messages as Array<Record<string, unknown>>)[0]!.seq).toBe(25)
      expect(woOverview.events).toBeUndefined()
      expect(woOverview.dispatched_workers).toBeUndefined()
      expect(woOverview.files).toBeUndefined()
      expect(woOverview.files_count).toBe(6)
      expect(woOverview.checklist_items).toBeUndefined()
      expect(woOverview.plan_items).toBeUndefined()
      expect(woOverview.on_demand).toEqual({
        messages: 'ops_list_messages',
        files: 'ops_list_files',
        checklist: 'ops_checklist_items_list',
        plan: 'ops_plan_items_list',
      })
      expect(d.store.get(KV.ops.lastSeqByInstance(disp.instanceKey))).toBe(25)

      // Checkpoint 2: ops_list_messages(limit=10) -> next_before_seq -> query keyword filter, zero avatar_url / mentions_json
      const msgPage1 = (await tools.get('ops_list_messages')!.execute({ limit: 10 }, sig)) as Record<string, unknown>
      expect(msgPage1.ok).toBe(true)
      expect(msgPage1.total).toBe(25)
      expect(msgPage1.returned).toBe(10)
      expect(msgPage1.has_more).toBe(true)
      expect(msgPage1.next_before_seq).toBe(16)
      const p1Msgs = msgPage1.messages as Array<Record<string, unknown>>
      expect(p1Msgs.map(m => m.seq)).toEqual([16, 17, 18, 19, 20, 21, 22, 23, 24, 25])
      expect(JSON.stringify(p1Msgs)).not.toContain('avatar_url')
      expect(JSON.stringify(p1Msgs)).not.toContain('mentions_json')

      const msgPage2 = (await tools.get('ops_list_messages')!.execute({ before_seq: 16, limit: 10 }, sig)) as Record<string, unknown>
      expect(msgPage2.returned).toBe(10)
      expect(msgPage2.has_more).toBe(true)
      expect(msgPage2.next_before_seq).toBe(6)
      expect((msgPage2.messages as Array<Record<string, unknown>>).map(m => m.seq)).toEqual([6, 7, 8, 9, 10, 11, 12, 13, 14, 15])

      const msgSearch = (await tools.get('ops_list_messages')!.execute({ query: '极耳偏移关键词', limit: 10 }, sig)) as Record<string, unknown>
      expect(msgSearch.returned).toBe(2)
      expect((msgSearch.messages as Array<Record<string, unknown>>).map(m => m.seq)).toEqual([7, 19])

      // Checkpoint 3: ops_list_files / ops_checklist_items_list / ops_plan_items_list pagination + slim create receipts (no full items[])
      const filesP1 = (await tools.get('ops_list_files')!.execute({ limit: 2, offset: 0 }, sig)) as Record<string, unknown>
      expect(filesP1.total).toBe(6)
      expect(filesP1.returned).toBe(2)
      expect(filesP1.has_more).toBe(true)
      expect(filesP1.next_offset).toBe(2)
      const filesQuery = (await tools.get('ops_list_files')!.execute({ query: '相机原图', limit: 10, offset: 0 }, sig)) as Record<string, unknown>
      expect(filesQuery.returned).toBe(1)

      const chkP1 = (await tools.get('ops_checklist_items_list')!.execute({ limit: 2, offset: 0 }, sig)) as Record<string, unknown>
      expect(chkP1.total).toBe(5)
      expect(chkP1.returned).toBe(2)
      expect(chkP1.has_more).toBe(true)
      expect(chkP1.next_offset).toBe(2)
      expect(JSON.stringify(chkP1.items)).not.toContain('avatar_url')

      const plnP1 = (await tools.get('ops_plan_items_list')!.execute({ limit: 2, offset: 0 }, sig)) as Record<string, unknown>
      expect(plnP1.total).toBe(5)
      expect(plnP1.returned).toBe(2)
      expect(plnP1.has_more).toBe(true)
      expect(plnP1.next_offset).toBe(2)

      const chkCreateReceipt = (await tools.get('ops_checklist_item_create')!.execute({ title: '新增瘦身校验项', status: 'pending' }, sig)) as Record<string, unknown>
      expect(chkCreateReceipt.items).toBeUndefined()
      expect((chkCreateReceipt.result as Record<string, unknown> | undefined)?.items).toBeUndefined()
      const plnCreateReceipt = (await tools.get('ops_plan_item_create')!.execute({ title: '新增瘦身计划项', owner_name: '程庆宇', status: 'pending' }, sig)) as Record<string, unknown>
      expect(plnCreateReceipt.items).toBeUndefined()
      expect((plnCreateReceipt.result as Record<string, unknown> | undefined)?.items).toBeUndefined()

      // Checkpoint 4: ops_get_worker_context defaults include_content=false (metadata/summary only); include_content=true slices with next_offset
      const ctxMeta = (await tools.get('ops_get_worker_context')!.execute({}, sig)) as Record<string, unknown>
      expect(ctxMeta.ok).toBe(true)
      const ctxMetaBody = (ctxMeta.context ?? ctxMeta) as Record<string, unknown>
      expect(ctxMetaBody.has_content).toBe(true)
      expect(Number(ctxMetaBody.markdown_chars)).toBeGreaterThan(2500)
      expect(ctxMetaBody.worker_context_markdown).toBeUndefined()
      expect(ctxMetaBody.worker_context_json).toBeUndefined()

      const ctxSlice1 = (await tools.get('ops_get_worker_context')!.execute({ include_content: true, offset: 0, max_chars: 1000 }, sig)) as Record<string, unknown>
      expect(ctxSlice1.ok).toBe(true)
      const ctxSlice1Body = (ctxSlice1.context ?? ctxSlice1) as Record<string, unknown>
      expect(ctxSlice1Body.returned_chars).toBe(1000)
      expect(ctxSlice1Body.content_truncated).toBe(true)
      expect(ctxSlice1Body.next_offset).toBe(1000)
      expect(typeof ctxSlice1Body.worker_context_markdown).toBe('string')
      expect((ctxSlice1Body.worker_context_markdown as string).length).toBe(1000)
      expect(ctxSlice1Body.worker_context_json).toBeUndefined()

      const ctxSlice2 = (await tools.get('ops_get_worker_context')!.execute({ include_content: true, offset: 1000, max_chars: 1000 }, sig)) as Record<string, unknown>
      const ctxSlice2Body = (ctxSlice2.context ?? ctxSlice2) as Record<string, unknown>
      expect(ctxSlice2Body.offset).toBe(1000)
      expect(ctxSlice2Body.returned_chars).toBe(1000)
      expect(ctxSlice2Body.worker_context_markdown).not.toBe(ctxSlice1Body.worker_context_markdown)

      // P1-1 + P1-2: trigger a real mention on T -> verify slim natural prompt (no bracket headers or 8-msg dump)
      // and verify ops_hub_catalog omits current_hold when idle and deduplicates native ops_* tools from boundary_order releases!
      const lease = d.leases.getByInstanceKey(disp.instanceKey)!
      const wClient = d.leases.clientForInstance(disp.instanceKey)
      await realT.ctrl({
        action: 'trigger',
        work_order_id: 'WO-100',
        agent_id: lease.agentId,
        trigger_action: 'mention',
        event_ref: 'evt_slim_catalog_1',
        text: '@W1 请按需分页核查极耳偏移关键词',
      })
      const evsSlim = await wClient.pollEvents({ afterId: 0, limit: 10 })
      const slimEv = (evsSlim.events ?? []).find(e => e.event_id === 'evt_slim_catalog_1')!
      expect(slimEv).toBeDefined()
      await d.controller.handleDirectedOrgEvent(disp.instanceKey, {
        seqId: slimEv.id,
        event: slimEv.type,
        eventId: slimEv.event_id,
        hubInstanceId: '',
        envScope: 'prod',
        runId: lease.runId,
        workOrderId: 'WO-100',
        commandId: '',
        action: 'mentioned',
        instanceId: lease.instanceId,
        taskRef: slimEv.task_ref,
        taskRevision: slimEv.revision,
        triggerReason: slimEv.trigger_reason,
        data: { ...slimEv },
      })
      const slimTicket = d.store.tickets.get(disp.ticketId)!
      const lastInputTriggerId = slimTicket.inputs.filter(i => i.kind === 'trigger').at(-1)?.triggerId ?? ''
      const slimPromptText = d.store.triggers.get(lastInputTriggerId)?.text ?? ''
      expect(slimPromptText).toContain('请按需分页核查极耳偏移关键词')
      expect(slimPromptText).not.toContain('[统一任务派发')
      expect(slimPromptText).not.toContain('[辅助增量上下文')

      const cat = (await tools.get('ops_hub_catalog')!.execute({ refresh: true }, sig)) as { current_hold?: unknown; items: Array<{ source: string; tools: string[] }> }
      expect(cat.current_hold).toBeUndefined()
      const orderToolsInCat = cat.items.filter(it => it.source === 'order' || it.source === 'boundary_order').flatMap(it => it.tools)
      expect(orderToolsInCat).not.toContain('ops_list_messages')
      expect(orderToolsInCat).not.toContain('ops_get_work_order')

      // P2: listPool & archiveOverview pagination via OpsApiClient
      const poolPage = await d.masterClient.listPool({ limit: 5, offset: 0 }, sig)
      expect(poolPage.ok).toBe(true)
      const arcP1 = await d.masterClient.getArchiveOverview({ limit: 30, offset: 0 }, sig)
      expect(arcP1.has_more).toBe(true)
      expect(arcP1.next_offset).toBe(30)
      expect(arcP1.jobs).toHaveLength(30)
      const arcP2 = await d.masterClient.getArchiveOverview({ limit: 30, offset: 30 }, sig)
      expect(arcP2.has_more).toBe(false)
      expect(arcP2.jobs).toHaveLength(5)

      // Checkpoint 5: kb_summary read-only role via handleArchiveSummaryEvent:
      // verifies P0-2.1 prompt + exact 10 read-only/archive tools + real T calls to all 5 on-demand tools + kb_summary submission!
      const dKb = createDHost()
      await dKb.controller.handleArchiveSummaryEvent({
        work_order_id: 'WO-100',
        job_id: 'arc-slim-1',
        issue_title: '结案只读验收集',
        env_scope: 'prod',
      }, sig)
      const kbLease = dKb.leases.listByWo('WO-100', 'prod').find(l => l.workerRole === 'kb_summary')!
      expect(kbLease).toBeDefined()
      const kbTicket = dKb.store.tickets.get(kbLease.ticketId)!
      const kbPrompt = dKb.store.triggers.get(kbTicket.origin.triggerId)?.text ?? ''
      expect(kbPrompt).toContain('ops_list_messages')
      expect(kbPrompt).toContain('ops_get_worker_context')
      const kbTools = dKb.makeTools(kbLease.ticketId)
      expect([...kbTools.keys()]).toEqual([
        'ops_get_work_order',
        'ops_list_messages',
        'ops_list_files',
        'ops_checklist_items_list',
        'ops_plan_items_list',
        'ops_get_worker_context',
        'ops_download_file',
        'ops_transfer_status',
        'ops_transfer_list',
        'ops_transfer_cancel',
        'ops_get_run_state',
        'ops_archive_context',
        'ops_submit_knowledge_summary',
      ])
      expect(kbTools.has('ops_post_message')).toBe(false)
      expect(kbTools.has('f2_machine_call_tool')).toBe(false)
      expect(kbTools.has('ops_hub_execute')).toBe(false)
      const kbMsgs = (await kbTools.get('ops_list_messages')!.execute({ limit: 5 }, sig)) as Record<string, unknown>
      expect(kbMsgs.returned).toBe(5)
      const kbFiles = (await kbTools.get('ops_list_files')!.execute({ limit: 3, offset: 0 }, sig)) as Record<string, unknown>
      expect(kbFiles.returned).toBe(3)
      const kbChk = (await kbTools.get('ops_checklist_items_list')!.execute({ limit: 3, offset: 0 }, sig)) as Record<string, unknown>
      expect(kbChk.returned).toBe(3)
      const kbPln = (await kbTools.get('ops_plan_items_list')!.execute({ limit: 3, offset: 0 }, sig)) as Record<string, unknown>
      expect(kbPln.returned).toBe(3)
      const kbCtx = (await kbTools.get('ops_get_worker_context')!.execute({}, sig)) as Record<string, unknown>
      const kbCtxBody = (kbCtx.context ?? kbCtx) as Record<string, unknown>
      expect(kbCtxBody.has_content).toBe(true)
      expect(kbCtxBody.worker_context_markdown).toBeUndefined()
      const kbSub = (await kbTools.get('ops_submit_knowledge_summary')!.execute({
        title: 'WO-100 瘦身按需分页结案总结',
        markdown_content: '## 1. 基本信息\nWO-100\n## 3. 根因分析\n极耳偏移 0.8mm。\n## 5. 经验沉淀与预防建议\n按需分页检索。',
      }, sig)) as Record<string, unknown>
      expect(kbSub.submitted ?? kbSub.ok).toBeTruthy()

      dKb.assertZeroDirectMCalls()
      d.assertZeroDirectMCalls()
    } finally {
      await realT.ctrl({ action: 'seed_slim_fixture', reset: true })
    }
  })

  it('WO-20261217-002 finish_task deadlock guard against REAL Python T: handleWorkerIdle auto-seals missed finish_task and immediately claims queued @', async () => {
    const d = createDHost()
    try {
      const disp = await d.controller.ensureDispatchedWorkOrder('WO-100', '漏调 finish_task 防死锁实测', '')
      const lease = d.leases.getByInstanceKey(disp.instanceKey)!
      const wClient = d.leases.clientForInstance(disp.instanceKey)
      const tools = d.makeTools(disp.ticketId)
      const sig = new AbortController().signal

      // 1. Trigger mention #1 -> claimed & delivered on REAL T
      await realT.ctrl({
        action: 'trigger',
        work_order_id: 'WO-100',
        agent_id: lease.agentId,
        trigger_action: 'mention',
        event_ref: 'evt_deadlock_1',
        text: '@W1 第1次问题（模型回复后漏调 finish_task）',
      })
      const evs1 = await wClient.pollEvents({ afterId: 0, limit: 10 })
      const m1 = (evs1.events ?? []).find(e => e.event_id === 'evt_deadlock_1')!
      expect(m1).toBeDefined()
      await d.controller.handleDirectedOrgEvent(disp.instanceKey, {
        seqId: m1.id,
        event: m1.type,
        eventId: m1.event_id,
        hubInstanceId: '',
        envScope: 'prod',
        runId: lease.runId,
        workOrderId: 'WO-100',
        commandId: '',
        action: 'mentioned',
        instanceId: lease.instanceId,
        taskRef: m1.task_ref,
        taskRevision: m1.revision,
        triggerReason: m1.trigger_reason,
        data: { ...m1 },
      })
      expect(d.leases.getByInstanceKey(disp.instanceKey)!.activeTaskRef).toBe(m1.task_ref)
      expect(d.leases.getByInstanceKey(disp.instanceKey)!.activeTaskState).toBe('claimed')

      // Model replies via ops_post_message, then FORGETS to call ops_finish_task!
      await tools.get('ops_post_message')!.execute({ text: '已分析完第1个问题（漏调 finish_task）' }, sig)

      // 2. Trigger mention #2 arrives while #1 is still `claimed` -> enters local inbox (blocked by #1)
      await realT.ctrl({
        action: 'trigger',
        work_order_id: 'WO-100',
        agent_id: lease.agentId,
        trigger_action: 'mention',
        event_ref: 'evt_deadlock_2',
        text: '@W1 第2次问题（应由 handleWorkerIdle 兜底封口后秒级认领）',
      })
      const evs2 = await wClient.pollEvents({ afterId: m1.id, limit: 10 })
      const m2 = (evs2.events ?? []).find(e => e.event_id === 'evt_deadlock_2')!
      expect(m2).toBeDefined()
      await d.controller.handleDirectedOrgEvent(disp.instanceKey, {
        seqId: m2.id,
        event: m2.type,
        eventId: m2.event_id,
        hubInstanceId: '',
        envScope: 'prod',
        runId: lease.runId,
        workOrderId: 'WO-100',
        commandId: '',
        action: 'mentioned',
        instanceId: lease.instanceId,
        taskRef: m2.task_ref,
        taskRevision: m2.revision,
        triggerReason: m2.trigger_reason,
        data: { ...m2 },
      })
      expect(d.workerMcp.getInboxTask(disp.instanceKey, m2.task_ref!, m2.revision ?? 1)?.state).toBe('inbox')

      // 3. Model turn exits -> handleWorkerIdle runs Protection 1 auto-finish against REAL T (`state="completed"`) ->
      //    immediately unblocks and claims mention #2 with ZERO deadlock!
      await d.controller.handleWorkerIdle(disp.ticketId)
      expect(d.workerMcp.getInboxTask(disp.instanceKey, m1.task_ref!, m1.revision ?? 1)?.state).toBe('done')
      expect(d.workerMcp.getInboxTask(disp.instanceKey, m2.task_ref!, m2.revision ?? 1)?.state).toBe('dispatched')
      expect(d.leases.getByInstanceKey(disp.instanceKey)!.activeTaskRef).toBe(m2.task_ref)

      // Confirm REAL T shows task #1 as `completed`!
      const t1Remote = await wClient.mcpGetTask('WO-100', lease.runId, { task_ref: m1.task_ref!, revision: m1.revision ?? 1 })
      expect(String(t1Remote.state ?? '').toLowerCase()).toBe('completed')

      d.assertZeroDirectMCalls()
    } finally {
      d.controller.dispose()
    }
  })

  it('T->D mid-turn progress reply (ops_reply_progress) E2E against REAL Python T: non-terminal chat post, 60s soft-throttle, HTTP idempotent replay, and kb_summary exclusion', async () => {
    const d = createDHost()
    try {
      const disp = await d.controller.ensureDispatchedWorkOrder('WO-100', '长程进度回复实测', '', {
        workerSuffix: 'W1',
        allowMultipleInstances: true,
      })
      const lease = d.leases.getByInstanceKey(disp.instanceKey)!
      const wClient = d.leases.clientForInstance(disp.instanceKey)
      const sig = new AbortController().signal

      // 1. Trigger a mention task so Worker holds an active claimed task on REAL T
      await realT.ctrl({
        action: 'trigger',
        work_order_id: 'WO-100',
        agent_id: lease.agentId,
        trigger_action: 'mention',
        event_ref: 'evt_prog_reply_1',
        text: '@W1 请批量下载对比这批原图，并中途汇报进展',
      })
      const evs = await wClient.pollEvents({ afterId: 0, limit: 20 })
      const ev = (evs.events ?? []).find(e => e.event_id === 'evt_prog_reply_1')!
      expect(ev).toBeDefined()
      await d.controller.handleDirectedOrgEvent(disp.instanceKey, {
        seqId: ev.id,
        event: ev.type,
        eventId: ev.event_id,
        hubInstanceId: '',
        envScope: 'prod',
        runId: lease.runId,
        workOrderId: 'WO-100',
        commandId: '',
        action: 'mentioned',
        instanceId: lease.instanceId,
        taskRef: ev.task_ref,
        taskRevision: ev.revision,
        triggerReason: ev.trigger_reason,
        data: { ...ev },
      })
      expect(d.leases.getByInstanceKey(disp.instanceKey)!.activeTaskState).toBe('claimed')

      const tools = d.makeTools(disp.ticketId)
      expect(tools.has('ops_reply_progress')).toBe(true)

      // 2. First `ops_reply_progress` via v1.1 MCP -> posts normal chat message, updates sidebar, keeps task `claimed` (non-terminal!)
      const r1 = (await tools.get('ops_reply_progress')!.execute({
        message: '正在下载并核对前两批相机原图',
        stage: 'working',
        step: 1,
        total: 3,
        next_step: '对比正常图与误报图的亮度差异',
        request_id: 'prply_e2e_1',
      }, sig)) as Record<string, unknown>
      expect(r1.ok).toBe(true)
      expect(r1.chat_posted).toBe(true)
      expect(r1.progress_updated).toBe(true)
      expect(r1.throttled).toBe(false)
      expect(r1.non_terminal).toBe(true)
      expect(r1.status).not.toBe('unknown')
      expect(d.leases.getByInstanceKey(disp.instanceKey)!.activeTaskState).toBe('claimed')

      // Verify REAL T task stays `claimed` (non-terminal!)
      const remoteMid = await wClient.mcpGetTask('WO-100', lease.runId, { task_ref: ev.task_ref!, revision: ev.revision ?? 1 })
      expect(String(remoteMid.state ?? '').toLowerCase()).toBe('claimed')

      // 3. Immediate second call within 60s -> soft-throttled (`200 OK`, `throttled: true`, `chat_posted: false`, NO error!)
      const r2 = (await tools.get('ops_reply_progress')!.execute({
        message: '继续核对第三批原图',
        step: 2,
        total: 3,
        request_id: 'prply_e2e_2',
      }, sig)) as Record<string, unknown>
      expect(r2.ok).toBe(true)
      expect(r2.throttled).toBe(true)
      expect(r2.chat_posted).toBe(false)
      expect(r2.progress_updated).toBe(true)
      expect(Number(r2.retry_after_sec)).toBeGreaterThan(0)
      expect(r2.non_terminal).toBe(true)
      expect(d.leases.getByInstanceKey(disp.instanceKey)!.activeTaskState).toBe('claimed')

      // 4. Direct HTTP `replyProgress` with same `request_id` replays idempotently without throwing or duplicating!
      const rReplay = await wClient.replyProgress('WO-100', {
        message: '正在下载并核对前两批相机原图',
        stage: 'working',
        step: 1,
        total: 3,
        next_step: '对比正常图与误报图的亮度差异',
        request_id: 'prply_e2e_1',
      }, sig)
      expect(rReplay.ok).toBe(true)
      expect(rReplay.idempotent_replay).toBe(true)

      // 5. Final conclusion via `ops_post_message` + `ops_finish_task(outcome="done")` seals cleanly
      await tools.get('ops_post_message')!.execute({ text: '已全部核对完毕，建议先清洁光源玻璃后复测。' }, sig)
      const fin = (await tools.get('ops_finish_task')!.execute({ outcome: 'done', summary: '长程对比完成并已回复' }, sig)) as Record<string, unknown>
      expect(fin.ok).toBe(true)
      expect(d.leases.getByInstanceKey(disp.instanceKey)!.activeTaskState).toBe('done')

      // 6. `kb_summary` role MUST NOT expose `ops_reply_progress` and REAL T rejects HTTP `replyProgress` with 403!
      const kbLease = await d.leases.ensureKbSummaryLease('WO-100', 'tk-kb-prply')
      const kbTools = opsWorkerTools(
        { leases: d.leases, workerMcp: d.workerMcp, archiver: d.archiver, stateDir: d.dir, cleanupWorkspaceOnClose: () => false },
        { id: 'tk-kb-prply', mandate: { basis: { meta: { workOrderId: 'WO-100' } } } } as never,
      )
      expect(kbTools.some(t => t.name === 'ops_reply_progress')).toBe(false)
      await expect(
        d.leases.clientForInstance(leaseKeyOf(kbLease)).replyProgress('WO-100', { message: 'kb_summary should be rejected' }, sig),
      ).rejects.toMatchObject({ status: 403 })

      d.assertZeroDirectMCalls()
    } finally {
      d.controller.dispose()
    }
  })

  it('Host dynamic long-task progress tracker: updates live sidebar heartbeat, auto-posts plain-language chat progress on silence >= 90s via REAL T, yields when model speaks, and stays silent on short/idle/kb_summary', async () => {
    // Verify plain-language translator covers PyCCD KB, machine capture, local analysis, and hides bookkeeping tools
    expect(describeWorkerToolActivityPlain('skill_search')).toEqual({ label: '查阅 PyCCD 知识库核对软件功能', stage: 'working' })
    expect(describeWorkerToolActivityPlain('ops_hub_execute', { tool: 'ui.capture' })).toEqual({ label: '采集目标机台现场截图', stage: 'waiting_tool' })
    expect(describeWorkerToolActivityPlain('pwsh', { command: 'secret_cmd' })).toEqual({ label: '在云端分析现场日志与图像数据', stage: 'working' })
    expect(describeWorkerToolActivityPlain('orchestrator_report')).toBeNull()

    let fakeNow = 1_760_000_000_000
    let turnActive = true
    const d = createDHost({
      isTurnRunning: () => turnActive,
      nowMs: () => fakeNow,
    })
    try {
      const disp = await d.controller.ensureDispatchedWorkOrder('WO-200', '长任务动态进度汇报实测', '', {
        workerSuffix: 'W1',
        allowMultipleInstances: true,
      })
      const lease = d.leases.getByInstanceKey(disp.instanceKey)!
      const wClient = d.leases.clientForInstance(disp.instanceKey)
      const sig = new AbortController().signal

      await realT.ctrl({
        action: 'trigger',
        work_order_id: 'WO-200',
        agent_id: lease.agentId,
        trigger_action: 'mention',
        event_ref: 'evt_dyn_prog_1',
        text: '@W1 请排查 WO-200 长时间批量检测误报问题',
      })
      const evs = await wClient.pollEvents({ afterId: 0, limit: 20 })
      const ev = (evs.events ?? []).find(e => e.event_id === 'evt_dyn_prog_1')!
      expect(ev).toBeDefined()
      await d.controller.handleDirectedOrgEvent(disp.instanceKey, {
        seqId: ev.id,
        event: ev.type,
        eventId: ev.event_id,
        hubInstanceId: '',
        envScope: 'prod',
        runId: lease.runId,
        workOrderId: 'WO-200',
        commandId: '',
        action: 'mentioned',
        instanceId: lease.instanceId,
        taskRef: ev.task_ref,
        taskRevision: ev.revision,
        triggerReason: ev.trigger_reason,
        data: { ...ev },
      })

      // 1. Turn starts and performs early tool steps (< 90s): live sidebar reflects real activity, 0 auto-chat messages!
      d.controller.recordWorkerTurnEvent(disp.ticketId, 'turn/start')
      d.controller.recordWorkerToolActivity(disp.ticketId, 'ops_get_work_order', {})
      d.controller.recordWorkerToolActivity(disp.ticketId, 'skill_search', { query: 'PyCCD 滤光' })
      fakeNow += 45_000
      expect(d.controller.formatLiveSidebarAction(disp.ticketId)).toContain('查阅 PyCCD 知识库核对软件功能')
      const progressReqsBefore = d.requestedUrls.filter(r => r.url.includes('/progress-reply')).length
      await d.controller.sendActiveHeartbeats(sig)
      expect(d.requestedUrls.filter(r => r.url.includes('/progress-reply')).length).toBe(progressReqsBefore)

      // 2. Worker switches to capturing machine screenshot and stays silent >= 90s -> host auto-posts dynamic plain-language progress!
      d.controller.recordWorkerToolActivity(disp.ticketId, 'ops_hub_execute', { tool: 'ui.capture' })
      fakeNow += 50_000 // total 95s since turn start
      await d.controller.sendActiveHeartbeats(sig)
      expect(d.requestedUrls.filter(r => r.url.includes('/progress-reply')).length).toBe(progressReqsBefore + 1)
      expect(d.leases.getByInstanceKey(disp.instanceKey)!.activeTaskState).toBe('claimed')

      const statsAfterAuto = await realT.ctrl({ action: 'stats' })
      const postedMsgs = (statsAfterAuto.messages as Array<Record<string, unknown>>) ?? []
      const autoMsg = [...postedMsgs].reverse().find(m => String(m.text ?? '').includes('采集目标机台现场截图'))
      expect(autoMsg).toBeDefined()
      expect(String(autoMsg!.text)).toContain('刚完成查阅 PyCCD 知识库核对软件功能')
      expect(String(autoMsg!.text)).not.toContain('ops_hub_execute')
      expect(String(autoMsg!.text)).not.toContain('skill_search')

      // 3. When the model itself speaks (`recordWorkerChatSpoken`), host yields and sends 0 duplicate auto-messages within repeat threshold!
      fakeNow += 60_000
      d.controller.recordWorkerChatSpoken(disp.ticketId, 'reply_progress')
      fakeNow += 80_000 // only 80s since model spoke (< 120s repeat threshold)
      await d.controller.sendActiveHeartbeats(sig)
      expect(d.requestedUrls.filter(r => r.url.includes('/progress-reply')).length).toBe(progressReqsBefore + 1)

      // 4. Turn ends -> handleWorkerIdle clears tracker and sends 0 auto-progress replies while idle
      turnActive = false
      await d.controller.handleWorkerIdle(disp.ticketId, sig)
      fakeNow += 300_000
      const sentWhileIdle = await d.controller.maybeSendDynamicProgressReply(d.leases.getByInstanceKey(disp.instanceKey)!, sig)
      expect(sentWhileIdle).toBe(false)

      d.assertZeroDirectMCalls()
    } finally {
      d.controller.dispose()
    }
  })

  it('Same-WO mid-turn @ steer absorption (absorb_task + nextStep steer + 60s reply_progress unlock + target_not_claimed race fallback) E2E against REAL Python T', async () => {
    let turnActive = true
    const steered: Array<{ ticketId: string; requestId: string; text: string }> = []
    const d = createDHost({
      isTurnRunning: () => turnActive,
      steerWorkerTurn: async (ticketId, requestId, text) => {
        steered.push({ ticketId, requestId, text })
      },
    })
    try {
      const disp = await d.controller.ensureDispatchedWorkOrder('WO-STEER-1', '同工单中途嵌入真实T联测', '', {
        workerSuffix: 'W1',
        allowMultipleInstances: true,
      })
      const lease = d.leases.getByInstanceKey(disp.instanceKey)!
      const wClient = d.leases.clientForInstance(disp.instanceKey)
      const tools = d.makeTools(disp.ticketId)
      const sig = new AbortController().signal

      const triggerWorkEventAndDeliver = async (eventId: string, messageId: string, text: string) => {
        const emitted = (await realT.ctrl({
          action: 'work_event',
          text,
          sender_name: '程庆宇',
          data: {
            event_id: eventId,
            type: 'agent.mentioned',
            work_order_id: 'WO-STEER-1',
            actor_id: lease.workerActorId,
            agent_id: lease.agentId,
            instance_id: lease.instanceId,
            run_id: lease.runId,
            binding_revision: lease.bindingRevision ?? 1,
            run_revision: lease.runRevision ?? 1,
            trigger_reason: 'direct_mention',
            sender_type: 'human',
            sender_id: 'human:eng1',
            message_id: messageId,
          },
        })) as { ok: boolean; data: { task_ref: string; revision: number } }
        expect(emitted.ok).toBe(true)
        const taskRef = emitted.data.task_ref
        const taskRevision = emitted.data.revision ?? 1
        await d.controller.handleDirectedOrgEvent(disp.instanceKey, {
          seqId: 0,
          event: 'agent.mentioned',
          eventId,
          hubInstanceId: '',
          envScope: 'prod',
          runId: lease.runId,
          workOrderId: 'WO-STEER-1',
          commandId: '',
          action: 'mentioned',
          instanceId: lease.instanceId,
          taskRef,
          taskRevision,
          triggerReason: 'direct_mention',
          triggerMessageId: messageId,
          data: {
            event_id: eventId,
            task_ref: taskRef,
            revision: taskRevision,
            trigger_reason: 'direct_mention',
            trigger_message_id: messageId,
            sender_id: 'human:eng1',
            sender_name: '程庆宇',
            sender_type: 'human',
            text,
          },
        })
        return { task_ref: taskRef, revision: taskRevision }
      }

      // 1. Primary task WO_TASK_* starts running on REAL T
      const ev1 = await triggerWorkEventAndDeliver('evt_real_steer_1', 'msg_steer_1', '@W2 开始排查产线相机掉帧')
      expect(d.workerMcp.getInboxTask(disp.instanceKey, ev1.task_ref, ev1.revision)).toMatchObject({ state: 'dispatched' })
      expect(d.leases.getByInstanceKey(disp.instanceKey)!.activeTaskRef).toBe(ev1.task_ref)
      expect(d.leases.getByInstanceKey(disp.instanceKey)!.activeTaskState).toBe('claimed')

      // Consume REAL T's 60s progress-reply soft throttle window (2nd call throttled!)
      const pr1 = (await tools.get('ops_reply_progress')!.execute({ message: '已开始拉取日志并核对帧率曲线' }, sig)) as Record<string, unknown>
      expect(pr1.chat_posted).toBe(true)
      expect(pr1.throttled).toBe(false)
      const pr2 = (await tools.get('ops_reply_progress')!.execute({ message: '紧接再发一次应触发60秒节流' }, sig)) as Record<string, unknown>
      expect(pr2.throttled).toBe(true)
      expect(pr2.chat_posted).toBe(false)

      // 2. Mid-turn @ #1 arrives while W2 is running -> D calls REAL T `absorb_task` + `steerWorkerTurn`, AND T unlocks 60s throttle!
      const ev2 = await triggerWorkEventAndDeliver('evt_real_steer_2', 'msg_steer_2', '@W2 顺便把温度曲线也一起看下')
      expect(steered).toHaveLength(1)
      expect(steered[0]!.requestId).toBe(`ops:steer:${ev2.task_ref}:${ev2.revision}`)
      expect(steered[0]!.text).toContain('顺便把温度曲线也一起看下')
      expect(steered[0]!.text).toContain('ops_reply_progress')
      expect(d.workerMcp.getInboxTask(disp.instanceKey, ev2.task_ref, ev2.revision)?.state).toBe('absorbed')

      // REAL T `get_task` confirms state='absorbed' & absorbed_into_task_ref === ev1.task_ref
      const gt2 = await wClient.mcpGetTask('WO-STEER-1', lease.runId, { task_ref: ev2.task_ref, revision: ev2.revision }, sig)
      expect(gt2.state).toBe('absorbed')
      expect(gt2.absorbed_into_task_ref).toBe(ev1.task_ref)

      // Immediate ops_reply_progress right after absorb_task MUST bypass the prior 60s throttle on REAL T!
      const pr3 = (await tools.get('ops_reply_progress')!.execute({ message: '已收到您的补充指令，已并入当前排查轮次，会顺带核查温度曲线。' }, sig)) as Record<string, unknown>
      expect(pr3.chat_posted).toBe(true)
      expect(pr3.throttled).toBe(false)

      // 3. Mid-turn @ #2 arrives while W2 is still running -> absorbed_count_on_target=2, steered immediately!
      const ev3 = await triggerWorkEventAndDeliver('evt_real_steer_3', 'msg_steer_3', '@W2 再核对一下昨天的光源电流记录')
      expect(steered).toHaveLength(2)
      expect(steered[1]!.text).toContain('第 2 条')
      expect(steered[1]!.text).toContain('昨天的光源电流记录')
      expect(d.workerMcp.getInboxTask(disp.instanceKey, ev3.task_ref, ev3.revision)?.state).toBe('absorbed')

      // 4. Primary turn finishes -> absorbed tasks are NEVER re-claimed!
      const fin1 = (await tools.get('ops_finish_task')!.execute({ outcome: 'done', summary: '排查与两项中途补充均已完成' }, sig)) as Record<string, unknown>
      expect(fin1.ok).toBe(true)
      turnActive = false
      await d.controller.handleWorkerIdle(disp.ticketId, sig)
      expect(d.workerMcp.listPendingInboxTasks(disp.instanceKey)).toHaveLength(0)

      // 5. Race test (`409 target_not_claimed` on REAL T): simulate local lease still believing ev1 is claimed + turnActive=true,
      //    while ev1 is ALREADY completed on REAL T -> absorb_task returns target_not_claimed -> D seamlessly falls back to claim_task(ev4)!
      d.leases.updateControlStateByKey(disp.instanceKey, {
        activeTaskRef: ev1.task_ref,
        activeTaskRevision: ev1.revision,
        activeTaskState: 'claimed',
      })
      turnActive = true
      const ev4 = await triggerWorkEventAndDeliver('evt_real_steer_4', 'msg_steer_4', '@W2 刚才那轮刚结束后的新追问')
      expect(steered).toHaveLength(2) // NOT steered!
      expect(d.workerMcp.getInboxTask(disp.instanceKey, ev4.task_ref, ev4.revision)?.state).toBe('dispatched')
      expect(d.leases.getByInstanceKey(disp.instanceKey)!.activeTaskRef).toBe(ev4.task_ref)
      expect(d.leases.getByInstanceKey(disp.instanceKey)!.activeTaskState).toBe('claimed')

      await tools.get('ops_finish_task')!.execute({ outcome: 'done', summary: '新追问完成' }, sig)
      d.assertZeroDirectMCalls()
    } finally {
      d.controller.dispose()
    }
  })
})
