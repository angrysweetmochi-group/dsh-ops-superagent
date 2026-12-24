/**
 * Cloud-host local F2 unified skill router tools (`f2_discover` & `f2_call`) for `dsh-ops-superagent` (CM-014 Scheme A).
 *
 * Exposes the exact two fixed CM-014 MCP tools onto Router and normal work-order Worker sessions when
 * a trusted local F2 entry is active (`mode === 'f2'`), preserving visual MCP image outputs via DSH
 * `ctx.attachments` without duplicating base64 into text payloads.
 * Strictly NOT registered on `kb_summary` archive Workers (and additionally guarded by `Sessions.workOnly`).
 */
import type { Agent } from '@deepseek-ai/dsh-agent'
import type { ImageAttachmentRef, ImageMediaType } from '@deepseek-ai/dsh-attachment'
import { z } from 'zod'
import type { F2ImageBlock, LocalF2Router } from '../../ops/f2-local.ts'
import { tool, type Tool } from './tool.ts'

/** Internal property key read by `Sessions.registerTool` to render multiple image attachments without leaking into JSON text. */
export const F2_RENDER_IMAGES_KEY = '_f2_render_images'

const F2DiscoverSchema = z.object({
  target: z.string().trim().min(1).optional().describe('已发现的云端本机目标别名；catalog 不传时列出云端全部已登记软件摘要，指定 target 查看该实例动作表与技能/资源列表。'),
  op: z.enum(['catalog', 'describe', 'skill.read', 'resource.read']).default('catalog')
    .describe('操作类型：catalog 查目录摘要/动作表；describe 查单个动作参数与说明；skill.read / resource.read 按需分段读取技能或资料正文。'),
  id: z.string().trim().min(1).optional().describe('describe / skill.read / resource.read 必填的动作或资料 id。'),
  offset: z.number().int().min(0).optional().describe('skill.read / resource.read 的分页字节偏移量（首页 0，续页填上一页返回的 next_offset）。'),
  length: z.number().int().min(1).optional().describe('skill.read / resource.read 单页最大字节数。'),
}).strict()

const F2CallSchema = z.object({
  target: z.string().trim().min(1).optional().describe('已发现的云端本机目标别名（存在多个实例时必填以锁定目标，防止串实例）。'),
  channel: z.enum(['cli', 'mcp']).describe('调用通道：cli 原样转发命令词数组（不做 Shell 拼接），mcp 调用原工具名与参数对象。'),
  argv: z.array(z.string().min(1)).min(1).optional().describe('channel="cli" 时的命令词数组（省略软件名）。'),
  stdin: z.unknown().optional().describe('channel="cli" 时可选的 JSON 标准输入，保持原类型。'),
  name: z.string().trim().min(1).optional().describe('channel="mcp" 时的原生工具名。'),
  arguments: z.record(z.string(), z.unknown()).optional().describe('channel="mcp" 时的参数对象（省略默认 {}）。'),
}).strict()

const SUPPORTED_IMAGE_MEDIA_TYPES = new Set<ImageMediaType>([
  'image/png',
  'image/jpeg',
  'image/webp',
  'image/gif',
])

async function attachF2Images(
  images: readonly F2ImageBlock[],
  agent?: Agent,
): Promise<{ refs: ImageAttachmentRef[]; meta: Array<{ mimeType: string; bytes: number; attached: boolean }> }> {
  const refs: ImageAttachmentRef[] = []
  const meta: Array<{ mimeType: string; bytes: number; attached: boolean }> = []
  const attachments = agent?.ctx?.get?.('attachments')
  for (let i = 0; i < images.length; i++) {
    const img = images[i]!
    const bytes = Buffer.from(img.data, 'base64')
    let attached = false
    if (attachments && typeof attachments.saveImage === 'function' && SUPPORTED_IMAGE_MEDIA_TYPES.has(img.mimeType as ImageMediaType)) {
      try {
        const ref = await attachments.saveImage({
          data: bytes,
          mediaType: img.mimeType as ImageMediaType,
          name: `f2-local-${i + 1}.${img.mimeType.slice(6)}`,
        })
        refs.push(ref)
        attached = true
      } catch { /* Fall back to lightweight metadata if attachment store rejects the raster. */ }
    }
    meta.push({ mimeType: img.mimeType, bytes: bytes.length, attached })
  }
  return { refs, meta }
}

/**
 * Builds the fixed CM-014 `f2_discover` and `f2_call` tool pair backed by `router`.
 * Always returns exactly 2 tools regardless of how many local providers or actions are discovered.
 */
export function f2LocalTools(router: LocalF2Router, agent?: Agent): Tool[] {
  return [
    tool({
      name: 'f2_discover',
      description: '发现并按需读取云端电脑本机已接入 F2 统一入口的软件摘要、动作表、参数说明、技能与资料（仅面向云端本机软件，如云端 PyCCD/原生 CLI/显式开启的在线知识库；远端现场机台请继续使用 ops_hub_catalog / ops_hub_describe）。',
      schema: F2DiscoverSchema,
      execute: async (args, signal) => {
        const res = await router.discover(args, signal)
        return res.envelope
      },
    }),
    tool({
      name: 'f2_call',
      description: '调用云端电脑本机已通过 F2 发现的专用软件能力（channel="cli" 原样透传命令词数组，channel="mcp" 调用原生工具并保留图像输出；仅面向云端本机软件，远端现场机台请继续使用 ops_hub_execute；若返回 result_unknown 表示结果未确认且未自动重试，切勿盲目重放或切换实例）。',
      schema: F2CallSchema,
      execute: async (args, signal) => {
        const res = await router.call(args, signal)
        if (res.images.length === 0) {
          return res.envelope
        }
        const { refs, meta } = await attachF2Images(res.images, agent)
        const payload: Record<string, unknown> = {
          ...res.envelope,
          visual_blocks: meta,
        }
        if (refs.length > 0) {
          payload[F2_RENDER_IMAGES_KEY] = refs
        }
        return payload
      },
    }),
  ]
}
