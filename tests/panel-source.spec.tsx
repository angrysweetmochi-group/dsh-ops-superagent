// @vitest-environment jsdom
/** Ops Source status and settings panel tests: masking botToken, preserving secrets, setup errors, and dropped replies. */
import { expect, it } from 'vitest'
import { zh } from '../src/client/locales.ts'
import { usePanel, mount, remount, all, tab, click, type, text, field, at } from './fixtures/panel.tsx'
import { server, problemOf, droppedReply } from './fixtures/panel-server.ts'

usePanel()

it('shows ops Source status, health diagnostics, and opens its settings from a setup problem', async () => {
  await mount()
  await click(zh['tab.source'])
  expect(document.querySelector('.dt-status-title')?.textContent).toBe(zh.statusTitle)
  expect(all('.dt-form > .dt-list > .dt-row .dt-row-name').map(title => title.textContent)).toEqual(['工单协作平台 (ops-platform-v3)'])
  expect(all('.dt-card')).toHaveLength(0)

  server.setup = { ...server.setup, problem: problemOf('opsTokenUnset'), accounts: null }
  await remount()
  await click(zh['tab.source'])
  await click(zh.sourceOpenSettings)
  expect(tab(zh['tab.settings']).getAttribute('aria-selected')).toBe('true')
  expect(document.querySelector('.dt-settings-link[aria-current="page"]')?.textContent).toBe(zh['term.source'])
  expect(all('.dt-card')[0]!.textContent).toContain(`部署检查未通过：${zh['setup.opsTokenUnset']}`)
})

it('masks botToken on load and preserves the existing stored secret when saving other fields', async () => {
  at({ page: 'settings', query: { group: 'source', source: 'ops' } })
  await mount()
  const tokenInput = field<HTMLInputElement>('主控机器人令牌 (bot:resolver)')
  // Plaintext token must NEVER appear in the DOM
  expect(tokenInput.value).toContain('...')
  expect(tokenInput.value).not.toBe('opsbot_secret_1234567890')
  expect(text()).not.toContain('opsbot_secret_1234567890')

  // Editing analysisHost while leaving botToken masked preserves the real stored secret
  await type(field<HTMLInputElement>('本机分析主机名'), 'AG-09')
  await click(zh.save)
  expect(server.settings.sources.ops!.config).toMatchObject({
    analysisHost: 'AG-09',
    botToken: 'opsbot_secret_1234567890',
  })
})

it('shows setup refusal on invalid botToken and warns about restart when changing platform URL', async () => {
  at({ page: 'settings', query: { group: 'source', source: 'ops' } })
  await mount()
  await type(field<HTMLInputElement>('主控机器人令牌 (bot:resolver)'), 'opsbot_broken')
  expect(document.querySelector('.dt-savebar')?.textContent).toContain('2 个进行中的派工会中断')
  await click(zh.save)
  expect(text()).toContain('拒绝了当前机器人令牌')
})

it('lists messages dropped in the last day under the ops Source', async () => {
  server.dropped = [droppedReply('m1', 1, 'ops', 'channelGone'), droppedReply('m0', 30, 'ops', 'channelGone')]
  await mount()
  await click(zh['tab.source'])
  await click(`${zh.sourceDroppedTitle} 1`)
  expect(text()).toContain('Reply m1')
  expect(text()).not.toContain('Reply m0')
})
