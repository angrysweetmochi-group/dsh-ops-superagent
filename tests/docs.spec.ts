/** Documentation integrity, consecutive numbering, link resolution, and repository secret-leak checks. */
import { existsSync, readdirSync, readFileSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { describe, expect, it } from 'vitest'

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const NUMBERED = /^(\d{3})-[a-z0-9-]+\.md$/
const numbered = readdirSync(join(ROOT, 'docs')).filter(name => NUMBERED.test(name)).sort()
const entries = ['README.md', 'SETUP.md']
const documents = [...entries, ...readdirSync(join(ROOT, 'docs')).filter(name => name.endsWith('.md')).map(name => `docs/${name}`)]
const read = (path: string): string => readFileSync(join(ROOT, path), 'utf8')

function links(file: string): string[] {
  return [...readFileSync(file, 'utf8').matchAll(/\]\(([^)\s]+)\)/g)]
    .map(match => match[1]!.split('#')[0]!)
    .filter(target => target && !/^[a-z]+:/.test(target))
}

function walkFiles(dir: string): string[] {
  const full = join(ROOT, dir)
  if (!existsSync(full)) return []
  return readdirSync(full, { recursive: true, withFileTypes: true })
    .filter(entry => entry.isFile())
    .map(entry => join(entry.parentPath, entry.name))
}

describe('documentation and repository hygiene', () => {
  it('numbers docs consecutively from 001', () => {
    expect(numbered).toEqual(['001-architecture.md', '002-windows-deploy.md', '003-external-skills.md', '004-browser-use.md'])
  })

  it('resolves every local Markdown link across README, SETUP, and docs', () => {
    const files = [...entries.map(name => join(ROOT, name)), ...numbered.map(name => join(ROOT, 'docs', name))]
    const missing = files.flatMap(file =>
      links(file)
        .filter(target => !existsSync(resolve(dirname(file), target)))
        .map(target => `${file.slice(ROOT.length + 1)} -> ${target}`),
    )
    expect(missing).toEqual([])
  })

  it('leaves no merge conflict markers in any document', () => {
    expect(documents.filter(path => /^(<{7}|>{7}) /m.test(read(path)))).toEqual([])
  })

  it('contains zero real secret tokens or private keys across shipped source, scripts, prompts, and docs', () => {
    const secretPatterns = [
      /opsbot_[A-Za-z0-9]{16,}/,
      /opsworker_[A-Za-z0-9]{16,}/,
      /BEGIN (RSA|EC|OPENSSH|PRIVATE) KEY/,
    ]
    const shipped = [
      ...entries.map(f => join(ROOT, f)),
      ...walkFiles('src'),
      ...walkFiles('scripts'),
      ...walkFiles('launcher'),
      ...walkFiles('docs'),
      ...walkFiles('prompts'),
      ...walkFiles('skills'),
      ...walkFiles('examples'),
    ]
    const leaks: string[] = []
    for (const file of shipped) {
      const content = readFileSync(file, 'utf8')
      for (const re of secretPatterns) {
        if (re.test(content)) leaks.push(`${file.slice(ROOT.length + 1)} matched ${re}`)
      }
    }
    expect(leaks).toEqual([])
  })
})
