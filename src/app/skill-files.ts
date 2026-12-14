/** Loads packaged built-in skill definitions, prompt templates, and operator-installed external skills from disk. */
import { existsSync, readdirSync, readFileSync, type Dirent } from 'node:fs'
import { join } from 'node:path'
import { packagePath } from '../infra/paths.ts'

export interface LoadedSkill {
  name: string
  description: string
  content: string
  path: string
}

function packaged(...parts: string[]): { path: string; text: string } {
  const path = packagePath(...parts)
  let text: string
  try { text = readFileSync(path, 'utf8').replaceAll('\r\n', '\n') }
  catch (error) {
    throw (error as NodeJS.ErrnoException).code === 'ENOENT' ? new Error(`Missing packaged file: ${path}`, { cause: error }) : error
  }
  if (!text.trim()) throw new Error(`Empty packaged file: ${path}`)
  return { path, text }
}

function parseSkillMarkdown(text: string, fallbackName: string, path: string): LoadedSkill {
  const normalized = text.replaceAll('\r\n', '\n')
  const match = /^---\n([\s\S]*?)\n---\n+([\s\S]*)$/.exec(normalized)
  if (match) {
    const header = match[1]!
    const body = match[2]!.trim()
    const nameMatch = /^name:\s*(.+)$/m.exec(header)
    const descMatch = /^description:\s*(.+)$/m.exec(header)
    const name = (nameMatch?.[1] ?? fallbackName).trim().replace(/^['"]|['"]$/g, '')
    const description = (descMatch?.[1] ?? body.replace(/\s+/g, ' ').slice(0, 120)).trim().replace(/^['"]|['"]$/g, '')
    return { name, description, content: body, path }
  }
  const body = normalized.trim()
  return { name: fallbackName, description: body.replace(/\s+/g, ' ').slice(0, 120) || 'External operator skill.', content: body, path }
}

function loadBundled(dirName: string): LoadedSkill {
  const { path, text } = packaged('skills', dirName, 'SKILL.md')
  return parseSkillMarkdown(text, dirName, path)
}

export const bundledSkills = {
  ops: loadBundled('dsh-ops-workorder'),
}

/**
 * Scans the shared operator external skills directory (`<skillsDir>/<skill>/SKILL.md` and `<skillsDir>/<skill>.md`)
 * so skills installed by the operator via the local Router session are immediately available to all Workers.
 */
export function scanExternalSkills(skillsDir: string): LoadedSkill[] {
  if (!skillsDir || !existsSync(skillsDir)) return []
  const out: LoadedSkill[] = []
  const seen = new Set<string>()
  let entries: Dirent<string>[]
  try {
    entries = readdirSync(skillsDir, { withFileTypes: true, encoding: 'utf8' })
  } catch {
    return []
  }
  for (const entry of entries) {
    let skillPath = ''
    let fallbackName = ''
    if (entry.isDirectory()) {
      const candidate = join(skillsDir, entry.name, 'SKILL.md')
      if (existsSync(candidate)) {
        skillPath = candidate
        fallbackName = entry.name
      }
    } else if (entry.isFile() && entry.name.toLowerCase().endsWith('.md') && entry.name.toLowerCase() !== 'readme.md') {
      skillPath = join(skillsDir, entry.name)
      fallbackName = entry.name.replace(/\.md$/i, '')
    }
    if (!skillPath) continue
    try {
      const text = readFileSync(skillPath, 'utf8')
      if (!text.trim()) continue
      const parsed = parseSkillMarkdown(text, fallbackName, skillPath)
      if (!parsed.name || seen.has(parsed.name)) continue
      seen.add(parsed.name)
      out.push(parsed)
    } catch { /* Ignore unreadable skill file rather than breaking session startup. */ }
  }
  return out.sort((a, b) => a.name.localeCompare(b.name))
}

/**
 * Loads a built-in prompt file (`prompts/<name>.md`).
 */
export function promptFile(name: string): string {
  const paragraphs = packaged('prompts', `${name}.md`).text.trim().split(/\n(?:[ \t]*\n)+/)
  return paragraphs.map(paragraph => paragraph.split('\n').map(line => line.trim()).join(' ')).join('\n')
}
