import { test } from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync, readdirSync } from 'node:fs'

const root = new URL('../../', import.meta.url)
const compose = readFileSync(new URL('compose.base.yml', root), 'utf8')
const sources = new URL('services/platform-runtime/src/main/kotlin/', root)

test('every setting of the order API can be set through compose', () => {
  const used = new Set(
    readdirSync(sources, { recursive: true })
      .filter((file) => file.endsWith('.kt'))
      .flatMap((file) => readFileSync(new URL(file, sources), 'utf8').match(/(?<=")EXTERNAL_API_[A-Z_]+(?=")/g) ?? [])
  )
  assert.ok(used.has('EXTERNAL_API_AUTH_MODE'))
  const missing = [...used].filter((name) => !compose.includes(`\n  ${name}: "\${${name}:-`))
  assert.deepEqual(missing, [], 'set in the shell, these would be ignored without a word')
})
