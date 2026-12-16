import { chmod, mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { antigravitySpawnEnv, resolveAntigravityBinary } from '../src/acp/adapters/antigravity-process.js'

let directory: string
beforeEach(async () => { directory = await mkdtemp(join(tmpdir(), 'agy-detox-')) })
afterEach(async () => {
  await rm(directory, { recursive: true, force: true })
})

it('uses an executable user installation before the service fallback', async () => {
  vi.stubEnv('HOME', directory)
  vi.stubEnv('USERPROFILE', directory)
  try {
    await mkdir(join(directory, '.local/bin'), { recursive: true })
    const path = join(directory, '.local/bin/agy')
    await writeFile(path, '', { mode: 0o600 })
    if (process.platform !== 'win32') expect(resolveAntigravityBinary()).not.toBe(path)
    await chmod(path, 0o700)
    expect(resolveAntigravityBinary('agy')).toBe(path)
    expect(resolveAntigravityBinary('custom-agy')).toBe('custom-agy')
  } finally { vi.unstubAllEnvs() }
})

it('selects SSH token storage for Linux headless launches and existing file tokens', async () => {
  const desktop = { HOME: directory, WAYLAND_DISPLAY: 'wayland-0' }
  expect(antigravitySpawnEnv(desktop)).toBe(desktop)
  const headless = { HOME: directory }
  if (process.platform === 'linux') expect(antigravitySpawnEnv(headless).SSH_CONNECTION).toBe('127.0.0.1 0 127.0.0.1 22')
  else expect(antigravitySpawnEnv(headless)).toBe(headless)
  if (process.platform === 'linux') {
    const service = { HOME: directory, DISPLAY: ':10.0', INVOCATION_ID: 'systemd-unit-1' }
    expect(antigravitySpawnEnv(service).SSH_CONNECTION).toBe('127.0.0.1 0 127.0.0.1 22')
  }
  const tokenDir = join(directory, '.gemini/antigravity-cli')
  await mkdir(tokenDir, { recursive: true })
  await writeFile(join(tokenDir, 'antigravity-oauth-token'), '')
  for (const env of [desktop, { HOME: directory }]) {
    if (process.platform === 'linux') {
      expect(antigravitySpawnEnv(env)).toEqual({ ...env, SSH_CONNECTION: '127.0.0.1 0 127.0.0.1 22' })
    } else expect(antigravitySpawnEnv(env)).toBe(env)
  }
  for (const key of ['SSH_CONNECTION', 'SSH_CLIENT', 'SSH_TTY']) {
    const ssh = { HOME: directory, [key]: 'existing' }
    expect(antigravitySpawnEnv(ssh)).toBe(ssh)
  }
})
