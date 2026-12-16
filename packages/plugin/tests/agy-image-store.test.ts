import { expect, it } from 'vitest'
import { mkdir, mkdtemp, realpath, rm, symlink, utimes, writeFile } from 'node:fs/promises'
import { createHash } from 'node:crypto'
import { join } from 'node:path'
import { tmpdir } from 'node:os'
import { readAgyImage, agyImageReferences, stripAgyImageReferences } from '../src/acp/adapters/antigravity/image-store.js'

it('reads historical private attachments for their original session and preserves metadata-only reads', async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), 'agy-history-')))
  const folder = join(root, createHash('sha256').update('session').digest('hex'))
  const name = '6af161e863c34bbb8c3770237ac396f0.png'
  const path = join(folder, name)
  const data = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/l9sAAAAASUVORK5CYII='
  try {
    await mkdir(folder, { mode: 0o700 })
    await writeFile(path, Buffer.from(data, 'base64'), { mode: 0o600 })
    const prompt = 'Inspect this\n<AGY_REMOTE_IMAGES>\nUser attached images.\n' + JSON.stringify([path]) + '\n</AGY_REMOTE_IMAGES>'
    expect(stripAgyImageReferences(prompt)).toBe('Inspect this')
    expect(agyImageReferences(prompt)).toEqual([path])
    await expect(readAgyImage('session', path, root)).resolves.toMatchObject({ type: 'image', data })
    const ref = await readAgyImage('session', path, root, true)
    expect(ref).toMatchObject({ attachment: { width: 1, height: 1 } })
    expect(ref).not.toHaveProperty('data')
    await expect(readAgyImage('other', path, root)).resolves.toBeUndefined()
    const old = new Date(Date.now() - 31 * 24 * 60 * 60 * 1000)
    await utimes(path, old, old)
    await expect(readAgyImage('session', path, root)).resolves.toBeUndefined()
    await rm(path)
    await symlink(join(root, 'other'), path)
    await expect(readAgyImage('session', path, root)).resolves.toBeUndefined()
  } finally { await rm(root, { recursive: true, force: true }) }
})
