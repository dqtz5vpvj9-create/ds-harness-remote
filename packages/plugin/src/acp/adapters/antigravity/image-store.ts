import { promises as fs, realpathSync, constants } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, basename } from 'node:path'
import { createHash } from 'node:crypto'
import { AGY_MAX_IMAGE_BYTES, AGY_MAX_IMAGES, acpImageContent, parseAcpImage, imageDimensionsFromBytes, validateAcpImageDimensions } from '../../image-content.js'

const EXTENSIONS: Record<string, string> = { 'image/png': 'png', 'image/jpeg': 'jpg', 'image/webp': 'webp', 'image/gif': 'gif' }
const IMAGE_NAME = /^[0-9a-f-]{32,36}\.(png|jpg|webp|gif)$/
const TTL = 30 * 24 * 60 * 60 * 1000
export const AGY_IMAGE_ROOT = join(realpathSync(tmpdir()), `dsh-remote-agy-images-${process.getuid?.() ?? 'user'}`)
const sessionFolder = (sessionId: string) => createHash('sha256').update(sessionId).digest('hex')

async function privateDirectory(path: string): Promise<void> {
  const info = await fs.lstat(path)
  if (!info.isDirectory() || info.isSymbolicLink() || await fs.realpath(path) !== path
    || (process.getuid && (info.uid !== process.getuid() || (info.mode & 0o077) !== 0))) throw new Error('Invalid AGY image cache directory.')
}

const trailingImages = /(?:^|\n)<AGY_REMOTE_IMAGES>\nUser attached images\.(?: Use view_file to inspect these images before answering\.)?\n([^\n]+)\n<\/AGY_REMOTE_IMAGES>$/

export function stripAgyImageReferences(text: string): string {
  return text.replace(trailingImages, '')
}

export function agyImageReferences(text: string): string[] {
  const block = trailingImages.exec(text)
  if (!block) return []
  try {
    const value: unknown = JSON.parse(block[1]!)
    return Array.isArray(value) && value.length <= AGY_MAX_IMAGES ? value.filter((path): path is string => typeof path === 'string') : []
  } catch { return [] }
}

export async function readAgyImage(sessionId: string, path: string, root = AGY_IMAGE_ROOT, omitImageData = false): Promise<Record<string, unknown> | undefined> {
  const name = basename(path)
  if (!IMAGE_NAME.test(name) || path !== join(root, sessionFolder(sessionId), name)) return undefined
  try {
    await privateDirectory(root)
    await privateDirectory(join(root, sessionFolder(sessionId)))
    const info = await fs.lstat(path)
    if (!info.isFile() || info.isSymbolicLink() || info.size <= 0 || info.size > AGY_MAX_IMAGE_BYTES || Date.now() - info.mtimeMs > TTL) return undefined
    const file = await fs.open(path, constants.O_RDONLY | (constants.O_NOFOLLOW ?? 0))
    try {
      const current = await file.stat()
      if (current.ino !== info.ino || current.dev !== info.dev || current.size !== info.size) return undefined
      const mediaType = Object.entries(EXTENSIONS).find(([, ext]) => name.endsWith(`.${ext}`))?.[0]
      if (!mediaType) return undefined
      if (omitImageData) {
        const headerCap = Math.min(current.size, mediaType === 'image/jpeg' ? 196_608 : 64)
        const headerBuf = Buffer.allocUnsafe(headerCap)
        let readTotal = 0
        while (readTotal < headerCap) {
          const { bytesRead } = await file.read(headerBuf, readTotal, headerCap - readTotal, readTotal)
          if (!bytesRead) break
          readTotal += bytesRead
        }
        const dimensions = imageDimensionsFromBytes(mediaType, headerBuf.subarray(0, readTotal))
        if (!validateAcpImageDimensions(dimensions)) return undefined
        return {
          type: 'image',
          attachment: { attachmentId: `agy-image:${name}`, mediaType, bytes: current.size, ...dimensions },
          mediaType,
        }
      }
      const image = parseAcpImage({ type: 'image', mimeType: mediaType, data: (await file.readFile()).toString('base64') })
      return acpImageContent(image, `agy-image:${name}`)
    } finally { await file.close() }
  } catch { return undefined }
}
