import type { AcpCatalogBackend } from './virtual-catalog.js'

// The first prefix is the emitted spelling. The remaining spellings are accepted on input.
const sessionPrefixes = {
  antigravity: ['acp', 'agy', 'antigravity'],
  'antigravity-desktop': ['antigravity-desktop'],
  cursor: ['cursor'],
  claude: ['claude'],
  opencode: ['opencode'],
  pi: ['pi'],
  hermes: ['hermes'],
} as const satisfies Record<AcpCatalogBackend | 'antigravity-desktop', readonly string[]>

const prefixes = new Map<string, string>(Object.entries(sessionPrefixes).flatMap(([backend, names]) =>
  names.map(name => [name, backend] as const)))

export function sessionPrefix(backend: AcpCatalogBackend): string {
  return sessionPrefixes[backend][0] + ':'
}

export function formatBackendSessionId(backend: AcpCatalogBackend, nativeId: string): string {
  return sessionPrefix(backend) + nativeId
}

export function parseAcpSessionId(raw: string, fallbackBackend?: string) {
  const separator = raw.indexOf(':')
  const prefix = separator < 0 ? undefined : prefixes.get(raw.slice(0, separator))
  const nativeId = prefix === undefined ? raw : raw.slice(separator + 1)
  return { backend: prefix ?? fallbackBackend, nativeId, canonicalKey: formatBackendSessionId('antigravity', nativeId) }
}

export function isPrefixedAcpSessionId(raw: string): boolean {
  const separator = raw.indexOf(':')
  return separator > 0 && prefixes.has(raw.slice(0, separator))
}

export function parseScopedAcpSessionId(raw: string): { backend: AcpCatalogBackend; nativeId: string; canonicalId: string } | undefined {
  if (!isPrefixedAcpSessionId(raw)) return undefined
  const parsed = parseAcpSessionId(raw)
  const owner = (parsed.backend === 'antigravity-desktop' ? 'antigravity' : parsed.backend) as AcpCatalogBackend | undefined
  if (!owner || !/^[A-Za-z0-9_-]{1,240}$/.test(parsed.nativeId)) return undefined
  return { backend: owner, nativeId: parsed.nativeId, canonicalId: formatBackendSessionId(owner, parsed.nativeId) }
}

export function nativeAcpId(sessionId: string, backend: AcpCatalogBackend, allowUnprefixed = false): string {
  const parsed = parseAcpSessionId(sessionId, allowUnprefixed ? backend : undefined)
  const owner = parsed.backend === 'antigravity-desktop' ? 'antigravity' : parsed.backend
  if (owner !== backend || !parsed.nativeId) throw new Error('The selected Session does not belong to the virtual harness.')
  return parsed.nativeId
}

export function toNativeSessionId(raw: string): string {
  return parseAcpSessionId(raw).nativeId
}

export function toAcpSessionKey(raw: string): string {
  return parseAcpSessionId(raw).canonicalKey
}
