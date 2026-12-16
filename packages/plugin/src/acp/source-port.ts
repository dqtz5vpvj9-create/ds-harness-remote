import { join } from 'node:path'
import type { AntigravityEngineHost } from './antigravity-engine-host.js'
import { nativeAcpId } from './session-id-codec.js'
import type { AcpCatalogBackend } from './virtual-catalog.js'
import type { AcpClientLike } from './virtual-contract.js'
import { AcpVirtualHarness } from './virtual-harness.js'

export type AcpDirectClient = AcpClientLike & { closeAll(): Promise<void> }
export type AcpSourceConnection =
  | AntigravityEngineHost
  | ((binding: { readonly direct: true }) => AcpDirectClient)

/** An independent local owner peer; no global active-host or publisher slot. */
export function createAcpSourcePort(
  connectOrHost: AcpSourceConnection,
  host: { deviceId: string; name: string },
  backend: AcpCatalogBackend = 'antigravity',
  storageDir?: string,
  canCreate?: () => boolean,
) {
  function nativeSessionId(raw: string) {
    return nativeAcpId(raw, backend, true)
  }
  const client = typeof connectOrHost === 'function'
    ? connectOrHost({ direct: true })
    : connectOrHost.createDirectClient()
  const stateFilePath = storageDir ? join(storageDir, 'virtual-state.sqlite') : undefined
  const facade = new AcpVirtualHarness(
    client,
    host,
    backend,
    undefined,
    undefined,
    stateFilePath,
  )
  return {
    ...(canCreate ? { canCreate } : {}),
    capabilities: () => facade.sourceCapabilities(),
    list: () => facade.sourceCatalog(),
    resolve: (nativeId: string) => facade.sourceMetadata(nativeSessionId(nativeId)),
    approve: (
      nativeId: string,
      requestId: string,
      decision: 'accept' | 'acceptForSession' | 'decline' | 'cancel',
      signal: AbortSignal,
      response?: Record<string, unknown>,
    ) => facade.sourceApprove(nativeSessionId(nativeId), requestId, decision, signal, response),
    read: (
      nativeId: string,
      options?: {
        knownCount?: number
        anchorEvent?: object
        knownRevision?: number
        committedCount?: number
        committedAnchor?: object
        committedRevision?: number
      },
    ) => facade.sourceSnapshot(nativeSessionId(nativeId), options),
    create: (cwd: string, signal: AbortSignal, antigravityAccount?: string) => facade.sourceCreate(cwd, signal, antigravityAccount),
    call: (nativeId: string, endpoint: string, args: Record<string, unknown>, signal: AbortSignal) =>
      facade.sourceCall(nativeId ? nativeSessionId(nativeId) : '', endpoint, args, signal),
    async close() {
      await facade.close()
      await client.closeAll()
    },
  }
}
