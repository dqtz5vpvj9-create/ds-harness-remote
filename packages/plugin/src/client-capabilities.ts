import { RemoteClientCore } from '@dsh-remote/client-core'
import { MAX_REMOTE_CAPABILITY_ENTRIES } from '@dsh-remote/protocol'
import type { RemoteHostFeatures } from './client-runtime-contract.js'
import { ClientModeError, isRecord } from './client-runtime-contract.js'

/** Empty profile before authenticated capability discovery. */
export function remoteHostFeatures(_clientVersion?: string): RemoteHostFeatures {
  return {
    web: false,
    capabilities: [],
  }
}

export async function probeRemoteHostFeatures(
  client: RemoteClientCore,
  _clientVersion?: string,
): Promise<RemoteHostFeatures> {
  let value: unknown
  try {
    value = await client.rpc('harness.transport.describe', {})
  } catch (error) {
    if (error instanceof Error && 'code' in error && error.code === 'METHOD_NOT_FOUND') {
      throw new ClientModeError('FEATURE_NOT_SUPPORTED', 'This Host predates Remote capability discovery. Upgrade the Host.')
    }
    throw error
  }
  if (!isRecord(value) || !Array.isArray(value.capabilities)
    || value.capabilities.length > MAX_REMOTE_CAPABILITY_ENTRIES
    || value.capabilities.some(capability => typeof capability !== 'string')) {
    throw new ClientModeError('INVALID_MESSAGE', 'The remote Host returned invalid transport capabilities.')
  }
  const capabilities = [...new Set(value.capabilities as string[])]
  return {
    web: capabilities.includes('harness.web.v1'),
    capabilities,
  }
}
