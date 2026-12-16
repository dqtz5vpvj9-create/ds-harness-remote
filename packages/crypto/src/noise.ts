import {
  NqHandshake,
  chachaPoly,
  noiseIk,
  sha256H,
  type TransportState,
} from '@lukeburns/clatterjs'
import { randomBytes } from '@noble/ciphers/webcrypto'
import { fromBase64Url } from './index.js'

export const NOISE_IK_PROTOCOL = 'Noise_IK_25519_ChaChaPoly_SHA256' as const

type NodeCryptoLike = {
  createCipheriv(alg: string, key: Uint8Array, iv: Uint8Array, opts: { authTagLength: number }): {
    setAAD(aad: Uint8Array): void
    update(data: Uint8Array): Uint8Array
    final(): Uint8Array
    getAuthTag(): Uint8Array
  }
  createDecipheriv(alg: string, key: Uint8Array, iv: Uint8Array, opts: { authTagLength: number }): {
    setAAD(aad: Uint8Array): void
    setAuthTag(tag: Uint8Array): void
    update(data: Uint8Array): Uint8Array
    final(): Uint8Array
  }
}

const nodeCrypto: NodeCryptoLike | undefined = (() => {
  const proc = (globalThis as { process?: { getBuiltinModule?: (id: string) => unknown } }).process
  if (typeof proc?.getBuiltinModule !== 'function') return undefined
  try {
    const mod = proc.getBuiltinModule('node:crypto') as NodeCryptoLike | undefined
    return typeof mod?.createCipheriv === 'function' ? mod : undefined
  } catch {
    return undefined
  }
})()

const nativeNodeChaChaPoly = nodeCrypto ? (() => {
  const iv = new Uint8Array(12)
  const ivView = new DataView(iv.buffer)
  const makeIv = (nonce: bigint): Uint8Array => {
    ivView.setUint32(0, 0, true)
    ivView.setBigUint64(4, nonce, true)
    return iv
  }
  return {
    ...chachaPoly,
    encrypt(key: Uint8Array, nonce: bigint, ad: Uint8Array, plaintext: Uint8Array, out: Uint8Array) {
      const cipher = nodeCrypto.createCipheriv('chacha20-poly1305', key, makeIv(nonce), { authTagLength: 16 })
      if (ad.byteLength > 0) cipher.setAAD(ad)
      const part1 = cipher.update(plaintext)
      const part2 = cipher.final()
      const tag = cipher.getAuthTag()
      out.set(part1, 0)
      if (part2.byteLength > 0) out.set(part2, part1.byteLength)
      out.set(tag, part1.byteLength + part2.byteLength)
    },
    encryptInPlace(key: Uint8Array, nonce: bigint, ad: Uint8Array, inOut: Uint8Array, plaintextLen: number) {
      const cipher = nodeCrypto.createCipheriv('chacha20-poly1305', key, makeIv(nonce), { authTagLength: 16 })
      if (ad.byteLength > 0) cipher.setAAD(ad)
      const part1 = cipher.update(inOut.subarray(0, plaintextLen))
      const part2 = cipher.final()
      const tag = cipher.getAuthTag()
      inOut.set(part1, 0)
      if (part2.byteLength > 0) inOut.set(part2, part1.byteLength)
      inOut.set(tag, part1.byteLength + part2.byteLength)
      return plaintextLen + 16
    },
    decrypt(key: Uint8Array, nonce: bigint, ad: Uint8Array, ciphertext: Uint8Array, out: Uint8Array) {
      if (ciphertext.byteLength < 16) return chachaPoly.decrypt(key, nonce, ad, ciphertext, out)
      try {
        const bodyLen = ciphertext.byteLength - 16
        const decipher = nodeCrypto.createDecipheriv('chacha20-poly1305', key, makeIv(nonce), { authTagLength: 16 })
        if (ad.byteLength > 0) decipher.setAAD(ad)
        decipher.setAuthTag(ciphertext.subarray(bodyLen))
        const part1 = decipher.update(ciphertext.subarray(0, bodyLen))
        const part2 = decipher.final()
        out.set(part1, 0)
        if (part2.byteLength > 0) out.set(part2, part1.byteLength)
      } catch {
        chachaPoly.decrypt(key, nonce, ad, ciphertext, out)
      }
    },
    decryptInPlace(key: Uint8Array, nonce: bigint, ad: Uint8Array, inOut: Uint8Array, ciphertextLen: number) {
      if (ciphertextLen < 16) return chachaPoly.decryptInPlace(key, nonce, ad, inOut, ciphertextLen)
      try {
        const bodyLen = ciphertextLen - 16
        const decipher = nodeCrypto.createDecipheriv('chacha20-poly1305', key, makeIv(nonce), { authTagLength: 16 })
        if (ad.byteLength > 0) decipher.setAAD(ad)
        decipher.setAuthTag(inOut.subarray(bodyLen, ciphertextLen))
        const part1 = decipher.update(inOut.subarray(0, bodyLen))
        const part2 = decipher.final()
        inOut.set(part1, 0)
        if (part2.byteLength > 0) inOut.set(part2, part1.byteLength)
        return bodyLen
      } catch {
        return chachaPoly.decryptInPlace(key, nonce, ad, inOut, ciphertextLen)
      }
    },
  }
})() : chachaPoly

export interface NoiseIkSessionOptions {
  role: 'initiator' | 'responder'
  localPrivateKey: string
  localPublicKey: string
  remotePublicKey: string
  prologue: Uint8Array
  random?: (length: number) => Uint8Array
  /** Optional byte-identical ChaChaPoly accelerator. Nonces remain owned by Noise. */
  encryptChaChaPoly?: (key: Uint8Array, nonce: bigint, ad: Uint8Array, plaintext: Uint8Array) => Uint8Array | undefined
}

/**
 * A narrow DSH Remote wrapper around a maintained Noise framework.
 *
 * It intentionally exposes only the fixed v1 IK suite and verifies the
 * transcript's remote static key before transport messages can be used.
 */
export class NoiseIkSession {
  private handshake?: NqHandshake
  private readonly expectedRemoteStatic: Uint8Array
  private transport?: TransportState
  private destroyed = false

  constructor(options: NoiseIkSessionOptions) {
    const localPrivate = requireKey(options.localPrivateKey, 'local private key')
    const localPublic = requireKey(options.localPublicKey, 'local public key')
    this.expectedRemoteStatic = requireKey(options.remotePublicKey, 'remote public key')
    const initiator = options.role === 'initiator'
    this.handshake = new NqHandshake(noiseIk(), {
      prologue: Uint8Array.from(options.prologue),
      initiator,
      s: { secretKey: localPrivate, publicKey: localPublic },
      ...(initiator ? { rs: Uint8Array.from(this.expectedRemoteStatic) } : {}),
      cipher: options.encryptChaChaPoly ? {
        ...nativeNodeChaChaPoly,
        encrypt(key, nonce, ad, plaintext, out) {
          const encrypted = options.encryptChaChaPoly!(key, nonce, ad, plaintext)
          if (encrypted === undefined) return nativeNodeChaChaPoly.encrypt(key, nonce, ad, plaintext, out)
          if (encrypted.byteLength !== plaintext.byteLength + chachaPoly.tagLen) {
            throw new NoiseSessionError('INVALID_ENCRYPTION_OUTPUT', 'ChaChaPoly accelerator returned an invalid length.')
          }
          out.set(encrypted)
        },
        encryptInPlace(key, nonce, ad, inOut, plaintextLen) {
          const encrypted = options.encryptChaChaPoly!(key, nonce, ad, inOut.subarray(0, plaintextLen))
          if (encrypted === undefined) return nativeNodeChaChaPoly.encryptInPlace(key, nonce, ad, inOut, plaintextLen)
          if (encrypted.byteLength !== plaintextLen + chachaPoly.tagLen) {
            throw new NoiseSessionError('INVALID_ENCRYPTION_OUTPUT', 'ChaChaPoly accelerator returned an invalid length.')
          }
          inOut.set(encrypted, 0)
          return encrypted.byteLength
        },
      } : nativeNodeChaChaPoly,
      hash: sha256H,
      rng: options.random ?? randomBytes,
    })
    if (this.handshake.getName() !== NOISE_IK_PROTOCOL) {
      throw new NoiseSessionError('NOISE_SUITE_MISMATCH', 'The Noise provider selected an unexpected cipher suite.')
    }
  }

  get protocol(): typeof NOISE_IK_PROTOCOL { return NOISE_IK_PROTOCOL }

  get complete(): boolean { return this.transport !== undefined }

  get canWriteHandshake(): boolean {
    this.assertLive()
    return !this.complete && this.handshake!.isWriteTurn()
  }

  writeHandshake(payload = new Uint8Array()): Uint8Array {
    this.assertHandshake(false)
    const output = new Uint8Array(payload.byteLength + this.handshake!.getNextMessageOverhead())
    const length = this.handshake!.writeMessage(payload, output)
    this.finishIfReady()
    return output.slice(0, length)
  }

  readHandshake(message: Uint8Array): Uint8Array {
    this.assertHandshake(true)
    const output = new Uint8Array(message.byteLength)
    const length = this.handshake!.readMessage(message, output)
    this.verifyRemoteStatic()
    this.finishIfReady()
    return output.slice(0, length)
  }

  encrypt(plaintext: Uint8Array): Uint8Array {
    this.assertLive()
    if (this.transport === undefined) throw new NoiseSessionError('NOISE_NOT_READY', 'The Noise handshake is not complete.')
    return this.transport.sendVec(plaintext)
  }

  decrypt(ciphertext: Uint8Array): Uint8Array {
    this.assertLive()
    if (this.transport === undefined) throw new NoiseSessionError('NOISE_NOT_READY', 'The Noise handshake is not complete.')
    return this.transport.receiveVec(ciphertext)
  }

  sendingCounter(): bigint {
    if (this.transport === undefined) return 0n
    return this.transport.sendingNonce()
  }

  receivingCounter(): bigint {
    if (this.transport === undefined) return 0n
    return this.transport.receivingNonce()
  }

  destroy(): void {
    if (this.destroyed) return
    this.destroyed = true
    this.expectedRemoteStatic.fill(0)
    this.transport = undefined
    // clatterjs has no key erase API. Release its handshake and transport owners.
    this.handshake = undefined
  }

  private finishIfReady(): void {
    if (!this.handshake!.isFinished()) return
    this.verifyRemoteStatic()
    this.transport = this.handshake!.finalize()
  }

  private verifyRemoteStatic(): void {
    const actual = this.handshake!.getRemoteStatic()
    if (actual === undefined || !constantTimeEqual(actual, this.expectedRemoteStatic)) {
      this.destroy()
      throw new NoiseSessionError('PEER_IDENTITY_MISMATCH', 'The Noise peer static key does not match local trust.')
    }
  }

  private assertHandshake(reading: boolean): void {
    this.assertLive()
    if (this.complete) throw new NoiseSessionError('NOISE_ALREADY_READY', 'The Noise handshake is already complete.')
    if (this.handshake!.isWriteTurn() === reading) {
      throw new NoiseSessionError('NOISE_HANDSHAKE_ORDER', 'The Noise handshake message arrived out of order.')
    }
  }

  private assertLive(): void {
    if (this.destroyed) throw new NoiseSessionError('NOISE_DESTROYED', 'The Noise session is closed.')
  }
}

export class NoiseSessionError extends Error {
  constructor(readonly code: string, message: string) { super(message) }
}

export function createNoisePrologue(connectionId: string, hostDeviceId: string, clientDeviceId: string): Uint8Array {
  for (const [name, value] of Object.entries({ connectionId, hostDeviceId, clientDeviceId })) {
    if (value.length === 0 || value.includes('\0')) throw new TypeError(`${name} is not safe for a Noise prologue`)
  }
  return new TextEncoder().encode(
    `DSH-REMOTE\0v=1\0connection=${connectionId}\0host=${hostDeviceId}\0client=${clientDeviceId}`,
  )
}

function requireKey(value: string, label: string): Uint8Array {
  const key = fromBase64Url(value)
  if (key.byteLength !== 32) throw new NoiseSessionError('INVALID_KEY', `${label} must be a 32-byte X25519 key.`)
  return Uint8Array.from(key)
}

function constantTimeEqual(left: Uint8Array, right: Uint8Array): boolean {
  if (left.byteLength !== right.byteLength) return false
  let different = 0
  for (let index = 0; index < left.byteLength; index += 1) different |= left[index]! ^ right[index]!
  return different === 0
}
