import type {Client, ServiceError} from '@grpc/grpc-js';
import { existsSync } from 'node:fs'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import {
  
  credentials,
  loadPackageDefinition,
  Metadata
  
} from '@grpc/grpc-js'
import { loadSync } from '@grpc/proto-loader'

export interface StartedServiceOptions {
  address: string
  token?: string
  tls?: boolean
}

export interface SingBoxClient {
  getVersion: () => Promise<{ version: string; apiVersion: number }>
  getClashModeStatus: () => Promise<{ modeList: string[]; currentMode: string }>
  setClashMode: (mode: string) => Promise<void>
  subscribeGroups: () => AsyncIterable<unknown>
  subscribeStatus: (interval: number) => AsyncIterable<unknown>
  subscribeConnections: (interval: number) => AsyncIterable<unknown>
  subscribeLog: () => AsyncIterable<unknown>
  selectOutbound: (groupTag: string, outboundTag: string) => Promise<void>
  urlTest: (outboundTag: string) => Promise<void>
  closeConnection: (id: string) => Promise<void>
  closeAllConnections: () => Promise<void>
}

const bundledProto = join(
  dirname(fileURLToPath(import.meta.url)),
  'proto/started_service.proto',
)
const protoPath =
  process.env.SING_BOX_PROTO ||
  (existsSync(bundledProto)
    ? bundledProto
    : '/app/sing-box/started_service.proto')
const packageDefinition = loadSync(protoPath, {
  keepCase: false,
  longs: String,
  enums: String,
  defaults: true,
  oneofs: true,
})

type RpcMethod = (...args: unknown[]) => unknown
type RpcClient = Record<string, RpcMethod>

function unary<T>(
  client: Client,
  method: string,
  request: unknown,
  metadata: import('@grpc/grpc-js').Metadata,
): Promise<T> {
  return new Promise((resolve, reject) => {
    ;(client as unknown as RpcClient)[method]!(
      request,
      metadata,
      (error: ServiceError | null, value: T) =>
        error ? reject(error) : resolve(value),
    )
  })
}

function stream<T>(
  client: Client,
  method: string,
  request: unknown,
  metadata: import('@grpc/grpc-js').Metadata,
): AsyncIterable<T> {
  const call = (client as unknown as RpcClient)[method]!(
    request,
    metadata,
  ) as unknown as NodeJS.ReadableStream
  return {
    [Symbol.asyncIterator]() {
      const queue: T[] = []
      let ended = false
      let failure: Error | undefined
      let wake: (() => void) | undefined
      call.on('data', (value) => {
        queue.push(value)
        wake?.()
        wake = undefined
      })
      call.on('end', () => {
        ended = true
        wake?.()
        wake = undefined
      })
      call.on('error', (error) => {
        failure = error
        ended = true
        wake?.()
        wake = undefined
      })
      return {
        next: async () => {
          for (;;) {
            if (queue.length || ended) break
            await new Promise<void>((resolve) => {
              wake = resolve
            })
          }
          if (failure) throw failure
          const value = queue.shift()
          return value === undefined
            ? { done: true, value: undefined }
            : { done: false, value }
        },
        return: async () => {
          ;(call as unknown as { cancel?: () => void }).cancel?.()
          return { done: true, value: undefined }
        },
      }
    },
  }
}

export function createSingBoxClient(
  options: StartedServiceOptions,
): SingBoxClient {
  const service = (
    loadPackageDefinition(packageDefinition) as Record<string, unknown>
  ).daemon as { StartedService: unknown }
  const Service = service.StartedService as new (
    address: string,
    creds: ReturnType<typeof credentials.createInsecure>,
  ) => Client
  const client = new Service(
    options.address,
    options.tls ? credentials.createSsl() : credentials.createInsecure(),
  )
  const metadata = new Metadata()
  if (options.token) metadata.set('authorization', `Bearer ${options.token}`)
  const empty = {}
  return {
    getVersion: () => unary(client, 'getVersion', empty, metadata),
    getClashModeStatus: () =>
      unary(client, 'getClashModeStatus', empty, metadata),
    setClashMode: (mode) =>
      unary(client, 'setClashMode', { mode }, metadata).then(() => undefined),
    subscribeGroups: () => stream(client, 'subscribeGroups', empty, metadata),
    subscribeStatus: (interval) =>
      stream(client, 'subscribeStatus', { interval }, metadata),
    subscribeConnections: (interval) =>
      stream(client, 'subscribeConnections', { interval }, metadata),
    subscribeLog: () => stream(client, 'subscribeLog', empty, metadata),
    selectOutbound: (groupTag, outboundTag) =>
      unary(client, 'selectOutbound', { groupTag, outboundTag }, metadata).then(
        () => undefined,
      ),
    urlTest: (outboundTag) =>
      unary(client, 'uRLTest', { outboundTag }, metadata).then(() => undefined),
    closeConnection: (id) =>
      unary(client, 'closeConnection', { id }, metadata).then(() => undefined),
    closeAllConnections: () =>
      unary(client, 'closeAllConnections', empty, metadata).then(
        () => undefined,
      ),
  }
}

export interface SingBoxConnection {
  id: string
  inbound: string
  inboundType: string
  ipVersion: number
  network: string
  source: string
  destination: string
  domain: string
  protocol: string
  user: string
  fromOutbound: string
  createdAt: string | number
  closedAt: string | number
  uplink: string | number
  downlink: string | number
  uplinkTotal: string | number
  downlinkTotal: string | number
  rule: string
  outbound: string
  outboundType: string
  chainList: string[]
  processInfo?: {
    processId: number
    userId: number
    userName: string
    processPath: string
    packageNames: string[]
  }
}

export interface SingBoxGroup {
  tag: string
  type: string
  selectable: boolean
  selected: string
  isExpand: boolean
  items: Array<{
    tag: string
    type: string
    urlTestTime: string | number
    urlTestDelay: number
  }>
}
