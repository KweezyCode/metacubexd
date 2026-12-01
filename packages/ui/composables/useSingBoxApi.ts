import ky from 'ky'

export interface SingBoxConnection {
  id: string
  inbound: string
  inboundType: string
  source: string
  destination: string
  domain: string
  protocol: string
  user: string
  outbound: string
  outboundType: string
  rule: string
  chainList: string[]
  processInfo?: {
    processId: number
    userId: number
    userName: string
    processPath: string
    packageNames: string[]
  }
  uplink: number | string
  downlink: number | string
  createdAt: number | string
}

export interface SingBoxGroup {
  tag: string
  type: string
  selectable: boolean
  selected: string
  isExpand: boolean
  items: Array<{ tag: string; type: string; urlTestDelay: number }>
}

/** Typed access to StartedService data exposed by the server gRPC gateway. */
export function useSingBoxApi() {
  const endpoint = useEndpointStore().currentEndpoint
  const base = endpoint?.url.replace(/\/$/, '') ?? ''
  const headers = endpoint?.secret
    ? { Authorization: `Bearer ${endpoint.secret}` }
    : undefined
  const client = ky.create({
    prefix: `${base}/api/sing-box/rpc`,
    headers,
    timeout: 10_000,
  })
  return {
    getVersion: () =>
      client.get('version').json<{ version: string; apiVersion: number }>(),
    getGroups: () => client.get('groups').json<{ group: SingBoxGroup[] }>(),
    getStatus: () => client.get('status').json<Record<string, unknown>>(),
    getConnections: () =>
      client
        .get('connections')
        .json<{
          events: Array<{ type: string; connection: SingBoxConnection }>
          reset: boolean
        }>(),
    setClashMode: (mode: string) =>
      client.post('set-clash-mode', { json: { mode } }),
    selectOutbound: (groupTag: string, outboundTag: string) =>
      client.post('select-outbound', { json: { groupTag, outboundTag } }),
    closeConnection: (id: string) =>
      client.post('close-connection', { json: { id } }),
    closeAllConnections: () => client.post('close-all-connections'),
  }
}
