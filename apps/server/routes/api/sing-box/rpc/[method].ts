import { createError, defineEventHandler, getRouterParam, readBody } from 'h3'
import { createSingBoxClient } from '../../../../../../packages/sing-box-client/src/index'

let client: ReturnType<typeof createSingBoxClient> | undefined
function getClient() {
  if (!client)
    client = createSingBoxClient({
      address: process.env.SING_BOX_GRPC_ADDR ?? '127.0.0.1:9090',
      token: process.env.SING_BOX_GRPC_TOKEN,
      tls: process.env.SING_BOX_GRPC_TLS === '1',
    })
  return client
}

async function first<T>(source: AsyncIterable<T>): Promise<T> {
  const result = await source[Symbol.asyncIterator]().next()
  if (result.done)
    throw new Error('sing-box stream ended before sending a snapshot')
  return result.value
}

export default defineEventHandler(async (event) => {
  const method = getRouterParam(event, 'method')
  const body = (await readBody<Record<string, unknown>>(event).catch(
    () => ({}),
  )) as Record<string, unknown>
  const api = getClient()
  try {
    if (event.node.req.method === 'GET') {
      switch (method) {
        case 'version':
          return await api.getVersion()
        case 'clash-mode':
          return await api.getClashModeStatus()
        case 'groups':
          return await first(api.subscribeGroups())
        case 'status':
          return await first(api.subscribeStatus(1000))
        case 'connections':
          return await first(api.subscribeConnections(1000))
      }
    }
    switch (method) {
      case 'set-clash-mode':
        await api.setClashMode(String(body.mode ?? ''))
        return {}
      case 'select-outbound':
        await api.selectOutbound(
          String(body.groupTag ?? ''),
          String(body.outboundTag ?? ''),
        )
        return {}
      case 'url-test':
        await api.urlTest(String(body.outboundTag ?? ''))
        return {}
      case 'close-connection':
        await api.closeConnection(String(body.id ?? ''))
        return {}
      case 'close-all-connections':
        await api.closeAllConnections()
        return {}
      default:
        throw createError({
          statusCode: 404,
          statusMessage: `Unknown sing-box RPC ${method}`,
        })
    }
  } catch (error) {
    throw createError({
      statusCode: 502,
      statusMessage: error instanceof Error ? error.message : String(error),
    })
  }
})
