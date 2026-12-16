// Cloudflare Worker entry for EasyTier WebSocket relay backed by Durable Object
// Module syntax is required for Durable Objects.
import { RelayRoom } from './worker/relay_room';

export { RelayRoom };

export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);
    const { pathname, searchParams } = url;

    if (pathname === '/healthz') {
      return new Response('ok', { status: 200 });
    }

    const wsPath = '/' + (env.WS_PATH || 'ws');
    const ws2Path = '/' + (env.WS2_PATH || 'ws2');
    const isWs = pathname === wsPath || pathname === wsPath + '/';
    const isWs2 = pathname === ws2Path || pathname === ws2Path + '/';
    if (isWs || isWs2) {
      if (request.headers.get('Upgrade') !== 'websocket') {
        return new Response('Expected WebSocket upgrade', { status: 400 });
      }

      const roomId = searchParams.get('room') || 'default';
      // /ws and /ws2 share the same Durable Object so peers on both endpoints
      // can see each other and exchange routing info. We tag the request with
      // the endpoint type via a query param so the DO knows which identity to use.
      const endpointType = isWs2 ? 'ws2' : 'ws';
      const forwardUrl = new URL(request.url);
      if (!searchParams.has('endpoint')) {
        forwardUrl.searchParams.set('endpoint', endpointType);
      }
      const options = env.LOCATION_HINT ? { locationHint: env.LOCATION_HINT } : {};
      const roomStub = env.RELAY_ROOM.get(env.RELAY_ROOM.idFromName(roomId), options);
      return roomStub.fetch(new Request(forwardUrl, request));
    }

    return new Response('Not found', { status: 404 });
  }
};
