/**
 * EasyTier WebSocket 中继房间实现
 *
 * 基于 Cloudflare Durable Objects WebSocket Hibernation API。
 *
 * Hibernation 适配要点（对照 CF 官方文档）：
 * 1. 入站 WebSocket（DO 作为服务器）支持休眠，无时长限制，不需要主动断开规避 100s。
 * 2. Cloudflare 运行时自动处理传输层 ping/pong，断线时调用 webSocketClose 回调，
 *    无需手动 setInterval 心跳。
 * 3. setTimeout / setInterval 会阻止 DO 进入休眠，持续产生 Duration 费用，
 *    因此全部移除，依赖 CF 事件驱动（webSocketMessage / webSocketClose）。
 * 4. 休眠后 DO 被回收，重建时 constructor 重新执行，通过 getWebSockets() +
 *    deserializeAttachment() 恢复每条连接的元数据（peerId/groupKey/endpointType 等）。
 *
 * 保留的应用层 Ping/Pong 处理：EasyTier 协议层有自己的 Ping/Pong 包，
 * 客户端主动��� Ping 时服务端仍回 Pong（handlePing），兼容客户端心跳预期。
 *
 * @file relay_room.js
 */

import { Buffer } from 'buffer';
import { parseHeader, createHeader } from './core/packet.js';
import { PacketType, HEADER_SIZE, MY_PEER_ID, MY_PEER_ID_WS2, EndpointType, serverPeerIdFor } from './core/constants.js';
import { loadProtos } from './core/protos.js';
import { handleHandshake, handlePing, handleForwarding, updateNetworkGroupActivity, removeNetworkGroupActivity } from './core/basic_handlers.js';
import { handleRpcReq, handleRpcResp } from './core/rpc_handler.js';
import { getPeerManager } from './core/peer_manager.js';
import { randomU64String } from './core/crypto.js';

export class RelayRoom {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.types = loadProtos();
    this.peerManager = getPeerManager();
    this.peerManager.setTypes(this.types);

    // 休眠恢复：重建每条 WebSocket 的元数据并重新注册到 peerManager。
    // CF 在 DO 重建后会把所有存活连接通过 getWebSockets() 返回。
    this.state.getWebSockets().forEach((ws) => this._restoreSocket(ws));
  }

  async fetch(request) {
    const url = new URL(request.url);
    const endpoint = url.searchParams.get('endpoint') || EndpointType.WS;
    if (request.headers.get('Upgrade') !== 'websocket') {
      return new Response('Expected websocket', { status: 400 });
    }

    const pair = new WebSocketPair();
    const server = pair[1];
    const client = pair[0];
    // acceptWebSocket 让连接进入 Hibernation 模式：无消息时 DO 可休眠，
    // 有消息时 CF 自动唤醒并调用 webSocketMessage。
    this.state.acceptWebSocket(server);
    this._initSocket(server, {}, endpoint);

    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws, message) {
    try {
      let buffer = null;
      if (message instanceof ArrayBuffer) {
        buffer = Buffer.from(message);
      } else if (message instanceof Uint8Array) {
        buffer = Buffer.from(message);
      } else if (ArrayBuffer.isView(message) && message.buffer) {
        buffer = Buffer.from(message.buffer);
      } else {
        console.warn('[ws] unsupported message type', typeof message);
        return;
      }
      console.log(`[ws] recv len=${buffer.length} endpoint=${ws.endpointType}`);
      ws.lastSeen = Date.now();
      const header = parseHeader(buffer);
      if (!header) {
        console.error('[ws] parseHeader failed, raw hex=', buffer.toString('hex'));
        return;
      }
      console.log(`[ws] header from=${header.fromPeerId} to=${header.toPeerId} type=${header.packetType} len=${header.len}`);
      const payload = buffer.subarray(HEADER_SIZE);
      switch (header.packetType) {
        case PacketType.HandShake:
          console.log(`[ws] -> handleHandshake payload hex=${payload.toString('hex')}`);
          handleHandshake(ws, header, payload, this.types);
          break;
        case PacketType.Ping:
          handlePing(ws, header, payload);
          break;
        case PacketType.Pong:
          this._handlePong(ws);
          break;
        case PacketType.RpcReq:
          if (header.toPeerId === undefined || header.toPeerId === null) {
            handleRpcReq(ws, header, payload, this.types);
            break;
          }
          if (header.toPeerId === ws.serverPeerId || header.toPeerId === MY_PEER_ID || header.toPeerId === MY_PEER_ID_WS2) {
            handleRpcReq(ws, header, payload, this.types);
            break;
          }
          handleForwarding(ws, header, buffer, this.types);
          break;
        case PacketType.RpcResp:
          if (header.toPeerId === undefined || header.toPeerId === null || header.toPeerId === ws.serverPeerId || header.toPeerId === MY_PEER_ID || header.toPeerId === MY_PEER_ID_WS2) {
            handleRpcResp(ws, header, payload, this.types);
            break;
          }
          if (header.packetType !== PacketType.Data) {
            console.log(`[ws] -> forward RpcResp type=${header.packetType} from=${header.fromPeerId} to=${header.toPeerId} len=${payload.length}`);
          }
          handleForwarding(ws, header, buffer, this.types);
          break;
        case PacketType.Data:
        default:
          if (header.packetType !== PacketType.Data) {
            console.log(`[ws] -> forward type=${header.packetType} len=${payload.length}`);
          }
          handleForwarding(ws, header, buffer, this.types);
      }
    } catch (e) {
      console.error('relay_room message handling error:', e);
      // 不立即关闭连接，只记录错误
      // 连接稳定性比单个消息处理失败更重要
    }
  }

  async webSocketClose(ws) {
    // 防抖锁，防止风暴
    if (ws.isCleanedUp) return;
    ws.isCleanedUp = true;

    if (ws.peerId) {
      const groupKey = ws.groupKey;
      const removed = this.peerManager.removePeer(ws);
      if (removed) {
        try {
          // 强制携带 forceFull: true 广播，强推给所有存活节点
          this.peerManager.broadcastRouteUpdate(this.types, groupKey, null, { forceFull: true });
        } catch (_) { }
      }

      if (groupKey && typeof removeNetworkGroupActivity === 'function') {
        try {
          removeNetworkGroupActivity(groupKey);
        } catch (e) {
          console.error('Error removing network group activity:', e);
        }
      }
    }
  }

  async webSocketError(ws) {
    await this.webSocketClose(ws);
  }

  _initSocket(ws, meta = {}, endpointType = EndpointType.WS) {
    ws.endpointType = meta.endpointType || endpointType;
    ws.serverPeerId = serverPeerIdFor(ws.endpointType);
    ws.peerId = meta.peerId || null;
    ws.groupKey = meta.groupKey || null;
    ws.domainName = meta.domainName || null;
    ws.lastSeen = Date.now();
    ws.serverSessionId = meta.serverSessionId || randomU64String();
    ws.weAreInitiator = false;
    ws.crypto = { enabled: false };
    // 保存元数据到 attachment，供 Hibernation 恢复时使用
    ws.serializeAttachment?.({
      peerId: ws.peerId,
      groupKey: ws.groupKey,
      domainName: ws.domainName,
      serverSessionId: ws.serverSessionId,
      endpointType: ws.endpointType,
    });
  }

  _restoreSocket(ws) {
    const meta = ws.deserializeAttachment ? (ws.deserializeAttachment() || {}) : {};
    this._initSocket(ws, meta, meta.endpointType || EndpointType.WS);

    if (ws.peerId && ws.groupKey) {
      this.peerManager.addPeer(ws.peerId, ws);
    }
  }

  _handlePong(ws) {
    // 应用层 Pong：更新活跃时间。不再用于超时检测（由 CF 传输层负责断线检测），
    // 保留是为了兼容 EasyTier 客户端的应用层心跳协议。
    ws.lastSeen = Date.now();
    console.log(`[ws] Received pong from peer ${ws.peerId}`);
  }
}