import { fileURLToPath } from 'node:url';
import Fastify, { FastifyInstance } from 'fastify';
import websocket from '@fastify/websocket';
import { Pool } from 'pg';
import { loadConfig, ServerConfig } from './config.js';
import { MessageDispatcher, PacketUpPayload } from './dispatch/MessageDispatcher.js';
import { InMemoryMailboxStore, MailboxStore, PostgresMailbox } from './mailbox/PostgresMailbox.js';
import { FcmNotifier, PushNotifier } from './push/FcmNotifier.js';
import {
  DirectoryStore,
  InMemoryDirectoryStore,
  PostgresDirectoryStore,
  registerDirectoryRoutes,
} from './routes/DirectoryRoutes.js';
import { AuthResponsePayload, SocketManager } from './ws/SocketManager.js';

export const SERVER_PROTOCOL_VERSION = 1;

export interface RelayServerInstance {
  app: FastifyInstance;
  socketManager: SocketManager;
  mailboxStore: MailboxStore;
  directoryStore: DirectoryStore;
  pushNotifier: PushNotifier;
  dispatcher: MessageDispatcher;
  start(): Promise<string>;
  close(): Promise<void>;
}

export async function createRelayServer(
  config: ServerConfig = loadConfig(),
): Promise<RelayServerInstance> {
  const pool = config.databaseUrl ? new Pool({ connectionString: config.databaseUrl }) : null;
  const mailboxStore: MailboxStore = pool ? new PostgresMailbox(pool) : new InMemoryMailboxStore();
  const directoryStore: DirectoryStore = pool
    ? new PostgresDirectoryStore(pool)
    : new InMemoryDirectoryStore();
  await mailboxStore.init();
  await directoryStore.init();

  const socketManager = new SocketManager(config.originBridgeTtlSec);
  const pushNotifier = new FcmNotifier(config.fcmProjectId, config.fcmAccessToken);
  const dispatcher = new MessageDispatcher(
    socketManager,
    mailboxStore,
    pushNotifier,
    config.mailboxTtlSec,
  );

  const app = Fastify({ logger: false });
  await app.register(websocket, {
    options: { maxPayload: 128 * 1024 },
  });

  registerDirectoryRoutes(app, directoryStore, socketManager);

  app.get('/ws', { websocket: true }, (socket) => {
    const session = socketManager.createSession(socket);

    socket.on('message', async (raw) => {
      let msg: Record<string, unknown>;
      try {
        msg = JSON.parse(raw.toString()) as Record<string, unknown>;
      } catch {
        socketManager.sendJson(session, { type: 'ERROR', error: 'Invalid JSON frame' });
        return;
      }

      session.lastSeenMs = Date.now();
      const type = String(msg.type ?? '');

      if (type === 'PING') {
        socketManager.sendJson(session, { type: 'PONG', serverTimeSec: Math.floor(Date.now() / 1000) });
        return;
      }

      if (type === 'AUTH_RESPONSE') {
        const res = socketManager.authenticateSession(session, msg as unknown as AuthResponsePayload);
        if (!res.ok) {
          socketManager.sendJson(session, { type: 'AUTH_ERROR', error: res.error });
          socket.close(4001, res.error ?? 'Authentication failed');
          return;
        }
        const fcmToken = typeof msg.fcmToken === 'string' ? msg.fcmToken : '';
        if (fcmToken && session.serverRoutingToken) {
          await pushNotifier.registerToken(session.serverRoutingToken, fcmToken);
        }
        socketManager.sendJson(session, {
          type: 'AUTH_OK',
          serverRoutingToken: session.serverRoutingToken,
          gwId: session.gwId,
          bridgeActive: session.bridgeActive,
          serverTimeSec: Math.floor(Date.now() / 1000),
        });
        return;
      }

      if (!session.authenticated) {
        socketManager.sendJson(session, { type: 'ERROR', error: 'Authenticate first via AUTH_RESPONSE' });
        return;
      }

      switch (type) {
        case 'SUBSCRIBE_TAGS': {
          const tags = Array.isArray(msg.destTags) ? msg.destTags.map(String) : [];
          const subscribed = socketManager.setSubscriptions(session, tags);
          const nowSec = Math.floor(Date.now() / 1000);
          const pending = await mailboxStore.drainByDestTags(subscribed, nowSec);
          for (const entry of pending) {
            socketManager.sendJson(session, {
              type: 'PACKET_DOWN',
              packetB64: Buffer.from(entry.packetBytes).toString('base64url'),
              destTag: entry.destTag,
              msgId: entry.msgId,
              reason: 'MAILBOX_DRAIN',
            });
          }
          socketManager.sendJson(session, {
            type: 'SUBSCRIBED',
            count: subscribed.length,
            drainedCount: pending.length,
          });
          break;
        }

        case 'BRIDGE_STATUS': {
          const active = Boolean(msg.active);
          const gwId = typeof msg.gwId === 'string' ? msg.gwId : undefined;
          const acceptsFiles = Boolean(msg.acceptsFiles);
          socketManager.setBridgeStatus(session, active, gwId, acceptsFiles);
          socketManager.sendJson(session, {
            type: 'BRIDGE_STATUS_ACK',
            active: session.bridgeActive,
            gwId: session.gwId,
          });
          break;
        }

        case 'PRESENCE_QUERY': {
          const tokens = Array.isArray(msg.tokens) ? msg.tokens.map(String) : [];
          const online = socketManager.queryPresence(tokens);
          socketManager.sendJson(session, { type: 'PRESENCE_RESULT', online });
          break;
        }

        case 'PACKET_UP': {
          const outcome = await dispatcher.handlePacketUp(session, msg as unknown as PacketUpPayload);
          if (!outcome.ok) {
            socketManager.sendJson(session, { type: 'ERROR', error: outcome.error });
          }
          break;
        }

        default:
          socketManager.sendJson(session, { type: 'ERROR', error: `Unsupported WS frame type: ${type}` });
      }
    });

    socket.on('close', () => {
      socketManager.removeSession(session);
    });
  });

  const pruneTimer = setInterval(() => {
    const nowSec = Math.floor(Date.now() / 1000);
    socketManager.pruneExpiredOrigins(nowSec);
    void mailboxStore.pruneExpired(nowSec);
  }, 60_000);
  pruneTimer.unref();

  return {
    app,
    socketManager,
    mailboxStore,
    directoryStore,
    pushNotifier,
    dispatcher,
    async start(): Promise<string> {
      const address = await app.listen({ host: config.host, port: config.port });
      return address;
    },
    async close(): Promise<void> {
      clearInterval(pruneTimer);
      await app.close();
      await mailboxStore.close();
    },
  };
}

const isMain = process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1];
if (isMain) {
  const cfg = loadConfig();
  const server = await createRelayServer(cfg);
  const address = await server.start();
  console.log(`MrGram Cloud Relay listening at ${address}`);
}
