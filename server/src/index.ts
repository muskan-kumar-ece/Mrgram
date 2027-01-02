import { fileURLToPath } from 'node:url';
import Fastify, { FastifyInstance } from 'fastify';
import websocket from '@fastify/websocket';
import { Pool } from 'pg';
import { loadConfig, ServerConfig } from './config.js';
import {
  MessageDispatcher,
  PacketUpPayload,
  ReachFailedWsPayload,
} from './dispatch/MessageDispatcher.js';
import { InMemoryLeaseStore, LeaseStore, RedisLeaseStore } from './leases/RedisLeaseStore.js';
import { InMemoryMailboxStore, MailboxStore, PostgresMailbox } from './mailbox/PostgresMailbox.js';
import {
  FcmNotifier,
  FcmTokenStore,
  InMemoryFcmTokenStore,
  PostgresFcmTokenStore,
  PushNotifier,
} from './push/FcmNotifier.js';
import { Firestore } from '@google-cloud/firestore';
import {
  DirectoryStore,
  InMemoryDirectoryStore,
  PostgresDirectoryStore,
  registerDirectoryRoutes,
} from './routes/DirectoryRoutes.js';
import {
  FirestoreDirectoryStore,
  FirestoreFcmTokenStore,
  FirestoreLeaseStore,
  FirestoreMailboxStore,
} from './storage/FirestoreStores.js';
import { AuthResponsePayload, SocketManager } from './ws/SocketManager.js';

export const SERVER_PROTOCOL_VERSION = 1;

export interface RelayServerInstance {
  app: FastifyInstance;
  socketManager: SocketManager;
  mailboxStore: MailboxStore;
  leaseStore: LeaseStore;
  directoryStore: DirectoryStore;
  pushNotifier: PushNotifier;
  dispatcher: MessageDispatcher;
  start(): Promise<string>;
  close(): Promise<void>;
}

export async function createRelayServer(
  configOverrides: Partial<ServerConfig> = {},
): Promise<RelayServerInstance> {
  const config: ServerConfig = { ...loadConfig(), ...configOverrides };
  const pool = config.databaseUrl ? new Pool({ connectionString: config.databaseUrl }) : null;
  const firestoreDb =
    !pool && config.firestoreDatabaseId
      ? new Firestore({
          projectId: config.firestoreProjectId,
          databaseId: config.firestoreDatabaseId,
        })
      : null;

  const mailboxStore: MailboxStore = pool
    ? new PostgresMailbox(pool)
    : firestoreDb
      ? new FirestoreMailboxStore(firestoreDb)
      : new InMemoryMailboxStore();
  const directoryStore: DirectoryStore = pool
    ? new PostgresDirectoryStore(pool)
    : firestoreDb
      ? new FirestoreDirectoryStore(firestoreDb)
      : new InMemoryDirectoryStore();
  const leaseStore: LeaseStore = config.redisUrl
    ? new RedisLeaseStore(config.redisUrl, config.leaseTtlSec)
    : firestoreDb
      ? new FirestoreLeaseStore(firestoreDb, config.leaseTtlSec)
      : new InMemoryLeaseStore(config.leaseTtlSec);
  const fcmTokenStore: FcmTokenStore = pool
    ? new PostgresFcmTokenStore(pool)
    : firestoreDb
      ? new FirestoreFcmTokenStore(firestoreDb)
      : new InMemoryFcmTokenStore();

  await mailboxStore.init();
  await directoryStore.init();
  await leaseStore.init();
  await fcmTokenStore.init();

  const socketManager = new SocketManager(config.originBridgeTtlSec, {
    maxTotalSessions: config.wsMaxTotalSessions,
    maxUnauthenticatedSessions: config.wsMaxUnauthenticatedSessions,
  });
  const pushNotifier = new FcmNotifier(config.fcmProjectId, config.fcmAccessToken, fcmTokenStore);
  const dispatcher = new MessageDispatcher(
    socketManager,
    mailboxStore,
    pushNotifier,
    config.mailboxTtlSec,
    leaseStore,
    directoryStore,
    config.bridgeDeliverTimeoutMs,
  );

  const app = Fastify({ logger: false, trustProxy: config.trustProxy });
  await app.register(websocket, {
    options: { maxPayload: 128 * 1024 },
  });

  registerDirectoryRoutes(app, directoryStore, socketManager);

  app.get('/ws', { websocket: true }, (socket) => {
    const session = socketManager.tryCreateSession(socket);
    if (!session) {
      try {
        socket.send(JSON.stringify({ type: 'ERROR', error: 'Server session limit reached' }));
      } catch {
        // Ignore send errors before closing
      }
      socket.close(4008, 'Server session limit reached');
      return;
    }

    socket.on('message', async (raw) => {
      let msg: Record<string, unknown>;
      try {
        msg = JSON.parse(raw.toString()) as Record<string, unknown>;
      } catch {
        socketManager.sendJson(session, { type: 'ERROR', error: 'Invalid JSON frame' });
        return;
      }

      const type = String(msg.type ?? '');

      if (type === 'PING') {
        if (session.authenticated) {
          session.lastSeenMs = Date.now();
        }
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
        session.lastSeenMs = Date.now();
        if (session.serverRoutingToken && session.ed25519PubHex) {
          await leaseStore.registerPubKey(session.serverRoutingToken, session.ed25519PubHex);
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

      session.lastSeenMs = Date.now();

      switch (type) {
        case 'SUBSCRIBE_TAGS': {
          const tags = Array.isArray(msg.destTags) ? msg.destTags.map(String) : [];
          const subscribed = socketManager.setSubscriptions(session, tags);
          const nowSec = Math.floor(Date.now() / 1000);
          if (session.serverRoutingToken && subscribed.length > 0) {
            await leaseStore.bindTags(session.serverRoutingToken, subscribed, config.tagBindingTtlSec, nowSec);
          }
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
          const prevGwId = session.gwId;
          const active = Boolean(msg.active);
          const gwId = typeof msg.gwId === 'string' ? msg.gwId : undefined;
          const acceptsFiles = Boolean(msg.acceptsFiles);
          const ok = socketManager.setBridgeStatus(session, active, gwId, acceptsFiles);
          if (!ok) {
            socketManager.sendJson(session, { type: 'ERROR', error: 'Invalid or already claimed gwId' });
            break;
          }
          if (prevGwId && (!session.bridgeActive || (session.gwId && session.gwId !== prevGwId))) {
            await dispatcher.handleBridgeDisconnected(prevGwId);
          }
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

        case 'REACH_FAILED': {
          const outcome = await dispatcher.handleReachFailed(session, msg as unknown as ReachFailedWsPayload);
          if (!outcome.ok) {
            socketManager.sendJson(session, { type: 'ERROR', error: outcome.error });
          } else {
            socketManager.sendJson(session, {
              type: 'REACH_FAILED_ACK',
              msgId: String(msg.msgId ?? '').toLowerCase(),
              action: outcome.action,
            });
          }
          break;
        }

        case 'REGISTER_FCM': {
          const fcmToken = typeof msg.fcmToken === 'string' ? msg.fcmToken.trim() : '';
          if (!fcmToken || fcmToken.length > 4096) {
            socketManager.sendJson(session, { type: 'ERROR', error: 'Invalid fcmToken' });
            break;
          }
          if (session.serverRoutingToken) {
            await pushNotifier.registerToken(session.serverRoutingToken, fcmToken);
          }
          socketManager.sendJson(session, { type: 'REGISTER_FCM_ACK', ok: true });
          break;
        }

        default:
          socketManager.sendJson(session, { type: 'ERROR', error: `Unsupported WS frame type: ${type}` });
      }
    });

    socket.on('close', () => {
      const closedGwId = session.bridgeActive ? session.gwId : null;
      socketManager.removeSession(session);
      if (closedGwId) {
        void dispatcher.handleBridgeDisconnected(closedGwId);
      }
    });
  });

  app.get('/ready', async (_req, reply) => {
    const withTimeout = async <T>(p: Promise<T>, fallback: T): Promise<T> => {
      let timer: NodeJS.Timeout | undefined;
      try {
        return await Promise.race([
          p,
          new Promise<T>((resolve) => {
            timer = setTimeout(() => resolve(fallback), 2_000);
          }),
        ]);
      } finally {
        if (timer) clearTimeout(timer);
      }
    };

    const dbOk = pool
      ? await withTimeout(
          pool.query('SELECT 1').then(() => true).catch(() => false),
          false,
        )
      : true;
    const redisOk = await withTimeout(
      leaseStore.ping().catch(() => false),
      false,
    );
    const ready = dbOk && redisOk;
    return reply.code(ready ? 200 : 503).send({
      ready,
      protocolVersion: SERVER_PROTOCOL_VERSION,
      postgres: pool ? (dbOk ? 'ok' : 'down') : 'memory',
      redis: config.redisUrl ? (redisOk ? 'ok' : 'down') : firestoreDb ? 'firestore' : 'memory',
      firestore: firestoreDb ? (redisOk ? 'ok' : 'down') : 'disabled',
    });
  });

  const pruneTimer = setInterval(() => {
    const nowSec = Math.floor(Date.now() / 1000);
    socketManager.pruneExpiredOrigins(nowSec);
    void mailboxStore.pruneExpired(nowSec);
    void leaseStore.pruneExpired(nowSec);
  }, 60_000);
  pruneTimer.unref();

  const authIntervalMs = Math.min(15_000, Math.max(50, Math.floor(config.wsAuthTimeoutMs / 2)));
  const authPruneTimer = setInterval(() => {
    socketManager.pruneStaleUnauthenticated(Date.now(), config.wsAuthTimeoutMs);
  }, authIntervalMs);
  authPruneTimer.unref();

  return {
    app,
    socketManager,
    mailboxStore,
    leaseStore,
    directoryStore,
    pushNotifier,
    dispatcher,
    async start(): Promise<string> {
      const address = await app.listen({ host: config.host, port: config.port });
      return address;
    },
    async close(): Promise<void> {
      clearInterval(pruneTimer);
      clearInterval(authPruneTimer);
      dispatcher.close();
      await app.close();
      await leaseStore.close();
      await mailboxStore.close();
      if (pool) {
        await pool.end();
      }
    },
  };
}

const isMain = process.argv[1] && fileURLToPath(import.meta.url) === process.argv[1];
if (isMain) {
  const cfg = loadConfig();
  const server = await createRelayServer(cfg);
  const address = await server.start();
  console.log(`MrGram Cloud Relay listening at ${address}`);

  let shuttingDown = false;
  const shutdown = async (signal: string) => {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log(`Received ${signal}; shutting down MrGram Cloud Relay...`);
    await server.close();
    process.exit(0);
  };
  process.on('SIGTERM', () => { void shutdown('SIGTERM'); });
  process.on('SIGINT', () => { void shutdown('SIGINT'); });
}
