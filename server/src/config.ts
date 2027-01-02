export interface ServerConfig {
  host: string;
  port: number;
  trustProxy: boolean;
  databaseUrl?: string;
  redisUrl?: string;
  firestoreProjectId?: string;
  firestoreDatabaseId?: string;
  fcmProjectId?: string;
  fcmAccessToken?: string;
  mailboxTtlSec: number;
  originBridgeTtlSec: number;
  leaseTtlSec: number;
  bridgeDeliverTimeoutMs: number;
  tagBindingTtlSec: number;
  wsMaxTotalSessions: number;
  wsMaxUnauthenticatedSessions: number;
  wsAuthTimeoutMs: number;
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): ServerConfig {
  return {
    host: env.HOST ?? '0.0.0.0',
    port: Number(env.PORT ?? 3000),
    trustProxy: env.TRUST_PROXY === 'true' || env.TRUST_PROXY === '1',
    databaseUrl: env.DATABASE_URL?.trim() || undefined,
    redisUrl: env.REDIS_URL?.trim() || undefined,
    firestoreProjectId:
      env.FIRESTORE_PROJECT_ID?.trim() ||
      env.GOOGLE_CLOUD_PROJECT?.trim() ||
      env.FCM_PROJECT_ID?.trim() ||
      undefined,
    firestoreDatabaseId: env.FIRESTORE_DATABASE_ID?.trim() || undefined,
    fcmProjectId: env.FCM_PROJECT_ID?.trim() || undefined,
    fcmAccessToken: env.FCM_ACCESS_TOKEN?.trim() || undefined,
    mailboxTtlSec: Number(env.MAILBOX_TTL_SEC ?? 72 * 3600),
    originBridgeTtlSec: Number(env.ORIGIN_BRIDGE_TTL_SEC ?? 15 * 60),
    leaseTtlSec: Number(env.LEASE_TTL_SEC ?? 600),
    bridgeDeliverTimeoutMs: Number(env.BRIDGE_DELIVER_TIMEOUT_MS ?? 15_000),
    tagBindingTtlSec: Number(env.TAG_BINDING_TTL_SEC ?? 48 * 3600),
    wsMaxTotalSessions: Number(env.WS_MAX_TOTAL_SESSIONS ?? 10_000),
    wsMaxUnauthenticatedSessions: Number(env.WS_MAX_UNAUTH_SESSIONS ?? 2_000),
    wsAuthTimeoutMs: Number(env.WS_AUTH_TIMEOUT_MS ?? 15_000),
  };
}
