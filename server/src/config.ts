export interface ServerConfig {
  host: string;
  port: number;
  databaseUrl?: string;
  fcmProjectId?: string;
  fcmAccessToken?: string;
  mailboxTtlSec: number;
  originBridgeTtlSec: number;
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): ServerConfig {
  return {
    host: env.HOST ?? '0.0.0.0',
    port: Number(env.PORT ?? 3000),
    databaseUrl: env.DATABASE_URL?.trim() || undefined,
    fcmProjectId: env.FCM_PROJECT_ID?.trim() || undefined,
    fcmAccessToken: env.FCM_ACCESS_TOKEN?.trim() || undefined,
    mailboxTtlSec: Number(env.MAILBOX_TTL_SEC ?? 72 * 3600),
    originBridgeTtlSec: Number(env.ORIGIN_BRIDGE_TTL_SEC ?? 15 * 60),
  };
}
