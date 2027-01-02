import { Pool } from 'pg';

export interface WakeupEvent {
  serverRoutingToken?: string;
  destTagHex: string;
  fcmToken?: string;
  sentViaHttp: boolean;
  atSec: number;
}

export interface FcmTokenStore {
  init(): Promise<void>;
  upsertToken(serverRoutingToken: string, fcmToken: string, nowSec: number): Promise<void>;
  getToken(serverRoutingToken: string): Promise<string | undefined>;
  deleteToken(serverRoutingToken: string): Promise<boolean>;
}

export class InMemoryFcmTokenStore implements FcmTokenStore {
  private readonly tokens = new Map<string, string>();

  async init(): Promise<void> {}

  async upsertToken(serverRoutingToken: string, fcmToken: string): Promise<void> {
    this.tokens.set(serverRoutingToken.trim().toLowerCase(), fcmToken);
  }

  async getToken(serverRoutingToken: string): Promise<string | undefined> {
    return this.tokens.get(serverRoutingToken.trim().toLowerCase());
  }

  async deleteToken(serverRoutingToken: string): Promise<boolean> {
    return this.tokens.delete(serverRoutingToken.trim().toLowerCase());
  }
}

export class PostgresFcmTokenStore implements FcmTokenStore {
  constructor(private readonly pool: Pool) {}

  async init(): Promise<void> {
    await this.pool.query(`
      CREATE TABLE IF NOT EXISTS fcm_tokens (
        server_routing_token TEXT PRIMARY KEY,
        fcm_token TEXT NOT NULL,
        updated_at BIGINT NOT NULL
      );
    `);
  }

  async upsertToken(serverRoutingToken: string, fcmToken: string, nowSec: number): Promise<void> {
    await this.pool.query(
      `INSERT INTO fcm_tokens (server_routing_token, fcm_token, updated_at)
       VALUES ($1, $2, $3)
       ON CONFLICT (server_routing_token) DO UPDATE SET
         fcm_token = EXCLUDED.fcm_token,
         updated_at = EXCLUDED.updated_at`,
      [serverRoutingToken.trim().toLowerCase(), fcmToken, nowSec],
    );
  }

  async getToken(serverRoutingToken: string): Promise<string | undefined> {
    const res = await this.pool.query(
      `SELECT fcm_token FROM fcm_tokens WHERE server_routing_token = $1`,
      [serverRoutingToken.trim().toLowerCase()],
    );
    const val = res.rows[0]?.fcm_token;
    return typeof val === 'string' && val.length > 0 ? val : undefined;
  }

  async deleteToken(serverRoutingToken: string): Promise<boolean> {
    const res = await this.pool.query(
      `DELETE FROM fcm_tokens WHERE server_routing_token = $1`,
      [serverRoutingToken.trim().toLowerCase()],
    );
    return (res.rowCount ?? 0) > 0;
  }
}

export interface PushNotifier {
  registerToken(serverRoutingToken: string, fcmToken: string): Promise<void>;
  notifyMailboxPending(serverRoutingToken: string | undefined, destTagHex: string): Promise<boolean>;
  recentEvents(): WakeupEvent[];
}

export class FcmNotifier implements PushNotifier {
  private readonly events: WakeupEvent[] = [];
  private cachedMetadataToken?: { token: string; expiresAtMs: number };

  constructor(
    private readonly fcmProjectId?: string,
    private readonly fcmAccessToken?: string,
    private readonly tokenStore: FcmTokenStore = new InMemoryFcmTokenStore(),
    private readonly httpTimeoutMs: number = 5_000,
  ) {}

  private async resolveAccessToken(): Promise<string | undefined> {
    if (this.fcmAccessToken) return this.fcmAccessToken;
    const nowMs = Date.now();
    if (this.cachedMetadataToken && this.cachedMetadataToken.expiresAtMs > nowMs + 60_000) {
      return this.cachedMetadataToken.token;
    }
    try {
      const resp = await fetch(
        'http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token?scopes=https://www.googleapis.com/auth/firebase.messaging',
        {
          headers: { 'Metadata-Flavor': 'Google' },
          signal: AbortSignal.timeout(1_500),
        },
      );
      if (!resp.ok) return undefined;
      const body = (await resp.json()) as { access_token?: string; expires_in?: number };
      if (typeof body.access_token === 'string' && body.access_token.length > 0) {
        const expiresInMs = Math.max(120, Number(body.expires_in ?? 3600)) * 1000;
        this.cachedMetadataToken = {
          token: body.access_token,
          expiresAtMs: nowMs + expiresInMs,
        };
        return body.access_token;
      }
    } catch {
      return undefined;
    }
    return undefined;
  }

  async registerToken(serverRoutingToken: string, fcmToken: string): Promise<void> {
    const clean = fcmToken.trim();
    const normRouting = serverRoutingToken.trim().toLowerCase();
    if (!clean || !normRouting) return;
    await this.tokenStore.upsertToken(normRouting, clean, Math.floor(Date.now() / 1000));
  }

  async notifyMailboxPending(serverRoutingToken: string | undefined, destTagHex: string): Promise<boolean> {
    const normRouting = serverRoutingToken?.trim().toLowerCase();
    let fcmToken: string | undefined;
    let sentViaHttp = false;

    try {
      fcmToken = normRouting ? await this.tokenStore.getToken(normRouting) : undefined;
      const accessToken = this.fcmProjectId && fcmToken ? await this.resolveAccessToken() : undefined;
      if (normRouting && fcmToken && this.fcmProjectId && accessToken) {
        const url = `https://fcm.googleapis.com/v1/projects/${encodeURIComponent(this.fcmProjectId)}/messages:send`;
        const resp = await fetch(url, {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${accessToken}`,
            'Content-Type': 'application/json',
          },
          body: JSON.stringify({
            message: {
              token: fcmToken,
              android: { priority: 'HIGH' },
              data: { type: 'MRGRAM_WAKEUP', destTag: destTagHex },
            },
          }),
          signal: AbortSignal.timeout(Math.max(100, this.httpTimeoutMs)),
        });
        sentViaHttp = resp.ok;
        if (!resp.ok) {
          let isUnregistered = resp.status === 404 || resp.status === 410;
          if (!isUnregistered && resp.status === 400) {
            const errBody = await resp.text().catch(() => '');
            if (errBody.includes('UNREGISTERED')) {
              isUnregistered = true;
            }
          }
          if (isUnregistered) {
            await this.tokenStore.deleteToken(normRouting).catch(() => false);
          }
        }
      }
    } catch {
      sentViaHttp = false;
    }

    this.events.push({
      serverRoutingToken: normRouting,
      destTagHex,
      fcmToken,
      sentViaHttp,
      atSec: Math.floor(Date.now() / 1000),
    });
    if (this.events.length > 200) {
      this.events.shift();
    }
    return sentViaHttp;
  }

  recentEvents(): WakeupEvent[] {
    return [...this.events];
  }
}
