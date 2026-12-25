export interface WakeupEvent {
  serverRoutingToken?: string;
  destTagHex: string;
  fcmToken?: string;
  sentViaHttp: boolean;
  atSec: number;
}

export interface PushNotifier {
  registerToken(serverRoutingToken: string, fcmToken: string): Promise<void>;
  notifyMailboxPending(serverRoutingToken: string | undefined, destTagHex: string): Promise<boolean>;
  recentEvents(): WakeupEvent[];
}

export class FcmNotifier implements PushNotifier {
  private readonly tokens = new Map<string, string>();
  private readonly events: WakeupEvent[] = [];

  constructor(
    private readonly fcmProjectId?: string,
    private readonly fcmAccessToken?: string,
  ) {}

  async registerToken(serverRoutingToken: string, fcmToken: string): Promise<void> {
    const clean = fcmToken.trim();
    if (!clean) return;
    this.tokens.set(serverRoutingToken, clean);
  }

  async notifyMailboxPending(serverRoutingToken: string | undefined, destTagHex: string): Promise<boolean> {
    const fcmToken = serverRoutingToken ? this.tokens.get(serverRoutingToken) : undefined;
    let sentViaHttp = false;

    if (fcmToken && this.fcmProjectId && this.fcmAccessToken) {
      try {
        const url = `https://fcm.googleapis.com/v1/projects/${encodeURIComponent(this.fcmProjectId)}/messages:send`;
        const resp = await fetch(url, {
          method: 'POST',
          headers: {
            Authorization: `Bearer ${this.fcmAccessToken}`,
            'Content-Type': 'application/json',
          },
          body: JSON.stringify({
            message: {
              token: fcmToken,
              android: { priority: 'HIGH' },
              data: { type: 'MRGRAM_WAKEUP', destTag: destTagHex },
            },
          }),
        });
        sentViaHttp = resp.ok;
      } catch {
        sentViaHttp = false;
      }
    }

    this.events.push({
      serverRoutingToken,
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
