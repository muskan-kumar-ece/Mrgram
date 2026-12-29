import { randomBytes } from 'node:crypto';
import type WebSocket from 'ws';
import {
  buildWsAuthPayload,
  bytesToHex,
  deriveServerRoutingToken,
  hexToBytes,
  verifyEd25519,
} from '../protocol/crypto.js';

export interface ClientSession {
  id: string;
  socket: WebSocket;
  authenticated: boolean;
  challengeNonce: string;
  serverRoutingToken: string | null;
  ed25519PubHex: string | null;
  gwId: string | null;
  bridgeActive: boolean;
  bridgeAcceptsFiles: boolean;
  subscribedTags: Set<string>;
  createdAtMs: number;
  lastSeenMs: number;
}

export interface AuthResponsePayload {
  type: 'AUTH_RESPONSE';
  serverRoutingToken: string;
  ed25519Pub: string;
  nonce: string;
  gwId?: string;
  bridgeActive?: boolean;
  bridgeAcceptsFiles?: boolean;
  fcmToken?: string;
  sig: string;
}

interface OriginBridgeEntry {
  gwId: string;
  sessionId?: string;
  expiresAtSec: number;
}

export interface SocketManagerOptions {
  maxTotalSessions?: number;
  maxUnauthenticatedSessions?: number;
}

const GW_ID_REGEX = /^[a-zA-Z0-9_-]{3,48}$/;

export class SocketManager {
  private readonly allSessions = new Set<ClientSession>();
  private readonly sessionById = new Map<string, ClientSession>();
  private readonly sessionsByToken = new Map<string, Set<ClientSession>>();
  private readonly subscribersByTag = new Map<string, Set<ClientSession>>();
  private readonly bridgeByGwId = new Map<string, ClientSession>();
  private readonly originBridgeByMsgId = new Map<string, OriginBridgeEntry>();
  private readonly maxTotalSessions: number;
  private readonly maxUnauthenticatedSessions: number;

  constructor(
    private readonly originBridgeTtlSec: number = 900,
    options: SocketManagerOptions = {},
  ) {
    this.maxTotalSessions = Math.max(1, options.maxTotalSessions ?? 10_000);
    this.maxUnauthenticatedSessions = Math.max(1, options.maxUnauthenticatedSessions ?? 2_000);
  }

  canAcceptSession(): { ok: boolean; reason?: string } {
    if (this.allSessions.size >= this.maxTotalSessions) {
      return { ok: false, reason: 'Server total WebSocket session cap reached' };
    }
    let unauthenticatedCount = 0;
    for (const s of this.allSessions) {
      if (!s.authenticated) unauthenticatedCount++;
    }
    if (unauthenticatedCount >= this.maxUnauthenticatedSessions) {
      return { ok: false, reason: 'Server unauthenticated WebSocket session cap reached' };
    }
    return { ok: true };
  }

  tryCreateSession(socket: WebSocket, nowMs: number = Date.now()): ClientSession | null {
    if (!this.canAcceptSession().ok) {
      return null;
    }
    return this.createSession(socket, nowMs);
  }

  createSession(socket: WebSocket, nowMs: number = Date.now()): ClientSession {
    const session: ClientSession = {
      id: randomBytes(8).toString('hex'),
      socket,
      authenticated: false,
      challengeNonce: randomBytes(16).toString('hex'),
      serverRoutingToken: null,
      ed25519PubHex: null,
      gwId: null,
      bridgeActive: false,
      bridgeAcceptsFiles: false,
      subscribedTags: new Set(),
      createdAtMs: nowMs,
      lastSeenMs: nowMs,
    };
    this.allSessions.add(session);
    this.sessionById.set(session.id, session);
    this.sendJson(session, {
      type: 'AUTH_CHALLENGE',
      nonce: session.challengeNonce,
      serverTimeSec: Math.floor(nowMs / 1000),
    });
    return session;
  }

  authenticateSession(session: ClientSession, msg: AuthResponsePayload): { ok: boolean; error?: string } {
    if (msg.nonce !== session.challengeNonce) {
      return { ok: false, error: 'Challenge nonce mismatch' };
    }
    let edPub: Uint8Array;
    let sig: Uint8Array;
    try {
      edPub = hexToBytes(msg.ed25519Pub);
      sig = hexToBytes(msg.sig);
    } catch {
      return { ok: false, error: 'Invalid hex public key or signature' };
    }
    if (edPub.length !== 32 || sig.length !== 64) {
      return { ok: false, error: 'Invalid Ed25519 key or signature length' };
    }

    const expectedToken = bytesToHex(deriveServerRoutingToken(edPub));
    const claimedToken = msg.serverRoutingToken.toLowerCase();
    if (claimedToken !== expectedToken) {
      return { ok: false, error: 'server_routing_token mismatch' };
    }

    const gwId = (msg.gwId ?? '').trim();
    const authBytes = buildWsAuthPayload(session.challengeNonce, expectedToken, gwId);
    if (!verifyEd25519(edPub, authBytes, sig)) {
      return { ok: false, error: 'Ed25519 auth signature verification failed' };
    }

    session.authenticated = true;
    session.serverRoutingToken = expectedToken;
    session.ed25519PubHex = bytesToHex(edPub);
    session.lastSeenMs = Date.now();

    let tokenSet = this.sessionsByToken.get(expectedToken);
    if (!tokenSet) {
      tokenSet = new Set();
      this.sessionsByToken.set(expectedToken, tokenSet);
    }
    tokenSet.add(session);

    if (gwId.length > 0) {
      const gwOk = this.setBridgeStatus(session, Boolean(msg.bridgeActive), gwId, Boolean(msg.bridgeAcceptsFiles));
      if (!gwOk) {
        this.removeSession(session);
        session.authenticated = false;
        return { ok: false, error: 'Invalid or already claimed gwId' };
      }
    }
    return { ok: true };
  }

  setSubscriptions(session: ClientSession, destTags: string[]): string[] {
    for (const oldTag of session.subscribedTags) {
      const set = this.subscribersByTag.get(oldTag);
      if (set) {
        set.delete(session);
        if (set.size === 0) this.subscribersByTag.delete(oldTag);
      }
    }
    session.subscribedTags.clear();

    const cleanTags: string[] = [];
    for (const raw of destTags.slice(0, 4096)) {
      const tag = raw.trim().toLowerCase();
      if (!/^[0-9a-f]{24}$/.test(tag)) continue;
      session.subscribedTags.add(tag);
      cleanTags.push(tag);
      let set = this.subscribersByTag.get(tag);
      if (!set) {
        set = new Set();
        this.subscribersByTag.set(tag, set);
      }
      set.add(session);
    }
    return cleanTags;
  }

  setBridgeStatus(
    session: ClientSession,
    active: boolean,
    gwId?: string,
    acceptsFiles: boolean = false,
  ): boolean {
    const cleanGwId = (gwId ?? session.gwId ?? '').trim().slice(0, 48);
    if (cleanGwId.length > 0 && !GW_ID_REGEX.test(cleanGwId)) {
      return false;
    }

    // Prevent another identity session from hijacking an active gwId
    if (active && cleanGwId.length > 0) {
      const holder = this.bridgeByGwId.get(cleanGwId);
      if (
        holder &&
        holder !== session &&
        holder.socket.readyState === 1 &&
        holder.serverRoutingToken !== session.serverRoutingToken
      ) {
        return false;
      }
    }

    if (session.gwId && this.bridgeByGwId.get(session.gwId) === session) {
      this.bridgeByGwId.delete(session.gwId);
    }

    if (active && cleanGwId.length > 0) {
      session.gwId = cleanGwId;
      session.bridgeActive = true;
      session.bridgeAcceptsFiles = acceptsFiles;
      this.bridgeByGwId.set(cleanGwId, session);
    } else {
      session.gwId = cleanGwId || null;
      session.bridgeActive = false;
      session.bridgeAcceptsFiles = false;
    }
    return true;
  }

  getActiveBridgeSession(gwId: string): ClientSession | null {
    const session = this.bridgeByGwId.get(gwId.trim());
    if (!session || !session.authenticated || !session.bridgeActive || session.socket.readyState !== 1) {
      return null;
    }
    return session;
  }

  getSubscribersForTag(destTagHex: string): ClientSession[] {
    const set = this.subscribersByTag.get(destTagHex.toLowerCase());
    if (!set) return [];
    return [...set].filter((s) => s.authenticated && s.socket.readyState === 1);
  }

  queryPresence(tokens: string[]): Record<string, boolean> {
    const out: Record<string, boolean> = {};
    for (const raw of tokens.slice(0, 512)) {
      const tok = raw.trim().toLowerCase();
      const set = this.sessionsByToken.get(tok);
      out[tok] = Boolean(set && [...set].some((s) => s.authenticated && s.socket.readyState === 1));
    }
    return out;
  }

  recordOriginBridge(msgIdHex: string, gwId: string, nowSec: number, sessionId?: string): void {
    const key = msgIdHex.toLowerCase();
    this.originBridgeByMsgId.delete(key);
    if (this.originBridgeByMsgId.size >= SocketManager.MAX_ORIGIN_ENTRIES) {
      const oldestKey = this.originBridgeByMsgId.keys().next().value;
      if (oldestKey) this.originBridgeByMsgId.delete(oldestKey);
    }
    this.originBridgeByMsgId.set(key, {
      gwId,
      sessionId,
      expiresAtSec: nowSec + this.originBridgeTtlSec,
    });
  }

  getOriginBridgeSocket(msgIdHex: string, nowSec: number): ClientSession | null {
    const key = msgIdHex.toLowerCase();
    const entry = this.originBridgeByMsgId.get(key);
    if (!entry) return null;
    if (entry.expiresAtSec < nowSec) {
      this.originBridgeByMsgId.delete(key);
      return null;
    }
    let session = this.bridgeByGwId.get(entry.gwId);
    if ((!session || !session.authenticated || !session.bridgeActive || session.socket.readyState !== 1) && entry.sessionId) {
      session = this.sessionById.get(entry.sessionId);
    }
    if (!session || !session.authenticated || !session.bridgeActive || session.socket.readyState !== 1) {
      return null;
    }
    return session;
  }

  pruneExpiredOrigins(nowSec: number): void {
    for (const [msgId, entry] of this.originBridgeByMsgId.entries()) {
      if (entry.expiresAtSec < nowSec) {
        this.originBridgeByMsgId.delete(msgId);
      }
    }
  }

  pruneStaleUnauthenticated(nowMs: number = Date.now(), authTimeoutMs: number = 15_000): number {
    const stale: ClientSession[] = [];
    for (const s of this.allSessions) {
      if (!s.authenticated && nowMs - s.createdAtMs >= authTimeoutMs) {
        stale.push(s);
      }
    }
    for (const s of stale) {
      this.removeSession(s);
      if (s.socket.readyState === 0 || s.socket.readyState === 1) {
        try {
          s.socket.close(4002, 'Authentication timeout');
        } catch {
          // Ignore close errors on terminating socket
        }
      }
    }
    return stale.length;
  }

  removeSession(session: ClientSession): void {
    this.allSessions.delete(session);
    this.sessionById.delete(session.id);
    if (session.serverRoutingToken) {
      const tokenSet = this.sessionsByToken.get(session.serverRoutingToken);
      if (tokenSet) {
        tokenSet.delete(session);
        if (tokenSet.size === 0) this.sessionsByToken.delete(session.serverRoutingToken);
      }
    }
    for (const tag of session.subscribedTags) {
      const set = this.subscribersByTag.get(tag);
      if (set) {
        set.delete(session);
        if (set.size === 0) this.subscribersByTag.delete(tag);
      }
    }
    session.subscribedTags.clear();
    if (session.gwId && this.bridgeByGwId.get(session.gwId) === session) {
      this.bridgeByGwId.delete(session.gwId);
    }
  }

  sendJson(session: ClientSession, payload: unknown): boolean {
    if (session.socket.readyState !== 1) return false;
    session.socket.send(JSON.stringify(payload));
    return true;
  }

  stats(): {
    authenticatedConnections: number;
    unauthenticatedConnections: number;
    activeBridges: number;
    subscribedTags: number;
  } {
    let authenticatedConnections = 0;
    let unauthenticatedConnections = 0;
    for (const s of this.allSessions) {
      if (s.socket.readyState === 1) {
        if (s.authenticated) authenticatedConnections++;
        else unauthenticatedConnections++;
      }
    }
    return {
      authenticatedConnections,
      unauthenticatedConnections,
      activeBridges: this.bridgeByGwId.size,
      subscribedTags: this.subscribersByTag.size,
    };
  }

  static readonly MAX_ORIGIN_ENTRIES = 10_000;
}
