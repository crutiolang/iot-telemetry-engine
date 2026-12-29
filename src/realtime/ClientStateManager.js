/**
 * Manages persistent client/device session state across disconnects & reconnects.
 * State lifecycle: CONNECTED -> STALE -> DISCONNECTED -> (reconnect) -> CONNECTED
 */
export class ClientStateManager {
  constructor({ store, onStateChange }) {
    this.store = store;
    this.onStateChange = onStateChange;
    this.activeSessions = new Map(); // deviceId -> session object

    // Rehydrate known devices from disk so state persists across server restarts
    for (const d of store.listDevices()) {
      this.activeSessions.set(d.deviceId, {
        ...d,
        socketId: null,
        status: d.status === 'CONNECTED' ? 'DISCONNECTED' : d.status,
      });
    }
  }

  registerConnection({ deviceId, socketId, deviceType = 'sensor', location = 'unknown', metadata = {} }) {
    const now = Date.now();
    const persisted = this.activeSessions.get(deviceId) || this.store.getDevice(deviceId);
    const isReconnect = Boolean(persisted);

    const session = {
      deviceId,
      deviceType: deviceType || persisted?.deviceType || 'sensor',
      location: location || persisted?.location || 'unknown',
      status: 'CONNECTED',
      socketId,
      lastSeq: persisted?.lastSeq || 0,
      lastSeenAt: now,
      lastHeartbeatAt: now,
      missedHeartbeats: 0,
      reconnectCount: isReconnect ? (persisted.reconnectCount || 0) + 1 : 0,
      totalEvents: persisted?.totalEvents || 0,
      metadata: { ...(persisted?.metadata || {}), ...metadata },
      createdAt: persisted?.createdAt || now,
    };

    this.activeSessions.set(deviceId, session);
    this.store.saveDeviceState(session);
    this.onStateChange?.({ ...session, event: isReconnect ? 'reconnected' : 'connected' });
    return session;
  }

  recordTelemetry(deviceId, seq) {
    const session = this.activeSessions.get(deviceId);
    if (!session) return null;
    session.lastSeenAt = Date.now();
    session.totalEvents += 1;
    if (typeof seq === 'number' && seq > session.lastSeq) {
      session.lastSeq = seq;
    }
    if (session.status !== 'CONNECTED') {
      session.status = 'CONNECTED';
      session.missedHeartbeats = 0;
      this.store.saveDeviceState(session);
      this.onStateChange?.({ ...session, event: 'recovered' });
    }
    return session;
  }

  recordPong(deviceId, socketId, latencyMs) {
    const session = this.activeSessions.get(deviceId);
    if (!session || session.socketId !== socketId) return null;
    const prevStatus = session.status;
    session.lastHeartbeatAt = Date.now();
    session.lastSeenAt = session.lastHeartbeatAt;
    session.missedHeartbeats = 0;
    session.status = 'CONNECTED';
    session.lastLatencyMs = latencyMs;

    if (prevStatus !== 'CONNECTED') {
      this.store.saveDeviceState(session);
      this.onStateChange?.({ ...session, event: 'recovered' });
    }
    return session;
  }

  markMissedHeartbeat(deviceId, socketId, maxMissed) {
    const session = this.activeSessions.get(deviceId);
    if (!session || session.socketId !== socketId) return { shouldDisconnect: false, session: null };

    session.missedHeartbeats += 1;
    if (session.missedHeartbeats >= maxMissed) {
      session.status = 'DISCONNECTED';
      this.store.saveDeviceState(session);
      this.onStateChange?.({ ...session, event: 'heartbeat_timeout' });
      return { shouldDisconnect: true, session };
    }

    session.status = 'STALE';
    this.store.saveDeviceState(session);
    this.onStateChange?.({ ...session, event: 'heartbeat_stale' });
    return { shouldDisconnect: false, session };
  }

  markDisconnected(deviceId, socketId, reason = 'disconnect') {
    const session = this.activeSessions.get(deviceId);
    if (!session) return null;
    // Guard against stale socket closing after a newer reconnect already replaced it
    if (socketId && session.socketId && session.socketId !== socketId) {
      return null;
    }

    session.status = 'DISCONNECTED';
    session.socketId = null;
    session.lastDisconnectReason = reason;
    this.store.saveDeviceState(session);
    this.onStateChange?.({ ...session, event: 'disconnected', reason });
    return session;
  }

  listSessions() {
    return Array.from(this.activeSessions.values()).map((s) => ({ ...s }));
  }

  getSummary() {
    let connected = 0;
    let stale = 0;
    let disconnected = 0;
    for (const s of this.activeSessions.values()) {
      if (s.status === 'CONNECTED') connected += 1;
      else if (s.status === 'STALE') stale += 1;
      else disconnected += 1;
    }
    return {
      totalDevices: this.activeSessions.size,
      connected,
      stale,
      disconnected,
    };
  }
}
