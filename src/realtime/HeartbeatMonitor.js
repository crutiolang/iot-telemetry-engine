/**
 * Application-level heartbeat ping/pong monitor for WebSocket clients.
 * Detects half-open or silently dropped connections, marks devices STALE/DISCONNECTED,
 * and evicts unresponsive sockets cleanly.
 */
export class HeartbeatMonitor {
  constructor({ stateManager, intervalMs = 5000, timeoutMs = 3000, maxMissed = 2 }) {
    this.stateManager = stateManager;
    this.intervalMs = intervalMs;
    this.timeoutMs = timeoutMs;
    this.maxMissed = maxMissed;

    this.trackedSockets = new Map(); // socketId -> { socket, deviceId, pendingTimer, sentAt, seq }
    this.intervalHandle = null;

    this.stats = {
      pingsSent: 0,
      pongsReceived: 0,
      missedTimeouts: 0,
      evictedConnections: 0,
    };
  }

  start() {
    if (this.intervalHandle) return;
    this.intervalHandle = setInterval(() => {
      this.#sendHeartbeatRound();
    }, this.intervalMs);
    this.intervalHandle.unref?.();
  }

  stop() {
    if (this.intervalHandle) {
      clearInterval(this.intervalHandle);
      this.intervalHandle = null;
    }
    for (const entry of this.trackedSockets.values()) {
      if (entry.pendingTimer) clearTimeout(entry.pendingTimer);
    }
    this.trackedSockets.clear();
  }

  track(socket, deviceId) {
    this.untrack(socket.id);
    const entry = {
      socket,
      deviceId,
      pendingTimer: null,
      sentAt: null,
      seq: 0,
    };
    this.trackedSockets.set(socket.id, entry);
  }

  untrack(socketId) {
    const entry = this.trackedSockets.get(socketId);
    if (!entry) return;
    if (entry.pendingTimer) {
      clearTimeout(entry.pendingTimer);
      entry.pendingTimer = null;
    }
    this.trackedSockets.delete(socketId);
  }

  handlePong(socketId, payload = {}) {
    const entry = this.trackedSockets.get(socketId);
    if (!entry) return;

    if (entry.pendingTimer) {
      clearTimeout(entry.pendingTimer);
      entry.pendingTimer = null;
    }

    const latencyMs = entry.sentAt ? Math.max(0, Date.now() - entry.sentAt) : null;
    entry.sentAt = null;
    this.stats.pongsReceived += 1;

    this.stateManager.recordPong(entry.deviceId, socketId, latencyMs);
    return { deviceId: entry.deviceId, seq: payload.seq ?? entry.seq, latencyMs };
  }

  #sendHeartbeatRound() {
    for (const [socketId, entry] of this.trackedSockets.entries()) {
      if (entry.pendingTimer) continue; // previous ping still awaiting timeout/pong

      entry.seq += 1;
      entry.sentAt = Date.now();
      this.stats.pingsSent += 1;

      entry.socket.emit('telemetry:ping', { seq: entry.seq, ts: entry.sentAt });

      entry.pendingTimer = setTimeout(() => {
        entry.pendingTimer = null;
        this.stats.missedTimeouts += 1;

        const { shouldDisconnect } = this.stateManager.markMissedHeartbeat(
          entry.deviceId,
          socketId,
          this.maxMissed
        );

        if (shouldDisconnect) {
          this.stats.evictedConnections += 1;
          this.untrack(socketId);
          entry.socket.disconnect(true);
        }
      }, this.timeoutMs);
      entry.pendingTimer.unref?.();
    }
  }

  getStats() {
    return {
      ...this.stats,
      activeTrackedSockets: this.trackedSockets.size,
      intervalMs: this.intervalMs,
      timeoutMs: this.timeoutMs,
      maxMissed: this.maxMissed,
    };
  }
}
