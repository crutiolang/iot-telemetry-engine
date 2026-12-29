import { Server } from 'socket.io';
import { z } from 'zod';

const telemetrySchema = z.object({
  deviceId: z.string().min(1).max(100),
  deviceType: z.string().max(60).optional(),
  location: z.string().max(100).optional(),
  metric: z.string().min(1).max(60),
  value: z.number().finite(),
  unit: z.string().max(20).optional(),
  seq: z.number().int().nonnegative().optional(),
  ts: z.number().int().positive().optional(),
});

const registerSchema = z.object({
  deviceId: z.string().min(1).max(100),
  deviceType: z.string().max(60).optional(),
  location: z.string().max(100).optional(),
  metadata: z.record(z.unknown()).optional(),
});

export function attachSocketServer({
  httpServer,
  batchBuffer,
  stateManager,
  heartbeatMonitor,
  anomalyDetector,
  store,
}) {
  const io = new Server(httpServer, {
    cors: { origin: '*' },
    transports: ['websocket', 'polling'],
  });

  const dashboardRoom = 'dashboard';

  function broadcastMetrics() {
    io.to(dashboardRoom).emit('metrics:update', {
      buffer: batchBuffer.getStats(),
      heartbeat: heartbeatMonitor.getStats(),
      devices: stateManager.getSummary(),
      storage: store.getStorageStats(),
      ts: Date.now(),
    });
  }

  // Forward device state transitions to connected dashboards
  const prevOnStateChange = stateManager.onStateChange;
  stateManager.onStateChange = (change) => {
    prevOnStateChange?.(change);
    io.to(dashboardRoom).emit('device:state', change);
  };

  // Forward batch flush summaries to connected dashboards
  const prevOnFlushComplete = batchBuffer.onFlushComplete;
  batchBuffer.onFlushComplete = (summary) => {
    prevOnFlushComplete?.(summary);
    io.to(dashboardRoom).emit('buffer:flushed', summary);
    broadcastMetrics();
  };

  io.on('connection', (socket) => {
    const auth = socket.handshake.auth || {};
    let boundDeviceId = null;

    if (auth.role === 'dashboard') {
      socket.join(dashboardRoom);
      socket.emit('dashboard:snapshot', {
        devices: stateManager.listSessions(),
        alerts: store.listAlerts(25),
        metrics: {
          buffer: batchBuffer.getStats(),
          heartbeat: heartbeatMonitor.getStats(),
          devices: stateManager.getSummary(),
          storage: store.getStorageStats(),
        },
      });
    }

    const autoRegister = (payload) => {
      const parsed = registerSchema.safeParse(payload);
      if (!parsed.success) {
        socket.emit('telemetry:error', { code: 'INVALID_REGISTRATION', issues: parsed.error.issues });
        return null;
      }
      const session = stateManager.registerConnection({
        ...parsed.data,
        socketId: socket.id,
      });
      boundDeviceId = session.deviceId;
      heartbeatMonitor.track(socket, boundDeviceId);
      socket.emit('device:registered', {
        deviceId: session.deviceId,
        status: session.status,
        lastSeq: session.lastSeq,
        reconnectCount: session.reconnectCount,
        heartbeatIntervalMs: heartbeatMonitor.intervalMs,
      });
      return session;
    };

    if (auth.deviceId) {
      autoRegister({
        deviceId: auth.deviceId,
        deviceType: auth.deviceType,
        location: auth.location,
        metadata: auth.metadata,
      });
    }

    socket.on('dashboard:subscribe', () => {
      socket.join(dashboardRoom);
      socket.emit('dashboard:snapshot', {
        devices: stateManager.listSessions(),
        alerts: store.listAlerts(25),
        metrics: {
          buffer: batchBuffer.getStats(),
          heartbeat: heartbeatMonitor.getStats(),
          devices: stateManager.getSummary(),
          storage: store.getStorageStats(),
        },
      });
    });

    socket.on('device:register', (payload, ack) => {
      const session = autoRegister(payload);
      if (typeof ack === 'function') {
        ack(session ? { ok: true, session } : { ok: false, error: 'INVALID_REGISTRATION' });
      }
    });

    socket.on('telemetry:pong', (payload) => {
      const result = heartbeatMonitor.handlePong(socket.id, payload);
      if (result) {
        io.to(dashboardRoom).emit('device:heartbeat', result);
      }
    });

    socket.on('telemetry:data', (rawPayload, ack) => {
      const events = Array.isArray(rawPayload) ? rawPayload : [rawPayload];
      let acceptedCount = 0;
      let rejectedCount = 0;

      for (const item of events) {
        const parsed = telemetrySchema.safeParse({
          ...item,
          deviceId: item?.deviceId || boundDeviceId,
        });

        if (!parsed.success) {
          rejectedCount += 1;
          continue;
        }

        const ev = {
          ...parsed.data,
          ts: parsed.data.ts || Date.now(),
        };

        if (!boundDeviceId) {
          autoRegister({
            deviceId: ev.deviceId,
            deviceType: ev.deviceType,
            location: ev.location,
          });
        }

        stateManager.recordTelemetry(ev.deviceId, ev.seq);
        const queued = batchBuffer.push(ev);
        if (!queued.accepted) {
          rejectedCount += 1;
          continue;
        }
        acceptedCount += 1;

        const alert = anomalyDetector.evaluate(ev);
        if (alert) {
          store.recordAlert(alert);
          io.to(dashboardRoom).emit('telemetry:alert', alert);
        }

        io.to(dashboardRoom).emit('telemetry:live', ev);
      }

      if (typeof ack === 'function') {
        ack({ ok: rejectedCount === 0, accepted: acceptedCount, rejected: rejectedCount });
      }
    });

    socket.on('disconnect', (reason) => {
      heartbeatMonitor.untrack(socket.id);
      if (boundDeviceId) {
        stateManager.markDisconnected(boundDeviceId, socket.id, reason);
      }
    });
  });

  const metricsTimer = setInterval(broadcastMetrics, 2000);
  metricsTimer.unref?.();

  return {
    io,
    close: () => {
      clearInterval(metricsTimer);
      return new Promise((resolve) => io.close(() => resolve()));
    },
  };
}
