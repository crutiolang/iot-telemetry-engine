import http from 'node:http';
import { env } from './config/env.js';
import { SqliteStore } from './storage/SqliteStore.js';
import { BatchBuffer } from './buffer/BatchBuffer.js';
import { AnomalyDetector } from './services/AnomalyDetector.js';
import { ClientStateManager } from './realtime/ClientStateManager.js';
import { HeartbeatMonitor } from './realtime/HeartbeatMonitor.js';
import { attachSocketServer } from './realtime/socketServer.js';
import { createApp } from './app.js';

export function createTelemetryEngine(config = env) {
  const store = new SqliteStore(config.dbPath);
  const anomalyDetector = new AnomalyDetector();
  const stateManager = new ClientStateManager({ store });

  const batchBuffer = new BatchBuffer({
    maxBatchSize: config.batch.maxBatchSize,
    flushIntervalMs: config.batch.flushIntervalMs,
    maxBufferSize: config.batch.maxBufferSize,
    persistRawEvents: config.batch.persistRawEvents,
    onFlush: ({ aggregates, rawEvents }) => store.writeBatch({ aggregates, rawEvents }),
  });

  const heartbeatMonitor = new HeartbeatMonitor({
    stateManager,
    intervalMs: config.heartbeat.intervalMs,
    timeoutMs: config.heartbeat.timeoutMs,
    maxMissed: config.heartbeat.maxMissed,
  });

  const app = createApp({ store, batchBuffer, stateManager, heartbeatMonitor });
  const httpServer = http.createServer(app);
  const socketServer = attachSocketServer({
    httpServer,
    batchBuffer,
    stateManager,
    heartbeatMonitor,
    anomalyDetector,
    store,
  });

  batchBuffer.start();
  heartbeatMonitor.start();

  async function close() {
    heartbeatMonitor.stop();
    await batchBuffer.shutdown();
    await socketServer.close();
    await new Promise((resolve) => httpServer.close(() => resolve()));
    store.close();
  }

  return {
    httpServer,
    app,
    store,
    batchBuffer,
    stateManager,
    heartbeatMonitor,
    io: socketServer.io,
    close,
  };
}

import { fileURLToPath } from 'node:url';

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const engine = createTelemetryEngine(env);
  engine.httpServer.listen(env.port, () => {
    console.log(`IoT Telemetry Engine listening on http://localhost:${env.port}`);
    console.log(`Dashboard UI: http://localhost:${env.port}`);
  });

  const shutdown = async (signal) => {
    console.log(`\nReceived ${signal}. Flushing remaining batch buffer and shutting down...`);
    await engine.close();
    process.exit(0);
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}
