import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { io as createClient } from 'socket.io-client';
import { BatchBuffer } from '../src/buffer/BatchBuffer.js';
import { SqliteStore } from '../src/storage/SqliteStore.js';
import { createTelemetryEngine } from '../src/server.js';
import { loadEnv } from '../src/config/env.js';

function waitForEvent(socket, eventName, timeoutMs = 4000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(new Error(`Timed out waiting for socket event "${eventName}"`));
    }, timeoutMs);
    socket.once(eventName, (data) => {
      clearTimeout(timer);
      resolve(data);
    });
  });
}

describe('IoT Telemetry & Real-Time Event Engine', () => {
  it('aggregates high-frequency events and reduces DB writes by >60%', async () => {
    const store = new SqliteStore(':memory:');
    const buffer = new BatchBuffer({
      maxBatchSize: 50,
      flushIntervalMs: 10_000,
      onFlush: ({ aggregates, rawEvents }) => store.writeBatch({ aggregates, rawEvents }),
    });

    const baseTs = Date.now();
    for (let i = 0; i < 200; i++) {
      buffer.push({
        deviceId: `dev-${(i % 4) + 1}`,
        metric: 'temperature',
        unit: '°C',
        value: 50 + (i % 10),
        ts: baseTs + i,
      });
    }

    await buffer.shutdown();
    const stats = buffer.getStats();

    assert.equal(stats.eventsFlushed, 200);
    assert.ok(stats.aggregateRowsWritten <= 20, `Expected <=20 aggregate rows, got ${stats.aggregateRowsWritten}`);
    assert.ok(stats.dbWriteReductionPct > 60, `Expected >60% DB write reduction, got ${stats.dbWriteReductionPct}%`);

    const stored = store.getDeviceTelemetry('dev-1', { metric: 'temperature' });
    assert.ok(stored.length >= 1);
    const totalSamples = stored.reduce((acc, row) => acc + row.sampleCount, 0);
    assert.equal(totalSamples, 50);

    store.close();
  });

  it('streams telemetry over Socket.io, flushes batched data, and serves REST queries', async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'iot-telemetry-test-'));
    const dbPath = path.join(tmpDir, 'telemetry.db');
    const engine = createTelemetryEngine(
      loadEnv({
        DATA_DB_PATH: dbPath,
        BATCH_MAX_SIZE: 100,
        BATCH_FLUSH_INTERVAL_MS: 10_000,
        HEARTBEAT_INTERVAL_MS: 10_000,
        HEARTBEAT_TIMEOUT_MS: 2000,
        HEARTBEAT_MAX_MISSED: 2,
      })
    );

    await new Promise((resolve) => engine.httpServer.listen(0, resolve));
    const port = engine.httpServer.address().port;
    const url = `http://127.0.0.1:${port}`;

    const client = createClient(url, {
      transports: ['websocket'],
      reconnection: false,
      auth: { deviceId: 'sensor-stream-01', deviceType: 'thermal', location: 'lab-1' },
    });

    await waitForEvent(client, 'device:registered');

    for (let i = 1; i <= 25; i++) {
      await new Promise((resolve) => {
        client.emit(
          'telemetry:data',
          {
            metric: 'temperature',
            unit: '°C',
            value: i === 25 ? 90 : 50 + (i % 5),
            seq: i,
            ts: Date.now(),
          },
          resolve
        );
      });
    }

    const flushRes = await fetch(`${url}/api/telemetry/flush`, { method: 'POST' });
    assert.equal(flushRes.status, 200);
    const flushBody = await flushRes.json();
    assert.equal(flushBody.metrics.eventsFlushed, 25);
    assert.ok(flushBody.metrics.dbWriteReductionPct > 60);

    const teleRes = await fetch(`${url}/api/devices/sensor-stream-01/telemetry`);
    const teleBody = await teleRes.json();
    assert.equal(teleBody.records.length, 1);
    assert.equal(teleBody.records[0].sampleCount, 25);

    const alertsRes = await fetch(`${url}/api/alerts`);
    const alertsBody = await alertsRes.json();
    assert.equal(alertsBody.alerts.length, 1);
    assert.equal(alertsBody.alerts[0].severity, 'CRITICAL');

    client.disconnect();
    await engine.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('detects dropped clients via ping/pong heartbeats and persists reconnect state', async () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'iot-hb-test-'));
    const dbPath = path.join(tmpDir, 'hb.db');
    const engine = createTelemetryEngine(
      loadEnv({
        DATA_DB_PATH: dbPath,
        HEARTBEAT_INTERVAL_MS: 120,
        HEARTBEAT_TIMEOUT_MS: 80,
        HEARTBEAT_MAX_MISSED: 2,
      })
    );

    await new Promise((resolve) => engine.httpServer.listen(0, resolve));
    const port = engine.httpServer.address().port;
    const url = `http://127.0.0.1:${port}`;

    // Healthy client responds to telemetry:ping with telemetry:pong
    const healthy = createClient(url, {
      transports: ['websocket'],
      reconnection: false,
      auth: { deviceId: 'healthy-node' },
    });
    healthy.on('telemetry:ping', (payload) => {
      healthy.emit('telemetry:pong', { seq: payload.seq, ts: Date.now() });
    });

    // Silent client ignores pings to simulate a dropped/half-open WebSocket
    const silent = createClient(url, {
      transports: ['websocket'],
      reconnection: false,
      auth: { deviceId: 'silent-node' },
    });

    await Promise.all([
      waitForEvent(healthy, 'device:registered'),
      waitForEvent(silent, 'device:registered'),
    ]);

    const disconnectPromise = waitForEvent(silent, 'disconnect', 2000);
    await disconnectPromise;

    const hbStats = engine.heartbeatMonitor.getStats();
    assert.ok(hbStats.pongsReceived >= 1, 'Healthy client should record pong responses');
    assert.ok(hbStats.evictedConnections >= 1, 'Silent client should be evicted after missed heartbeats');

    const persistedSilent = engine.store.getDevice('silent-node');
    assert.equal(persistedSilent.status, 'DISCONNECTED');
    assert.ok(persistedSilent.missedHeartbeats >= 2);

    // Reconnect silent-node and verify persistent state increments reconnect_count
    const reconnected = createClient(url, {
      transports: ['websocket'],
      reconnection: false,
      auth: { deviceId: 'silent-node' },
    });
    const reg = await waitForEvent(reconnected, 'device:registered');
    assert.equal(reg.status, 'CONNECTED');
    assert.equal(reg.reconnectCount, 1);

    healthy.disconnect();
    reconnected.disconnect();
    await engine.close();
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });
});
