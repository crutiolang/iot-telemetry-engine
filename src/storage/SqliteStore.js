import fs from 'node:fs';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';

/**
 * Persistent SQLite disk storage using Node 22's built-in node:sqlite module.
 * Configured with WAL journaling and batched transactional writes for high throughput.
 */
export class SqliteStore {
  constructor(dbPath = './data/telemetry.db') {
    if (dbPath !== ':memory:') {
      fs.mkdirSync(path.dirname(path.resolve(dbPath)), { recursive: true });
    }
    this.db = new DatabaseSync(dbPath);
    this.db.exec('PRAGMA journal_mode = WAL;');
    this.db.exec('PRAGMA synchronous = NORMAL;');
    this.db.exec('PRAGMA foreign_keys = ON;');
    this.#initSchema();
    this.#prepareStatements();
    this.writeTransactionCount = 0;
    this.aggregateRowsWritten = 0;
    this.rawRowsWritten = 0;
  }

  #initSchema() {
    this.db.exec(`
      CREATE TABLE IF NOT EXISTS devices (
        device_id TEXT PRIMARY KEY,
        device_type TEXT NOT NULL DEFAULT 'sensor',
        location TEXT NOT NULL DEFAULT 'unknown',
        status TEXT NOT NULL DEFAULT 'DISCONNECTED',
        last_socket_id TEXT,
        last_seq INTEGER NOT NULL DEFAULT 0,
        last_seen_at INTEGER,
        last_heartbeat_at INTEGER,
        missed_heartbeats INTEGER NOT NULL DEFAULT 0,
        reconnect_count INTEGER NOT NULL DEFAULT 0,
        total_events INTEGER NOT NULL DEFAULT 0,
        metadata_json TEXT NOT NULL DEFAULT '{}',
        created_at INTEGER NOT NULL,
        updated_at INTEGER NOT NULL
      );

      CREATE TABLE IF NOT EXISTS telemetry_aggregates (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        device_id TEXT NOT NULL,
        metric TEXT NOT NULL,
        unit TEXT NOT NULL DEFAULT '',
        sample_count INTEGER NOT NULL,
        min_value REAL NOT NULL,
        max_value REAL NOT NULL,
        sum_value REAL NOT NULL,
        avg_value REAL NOT NULL,
        first_ts INTEGER NOT NULL,
        last_ts INTEGER NOT NULL,
        flushed_at INTEGER NOT NULL,
        FOREIGN KEY (device_id) REFERENCES devices(device_id)
      );

      CREATE TABLE IF NOT EXISTS telemetry_raw (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        device_id TEXT NOT NULL,
        metric TEXT NOT NULL,
        value REAL NOT NULL,
        unit TEXT NOT NULL DEFAULT '',
        seq INTEGER,
        ts INTEGER NOT NULL,
        FOREIGN KEY (device_id) REFERENCES devices(device_id)
      );

      CREATE TABLE IF NOT EXISTS alerts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        device_id TEXT NOT NULL,
        metric TEXT NOT NULL,
        value REAL NOT NULL,
        threshold REAL NOT NULL,
        severity TEXT NOT NULL,
        message TEXT NOT NULL,
        ts INTEGER NOT NULL
      );

      CREATE INDEX IF NOT EXISTS idx_agg_device_metric_ts
        ON telemetry_aggregates (device_id, metric, last_ts DESC);
      CREATE INDEX IF NOT EXISTS idx_agg_flushed_at
        ON telemetry_aggregates (flushed_at DESC);
      CREATE INDEX IF NOT EXISTS idx_alerts_ts
        ON alerts (ts DESC);
    `);
  }

  #prepareStatements() {
    this.stmts = {
      upsertDevice: this.db.prepare(`
        INSERT INTO devices (
          device_id, device_type, location, status, last_socket_id,
          last_seq, last_seen_at, last_heartbeat_at, missed_heartbeats,
          reconnect_count, total_events, metadata_json, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(device_id) DO UPDATE SET
          device_type = excluded.device_type,
          location = excluded.location,
          status = excluded.status,
          last_socket_id = excluded.last_socket_id,
          last_seq = MAX(devices.last_seq, excluded.last_seq),
          last_seen_at = excluded.last_seen_at,
          last_heartbeat_at = excluded.last_heartbeat_at,
          missed_heartbeats = excluded.missed_heartbeats,
          reconnect_count = excluded.reconnect_count,
          total_events = excluded.total_events,
          metadata_json = excluded.metadata_json,
          updated_at = excluded.updated_at
      `),
      ensureDevice: this.db.prepare(`
        INSERT OR IGNORE INTO devices (
          device_id, device_type, location, status, created_at, updated_at
        ) VALUES (?, ?, ?, 'CONNECTED', ?, ?)
      `),
      getDevice: this.db.prepare('SELECT * FROM devices WHERE device_id = ?'),
      listDevices: this.db.prepare('SELECT * FROM devices ORDER BY device_id ASC'),
      insertAggregate: this.db.prepare(`
        INSERT INTO telemetry_aggregates (
          device_id, metric, unit, sample_count, min_value, max_value,
          sum_value, avg_value, first_ts, last_ts, flushed_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      `),
      insertRaw: this.db.prepare(`
        INSERT INTO telemetry_raw (device_id, metric, value, unit, seq, ts)
        VALUES (?, ?, ?, ?, ?, ?)
      `),
      insertAlert: this.db.prepare(`
        INSERT INTO alerts (device_id, metric, value, threshold, severity, message, ts)
        VALUES (?, ?, ?, ?, ?, ?, ?)
      `),
      getDeviceAggregates: this.db.prepare(`
        SELECT * FROM telemetry_aggregates
        WHERE device_id = ?
        ORDER BY last_ts DESC, id DESC
        LIMIT ?
      `),
      getDeviceAggregatesByMetric: this.db.prepare(`
        SELECT * FROM telemetry_aggregates
        WHERE device_id = ? AND metric = ?
        ORDER BY last_ts DESC, id DESC
        LIMIT ?
      `),
      listAlerts: this.db.prepare(`
        SELECT * FROM alerts
        ORDER BY ts DESC, id DESC
        LIMIT ?
      `),
      countAggregates: this.db.prepare('SELECT COUNT(*) AS count FROM telemetry_aggregates'),
    };
  }

  saveDeviceState(state) {
    const now = Date.now();
    this.stmts.upsertDevice.run(
      state.deviceId,
      state.deviceType || 'sensor',
      state.location || 'unknown',
      state.status,
      state.socketId || null,
      state.lastSeq || 0,
      state.lastSeenAt || now,
      state.lastHeartbeatAt || null,
      state.missedHeartbeats || 0,
      state.reconnectCount || 0,
      state.totalEvents || 0,
      JSON.stringify(state.metadata || {}),
      state.createdAt || now,
      now
    );
  }

  getDevice(deviceId) {
    const row = this.stmts.getDevice.get(deviceId);
    return row ? this.#mapDevice(row) : null;
  }

  listDevices() {
    return this.stmts.listDevices.all().map((r) => this.#mapDevice(r));
  }

  #mapDevice(row) {
    return {
      deviceId: row.device_id,
      deviceType: row.device_type,
      location: row.location,
      status: row.status,
      lastSocketId: row.last_socket_id,
      lastSeq: row.last_seq,
      lastSeenAt: row.last_seen_at,
      lastHeartbeatAt: row.last_heartbeat_at,
      missedHeartbeats: row.missed_heartbeats,
      reconnectCount: row.reconnect_count,
      totalEvents: row.total_events,
      metadata: JSON.parse(row.metadata_json || '{}'),
      createdAt: row.created_at,
      updatedAt: row.updated_at,
    };
  }

  /**
   * Flushes an entire batch of aggregated windows (and optional raw events)
   * inside ONE atomic SQLite disk write transaction.
   */
  writeBatch({ aggregates, rawEvents = [] }) {
    if (aggregates.length === 0 && rawEvents.length === 0) {
      return { dbWriteOps: 0, aggregatesWritten: 0, rawWritten: 0 };
    }

    const now = Date.now();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      for (const agg of aggregates) {
        this.stmts.ensureDevice.run(
          agg.deviceId,
          agg.deviceType || 'sensor',
          agg.location || 'unknown',
          now,
          now
        );
        this.stmts.insertAggregate.run(
          agg.deviceId,
          agg.metric,
          agg.unit || '',
          agg.count,
          agg.min,
          agg.max,
          agg.sum,
          agg.avg,
          agg.firstTs,
          agg.lastTs,
          now
        );
      }

      for (const ev of rawEvents) {
        this.stmts.ensureDevice.run(
          ev.deviceId,
          ev.deviceType || 'sensor',
          ev.location || 'unknown',
          now,
          now
        );
        this.stmts.insertRaw.run(
          ev.deviceId,
          ev.metric,
          ev.value,
          ev.unit || '',
          ev.seq ?? null,
          ev.ts
        );
      }

      this.db.exec('COMMIT');
      this.writeTransactionCount += 1;
      this.aggregateRowsWritten += aggregates.length;
      this.rawRowsWritten += rawEvents.length;

      return {
        dbWriteOps: 1,
        aggregatesWritten: aggregates.length,
        rawWritten: rawEvents.length,
      };
    } catch (err) {
      this.db.exec('ROLLBACK');
      throw err;
    }
  }

  recordAlert(alert) {
    this.stmts.insertAlert.run(
      alert.deviceId,
      alert.metric,
      alert.value,
      alert.threshold,
      alert.severity,
      alert.message,
      alert.ts
    );
  }

  getDeviceTelemetry(deviceId, { metric, limit = 50 } = {}) {
    const safeLimit = Math.min(Math.max(Number(limit) || 50, 1), 500);
    const rows = metric
      ? this.stmts.getDeviceAggregatesByMetric.all(deviceId, metric, safeLimit)
      : this.stmts.getDeviceAggregates.all(deviceId, safeLimit);

    return rows.map((r) => ({
      id: r.id,
      deviceId: r.device_id,
      metric: r.metric,
      unit: r.unit,
      sampleCount: r.sample_count,
      min: Number(r.min_value.toFixed(4)),
      max: Number(r.max_value.toFixed(4)),
      avg: Number(r.avg_value.toFixed(4)),
      sum: Number(r.sum_value.toFixed(4)),
      firstTs: r.first_ts,
      lastTs: r.last_ts,
      flushedAt: r.flushed_at,
    }));
  }

  listAlerts(limit = 50) {
    const safeLimit = Math.min(Math.max(Number(limit) || 50, 1), 200);
    return this.stmts.listAlerts.all(safeLimit);
  }

  getStorageStats() {
    return {
      writeTransactionCount: this.writeTransactionCount,
      aggregateRowsWritten: this.aggregateRowsWritten,
      rawRowsWritten: this.rawRowsWritten,
      totalAggregateRowsInDb: this.stmts.countAggregates.get().count,
    };
  }

  close() {
    this.db.close();
  }
}
