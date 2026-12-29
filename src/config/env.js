import 'dotenv/config';

export function loadEnv(overrides = {}) {
  const source = { ...process.env, ...overrides };
  return {
    port: Number(source.PORT || 4100),
    dbPath: source.DATA_DB_PATH || './data/telemetry.db',
    batch: {
      maxBatchSize: Number(source.BATCH_MAX_SIZE || 50),
      flushIntervalMs: Number(source.BATCH_FLUSH_INTERVAL_MS || 2000),
      maxBufferSize: Number(source.BATCH_MAX_BUFFER_SIZE || 10000),
      persistRawEvents: String(source.PERSIST_RAW_EVENTS || 'false').toLowerCase() === 'true',
    },
    heartbeat: {
      intervalMs: Number(source.HEARTBEAT_INTERVAL_MS || 5000),
      timeoutMs: Number(source.HEARTBEAT_TIMEOUT_MS || 3000),
      maxMissed: Number(source.HEARTBEAT_MAX_MISSED || 2),
    },
  };
}

export const env = loadEnv();
