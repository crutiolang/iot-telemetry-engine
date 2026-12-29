import { BatchBuffer } from '../src/buffer/BatchBuffer.js';
import { SqliteStore } from '../src/storage/SqliteStore.js';

const TOTAL_EVENTS = 1000;
const DEVICE_COUNT = 10;
const BATCH_SIZE = 100;

async function runBenchmark() {
  const store = new SqliteStore(':memory:');
  const buffer = new BatchBuffer({
    maxBatchSize: BATCH_SIZE,
    flushIntervalMs: 60_000,
    onFlush: ({ aggregates, rawEvents }) => store.writeBatch({ aggregates, rawEvents }),
  });

  const startedAt = Date.now();
  for (let i = 0; i < TOTAL_EVENTS; i++) {
    const deviceNum = (i % DEVICE_COUNT) + 1;
    buffer.push({
      deviceId: `bench-sensor-${String(deviceNum).padStart(2, '0')}`,
      deviceType: 'thermal-sensor',
      location: `zone-${String.fromCharCode(65 + (deviceNum % 4))}`,
      metric: 'temperature',
      unit: '°C',
      value: 45 + Math.random() * 25,
      seq: i + 1,
      ts: Date.now(),
    });
  }

  await buffer.shutdown();
  const elapsedMs = Math.max(1, Date.now() - startedAt);
  const stats = buffer.getStats();

  console.log('\n=== IoT Telemetry Batching Benchmark ===');
  console.table({
    'Total Events Ingested': stats.eventsFlushed,
    'Naive DB Writes (1 per event)': stats.eventsFlushed,
    'Actual Aggregated Rows Written': stats.aggregateRowsWritten,
    'Actual DB Write Transactions': stats.dbWriteTransactions,
    'Row Write Reduction (%)': `${stats.rowWriteReductionPct}%`,
    'Transaction Write Reduction (%)': `${stats.writeTransactionReductionPct}%`,
    'Throughput (events/sec)': Math.round((stats.eventsFlushed / elapsedMs) * 1000),
    'Duration (ms)': elapsedMs,
  });

  store.close();
}

runBenchmark().catch((err) => {
  console.error(err);
  process.exit(1);
});
