import path from 'node:path';
import { fileURLToPath } from 'node:url';
import express from 'express';
import cors from 'cors';
import helmet from 'helmet';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const publicDir = path.resolve(__dirname, '../public');

export function createApp({ store, batchBuffer, stateManager, heartbeatMonitor }) {
  const app = express();

  app.use(
    helmet({
      contentSecurityPolicy: false,
    })
  );
  app.use(cors());
  app.use(express.json({ limit: '1mb' }));
  app.use(express.static(publicDir));

  app.get('/health', (_req, res) => {
    res.status(200).json({
      status: 'ok',
      service: 'iot-telemetry-engine',
      devices: stateManager.getSummary(),
      bufferDepth: batchBuffer.buffer.length,
    });
  });

  app.get('/api/metrics', (_req, res) => {
    res.status(200).json({
      buffer: batchBuffer.getStats(),
      heartbeat: heartbeatMonitor.getStats(),
      devices: stateManager.getSummary(),
      storage: store.getStorageStats(),
      timestamp: Date.now(),
    });
  });

  app.get('/api/devices', (_req, res) => {
    res.status(200).json({
      summary: stateManager.getSummary(),
      devices: stateManager.listSessions(),
    });
  });

  app.get('/api/devices/:deviceId', (req, res) => {
    const device = store.getDevice(req.params.deviceId);
    if (!device) {
      return res.status(404).json({ error: 'Device not found' });
    }
    return res.status(200).json({ device });
  });

  app.get('/api/devices/:deviceId/telemetry', (req, res) => {
    const metric = typeof req.query.metric === 'string' ? req.query.metric : undefined;
    const limit = Number(req.query.limit || 50);
    const records = store.getDeviceTelemetry(req.params.deviceId, { metric, limit });
    res.status(200).json({
      deviceId: req.params.deviceId,
      metric: metric || 'all',
      count: records.length,
      records,
    });
  });

  app.get('/api/alerts', (req, res) => {
    const limit = Number(req.query.limit || 50);
    res.status(200).json({ alerts: store.listAlerts(limit) });
  });

  app.post('/api/telemetry/flush', async (_req, res, next) => {
    try {
      const result = await batchBuffer.flush('manual');
      res.status(200).json({ result, metrics: batchBuffer.getStats() });
    } catch (err) {
      next(err);
    }
  });

  app.use((err, _req, res, _next) => {
    console.error('[Telemetry API Error]', err);
    res.status(500).json({ error: 'Internal server error' });
  });

  return app;
}
