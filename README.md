# IoT Telemetry & Real-Time Event Engine

A real-time streaming telemetry pipeline built with **Node.js**, **Express.js**, **Socket.io (WebSockets)**, and **SQLite WAL persistence**. Designed to ingest high-frequency events from edge devices, aggregate them in memory before flushing to disk (cutting DB writes by **>60%**, typically **90%+**), and detect dropped connections via application-level heartbeat ping/pong health checks.

## Key Features

- **Real-Time WebSocket Streaming**: High-frequency telemetry ingestion over Socket.io with Zod validation, sequence tracking, anomaly threshold alerts, and live dashboard broadcasts.
- **In-Memory Batching Buffer (`BatchBuffer`)**:
  - Buffers incoming events and flushes on either `BATCH_MAX_SIZE` or `BATCH_FLUSH_INTERVAL_MS` (plus graceful shutdown flush).
  - Computes per-`(deviceId, metric)` statistical rollups (`count`, `min`, `max`, `sum`, `avg`, `firstTs`, `lastTs`) and writes each batch inside **one atomic SQLite transaction**.
  - Tracks live `dbWriteReductionPct`, reducing database writes by **90%+** in high-frequency streams.
- **Heartbeat Ping/Pong Health Checks (`HeartbeatMonitor`)**:
  - Runs explicit `telemetry:ping` / `telemetry:pong` cycles independently of transport keepalives.
  - Detects half-open or silently dropped connections, transitions devices `CONNECTED → STALE → DISCONNECTED`, and evicts unresponsive sockets.
- **Persistent Client State (`ClientStateManager`)**: Stores session metadata (`last_seq`, `reconnect_count`, `missed_heartbeats`, `total_events`, `status`) on disk so state survives disconnects and server restarts.
- **Live Monitoring Dashboard**: Built-in zero-build dashboard served at `/` showing live KPIs, DB write reduction %, device health badges, and real-time anomaly alerts.
- **Edge Device Simulator**: Included CLI simulator (`npm run simulator`) mimicking multiple temperature, vibration, smart meter, and humidity sensors.

## Architecture

```mermaid
flowchart LR
  Sim[Simulated IoT Edge Devices] <-->|Socket.io / WebSockets + ping/pong| IO[Socket Server]
  IO --> HB[Heartbeat Monitor & State Manager]
  IO --> Buf[In-Memory BatchBuffer]
  Buf -->|Aggregated Windows| DB[(SQLite WAL Disk Store)]
  IO --> AD[Anomaly Detector]
  AD --> DB
  DB --> API[Express REST API]
  IO --> Dash[Live Dashboard UI]
  API --> Dash
```

## Quick Start

Requires **Node.js >= 22.5** (uses built-in `node:sqlite` for zero-setup persistent storage).

```bash
cp .env.example .env
npm install
npm run dev
```

Open `http://localhost:4100` to view the live dashboard, then launch the simulator in a second terminal:

```bash
npm run simulator
```

## Tests & Benchmark

```bash
npm test
npm run benchmark
```

## REST API Endpoints

| Method | Endpoint | Description |
| --- | --- | --- |
| `GET` | `/health` | Engine health, device summary, and buffer depth |
| `GET` | `/api/metrics` | Buffer write-reduction stats, heartbeat stats, and storage totals |
| `GET` | `/api/devices` | All devices with persistent online/stale/offline state |
| `GET` | `/api/devices/:deviceId` | Detailed persistent state for one device |
| `GET` | `/api/devices/:deviceId/telemetry` | Query aggregated telemetry rollups (`?metric=temperature&limit=50`) |
| `GET` | `/api/alerts` | Recent threshold anomaly alerts |
| `POST` | `/api/telemetry/flush` | Manually trigger a batch buffer flush |

## Project Structure

```text
iot-telemetry-engine/
├── public/index.html
├── scripts/benchmark.js
├── src/
│   ├── buffer/BatchBuffer.js
│   ├── config/env.js
│   ├── realtime/{ClientStateManager,HeartbeatMonitor,socketServer}.js
│   ├── services/AnomalyDetector.js
│   ├── simulator/deviceSimulator.js
│   ├── storage/SqliteStore.js
│   ├── app.js
│   └── server.js
└── tests/engine.test.js
```

## License

MIT — Built by Kushan Kapoor
