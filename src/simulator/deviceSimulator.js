import { io } from 'socket.io-client';

const SERVER_URL = process.env.SERVER_URL || 'http://localhost:4100';
const DEVICE_COUNT = Number(process.env.SIM_DEVICE_COUNT || 6);
const INTERVAL_MS = Number(process.env.SIM_INTERVAL_MS || 200);
const DURATION_SECONDS = Number(process.env.SIM_DURATION_SECONDS || 0);

const PROFILES = [
  { deviceType: 'thermal-sensor', metric: 'temperature', unit: '°C', base: 52, jitter: 8, spikeValue: 88 },
  { deviceType: 'vibration-node', metric: 'vibration', unit: 'mm/s', base: 3.4, jitter: 1.5, spikeValue: 9.8 },
  { deviceType: 'smart-meter', metric: 'power_watts', unit: 'W', base: 260, jitter: 55, spikeValue: 495 },
  { deviceType: 'humidity-sensor', metric: 'humidity', unit: '%', base: 58, jitter: 10, spikeValue: 96 },
];

function createDevice(index) {
  const profile = PROFILES[index % PROFILES.length];
  const deviceId = `edge-${profile.deviceType}-${String(index + 1).padStart(2, '0')}`;
  const location = `zone-${String.fromCharCode(65 + (index % 4))}`;
  let seq = 0;

  const socket = io(SERVER_URL, {
    transports: ['websocket'],
    reconnection: true,
    auth: {
      deviceId,
      deviceType: profile.deviceType,
      location,
      metadata: { firmware: '2.4.1' },
    },
  });

  // Respond promptly to application-level heartbeat ping/pong health checks
  socket.on('telemetry:ping', (payload) => {
    socket.emit('telemetry:pong', { seq: payload.seq, ts: Date.now() });
  });

  socket.on('connect', () => {
    console.log(`[SIM] ${deviceId} connected (${location})`);
  });

  socket.on('disconnect', (reason) => {
    console.log(`[SIM] ${deviceId} disconnected: ${reason}`);
  });

  const timer = setInterval(() => {
    if (!socket.connected) return;
    seq += 1;
    const isAnomaly = Math.random() < 0.03;
    const value = isAnomaly
      ? profile.spikeValue
      : Number((profile.base + (Math.random() * 2 - 1) * profile.jitter).toFixed(2));

    socket.emit('telemetry:data', {
      deviceId,
      deviceType: profile.deviceType,
      location,
      metric: profile.metric,
      value,
      unit: profile.unit,
      seq,
      ts: Date.now(),
    });
  }, INTERVAL_MS);

  return {
    deviceId,
    stop: () => {
      clearInterval(timer);
      socket.disconnect();
    },
  };
}

console.log(`Starting ${DEVICE_COUNT} simulated IoT devices -> ${SERVER_URL} (interval=${INTERVAL_MS}ms)`);
const devices = Array.from({ length: DEVICE_COUNT }, (_, i) => createDevice(i));

const shutdown = () => {
  console.log('\nStopping simulated devices...');
  for (const d of devices) d.stop();
  process.exit(0);
};

if (DURATION_SECONDS > 0) {
  setTimeout(shutdown, DURATION_SECONDS * 1000);
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
