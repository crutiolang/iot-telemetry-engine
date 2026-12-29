const DEFAULT_THRESHOLDS = {
  temperature: { warn: 75, critical: 85, unit: '°C' },
  vibration: { warn: 7.5, critical: 9.5, unit: 'mm/s' },
  power_watts: { warn: 420, critical: 480, unit: 'W' },
  humidity: { warn: 85, critical: 95, unit: '%' },
};

export class AnomalyDetector {
  constructor(thresholds = DEFAULT_THRESHOLDS) {
    this.thresholds = thresholds;
  }

  evaluate(event) {
    const rule = this.thresholds[event.metric];
    if (!rule) return null;

    if (event.value >= rule.critical) {
      return {
        deviceId: event.deviceId,
        metric: event.metric,
        value: event.value,
        threshold: rule.critical,
        severity: 'CRITICAL',
        message: `${event.deviceId} ${event.metric} hit critical level (${event.value}${rule.unit} >= ${rule.critical}${rule.unit})`,
        ts: event.ts,
      };
    }

    if (event.value >= rule.warn) {
      return {
        deviceId: event.deviceId,
        metric: event.metric,
        value: event.value,
        threshold: rule.warn,
        severity: 'WARNING',
        message: `${event.deviceId} ${event.metric} exceeded warning threshold (${event.value}${rule.unit} >= ${rule.warn}${rule.unit})`,
        ts: event.ts,
      };
    }

    return null;
  }
}
