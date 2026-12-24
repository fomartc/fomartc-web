/**
 * Adapts video quality to the network (unstable 3G/4G).
 *
 * Pure logic, no browser API, so it can be tested in isolation:
 * give it a statistics sample every ~2 s and it returns the quality
 * level to apply. Fast way down (2 bad samples), careful way up
 * (5 good samples), and periodic probing from audio-only mode.
 */

export type QualityLevelName = 'good' | 'reduced' | 'low' | 'audio-only';

export interface QualityLevel {
  name: QualityLevelName;
  /** Maximum video bitrate (kbit/s); 0 = video off. */
  maxKbps: number;
  /** Capture resolution divisor (1 = full, 2 = half...). */
  scaleDown: number;
  videoActive: boolean;
}

export function buildLevels(maxVideoKbps: number): QualityLevel[] {
  return [
    { name: 'good', maxKbps: maxVideoKbps, scaleDown: 1, videoActive: true },
    { name: 'reduced', maxKbps: Math.min(300, maxVideoKbps), scaleDown: 2, videoActive: true },
    { name: 'low', maxKbps: Math.min(120, maxVideoKbps), scaleDown: 4, videoActive: true },
    { name: 'audio-only', maxKbps: 0, scaleDown: 4, videoActive: false },
  ];
}

export interface QualitySample {
  /** Estimated available uplink bitrate (bit/s), if the browser provides it. */
  availableOutgoingBps?: number;
  /** Video bitrate actually sent (bit/s). */
  sendBps?: number;
  /** Loss on the receiver side (0..1), from RTCP reports. */
  lossFraction?: number;
  /** Round trip in seconds. */
  rttSeconds?: number;
  /** Sample timestamp (ms). */
  now: number;
}

export interface QualityState {
  level: number;
  badCount: number;
  goodCount: number;
  /** Samples to ignore right after a change (while the bitrate settles). */
  settle: number;
  /** Since when we have been audio only (ms), for periodic probing. */
  audioOnlySince: number;
  /** Wait before the next attempt to bring video back (ms), doubled on each failure. */
  probeDelayMs: number;
  /** True during an attempt to bring video back from audio only. */
  probing: boolean;
}

export const LOSS_BAD = 0.1;
export const LOSS_GOOD = 0.03;
export const RTT_BAD = 1.0;
export const RTT_GOOD = 0.5;
const BAD_SAMPLES = 2;
const GOOD_SAMPLES = 5;
const SETTLE_SAMPLES = 2;
/** At startup, the browser's bitrate estimate takes a few seconds to ramp up: wait. */
const STARTUP_SETTLE_SAMPLES = 4;
const PROBE_MIN_MS = 20_000;
const PROBE_MAX_MS = 120_000;

export function initialState(level: number): QualityState {
  return {
    level,
    badCount: 0,
    goodCount: 0,
    settle: STARTUP_SETTLE_SAMPLES,
    audioOnlySince: 0,
    probeDelayMs: PROBE_MIN_MS,
    probing: false,
  };
}

/**
 * Computes the next state. `minLevel` caps the best quality allowed
 * (e.g. "low" profile: never above "reduced").
 */
export function nextQuality(
  state: QualityState,
  sample: QualitySample,
  levels: QualityLevel[],
  minLevel = 0,
): QualityState {
  const s = { ...state };
  const audioOnly = levels.length - 1;
  const current = levels[s.level];

  // Audio only: retry video at the lowest level after a growing delay.
  if (s.level === audioOnly) {
    if (sample.now - s.audioOnlySince >= s.probeDelayMs) {
      return { ...s, level: audioOnly - 1, probing: true, settle: SETTLE_SAMPLES, badCount: 0, goodCount: 0 };
    }
    return s;
  }

  if (s.settle > 0) {
    s.settle -= 1;
    return s;
  }

  const loss = sample.lossFraction ?? 0;
  const rtt = sample.rttSeconds ?? 0;
  const avail = sample.availableOutgoingBps;

  // Low bitrate only counts when we are really limited by the network
  // (bitrate sent close to the estimate). A still image sends little: the estimate
  // stays low although the network is not to blame.
  const networkLimited =
    avail !== undefined && (sample.sendBps === undefined || sample.sendBps >= avail * 0.6);
  const bad =
    loss > LOSS_BAD ||
    rtt > RTT_BAD ||
    (networkLimited && avail! < current.maxKbps * 1000 * 0.7);

  const upper = s.level > minLevel ? levels[s.level - 1] : undefined;
  const good =
    upper !== undefined &&
    loss < LOSS_GOOD &&
    rtt < RTT_GOOD &&
    avail !== undefined &&
    avail > upper.maxKbps * 1000 * 1.3;

  s.badCount = bad ? s.badCount + 1 : 0;
  s.goodCount = good ? s.goodCount + 1 : 0;

  if (s.badCount >= BAD_SAMPLES) {
    const down = Math.min(s.level + 1, audioOnly);
    const failedProbe = s.probing && down === audioOnly;
    return {
      ...s,
      level: down,
      badCount: 0,
      goodCount: 0,
      settle: SETTLE_SAMPLES,
      audioOnlySince: down === audioOnly ? sample.now : s.audioOnlySince,
      // A failed attempt from audio only doubles the wait before the next one.
      probeDelayMs: failedProbe ? Math.min(s.probeDelayMs * 2, PROBE_MAX_MS) : s.probeDelayMs,
      probing: false,
    };
  }

  if (s.goodCount >= GOOD_SAMPLES && s.level > minLevel) {
    return {
      ...s,
      level: s.level - 1,
      badCount: 0,
      goodCount: 0,
      settle: SETTLE_SAMPLES,
      probing: false,
      probeDelayMs: PROBE_MIN_MS,
    };
  }

  // An attempt that holds (no degradation) is no longer treated as an attempt.
  if (s.probing && !bad && s.goodCount > 0) s.probing = false;
  return s;
}

/**
 * Adds `useinbandfec=1` to the Opus line (built-in error correction: audio
 * survives packet loss) and, if requested, `usedtx=1` (sends almost nothing
 * during silences: saves bandwidth on 3G).
 */
export function tuneOpusSdp(sdp: string, dtx: boolean): string {
  // Full rtpmap line (e.g. "a=rtpmap:111 opus/48000/2"), to insert fmtp right after it.
  const match = sdp.match(/^a=rtpmap:(\d+) opus\/48000[^\r\n]*/im);
  if (!match) return sdp;
  const pt = match[1];
  const fmtpRe = new RegExp(`^a=fmtp:${pt} (.*)$`, 'm');
  const wanted: Record<string, string> = { useinbandfec: '1', ...(dtx ? { usedtx: '1' } : {}) };

  if (fmtpRe.test(sdp)) {
    return sdp.replace(fmtpRe, (_line, params: string) => {
      const map = new Map<string, string>();
      for (const kv of params.split(';')) {
        const [k, v] = kv.trim().split('=');
        if (k) map.set(k, v ?? '');
      }
      for (const [k, v] of Object.entries(wanted)) map.set(k, v);
      return `a=fmtp:${pt} ${[...map].map(([k, v]) => `${k}=${v}`).join(';')}`;
    });
  }
  const line = `a=fmtp:${pt} ${Object.entries(wanted).map(([k, v]) => `${k}=${v}`).join(';')}`;
  return sdp.replace(match[0], `${match[0]}\r\n${line}`);
}
