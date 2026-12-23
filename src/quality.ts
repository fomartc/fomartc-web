/**
 * Adaptation de la qualité vidéo au réseau (3G/4G instables).
 *
 * Logique pure, sans API navigateur, pour pouvoir la tester isolément :
 * on lui donne un échantillon de statistiques toutes les ~2 s, elle renvoie le niveau
 * de qualité à appliquer. Descente rapide (2 mauvais échantillons), remontée prudente
 * (5 bons échantillons), et sondage périodique depuis le mode audio seul.
 */

export type QualityLevelName = 'good' | 'reduced' | 'low' | 'audio-only';

export interface QualityLevel {
  name: QualityLevelName;
  /** Débit vidéo maximal (kbit/s) ; 0 = vidéo coupée. */
  maxKbps: number;
  /** Division de la résolution de capture (1 = pleine, 2 = moitié...). */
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
  /** Estimation du débit montant disponible (bit/s), si le navigateur la fournit. */
  availableOutgoingBps?: number;
  /** Débit vidéo réellement envoyé (bit/s). */
  sendBps?: number;
  /** Perte côté destinataire (0..1), d'après les rapports RTCP. */
  lossFraction?: number;
  /** Aller-retour en secondes. */
  rttSeconds?: number;
  /** Horodatage de l'échantillon (ms). */
  now: number;
}

export interface QualityState {
  level: number;
  badCount: number;
  goodCount: number;
  /** Échantillons à ignorer juste après un changement (le temps que le débit se stabilise). */
  settle: number;
  /** Depuis quand on est en audio seul (ms), pour sonder périodiquement. */
  audioOnlySince: number;
  /** Attente avant le prochain essai de retour à la vidéo (ms), doublée à chaque échec. */
  probeDelayMs: number;
  /** Vrai pendant un essai de retour à la vidéo depuis l'audio seul. */
  probing: boolean;
}

export const LOSS_BAD = 0.1;
export const LOSS_GOOD = 0.03;
export const RTT_BAD = 1.0;
export const RTT_GOOD = 0.5;
const BAD_SAMPLES = 2;
const GOOD_SAMPLES = 5;
const SETTLE_SAMPLES = 2;
/** Au démarrage, l'estimation de débit du navigateur monte en quelques secondes : on attend. */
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
 * Calcule le prochain état. `minLevel` borne la meilleure qualité autorisée
 * (ex. profil « low » : jamais au-dessus de « reduced »).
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

  // Audio seul : on retente la vidéo au plus bas niveau après un délai croissant.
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

  // Le manque de débit ne compte que si l'on est réellement limité par le réseau
  // (débit envoyé proche de l'estimation). Une image fixe envoie peu : l'estimation
  // reste basse sans que le réseau soit en cause.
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
      // Un essai raté depuis l'audio seul double l'attente avant le suivant.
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

  // Un essai qui tient (pas de dégradation) n'est plus considéré comme un essai.
  if (s.probing && !bad && s.goodCount > 0) s.probing = false;
  return s;
}

/**
 * Ajoute à la ligne Opus `useinbandfec=1` (correction d'erreurs intégrée : l'audio
 * survit aux pertes de paquets) et, si demandé, `usedtx=1` (n'envoie presque rien
 * pendant les silences : économise la bande passante en 3G).
 */
export function tuneOpusSdp(sdp: string, dtx: boolean): string {
  // Ligne rtpmap complète (ex. « a=rtpmap:111 opus/48000/2 »), pour insérer fmtp juste après.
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
