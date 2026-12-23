/** Médias autorisés dans le salon, fixés par le projet et appliqués par le serveur. */
export type MediaProfile = 'audio_video' | 'audio_only' | 'video_only';

export type ConnectionState = 'connecting' | 'connected' | 'reconnecting' | 'disconnected';

/** Réponse de `POST /api/rooms/:roomId/join` (API gateway). */
export interface JoinRoomSession {
  participant_id: string;
  signaling_token: string;
  ice_servers: RTCIceServer[];
  /** `video_sfu` : appel de groupe (FomaRtcGroupClient). Sinon appel direct (FomaRtcClient). */
  mode?: string;
  media?: MediaProfile;
}

const REQUEST_TIMEOUT_MS = 15_000;

/** Échoue si `task` dure trop : une requête figée en 3G bloquerait sinon la reconnexion. */
export function withTimeout<T>(task: (signal: AbortSignal) => Promise<T>): Promise<T> {
  // AbortController plutôt que AbortSignal.timeout(), absent d'iOS 15.
  const controller = new AbortController();
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => {
      controller.abort();
      reject(new Error('Délai dépassé'));
    }, REQUEST_TIMEOUT_MS);
    task(controller.signal)
      .then(resolve, reject)
      .finally(() => clearTimeout(timer));
  });
}

/**
 * Demande à l'API un jeton de signalisation et des identifiants TURN.
 * En production, appelez plutôt cet endpoint depuis VOTRE serveur (la clé API ne doit
 * jamais être livrée au navigateur), puis transmettez la réponse au client.
 */
export async function joinRoomSession(
  apiBaseUrl: string,
  roomId: string,
  participantId?: string,
  apiKey?: string,
): Promise<JoinRoomSession> {
  return withTimeout(async (signal) => {
    const res = await fetch(`${apiBaseUrl.replace(/\/$/, '')}/rooms/${encodeURIComponent(roomId)}/join`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', ...(apiKey ? { 'x-api-key': apiKey } : {}) },
      body: JSON.stringify(participantId ? { participant_id: participantId } : {}),
      signal,
    });
    if (!res.ok) {
      throw new Error(`Échec de l'accès au salon (${res.status})`);
    }
    return (await res.json()) as JoinRoomSession;
  });
}
