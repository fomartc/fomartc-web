/** Media allowed in the room, set by the project and enforced by the server. */
export type MediaProfile = 'audio_video' | 'audio_only' | 'video_only';

export type ConnectionState = 'connecting' | 'connected' | 'reconnecting' | 'disconnected';

/** Response of `POST /api/rooms/:roomId/join` (API gateway). */
export interface JoinRoomSession {
  participant_id: string;
  signaling_token: string;
  ice_servers: RTCIceServer[];
  /** `video_sfu`: group call (FomaRtcGroupClient). Otherwise direct call (FomaRtcClient). */
  mode?: string;
  media?: MediaProfile;
}

const REQUEST_TIMEOUT_MS = 15_000;

/** Fails if `task` takes too long: a request stuck on 3G would otherwise block reconnection. */
export function withTimeout<T>(task: (signal: AbortSignal) => Promise<T>): Promise<T> {
  // AbortController rather than AbortSignal.timeout(), which iOS 15 lacks.
  const controller = new AbortController();
  return new Promise<T>((resolve, reject) => {
    const timer = setTimeout(() => {
      controller.abort();
      reject(new Error('Timed out'));
    }, REQUEST_TIMEOUT_MS);
    task(controller.signal)
      .then(resolve, reject)
      .finally(() => clearTimeout(timer));
  });
}

/**
 * Asks the API for a signaling token and TURN credentials.
 * In production, call this endpoint from YOUR server instead (the API key must
 * never be shipped to the browser), then pass the response to the client.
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
      throw new Error(`Could not join the room (${res.status})`);
    }
    return (await res.json()) as JoinRoomSession;
  });
}
