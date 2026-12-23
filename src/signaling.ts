import { withTimeout } from './session.js';

type Payload = Record<string, unknown>;
type PhoenixMessage = [string | null, string | null, string, string, Payload];

/** Deux battements sans réponse = connexion morte, détectée en 30 s au plus. */
const HEARTBEAT_MS = 15_000;
const CONNECT_TIMEOUT_MS = 15_000;
const RECONNECT_BASE_MS = 1_000;
const RECONNECT_MAX_MS = 15_000;

export interface SignalingOptions {
  url: string;
  roomId: string;
  participantId: string;
  token?: string;
  /** Appelé avant chaque reconnexion ; renvoie le nouveau jeton. */
  refresh?: () => Promise<string | undefined>;
  onJoined: () => void;
  /** Connexion perdue : une nouvelle tentative est prévue. */
  onLost: () => void;
  /** Fin définitive : salon refusé, ou même identifiant connecté ailleurs. */
  onClosed: (reason: string) => void;
  onEvent: (event: string, payload: Payload) => void;
}

/** Salon Phoenix (WebSocket, sérialiseur v2) avec reconnexion automatique. */
export class Signaling {
  private ws: WebSocket | null = null;
  private joined = false;
  private stopped = false;
  private ref = 0;
  private attempts = 0;
  /** Numéro de l'essai en cours : seul le plus récent compte. */
  private attemptId = 0;
  private awaitingPong = false;
  private heartbeat: ReturnType<typeof setInterval> | undefined;
  private retry: ReturnType<typeof setTimeout> | undefined;

  constructor(private readonly options: SignalingOptions) {}

  /** Première connexion ; échoue si le serveur est injoignable ou refuse le jeton. */
  connect(): Promise<void> {
    return this.open();
  }

  close(): void {
    this.stopped = true;
    this.attemptId += 1;
    clearTimeout(this.retry);
    this.send('leave', {});
    this.drop();
  }

  send(event: string, payload: Payload): void {
    if (this.joined) this.write(`room:${this.options.roomId}`, event, payload, '1');
  }

  /** L'appel fonctionne : la prochaine coupure repart avec un délai court. */
  healthy(): void {
    this.attempts = 0;
  }

  /** Repart d'une nouvelle connexion, avec un jeton frais. */
  reconnect(immediately = false): void {
    if (this.stopped) return;
    this.drop();
    if (immediately) {
      clearTimeout(this.retry);
      this.retry = undefined;
    }
    if (this.retry) return;
    this.options.onLost();
    // Délai croissant avec aléa, pour ne pas saturer le serveur après une coupure générale.
    const base = Math.min(RECONNECT_BASE_MS * 2 ** this.attempts, RECONNECT_MAX_MS);
    this.attempts += 1;
    this.retry = setTimeout(
      () => {
        this.retry = undefined;
        void this.reopen();
      },
      immediately ? 0 : base / 2 + Math.random() * (base / 2),
    );
  }

  private async reopen(): Promise<void> {
    const id = ++this.attemptId;
    try {
      const token = this.options.refresh && (await withTimeout(this.options.refresh));
      if (this.stopped || id !== this.attemptId) return;
      if (token) this.options.token = token;
      await this.open();
    } catch {
      if (id === this.attemptId) this.reconnect();
    }
  }

  private open(): Promise<void> {
    return new Promise((resolve, reject) => {
      const { roomId, participantId, token } = this.options;
      const url = new URL(this.options.url);
      url.searchParams.set('vsn', '2.0.0');
      url.searchParams.set('participant_id', participantId);
      if (token) url.searchParams.set('token', token);

      const ws = new WebSocket(url.toString());
      this.ws = ws;
      this.joined = false;
      let opened = false;
      const timer = setTimeout(() => ws.close(), CONNECT_TIMEOUT_MS);

      ws.onopen = () => {
        if (this.ws !== ws) return;
        opened = true;
        clearTimeout(timer);
        this.startHeartbeat();
        this.write(`room:${roomId}`, 'phx_join', { participant_id: participantId }, '1');
        resolve();
      };
      ws.onclose = () => {
        clearTimeout(timer);
        // Abandonné volontairement : rien à signaler.
        if (this.ws !== ws) return resolve();
        if (opened) this.reconnect();
        else reject(new Error('Connexion à la signalisation impossible (jeton refusé ?)'));
      };
      ws.onmessage = ({ data }) => {
        if (this.ws !== ws) return;
        this.awaitingPong = false;
        try {
          this.receive(JSON.parse(data));
        } catch (e) {
          console.error('[FomaRTC]', e);
        }
      };
    });
  }

  private receive([joinRef, , topic, event, payload]: PhoenixMessage): void {
    if (topic !== `room:${this.options.roomId}`) return;
    if (event === 'phx_reply') {
      const { status, response } = payload as { status?: string; response?: { reason?: string } };
      const reason = response?.reason ?? 'refused';
      if (this.joined) {
        if (status === 'error') this.options.onEvent('sfu_error', { reason });
      } else if (joinRef === '1' && status === 'ok') {
        this.joined = true;
        this.options.onJoined();
      } else if (joinRef === '1') {
        this.end(reason);
      }
    } else if (event === 'phx_close') {
      // Reprendre la place ferait se battre deux onglets sans fin.
      this.end('replaced');
    } else if (event === 'phx_error') {
      this.reconnect();
    } else {
      this.options.onEvent(event, payload);
    }
  }

  private end(reason: string): void {
    this.stopped = true;
    this.drop();
    this.options.onClosed(reason);
  }

  private write(topic: string, event: string, payload: Payload, joinRef: string | null): void {
    if (this.ws?.readyState !== WebSocket.OPEN) return;
    this.ref += 1;
    const message: PhoenixMessage = [joinRef, String(this.ref), topic, event, payload];
    this.ws.send(JSON.stringify(message));
  }

  private startHeartbeat(): void {
    clearInterval(this.heartbeat);
    this.awaitingPong = false;
    this.heartbeat = setInterval(() => {
      if (this.awaitingPong) return this.reconnect();
      this.awaitingPong = true;
      this.write('phoenix', 'heartbeat', {}, null);
    }, HEARTBEAT_MS);
  }

  /** Sans attendre la fermeture, qui peut durer sur un lien mort. */
  private drop(): void {
    clearInterval(this.heartbeat);
    const ws = this.ws;
    this.ws = null;
    this.joined = false;
    ws?.close();
  }
}
