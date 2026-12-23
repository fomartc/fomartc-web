import {
  buildLevels,
  initialState,
  nextQuality,
  tuneOpusSdp,
  type QualityLevel,
  type QualityLevelName,
  type QualityState,
} from './quality.js';
import { withTimeout, type ConnectionState, type MediaProfile } from './session.js';

/**
 * - `auto` : vidéo 640×360 adaptée en continu au réseau (par défaut) ;
 * - `low` : réseau 3G/faible, 320×240 à 15 i/s, jamais au-dessus du niveau « reduced » ;
 * - `high` : réseau fiable, pas d'adaptation automatique.
 */
export type NetworkProfile = 'auto' | 'low' | 'high';

export interface NetworkQuality {
  level: QualityLevelName;
  /** Débit vidéo envoyé (kbit/s). */
  sendKbps: number;
  /** Estimation du débit montant disponible (kbit/s), si connue. */
  availableKbps?: number;
  rttMs?: number;
  /** Perte vue par le destinataire de notre flux (%). */
  lossPct?: number;
  /** Perte sur le flux que nous recevons (%). */
  recvLossPct?: number;
  /** Vrai si le média passe par le relais TURN. */
  relayed: boolean;
}

export interface FomaRtcConfig {
  /** URL WebSocket Phoenix, ex. wss://rtc.example.com/socket/websocket */
  signalingUrl: string;
  roomId: string;
  participantId: string;
  /**
   * Jeton de signalisation renvoyé par `POST /api/rooms/:roomId/join`.
   * Obligatoire quand le serveur tourne avec SIGNALING_REQUIRE_TOKEN=true.
   */
  token?: string;
  /** Serveurs ICE renvoyés par l'API (`ice_servers`), avec le relais TURN. */
  iceServers?: RTCIceServer[];
  /**
   * Appelé avant chaque reconnexion pour obtenir un jeton et des identifiants TURN
   * frais (ils expirent). Sans ce rappel, le jeton initial est réutilisé.
   */
  refreshSession?: () => Promise<{ token?: string; iceServers?: RTCIceServer[] }>;
  networkProfile?: NetworkProfile;
  /** Médias à capturer : `media` de la réponse de l'API. Défaut : audio et vidéo. */
  media?: MediaProfile;
  /** Débit vidéo maximal en bonne qualité (kbit/s). Défaut : 600. */
  maxVideoBitrateKbps?: number;
  /**
   * Autorise une vidéo de test générée (canvas) si la caméra est indisponible.
   * Désactivé par défaut : sinon l'application croirait filmer alors qu'elle ne le fait pas.
   */
  allowFakeMedia?: boolean;
  onLocalStream?: (stream: MediaStream) => void;
  onRemoteStream?: (stream: MediaStream) => void;
  onStatusChange?: (status: string) => void;
  onConnectionStateChange?: (state: ConnectionState) => void;
  onNetworkQuality?: (quality: NetworkQuality) => void;
  /** Le correspondant a coupé (true) ou rétabli (false) sa vidéo à cause du réseau. */
  onRemoteVideoPaused?: (paused: boolean) => void;
  onPeerLeft?: (participantId: string) => void;
  onError?: (error: Error) => void;
}

type PhoenixMessage = [string | null, string | null, string, string, Record<string, unknown>];

/** Deux battements sans réponse = connexion morte, détectée en 30 s au plus. */
const HEARTBEAT_MS = 15_000;
const CONNECT_TIMEOUT_MS = 15_000;
const RECONNECT_BASE_MS = 1_000;
const RECONNECT_MAX_MS = 15_000;
/** Délai avant de relancer ICE quand la connexion média est « disconnected ». */
const ICE_DISCONNECT_GRACE_MS = 3_000;
const ICE_RESTART_MAX = 6;
/** Délai pendant lequel on garde l'appel si le pair perd sa signalisation sans raccrocher. */
const PEER_LEFT_GRACE_MS = 20_000;
const STATS_INTERVAL_MS = 2_000;
const PEER_REQUEST = 'demande du pair';
/** Après une (re)connexion, temps laissé au pair pour dire s'il poursuit l'appel. */
const PEER_DECISION_MS = 5_000;

function randomId(): string {
  return Math.random().toString(36).slice(2, 10);
}

/** Identifiant ICE d'une description : il change à chaque relance ICE. */
function iceUfrag(sdp: string | undefined): string | undefined {
  return sdp?.match(/^a=ice-ufrag:(\S+)/m)?.[1];
}

/**
 * Appel vidéo 1-à-1 (P2P, relayé par TURN si besoin) via la signalisation Phoenix,
 * conçu pour les réseaux mobiles instables : reconnexion automatique de la
 * signalisation, relance ICE après une coupure ou un changement de réseau, et
 * adaptation continue de la vidéo au débit (jusqu'à l'audio seul).
 */
export class FomaRtcClient {
  private config: FomaRtcConfig;
  private ws: WebSocket | null = null;
  private pc: RTCPeerConnection | null = null;
  private localStream: MediaStream | null = null;
  private remotePeerId: string | null = null;
  /** Identifiant de NOTRE connexion média courante (change à chaque nouvelle connexion). */
  private pcId: string | null = null;
  /** Identifiant de la connexion média du pair, pour distinguer renégociation et nouvel appel. */
  private remotePcId: string | null = null;
  /** Appel que nous avons oublié (page rouverte) : le nôtre le remplace, ses relances sont ignorées. */
  private forgottenPcId: string | null = null;
  /** Vrai si l'état de l'appel est convenu avec le pair depuis notre dernière connexion au serveur. */
  private peerReady = false;
  private joinedAt = 0;
  /** Participant arrivé pendant un appel : il est appelé dès que cet appel se termine. */
  private waitingPeer: string | null = null;
  /** Vrai si nous avons créé l'offre initiale : c'est nous qui relançons ICE. */
  private isOfferer = false;
  private pendingCandidates: RTCIceCandidateInit[] = [];
  private heartbeat: ReturnType<typeof setInterval> | null = null;
  private awaitingPong = false;
  private ref = 0;
  private stopped = false;
  private joined = false;
  private reconnectAttempts = 0;
  /** Numéro de l'essai de reconnexion en cours : seul le plus récent compte. */
  private reconnectId = 0;
  private networkType: string | undefined;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private iceTimer: ReturnType<typeof setTimeout> | null = null;
  private iceRestarts = 0;
  private restartPending = false;
  private peerLeftTimer: ReturnType<typeof setTimeout> | null = null;
  private statsTimer: ReturnType<typeof setInterval> | null = null;
  private levels: QualityLevel[];
  private quality: QualityState;
  private minLevel: number;
  private lastBytesSent = 0;
  private lastStatsAt = 0;
  private lastRecv = { lost: 0, received: 0 };
  private connectionState: ConnectionState = 'disconnected';
  /** Les messages sont traités un par un, dans l'ordre d'arrivée. */
  private inbox: Promise<void> = Promise.resolve();
  private readonly onOnline = () => this.handleNetworkChange();
  private readonly onNetworkTypeChange = () => {
    // Sur Android, « change » se déclenche aussi à chaque variation de débit ou de latence :
    // seul un vrai changement d'interface (Wi-Fi ↔ cellulaire) justifie de tout relancer.
    const type = this.networkInfo()?.type;
    const changed = type !== this.networkType;
    this.networkType = type;
    if (changed && type !== 'none') this.handleNetworkChange();
  };

  constructor(config: FomaRtcConfig) {
    this.config = {
      iceServers: [{ urls: 'stun:stun.l.google.com:19302' }],
      networkProfile: 'auto',
      maxVideoBitrateKbps: 600,
      ...config,
    };
    this.levels = buildLevels(this.config.maxVideoBitrateKbps!);
    this.minLevel = this.config.networkProfile === 'low' ? 1 : 0;
    this.quality = initialState(this.config.networkProfile === 'low' ? 2 : 0);
  }

  public async start(): Promise<void> {
    this.stopped = false;
    this.setConnectionState('connecting');
    this.updateStatus('Démarrage du média...');
    const stream = await this.acquireMediaStream();
    // Raccroché pendant la demande d'accès à la caméra : ne pas la laisser allumée.
    if (this.stopped) {
      stream.getTracks().forEach((t) => t.stop());
      return;
    }
    this.localStream = stream;
    this.config.onLocalStream?.(this.localStream);

    window.addEventListener('online', this.onOnline);
    this.networkType = this.networkInfo()?.type;
    this.networkInfo()?.addEventListener?.('change', this.onNetworkTypeChange);

    this.updateStatus('Connexion à la signalisation...');
    await this.openSignaling();
  }

  public hangup(): void {
    this.stopped = true;
    window.removeEventListener('online', this.onOnline);
    this.networkInfo()?.removeEventListener?.('change', this.onNetworkTypeChange);
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    this.reconnectTimer = null;
    this.reconnectId += 1;
    this.waitingPeer = null;
    this.clearPeerLeftTimer();
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.sendSignalingMessage('leave', {});
    }
    this.dropSocket();
    this.closePeerConnection();
    this.localStream?.getTracks().forEach((t) => t.stop());
    this.localStream = null;
    this.setConnectionState('disconnected');
    this.updateStatus('Déconnecté');
  }

  /** Change de profil en cours d'appel (ex. bouton « Économie de données »). */
  public setNetworkProfile(profile: NetworkProfile): void {
    this.config.networkProfile = profile;
    this.minLevel = profile === 'low' ? 1 : 0;
    const level = profile === 'low' ? Math.max(this.quality.level, 1) : profile === 'high' ? 0 : this.quality.level;
    this.setLevel(level);
  }

  /** Relance manuellement la recherche de route média (utile après un changement de réseau). */
  public restartIce(): void {
    this.enqueue(() => this.triggerIceRestart('manuel'));
  }

  // ---------------------------------------------------------------------------
  // Signalisation (WebSocket Phoenix) avec reconnexion automatique
  // ---------------------------------------------------------------------------

  private get topic(): string {
    return `room:${this.config.roomId}`;
  }

  private updateStatus(status: string) {
    this.config.onStatusChange?.(status);
  }

  private setConnectionState(state: ConnectionState) {
    if (this.connectionState === state) return;
    this.connectionState = state;
    this.config.onConnectionStateChange?.(state);
  }

  private reportError(error: unknown) {
    const err = error instanceof Error ? error : new Error(String(error));
    console.error('[FomaRTC]', err);
    this.config.onError?.(err);
  }

  private networkInfo(): (EventTarget & { type?: string }) | undefined {
    return (navigator as unknown as { connection?: EventTarget & { type?: string } }).connection;
  }

  /** Ouvre le WebSocket ; la promesse se résout à la première ouverture réussie. */
  private openSignaling(): Promise<void> {
    return new Promise((resolve, reject) => {
      const url = new URL(this.config.signalingUrl);
      // Le format tableau [join_ref, ref, topic, event, payload] exige le sérialiseur v2.
      url.searchParams.set('vsn', '2.0.0');
      url.searchParams.set('participant_id', this.config.participantId);
      if (this.config.token) url.searchParams.set('token', this.config.token);

      const ws = new WebSocket(url.toString());
      this.ws = ws;
      let opened = false;
      const connectTimer = setTimeout(() => ws.close(), CONNECT_TIMEOUT_MS);

      ws.onopen = () => {
        opened = true;
        clearTimeout(connectTimer);
        this.reconnectAttempts = 0;
        this.updateStatus('Connecté au serveur de signalisation');
        this.startHeartbeat();
        this.joined = false;
        this.sendPhoenixMessage(this.topic, 'phx_join', { participant_id: this.config.participantId }, '1');
        resolve();
      };

      ws.onerror = () => {
        if (this.ws !== ws) return;
        if (!opened && this.reconnectAttempts === 0 && this.connectionState === 'connecting') {
          reject(new Error('Connexion à la signalisation impossible (jeton refusé ?)'));
        }
      };

      ws.onclose = () => {
        clearTimeout(connectTimer);
        // Abandonné (raccroché, ou remplacé après un changement de réseau) : rien à signaler.
        if (this.ws !== ws) {
          resolve();
          return;
        }
        this.stopHeartbeat();
        this.joined = false;
        if (this.stopped) return;
        // Premier échec avant toute ouverture : on laisse start() remonter l'erreur.
        if (!opened && this.connectionState === 'connecting' && this.reconnectAttempts === 0) return;
        this.scheduleReconnect();
      };

      ws.onmessage = (event) => {
        if (this.ws !== ws) return;
        this.awaitingPong = false;
        let data: unknown;
        try {
          data = JSON.parse(event.data);
        } catch (e) {
          this.reportError(e);
          return;
        }
        this.enqueue(() => this.handleSignalingMessage(data));
      };
    });
  }

  /** Exécute `task` après les messages déjà reçus : jamais deux négociations en parallèle. */
  private enqueue(task: () => Promise<void>) {
    this.inbox = this.inbox
      .then(() => (this.stopped ? undefined : task()))
      .catch((e) => this.reportError(e));
  }

  private scheduleReconnect() {
    if (this.stopped || this.reconnectTimer) return;
    // Si le média passe toujours (P2P), l'appel continue : seule la signalisation se reconnecte.
    if (this.pc?.connectionState !== 'connected') this.setConnectionState('reconnecting');
    // Backoff exponentiel avec aléa, pour ne pas saturer le serveur après une coupure générale.
    const base = Math.min(RECONNECT_BASE_MS * 2 ** this.reconnectAttempts, RECONNECT_MAX_MS);
    const delay = base / 2 + Math.random() * (base / 2);
    this.reconnectAttempts += 1;
    this.updateStatus(`Signalisation perdue, nouvelle tentative dans ${Math.round(delay / 1000)} s...`);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      void this.reconnectNow();
    }, delay);
  }

  private async reconnectNow() {
    if (this.stopped) return;
    if (this.ws && (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING)) return;
    // Après un changement de réseau, l'essai précédent peut rester figé : le nouveau le remplace.
    const id = ++this.reconnectId;
    const outdated = () => this.stopped || id !== this.reconnectId;
    try {
      if (this.config.refreshSession) {
        const fresh = await withTimeout(() => this.config.refreshSession!());
        if (outdated()) return;
        if (fresh.token) this.config.token = fresh.token;
        if (fresh.iceServers?.length) {
          this.config.iceServers = fresh.iceServers;
          this.pc?.setConfiguration({ ...this.pc.getConfiguration(), iceServers: fresh.iceServers });
        }
      }
      await this.openSignaling();
    } catch {
      if (!outdated()) this.scheduleReconnect();
    }
  }

  /** Abandonne le WebSocket sans attendre sa fermeture (qui peut durer sur un lien mort). */
  private dropSocket() {
    const ws = this.ws;
    this.ws = null;
    this.joined = false;
    this.stopHeartbeat();
    ws?.close();
  }

  /** Retour du réseau ou passage Wi-Fi ↔ 4G : on n'attend pas le prochain essai. */
  private handleNetworkChange() {
    if (this.stopped) return;
    // Le WebSocket est lié à l'ancienne interface : même « ouvert », il est probablement mort
    // et une relance ICE envoyée dessus serait perdue. On le rouvre, puis on relance ICE.
    if (this.pc && this.remotePeerId) this.restartPending = true;
    this.dropSocket();
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    this.reconnectTimer = null;
    void this.reconnectNow();
  }

  private startHeartbeat() {
    this.stopHeartbeat();
    this.awaitingPong = false;
    // Phoenix ferme le WebSocket après 60 s sans message : on envoie un battement régulier.
    // Sans aucune réponse depuis le précédent, le lien est mort (fréquent en mobile) même si
    // le navigateur le croit encore ouvert.
    this.heartbeat = setInterval(() => {
      if (this.awaitingPong) {
        this.dropSocket();
        this.scheduleReconnect();
        return;
      }
      this.awaitingPong = true;
      this.sendPhoenixMessage('phoenix', 'heartbeat', {});
    }, HEARTBEAT_MS);
  }

  private stopHeartbeat() {
    if (this.heartbeat) clearInterval(this.heartbeat);
    this.heartbeat = null;
  }

  private signalingOpen(): boolean {
    return !!this.ws && this.ws.readyState === WebSocket.OPEN && this.joined;
  }

  private sendPhoenixMessage(topic: string, event: string, payload: Record<string, unknown>, joinRef: string | null = null) {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    this.ref += 1;
    const msg: PhoenixMessage = [joinRef, String(this.ref), topic, event, payload];
    this.ws.send(JSON.stringify(msg));
  }

  private sendSignalingMessage(event: string, payload: Record<string, unknown>) {
    this.sendPhoenixMessage(this.topic, event, payload, '1');
  }

  /** Vrai si le message ne nous est pas destiné (autre destinataire explicite, ou nous-mêmes). */
  private notForMe(payload: Record<string, unknown>): boolean {
    if (payload.sender_id === this.config.participantId) return true;
    return typeof payload.target_id === 'string' && payload.target_id !== this.config.participantId;
  }

  /** Appel 1-à-1 : un troisième participant attend la fin d'un appel qui fonctionne. */
  private keepWaiting(peer: string): boolean {
    if (!this.remotePeerId || peer === this.remotePeerId || this.pc?.connectionState !== 'connected') return false;
    this.waitingPeer ??= peer;
    this.sendSignalingMessage('signal', { type: 'busy', target_id: peer });
    return true;
  }

  private async handleSignalingMessage(data: unknown) {
    if (!Array.isArray(data) || data.length < 5) return;
    const [joinRef, , topic, event, payload] = data as PhoenixMessage;
    if (topic !== this.topic || !payload) return;
    // Un message relayé prouve que le pair est toujours dans le salon.
    if (this.remotePeerId && payload.sender_id === this.remotePeerId) this.clearPeerLeftTimer();

    switch (event) {
      case 'phx_reply':
        if (joinRef !== '1') break;
        if (this.joined) {
          const { reason } = (payload.response ?? {}) as { reason?: string };
          if (payload.status === 'error') this.reportError(new Error(`Refusé par le serveur : ${reason}`));
          break;
        }
        if (payload.status === 'ok') {
          this.joined = true;
          this.joinedAt = Date.now();
          this.peerReady = false;
          this.updateStatus(`Salon rejoint : ${this.config.roomId}`);
          this.setConnectionState(this.pc?.connectionState === 'connected' ? 'connected' : 'connecting');
          // Relance demandée pendant la coupure, ou média toujours coupé.
          if (this.restartPending || (this.pc && this.pc.connectionState !== 'connected')) {
            await this.triggerIceRestart('retour de la signalisation');
          }
        } else if (payload.status === 'error') {
          this.reportError(new Error(`Accès au salon refusé : ${JSON.stringify(payload.response)}`));
        }
        break;

      case 'phx_error':
      case 'phx_close':
        this.joined = false;
        this.updateStatus('Canal de signalisation fermé');
        break;

      case 'peer_joined': {
        const peer = payload.participant_id as string | undefined;
        if (!peer || peer === this.config.participantId) break;
        if (this.keepWaiting(peer)) break;
        // Celui qui est resté décide, celui qui revient attend : les offres ne se croisent pas.
        if (peer === this.remotePeerId && this.pc?.connectionState === 'connected') {
          // Simple reconnexion de signalisation du pair : l'appel continue.
          this.clearPeerLeftTimer();
          this.peerReady = true;
          this.sendSignalingMessage('signal', { type: 'resume', pc_id: this.pcId, target_id: peer });
          if (this.restartPending) await this.triggerIceRestart('changement de réseau');
          else this.resendPendingOffer(); // il a pu la manquer pendant sa coupure
          break;
        }
        // Le participant déjà présent initie l'appel vers le nouvel arrivant.
        this.updateStatus(`Pair détecté : ${peer}. Initialisation de l'appel...`);
        await this.callPeer(peer);
        break;
      }

      case 'offer': {
        if (this.notForMe(payload)) break;
        const peer = payload.sender_id as string;
        const theirPcId = (payload.pc_id as string | undefined) ?? null;
        if (this.keepWaiting(peer)) break;
        if (theirPcId && theirPcId === this.forgottenPcId) break;
        // Arrivés en même temps, chacun a appelé l'autre : un seul côté cède, sinon les deux
        // offres s'annulent. Une offre d'avant notre reconnexion (peerReady faux) cède toujours.
        if (
          peer === this.remotePeerId &&
          this.peerReady &&
          !this.remotePcId &&
          this.pc?.signalingState === 'have-local-offer' &&
          this.config.participantId > peer
        ) {
          break;
        }
        const sameCall = this.pc && peer === this.remotePeerId && theirPcId && theirPcId === this.remotePcId;

        if (!sameCall) {
          // Nouvel appel (ou nouvelle connexion du pair) : on repart de zéro.
          this.updateStatus(`Offre reçue de ${peer}. Négociation en cours...`);
          this.resetPeerConnection(peer);
          this.createPeerConnection();
          this.isOfferer = false;
        } else if (this.pc!.signalingState === 'have-local-offer') {
          // Collision d'offres : on cède et on accepte celle du pair.
          await this.pc!.setLocalDescription({ type: 'rollback' });
        }
        this.remotePcId = theirPcId;
        this.peerReady = true;

        const pc = this.pc!;
        await pc.setRemoteDescription({ type: 'offer', sdp: payload.sdp as string });
        await this.flushPendingCandidates();
        const answer = await pc.createAnswer();
        answer.sdp = this.tuneSdp(answer.sdp);
        await pc.setLocalDescription(answer);
        this.sendSignalingMessage('answer', { sdp: answer.sdp, target_id: peer, pc_id: this.pcId });
        await this.applyLevel();
        break;
      }

      case 'answer': {
        if (this.notForMe(payload) || !this.pc || payload.sender_id !== this.remotePeerId) break;
        if (this.pc.signalingState !== 'have-local-offer') break;
        // Doublon (réponse à une offre renvoyée) : une vraie réponse à notre relance ICE porte
        // de nouveaux identifiants. L'appliquer casserait la relance en cours.
        if (iceUfrag(payload.sdp as string) === iceUfrag(this.pc.currentRemoteDescription?.sdp)) break;
        this.remotePcId = (payload.pc_id as string | undefined) ?? this.remotePcId;
        this.updateStatus(`Réponse reçue de ${payload.sender_id}. Établissement du flux...`);
        await this.pc.setRemoteDescription({ type: 'answer', sdp: payload.sdp as string });
        await this.flushPendingCandidates();
        await this.applyLevel();
        if (this.restartPending) await this.triggerIceRestart('changement de réseau');
        break;
      }

      case 'ice_candidate': {
        if (this.notForMe(payload) || !payload.candidate) break;
        if (this.remotePeerId && payload.sender_id !== this.remotePeerId) break;
        const candidate = payload.candidate as RTCIceCandidateInit;
        // Les candidats peuvent arriver avant la description distante : on les met en attente.
        if (this.pc && this.pc.remoteDescription) {
          await this.addCandidate(candidate);
        } else {
          this.pendingCandidates.push(candidate);
        }
        break;
      }

      case 'signal': {
        if (this.notForMe(payload)) break;
        const peer = payload.sender_id as string;
        if (payload.type === 'busy') {
          if (peer === this.remotePeerId) {
            // Avec une réponse déjà reçue, un appel avait eu lieu : l'application doit le savoir.
            if (this.remotePcId) this.endCallWith(peer);
            else this.closePeerConnection();
          }
          if (!this.remotePeerId) this.updateStatus(`${peer} est déjà en appel : connexion dès que la place se libère`);
          break;
        }
        if (!this.remotePeerId && (payload.type === 'resume' || payload.type === 'ice_restart_request')) {
          // Page fermée puis rouverte : le pair poursuit un appel que nous avons oublié.
          this.forgottenPcId = (payload.pc_id as string | undefined) ?? null;
          await this.callPeer(peer);
          break;
        }
        if (peer !== this.remotePeerId) break;
        this.peerReady = true;
        if (payload.type === 'resume') {
          // Sans remotePcId, notre propre appel est déjà en route.
          if (this.remotePcId && (this.restartPending || this.pc?.connectionState !== 'connected')) {
            await this.triggerIceRestart('retour de la signalisation');
          }
        } else if (payload.type === 'ice_restart_request') {
          if (this.isOfferer) await this.triggerIceRestart(PEER_REQUEST);
          // Aucun des deux ne se croit auteur de l'offre : un seul recommence l'appel.
          else if (this.pc?.connectionState !== 'connected' && this.config.participantId > peer) await this.callPeer(peer);
        } else if (payload.type === 'video_paused') {
          this.config.onRemoteVideoPaused?.(true);
        } else if (payload.type === 'video_resumed') {
          this.config.onRemoteVideoPaused?.(false);
        }
        break;
      }

      case 'peer_left': {
        const peer = payload.participant_id as string;
        if (peer === this.waitingPeer) this.waitingPeer = null;
        if (peer !== this.remotePeerId) break;
        const media = this.pc?.connectionState;
        if (payload.reason === 'hangup' || !media || media === 'disconnected' || media === 'failed') {
          this.endCallWith(peer);
        } else {
          // Le pair a perdu sa signalisation sans raccrocher : le média peut encore passer. Si
          // l'appel est en train de s'établir, c'est la fin, annoncée en retard, de sa connexion
          // précédente : couper ici laisserait les deux côtés bloqués.
          this.updateStatus(`${peer} a perdu la connexion au serveur, appel maintenu...`);
          this.clearPeerLeftTimer();
          this.peerLeftTimer = setTimeout(() => {
            this.peerLeftTimer = null;
            if (this.pc?.connectionState !== 'connected') this.endCallWith(peer);
          }, PEER_LEFT_GRACE_MS);
        }
        break;
      }
    }
  }

  private endCallWith(peer: string) {
    this.clearPeerLeftTimer();
    this.updateStatus(`Pair déconnecté : ${peer}`);
    this.closePeerConnection();
    this.setConnectionState(this.signalingOpen() ? 'connecting' : this.connectionState);
    this.config.onPeerLeft?.(peer);
    const next = this.waitingPeer;
    this.waitingPeer = null;
    if (next) this.enqueue(async () => (this.remotePeerId ? undefined : this.callPeer(next)));
  }

  private clearPeerLeftTimer() {
    if (this.peerLeftTimer) clearTimeout(this.peerLeftTimer);
    this.peerLeftTimer = null;
  }

  // ---------------------------------------------------------------------------
  // Connexion média, relance ICE
  // ---------------------------------------------------------------------------

  /** Démarre un nouvel appel vers `peer`, en abandonnant toute connexion précédente. */
  private async callPeer(peer: string) {
    this.resetPeerConnection(peer);
    this.isOfferer = true;
    this.peerReady = true;
    await this.sendOffer(false);
  }

  private async sendOffer(iceRestart: boolean) {
    const pc = this.pc ?? this.createPeerConnection();
    const offer = await pc.createOffer(iceRestart ? { iceRestart: true } : undefined);
    offer.sdp = this.tuneSdp(offer.sdp);
    await pc.setLocalDescription(offer);
    this.sendSignalingMessage('offer', { sdp: offer.sdp, target_id: this.remotePeerId, pc_id: this.pcId });
  }

  /**
   * Relance la recherche de route média sans couper l'appel (nouvelle adresse IP,
   * passage par TURN...). Seul l'auteur de l'offre initiale relance ; l'autre le lui demande.
   */
  private async triggerIceRestart(reason: string) {
    if (this.stopped || !this.pc || !this.remotePeerId || this.pc.signalingState === 'closed') return;
    if (!this.signalingOpen()) {
      this.restartPending = true;
      return;
    }
    if (!this.peerReady && Date.now() - this.joinedAt < PEER_DECISION_MS) {
      // Le pair va dire s'il poursuit l'appel ; s'il reste muet, on relance quand même.
      this.restartPending = true;
      this.scheduleIceRestart(PEER_DECISION_MS);
      return;
    }
    // Un média qui passe encore reste « connecté » pendant la recherche d'une meilleure route :
    // seules les relances faites média coupé comptent comme des échecs.
    if (this.pc.connectionState !== 'connected') {
      if (this.iceRestarts >= ICE_RESTART_MAX) {
        this.reportError(new Error('Connexion média impossible à rétablir : vérifiez le réseau et le relais TURN'));
        return;
      }
      this.iceRestarts += 1;
      this.setConnectionState('reconnecting');
    }
    this.updateStatus(`Rétablissement de la connexion média (${reason})...`);
    if (this.isOfferer) {
      if (this.pc.signalingState !== 'stable') {
        // Offre restée sans réponse (perdue si le pair était coupé) : on la renvoie, et on
        // relance avec les adresses à jour dès que la réponse arrive.
        if (reason !== PEER_REQUEST) this.restartPending = true;
        this.resendPendingOffer();
        return;
      }
      this.restartPending = false;
      this.pc.restartIce();
      await this.sendOffer(true);
    } else {
      this.restartPending = false;
      this.sendSignalingMessage('signal', { type: 'ice_restart_request', target_id: this.remotePeerId });
    }
  }

  private resendPendingOffer() {
    const pc = this.pc;
    if (!this.isOfferer || pc?.signalingState !== 'have-local-offer' || !pc.localDescription) return;
    this.sendSignalingMessage('offer', {
      sdp: pc.localDescription.sdp,
      target_id: this.remotePeerId,
      pc_id: this.pcId,
    });
  }

  private scheduleIceRestart(delay: number) {
    if (this.iceTimer) clearTimeout(this.iceTimer);
    this.iceTimer = setTimeout(() => {
      this.iceTimer = null;
      const state = this.pc?.iceConnectionState;
      if (state === 'disconnected' || state === 'failed') this.enqueue(() => this.triggerIceRestart('coupure réseau'));
    }, delay);
  }

  private tuneSdp(sdp: string | undefined): string | undefined {
    if (!sdp) return sdp;
    // FEC Opus toujours ; DTX (silences quasi gratuits) sauf en profil « high ».
    return tuneOpusSdp(sdp, this.config.networkProfile !== 'high');
  }

  private async addCandidate(candidate: RTCIceCandidateInit) {
    try {
      await this.pc!.addIceCandidate(candidate);
    } catch (e) {
      console.warn('[FomaRTC] Candidat ICE rejeté :', e);
    }
  }

  private async flushPendingCandidates() {
    const queued = this.pendingCandidates;
    this.pendingCandidates = [];
    for (const c of queued) await this.addCandidate(c);
  }

  /** Ferme la connexion existante avant une nouvelle négociation (reconnexion d'un pair). */
  private resetPeerConnection(peer: string) {
    if (this.remotePeerId !== peer) this.pendingCandidates = [];
    this.stopStats();
    this.clearPeerLeftTimer();
    if (this.iceTimer) clearTimeout(this.iceTimer);
    this.pc?.close();
    this.pc = null;
    this.remotePeerId = peer;
    this.remotePcId = null;
    if (this.waitingPeer === peer) this.waitingPeer = null;
    this.iceRestarts = 0;
    this.restartPending = false;
  }

  private closePeerConnection() {
    this.stopStats();
    if (this.iceTimer) clearTimeout(this.iceTimer);
    this.iceTimer = null;
    this.pc?.close();
    this.pc = null;
    this.pcId = null;
    this.remotePeerId = null;
    this.remotePcId = null;
    this.pendingCandidates = [];
    this.iceRestarts = 0;
    this.restartPending = false;
  }

  private createPeerConnection(): RTCPeerConnection {
    const pc = new RTCPeerConnection({ iceServers: this.config.iceServers });
    this.pc = pc;
    this.pcId = randomId();

    this.localStream?.getTracks().forEach((track) => {
      if (track.kind === 'video') track.contentHint = 'motion';
      pc.addTrack(track, this.localStream!);
    });

    pc.onicecandidate = (event) => {
      if (event.candidate) {
        this.sendSignalingMessage('ice_candidate', {
          candidate: event.candidate.toJSON(),
          target_id: this.remotePeerId,
        });
      }
    };

    pc.ontrack = (event) => {
      const stream = event.streams?.[0] ?? new MediaStream([event.track]);
      this.config.onRemoteStream?.(stream);
      this.updateStatus('Flux vidéo distant actif');
    };

    pc.oniceconnectionstatechange = () => {
      if (this.pc !== pc) return;
      const state = pc.iceConnectionState;
      if (state === 'connected' || state === 'completed') {
        if (this.iceTimer) clearTimeout(this.iceTimer);
        this.iceTimer = null;
        this.iceRestarts = 0;
      } else if (state === 'disconnected') {
        // Souvent passager en mobile (tunnel, ascenseur) : on laisse une chance avant de relancer.
        this.scheduleIceRestart(ICE_DISCONNECT_GRACE_MS);
      } else if (state === 'failed') {
        this.scheduleIceRestart(0);
      }
    };

    pc.onconnectionstatechange = () => {
      if (this.pc !== pc) return;
      this.updateStatus(`État WebRTC : ${pc.connectionState}`);
      if (pc.connectionState === 'connected') {
        this.setConnectionState('connected');
        this.startStats();
      } else if (pc.connectionState === 'disconnected' || pc.connectionState === 'failed') {
        this.setConnectionState('reconnecting');
        // Pair disparu du serveur ET du média, et quelqu'un attend : inutile de patienter.
        if (this.waitingPeer && this.peerLeftTimer) this.endCallWith(this.remotePeerId!);
      }
    };

    return pc;
  }

  // ---------------------------------------------------------------------------
  // Qualité adaptative
  // ---------------------------------------------------------------------------

  private videoSender(): RTCRtpSender | undefined {
    return this.pc?.getSenders().find((s) => s.track?.kind === 'video');
  }

  private setLevel(level: number) {
    const previous = this.quality.level;
    this.quality = { ...this.quality, level, badCount: 0, goodCount: 0 };
    if (level !== previous) void this.applyLevel(previous);
  }

  /** Applique le niveau courant à l'émetteur vidéo (débit, résolution, coupure). */
  private async applyLevel(previous?: number) {
    const sender = this.videoSender();
    if (!sender) return;
    const level = this.levels[this.quality.level];
    const params = sender.getParameters();
    if (!params.encodings || params.encodings.length === 0) return; // pas encore négocié
    for (const enc of params.encodings) {
      enc.active = level.videoActive;
      if (level.videoActive) {
        enc.maxBitrate = level.maxKbps * 1000;
        enc.scaleResolutionDownBy = level.scaleDown;
      }
    }
    // Sur réseau faible, on préfère garder la fluidité et sacrifier la netteté.
    (params as RTCRtpSendParameters & { degradationPreference?: string }).degradationPreference = 'maintain-framerate';
    try {
      await sender.setParameters(params);
    } catch (e) {
      console.warn('[FomaRTC] Réglage vidéo refusé :', e);
      return;
    }
    if (previous === undefined) return;
    const wasActive = this.levels[previous].videoActive;
    if (wasActive && !level.videoActive) {
      this.updateStatus('Réseau très faible : passage en audio seul');
      this.sendSignalingMessage('signal', { type: 'video_paused', target_id: this.remotePeerId });
    } else if (!wasActive && level.videoActive) {
      this.updateStatus('Réseau amélioré : reprise de la vidéo');
      this.sendSignalingMessage('signal', { type: 'video_resumed', target_id: this.remotePeerId });
    }
  }

  private startStats() {
    if (this.statsTimer) return;
    this.lastBytesSent = 0;
    this.lastStatsAt = 0;
    this.lastRecv = { lost: 0, received: 0 };
    this.statsTimer = setInterval(() => {
      this.sampleStats().catch((e) => console.warn('[FomaRTC] Statistiques indisponibles :', e));
    }, STATS_INTERVAL_MS);
  }

  private stopStats() {
    if (this.statsTimer) clearInterval(this.statsTimer);
    this.statsTimer = null;
  }

  private async sampleStats() {
    const pc = this.pc;
    if (!pc || pc.connectionState !== 'connected') return;
    const report = await pc.getStats();

    let pair: (RTCIceCandidatePairStats & { availableOutgoingBitrate?: number }) | undefined;
    let localCandidateType: string | undefined;
    let remoteLoss: number | undefined;
    let remoteRtt: number | undefined;
    let bytesSent = 0;
    let recvLost = 0;
    let recvReceived = 0;

    report.forEach((s) => {
      if (s.type === 'transport' && s.selectedCandidatePairId) {
        pair = report.get(s.selectedCandidatePairId);
      }
    });
    report.forEach((s) => {
      if (!pair && s.type === 'candidate-pair' && s.nominated && s.state === 'succeeded') pair = s;
      if (s.type === 'outbound-rtp' && s.kind === 'video') bytesSent += s.bytesSent ?? 0;
      if (s.type === 'remote-inbound-rtp') {
        // La vidéo est la plus représentative ; l'audio sert si la vidéo est coupée.
        if (s.kind === 'video' || remoteLoss === undefined) {
          remoteLoss = s.fractionLost;
          remoteRtt = s.roundTripTime;
        }
      }
      if (s.type === 'inbound-rtp') {
        recvLost += s.packetsLost ?? 0;
        recvReceived += s.packetsReceived ?? 0;
      }
    });
    if (pair?.localCandidateId) localCandidateType = report.get(pair.localCandidateId)?.candidateType;

    const now = Date.now();
    const elapsed = this.lastStatsAt ? (now - this.lastStatsAt) / 1000 : 0;
    const sendKbps = elapsed > 0 ? Math.max(0, ((bytesSent - this.lastBytesSent) * 8) / 1000 / elapsed) : 0;
    this.lastBytesSent = bytesSent;
    this.lastStatsAt = now;

    const dLost = recvLost - this.lastRecv.lost;
    const dRecv = recvReceived - this.lastRecv.received;
    this.lastRecv = { lost: recvLost, received: recvReceived };
    const recvLossPct = dLost + dRecv > 0 ? (100 * Math.max(0, dLost)) / (dLost + dRecv) : 0;

    const rttSeconds = remoteRtt ?? pair?.currentRoundTripTime;
    const availableOutgoingBps = pair?.availableOutgoingBitrate;

    if (this.config.networkProfile !== 'high') {
      const before = this.quality.level;
      const next = nextQuality(
        this.quality,
        { availableOutgoingBps, sendBps: elapsed > 0 ? sendKbps * 1000 : undefined, lossFraction: remoteLoss, rttSeconds, now },
        this.levels,
        this.minLevel,
      );
      this.quality = next;
      if (next.level !== before) await this.applyLevel(before);
    }

    this.config.onNetworkQuality?.({
      level: this.levels[this.quality.level].name,
      sendKbps: Math.round(sendKbps),
      availableKbps: availableOutgoingBps !== undefined ? Math.round(availableOutgoingBps / 1000) : undefined,
      rttMs: rttSeconds !== undefined ? Math.round(rttSeconds * 1000) : undefined,
      lossPct: remoteLoss !== undefined ? Math.round(remoteLoss * 1000) / 10 : undefined,
      recvLossPct: Math.round(recvLossPct * 10) / 10,
      relayed: localCandidateType === 'relay',
    });
  }

  // ---------------------------------------------------------------------------
  // Capture
  // ---------------------------------------------------------------------------

  private videoConstraints(): MediaTrackConstraints {
    return this.config.networkProfile === 'low'
      ? { width: { ideal: 320 }, height: { ideal: 240 }, frameRate: { ideal: 15, max: 15 } }
      : { width: { ideal: 640 }, height: { ideal: 360 }, frameRate: { ideal: 24, max: 30 } };
  }

  private async acquireMediaStream(): Promise<MediaStream> {
    try {
      return await navigator.mediaDevices.getUserMedia({
        video: this.config.media !== 'audio_only' && this.videoConstraints(),
        audio: this.config.media !== 'video_only' && { echoCancellation: true, noiseSuppression: true, autoGainControl: true },
      });
    } catch (e) {
      if (!this.config.allowFakeMedia || this.config.media === 'audio_only') throw e;
      this.updateStatus('Caméra indisponible : vidéo de test utilisée');
      return this.createMockMediaStream();
    }
  }

  private createMockMediaStream(): MediaStream {
    const canvas = document.createElement('canvas');
    canvas.width = 640;
    canvas.height = 360;
    const ctx = canvas.getContext('2d')!;

    let frame = 0;
    const draw = () => {
      if (this.stopped) return;
      frame += 1;
      ctx.fillStyle = `hsl(${frame % 360}, 60%, 25%)`;
      ctx.fillRect(0, 0, 640, 360);
      ctx.fillStyle = '#ffffff';
      ctx.font = '24px sans-serif';
      ctx.textAlign = 'center';
      ctx.fillText(`VIDÉO DE TEST — ${this.config.participantId}`, 320, 170);
      ctx.font = '16px monospace';
      ctx.fillText(`image #${frame}`, 320, 200);
      requestAnimationFrame(draw);
    };
    draw();
    return canvas.captureStream(24);
  }
}
