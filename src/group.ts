import type { NetworkProfile } from './client.js';
import { tuneOpusSdp } from './quality.js';
import type { ConnectionState, MediaProfile } from './session.js';
import { Signaling } from './signaling.js';

export type TrackSource = 'microphone' | 'camera' | 'screen' | 'screen_audio';
export type TrackQuality = 'paused' | 'low' | 'medium' | 'high';

export interface RemoteTrack {
  id: string;
  participantId: string;
  kind: 'audio' | 'video';
  source: TrackSource;
  muted: boolean;
  track: MediaStreamTrack;
}

/** `reason` est stable : voir la liste dans le README. */
export interface GroupError extends Error {
  reason: string;
}

export interface GroupConfig {
  /** URL WebSocket Phoenix, ex. wss://rtc.example.com/socket/websocket */
  signalingUrl: string;
  roomId: string;
  participantId: string;
  /** `signaling_token` renvoyé par l'API. Il désigne aussi le serveur média : obligatoire ici. */
  token: string;
  iceServers?: RTCIceServer[];
  /** Appelé avant chaque reconnexion pour obtenir un jeton et des identifiants TURN frais. */
  refreshSession?: () => Promise<{ token?: string; iceServers?: RTCIceServer[] }>;
  /** Médias à capturer : `media` de la réponse de l'API. */
  media?: MediaProfile;
  /** `false` : assister à l'appel sans micro ni caméra. Défaut : true. */
  publish?: boolean;
  /** `low` : une seule vidéo 320×240 à 15 i/s. Défaut : `auto`. */
  networkProfile?: NetworkProfile;
  /** Débit maximal de la caméra (kbit/s). Défaut : 600. */
  maxVideoBitrateKbps?: number;
  onLocalStream?: (stream: MediaStream) => void;
  onConnectionStateChange?: (state: ConnectionState) => void;
  onParticipantJoined?: (participantId: string) => void;
  onParticipantLeft?: (participantId: string) => void;
  onTrackAdded?: (track: RemoteTrack) => void;
  onTrackRemoved?: (track: RemoteTrack) => void;
  onTrackMuted?: (track: RemoteTrack) => void;
  /** Le serveur a changé la qualité reçue, selon le réseau. `paused` : vidéo coupée, son gardé. */
  onTrackQuality?: (track: RemoteTrack, quality: TrackQuality) => void;
  onActiveSpeakers?: (participantIds: string[]) => void;
  onMessage?: (message: { from: string; topic: string; data: unknown }) => void;
  onScreenShareStopped?: () => void;
  onError?: (error: GroupError) => void;
}

interface TrackInfo {
  track_id: string;
  participant_id: string;
  kind: 'audio' | 'video';
  source: TrackSource;
  mid: string | null;
  muted: boolean;
}

/** Une connexion au SFU ; remplacée en entier après une coupure. */
interface Session {
  publisher: RTCPeerConnection;
  subscriber: RTCPeerConnection;
  channel: RTCDataChannel;
  sent: Map<TrackSource, RTCRtpTransceiver>;
  /** Offre envoyée, réponse attendue. */
  offering: boolean;
  /** Une piste a été ajoutée pendant l'attente de la réponse. */
  dirty: boolean;
  timers: Set<ReturnType<typeof setTimeout>>;
}

const ANSWER_TIMEOUT_MS = 15_000;
const CONNECT_TIMEOUT_MS = 20_000;
const DISCONNECT_GRACE_MS = 5_000;
const PRESENCE_MS = 5_000;
const MAX_MESSAGE_BYTES = 16 * 1024;
/** Session perdue côté serveur : une nouvelle connexion la rétablit. */
const RETRY = new Set(['sfu_unavailable', 'timeout', 'internal_error', 'not_joined']);
/** Réessayer ne changerait rien : l'application décide. */
const FATAL = new Set(['room_full', 'sfu_full', 'wrong_mode']);

/**
 * Appel de groupe par le SFU : micro, caméra, partage d'écran et messages.
 *
 * Toute coupure (réseau, serveur média, signalisation) suit le même chemin : nouveau jeton,
 * nouvelle connexion, puis republication des pistes locales.
 */
export class FomaRtcGroupClient {
  private readonly signaling: Signaling;
  private session: Session | null = null;
  private readonly local = new Map<TrackSource, MediaStreamTrack>();
  private readonly muted = new Set<TrackSource>();
  private readonly remote = new Map<string, RemoteTrack>();
  private readonly participants = new Set<string>();
  private state: ConnectionState = 'disconnected';
  private stopped = true;
  private networkType: string | undefined;
  private presence: ReturnType<typeof setTimeout> | undefined;
  /** Les messages sont traités un par un, dans l'ordre d'arrivée. */
  private inbox: Promise<void> = Promise.resolve();

  constructor(private readonly config: GroupConfig) {
    this.signaling = new Signaling({
      url: config.signalingUrl,
      roomId: config.roomId,
      participantId: config.participantId,
      token: config.token,
      refresh:
        config.refreshSession &&
        (async () => {
          const fresh = await config.refreshSession!();
          if (fresh.iceServers?.length) config.iceServers = fresh.iceServers;
          return fresh.token;
        }),
      onJoined: () => {
        this.checkPresence();
        this.signaling.send('sfu_join', {});
      },
      onLost: () => {
        this.closeSession();
        this.setState('reconnecting');
      },
      onClosed: (reason) => this.fail(reason),
      onEvent: (event, payload) => this.enqueue(() => this.handle(event, payload)),
    });
  }

  /** Demande micro et caméra, puis rejoint le salon. Un client s'utilise pour un seul appel. */
  public async start(): Promise<void> {
    this.stopped = false;
    this.setState('connecting');
    try {
      if (this.config.publish !== false) await this.capture();
      if (this.stopped) return this.stopLocal();
      window.addEventListener('online', this.onOnline);
      this.networkType = this.network()?.type;
      this.network()?.addEventListener?.('change', this.onNetworkChange);
      await this.signaling.connect();
    } catch (e) {
      this.end();
      throw e;
    }
  }

  public hangup(): void {
    this.end();
  }

  /** Coupe ou rétablit une piste locale ; les autres sont prévenus. */
  public setMuted(source: TrackSource, muted: boolean): void {
    if (muted) this.muted.add(source);
    else this.muted.delete(source);
    const track = this.local.get(source);
    if (!track) return;
    track.enabled = !muted;
    this.sendTrackState(source, muted ? 'muted' : 'active');
  }

  /** À appeler depuis un clic. Échoue si l'utilisateur refuse. */
  public async startScreenShare(): Promise<MediaStream> {
    const stream = await navigator.mediaDevices.getDisplayMedia({
      video: { frameRate: { ideal: 15, max: 30 } },
      audio: this.config.media !== 'video_only',
    });
    if (this.stopped) {
      stream.getTracks().forEach((t) => t.stop());
      throw new Error('Appel terminé');
    }
    this.stopSharing();
    const [video] = stream.getVideoTracks();
    const [audio] = stream.getAudioTracks();
    // Texte lisible d'abord : sur un réseau faible, on perd des images plutôt que de la netteté.
    video.contentHint = 'detail';
    video.onended = () => this.stopScreenShare();
    this.muted.delete('screen');
    this.muted.delete('screen_audio');
    this.local.set('screen', video);
    if (audio) this.local.set('screen_audio', audio);
    await this.publishLocal();
    return stream;
  }

  public stopScreenShare(): void {
    if (this.stopSharing()) this.config.onScreenShareStopped?.();
  }

  /** Qualité maximale souhaitée, ex. `low` pour une vignette, `off` pour une vidéo masquée. */
  public setTrackQuality(trackId: string, quality: 'off' | 'low' | 'medium' | 'high'): void {
    this.signaling.send('sfu_subscribe', { track_id: trackId, quality });
  }

  /**
   * Envoie un message à tous, ou à `to`. Renvoie false si la connexion n'est pas prête.
   * Limites du serveur : 16 Kio par message, 50 messages par seconde.
   */
  public sendMessage(topic: string, data: unknown, to?: string): boolean {
    const text = JSON.stringify({ topic, data, to });
    if (new TextEncoder().encode(text).length > MAX_MESSAGE_BYTES) throw new Error('Message trop long (16 Kio au plus)');
    if (this.session?.channel.readyState !== 'open') return false;
    this.session.channel.send(text);
    return true;
  }

  // ---------------------------------------------------------------------------
  // Messages du serveur
  // ---------------------------------------------------------------------------

  private enqueue(task: () => Promise<void> | void): void {
    this.inbox = this.inbox
      .then(() => (this.stopped ? undefined : task()))
      .catch((e) => {
        this.report('client_error', e instanceof Error ? e.message : String(e));
        // Une négociation échouée laisse la session dans un état inconnu.
        this.signaling.reconnect();
      });
  }

  private async handle(event: string, payload: Record<string, unknown>): Promise<void> {
    switch (event) {
      case 'peer_joined':
        // Celui qui arrive ne connaît pas encore les présents.
        this.signaling.send('peer_announce', {});
        this.seen(payload.participant_id as string);
        return;
      case 'peer_announce':
        this.seen(payload.participant_id as string);
        return;
      case 'peer_left':
        this.left(payload.participant_id as string);
        return;
      case 'sfu_joined':
        this.openSession();
        return this.publishLocal();
      case 'sfu_error':
        return this.serverError(payload as { reason: string; detail?: string });
    }

    const session = this.session;
    if (!session) return;
    switch (event) {
      case 'sfu_answer':
        if (!session.offering) return;
        await session.publisher.setRemoteDescription({ type: 'answer', sdp: payload.sdp as string });
        session.offering = false;
        if (session.dirty) await this.negotiate(session);
        return;
      case 'sfu_offer': {
        const pc = session.subscriber;
        await pc.setRemoteDescription({ type: 'offer', sdp: payload.sdp as string });
        await pc.setLocalDescription(await pc.createAnswer());
        if (this.session !== session) return;
        this.signaling.send('sfu_answer', { sdp: pc.localDescription!.sdp });
        return this.updateTracks(session, payload.tracks as TrackInfo[]);
      }
      case 'sfu_tracks':
        return this.updateTracks(session, payload.tracks as TrackInfo[]);
      case 'sfu_speakers':
        return this.config.onActiveSpeakers?.(payload.speakers as string[]);
      case 'sfu_quality': {
        const track = this.remote.get(payload.track_id as string);
        if (track) this.config.onTrackQuality?.(track, payload.quality as TrackQuality);
      }
    }
  }

  private serverError({ reason, detail }: { reason: string; detail?: string }): void {
    if (FATAL.has(reason)) return this.fail(reason);
    this.report(reason, detail);
    if (RETRY.has(reason)) this.signaling.reconnect();
  }

  private seen(id: string): void {
    this.unconfirmed.delete(id);
    if (!id || id === this.config.participantId || this.participants.has(id)) return;
    this.participants.add(id);
    this.config.onParticipantJoined?.(id);
  }

  private left(id: string): void {
    if (this.participants.delete(id)) this.config.onParticipantLeft?.(id);
  }

  private unconfirmed = new Set<string>();

  /** Après une coupure : ceux qui ne se manifestent plus sont partis entre-temps. */
  private checkPresence(): void {
    clearTimeout(this.presence);
    this.unconfirmed = new Set(this.participants);
    this.presence = setTimeout(() => this.unconfirmed.forEach((id) => this.left(id)), PRESENCE_MS);
  }

  // ---------------------------------------------------------------------------
  // Connexions média
  // ---------------------------------------------------------------------------

  private openSession(): void {
    this.closeSession();
    const connect = (target: 'publisher' | 'subscriber') => {
      const pc = new RTCPeerConnection({ iceServers: this.config.iceServers });
      pc.onicecandidate = ({ candidate }) => {
        if (candidate && this.session === session) {
          this.signaling.send('sfu_candidate', { target, candidate: candidate.toJSON() });
        }
      };
      pc.onconnectionstatechange = () => this.connectionChanged(session, pc);
      return pc;
    };
    const publisher = connect('publisher');
    const session: Session = {
      publisher,
      subscriber: connect('subscriber'),
      // Présent même sans micro ni caméra : la connexion d'envoi existe donc toujours.
      channel: publisher.createDataChannel('fomartc'),
      sent: new Map(),
      offering: false,
      dirty: false,
      timers: new Set(),
    };
    session.channel.onmessage = ({ data }) => {
      if (this.session === session) this.config.onMessage?.(JSON.parse(data));
    };
    this.session = session;
    this.expect(session, CONNECT_TIMEOUT_MS, () => publisher.connectionState === 'connected');
  }

  private connectionChanged(session: Session, pc: RTCPeerConnection): void {
    if (this.session !== session) return;
    if (pc.connectionState === 'failed') this.signaling.reconnect();
    else if (pc.connectionState === 'disconnected') {
      // Souvent passager en mobile : on laisse une chance avant de tout reprendre.
      this.expect(session, DISCONNECT_GRACE_MS, () => pc.connectionState === 'connected');
    } else if (pc === session.publisher && pc.connectionState === 'connected') {
      this.signaling.healthy();
      this.setState('connected');
    }
  }

  /** Reprend la connexion si `done` n'est pas vrai à temps. */
  private expect(session: Session, delay: number, done: () => boolean): void {
    const timer = setTimeout(() => {
      session.timers.delete(timer);
      if (this.session === session && !done()) this.signaling.reconnect();
    }, delay);
    session.timers.add(timer);
  }

  private closeSession(): void {
    const session = this.session;
    if (!session) return;
    this.session = null;
    session.timers.forEach(clearTimeout);
    session.publisher.close();
    session.subscriber.close();
    for (const track of [...this.remote.values()]) this.removeTrack(track);
    this.config.onActiveSpeakers?.([]);
  }

  /** Publie les pistes locales qui ne le sont pas encore. */
  private async publishLocal(): Promise<void> {
    const session = this.session;
    if (!session) return;
    for (const [source, track] of this.local) {
      const existing = session.sent.get(source);
      if (existing) {
        // Ligne déjà négociée (second partage d'écran) : seule la piste change.
        if (existing.sender.track === track) continue;
        await existing.sender.replaceTrack(track);
        if (existing.mid) this.sendTrackState(source, 'active');
      } else {
        const sendEncodings = this.encodings(source);
        session.sent.set(source, session.publisher.addTransceiver(track, { direction: 'sendonly', sendEncodings }));
        session.dirty = true;
      }
    }
    if (session.dirty || !session.publisher.localDescription) {
      session.dirty = true;
      if (!session.offering) await this.negotiate(session);
    }
  }

  private encodings(source: TrackSource): RTCRtpEncodingParameters[] {
    const max = (this.config.maxVideoBitrateKbps ?? 600) * 1000;
    if (source === 'screen') return [{ maxBitrate: 1_500_000 }];
    if (source !== 'camera') return [{}];
    if (this.config.networkProfile === 'low') return [{ maxBitrate: Math.min(max, 200_000) }];
    // Deux tailles envoyées : le serveur choisit la bonne pour chaque destinataire.
    return [
      { rid: 'q', scaleResolutionDownBy: 2, maxBitrate: Math.min(max / 3, 200_000) },
      { rid: 'f', maxBitrate: max },
    ];
  }

  private async negotiate(session: Session): Promise<void> {
    session.offering = true;
    session.dirty = false;
    const pc = session.publisher;
    const offer = await pc.createOffer();
    const sdp = tuneOpusSdp(offer.sdp!, this.config.networkProfile !== 'high');
    await pc.setLocalDescription({ type: 'offer', sdp });
    if (this.session !== session) return;
    const tracks = [...session.sent].map(([source, t]) => ({ mid: t.mid, source }));
    // Avant l'offre : une piste coupée ne doit pas être entendue, même un instant.
    for (const source of session.sent.keys()) {
      if (this.muted.has(source)) this.sendTrackState(source, 'muted');
    }
    this.signaling.send('sfu_offer', { sdp: pc.localDescription!.sdp, tracks });
    const description = pc.localDescription!.sdp;
    this.expect(session, ANSWER_TIMEOUT_MS, () => !session.offering || pc.localDescription?.sdp !== description);
  }

  private sendTrackState(source: TrackSource, state: 'active' | 'muted' | 'ended'): void {
    const mid = this.session?.sent.get(source)?.mid;
    if (mid) this.signaling.send('sfu_track_state', { mid, state });
  }

  /** `infos` est la liste complète des pistes reçues. */
  private updateTracks(session: Session, infos: TrackInfo[]): void {
    const lines = new Map(session.subscriber.getTransceivers().map((t) => [t.mid, t.receiver.track]));
    const wanted = new Map(infos.map((i) => [i.track_id, i]));
    for (const track of [...this.remote.values()]) {
      const info = wanted.get(track.id);
      if (!info || lines.get(info.mid) !== track.track) this.removeTrack(track);
    }
    for (const info of infos) {
      const known = this.remote.get(info.track_id);
      if (known) {
        if (known.muted !== info.muted) {
          known.muted = info.muted;
          this.config.onTrackMuted?.(known);
        }
        continue;
      }
      // Ligne pas encore négociée : l'offre suivante l'apportera, avec la même liste.
      const track = info.mid === null ? undefined : lines.get(info.mid);
      if (!track) continue;
      this.seen(info.participant_id);
      const added: RemoteTrack = {
        id: info.track_id,
        participantId: info.participant_id,
        kind: info.kind,
        source: info.source,
        muted: info.muted,
        track,
      };
      this.remote.set(added.id, added);
      this.config.onTrackAdded?.(added);
    }
  }

  private removeTrack(track: RemoteTrack): void {
    this.remote.delete(track.id);
    this.config.onTrackRemoved?.(track);
  }

  // ---------------------------------------------------------------------------
  // Capture, réseau, fin d'appel
  // ---------------------------------------------------------------------------

  private async capture(): Promise<void> {
    const low = this.config.networkProfile === 'low';
    const stream = await navigator.mediaDevices.getUserMedia({
      audio: this.config.media !== 'video_only' && {
        echoCancellation: true,
        noiseSuppression: true,
        autoGainControl: true,
      },
      video:
        this.config.media !== 'audio_only' && {
          width: { ideal: low ? 320 : 640 },
          height: { ideal: low ? 240 : 360 },
          frameRate: { ideal: low ? 15 : 24, max: 30 },
        },
    });
    for (const track of stream.getTracks()) {
      const source = track.kind === 'audio' ? 'microphone' : 'camera';
      if (source === 'camera') track.contentHint = 'motion';
      track.enabled = !this.muted.has(source);
      this.local.set(source, track);
    }
    this.config.onLocalStream?.(stream);
  }

  private stopSharing(): boolean {
    let stopped = false;
    for (const source of ['screen', 'screen_audio'] as const) {
      const track = this.local.get(source);
      if (!track) continue;
      stopped = true;
      track.onended = null;
      track.stop();
      this.local.delete(source);
      void this.session?.sent.get(source)?.sender.replaceTrack(null);
      this.sendTrackState(source, 'ended');
    }
    return stopped;
  }

  private stopLocal(): void {
    for (const track of this.local.values()) {
      track.onended = null;
      track.stop();
    }
    this.local.clear();
  }

  private network(): (EventTarget & { type?: string }) | undefined {
    return (navigator as unknown as { connection?: EventTarget & { type?: string } }).connection;
  }

  private readonly onOnline = () => this.signaling.reconnect(true);

  private readonly onNetworkChange = () => {
    // Sur Android, « change » suit aussi les variations de débit : seul un changement
    // d'interface (Wi-Fi ↔ cellulaire) compte.
    const type = this.network()?.type;
    if (type === this.networkType) return;
    this.networkType = type;
    if (type !== 'none') this.signaling.reconnect(true);
  };

  private end(): void {
    if (this.stopped) return;
    this.stopped = true;
    window.removeEventListener('online', this.onOnline);
    this.network()?.removeEventListener?.('change', this.onNetworkChange);
    clearTimeout(this.presence);
    this.signaling.close();
    this.closeSession();
    this.stopLocal();
    this.participants.clear();
    this.setState('disconnected');
  }

  private fail(reason: string): void {
    if (this.stopped) return;
    this.report(reason);
    this.end();
  }

  private report(reason: string, detail?: string): void {
    const message = detail ? `${reason} : ${detail}` : reason;
    this.config.onError?.(Object.assign(new Error(message), { reason }));
  }

  private setState(state: ConnectionState): void {
    if (this.state === state) return;
    this.state = state;
    this.config.onConnectionStateChange?.(state);
  }
}
