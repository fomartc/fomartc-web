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
 * - `auto`: 640×360 video, continuously adapted to the network (default);
 * - `low`: 3G or weak network, 320×240 at 15 fps, never above the "reduced" level;
 * - `high`: reliable network, no automatic adaptation.
 */
export type NetworkProfile = 'auto' | 'low' | 'high';

export interface NetworkQuality {
  level: QualityLevelName;
  /** Video bitrate sent (kbit/s). */
  sendKbps: number;
  /** Estimated available uplink bitrate (kbit/s), if known. */
  availableKbps?: number;
  rttMs?: number;
  /** Loss seen by the receiver of our stream (%). */
  lossPct?: number;
  /** Loss on the stream we receive (%). */
  recvLossPct?: number;
  /** True if media goes through the TURN relay. */
  relayed: boolean;
}

export interface FomaRtcConfig {
  /** Phoenix WebSocket URL, e.g. wss://rtc.example.com/socket/websocket */
  signalingUrl: string;
  roomId: string;
  participantId: string;
  /**
   * Signaling token returned by `POST /api/rooms/:roomId/join`.
   * Required when the server runs with SIGNALING_REQUIRE_TOKEN=true.
   */
  token?: string;
  /** ICE servers returned by the API (`ice_servers`), including the TURN relay. */
  iceServers?: RTCIceServer[];
  /**
   * Called before each reconnection to get a fresh token and fresh TURN credentials
   * (they expire). Without this callback, the initial token is reused.
   */
  refreshSession?: () => Promise<{ token?: string; iceServers?: RTCIceServer[] }>;
  networkProfile?: NetworkProfile;
  /** Media to capture: `media` from the API response. Default: audio and video. */
  media?: MediaProfile;
  /** Maximum video bitrate at good quality (kbit/s). Default: 600. */
  maxVideoBitrateKbps?: number;
  /**
   * Allows a generated test video (canvas) when the camera is unavailable.
   * Off by default: otherwise the app would believe it is filming when it is not.
   */
  allowFakeMedia?: boolean;
  onLocalStream?: (stream: MediaStream) => void;
  onRemoteStream?: (stream: MediaStream) => void;
  onStatusChange?: (status: string) => void;
  onConnectionStateChange?: (state: ConnectionState) => void;
  onNetworkQuality?: (quality: NetworkQuality) => void;
  /** The other participant paused (true) or resumed (false) their video because of the network. */
  onRemoteVideoPaused?: (paused: boolean) => void;
  onPeerLeft?: (participantId: string) => void;
  onError?: (error: Error) => void;
}

type PhoenixMessage = [string | null, string | null, string, string, Record<string, unknown>];

/** Two unanswered heartbeats = dead connection, detected within 30 s. */
const HEARTBEAT_MS = 15_000;
const CONNECT_TIMEOUT_MS = 15_000;
const RECONNECT_BASE_MS = 1_000;
const RECONNECT_MAX_MS = 15_000;
/** Delay before restarting ICE when the media connection is "disconnected". */
const ICE_DISCONNECT_GRACE_MS = 3_000;
const ICE_RESTART_MAX = 6;
/** How long the call is kept when the peer loses signaling without hanging up. */
const PEER_LEFT_GRACE_MS = 20_000;
const STATS_INTERVAL_MS = 2_000;
const PEER_REQUEST = 'peer request';
/** After a (re)connection, time given to the peer to say whether it is continuing the call. */
const PEER_DECISION_MS = 5_000;

function randomId(): string {
  return Math.random().toString(36).slice(2, 10);
}

/** ICE identifier of a description: it changes on every ICE restart. */
function iceUfrag(sdp: string | undefined): string | undefined {
  return sdp?.match(/^a=ice-ufrag:(\S+)/m)?.[1];
}

/**
 * One-to-one video call (P2P, relayed by TURN if needed) over Phoenix signaling,
 * built for unstable mobile networks: automatic signaling reconnection,
 * ICE restart after a drop or a network change, and continuous adaptation
 * of the video to the available bitrate (down to audio only).
 */
export class FomaRtcClient {
  private config: FomaRtcConfig;
  private ws: WebSocket | null = null;
  private pc: RTCPeerConnection | null = null;
  private localStream: MediaStream | null = null;
  private remotePeerId: string | null = null;
  /** Identifier of OUR current media connection (changes with every new connection). */
  private pcId: string | null = null;
  /** Identifier of the peer's media connection, to tell a renegotiation from a new call. */
  private remotePcId: string | null = null;
  /** Call we have forgotten (page reopened): ours replaces it, its restarts are ignored. */
  private forgottenPcId: string | null = null;
  /** True if the call state has been agreed with the peer since our last connection to the server. */
  private peerReady = false;
  private joinedAt = 0;
  /** Participant who arrived during a call: called as soon as that call ends. */
  private waitingPeer: string | null = null;
  /** True if we created the initial offer: we are the one who restarts ICE. */
  private isOfferer = false;
  private pendingCandidates: RTCIceCandidateInit[] = [];
  private heartbeat: ReturnType<typeof setInterval> | null = null;
  private awaitingPong = false;
  private ref = 0;
  private stopped = false;
  private joined = false;
  private reconnectAttempts = 0;
  /** Number of the current reconnection attempt: only the latest one counts. */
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
  /** Messages are handled one at a time, in order of arrival. */
  private inbox: Promise<void> = Promise.resolve();
  private readonly onOnline = () => this.handleNetworkChange();
  private readonly onNetworkTypeChange = () => {
    // On Android, "change" also fires on every bitrate or latency variation:
    // only a real interface change (Wi-Fi ↔ cellular) justifies restarting everything.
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
    this.updateStatus('Starting media...');
    const stream = await this.acquireMediaStream();
    // Hung up during the camera permission prompt: do not leave the camera on.
    if (this.stopped) {
      stream.getTracks().forEach((t) => t.stop());
      return;
    }
    this.localStream = stream;
    this.config.onLocalStream?.(this.localStream);

    window.addEventListener('online', this.onOnline);
    this.networkType = this.networkInfo()?.type;
    this.networkInfo()?.addEventListener?.('change', this.onNetworkTypeChange);

    this.updateStatus('Connecting to signaling...');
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
    this.updateStatus('Disconnected');
  }

  /** Changes the profile during a call (e.g. a "Data saver" button). */
  public setNetworkProfile(profile: NetworkProfile): void {
    this.config.networkProfile = profile;
    this.minLevel = profile === 'low' ? 1 : 0;
    const level = profile === 'low' ? Math.max(this.quality.level, 1) : profile === 'high' ? 0 : this.quality.level;
    this.setLevel(level);
  }

  /** Manually restarts the media route search (useful after a network change). */
  public restartIce(): void {
    this.enqueue(() => this.triggerIceRestart('manuel'));
  }

  // ---------------------------------------------------------------------------
  // Signaling (Phoenix WebSocket) with automatic reconnection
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

  /** Opens the WebSocket; the promise resolves on the first successful open. */
  private openSignaling(): Promise<void> {
    return new Promise((resolve, reject) => {
      const url = new URL(this.config.signalingUrl);
      // The array format [join_ref, ref, topic, event, payload] requires the v2 serializer.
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
        this.updateStatus('Connected to the signaling server');
        this.startHeartbeat();
        this.joined = false;
        this.sendPhoenixMessage(this.topic, 'phx_join', { participant_id: this.config.participantId }, '1');
        resolve();
      };

      ws.onerror = () => {
        if (this.ws !== ws) return;
        if (!opened && this.reconnectAttempts === 0 && this.connectionState === 'connecting') {
          reject(new Error('Could not connect to signaling (token rejected?)'));
        }
      };

      ws.onclose = () => {
        clearTimeout(connectTimer);
        // Abandoned (hung up, or replaced after a network change): nothing to report.
        if (this.ws !== ws) {
          resolve();
          return;
        }
        this.stopHeartbeat();
        this.joined = false;
        if (this.stopped) return;
        // First failure before any successful open: let start() surface the error.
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

  /** Runs `task` after the messages already received: never two negotiations in parallel. */
  private enqueue(task: () => Promise<void>) {
    this.inbox = this.inbox
      .then(() => (this.stopped ? undefined : task()))
      .catch((e) => this.reportError(e));
  }

  private scheduleReconnect() {
    if (this.stopped || this.reconnectTimer) return;
    // If media still flows (P2P), the call goes on: only signaling reconnects.
    if (this.pc?.connectionState !== 'connected') this.setConnectionState('reconnecting');
    // Exponential backoff with jitter, to avoid flooding the server after a general outage.
    const base = Math.min(RECONNECT_BASE_MS * 2 ** this.reconnectAttempts, RECONNECT_MAX_MS);
    const delay = base / 2 + Math.random() * (base / 2);
    this.reconnectAttempts += 1;
    this.updateStatus(`Signaling lost, retrying in ${Math.round(delay / 1000)} s...`);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      void this.reconnectNow();
    }, delay);
  }

  private async reconnectNow() {
    if (this.stopped) return;
    if (this.ws && (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING)) return;
    // After a network change, the previous attempt may hang: the new one replaces it.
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

  /** Drops the WebSocket without waiting for it to close (which can take a while on a dead link). */
  private dropSocket() {
    const ws = this.ws;
    this.ws = null;
    this.joined = false;
    this.stopHeartbeat();
    ws?.close();
  }

  /** Network back, or Wi-Fi ↔ 4G switch: do not wait for the next attempt. */
  private handleNetworkChange() {
    if (this.stopped) return;
    // The WebSocket is bound to the old interface: even if "open", it is probably dead
    // and an ICE restart sent over it would be lost. Reopen it first, then restart ICE.
    if (this.pc && this.remotePeerId) this.restartPending = true;
    this.dropSocket();
    if (this.reconnectTimer) clearTimeout(this.reconnectTimer);
    this.reconnectTimer = null;
    void this.reconnectNow();
  }

  private startHeartbeat() {
    this.stopHeartbeat();
    this.awaitingPong = false;
    // Phoenix closes the WebSocket after 60 s without a message: send a regular heartbeat.
    // With no reply at all since the previous one, the link is dead (common on mobile) even if
    // the browser still believes it is open.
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

  /** True if the message is not for us (another explicit recipient, or ourselves). */
  private notForMe(payload: Record<string, unknown>): boolean {
    if (payload.sender_id === this.config.participantId) return true;
    return typeof payload.target_id === 'string' && payload.target_id !== this.config.participantId;
  }

  /** One-to-one call: a third participant waits until a working call ends. */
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
    // A relayed message proves the peer is still in the room.
    if (this.remotePeerId && payload.sender_id === this.remotePeerId) this.clearPeerLeftTimer();

    switch (event) {
      case 'phx_reply':
        if (joinRef !== '1') break;
        if (this.joined) {
          const { reason } = (payload.response ?? {}) as { reason?: string };
          if (payload.status === 'error') this.reportError(new Error(`Rejected by the server: ${reason}`));
          break;
        }
        if (payload.status === 'ok') {
          this.joined = true;
          this.joinedAt = Date.now();
          this.peerReady = false;
          this.updateStatus(`Room joined: ${this.config.roomId}`);
          this.setConnectionState(this.pc?.connectionState === 'connected' ? 'connected' : 'connecting');
          // Restart requested during the outage, or media still down.
          if (this.restartPending || (this.pc && this.pc.connectionState !== 'connected')) {
            await this.triggerIceRestart('signaling restored');
          }
        } else if (payload.status === 'error') {
          this.reportError(new Error(`Room access denied: ${JSON.stringify(payload.response)}`));
        }
        break;

      case 'phx_error':
      case 'phx_close':
        this.joined = false;
        this.updateStatus('Signaling channel closed');
        break;

      case 'peer_joined': {
        const peer = payload.participant_id as string | undefined;
        if (!peer || peer === this.config.participantId) break;
        if (this.keepWaiting(peer)) break;
        // The one who stayed decides, the one who returns waits: offers never cross.
        if (peer === this.remotePeerId && this.pc?.connectionState === 'connected') {
          // The peer only reconnected its signaling: the call goes on.
          this.clearPeerLeftTimer();
          this.peerReady = true;
          this.sendSignalingMessage('signal', { type: 'resume', pc_id: this.pcId, target_id: peer });
          if (this.restartPending) await this.triggerIceRestart('network change');
          else this.resendPendingOffer(); // the peer may have missed it during its outage
          break;
        }
        // The participant already present starts the call to the newcomer.
        this.updateStatus(`Peer detected: ${peer}. Starting the call...`);
        await this.callPeer(peer);
        break;
      }

      case 'offer': {
        if (this.notForMe(payload)) break;
        const peer = payload.sender_id as string;
        const theirPcId = (payload.pc_id as string | undefined) ?? null;
        if (this.keepWaiting(peer)) break;
        if (theirPcId && theirPcId === this.forgottenPcId) break;
        // Both arrived at once and called each other: only one side yields, otherwise the two
        // offers cancel out. An offer from before our reconnection (peerReady false) always yields.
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
          // New call (or new connection from the peer): start from scratch.
          this.updateStatus(`Offer received from ${peer}. Negotiating...`);
          this.resetPeerConnection(peer);
          this.createPeerConnection();
          this.isOfferer = false;
        } else if (this.pc!.signalingState === 'have-local-offer') {
          // Offer collision: yield and accept the peer's offer.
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
        // Duplicate (answer to a resent offer): a real answer to our ICE restart carries
        // new identifiers. Applying it would break the restart in progress.
        if (iceUfrag(payload.sdp as string) === iceUfrag(this.pc.currentRemoteDescription?.sdp)) break;
        this.remotePcId = (payload.pc_id as string | undefined) ?? this.remotePcId;
        this.updateStatus(`Answer received from ${payload.sender_id}. Establishing the stream...`);
        await this.pc.setRemoteDescription({ type: 'answer', sdp: payload.sdp as string });
        await this.flushPendingCandidates();
        await this.applyLevel();
        if (this.restartPending) await this.triggerIceRestart('network change');
        break;
      }

      case 'ice_candidate': {
        if (this.notForMe(payload) || !payload.candidate) break;
        if (this.remotePeerId && payload.sender_id !== this.remotePeerId) break;
        const candidate = payload.candidate as RTCIceCandidateInit;
        // Candidates may arrive before the remote description: queue them.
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
            // If an answer was already received, a call had taken place: the app must know.
            if (this.remotePcId) this.endCallWith(peer);
            else this.closePeerConnection();
          }
          if (!this.remotePeerId) this.updateStatus(`${peer} is already in a call: connecting as soon as they are free`);
          break;
        }
        if (!this.remotePeerId && (payload.type === 'resume' || payload.type === 'ice_restart_request')) {
          // Page closed then reopened: the peer is continuing a call we have forgotten.
          this.forgottenPcId = (payload.pc_id as string | undefined) ?? null;
          await this.callPeer(peer);
          break;
        }
        if (peer !== this.remotePeerId) break;
        this.peerReady = true;
        if (payload.type === 'resume') {
          // Without remotePcId, our own call is already on its way.
          if (this.remotePcId && (this.restartPending || this.pc?.connectionState !== 'connected')) {
            await this.triggerIceRestart('signaling restored');
          }
        } else if (payload.type === 'ice_restart_request') {
          if (this.isOfferer) await this.triggerIceRestart(PEER_REQUEST);
          // Neither side believes it made the offer: only one of them restarts the call.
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
          // The peer lost signaling without hanging up: media may still flow. If the call
          // is being set up, this is the late notice that its previous connection ended:
          // dropping the call here would leave both sides stuck.
          this.updateStatus(`${peer} lost the connection to the server, keeping the call...`);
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
    this.updateStatus(`Peer disconnected: ${peer}`);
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
  // Media connection, ICE restart
  // ---------------------------------------------------------------------------

  /** Starts a new call to `peer`, dropping any previous connection. */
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
   * Restarts the media route search without dropping the call (new IP address,
   * switch to TURN...). Only the author of the initial offer restarts; the other side asks for it.
   */
  private async triggerIceRestart(reason: string) {
    if (this.stopped || !this.pc || !this.remotePeerId || this.pc.signalingState === 'closed') return;
    if (!this.signalingOpen()) {
      this.restartPending = true;
      return;
    }
    if (!this.peerReady && Date.now() - this.joinedAt < PEER_DECISION_MS) {
      // The peer will say whether it is continuing the call; if it stays silent, restart anyway.
      this.restartPending = true;
      this.scheduleIceRestart(PEER_DECISION_MS);
      return;
    }
    // Media that still flows stays "connected" while a better route is searched for:
    // only restarts made while media is down count as failures.
    if (this.pc.connectionState !== 'connected') {
      if (this.iceRestarts >= ICE_RESTART_MAX) {
        this.reportError(new Error('Could not restore the media connection: check the network and the TURN relay'));
        return;
      }
      this.iceRestarts += 1;
      this.setConnectionState('reconnecting');
    }
    this.updateStatus(`Restoring the media connection (${reason})...`);
    if (this.isOfferer) {
      if (this.pc.signalingState !== 'stable') {
        // Unanswered offer (lost if the peer was offline): resend it, and restart
        // with up-to-date addresses as soon as the answer arrives.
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
      if (state === 'disconnected' || state === 'failed') this.enqueue(() => this.triggerIceRestart('network outage'));
    }, delay);
  }

  private tuneSdp(sdp: string | undefined): string | undefined {
    if (!sdp) return sdp;
    // Opus FEC always on; DTX (nearly free silences) except in the "high" profile.
    return tuneOpusSdp(sdp, this.config.networkProfile !== 'high');
  }

  private async addCandidate(candidate: RTCIceCandidateInit) {
    try {
      await this.pc!.addIceCandidate(candidate);
    } catch (e) {
      console.warn('[FomaRTC] ICE candidate rejected:', e);
    }
  }

  private async flushPendingCandidates() {
    const queued = this.pendingCandidates;
    this.pendingCandidates = [];
    for (const c of queued) await this.addCandidate(c);
  }

  /** Closes the existing connection before a new negotiation (peer reconnecting). */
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
      this.updateStatus('Remote video stream active');
    };

    pc.oniceconnectionstatechange = () => {
      if (this.pc !== pc) return;
      const state = pc.iceConnectionState;
      if (state === 'connected' || state === 'completed') {
        if (this.iceTimer) clearTimeout(this.iceTimer);
        this.iceTimer = null;
        this.iceRestarts = 0;
      } else if (state === 'disconnected') {
        // Often brief on mobile (tunnel, elevator): allow some time before restarting.
        this.scheduleIceRestart(ICE_DISCONNECT_GRACE_MS);
      } else if (state === 'failed') {
        this.scheduleIceRestart(0);
      }
    };

    pc.onconnectionstatechange = () => {
      if (this.pc !== pc) return;
      this.updateStatus(`WebRTC state: ${pc.connectionState}`);
      if (pc.connectionState === 'connected') {
        this.setConnectionState('connected');
        this.startStats();
      } else if (pc.connectionState === 'disconnected' || pc.connectionState === 'failed') {
        this.setConnectionState('reconnecting');
        // Peer gone from the server AND from media, and someone is waiting: no point in holding on.
        if (this.waitingPeer && this.peerLeftTimer) this.endCallWith(this.remotePeerId!);
      }
    };

    return pc;
  }

  // ---------------------------------------------------------------------------
  // Adaptive quality
  // ---------------------------------------------------------------------------

  private videoSender(): RTCRtpSender | undefined {
    return this.pc?.getSenders().find((s) => s.track?.kind === 'video');
  }

  private setLevel(level: number) {
    const previous = this.quality.level;
    this.quality = { ...this.quality, level, badCount: 0, goodCount: 0 };
    if (level !== previous) void this.applyLevel(previous);
  }

  /** Applies the current level to the video sender (bitrate, resolution, pause). */
  private async applyLevel(previous?: number) {
    const sender = this.videoSender();
    if (!sender) return;
    const level = this.levels[this.quality.level];
    const params = sender.getParameters();
    if (!params.encodings || params.encodings.length === 0) return; // not negotiated yet
    for (const enc of params.encodings) {
      enc.active = level.videoActive;
      if (level.videoActive) {
        enc.maxBitrate = level.maxKbps * 1000;
        enc.scaleResolutionDownBy = level.scaleDown;
      }
    }
    // On a weak network, keep motion smooth and give up sharpness.
    (params as RTCRtpSendParameters & { degradationPreference?: string }).degradationPreference = 'maintain-framerate';
    try {
      await sender.setParameters(params);
    } catch (e) {
      console.warn('[FomaRTC] Video settings rejected:', e);
      return;
    }
    if (previous === undefined) return;
    const wasActive = this.levels[previous].videoActive;
    if (wasActive && !level.videoActive) {
      this.updateStatus('Very weak network: switching to audio only');
      this.sendSignalingMessage('signal', { type: 'video_paused', target_id: this.remotePeerId });
    } else if (!wasActive && level.videoActive) {
      this.updateStatus('Network improved: resuming video');
      this.sendSignalingMessage('signal', { type: 'video_resumed', target_id: this.remotePeerId });
    }
  }

  private startStats() {
    if (this.statsTimer) return;
    this.lastBytesSent = 0;
    this.lastStatsAt = 0;
    this.lastRecv = { lost: 0, received: 0 };
    this.statsTimer = setInterval(() => {
      this.sampleStats().catch((e) => console.warn('[FomaRTC] Statistics unavailable:', e));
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
        // Video is the most representative; audio is used when video is paused.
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
      this.updateStatus('Camera unavailable: using a test video');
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
      ctx.fillText(`TEST VIDEO — ${this.config.participantId}`, 320, 170);
      ctx.font = '16px monospace';
      ctx.fillText(`image #${frame}`, 320, 200);
      requestAnimationFrame(draw);
    };
    draw();
    return canvas.captureStream(24);
  }
}
