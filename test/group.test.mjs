import assert from 'node:assert/strict';
import { afterEach, beforeEach, mock, test } from 'node:test';
import { FomaRtcGroupClient } from '../dist/index.js';

let sockets, connections;
const settle = async () => {
  for (let i = 0; i < 50; i++) await Promise.resolve();
};

class FakeSocket {
  static OPEN = 1;
  readyState = 1;
  sent = [];
  constructor(url) {
    this.url = new URL(url);
    sockets.push(this);
    queueMicrotask(() => this.onopen?.());
  }
  send(text) {
    this.sent.push(JSON.parse(text));
  }
  close() {
    this.readyState = 3;
    queueMicrotask(() => this.onclose?.());
  }
  async push(event, payload = {}, joinRef = '1') {
    this.onmessage({ data: JSON.stringify([joinRef, null, 'room:r1', event, payload]) });
    await settle();
  }
  events(name) {
    return this.sent.filter((m) => m[3] === name).map((m) => m[4]);
  }
}

class FakeConnection {
  connectionState = 'new';
  localDescription = null;
  transceivers = [];
  offers = 0;
  constructor() {
    connections.push(this);
  }
  createDataChannel(label) {
    return (this.channel = { label, readyState: 'open', sent: [], send: (t) => this.channel.sent.push(t) });
  }
  addTransceiver(track, init) {
    const t = {
      mid: null,
      init,
      sender: { track, replaceTrack: async (next) => void (t.sender.track = next) },
      receiver: { track: {} },
    };
    this.transceivers.push(t);
    return t;
  }
  getTransceivers() {
    return this.transceivers;
  }
  async createOffer() {
    return { type: 'offer', sdp: `offer-${++this.offers}` };
  }
  async createAnswer() {
    return { type: 'answer', sdp: 'answer' };
  }
  async setLocalDescription(d) {
    this.localDescription = d;
    this.transceivers.forEach((t, i) => (t.mid ??= String(i + 1)));
  }
  async setRemoteDescription(d) {
    this.remoteDescription = d;
  }
  close() {
    this.connectionState = 'closed';
  }
  become(state) {
    this.connectionState = state;
    this.onconnectionstatechange();
  }
}

const track = (kind) => ({ kind, enabled: true, stopped: false, stop() { this.stopped = true; } });
const stream = (...tracks) => ({
  getTracks: () => tracks,
  getAudioTracks: () => tracks.filter((t) => t.kind === 'audio'),
  getVideoTracks: () => tracks.filter((t) => t.kind === 'video'),
});

function define(name, value) {
  Object.defineProperty(globalThis, name, { value, configurable: true, writable: true });
}

let captured;
beforeEach(() => {
  sockets = [];
  connections = [];
  captured = null;
  mock.timers.enable({ apis: ['setTimeout', 'setInterval'] });
  define('WebSocket', FakeSocket);
  define('RTCPeerConnection', FakeConnection);
  define('window', new EventTarget());
  define('navigator', {
    mediaDevices: {
      getUserMedia: async (c) => {
        captured = c;
        return stream(...[c.audio && track('audio'), c.video && track('video')].filter(Boolean));
      },
      getDisplayMedia: async () => stream(track('video')),
    },
  });
});
afterEach(() => mock.timers.reset());

async function join(config = {}) {
  const log = [];
  const on = (name) => (...args) => log.push([name, ...args]);
  const client = new FomaRtcGroupClient({
    signalingUrl: 'wss://x/socket/websocket',
    roomId: 'r1',
    participantId: 'me',
    token: 't1',
    onConnectionStateChange: on('state'),
    onTrackAdded: on('added'),
    onTrackRemoved: on('removed'),
    onTrackMuted: on('muted'),
    onParticipantJoined: on('joined'),
    onParticipantLeft: on('left'),
    onMessage: on('message'),
    onError: (e) => log.push(['error', e.reason]),
    ...config,
  });
  await client.start();
  await sockets[0].push('phx_reply', { status: 'ok', response: {} });
  await sockets[0].push('sfu_joined');
  return { client, log, ws: sockets[0], publisher: connections[0], subscriber: connections[1] };
}
const names = (log) => log.map(([name]) => name);
const info = (over) => ({ track_id: 'bob:1', participant_id: 'bob', kind: 'video', source: 'camera', mid: '0', muted: false, ...over });

test('rejoint, puis publie micro et caméra', async () => {
  const { ws, publisher, log } = await join();
  assert.equal(ws.url.searchParams.get('token'), 't1');
  assert.equal(ws.events('sfu_join').length, 1);
  const [offer] = ws.events('sfu_offer');
  assert.deepEqual(offer.tracks, [{ mid: '1', source: 'microphone' }, { mid: '2', source: 'camera' }]);
  assert.equal(publisher.channel.label, 'fomartc');
  assert.deepEqual(publisher.transceivers[1].init.sendEncodings.map((e) => e.rid), ['q', 'f']);
  publisher.become('connected');
  assert.deepEqual(log.filter(([n]) => n === 'state').map((l) => l[1]), ['connecting', 'connected']);
});

test('ne capture que les médias autorisés', async () => {
  const { ws } = await join({ media: 'audio_only' });
  assert.equal(captured.video, false);
  assert.deepEqual(ws.events('sfu_offer')[0].tracks.map((t) => t.source), ['microphone']);
});

test('sans publication, la connexion d’envoi existe quand même (messages)', async () => {
  const { ws, publisher, client } = await join({ publish: false });
  assert.equal(captured, null);
  assert.deepEqual(ws.events('sfu_offer')[0].tracks, []);
  assert.equal(client.sendMessage('chat', 'salut', 'bob'), true);
  assert.deepEqual(JSON.parse(publisher.channel.sent[0]), { topic: 'chat', data: 'salut', to: 'bob' });
  assert.throws(() => client.sendMessage('chat', 'é'.repeat(9000)));
});

test('une seule offre à la fois', async () => {
  const { ws, client } = await join();
  await client.startScreenShare();
  await settle();
  assert.equal(ws.events('sfu_offer').length, 1);
  await ws.push('sfu_answer', { sdp: 'a' });
  const offers = ws.events('sfu_offer');
  assert.equal(offers.length, 2);
  assert.deepEqual(offers[1].tracks.at(-1), { mid: '3', source: 'screen' });
});

test('un second partage d’écran réutilise la même ligne', async () => {
  const { ws, client, publisher } = await join();
  await ws.push('sfu_answer', { sdp: 'a' });
  await client.startScreenShare();
  await ws.push('sfu_answer', { sdp: 'a' });
  client.stopScreenShare();
  assert.deepEqual(ws.events('sfu_track_state').at(-1), { mid: '3', state: 'ended' });
  await client.startScreenShare();
  await settle();
  assert.equal(publisher.transceivers.length, 3);
  assert.deepEqual(ws.events('sfu_track_state').at(-1), { mid: '3', state: 'active' });
  assert.ok(publisher.transceivers[2].sender.track);
});

test('les pistes distantes suivent la liste du serveur', async () => {
  const { ws, subscriber, log } = await join();
  subscriber.addTransceiver(null, {}).mid = '0';
  await ws.push('sfu_offer', { sdp: 'o', tracks: [info(), info({ track_id: 'bob:2', mid: null })] });
  assert.deepEqual(ws.events('sfu_answer'), [{ sdp: 'answer' }]);
  assert.deepEqual(names(log).slice(-2), ['joined', 'added']);
  assert.equal(log.at(-1)[1].track, subscriber.transceivers[0].receiver.track);

  await ws.push('sfu_tracks', { tracks: [info({ muted: true })] });
  assert.deepEqual([log.at(-1)[0], log.at(-1)[1].muted], ['muted', true]);

  // Même ligne, autre piste : l'ancienne disparaît avant que la nouvelle n'arrive.
  await ws.push('sfu_tracks', { tracks: [info({ track_id: 'eve:1', participant_id: 'eve' })] });
  assert.deepEqual(names(log).slice(-3), ['removed', 'joined', 'added']);
});

test('couper le micro prévient le serveur, avant l’offre si besoin', async () => {
  const { ws, client, publisher } = await join();
  client.setMuted('microphone', true);
  assert.equal(publisher.transceivers[0].sender.track.enabled, false);
  assert.deepEqual(ws.events('sfu_track_state'), [{ mid: '1', state: 'muted' }]);
  await ws.push('sfu_joined');
  const order = ws.sent.map((m) => m[3]);
  assert.ok(order.lastIndexOf('sfu_track_state') < order.lastIndexOf('sfu_offer'));
});

test('SFU indisponible : nouvelle connexion avec un jeton frais, puis republication', async () => {
  let refreshed = 0;
  const { ws, log } = await join({ refreshSession: async () => ({ token: `t${++refreshed + 1}` }) });
  await ws.push('sfu_error', { reason: 'sfu_unavailable' });
  assert.equal(log.at(-1)[1], 'reconnecting');
  mock.timers.tick(1_000);
  await settle();
  assert.equal(sockets.length, 2);
  assert.equal(sockets[1].url.searchParams.get('token'), 't2');
  await sockets[1].push('phx_reply', { status: 'ok', response: {} });
  await sockets[1].push('sfu_joined');
  assert.equal(sockets[1].events('sfu_offer')[0].tracks.length, 2);
  // L'ancienne connexion ne compte plus.
  await ws.push('sfu_error', { reason: 'sfu_unavailable' });
  assert.equal(sockets.length, 2);
});

test('connexion morte : détectée par l’absence de réponse au battement', async () => {
  await join();
  mock.timers.tick(15_000);
  mock.timers.tick(15_000);
  mock.timers.tick(1_000);
  await settle();
  assert.ok(sockets.length >= 2);
});

test('salon plein ou identifiant repris ailleurs : fin sans nouvelle tentative', async () => {
  for (const [event, payload, reason] of [
    ['sfu_error', { reason: 'room_full' }, 'room_full'],
    ['phx_close', {}, 'replaced'],
  ]) {
    sockets = [];
    connections = [];
    const { ws, log, publisher } = await join();
    await ws.push(event, payload);
    assert.deepEqual(log.slice(-2), [['error', reason], ['state', 'disconnected']]);
    assert.equal(publisher.connectionState, 'closed');
    mock.timers.tick(60_000);
    await settle();
    assert.equal(sockets.length, 1);
  }
});

test('média refusé : signalé, l’appel continue', async () => {
  const { ws, log } = await join();
  await ws.push('sfu_error', { reason: 'media_forbidden', detail: 'screen' });
  assert.deepEqual(log.at(-1), ['error', 'media_forbidden']);
  assert.equal(sockets.length, 1);
});

test('présence : annonce, départ, et absents après une coupure', async () => {
  const { ws, log } = await join();
  await ws.push('peer_joined', { participant_id: 'bob' });
  assert.equal(ws.events('peer_announce').length, 1);
  await ws.push('peer_announce', { participant_id: 'eve' });
  await ws.push('peer_left', { participant_id: 'bob' });
  assert.deepEqual(log.at(-1), ['left', 'bob']);
  await ws.push('sfu_error', { reason: 'timeout' });
  mock.timers.tick(1_000);
  await settle();
  await sockets[1].push('phx_reply', { status: 'ok', response: {} });
  mock.timers.tick(5_000);
  assert.deepEqual(log.at(-1), ['left', 'eve']);
});

test('raccrocher libère tout', async () => {
  const { ws, client, publisher, log } = await join();
  const { track: mic } = publisher.transceivers[0].sender;
  client.hangup();
  assert.equal(ws.events('leave').length, 1);
  assert.equal(mic.stopped, true);
  assert.deepEqual(log.at(-1), ['state', 'disconnected']);
});
