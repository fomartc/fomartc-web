# FomaRTC Web SDK

[![CI](https://github.com/fomartc/fomartc-web/actions/workflows/ci.yml/badge.svg)](https://github.com/fomartc/fomartc-web/actions/workflows/ci.yml)

One-to-one and group audio and video calls in the browser, with screen sharing and messages. Built for unstable mobile networks: automatic reconnection, video adapted to the available bitrate, audio kept as a last resort.

- TypeScript, no runtime dependencies.
- MIT license.

## Installation

```bash
npm install github:fomartc/fomartc-web
```

## How it works

1. **Your server** requests access to the room with the project's API key: `POST /api/rooms/:roomId/join`.
2. It passes the response to the browser.
3. The SDK connects with that response.

> [!IMPORTANT]
> Never put the API key in the browser: it gives access to the whole project.

The response gives the room type: `mode: "video_sfu"` for a group call (`FomaRtcGroupClient`), otherwise a direct one-to-one call (`FomaRtcClient`).

## Group call

```ts
import { FomaRtcGroupClient } from '@fomartc/web';

// `getSession` calls YOUR server, which calls the FomaRTC API.
const session = await getSession('meeting-42');

const call = new FomaRtcGroupClient({
  signalingUrl: 'wss://rtc.example.com/socket/websocket',
  roomId: 'meeting-42',
  participantId: session.participant_id,
  token: session.signaling_token,
  iceServers: session.ice_servers,
  media: session.media,
  refreshSession: async () => {
    const fresh = await getSession('meeting-42');
    return { token: fresh.signaling_token, iceServers: fresh.ice_servers };
  },
  onLocalStream: (stream) => (localVideo.srcObject = stream),
  onTrackAdded: ({ id, kind, track }) => {
    const element = document.createElement(kind);
    element.id = id;
    element.autoplay = true;
    if (kind === 'video') (element as HTMLVideoElement).playsInline = true;
    element.srcObject = new MediaStream([track]);
    document.body.append(element);
  },
  onTrackRemoved: ({ id }) => document.getElementById(id)?.remove(),
  onError: (error) => console.warn(error.reason, error.message),
});

await call.start();
```

`refreshSession` is strongly recommended: the token and TURN credentials expire, and a late reconnection would fail without it. It must return a token for the **same** `participant_id`.

### Methods

| Method | Effect |
| --- | --- |
| `start()` | Asks for microphone and camera, then joins the room |
| `hangup()` | Leaves the call and releases microphone and camera |
| `setMuted(source, muted)` | Mutes or unmutes `microphone`, `camera`, `screen` or `screen_audio` |
| `startScreenShare()` / `stopScreenShare()` | Shares the screen **in addition to** the camera. Call it from a click |
| `setTrackQuality(trackId, quality)` | Caps a received video: `off`, `low`, `medium`, `high`. Useful for thumbnails |
| `sendMessage(topic, data, to?)` | Sends a message to everyone, or to one participant. `false` if the connection is not ready |

Messages: 16 KiB at most, 50 per second. They are not stored: a participant who is away or too slow can miss some.

### Events

| Callback | When |
| --- | --- |
| `onConnectionStateChange` | `connecting`, `connected`, `reconnecting`, `disconnected` |
| `onParticipantJoined` / `onParticipantLeft` | Someone joins or leaves |
| `onTrackAdded` / `onTrackRemoved` / `onTrackMuted` | A received track appears, disappears, is muted or unmuted |
| `onTrackQuality` | The server changed the received quality; `paused` = video off, audio kept |
| `onActiveSpeakers` | List of who is speaking, loudest first |
| `onMessage` | `{ from, topic, data }` |
| `onScreenShareStopped` | Screen sharing ended, including from the browser bar |
| `onError` | Error with a stable `reason` code (below) |

After an outage, received tracks are removed and then added again: handle the display in `onTrackAdded` and `onTrackRemoved`, and keep no reference elsewhere.

### Error codes

| `reason` | Meaning | What happens |
| --- | --- | --- |
| `sfu_unavailable`, `timeout`, `internal_error`, `not_joined` | Media server unreachable or session lost | Automatic reconnection |
| `client_error` | Negotiation failed in the browser | Automatic reconnection |
| `media_forbidden` | Media not allowed by the project or the license (detail: the source) | The call goes on without that media |
| `too_many_requests`, `message_too_large`, `invalid_message`, `invalid_request` | Message rejected | The call goes on |
| `room_full`, `sfu_full` | No room left | Call ended |
| `wrong_mode` | Direct call room: use `FomaRtcClient` | Call ended |
| `replaced` | The same `participant_id` connected elsewhere | Call ended |
| Other, e.g. `token_not_valid_for_room` | Room access denied | Call ended |

## Direct one-to-one call

Media flows directly between the two browsers, or through the TURN relay if needed.

```ts
import { FomaRtcClient } from '@fomartc/web';

const call = new FomaRtcClient({
  signalingUrl: 'wss://rtc.example.com/socket/websocket',
  roomId: 'call-7',
  participantId: session.participant_id,
  token: session.signaling_token,
  iceServers: session.ice_servers,
  media: session.media,
  onLocalStream: (stream) => (localVideo.srcObject = stream),
  onRemoteStream: (stream) => (remoteVideo.srcObject = stream),
  onRemoteVideoPaused: (paused) => remoteVideo.classList.toggle('paused', paused),
  onPeerLeft: () => (remoteVideo.srcObject = null),
});

await call.start();
```

Every 2 seconds, `onNetworkQuality` reports the bitrate, the loss and the video level (`good`, `reduced`, `low`, `audio-only`). `setNetworkProfile('low')` turns on data saving during the call.

## Development

```bash
npm ci
npm test
```

The page must be served over HTTPS (or from `localhost`): otherwise the browser denies microphone and camera.

## License

[MIT](LICENSE)
