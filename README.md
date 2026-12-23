# FomaRTC — SDK web

[![CI](https://github.com/fomartc/fomartc-web/actions/workflows/ci.yml/badge.svg)](https://github.com/fomartc/fomartc-web/actions/workflows/ci.yml)

Appels audio et vidéo dans le navigateur, à deux ou en groupe, avec partage d'écran et messages. Conçu pour les réseaux mobiles instables : reconnexion automatique, vidéo adaptée au débit, son préservé en dernier recours.

- TypeScript, aucune dépendance à l'exécution.
- Licence MIT.

## Installation

```bash
npm install github:fomartc/fomartc-web
```

## Principe

1. **Votre serveur** demande un accès au salon avec la clé API du projet : `POST /api/rooms/:roomId/join`.
2. Il transmet la réponse au navigateur.
3. Le SDK se connecte avec cette réponse.

> [!IMPORTANT]
> Ne mettez jamais la clé API dans le navigateur : elle donne accès à tout le projet.

La réponse indique le type de salon : `mode: "video_sfu"` pour un appel de groupe (`FomaRtcGroupClient`), sinon un appel direct à deux (`FomaRtcClient`).

## Appel de groupe

```ts
import { FomaRtcGroupClient } from '@fomartc/web';

// `getSession` appelle VOTRE serveur, qui appelle l'API FomaRTC.
const session = await getSession('reunion-42');

const call = new FomaRtcGroupClient({
  signalingUrl: 'wss://rtc.example.com/socket/websocket',
  roomId: 'reunion-42',
  participantId: session.participant_id,
  token: session.signaling_token,
  iceServers: session.ice_servers,
  media: session.media,
  refreshSession: async () => {
    const fresh = await getSession('reunion-42');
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

`refreshSession` est fortement conseillé : le jeton et les identifiants TURN expirent, et une reconnexion tardive échouerait sans lui. Il doit renvoyer un jeton pour le **même** `participant_id`.

### Méthodes

| Méthode | Effet |
| --- | --- |
| `start()` | Demande micro et caméra, puis rejoint le salon |
| `hangup()` | Quitte l'appel et libère micro et caméra |
| `setMuted(source, muted)` | Coupe ou rétablit `microphone`, `camera`, `screen` ou `screen_audio` |
| `startScreenShare()` / `stopScreenShare()` | Partage l'écran **en plus** de la caméra. À appeler depuis un clic |
| `setTrackQuality(trackId, quality)` | Plafonne une vidéo reçue : `off`, `low`, `medium`, `high`. Utile pour les vignettes |
| `sendMessage(topic, data, to?)` | Message à tous, ou à un seul participant. `false` si la connexion n'est pas prête |

Messages : 16 Kio au plus, 50 par seconde. Ils ne sont pas conservés : un participant absent ou trop lent peut en manquer.

### Événements

| Rappel | Quand |
| --- | --- |
| `onConnectionStateChange` | `connecting`, `connected`, `reconnecting`, `disconnected` |
| `onParticipantJoined` / `onParticipantLeft` | Arrivée ou départ |
| `onTrackAdded` / `onTrackRemoved` / `onTrackMuted` | Une piste reçue apparaît, disparaît, est coupée ou rétablie |
| `onTrackQuality` | Le serveur a changé la qualité reçue ; `paused` = vidéo coupée, son gardé |
| `onActiveSpeakers` | Liste de ceux qui parlent, du plus fort au moins fort |
| `onMessage` | `{ from, topic, data }` |
| `onScreenShareStopped` | Partage terminé, y compris depuis la barre du navigateur |
| `onError` | Erreur avec un code stable `reason` (ci-dessous) |

Après une coupure, les pistes reçues sont retirées puis ajoutées de nouveau : gérez l'affichage dans `onTrackAdded` et `onTrackRemoved`, sans garder de référence ailleurs.

### Codes d'erreur

| `reason` | Sens | Suite |
| --- | --- | --- |
| `sfu_unavailable`, `timeout`, `internal_error`, `not_joined` | Serveur média injoignable ou session perdue | Reconnexion automatique |
| `client_error` | Négociation échouée dans le navigateur | Reconnexion automatique |
| `media_forbidden` | Média non autorisé par le projet ou la licence (détail : la source) | L'appel continue sans ce média |
| `too_many_requests`, `message_too_large`, `invalid_message`, `invalid_request` | Message refusé | L'appel continue |
| `room_full`, `sfu_full` | Plus de place | Appel terminé |
| `wrong_mode` | Salon d'appel direct : utilisez `FomaRtcClient` | Appel terminé |
| `replaced` | Le même `participant_id` s'est connecté ailleurs | Appel terminé |
| Autre, ex. `token_not_valid_for_room` | Accès au salon refusé | Appel terminé |

## Appel direct à deux

Le média passe directement entre les deux navigateurs, ou par le relais TURN si besoin.

```ts
import { FomaRtcClient } from '@fomartc/web';

const call = new FomaRtcClient({
  signalingUrl: 'wss://rtc.example.com/socket/websocket',
  roomId: 'appel-7',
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

`onNetworkQuality` donne toutes les 2 secondes le débit, les pertes et le niveau vidéo (`good`, `reduced`, `low`, `audio-only`). `setNetworkProfile('low')` active l'économie de données pendant l'appel.

## Développement

```bash
npm ci
npm test
```

La page doit être servie en HTTPS (ou depuis `localhost`) : sinon le navigateur refuse micro et caméra.

## Licence

[MIT](LICENSE)
