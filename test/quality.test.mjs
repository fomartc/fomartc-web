// Scénarios réseau simulés pour la logique d'adaptation (npm test, après le build).
import assert from 'node:assert/strict';
import { buildLevels, initialState, nextQuality, tuneOpusSdp } from '../dist/quality.js';
const L = buildLevels(600);
const name = (st) => L[st.level].name;
const run = (st, samples, min=0) => { for (const s of samples) st = nextQuality(st, s, L, min); return st; };
let t = 0; const S = (o) => ({ now: (t += 2000), ...o });
const rep = (n, f) => Array.from({ length: n }, f);
const good = () => S({ availableOutgoingBps: 2_000_000, lossFraction: 0, rttSeconds: 0.1 });
const lossy = () => S({ availableOutgoingBps: 2_000_000, lossFraction: 0.2, rttSeconds: 0.3 });
const thin = (kbps) => () => S({ availableOutgoingBps: kbps * 1000, lossFraction: 0.01, rttSeconds: 0.2 });

let st = run(initialState(0), rep(4, thin(100)));
assert.equal(name(st), 'good', '1. pas de dégradation pendant la montée en débit');

st = run(st, rep(2, thin(250)));
assert.equal(name(st), 'reduced', '2. 3G à 250 kbit/s -> reduced');

st = run(st, rep(1, thin(250)));
assert.equal(name(st), 'reduced', '3. un seul échantillon moyen ne fait pas bouger');

st = run(st, rep(6, thin(150)));
assert.equal(name(st), 'low', '4. 150 kbit/s -> low');

st = run(st, rep(6, lossy));
assert.equal(name(st), 'audio-only', '5. 20 % de pertes -> audio seul');

const untilChange = (st, f) => { const lvl = st.level; let n = 0; while (st.level === lvl && n < 200) { st = nextQuality(st, f(), L); n++; } return [st, n]; };
let n;
let since = st.audioOnlySince;
[st] = untilChange(st, lossy);
assert.equal(name(st), 'low', '6. essai de retour à la vidéo');
assert.ok(st.probing && (t - since) === 20000, `7. essai après 20 s en audio seul (${(t - since) / 1000} s)`);
[st] = untilChange(st, lossy);
assert.equal(name(st), 'audio-only', '8. essai raté -> audio seul');
assert.equal(st.probeDelayMs, 40000, '9. attente doublée après un essai raté');
since = st.audioOnlySince;
[st] = untilChange(st, lossy);
assert.equal(t - since, 40000, `9b. second essai après 40 s (${(t - since) / 1000} s)`);
assert.equal(name(st), 'low');
[st, n] = untilChange(st, good);
assert.equal(name(st), 'reduced', '10. réseau rétabli : remonte un cran');
assert.equal(n * 2, 14, `10b. après 14 s de bon réseau (${n * 2} s)`);
[st] = untilChange(st, good);
assert.equal(name(st), 'good', '11. puis revient en bonne qualité');
let low = run(initialState(2), rep(60, good), 1);
assert.equal(name(low), 'reduced', '12. profil low : plafonné à reduced');

st = run(initialState(0), [...rep(4, good), S({ lossFraction: 0.05, rttSeconds: 1.5 }), S({ lossFraction: 0.05, rttSeconds: 1.5 })]);
assert.equal(name(st), 'reduced', '13. latence > 1 s -> descend');

const sdp = 'v=0\r\nm=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=rtpmap:111 opus/48000/2\r\na=fmtp:111 minptime=10;useinbandfec=0\r\n';
const tuned = tuneOpusSdp(sdp, true);
assert.match(tuned, /a=fmtp:111 minptime=10;useinbandfec=1;usedtx=1\r\n/, '14. FEC + DTX Opus');
assert.match(tuneOpusSdp(sdp.replace(/a=fmtp.*\r\n/, ''), false), /a=rtpmap:111 opus\/48000\/2\r\na=fmtp:111 useinbandfec=1\r\n/, '15. ajoute fmtp si absent');
st = run(initialState(0), rep(12, () => S({ availableOutgoingBps: 200_000, sendBps: 20_000, lossFraction: 0, rttSeconds: 0.05 })));
assert.equal(name(st), 'good', '16. image fixe (peu de débit envoyé) : pas de fausse dégradation');
st = run(initialState(0), rep(14, () => S({ availableOutgoingBps: 200_000, sendBps: 190_000, lossFraction: 0.01, rttSeconds: 0.2 })));
assert.equal(name(st), 'low', `17. vraiment limité par le réseau : descend (${name(st)})`);
console.log('17/17 scénarios OK');
