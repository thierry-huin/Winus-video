/**
 * Program Audio Mixer
 *
 * Mixes a stream's "ambient" audio (its normal audio Producer -- a camera's
 * mic, or the ambient track from an SRT contribution feed, see
 * srt-ingest-manager.js) with 0..PGM_MAX_SLOTS live commentator (PGM) audio
 * Producers into a single mixed Opus Producer, which becomes the stream's
 * new public audioProducer -- so every consumer of it (viewers, QC, HLS,
 * clip recording) needs ZERO changes: they only ever read
 * mediasoup-manager.js's `stream.audioProducer`, whichever Producer that
 * currently is.
 *
 * Architecture: this module only ever talks to `router`/mediasoup objects
 * directly (same style as hls-manager.js/clip-recorder.js) -- no peers, no
 * WS, no ICE. The actual dynamic mixing (PGM speakers joining/leaving while
 * already running) needs GStreamer's request-pad API, which a static
 * `gst-launch-1.0` CLI pipeline cannot do -- so this spawns
 * program-audio-mixer.py (PyGObject), the exact same technique already
 * proven client-side in installer/tools/return-audio-receiver.py's PGM
 * mixer, driven over stdin/stdout JSON (one object per line, same IPC
 * convention as publish.js <-> return-audio-receiver.py).
 *
 * mediasoup-manager.js owns deciding WHEN to call into this module (it
 * already listens to its own 'pgmSlotsChanged'/'returnProducerChanged'
 * events and knows which streams currently want mixing) -- this module has
 * no knowledge of that state, it just does what it's told for a given
 * streamId.
 */

const { spawn } = require('child_process');
const dgram = require('dgram');
const path = require('path');

// streamId -> { process, ambientTransport, ambientConsumer, outputTransport,
//               outputProducer, pgmSlots: Map<slot, {transport, consumer, producerId}> }
const sessions = new Map();

// streamId -> last-set ambient volume (0..2, default 1 i.e. GStreamer's own
// `volume` element default -- never written here for that case, no need).
// Kept SEPARATE from `sessions` (which gets wiped on every stopMix) so a
// mix restart -- the source stream reconnecting, or toggling mixing off then
// on again -- re-applies whatever the admin last chose instead of silently
// resetting back to 100%, same "desired state survives restart" convention
// used throughout mediasoup-manager.js (hlsWanted/programAudioMixWanted/etc).
const desiredAmbientVolume = new Map();

const OUTPUT_SSRC = 2222; // matches tools/publish.js's own audio producer convention

// Same "bind to port 0, read it, close it" trick as hls-manager.js's own
// reserveUdpPort() (itself copied from installer/tools/publish.js).
function reserveUdpPort() {
  return new Promise((resolve, reject) => {
    const socket = dgram.createSocket('udp4');
    socket.once('error', reject);
    socket.bind(0, '127.0.0.1', () => {
      const port = socket.address().port;
      socket.close(() => resolve(port));
    });
  });
}

// Same caps-from-rtpParameters helper as hls-manager.js -- always matches
// whatever the router actually negotiated, never a hardcoded guess.
function rtpCapsFor(rtpParameters) {
  const codec = rtpParameters.codecs[0];
  const encodingName = codec.mimeType.split('/')[1].toUpperCase();
  return `application/x-rtp,media=audio,encoding-name=${encodingName},` +
    `payload=${codec.payloadType},clock-rate=${codec.clockRate}`;
}

// Builds a minimal, explicit RTP capability set containing ONLY `producer`'s
// own codec, with an EMPTY rtcpFeedback array, instead of handing the
// Router's full rtpCapabilities to transport.consume() (see
// srt-output-manager.js's own _plainRtpCapabilities for the full writeup).
// Audio/Opus doesn't get RTX auto-added by mediasoup the way video does, so
// this is lower-risk here, but still avoids negotiating nack/pli/fir
// feedback (and whatever header extensions the router supports) that this
// GStreamer worker neither needs nor understands.
function _plainRtpCapabilities(producer) {
  const codec = producer.rtpParameters.codecs[0];
  return {
    codecs: [{
      kind: producer.kind,
      mimeType: codec.mimeType,
      preferredPayloadType: codec.payloadType,
      clockRate: codec.clockRate,
      channels: codec.channels,
      parameters: codec.parameters,
      rtcpFeedback: [],
    }],
  };
}

function spawnWorker(streamId) {
  const proc = spawn('python3', [path.join(__dirname, 'program-audio-mixer.py')], {
    stdio: ['pipe', 'pipe', 'pipe'],
  });
  proc.stderr.on('data', (d) => console.log(`[ProgramAudioMixer:${streamId}] ${d.toString().trim()}`));
  let lineBuf = '';
  proc.stdout.on('data', (chunk) => {
    lineBuf += chunk.toString();
    let idx;
    while ((idx = lineBuf.indexOf('\n')) >= 0) {
      const line = lineBuf.slice(0, idx).trim();
      lineBuf = lineBuf.slice(idx + 1);
      if (!line) continue;
      try {
        const event = JSON.parse(line);
        if (event.event === 'error') console.log(`[ProgramAudioMixer:${streamId}] error: ${event.message}`);
      } catch (_) {}
    }
  });
  proc.on('exit', (code) => {
    console.log(`[ProgramAudioMixer:${streamId}] worker exited (code=${code})`);
  });
  return proc;
}

/**
 * Start mixing for `streamId`. `ambientAudioProducer` is the stream's
 * CURRENT audioProducer (never closed by this function -- the caller keeps
 * it alive so it can be restored verbatim on stopMix). `onOutputProducer`
 * is called once with the new mixed Producer, which the caller should set
 * as the stream's public audioProducer.
 */
async function startMix(streamId, router, ambientAudioProducer, onOutputProducer) {
  stopMix(streamId); // idempotent: replace any previous session cleanly

  if (!ambientAudioProducer || ambientAudioProducer.closed) {
    throw new Error(`No ambient audio producer to mix for stream=${streamId}`);
  }

  const ambientPort = await reserveUdpPort();
  const ambientTransport = await router.createPlainTransport({
    listenInfo: { protocol: 'udp', ip: '0.0.0.0', announcedAddress: '127.0.0.1' },
    rtcpMux: true,
    comedia: false,
  });
  await ambientTransport.connect({ ip: '127.0.0.1', port: ambientPort });
  const ambientConsumer = await ambientTransport.consume({
    producerId: ambientAudioProducer.id,
    rtpCapabilities: _plainRtpCapabilities(ambientAudioProducer),
    paused: true,
  });

  const outputTransport = await router.createPlainTransport({
    listenInfo: { protocol: 'udp', ip: '0.0.0.0', announcedAddress: '127.0.0.1' },
    rtcpMux: false,
    comedia: true, // auto-detects program-audio-mixer.py's udpsink as the sender
  });
  const outputPort = outputTransport.tuple.localPort;
  const outputProducer = await outputTransport.produce({
    kind: 'audio',
    rtpParameters: {
      codecs: [{
        mimeType: 'audio/opus', payloadType: 100, clockRate: 48000, channels: 2,
        parameters: { stereo: 1, 'sprop-stereo': 1 },
      }],
      encodings: [{ ssrc: OUTPUT_SSRC }],
    },
  });

  const proc = spawnWorker(streamId);
  const session = {
    process: proc, ambientTransport, ambientConsumer, outputTransport, outputProducer,
    pgmSlots: new Map(),
  };
  sessions.set(streamId, session);

  proc.stdin.write(JSON.stringify({
    cmd: 'configure',
    ambientPort, ambientCaps: rtpCapsFor(ambientConsumer.rtpParameters),
    outputPort, outputHost: '127.0.0.1', outputSsrc: OUTPUT_SSRC,
  }) + '\n');
  // Re-apply any ambient volume the admin had already set for this stream
  // (see setAmbientVolume below) -- this fresh worker process's "volume"
  // element always starts at the GStreamer default (1.0/100%) otherwise,
  // which would silently undo the admin's choice on every mix restart.
  if (desiredAmbientVolume.has(streamId)) {
    proc.stdin.write(JSON.stringify({ cmd: 'set-ambient-volume', volume: desiredAmbientVolume.get(streamId) }) + '\n');
  }

  // Resume only after the worker is spawned/configured (same margin of
  // safety as hls-manager.js/tools/publish.js's native Decklink audio
  // branch) to avoid mediasoup pushing the first few RTP packets into a
  // socket nobody is listening on yet.
  await ambientConsumer.resume();

  console.log(`[ProgramAudioMixer] ${streamId}: started (ambient=${ambientPort} output=${outputPort})`);
  onOutputProducer(outputProducer);
}

/**
 * Reconciles which PGM slots are currently mixed in for `streamId` against
 * `activeSlots` ([{ slot, producer }]), adding/removing audiomixer branches
 * for whatever changed. No-op if mixing isn't running for this stream
 * (e.g. PGM changed on a stream that doesn't have mixing enabled).
 */
function syncPgmSlots(streamId, router, activeSlots) {
  const session = sessions.get(streamId);
  if (!session) return;

  const activeBySlot = new Map(activeSlots.map((s) => [s.slot, s.producer]));

  // Remove slots that are no longer active, or whose producer changed
  // (close + recreate rather than trying to patch the existing branch).
  for (const [slot, entry] of session.pgmSlots) {
    const producer = activeBySlot.get(slot);
    if (!producer || producer.id !== entry.producerId) {
      _removeSlot(streamId, slot);
    }
  }

  for (const { slot, producer } of activeSlots) {
    const existing = session.pgmSlots.get(slot);
    if (existing && existing.producerId === producer.id) continue; // already mixed in
    _addSlot(streamId, slot, producer, router).catch((err) =>
      console.log(`[ProgramAudioMixer:${streamId}] slot ${slot}: failed to add: ${err.message}`));
  }
}

async function _addSlot(streamId, slot, producer, router) {
  const session = sessions.get(streamId);
  if (!session) return;
  const port = await reserveUdpPort();
  const transport = await router.createPlainTransport({
    listenInfo: { protocol: 'udp', ip: '0.0.0.0', announcedAddress: '127.0.0.1' },
    rtcpMux: true,
    comedia: false,
  });
  await transport.connect({ ip: '127.0.0.1', port });
  const consumer = await transport.consume({
    producerId: producer.id,
    rtpCapabilities: _plainRtpCapabilities(producer),
    paused: true,
  });
  // Re-check the session is still the same one (and still wants this exact
  // producer) after the awaits above -- a rapid join/leave/rejoin could have
  // raced past us otherwise.
  if (sessions.get(streamId) !== session) {
    try { consumer.close(); } catch (_) {}
    try { transport.close(); } catch (_) {}
    return;
  }
  session.pgmSlots.set(slot, { transport, consumer, producerId: producer.id });
  session.process.stdin.write(JSON.stringify({
    cmd: 'add-slot', slot, port, caps: rtpCapsFor(consumer.rtpParameters),
  }) + '\n');
  await consumer.resume();
  console.log(`[ProgramAudioMixer:${streamId}] slot ${slot}: added (producer=${producer.id})`);
}

function _removeSlot(streamId, slot) {
  const session = sessions.get(streamId);
  if (!session) return;
  const entry = session.pgmSlots.get(slot);
  if (!entry) return;
  session.pgmSlots.delete(slot);
  try { session.process.stdin.write(JSON.stringify({ cmd: 'remove-slot', slot }) + '\n'); } catch (_) {}
  try { entry.consumer.close(); } catch (_) {}
  try { entry.transport.close(); } catch (_) {}
  console.log(`[ProgramAudioMixer:${streamId}] slot ${slot}: removed`);
}

/** Stop mixing for `streamId` (no-op if not running). Does NOT touch the
 * ambient Producer the caller originally passed to startMix -- that was
 * never closed by this module and remains the caller's responsibility. */
function stopMix(streamId) {
  const session = sessions.get(streamId);
  if (!session) return;
  sessions.delete(streamId);
  // Close PGM slot resources directly (not via _removeSlot, which looks the
  // session back up by streamId -- already gone from `sessions` above).
  for (const entry of session.pgmSlots.values()) {
    try { entry.consumer.close(); } catch (_) {}
    try { entry.transport.close(); } catch (_) {}
  }
  try { session.process.stdin.write(JSON.stringify({ cmd: 'stop' }) + '\n'); } catch (_) {}
  try { session.process.kill('SIGTERM'); } catch (_) {}
  try { session.ambientConsumer?.close(); } catch (_) {}
  try { session.ambientTransport?.close(); } catch (_) {}
  try { session.outputProducer?.close(); } catch (_) {}
  try { session.outputTransport?.close(); } catch (_) {}
  console.log(`[ProgramAudioMixer] ${streamId}: stopped`);
}

function isRunning(streamId) {
  return sessions.has(streamId);
}

/** Admin-only ambient-vs-PGM balance control (see mediasoup-manager.js's own
 * setAmbientVolume, which calls this). Always records the desired value
 * (see desiredAmbientVolume's own docs) even if mixing isn't currently
 * running for this stream -- it'll be applied automatically the next time
 * startMix() does run, rather than silently discarded. */
function setAmbientVolume(streamId, volume) {
  desiredAmbientVolume.set(streamId, volume);
  const session = sessions.get(streamId);
  if (!session) return;
  try { session.process.stdin.write(JSON.stringify({ cmd: 'set-ambient-volume', volume }) + '\n'); } catch (_) {}
}

function stopAll() {
  for (const streamId of [...sessions.keys()]) stopMix(streamId);
}

module.exports = { startMix, syncPgmSlots, stopMix, isRunning, stopAll, setAmbientVolume };
