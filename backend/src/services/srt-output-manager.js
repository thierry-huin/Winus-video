/**
 * SRT Program Output Manager
 *
 * Re-sends an EXISTING stream's current video + audio Producers (already
 * mixed, if program audio mixing is on for that stream -- see
 * program-audio-mixer.js) out to an external SRT decoder. Architecture
 * mirrors hls-manager.js exactly: one more Consumer of the SAME Producers
 * every WebRTC viewer uses, fed into a single gst-launch-1.0 process per
 * output -- except the sink here is mpegtsmux ! srtsink instead of hlssink2,
 * and video passthrough supports BOTH H.264 and H.265 (unlike HLS's
 * hlssink2-imposed H.264-only limit -- a dedicated SRT decoder has no such
 * restriction).
 *
 *   - Video: passthrough remux only (h264parse/h265parse, no decode/
 *     re-encode), auto-selected from whatever the source Producer's
 *     rtpParameters actually say (same technique as hls-manager.js's own
 *     HEVC check) -- never a manual per-output choice, unlike srt_inputs
 *     (there, GStreamer can't autodetect an inbound encoder; here, the
 *     Producer already says exactly what it is).
 *   - Audio: Opus -> AAC transcode (voaacenc), same as hls-manager.js --
 *     unavoidable for broad SRT hardware decoder compatibility (most
 *     dedicated decoders expect AAC inside the MPEG-TS, not Opus).
 *   - mpegtsmux muxes video+audio into one MPEG-TS, fed straight into
 *     srtsink (listener or caller mode, optional AES passphrase -- same URI
 *     conventions as srtsrc's own uri in srt-ingest-manager.js's _srtUri,
 *     since srtsink/srtsrc share the same underlying gst-plugins-bad SRT
 *     wrapper and URI query params).
 */

const { spawn } = require('child_process');
const dgram = require('dgram');

// outputId -> { process, videoTransport, audioTransport, videoConsumer, audioConsumer }
const sessions = new Map();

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
function rtpCapsFor(kind, rtpParameters) {
  const codec = rtpParameters.codecs[0];
  const encodingName = codec.mimeType.split('/')[1].toUpperCase();
  return `application/x-rtp,media=${kind},encoding-name=${encodingName},` +
    `payload=${codec.payloadType},clock-rate=${codec.clockRate}`;
}

// Mirrors srt-ingest-manager.js's own _srtUri -- same mode/passphrase/pbkeylen
// query-param conventions, just for the OUTGOING (srtsink) side instead of
// the incoming (srtsrc) one.
function _srtUri(row) {
  const base = row.mode === 'caller'
    ? `srt://${row.remote_host}:${row.remote_port}?mode=caller`
    : `srt://0.0.0.0:${row.listen_port}?mode=listener`;
  if (!row.passphrase) return base;
  return `${base}&passphrase=${encodeURIComponent(row.passphrase)}&pbkeylen=${row.pbkeylen || 16}`;
}

// Same as _srtUri but with the passphrase redacted -- never log the real
// value (see srt-ingest-manager.js's own _srtUriForLog for the rationale).
function _srtUriForLog(row) {
  return row.passphrase ? _srtUri(row).replace(row.passphrase, '***') : _srtUri(row);
}

// Mirrors srt-ingest-manager.js's own _srtStreamIdArgs -- same "separate
// gst-launch element property, never folded into the URI query string"
// rationale (see that function's own comment), just for srtsink instead of
// srtsrc. Some SRT decoders/distribution services require a streamid on the
// RECEIVING end too, not just on ingest.
function _srtStreamIdArgs(row) {
  return row.srt_streamid ? [`streamid=${row.srt_streamid}`] : [];
}

/**
 * Start (or restart, if already running) SRT output for `outputRow` (a row
 * from db.getSrtOutputs()/getSrtOutputById()). `router` is mediasoup's
 * Router (see mediasoup-manager.js's getRouter()), `videoProducer`/
 * `audioProducer` are the SOURCE stream's CURRENT Producers (audioProducer
 * may be null/undefined -- output still works video-only; if program audio
 * mixing is currently on for that stream, audioProducer here is already the
 * mixed one -- this module has no idea either way, nor does it need to).
 */
async function startOutput(outputRow, router, videoProducer, audioProducer) {
  await stopOutput(outputRow.output_id); // idempotent: replace any previous session cleanly

  if (!videoProducer || videoProducer.closed) {
    throw new Error(`No video producer to send for output=${outputRow.output_id}`);
  }

  const videoMime = (videoProducer.rtpParameters?.codecs?.[0]?.mimeType || '').toLowerCase();
  const isHevc = videoMime === 'video/h265' || videoMime === 'video/hevc';
  const videoDepay = isHevc ? 'rtph265depay' : 'rtph264depay';
  const videoParse = isHevc ? 'h265parse' : 'h264parse';

  const videoPort = await reserveUdpPort();
  const audioPort = (audioProducer && !audioProducer.closed) ? await reserveUdpPort() : null;

  const videoTransport = await router.createPlainTransport({
    listenInfo: { protocol: 'udp', ip: '0.0.0.0', announcedAddress: '127.0.0.1' },
    rtcpMux: true,
    comedia: false,
  });
  await videoTransport.connect({ ip: '127.0.0.1', port: videoPort });
  const videoConsumer = await videoTransport.consume({
    producerId: videoProducer.id,
    rtpCapabilities: router.rtpCapabilities,
    paused: true,
  });

  let audioTransport = null, audioConsumer = null;
  if (audioPort) {
    audioTransport = await router.createPlainTransport({
      listenInfo: { protocol: 'udp', ip: '0.0.0.0', announcedAddress: '127.0.0.1' },
      rtcpMux: true,
      comedia: false,
    });
    await audioTransport.connect({ ip: '127.0.0.1', port: audioPort });
    audioConsumer = await audioTransport.consume({
      producerId: audioProducer.id,
      rtpCapabilities: router.rtpCapabilities,
      paused: true,
    });
  }

  // `mpegtsmux name=mux` is declared FIRST, referenced later via the bare
  // `mux.` idiom once an elementary-stream branch is ready to feed it (same
  // forward-reference idiom hls-manager.js already uses for `hlssink.video`/
  // `hlssink.audio` -- gst_parse_launch creates every element up front, so a
  // later branch can always link back into an earlier-declared one). Unlike
  // hlssink2's named video/audio pads, mpegtsmux only has generic numbered
  // REQUEST pads (`sink_%d`) -- plain `mux.` (no suffix) auto-requests one.
  const gstArgs = [
    '-e', '-v',
    'mpegtsmux', 'name=mux',
    '!', 'srtsink', `uri=${_srtUri(outputRow)}`, `latency=${outputRow.latency_ms || 200}`,
    ..._srtStreamIdArgs(outputRow),
    'udpsrc', `port=${videoPort}`, `caps=${rtpCapsFor('video', videoConsumer.rtpParameters)}`,
    '!', 'rtpjitterbuffer', '!', videoDepay, '!', videoParse, 'config-interval=-1',
    '!', 'mux.',
  ];
  if (audioConsumer) {
    gstArgs.push(
      'udpsrc', `port=${audioPort}`, `caps=${rtpCapsFor('audio', audioConsumer.rtpParameters)}`,
      '!', 'rtpjitterbuffer', '!', 'rtpopusdepay', '!', 'opusdec',
      '!', 'audioconvert', '!', 'audioresample',
      '!', 'voaacenc', 'bitrate=128000', '!', 'aacparse',
      '!', 'mux.',
    );
  }

  const proc = spawn('gst-launch-1.0', gstArgs, { stdio: ['ignore', 'pipe', 'pipe'] });
  proc.stdout.on('data', (d) => console.log(`[SrtOutput:${outputRow.output_id}] ${d.toString().trim()}`));
  proc.stderr.on('data', (d) => console.log(`[SrtOutput:${outputRow.output_id}] ${d.toString().trim()}`));
  proc.on('exit', (code) => {
    console.log(`[SrtOutput:${outputRow.output_id}] gst-launch exited (code=${code})`);
    if (sessions.get(outputRow.output_id)?.process === proc) sessions.delete(outputRow.output_id);
  });

  sessions.set(outputRow.output_id, { process: proc, videoTransport, audioTransport, videoConsumer, audioConsumer });

  // Resume only after gst-launch is spawned (udpsrc up), same margin of
  // safety hls-manager.js/program-audio-mixer.js already use, to avoid
  // mediasoup pushing the first few RTP packets into a socket nobody is
  // listening on yet.
  await videoConsumer.resume();
  if (audioConsumer) await audioConsumer.resume();

  console.log(`[SrtOutput] ${outputRow.output_id}: started (${outputRow.mode}) ${_srtUriForLog(outputRow)}` +
    `${outputRow.srt_streamid ? ' streamid=***' : ''} ` +
    `<- video=${videoPort}${audioPort ? ` audio=${audioPort}` : ''} (${isHevc ? 'h265' : 'h264'})`);
}

/** Stop SRT output for `outputId` (no-op if not running). */
function stopOutput(outputId) {
  const s = sessions.get(outputId);
  if (!s) return;
  sessions.delete(outputId);
  try { s.process.kill('SIGTERM'); } catch (_) {}
  try { s.videoConsumer?.close(); } catch (_) {}
  try { s.audioConsumer?.close(); } catch (_) {}
  try { s.videoTransport?.close(); } catch (_) {}
  try { s.audioTransport?.close(); } catch (_) {}
  console.log(`[SrtOutput] ${outputId}: stopped`);
}

function isRunning(outputId) {
  return sessions.has(outputId);
}

function stopAll() {
  for (const outputId of [...sessions.keys()]) stopOutput(outputId);
}

module.exports = { startOutput, stopOutput, isRunning, stopAll };
