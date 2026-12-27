/**
 * SRT Ingest Manager
 *
 * Receives external SRT contribution streams (already encoded H.264/H.265 +
 * AAC inside MPEG-TS -- e.g. a field/contribution encoder), demuxes them,
 * and re-publishes them into mediasoup exactly like installer/tools/
 * publish.js does from the desktop Publisher app: video is forwarded
 * WITHOUT re-encoding (passthrough remux, same technique hls-manager.js
 * already uses for its own H.264 passthrough), audio is decoded and
 * re-encoded to Opus (mediasoup's router only accepts Opus audio, see
 * ../mediasoup-config.js -- there is no way to avoid this transcode).
 *
 * Supports both SRT 'listener' (a remote encoder dials IN to this server --
 * the common case for field contribution) and 'caller' (this server dials
 * OUT to a remote SRT source) modes, each configured per row in the
 * `srt_inputs` DB table (see services/database.js).
 *
 * The resulting Producers are indistinguishable, to the rest of the system
 * (QC, HLS, clip recording, program audio mixing, viewers), from ones
 * published by the desktop Publisher app -- this module just calls the same
 * mediasoup-manager.js primitives (createPlainTransport/publishStream/
 * unpublishStream) that the WS 'createPlainTransport'/'produce' handshake
 * already uses, with hand-built rtpParameters mirroring tools/publish.js's
 * own conventions exactly (same payload types/ssrcs).
 */

const { spawn } = require('child_process');
const ms = require('./mediasoup-manager');

// Mirrors tools/publish.js's own reconnect backoff schedule -- used for
// BOTH modes: a caller retrying a remote source that may not be up yet, and
// a listener whose connected encoder dropped and needs to start listening
// again (a tight instant-respawn loop is avoided in case something more
// fundamental is broken, e.g. the listen port is unavailable).
const RECONNECT_BACKOFFS_MS = [1000, 2000, 5000, 10000, 15000, 30000];

// streamId -> { row, process, stopped, reconnectTimer, attempt, videoPort, audioPort, dataFlowing }
const sessions = new Map();

// gst-launch's -v flag installs a notify::caps probe on every pad in the
// pipeline and prints "<element path>: caps = <caps>" the moment a pad's
// caps become known. Matching the UDPSINK's sink pad (rather than trying to
// catch tsdemux's own dynamic pad, whose debug path turned out to NOT
// reliably appear in practice -- confirmed against real production logs)
// is a more robust "data really made it all the way through the pipeline"
// signal: it only gets set once real MPEG-TS data has been demuxed,
// decoded/passed-through, re-packetized as RTP, and reached the final
// sink -- unlike the pipeline merely reaching PLAYING (which happens for a
// live SRT source regardless of whether anything is really connected on
// the other end). This is used instead of just "a gst-launch process is
// currently running" (see getStatus()).
const TS_DATA_REGEX = /GstUDPSink:udpsink\d*\.GstPad:sink: caps = application\/x-rtp/;

// Matches the "rms=(GValueArray)< -18.8, -19.4 >" field GStreamer's `level`
// element posts in its periodic bus messages (printed to stdout by
// gst-launch's `-m` flag, see _spawnGst's `alevel` element below) -- one
// value per channel (stereo = 2). Confirmed against real production output
// (gst-launch prints the array as "(GValueArray)< v1, v2 >", NOT the
// "(double){ v1, v2 }" shorthand gst-launch -v uses for caps/other
// structures elsewhere). This is how the admin panel's ambient VU meter
// (see mediasoup-manager.js's reportAmbientLevel/'ambientLevel' event)
// actually gets real numbers for an SRT-origin stream: mediasoup's own
// AudioLevelObserver (see _trackAmbientLevel there) can NEVER do this on its
// own, because it reads level from the 'ssrc-audio-level' RTP header
// extension, which only real WebRTC senders (browsers) add automatically --
// the RTP stream gst-launch produces here never includes it, so mediasoup
// has no way to compute a level for it on its own.
const LEVEL_RMS_REGEX = /rms=\(GValueArray\)<([^>]*)>/;

function videoRtpParameters(videoCodec) {
  if (videoCodec === 'h265') {
    // Matches mediasoup-config.js's single H.265 profile entry and
    // tools/publish.js's own HEVC RTP parameters exactly.
    return {
      codecs: [{
        mimeType: 'video/H265', payloadType: 102, clockRate: 90000,
        parameters: { 'profile-id': 1, 'tier-flag': 0, 'level-id': 93, 'tx-mode': 'SRST' },
      }],
      encodings: [{ ssrc: 1111 }],
    };
  }
  // Baseline 3.1 (42e01f) -- the most widely compatible of mediasoup-config.js's
  // three registered H.264 profiles; matches tools/publish.js's software x264enc default.
  return {
    codecs: [{
      mimeType: 'video/H264', payloadType: 101, clockRate: 90000,
      parameters: { 'packetization-mode': 1, 'profile-level-id': '42e01f', 'level-asymmetry-allowed': 1 },
    }],
    encodings: [{ ssrc: 1111 }],
  };
}

const AUDIO_RTP_PARAMETERS = {
  codecs: [{
    mimeType: 'audio/opus', payloadType: 100, clockRate: 48000, channels: 2,
    parameters: { stereo: 1, 'sprop-stereo': 1 },
  }],
  encodings: [{ ssrc: 2222 }],
};

function _srtUri(row) {
  const base = row.mode === 'caller'
    ? `srt://${row.remote_host}:${row.remote_port}?mode=caller`
    : `srt://0.0.0.0:${row.listen_port}?mode=listener`;
  // AES encryption (see database.js's srt_inputs.passphrase/pbkeylen):
  // SRT requires BOTH sides of the connection to use the same passphrase
  // (and, for best interop, the same key length) -- this must match
  // whatever the remote encoder is configured with.
  if (!row.passphrase) return base;
  return `${base}&passphrase=${encodeURIComponent(row.passphrase)}&pbkeylen=${row.pbkeylen || 16}`;
}

// Same as _srtUri but with the passphrase redacted -- NEVER log the real
// value (this ends up in docker logs / log aggregators, a much more
// durable leak than the gst-launch argv itself, which only a process on
// this same host/container could ever inspect in the first place).
function _srtUriForLog(row) {
  return row.passphrase ? _srtUri(row).replace(row.passphrase, '***') : _srtUri(row);
}

// Deliberately NOT folded into _srtUri's query string (see database.js's
// srt_streamid column comment): some distribution services (e.g. the
// Haivision "Access Control" convention this was built for) require a
// streamid value starting with '#!::' and containing raw ':'/','
// characters, which collides with URI syntax -- '#' starts the URI
// fragment, not the query, per RFC 3986 -- and percent-encoding it instead
// is unreliable in practice (libsrt/GStreamer's own uri parser historically
// did NOT decode pct-encoded query values, see Haivision/srt#1173/#1871).
// GStreamer's srtsrc/srtsink elements expose 'streamid' as its OWN element
// property for exactly this reason (confirmed against gst-plugins-bad's
// gstsrtobject.c and real-world pipelines, e.g. Gcore's own ingest docs) --
// passed here as a separate gst-launch argv token, so spawn() hands it to
// gst-launch verbatim with no shell/URI involved, meaning no encoding of
// any kind is needed or wanted.
function _srtStreamIdArgs(row) {
  return row.srt_streamid ? [`streamid=${row.srt_streamid}`] : [];
}

function _spawnGst(session) {
  if (session.stopped) return;
  const row = session.row;
  const streamId = row.stream_id;

  const videoChain = row.video_codec === 'h265'
    ? ['h265parse', 'config-interval=-1', '!', 'rtph265pay', 'pt=102', 'ssrc=1111']
    : ['h264parse', 'config-interval=-1', '!', 'rtph264pay', 'pt=101', 'ssrc=1111'];

  // `demux.` with no pad name (twice, once per branch) is the standard
  // gst-launch idiom for a demuxer's dynamic ("Sometimes") pads: each
  // newly-added pad gets linked to whichever `demux.` reference's
  // downstream chain actually accepts its caps (video -> the parse/pay
  // chain, audio -> decodebin) -- this works regardless of tsdemux's exact
  // pad-naming scheme (PID-based, varies by GStreamer version), unlike
  // hardcoding e.g. "video_0"/"audio_0".
  const args = [
    '-v', '-m', 'srtsrc', `uri=${_srtUri(row)}`, `latency=${row.latency_ms || 200}`,
    ..._srtStreamIdArgs(row),
    '!', 'tsdemux', 'name=demux',
    'demux.', '!', 'queue', '!', ...videoChain,
    '!', 'udpsink', 'host=127.0.0.1', `port=${session.videoPort}`, 'sync=false', 'async=false',
    'demux.', '!', 'queue', '!', 'decodebin',
    '!', 'audioconvert', '!', 'audioresample', '!', 'audio/x-raw,rate=48000,channels=2',
    // `-m` (added above) makes gst-launch print every bus message, including
    // this element's periodic "level" messages (see LEVEL_RMS_REGEX) -- the
    // ONLY source of a real ambient level reading for this stream (see that
    // regex's own comment). Pure pass-through, no effect on the actual
    // audio. 200ms matches the cadence of the existing PGM/admin VU meters.
    '!', 'level', 'name=alevel', 'interval=200000000',
    '!', 'opusenc', 'bitrate=128000',
    '!', 'rtpopuspay', 'pt=100', 'ssrc=2222',
    '!', 'udpsink', 'host=127.0.0.1', `port=${session.audioPort}`, 'sync=false', 'async=false',
  ];

  const proc = spawn('gst-launch-1.0', args, { stdio: ['ignore', 'pipe', 'pipe'] });
  session.process = proc;
  session.dataFlowing = false; // reset on every (re)spawn -- a new process hasn't proven itself yet
  const onOutput = (d) => {
    const text = d.toString();
    // Ambient level messages fire every 200ms per stream -- report them but
    // deliberately skip the generic console.log below for these specific
    // lines, otherwise 8 concurrent SRT inputs alone would write ~40
    // lines/sec of pure level-meter noise into the production logs.
    const levelMatch = LEVEL_RMS_REGEX.exec(text);
    if (levelMatch) {
      const values = levelMatch[1].split(',').map((v) => parseFloat(v.trim())).filter(Number.isFinite);
      if (values.length) {
        const avgDb = values.reduce((a, b) => a + b, 0) / values.length;
        ms.reportAmbientLevel(streamId, avgDb);
      }
      return;
    }
    console.log(`[SrtIngest:${streamId}] ${text.trim()}`);
    if (!session.dataFlowing && TS_DATA_REGEX.test(text)) {
      session.dataFlowing = true;
      // BUGFIX: this used to be reset in _connectAndSpawn right after the
      // LOCAL mediasoup resources (PlainTransports/Producers) were created,
      // which succeeds instantly regardless of whether the SRT connection to
      // a remote source (e.g. a caller-mode input dialing an unreachable/
      // down host) ever actually completes. That made the backoff schedule
      // (RECONNECT_BACKOFFS_MS) completely ineffective whenever the remote
      // end was down: gst-launch would fail/exit quickly, but the NEXT
      // reconnect attempt's local setup would immediately zero the counter
      // again before gst-launch even tried the real handshake, so it kept
      // retrying at the ~1s floor forever instead of backing off to 30s.
      // Observed in production: this drove a tight create/destroy loop of
      // mediasoup PlainTransports (and, for streams with program audio
      // mixing on, repeated program-audio-mixer.py spawns) for ~20 minutes
      // straight, which leaked/overloaded the mediasoup-worker process
      // (1.4GB+ RSS, pegged CPU) until it stopped responding to new
      // createPlainTransport calls entirely. Resetting here instead --
      // only once real MPEG-TS data has actually been demuxed -- means a
      // truly dead remote source now properly backs off up to 30s between
      // attempts, same as a listener-mode input whose port never gets dialed.
      session.attempt = 0;
      console.log(`[SrtIngest:${streamId}] data flowing (TS demuxed successfully)`);
    }
  };
  proc.stdout.on('data', onOutput);
  proc.stderr.on('data', onOutput);
  proc.on('exit', (code) => {
    if (session.process !== proc) return; // superseded by a newer spawn already
    session.process = null;
    if (session.stopped) return;
    console.log(`[SrtIngest:${streamId}] gst-launch exited (code=${code})`);
    _scheduleReconnect(session);
  });

  console.log(`[SrtIngest:${streamId}] started (${row.mode}) ${_srtUriForLog(row)}` +
    `${row.srt_streamid ? ' streamid=***' : ''} -> video=${session.videoPort} audio=${session.audioPort}`);
}

// Creates fresh PlainTransports + Producers (video then audio, BOTH created
// before either is published -- mediasoup-manager.js's createPlainTransport
// auto-unpublishes any EXISTING stream on this streamId the moment
// publishStream() has already registered one, so publishing the first kind
// before creating the second transport would wipe the first one out; see
// ws/signaling.js's own 'createPlainTransport' handshake for the same
// ordering requirement) and spawns gst-launch against the new ports. Used
// both for the initial start and every reconnect -- a lost SRT connection
// means stale Producers, so each (re)connect gets entirely new ones, same
// full-reconnect convention as tools/publish.js's own retry loop.
async function _connectAndSpawn(session) {
  if (session.stopped) return;
  const row = session.row;
  const streamId = row.stream_id;

  const videoResult = await ms.createPlainTransport(streamId);
  const audioResult = await ms.createPlainTransport(streamId);
  if (session.stopped) return; // stopInput() raced us during the awaits above

  await ms.publishStream(streamId, {
    transport: videoResult.transport, kind: 'video',
    rtpParameters: videoRtpParameters(row.video_codec),
    metadata: { streamName: row.stream_name, srtInput: true },
  });
  // SRT-origin streams never go through ws/signaling.js's own
  // 'createPlainTransport' WS handshake (that's exclusively for camera/
  // WebRTC publishers) -- without this, GET /api/streams/:id/link (and its
  // HLS equivalent) 404 FOREVER with "Stream has never published yet" for
  // every SRT input, even while it's genuinely live, since no guest/HLS key
  // was ever generated for it. See ensureStreamLinkKeys's own docs.
  // Idempotent: safe to call on every (re)connect, same "the SAME link
  // keeps working" guarantee as a camera stream's guest link.
  require('../ws/signaling').ensureStreamLinkKeys(streamId);
  await ms.publishStream(streamId, {
    transport: audioResult.transport, kind: 'audio',
    rtpParameters: AUDIO_RTP_PARAMETERS,
    metadata: { streamName: row.stream_name, srtInput: true },
  });

  session.videoPort = videoResult.port;
  session.audioPort = audioResult.port;
  // NOT session.attempt = 0 here -- see the onOutput/dataFlowing comment in
  // _spawnGst for why resetting the backoff counter this early (right after
  // local mediasoup resource creation, before gst-launch even attempts the
  // real SRT handshake) defeats the whole point of backing off.
  _spawnGst(session);
}

function _scheduleReconnect(session) {
  if (session.stopped) return;
  const delay = RECONNECT_BACKOFFS_MS[Math.min(session.attempt, RECONNECT_BACKOFFS_MS.length - 1)];
  session.attempt++;
  const streamId = session.row.stream_id;
  console.log(`[SrtIngest:${streamId}] reconnecting in ${delay}ms (attempt ${session.attempt})...`);
  session.reconnectTimer = setTimeout(() => {
    session.reconnectTimer = null;
    _connectAndSpawn(session).catch((err) =>
      console.error(`[SrtIngest:${streamId}] reconnect failed: ${err.message}`));
  }, delay);
}

/** Starts (or restarts, if already running) the SRT input described by
 * `row` (a row from db.getSrtInputs()/getSrtInputById()). */
async function startInput(row) {
  stopInput(row.stream_id); // idempotent: replace any previous session cleanly
  const session = {
    row, process: null, stopped: false, reconnectTimer: null, attempt: 0,
    videoPort: null, audioPort: null, dataFlowing: false,
  };
  sessions.set(row.stream_id, session);
  await _connectAndSpawn(session);
  return session;
}

/** Stops the SRT input for `streamId` (no-op if not running) and unpublishes
 * its stream -- same cleanup every other stream origin gets on stop. */
function stopInput(streamId) {
  const session = sessions.get(streamId);
  if (!session) return;
  session.stopped = true;
  sessions.delete(streamId);
  clearTimeout(session.reconnectTimer);
  if (session.process) {
    try { session.process.kill('SIGTERM'); } catch (_) {}
  }
  ms.unpublishStream(streamId);
  console.log(`[SrtIngest:${streamId}] stopped`);
}

function isRunning(streamId) {
  return sessions.has(streamId);
}

function getStatus(streamId) {
  const session = sessions.get(streamId);
  if (!session) return { running: false };
  return {
    running: true,
    mode: session.row.mode,
    // true only once real MPEG-TS data has actually been demuxed -- NOT
    // merely "a gst-launch process is currently alive" (that's true the
    // instant it's spawned, well before any SRT handshake completes, and
    // stays true even if the remote end never connects at all).
    connected: !!session.process && session.dataFlowing,
    reconnectAttempt: session.attempt,
  };
}

function stopAll() {
  for (const streamId of [...sessions.keys()]) stopInput(streamId);
}

module.exports = { startInput, stopInput, isRunning, getStatus, stopAll };
