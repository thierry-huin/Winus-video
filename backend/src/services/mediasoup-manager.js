const mediasoup = require('mediasoup');
const { EventEmitter } = require('events');
const msConfig = require('../mediasoup-config');
const hlsManager = require('./hls-manager');
const clipRecorder = require('./clip-recorder');
const programAudioMixer = require('./program-audio-mixer');
const srtOutputManager = require('./srt-output-manager');
const qcPreviewManager = require('./qc-preview-manager');

// Emits 'returnProducerChanged' ({ streamId, kind, slot? }) whenever the active PGM/Talkback
// producer for a stream changes (new producer, or the previous one closed). The publisher
// (tools/publish.js) listens for this (relayed via signaling.js) to (re)consume it.
// Also emits 'pgmSlotsChanged' ({ streamId }) whenever a PGM slot is taken/freed (for admin
// UIs) and 'pgmLevels' ({ streamId, levels }) periodically with per-slot audio levels.
const events = new EventEmitter();

let workers = [];
let workerIdx = 0;
let router = null;

// Active streams: streamId -> { producer, plainTransport, audioProducer, audioTransport, metadata }
const streams = new Map();
// Streams whose owning publisher has ticked the "HLS" checkbox (see
// setHlsEnabled) -- kept SEPARATE from the `streams` map (which gets wiped
// on every unpublish/republish) so the desired state survives a
// stop/republish cycle, e.g. an operator briefly restarting their channel:
// the HLS output comes back on its own against the new Producer, same as
// the guest link "just keeps working" across reconnects.
const hlsWanted = new Set();
// Streams with an open QC session actively monitoring them (see
// setClipRecordingEnabled, called from index.js's QC session open/close
// routes) -- same "desired state survives stop/republish" rationale as
// hlsWanted above: a QC operator's open session should keep its incident
// clip buffer alive across a publisher reconnect, not just the initial start.
const clipWanted = new Set();
// Streams with server-side PGM+ambient program-audio mixing enabled (see
// setProgramAudioMixEnabled) -- same "desired state survives stop/republish"
// rationale as hlsWanted/clipWanted above.
const programAudioMixWanted = new Set();
// SRT program outputs (see services/srt-output-manager.js): outputId -> the
// full srt_outputs DB row (see services/database.js). Same "desired state
// survives stop/republish" rationale as hlsWanted/clipWanted/
// programAudioMixWanted above -- an output's SOURCE stream going down and
// coming back (or toggling program audio mixing, which replaces which
// Producer is 'public') must bring the output back against the new
// Producer(s), not leave it silently stuck on now-closed ones.
const srtOutputsWanted = new Map();
// Reverse index streamId -> Set<outputId>, so publishStream()'s auto-restart
// (and the program-audio-mix restart path) can cheaply find which outputs
// need reconnecting whenever a given SOURCE stream's Producers change,
// without scanning every entry in srtOutputsWanted.
const srtOutputsBySource = new Map();
// QC Editorial's low-bitrate monitor preview (see qc-preview-manager.js):
// unlike hlsWanted/clipWanted/programAudioMixWanted above (explicit on/off
// toggles), this feature's own "desired state" IS its set of current
// viewers -- streamId -> Set<peerId> of QC clients with that stream
// currently picked into a grid cell (see subscribeQcPreview/
// unsubscribeQcPreview below). A pipeline runs iff its Set is non-empty.
const qcPreviewRefs = new Map();
// streamId -> debounce/grace timer (see unsubscribeQcPreview's grace-period
// teardown, to avoid start/stop thrashing when an operator flips through
// feeds or multiple QC clients briefly overlap on the same stream).
const qcPreviewStopTimers = new Map();
const QC_PREVIEW_STOP_GRACE_MS = 20000;
// Viewer peers: peerId -> { recvTransport, consumers: Map<consumerId, consumer>, rtpCapabilities }
const peers = new Map();

// Up to this many PGM (Mic) speakers can be live at once per stream -- unlike
// Talkback (still single-speaker, "last one wins"), PGM supports several
// simultaneous commentators, each in their own numbered slot so the admin
// panel can show/adjust them individually.
const PGM_MAX_SLOTS = 3;

// Server-side level metering for PGM speakers (see setPgmSlotVolume/getActiveStreams's
// pgmSlots): lets the admin panel show a VU meter per active speaker WITHOUT routing
// their audio to the admin's browser -- mediasoup measures RTP audio level directly.
let audioLevelObserver = null;
const pgmLevelMeta = new Map(); // producerId -> { streamId, slot }
// Same technique, for the stream's "ambient" audio (its plain audio
// Producer BEFORE any program-audio mixing -- see _trackAmbientLevel below):
// lets the admin panel show a VU meter for the ambient source too, next to
// the PGM ones, again without routing any audio to the browser.
const ambientLevelMeta = new Map(); // producerId -> streamId

// ======================== INIT ========================

async function init() {
  for (let i = 0; i < msConfig.numWorkers; i++) {
    const worker = await mediasoup.createWorker(msConfig.worker);
    worker.on('died', () => {
      console.error(`[mediasoup] Worker ${worker.pid} died! Restarting...`);
      setTimeout(() => process.exit(1), 2000);
    });
    workers.push(worker);
    console.log(`[mediasoup] Worker pid=${worker.pid}`);
  }
  const worker = workers[0];
  router = await worker.createRouter({ mediaCodecs: msConfig.router.mediaCodecs });
  console.log(`[mediasoup] Router id=${router.id}`);

  audioLevelObserver = await router.createAudioLevelObserver({
    maxEntries: 30, // generous ceiling: a handful of concurrently-live streams x up to 3 pgm slots each
    threshold: -80,
    interval: 200,
  });
  audioLevelObserver.on('volumes', (volumes) => {
    const byStream = new Map(); // streamId -> Array(PGM_MAX_SLOTS) of dBov|null
    for (const { producer, volume } of volumes) {
      const pgmMeta = pgmLevelMeta.get(producer.id);
      if (pgmMeta) {
        if (!byStream.has(pgmMeta.streamId)) byStream.set(pgmMeta.streamId, new Array(PGM_MAX_SLOTS).fill(null));
        byStream.get(pgmMeta.streamId)[pgmMeta.slot] = volume;
        continue;
      }
      // Not a PGM speaker -- check if it's a tracked ambient Producer instead
      // (see _trackAmbientLevel) and emit its own, separate event for it.
      const ambientStreamId = ambientLevelMeta.get(producer.id);
      if (ambientStreamId) {
        events.emit('ambientLevel', { streamId: ambientStreamId, level: volume });
      }
    }
    for (const [streamId, levels] of byStream) {
      events.emit('pgmLevels', { streamId, levels });
    }
  });
}

function getRouter() { return router; }
function getRouterRtpCapabilities() { return router.rtpCapabilities; }

// ======================== PLAIN TRANSPORT (GStreamer ingest) ========================

async function createPlainTransport(streamId) {
  // Close any existing stream on this channel first
  if (streams.has(streamId)) {
    console.log(`[mediasoup] Cleaning up existing stream: ${streamId}`);
    unpublishStream(streamId);
  }

  const announcedIps = (process.env.MEDIASOUP_ANNOUNCED_IPS || '127.0.0.1')
    .split(',').map(s => s.trim()).filter(Boolean);

  const transport = await router.createPlainTransport({
    listenInfo: { protocol: 'udp', ip: '0.0.0.0', announcedAddress: announcedIps[0] },
    rtcpMux: false,
    comedia: true, // auto-detect remote IP/port from first RTP packet
  });

  const rtpPort = transport.tuple.localPort;

  console.log(`[mediasoup] PlainTransport created: stream=${streamId} rtp=${rtpPort}`);

  return {
    transport,
    ip: transport.tuple.localIp,
    port: rtpPort,
    rtcpPort: transport.rtcpTuple?.localPort,
  };
}

const RETURN_KINDS = ['pgm', 'talkback'];

async function publishStream(streamId, { transport, kind, rtpParameters, metadata }) {
  const producer = await transport.produce({ kind, rtpParameters });
  producer.on('transportclose', () => {
    console.log(`[mediasoup] Producer transport closed: stream=${streamId} kind=${kind}`);
  });

  const existing = streams.get(streamId) || {};
  if (kind === 'audio') {
    existing.audioProducer = producer;
    existing.audioTransport = transport;
    _trackAmbientLevel(streamId, producer);
  } else {
    existing.producer = producer;
    existing.plainTransport = transport;
  }
  existing.metadata = { ...(existing.metadata || {}), ...(metadata || {}) };
  existing.kind = existing.producer ? 'video' : kind;
  streams.set(streamId, existing);

  console.log(`[mediasoup] Stream published: stream=${streamId} kind=${kind} ` +
    `producer=${producer.id}`);

  // The video producer just (re)appeared -- if this stream's publisher had
  // HLS enabled before (e.g. it was toggled on, then the operator did a
  // plain Stop/Play cycle, which gets a brand new Producer), transparently
  // restart HLS against the new Producer instead of leaving it silently
  // stopped until someone re-ticks the checkbox. A restart of just the
  // video ENCODER (the \u23f1 clock-overlay button) never hits this path at
  // all -- it reuses the same local RTP port/Producer, see publish.js.
  //
  // Also retrigger on the AUDIO producer (re)appearing, not just video:
  // publish.js creates the video and audio Producers as two separate calls,
  // with no guaranteed ordering/timing between them. If HLS was enabled
  // from the start (HLS_ENABLED=1) and the video Producer happens to land
  // first, the auto-restart above used to fire with `stream.audioProducer`
  // still unset, permanently starting that HLS session video-only -- there
  // was no later trigger to pick up audio once it showed up.
  if (hlsWanted.has(streamId) && existing.producer && (kind === 'video' || kind === 'audio')) {
    _scheduleHlsRestart(streamId);
  }

  // Same auto-restart rationale as HLS above, for the QC incident clip
  // rolling buffer (see clip-recorder.js): if a QC session was open on this
  // stream before a publisher stop/republish cycle, transparently bring the
  // buffer back against the new Producer instead of leaving it silently
  // stopped (which would otherwise mean incidents marked right after a
  // reconnect get no clip at all).
  if (clipWanted.has(streamId) && existing.producer && (kind === 'video' || kind === 'audio')) {
    _scheduleClipRestart(streamId);
  }

  // Same auto-restart rationale as HLS/clips above, for server-side program
  // audio mixing (see program-audio-mixer.js): if this stream's audio
  // Producer just got replaced (publisher stop/republish, or an SRT input
  // reconnecting), rebuild the mix against the NEW ambient Producer instead
  // of leaving the mixed output silently stuck on the old (now-closed) one.
  // Only ever triggered by an AUDIO producer arriving (mixing has nothing to
  // do with the video producer).
  if (programAudioMixWanted.has(streamId) && kind === 'audio') {
    _scheduleProgramAudioMixRestart(streamId);
  }

  // Same auto-restart rationale as HLS/clips/mix above, for any SRT program
  // output configured to read FROM this stream (see srt-output-manager.js):
  // its Producers just got replaced, so any output currently sending them
  // needs to reconnect against the new ones instead of being left silently
  // stuck on the old (now-closed) pair.
  if (srtOutputsBySource.has(streamId) && existing.producer && (kind === 'video' || kind === 'audio')) {
    for (const outputId of srtOutputsBySource.get(streamId)) _scheduleSrtOutputRestart(outputId);
  }

  // Same auto-restart rationale as above, for QC Editorial's low-bitrate
  // monitor preview (see qc-preview-manager.js): if at least one QC client
  // currently has this stream picked into a grid cell (qcPreviewRefs is
  // non-empty), transparently bring the preview pipeline back against the
  // new Producer instead of leaving the operator's cell silently frozen.
  if ((qcPreviewRefs.get(streamId)?.size || 0) > 0 && existing.producer && (kind === 'video' || kind === 'audio')) {
    _scheduleQcPreviewRestart(streamId);
  }

  return { producerId: producer.id };
}

// Adds `producer` (a stream's plain/ambient audio Producer, BEFORE any
// program-audio mixing swaps stream.audioProducer to a mixed one -- see
// setProgramAudioMixEnabled) to the shared audioLevelObserver so the admin
// panel can show a VU meter for the ambient source, same technique as PGM's
// own pgmLevelMeta (see init()'s 'volumes' handler). Safe to call on every
// (re)publish: mediasoup already removes a closed Producer from every
// RtpObserver on its own (see the PGM 'close' handler's own comment on
// this), so the only thing this needs to clean up itself is the metadata
// map entry.
function _trackAmbientLevel(streamId, producer) {
  ambientLevelMeta.set(producer.id, streamId);
  if (audioLevelObserver) {
    audioLevelObserver.addProducer({ producerId: producer.id }).catch(() => {});
  }
  producer.observer.on('close', () => {
    ambientLevelMeta.delete(producer.id);
  });
}

/** Called by srt-ingest-manager.js (see its own LEVEL_RMS_REGEX docs) with a
 * real ambient-audio RMS reading (dBFS) for `streamId`, parsed directly out
 * of a GStreamer `level` element in that stream's ingest pipeline. This is
 * the only mechanism that actually works for an SRT-origin stream's ambient
 * VU meter: _trackAmbientLevel/audioLevelObserver above relies on the
 * 'ssrc-audio-level' RTP header extension, which only a real WebRTC sender
 * (a browser) adds automatically -- the hand-built RTP stream gst-launch
 * produces here never includes it, so mediasoup has no way to compute a
 * level for it on its own, no matter how loud the audio actually is.
 * Shares the exact same 'ambientLevel' event (and payload shape) as that
 * other path, so signaling.js's relay and web/viewer.js's handler need no
 * changes at all -- only the SOURCE of truth changes. */
function reportAmbientLevel(streamId, level) {
  events.emit('ambientLevel', { streamId, level });
}

// streamId -> debounce timer (see _scheduleHlsRestart).
const hlsRestartTimers = new Map();

// Debounces publishStream()'s auto-restart: video and audio Producers show
// up as two separate publishStream() calls a few tens of ms apart (per
// production logs). Calling _restartHlsFor() immediately on EACH one used
// to start a (real, if short-lived) video-only HLS session that got
// stop+restarted moments later once audio showed up -- which, even though
// hlssink2 continues the SAME playlist/segment numbering across that
// restart, still means a brand new gst-launch process (fresh PTS/PCR base,
// fresh MPEG-TS PAT/PMT) resumes writing into the middle of an existing,
// un-flagged playlist with no #EXT-X-DISCONTINUITY tag. Players that are
// stricter about timeline continuity than our own gst-discoverer spot
// check (which only validated a single segment in isolation) can choke on
// that -- consistent with the black frame on WebOS and VLC stopping dead
// that showed up only after the audio-race fix started making this
// restart happen on essentially every single stream start. Debouncing
// collapses the near-simultaneous video+audio arrivals into a SINGLE
// _restartHlsFor() call, so the common case now starts HLS exactly once,
// already with both tracks. For a genuinely video-only stream (e.g. no
// mic connected), 500ms is just a harmless fixed delay before that first
// (and only) start.
function _scheduleHlsRestart(streamId) {
  clearTimeout(hlsRestartTimers.get(streamId));
  hlsRestartTimers.set(streamId, setTimeout(() => {
    hlsRestartTimers.delete(streamId);
    _restartHlsFor(streamId).catch((err) =>
      console.error(`[HLS] ${streamId}: auto-restart failed: ${err.message}`));
  }, 500));
}

async function _restartHlsFor(streamId) {
  const stream = streams.get(streamId);
  if (!stream?.producer) return;
  const key = require('../ws/signaling').getStreamHlsLink(streamId);
  if (!key) return; // shouldn't happen (key is created alongside the guest key), but be safe
  await hlsManager.startHls(streamId, router, stream.producer, stream.audioProducer, key);
}

// streamId -> debounce timer (see _scheduleClipRestart) -- same debouncing
// rationale as hlsRestartTimers above (video/audio Producers land as two
// separate publishStream() calls a few tens of ms apart).
const clipRestartTimers = new Map();

function _scheduleClipRestart(streamId) {
  clearTimeout(clipRestartTimers.get(streamId));
  clipRestartTimers.set(streamId, setTimeout(() => {
    clipRestartTimers.delete(streamId);
    _restartClipFor(streamId).catch((err) =>
      console.error(`[ClipRecorder] ${streamId}: auto-restart failed: ${err.message}`));
  }, 500));
}

async function _restartClipFor(streamId) {
  const stream = streams.get(streamId);
  if (!stream?.producer) return;
  await clipRecorder.startClipRecording(streamId, router, stream.producer, stream.audioProducer);
}

// streamId -> debounce timer (see _scheduleProgramAudioMixRestart) -- same
// debouncing rationale as hlsRestartTimers/clipRestartTimers above.
const programAudioMixRestartTimers = new Map();

function _scheduleProgramAudioMixRestart(streamId) {
  clearTimeout(programAudioMixRestartTimers.get(streamId));
  programAudioMixRestartTimers.set(streamId, setTimeout(() => {
    programAudioMixRestartTimers.delete(streamId);
    _restartProgramAudioMixFor(streamId).catch((err) =>
      console.error(`[ProgramAudioMixer] ${streamId}: auto-restart failed: ${err.message}`));
  }, 500));
}

async function _restartProgramAudioMixFor(streamId) {
  const stream = streams.get(streamId);
  // stream.audioProducer here is the FRESH (post-republish) ambient
  // Producer -- publishStream() just set it before calling us, and mixing
  // was never actually swapped onto it yet (the old mix, if any, already
  // died along with its now-closed ambient input). Mirrors startMix's own
  // "caller keeps the ambient Producer referenced" contract.
  if (!stream?.audioProducer || stream.audioProducer.closed) return;
  await programAudioMixer.startMix(streamId, router, stream.audioProducer, (outputProducer) => {
    stream.ambientAudioProducer = stream.audioProducer;
    stream.audioProducer = outputProducer;
  });
  _syncProgramAudioMixerSlots(streamId);
  _restartSrtOutputsForSource(streamId);
}

// streamId -> debounce timer (see _scheduleSrtOutputRestart) -- same
// debouncing rationale as hlsRestartTimers/clipRestartTimers above (though
// here it also covers the SOURCE stream's video/audio Producers landing
// separately on a fresh publish, same two-calls-a-few-ms-apart pattern).
const srtOutputRestartTimers = new Map();

function _scheduleSrtOutputRestart(outputId) {
  clearTimeout(srtOutputRestartTimers.get(outputId));
  srtOutputRestartTimers.set(outputId, setTimeout(() => {
    srtOutputRestartTimers.delete(outputId);
    _restartSrtOutputFor(outputId).catch((err) =>
      console.error(`[SrtOutput] ${outputId}: auto-restart failed: ${err.message}`));
  }, 500));
}

async function _restartSrtOutputFor(outputId) {
  const row = srtOutputsWanted.get(outputId);
  if (!row) return;
  const stream = streams.get(row.source_stream_id);
  if (!stream?.producer || stream.producer.closed) return;
  await srtOutputManager.startOutput(row, router, stream.producer, stream.audioProducer);
}

// Schedules a (debounced) restart for every SRT output currently configured
// to read FROM `streamId` -- called whenever that stream's PUBLIC audio
// Producer identity changes for a reason OTHER than a fresh
// publishStream() call (which already has its own hook): toggling program
// audio mixing on/off swaps stream.audioProducer between the plain ambient
// one and the mixed one, and any output already sending the old Producer
// needs to reconnect against whichever one is current now.
function _restartSrtOutputsForSource(streamId) {
  for (const outputId of srtOutputsBySource.get(streamId) || []) _scheduleSrtOutputRestart(outputId);
}

/** Starts (or restarts/reconfigures, if already running) the SRT output
 * described by `outputRow` (a row from db.getSrtOutputs()/getSrtOutputById()).
 * Registers it in `srtOutputsWanted`/`srtOutputsBySource` first, so the
 * desired state survives the source stream stopping/republishing or toggling
 * program audio mixing (see the auto-restart hooks above) -- same "desired
 * state survives republish" convention as hlsWanted/clipWanted/
 * programAudioMixWanted. Unlike those (ephemeral per-stream toggles),
 * `outputRow` is itself a persisted DB row (see index.js's /api/srt-outputs
 * routes), so THIS call is always explicit (create/edit/start), never
 * reacting to a Producer race -- safe to await the real start/failure
 * directly instead of going through the debounced scheduler. */
async function startSrtOutput(outputRow) {
  const previous = srtOutputsWanted.get(outputRow.output_id);
  if (previous && previous.source_stream_id !== outputRow.source_stream_id) {
    srtOutputsBySource.get(previous.source_stream_id)?.delete(outputRow.output_id);
  }
  srtOutputsWanted.set(outputRow.output_id, outputRow);
  if (!srtOutputsBySource.has(outputRow.source_stream_id)) {
    srtOutputsBySource.set(outputRow.source_stream_id, new Set());
  }
  srtOutputsBySource.get(outputRow.source_stream_id).add(outputRow.output_id);
  await _restartSrtOutputFor(outputRow.output_id);
}

/** Stops the SRT output for `outputId` (no-op if not running/registered) and
 * forgets it entirely (NOT the "desired state survives republish" pattern --
 * an explicit stop/delete really means stop, same as srt-ingest-manager.js's
 * own stopInput). */
function stopSrtOutput(outputId) {
  const row = srtOutputsWanted.get(outputId);
  srtOutputsWanted.delete(outputId);
  if (row) srtOutputsBySource.get(row.source_stream_id)?.delete(outputId);
  clearTimeout(srtOutputRestartTimers.get(outputId));
  srtOutputRestartTimers.delete(outputId);
  srtOutputManager.stopOutput(outputId);
}

// streamId -> debounce timer (see _scheduleQcPreviewRestart) -- same
// debouncing rationale as hlsRestartTimers/clipRestartTimers above.
const qcPreviewRestartTimers = new Map();

function _scheduleQcPreviewRestart(streamId) {
  clearTimeout(qcPreviewRestartTimers.get(streamId));
  qcPreviewRestartTimers.set(streamId, setTimeout(() => {
    qcPreviewRestartTimers.delete(streamId);
    _restartQcPreviewFor(streamId).catch((err) =>
      console.error(`[QcPreview] ${streamId}: auto-restart failed: ${err.message}`));
  }, 500));
}

async function _restartQcPreviewFor(streamId) {
  const stream = streams.get(streamId);
  if (!stream?.producer) return;
  await qcPreviewManager.startQcPreview(streamId, router, stream.producer, stream.audioProducer);
}

/** Called by the WS 'subscribeQcPreview' case (see ws/signaling.js) whenever
 * a QC Editorial client (web/qc.js) picks `streamId` into one of its grid
 * cells. Unlike hlsWanted/clipWanted/programAudioMixWanted (explicit on/off
 * toggles), this feature's own "desired state" IS its live set of viewers
 * (`qcPreviewRefs`) -- the pipeline starts the moment the first peer
 * subscribes and keeps running as long as at least one still is. Returns
 * the public playlist URL once the pipeline is confirmed running (starting
 * it first if this is the first subscriber, or reusing the already-running
 * one otherwise). */
async function subscribeQcPreview(peerId, streamId) {
  const stream = streams.get(streamId);
  if (!stream?.producer || stream.producer.closed) throw new Error(`Stream not found or not live: ${streamId}`);
  if (!qcPreviewRefs.has(streamId)) qcPreviewRefs.set(streamId, new Set());
  qcPreviewRefs.get(streamId).add(peerId);
  clearTimeout(qcPreviewStopTimers.get(streamId));
  qcPreviewStopTimers.delete(streamId);
  const playlistUrl = (qcPreviewManager.isRunning(streamId) && qcPreviewManager.getPlaylistUrl(streamId))
    || await qcPreviewManager.startQcPreview(streamId, router, stream.producer, stream.audioProducer);
  return { playlistUrl };
}

/** Called by the WS 'unsubscribeQcPreview' case (and by cleanupPeer below,
 * for a QC client that disconnects without explicitly unsubscribing first)
 * whenever `peerId` drops `streamId` from its grid. Once the LAST viewer is
 * gone, the pipeline is stopped after a short grace period (NOT
 * immediately) -- avoids start/stop thrashing when an operator quickly
 * flips through feeds, or when multiple QC clients briefly overlap on the
 * same stream. */
function unsubscribeQcPreview(peerId, streamId) {
  const refs = qcPreviewRefs.get(streamId);
  if (!refs) return;
  refs.delete(peerId);
  if (refs.size > 0) return;
  clearTimeout(qcPreviewStopTimers.get(streamId));
  qcPreviewStopTimers.set(streamId, setTimeout(() => {
    qcPreviewStopTimers.delete(streamId);
    if ((qcPreviewRefs.get(streamId)?.size || 0) === 0) qcPreviewManager.stopQcPreview(streamId);
  }, QC_PREVIEW_STOP_GRACE_MS));
}

/** Computes the currently active PGM slots for `streamId` (as
 * [{ slot, producer }], skipping empty/closed ones) and tells
 * program-audio-mixer.js to reconcile its live mix against them. No-op if
 * mixing isn't enabled for this stream. Called whenever a PGM slot
 * changes (see produceReturnAudio's 'pgmSlotsChanged' emit sites) AND right
 * after (re)starting the mix itself, so already-active speakers are picked
 * up immediately instead of waiting for the next slot change. */
function _syncProgramAudioMixerSlots(streamId) {
  if (!programAudioMixWanted.has(streamId)) return;
  const stream = streams.get(streamId);
  if (!stream) return;
  const slots = stream.returnProducers?.pgm;
  if (!Array.isArray(slots)) return;
  const activeSlots = [];
  slots.forEach((entry, slot) => {
    if (entry && !entry.producer.closed) activeSlots.push({ slot, producer: entry.producer });
  });
  programAudioMixer.syncPgmSlots(streamId, router, activeSlots);
}

/** Called by index.js when a QC session opens/closes (or on close-the-day/
 * delete) on `streamId`. Starts/stops the rolling incident-clip buffer (see
 * clip-recorder.js); the desired state is remembered in `clipWanted` so it
 * survives a stop/republish cycle (see publishStream's auto-restart above),
 * same as setHlsEnabled does for HLS. */
async function setClipRecordingEnabled(streamId, enabled) {
  if (enabled) {
    clipWanted.add(streamId);
    _scheduleClipRestart(streamId);
  } else {
    clipWanted.delete(streamId);
    clearTimeout(clipRestartTimers.get(streamId));
    clipRestartTimers.delete(streamId);
    clipRecorder.stopClipRecording(streamId);
  }
  return { streamId, clipRecordingEnabled: enabled };
}

/** Publisher-only toggle (see the "HLS" checkbox in installer/video_publisher.py
 * and the 'setHlsEnabled' WS case in signaling.js, which restricts this to the
 * OWNING publisher connection). Starts/stops the parallel HLS output for this
 * stream (see hls-manager.js); the desired state is remembered in `hlsWanted`
 * so it survives a stop/republish cycle (see publishStream's auto-restart
 * above). */
async function setHlsEnabled(streamId, enabled) {
  if (enabled) {
    hlsWanted.add(streamId);
    // Debounced (same as publishStream's auto-restart, see
    // _scheduleHlsRestart) rather than an immediate `await _restartHlsFor`:
    // publish.js calls this right at WS-connect time whenever HLS_ENABLED=1,
    // which typically lands BETWEEN the video and audio Producers being
    // published (confirmed in production logs: an immediate call here
    // fired a video-only HLS start ~46ms after the video Producer, racing
    // right past this exact debounce when audio arrived through the OTHER
    // call site a moment later). Without debouncing here too, this second
    // entry point into _restartHlsFor() reintroduces the same video-only
    // -then-restart mid-playlist discontinuity the debounce was meant to
    // eliminate.
    _scheduleHlsRestart(streamId);
  } else {
    hlsWanted.delete(streamId);
    hlsManager.stopHls(streamId);
  }
  return { streamId, hlsEnabled: enabled };
}

/** General-purpose toggle (any stream: camera-origin or SRT-origin, see
 * 'setProgramAudioMix' in ws/signaling.js, gated by canManageStream rather
 * than ws._streamId since an SRT-origin stream has no owning WS connection
 * at all). Mixes this stream's current ("ambient") audio with its live PGM
 * speakers into one Producer (see program-audio-mixer.js), replacing
 * `stream.audioProducer` with the mixed result -- every consumer of it
 * (viewers, QC, HLS, clip recording) keeps reading that same field
 * unmodified. Talkback is NEVER mixed in (stays private/IFB). Desired state
 * is remembered in `programAudioMixWanted` so it survives a stop/republish
 * cycle, same as hlsWanted/clipWanted. */
async function setProgramAudioMixEnabled(streamId, enabled) {
  const stream = streams.get(streamId);
  if (!stream) throw new Error(`Stream not found: ${streamId}`);
  if (enabled) {
    programAudioMixWanted.add(streamId);
    if (!programAudioMixer.isRunning(streamId)) {
      const ambient = stream.audioProducer;
      if (!ambient || ambient.closed) throw new Error('No hay audio todav\u00eda para mezclar en este stream');
      await programAudioMixer.startMix(streamId, router, ambient, (outputProducer) => {
        stream.ambientAudioProducer = ambient;
        stream.audioProducer = outputProducer;
      });
      _syncProgramAudioMixerSlots(streamId);
    }
  } else {
    programAudioMixWanted.delete(streamId);
    clearTimeout(programAudioMixRestartTimers.get(streamId));
    programAudioMixRestartTimers.delete(streamId);
    programAudioMixer.stopMix(streamId);
    // Restore the plain ambient Producer as the public one -- it was kept
    // alive (never closed) by startMix for exactly this purpose.
    if (stream.ambientAudioProducer && !stream.ambientAudioProducer.closed) {
      stream.audioProducer = stream.ambientAudioProducer;
    }
    delete stream.ambientAudioProducer;
  }
  // Either direction just swapped which Producer is stream.audioProducer --
  // any SRT output reading from this stream needs to reconnect against it.
  _restartSrtOutputsForSource(streamId);
  return { streamId, programAudioMixEnabled: enabled };
}

/** Admin-only: adjusts the ambient audio's own gain within the server-side
 * program audio mix (see program-audio-mixer.js/.py's "volume" element on
 * the ambient branch) -- independent of each PGM speaker's own per-slot
 * volume (setPgmSlotVolume above). Recorded on the stream regardless of
 * whether mixing is currently running (programAudioMixer.setAmbientVolume
 * remembers it too, see that module's own docs), so a value set while
 * mixing is off -- or before a stream reconnect tears the mixer process
 * down and a fresh one comes back up -- is still applied the moment mixing
 * (re)starts, instead of silently resetting to 100% every time. */
function setAmbientVolume(streamId, volume) {
  const stream = streams.get(streamId);
  if (!stream) throw new Error(`Stream not found: ${streamId}`);
  let v = Number(volume);
  if (!Number.isFinite(v)) v = 1;
  v = Math.max(0, Math.min(2, v));
  stream.ambientVolume = v;
  programAudioMixer.setAmbientVolume(streamId, v);
  return { streamId, ambientVolume: v };
}

function unpublishStream(streamId) {
  const stream = streams.get(streamId);
  if (!stream) return;
  // Cancel any pending debounced HLS (re)start scheduled by publishStream
  // above -- the Producers it would have used are about to be closed.
  clearTimeout(hlsRestartTimers.get(streamId));
  hlsRestartTimers.delete(streamId);
  clearTimeout(clipRestartTimers.get(streamId));
  clipRestartTimers.delete(streamId);
  clearTimeout(programAudioMixRestartTimers.get(streamId));
  programAudioMixRestartTimers.delete(streamId);
  // Stop (NOT forget -- see srtOutputsBySource's own "desired state
  // survives republish" comment) every SRT output reading FROM this stream:
  // its Producers are about to close, so sending them any further would
  // just be feeding a closed Producer. publishStream()'s own auto-restart
  // hook brings each one back automatically if/when this stream republishes.
  for (const outputId of srtOutputsBySource.get(streamId) || []) {
    clearTimeout(srtOutputRestartTimers.get(outputId));
    srtOutputRestartTimers.delete(outputId);
    srtOutputManager.stopOutput(outputId);
  }
  // Stop program audio mixing (NOT programAudioMixWanted.delete() -- same
  // "desired state survives republish" rationale as HLS/clips below) and
  // close the ambient Producer it was keeping alive: stream.audioProducer
  // below only closes whichever Producer is CURRENTLY public (the mixed
  // one, if mixing was on), which would otherwise leak the kept-alive
  // ambient one.
  programAudioMixer.stopMix(streamId);
  try { stream.ambientAudioProducer?.close(); } catch (_) {}
  delete stream.ambientAudioProducer;
  try { stream.producer?.close(); } catch (_) {}
  try { stream.plainTransport?.close(); } catch (_) {}
  try { stream.audioProducer?.close(); } catch (_) {}
  try { stream.audioTransport?.close(); } catch (_) {}
  // Close return-audio producers (PGM/Talkback) — no publisher left to receive them.
  // Closing each producer fires its own 'close' handler (registered in
  // produceReturnAudio), which already does all the slot/peer/observer
  // bookkeeping uniformly, regardless of why the producer closed.
  try { stream.returnProducers?.talkback?.close(); } catch (_) {}
  for (const entry of stream.returnProducers?.pgm || []) {
    if (entry) { try { entry.producer.close(); } catch (_) {} }
  }
  // Stop HLS output too (NOT hlsWanted.delete() -- the desired state stays
  // remembered so it comes back automatically if this stream republishes,
  // see publishStream's auto-restart above; a real full stop leaves the
  // segment directory cleaned up either way, see hlsManager.stopHls).
  hlsManager.stopHls(streamId);
  // Same deal for the incident clip buffer (NOT clipWanted.delete() -- see
  // setClipRecordingEnabled above).
  clipRecorder.stopClipRecording(streamId);
  // Same deal for QC Editorial's low-bitrate monitor preview (NOT
  // qcPreviewRefs.delete() -- its viewers haven't actually unsubscribed,
  // see subscribeQcPreview/unsubscribeQcPreview above; publishStream's
  // auto-restart hook brings it back automatically if this stream
  // republishes while at least one QC client still has it picked).
  clearTimeout(qcPreviewRestartTimers.get(streamId));
  qcPreviewRestartTimers.delete(streamId);
  qcPreviewManager.stopQcPreview(streamId);
  streams.delete(streamId);
  console.log(`[mediasoup] Stream unpublished: ${streamId}`);
}

function getActiveStreams() {
  const result = [];
  for (const [id, s] of streams) {
    const pgmSlots = Array.isArray(s.returnProducers?.pgm)
      // peerId included so the admin panel can light a per-slot Talkback LED
      // for the exact commentator currently on it (see talkbackPeerId below),
      // rather than matching by (possibly duplicate/blank) display name.
      ? s.returnProducers.pgm.map(entry => entry ? { user: entry.user, volume: entry.volume, peerId: entry.peerId } : null)
      : new Array(PGM_MAX_SLOTS).fill(null);
    result.push({
      streamId: id,
      kind: s.kind,
      producerId: s.producer?.id,
      audioProducerId: s.audioProducer?.id || null,
      paused: s.producer?.paused,
      streamName: s.metadata?.streamName || id,
      hasAudio: !!s.audioProducer,
      metadata: s.metadata,
      pgmSlots,
      talkbackUser: s.talkbackUser || null,
      talkbackActive: !!s.talkbackActive,
      talkbackPeerId: s.talkbackPeerId || null,
      onAir: !!s.onAir,
      hlsEnabled: hlsWanted.has(id),
      programAudioMixEnabled: programAudioMixWanted.has(id),
      // Only actually audible/meaningful while programAudioMixEnabled is
      // true (see setAmbientVolume's own docs) -- the UI disables the fader
      // otherwise, same convention as a PGM slot's disabled volume slider
      // when that slot has nobody in it.
      ambientVolume: s.ambientVolume ?? 1,
    });
  }
  return result;
}

/** Publisher-controlled "On Air" indicator (the button next to Play/Stop in
 * the GUI, see installer/video_publisher.py): purely a signal telling
 * commentators/admins they may start speaking now -- has no effect on
 * PGM/Talkback permissions or audio routing, it's just state that gets
 * broadcast to every viewer (see 'onAirChanged' -> broadcastStreams in
 * signaling.js) so they can show/hide a red "ON AIR" box on their screen. */
function setOnAir(streamId, onAir) {
  const stream = streams.get(streamId);
  if (!stream) throw new Error(`Stream not found: ${streamId}`);
  stream.onAir = !!onAir;
  events.emit('onAirChanged', { streamId, onAir: stream.onAir });
  return { streamId, onAir: stream.onAir };
}

// ======================== WEBRTC TRANSPORT (viewers) ========================

async function _newWebRtcTransport(label) {
  const announcedIps = (process.env.MEDIASOUP_ANNOUNCED_IPS || '127.0.0.1')
    .split(',').map(s => s.trim()).filter(Boolean);

  const listenInfos = [];
  for (const ip of announcedIps) {
    listenInfos.push({ protocol: 'udp', ip: '0.0.0.0', announcedAddress: ip });
    listenInfos.push({ protocol: 'tcp', ip: '0.0.0.0', announcedAddress: ip });
  }

  const transport = await router.createWebRtcTransport({
    listenInfos,
    enableUdp: true,
    enableTcp: true,
    preferUdp: true,
    initialAvailableOutgoingBitrate: msConfig.webRtcTransport.initialAvailableOutgoingBitrate,
  });

  if (msConfig.webRtcTransport.maxIncomingBitrate) {
    try {
      await transport.setMaxIncomingBitrate(msConfig.webRtcTransport.maxIncomingBitrate);
    } catch (_) {}
  }

  transport.on('dtlsstatechange', (state) => {
    if (state === 'failed' || state === 'closed') {
      console.warn(`[mediasoup] ${label} transport ${state}`);
      transport.close();
    }
  });

  return transport;
}

function _ensurePeer(peerId) {
  let peer = peers.get(peerId);
  if (!peer) {
    peer = { recvTransport: null, sendTransport: null, consumers: new Map(),
             returnProducers: {}, returnRecvTransports: {}, returnConsumers: {},
             // slot -> Consumer, on this SAME peer's recvTransport, for the audio of
             // OTHER active PGM speakers ("cross-monitor" so commentators can hear
             // each other) -- see consumePgmPeerAudio.
             pgmPeerConsumers: new Map(),
             // Admin -> viewer private talk (see produceAdminTalk/consumeAdminTalk):
             // adminTalkProducer is set on the ADMIN's own peer object (their outgoing
             // mic, targeting one PGM slot's occupant OR every active occupant at once,
             // see targetPeerIds); adminTalkConsumer is set on the TARGET viewer's peer
             // object (what they consume/play back).
             adminTalkProducer: null, adminTalkConsumer: null,
             // Guest -> guest private PTT talk (see producePeerTalk/consumePeerTalk):
             // same shape as the admin -> viewer talk above, just peer-to-peer and
             // always a single target (no 'all' fan-out) -- peerTalkProducer is set
             // on the CALLER's own peer object, peerTalkConsumer on the TARGET's.
             peerTalkProducer: null, peerTalkConsumer: null,
             // Viewer -> admin Talkback (reverse direction, see consumeTalkbackAudio):
             // streamId -> Consumer, on this ADMIN peer's OWN recvTransport, for
             // whichever viewer is currently holding Talkback on that stream. This is
             // fully independent of/additional to the publisher's own consumeReturnAudio
             // ('talkback' kind) -- a Producer can feed multiple simultaneous Consumers,
             // so the publisher's technician (if any) and any connected admin browser can
             // both hear the SAME Talkback audio at once.
             talkbackConsumers: new Map(),
             // Admin "Escuchar Programa" (see consumeProgramAudio): streamId -> Consumer,
             // on this ADMIN peer's OWN recvTransport, for that stream's REAL final
             // program audio (stream.audioProducer -- ambient, or ambient+PGM mixed if
             // program audio mixing is on). Fully independent of the PGM "listen"/
             // cross-monitor path (pgmPeerConsumers above), which only ever exposes RAW,
             // unmixed per-slot commentator audio.
             programAudioConsumers: new Map(),
             rtpCapabilities: null };
    peers.set(peerId, peer);
  }
  return peer;
}

/** Active PGM slots for a stream, as [{ slot, peerId }], for notifying/cross-monitoring
 * purposes (see consumePgmPeerAudio and its 'pgmPeerChanged' relay in signaling.js). */
function getActivePgmSlots(streamId) {
  const stream = streams.get(streamId);
  const slots = stream?.returnProducers?.pgm;
  if (!Array.isArray(slots)) return [];
  const result = [];
  slots.forEach((entry, slot) => { if (entry) result.push({ slot, peerId: entry.peerId }); });
  return result;
}

async function createWebRtcTransport(peerId) {
  const transport = await _newWebRtcTransport(`Viewer recv (peer=${peerId})`);
  const peer = _ensurePeer(peerId);
  peer.recvTransport = transport;

  return {
    id: transport.id,
    iceParameters: transport.iceParameters,
    iceCandidates: transport.iceCandidates,
    dtlsParameters: transport.dtlsParameters,
  };
}

// ======================== RETURN AUDIO (viewer mic <-> publisher, NAT-safe via WebRTC/TURN) ========================
// The viewer's mic is produced over its own WebRTC send transport (below). The publisher
// consumes it as a regular WebRTC peer too (tools/return-audio-receiver.py), traversing any
// NAT via the same TURN server used by browser viewers. No PlainTransport/fixed ports involved.

async function createSendTransport(peerId) {
  const transport = await _newWebRtcTransport(`Viewer send (peer=${peerId})`);
  const peer = _ensurePeer(peerId);
  peer.sendTransport = transport;

  return {
    id: transport.id,
    iceParameters: transport.iceParameters,
    iceCandidates: transport.iceCandidates,
    dtlsParameters: transport.dtlsParameters,
  };
}

/**
 * A publisher (tools/return-audio-receiver.py) gets its OWN independent WebRTC
 * transport per return-audio kind (pgm/talkback) — NOT a shared/bundled one.
 * This is deliberate: GStreamer's webrtcbin cannot reliably demux 2 recvonly
 * transceivers that share one bundled transport when both use the same codec
 * (observed in practice: packets randomly attributed to the wrong transceiver
 * regardless of mid/mlineindex). Two fully separate ICE/DTLS sessions remove
 * the ambiguity entirely, at the cost of one extra ICE handshake.
 */
async function createReturnRecvTransport(peerId, kind) {
  if (!RETURN_KINDS.includes(kind)) throw new Error(`Invalid return kind: ${kind}`);
  const transport = await _newWebRtcTransport(`Publisher return-recv ${kind} (peer=${peerId})`);
  const peer = _ensurePeer(peerId);
  peer.returnRecvTransports[kind] = transport;

  return {
    id: transport.id,
    iceParameters: transport.iceParameters,
    iceCandidates: transport.iceCandidates,
    dtlsParameters: transport.dtlsParameters,
  };
}

async function produceReturnAudio(peerId, streamId, kind, rtpParameters, user) {
  if (!RETURN_KINDS.includes(kind)) throw new Error(`Invalid return kind: ${kind}`);
  const peer = peers.get(peerId);
  if (!peer?.sendTransport) throw new Error(`No send transport for peer=${peerId}`);
  const stream = streams.get(streamId);
  if (!stream) throw new Error(`Stream not found: ${streamId}`);
  if (!stream.returnProducers) stream.returnProducers = {};

  if (kind === 'talkback') {
    // Talkback stays single-speaker, "last one wins": only ever one private
    // line to the publisher's technician, no need for multiple slots.
    const previous = peer.returnProducers.talkback;
    if (previous) { try { previous.producer.close(); } catch (_) {} }

    // A DIFFERENT peer may already be producing talkback for this stream (e.g.
    // switching viewer/browser mid-session). "Last producer wins" must also mean
    // the old one gets closed, otherwise both keep sending RTP and the publisher's
    // single webrtcbin ends up with two producers' media colliding on the same
    // transport (observed as GStreamer "not-linked"/ICE-failed errors).
    const oldStreamProducer = stream.returnProducers.talkback;

    const producer = await peer.sendTransport.produce({ kind: 'audio', rtpParameters });
    peer.returnProducers.talkback = { producer, streamId };
    stream.returnProducers.talkback = producer;
    // Who's currently on Talkback (for the admin panel's green light, see
    // getActiveStreams) and whether they're ACTUALLY speaking right now
    // (resumed) vs just holding an idle/paused producer -- distinct from mere
    // producer existence since push-to-talk (see viewer.js's startTalkback/
    // stopTalkback) pauses/resumes this SAME producer on every press/release
    // rather than recreating it. Starts false: the client always creates the
    // producer paused and only resumes it via a separate 'resumeReturn' call
    // (see setReturnProducerPaused) once push-to-talk is actually pressed.
    stream.talkbackUser = user || null;
    stream.talkbackActive = false;
    stream.talkbackPeerId = peerId;

    // IMPORTANT: mediasoup's Producer only emits 'transportclose' on its public
    // EventEmitter interface -- calling producer.close() directly (as cleanupPeer,
    // unpublishStream, resetAll, and the "supersede" logic below all do) emits
    // '@close' instead, which is NOT the same as 'close' and is never delivered
    // to producer.on('close', ...). That silently broke ALL of this cleanup
    // (slot never freed, no returnProducerChanged/pgmSlotsChanged event) on every
    // disconnect/close path, since none of them go through transportClosed().
    // producer.observer.on('close', ...) DOES fire in every case (direct close
    // AND transport close), so use that single hook instead of both events.
    producer.observer.on('close', () => {
      if (peer.returnProducers.talkback?.producer === producer) delete peer.returnProducers.talkback;
      if (stream.returnProducers.talkback === producer) {
        stream.returnProducers.talkback = null;
        stream.talkbackUser = null;
        stream.talkbackActive = false;
        stream.talkbackPeerId = null;
        events.emit('returnProducerChanged', { streamId, kind });
        events.emit('talkbackStateChanged', { streamId, active: false });
      }
    });

    if (oldStreamProducer && oldStreamProducer !== producer && !oldStreamProducer.closed) {
      try { oldStreamProducer.close(); } catch (_) {}
    }

    events.emit('returnProducerChanged', { streamId, kind });
    return { producerId: producer.id };
  }

  // kind === 'pgm': up to PGM_MAX_SLOTS simultaneous speakers per stream, each
  // in their own numbered slot (so the admin panel can show/adjust them
  // individually, see setPgmSlotVolume). A peer that already holds a slot
  // (e.g. re-producing after some client-side reset) keeps that same slot
  // number and volume instead of taking a new one.
  if (!Array.isArray(stream.returnProducers.pgm)) {
    stream.returnProducers.pgm = new Array(PGM_MAX_SLOTS).fill(null);
  }
  const slots = stream.returnProducers.pgm;

  let slot = slots.findIndex((s) => s && s.peerId === peerId);
  if (slot === -1) {
    slot = slots.findIndex((s) => s === null);
    if (slot === -1) throw new Error(`PGM lleno (${PGM_MAX_SLOTS}/${PGM_MAX_SLOTS} activos)`);
  }
  const oldSlotEntry = slots[slot];

  const producer = await peer.sendTransport.produce({ kind: 'audio', rtpParameters });
  peer.returnProducers.pgm = { producer, streamId, slot };
  slots[slot] = {
    producer, peerId, user: user || null,
    volume: (oldSlotEntry && oldSlotEntry.peerId === peerId) ? oldSlotEntry.volume : 1,
  };

  // See the equivalent comment in the talkback branch above: producer.close()
  // (used by cleanupPeer on disconnect, unpublishStream, resetAll, and the
  // "supersede" logic below) never fires producer.on('close', ...) -- that was
  // this feature's actual bug, leaving slots stuck "occupied" forever after a
  // viewer disconnected/closed their browser. producer.observer.on('close', ...)
  // fires reliably for both direct close and transport close.
  producer.observer.on('close', () => {
    if (peer.returnProducers.pgm?.producer === producer) delete peer.returnProducers.pgm;
    if (slots[slot]?.producer === producer) {
      slots[slot] = null;
      pgmLevelMeta.delete(producer.id);
      // NOT audioLevelObserver.removeProducer() here: mediasoup ALREADY removes a
      // Producer from every RtpObserver it was added to as part of closing it
      // (before this 'close' handler even runs), so calling removeProducer()
      // again always rejects with "Producer with id ... not found". That
      // rejection was never awaited/caught (removeProducer is async, and a
      // sync try/catch here can't catch a promise rejection), so it surfaced
      // as an unhandledRejection that crashed the ENTIRE backend process --
      // taking down every stream for every viewer, not just this PGM slot.
      events.emit('returnProducerChanged', { streamId, kind, slot });
      events.emit('pgmSlotsChanged', { streamId });
      _syncProgramAudioMixerSlots(streamId);
    }
  });

  // Close the superseded producer (a different peer that used to hold this
  // slot, or this SAME peer's previous producer) AFTER the new one is already
  // registered as current, so its 'close' handler sees slots[slot] !== itself
  // and skips the null-out/duplicate event.
  if (oldSlotEntry && oldSlotEntry.producer !== producer && !oldSlotEntry.producer.closed) {
    try { oldSlotEntry.producer.close(); } catch (_) {}
  }

  pgmLevelMeta.set(producer.id, { streamId, slot });
  if (audioLevelObserver) {
    try { await audioLevelObserver.addProducer({ producerId: producer.id }); } catch (_) {}
  }

  events.emit('returnProducerChanged', { streamId, kind, slot });
  events.emit('pgmSlotsChanged', { streamId });
  _syncProgramAudioMixerSlots(streamId);
  return { producerId: producer.id, slot };
}

/** Admin-only: set the mixing volume for one active PGM slot. The actual gain
 * change happens on the publisher (GStreamer mixer, see tools/publish.js's
 * setPgmVolume relay) -- this just records the value so getActiveStreams()
 * can report it back (e.g. when the admin panel re-opens). */
function setPgmSlotVolume(streamId, slot, volume) {
  const stream = streams.get(streamId);
  if (!stream) throw new Error(`Stream not found: ${streamId}`);
  const entry = stream.returnProducers?.pgm?.[slot];
  if (!entry) throw new Error(`No active PGM speaker in slot ${slot}`);
  entry.volume = Math.max(0, Math.min(2, Number(volume)));
  if (!Number.isFinite(entry.volume)) entry.volume = 1;
  return { streamId, slot, volume: entry.volume };
}

/**
 * Called by the publisher (tools/publish.js, via return-audio-receiver.py) to (re)consume
 * the currently active PGM/Talkback producer for its own stream over its recvTransport.
 * For kind='pgm', `slot` (0..PGM_MAX_SLOTS-1) selects which speaker to consume; each slot
 * gets its own independent consumer so the publisher can mix up to 3 simultaneous speakers.
 * Returns null if no viewer is currently producing that kind/slot for this stream.
 */
async function consumeReturnAudio(peerId, streamId, kind, slot) {
  if (!RETURN_KINDS.includes(kind)) throw new Error(`Invalid return kind: ${kind}`);
  const peer = peers.get(peerId);
  const transport = peer?.returnRecvTransports?.[kind];
  if (!transport || !peer.rtpCapabilities) throw new Error(`Peer not ready: ${peerId} (kind=${kind})`);
  const stream = streams.get(streamId);
  if (!stream) throw new Error(`Stream not found: ${streamId}`);

  const producer = kind === 'pgm'
    ? (Number.isInteger(slot) && slot >= 0 && slot < PGM_MAX_SLOTS ? stream.returnProducers?.pgm?.[slot]?.producer : null)
    : stream.returnProducers?.[kind];
  if (kind === 'pgm' && !(Number.isInteger(slot) && slot >= 0 && slot < PGM_MAX_SLOTS)) {
    throw new Error(`Invalid PGM slot: ${slot}`);
  }
  if (!producer || producer.closed) return null;
  if (!router.canConsume({ producerId: producer.id, rtpCapabilities: peer.rtpCapabilities })) {
    throw new Error(`Cannot consume return audio: capability mismatch (kind=${kind})`);
  }

  if (!peer.returnConsumers) peer.returnConsumers = {};
  if (kind === 'pgm' && (typeof peer.returnConsumers.pgm !== 'object' || peer.returnConsumers.pgm === null || Array.isArray(peer.returnConsumers.pgm))) {
    peer.returnConsumers.pgm = {};
  }

  // Close any consumer this publisher already had for this kind (and, for pgm,
  // this specific slot) before adding a new one: each per-kind/per-slot
  // webrtcbin expects exactly ONE incoming media source at a time. Leaving an
  // old consumer open (e.g. after a different viewer/browser takes over a
  // slot) feeds two producers' RTP into the same transport simultaneously.
  const oldConsumer = kind === 'pgm' ? peer.returnConsumers.pgm[slot] : peer.returnConsumers[kind];
  if (oldConsumer && !oldConsumer.closed) {
    try { oldConsumer.close(); } catch (_) {}
  }

  const consumer = await transport.consume({
    producerId: producer.id,
    rtpCapabilities: peer.rtpCapabilities,
    paused: true,
  });
  peer.consumers.set(consumer.id, consumer);
  if (kind === 'pgm') {
    peer.returnConsumers.pgm[slot] = consumer;
  } else {
    peer.returnConsumers[kind] = consumer;
  }
  const forget = () => {
    peer.consumers.delete(consumer.id);
    if (kind === 'pgm') {
      if (peer.returnConsumers.pgm[slot] === consumer) delete peer.returnConsumers.pgm[slot];
    } else if (peer.returnConsumers[kind] === consumer) {
      delete peer.returnConsumers[kind];
    }
  };
  consumer.on('transportclose', forget);
  consumer.on('producerclose', forget);

  console.log(`[mediasoup] Return audio consumed by publisher: stream=${streamId} kind=${kind}${kind === 'pgm' ? ` slot=${slot}` : ''} producer=${producer.id}`);
  return { id: consumer.id, producerId: producer.id, kind: 'audio', rtpParameters: consumer.rtpParameters, slot: kind === 'pgm' ? slot : undefined };
}

/**
 * PGM "cross-monitor": lets an active PGM speaker (peer) hear ANOTHER active
 * PGM speaker on the same stream, by consuming that OTHER slot's producer on
 * the peer's OWN recvTransport (the same one already used for the main
 * video/audio subscription -- no extra transport needed). Never lets a peer
 * consume its own slot (pointless self-echo). Returns null if that slot has
 * no active producer right now (not joined yet, or just left) -- in that
 * case any stale consumer this peer still had for it is also torn down.
 */
async function consumePgmPeerAudio(peerId, streamId, slot) {
  const peer = peers.get(peerId);
  if (!peer?.recvTransport || !peer.rtpCapabilities) throw new Error(`Peer not ready: ${peerId}`);
  if (!Number.isInteger(slot) || slot < 0 || slot >= PGM_MAX_SLOTS) throw new Error(`Invalid PGM slot: ${slot}`);
  const stream = streams.get(streamId);
  if (!stream) throw new Error(`Stream not found: ${streamId}`);

  const ownPgm = peer.returnProducers?.pgm;
  if (ownPgm && ownPgm.streamId === streamId && ownPgm.slot === slot) {
    throw new Error('Cannot cross-monitor your own PGM slot');
  }

  const producer = stream.returnProducers?.pgm?.[slot]?.producer;
  if (!producer || producer.closed) {
    const old = peer.pgmPeerConsumers.get(slot);
    if (old && !old.closed) { try { old.close(); } catch (_) {} }
    peer.pgmPeerConsumers.delete(slot);
    return null;
  }
  if (!router.canConsume({ producerId: producer.id, rtpCapabilities: peer.rtpCapabilities })) {
    throw new Error('Cannot consume PGM peer audio: capability mismatch');
  }

  const oldConsumer = peer.pgmPeerConsumers.get(slot);
  if (oldConsumer && !oldConsumer.closed) {
    try { oldConsumer.close(); } catch (_) {}
  }

  const consumer = await peer.recvTransport.consume({
    producerId: producer.id,
    rtpCapabilities: peer.rtpCapabilities,
    paused: true,
  });
  peer.consumers.set(consumer.id, consumer);
  peer.pgmPeerConsumers.set(slot, consumer);
  const forget = () => {
    peer.consumers.delete(consumer.id);
    if (peer.pgmPeerConsumers.get(slot) === consumer) peer.pgmPeerConsumers.delete(slot);
  };
  consumer.on('transportclose', forget);
  consumer.on('producerclose', forget);

  console.log(`[mediasoup] PGM cross-monitor: peer=${peerId} stream=${streamId} slot=${slot} producer=${producer.id}`);
  return { id: consumer.id, producerId: producer.id, kind: 'audio', rtpParameters: consumer.rtpParameters, slot };
}

/**
 * Admin -> viewer private talk: lets an admin/superadmin speak directly to
 * ONE specific PGM commentator (identified by their slot on `streamId`), OR
 * to EVERY currently active commentator on that stream at once (pass
 * slot='all', for the panel's "Hablar a los 3" button) -- bypassing the
 * publisher entirely either way. Direction is the REVERSE of normal PGM/
 * Talkback (which always flow viewer -> publisher): here the ADMIN produces
 * ONE producer on their own sendTransport, and EACH target viewer consumes
 * that SAME producer on their own recvTransport (mediasoup lets one Producer
 * feed multiple simultaneous Consumers) -- same pattern as the PGM
 * cross-monitor consumePgmPeerAudio, just fanned out to several targets.
 * "Last one wins" per admin, same as Talkback: one admin can only be
 * actively talking to a single target (one slot, or all of them) at a time
 * (expected to be used push-to-talk style, one short-lived producer per
 * press).
 */
async function produceAdminTalk(adminPeerId, streamId, slot, rtpParameters) {
  const adminPeer = peers.get(adminPeerId);
  if (!adminPeer?.sendTransport) throw new Error(`No send transport for peer=${adminPeerId}`);
  const stream = streams.get(streamId);
  if (!stream) throw new Error(`Stream not found: ${streamId}`);

  let targetPeerIds;
  if (slot === 'all') {
    targetPeerIds = getActivePgmSlots(streamId).map(({ peerId }) => peerId);
    if (targetPeerIds.length === 0) throw new Error('No hay comentaristas activos en PGM');
  } else {
    if (!Number.isInteger(slot) || slot < 0 || slot >= PGM_MAX_SLOTS) throw new Error(`Invalid PGM slot: ${slot}`);
    const targetPeerId = stream.returnProducers?.pgm?.[slot]?.peerId;
    if (!targetPeerId) throw new Error(`No active speaker in slot ${slot}`);
    targetPeerIds = [targetPeerId];
  }
  for (const targetPeerId of targetPeerIds) {
    const targetPeer = peers.get(targetPeerId);
    if (!targetPeer?.recvTransport || !targetPeer.rtpCapabilities) throw new Error('Target viewer not ready');
  }

  const previous = adminPeer.adminTalkProducer;
  if (previous && !previous.producer.closed) { try { previous.producer.close(); } catch (_) {} }

  const producer = await adminPeer.sendTransport.produce({ kind: 'audio', rtpParameters });
  adminPeer.adminTalkProducer = { producer, targetPeerIds, streamId, slot };

  // See the equivalent comment on the PGM/Talkback 'close' handlers above:
  // producer.observer.on('close', ...) is the only hook that reliably fires
  // on every close path (explicit close, transport close, peer cleanup).
  producer.observer.on('close', () => {
    if (adminPeer.adminTalkProducer?.producer === producer) delete adminPeer.adminTalkProducer;
    for (const targetPeerId of targetPeerIds) {
      events.emit('adminTalkChanged', { targetPeerId, active: false });
    }
  });

  for (const targetPeerId of targetPeerIds) {
    events.emit('adminTalkChanged', { targetPeerId, active: true, producerId: producer.id });
  }
  console.log(`[mediasoup] Admin talk: admin=${adminPeerId} -> peers=[${targetPeerIds.join(', ')}] ` +
    `stream=${streamId} ${slot === 'all' ? '(all)' : `slot=${slot}`}`);
  return { producerId: producer.id };
}

/**
 * Called by the TARGET viewer (after receiving the 'adminTalkChanged' push
 * with active=true) to consume whichever admin is currently talking to them,
 * on their own recvTransport. Returns null if no admin is currently talking
 * to this peer (already stopped, or the push raced a stale/closed producer).
 */
async function consumeAdminTalk(peerId) {
  const peer = peers.get(peerId);
  if (!peer?.recvTransport || !peer.rtpCapabilities) throw new Error(`Peer not ready: ${peerId}`);

  let producer = null;
  for (const p of peers.values()) {
    if (p.adminTalkProducer?.targetPeerIds?.includes(peerId) && !p.adminTalkProducer.producer.closed) {
      producer = p.adminTalkProducer.producer;
      break;
    }
  }
  if (!producer) {
    if (peer.adminTalkConsumer && !peer.adminTalkConsumer.closed) { try { peer.adminTalkConsumer.close(); } catch (_) {} }
    delete peer.adminTalkConsumer;
    return null;
  }
  if (!router.canConsume({ producerId: producer.id, rtpCapabilities: peer.rtpCapabilities })) {
    throw new Error('Cannot consume admin talk: capability mismatch');
  }

  if (peer.adminTalkConsumer && !peer.adminTalkConsumer.closed) { try { peer.adminTalkConsumer.close(); } catch (_) {} }

  const consumer = await peer.recvTransport.consume({
    producerId: producer.id,
    rtpCapabilities: peer.rtpCapabilities,
    paused: true,
  });
  peer.consumers.set(consumer.id, consumer);
  peer.adminTalkConsumer = consumer;
  const forget = () => {
    peer.consumers.delete(consumer.id);
    if (peer.adminTalkConsumer === consumer) delete peer.adminTalkConsumer;
  };
  consumer.on('transportclose', forget);
  consumer.on('producerclose', forget);

  return { id: consumer.id, producerId: producer.id, kind: 'audio', rtpParameters: consumer.rtpParameters };
}

/**
 * Guest -> guest private push-to-talk: lets any connected commentator (guest
 * link) speak directly to ONE other currently-active PGM commentator on the
 * SAME stream (identified by their slot), bypassing the admin/publisher
 * entirely. Same producer/consumer pattern as produceAdminTalk/consumeAdminTalk
 * above, just always a single target -- "last one wins" per caller, same as
 * admin talk (expected to be used push-to-talk style, one short-lived
 * producer per press).
 */
async function producePeerTalk(fromPeerId, streamId, targetSlot, rtpParameters) {
  const fromPeer = peers.get(fromPeerId);
  if (!fromPeer?.sendTransport) throw new Error(`No send transport for peer=${fromPeerId}`);
  const stream = streams.get(streamId);
  if (!stream) throw new Error(`Stream not found: ${streamId}`);
  if (!Number.isInteger(targetSlot) || targetSlot < 0 || targetSlot >= PGM_MAX_SLOTS) {
    throw new Error(`Invalid PGM slot: ${targetSlot}`);
  }

  const targetPeerId = stream.returnProducers?.pgm?.[targetSlot]?.peerId;
  if (!targetPeerId) throw new Error(`No active speaker in slot ${targetSlot}`);
  if (targetPeerId === fromPeerId) throw new Error('Cannot talk to yourself');
  const targetPeer = peers.get(targetPeerId);
  if (!targetPeer?.recvTransport || !targetPeer.rtpCapabilities) throw new Error('Target viewer not ready');

  const previous = fromPeer.peerTalkProducer;
  if (previous && !previous.producer.closed) { try { previous.producer.close(); } catch (_) {} }

  const producer = await fromPeer.sendTransport.produce({ kind: 'audio', rtpParameters });
  fromPeer.peerTalkProducer = { producer, targetPeerId, streamId, targetSlot };

  // See the equivalent comment on produceAdminTalk's 'close' handler: this is
  // the only hook that reliably fires on every close path.
  producer.observer.on('close', () => {
    if (fromPeer.peerTalkProducer?.producer === producer) delete fromPeer.peerTalkProducer;
    events.emit('peerTalkChanged', { targetPeerId, active: false });
  });

  events.emit('peerTalkChanged', { targetPeerId, active: true, producerId: producer.id });
  console.log(`[mediasoup] Peer talk: from=${fromPeerId} -> peer=${targetPeerId} ` +
    `stream=${streamId} slot=${targetSlot}`);
  return { producerId: producer.id };
}

/**
 * Called by the TARGET viewer (after receiving the 'peerTalkChanged' push
 * with active=true) to consume whichever fellow commentator is currently
 * talking to them, on their own recvTransport. Returns null if nobody is
 * currently talking to this peer (already stopped, or the push raced a
 * stale/closed producer).
 */
async function consumePeerTalk(peerId) {
  const peer = peers.get(peerId);
  if (!peer?.recvTransport || !peer.rtpCapabilities) throw new Error(`Peer not ready: ${peerId}`);

  let producer = null;
  for (const p of peers.values()) {
    if (p.peerTalkProducer?.targetPeerId === peerId && !p.peerTalkProducer.producer.closed) {
      producer = p.peerTalkProducer.producer;
      break;
    }
  }
  if (!producer) {
    if (peer.peerTalkConsumer && !peer.peerTalkConsumer.closed) { try { peer.peerTalkConsumer.close(); } catch (_) {} }
    delete peer.peerTalkConsumer;
    return null;
  }
  if (!router.canConsume({ producerId: producer.id, rtpCapabilities: peer.rtpCapabilities })) {
    throw new Error('Cannot consume peer talk: capability mismatch');
  }

  if (peer.peerTalkConsumer && !peer.peerTalkConsumer.closed) { try { peer.peerTalkConsumer.close(); } catch (_) {} }

  const consumer = await peer.recvTransport.consume({
    producerId: producer.id,
    rtpCapabilities: peer.rtpCapabilities,
    paused: true,
  });
  peer.consumers.set(consumer.id, consumer);
  peer.peerTalkConsumer = consumer;
  const forget = () => {
    peer.consumers.delete(consumer.id);
    if (peer.peerTalkConsumer === consumer) delete peer.peerTalkConsumer;
  };
  consumer.on('transportclose', forget);
  consumer.on('producerclose', forget);

  return { id: consumer.id, producerId: producer.id, kind: 'audio', rtpParameters: consumer.rtpParameters };
}

/**
 * Viewer -> admin Talkback (reverse of the admin -> viewer private talk above):
 * lets any connected admin/superadmin hear whichever viewer is CURRENTLY
 * holding Talkback on `streamId`, over the admin's own recvTransport (the same
 * one already used for the main video/audio subscription). This is additive:
 * it does NOT replace or interfere with the publisher's own consumeReturnAudio
 * ('talkback' kind) -- a mediasoup Producer can feed both simultaneously.
 * Returns null if nobody is currently on Talkback for this stream (not
 * started yet, or just released/closed) -- any stale consumer this admin
 * still had for it is torn down in that case too.
 */
async function consumeTalkbackAudio(peerId, streamId) {
  const peer = peers.get(peerId);
  if (!peer?.recvTransport || !peer.rtpCapabilities) throw new Error(`Peer not ready: ${peerId}`);
  const stream = streams.get(streamId);
  if (!stream) throw new Error(`Stream not found: ${streamId}`);

  const producer = stream.returnProducers?.talkback;
  if (!producer || producer.closed) {
    const old = peer.talkbackConsumers.get(streamId);
    if (old && !old.closed) { try { old.close(); } catch (_) {} }
    peer.talkbackConsumers.delete(streamId);
    return null;
  }
  if (!router.canConsume({ producerId: producer.id, rtpCapabilities: peer.rtpCapabilities })) {
    throw new Error('Cannot consume talkback audio: capability mismatch');
  }

  const oldConsumer = peer.talkbackConsumers.get(streamId);
  if (oldConsumer && !oldConsumer.closed) {
    try { oldConsumer.close(); } catch (_) {}
  }

  const consumer = await peer.recvTransport.consume({
    producerId: producer.id,
    rtpCapabilities: peer.rtpCapabilities,
    paused: true,
  });
  peer.consumers.set(consumer.id, consumer);
  peer.talkbackConsumers.set(streamId, consumer);
  const forget = () => {
    peer.consumers.delete(consumer.id);
    if (peer.talkbackConsumers.get(streamId) === consumer) peer.talkbackConsumers.delete(streamId);
  };
  consumer.on('transportclose', forget);
  consumer.on('producerclose', forget);

  console.log(`[mediasoup] Talkback consumed by admin: peer=${peerId} stream=${streamId} producer=${producer.id}`);
  return { id: consumer.id, producerId: producer.id, kind: 'audio', rtpParameters: consumer.rtpParameters };
}

/**
 * Admin "Escuchar Programa": lets any connected admin/superadmin (or a
 * publisher monitoring their OWN stream, see canManageStream) hear the REAL
 * final program audio for `streamId` -- exactly `stream.audioProducer`,
 * whatever that currently is (plain ambient, or ambient+PGM mixed if
 * program audio mixing is on, see setProgramAudioMixEnabled) -- over the
 * admin's own recvTransport. Deliberately separate from the existing PGM
 * "listen"/cross-monitor path (consumePgmPeerAudio), which only ever exposes
 * RAW, unmixed per-slot commentator audio and never includes ambient at
 * all -- this is the only way to verify what's actually being sent out via
 * SRT/HLS/every viewer, not just what one individual commentator is
 * producing. Returns null if the stream currently has no audio at all (no
 * ambient Producer yet).
 */
async function consumeProgramAudio(peerId, streamId) {
  const peer = peers.get(peerId);
  if (!peer?.recvTransport || !peer.rtpCapabilities) throw new Error(`Peer not ready: ${peerId}`);
  const stream = streams.get(streamId);
  if (!stream) throw new Error(`Stream not found: ${streamId}`);

  const producer = stream.audioProducer;
  if (!producer || producer.closed) {
    const old = peer.programAudioConsumers.get(streamId);
    if (old && !old.closed) { try { old.close(); } catch (_) {} }
    peer.programAudioConsumers.delete(streamId);
    return null;
  }
  if (!router.canConsume({ producerId: producer.id, rtpCapabilities: peer.rtpCapabilities })) {
    throw new Error('Cannot consume program audio: capability mismatch');
  }

  const oldConsumer = peer.programAudioConsumers.get(streamId);
  if (oldConsumer && !oldConsumer.closed) {
    try { oldConsumer.close(); } catch (_) {}
  }

  const consumer = await peer.recvTransport.consume({
    producerId: producer.id,
    rtpCapabilities: peer.rtpCapabilities,
    paused: true,
  });
  peer.consumers.set(consumer.id, consumer);
  peer.programAudioConsumers.set(streamId, consumer);
  const forget = () => {
    peer.consumers.delete(consumer.id);
    if (peer.programAudioConsumers.get(streamId) === consumer) peer.programAudioConsumers.delete(streamId);
  };
  consumer.on('transportclose', forget);
  consumer.on('producerclose', forget);

  console.log(`[mediasoup] Program audio consumed by admin: peer=${peerId} stream=${streamId} producer=${producer.id}`);
  return { id: consumer.id, producerId: producer.id, kind: 'audio', rtpParameters: consumer.rtpParameters };
}

/**
 * Explicitly pause/resume the SERVER-side return-audio Producer for a peer's
 * kind (called when the viewer toggles Mic/Talkback off/on). This is a
 * defense-in-depth complement to mediasoup-client's local track.enabled
 * toggling: mediasoup-client's Producer.pause()/resume() does NOT notify the
 * server by default (only zeroRtpOnPause:true would), so without this the
 * server-side Producer stays "active" forever and only the browser's local
 * silence generation prevents real audio from reaching the publisher. Pausing
 * the actual server Producer makes mediasoup stop forwarding RTP to its
 * Consumers immediately and unconditionally, regardless of browser behavior.
 */
async function setReturnProducerPaused(peerId, kind, paused) {
  if (!RETURN_KINDS.includes(kind)) throw new Error(`Invalid return kind: ${kind}`);
  const peer = peers.get(peerId);
  const entry = peer?.returnProducers?.[kind];
  const producer = entry?.producer;
  if (!producer || producer.closed) return;
  if (paused) await producer.pause(); else await producer.resume();
  // Talkback push-to-talk: flip the admin panel's green light in near-real
  // time. Deliberately a SEPARATE, lightweight event from
  // 'returnProducerChanged' -- that one tells the publisher to re-consume
  // the producer (see tools/publish.js), which would pointlessly tear down
  // and relink its GStreamer pad on every single press/release. This event
  // only triggers a plain streams re-broadcast (see signaling.js).
  if (kind === 'talkback' && entry.streamId) {
    const stream = streams.get(entry.streamId);
    if (stream && stream.returnProducers.talkback === producer) {
      stream.talkbackActive = !paused;
      events.emit('talkbackStateChanged', { streamId: entry.streamId, active: stream.talkbackActive });
    }
  }
}

async function connectTransport(peerId, transportId, dtlsParameters) {
  const peer = peers.get(peerId);
  let transport =
    peer?.recvTransport?.id === transportId ? peer.recvTransport :
    peer?.sendTransport?.id === transportId ? peer.sendTransport : null;
  if (!transport && peer?.returnRecvTransports) {
    transport = Object.values(peer.returnRecvTransports).find(t => t?.id === transportId) || null;
  }
  if (!transport) {
    throw new Error(`Transport not found: peer=${peerId} transport=${transportId}`);
  }
  await transport.connect({ dtlsParameters });
}

function setPeerRtpCapabilities(peerId, rtpCapabilities) {
  const peer = _ensurePeer(peerId);
  peer.rtpCapabilities = rtpCapabilities;
}

// ======================== CONSUME (viewer subscribes to stream) ========================

// `guestLink`: true when the caller (see ws/signaling.js's 'subscribe' case)
// is a guest-link session scoped to exactly this one stream -- i.e. a
// potential PGM speaker, never a plain logged-in viewer/admin. Such a
// session ALSO gets every other active PGM slot's raw audio separately via
// the cross-monitor feature (see consumePgmPeerAudio/'pgmPeerChanged'),
// which deliberately excludes the caller's OWN slot. If this main
// subscription handed it `stream.audioProducer` whenever program audio
// mixing is on, that Producer already has every PGM speaker (including the
// caller itself) baked into the ambient audio -- so the commentator would
// hear themselves, AND hear every other commentator twice (once via the
// mix, once via cross-monitor). Pinning guest links to the ambient-only
// Producer (kept alive for exactly this purpose, see setProgramAudioMixEnabled)
// restores proper "N-1" monitoring regardless of whether mixing is on for
// the OUTPUT (SRT/HLS/regular viewers, which must keep getting the full,
// self-inclusive mix). A guest link with PGM disabled for it (Talkback-only,
// metadata.pgmEnabled === false) is never itself a potential PGM speaker, so
// it keeps getting the normal/full mix like any other viewer.
async function subscribe(peerId, streamId, { guestLink } = {}) {
  const peer = peers.get(peerId);
  if (!peer?.recvTransport || !peer.rtpCapabilities) {
    throw new Error(`Peer not ready: ${peerId}`);
  }
  const stream = streams.get(streamId);
  if (!stream) throw new Error(`Stream not found: ${streamId}`);

  const results = [];

  // Video consumer
  if (stream.producer && router.canConsume({ producerId: stream.producer.id, rtpCapabilities: peer.rtpCapabilities })) {
    const consumer = await peer.recvTransport.consume({
      producerId: stream.producer.id,
      rtpCapabilities: peer.rtpCapabilities,
      paused: true,
    });
    peer.consumers.set(consumer.id, consumer);
    consumer.on('transportclose', () => peer.consumers.delete(consumer.id));
    consumer.on('producerclose', () => peer.consumers.delete(consumer.id));
    results.push({
      id: consumer.id, producerId: stream.producer.id,
      kind: 'video', rtpParameters: consumer.rtpParameters, streamId,
    });
  }

  // Audio consumer
  const isPgmCapableGuest = guestLink && stream.metadata?.pgmEnabled !== false;
  const audioProducer = (isPgmCapableGuest && stream.ambientAudioProducer) || stream.audioProducer;
  if (audioProducer && router.canConsume({ producerId: audioProducer.id, rtpCapabilities: peer.rtpCapabilities })) {
    const consumer = await peer.recvTransport.consume({
      producerId: audioProducer.id,
      rtpCapabilities: peer.rtpCapabilities,
      paused: true,
    });
    peer.consumers.set(consumer.id, consumer);
    consumer.on('transportclose', () => peer.consumers.delete(consumer.id));
    consumer.on('producerclose', () => peer.consumers.delete(consumer.id));
    results.push({
      id: consumer.id, producerId: audioProducer.id,
      kind: 'audio', rtpParameters: consumer.rtpParameters, streamId,
    });
  }

  if (results.length === 0) throw new Error(`Cannot consume: codec mismatch for stream=${streamId}`);

  console.log(`[mediasoup] Subscribe: peer=${peerId} stream=${streamId} consumers=${results.map(r => r.kind).join('+')}` +
    (isPgmCapableGuest ? ' (ambient-only, guest link)' : ''));
  return results.length === 1 ? results[0] : { consumers: results, streamId };
}

async function resumeConsumer(peerId, consumerId) {
  const peer = peers.get(peerId);
  const consumer = peer?.consumers.get(consumerId);
  if (consumer) await consumer.resume();
}

// ======================== CLEANUP ========================

function cleanupPeer(peerId) {
  const peer = peers.get(peerId);
  if (!peer) return;
  for (const c of peer.consumers.values()) {
    try { c.close(); } catch (_) {}
  }
  // pgmPeerConsumers entries are already included in peer.consumers above (see
  // consumePgmPeerAudio), so this is just clearing the by-slot index -- the
  // actual mediasoup Consumers were already closed by the loop above.
  peer.pgmPeerConsumers?.clear();
  peer.talkbackConsumers?.clear();
  peer.programAudioConsumers?.clear();
  for (const entry of Object.values(peer.returnProducers || {})) {
    try { entry.producer.close(); } catch (_) {}
  }
  try { peer.adminTalkProducer?.producer.close(); } catch (_) {}
  try { peer.peerTalkProducer?.producer.close(); } catch (_) {}
  try { peer.recvTransport?.close(); } catch (_) {}
  try { peer.sendTransport?.close(); } catch (_) {}
  for (const transport of Object.values(peer.returnRecvTransports || {})) {
    try { transport?.close(); } catch (_) {}
  }
  // A QC Editorial client (web/qc.js) that closes its tab/crashes without
  // explicitly unsubscribing first must not leak a running preview pipeline
  // forever -- drop it from every stream's ref set it belonged to, same
  // grace-period teardown as an explicit unsubscribeQcPreview call.
  for (const streamId of qcPreviewRefs.keys()) unsubscribeQcPreview(peerId, streamId);
  peers.delete(peerId);
  console.log(`[mediasoup] Peer cleaned up: ${peerId}`);
}

function getViewerCount() {
  return peers.size;
}

function getStats() {
  return {
    streams: getActiveStreams(),
    viewers: peers.size,
    workers: workers.map(w => ({ pid: w.pid })),
  };
}

function resetAll() {
  // Close all streams
  for (const [id, s] of streams) {
    try { s.producer?.close(); } catch (_) {}
    try { s.plainTransport?.close(); } catch (_) {}
    try { s.audioProducer?.close(); } catch (_) {}
    try { s.audioTransport?.close(); } catch (_) {}
    try { s.returnProducers?.talkback?.close(); } catch (_) {}
    for (const entry of s.returnProducers?.pgm || []) {
      if (entry) { try { entry.producer.close(); } catch (_) {} }
    }
  }
  streams.clear();
  programAudioMixer.stopAll();
  programAudioMixWanted.clear();
  for (const t of programAudioMixRestartTimers.values()) clearTimeout(t);
  programAudioMixRestartTimers.clear();
  hlsManager.stopAll();
  hlsWanted.clear();
  clipRecorder.stopAll();
  clipWanted.clear();
  srtOutputManager.stopAll();
  srtOutputsWanted.clear();
  srtOutputsBySource.clear();
  for (const t of srtOutputRestartTimers.values()) clearTimeout(t);
  srtOutputRestartTimers.clear();
  qcPreviewManager.stopAll();
  qcPreviewRefs.clear();
  for (const t of qcPreviewStopTimers.values()) clearTimeout(t);
  qcPreviewStopTimers.clear();
  for (const t of qcPreviewRestartTimers.values()) clearTimeout(t);
  qcPreviewRestartTimers.clear();
  // Close all viewer transports
  for (const [id, p] of peers) {
    for (const c of p.consumers.values()) try { c.close(); } catch (_) {}
    for (const entry of Object.values(p.returnProducers || {})) try { entry.producer.close(); } catch (_) {}
    try { p.recvTransport?.close(); } catch (_) {}
    try { p.sendTransport?.close(); } catch (_) {}
    for (const transport of Object.values(p.returnRecvTransports || {})) try { transport?.close(); } catch (_) {}
  }
  peers.clear();
  console.log('[mediasoup] All streams and peers reset');
}

module.exports = {
  events,
  init,
  getRouter,
  getRouterRtpCapabilities,
  createPlainTransport,
  publishStream,
  unpublishStream,
  getActiveStreams,
  createWebRtcTransport,
  createSendTransport,
  createReturnRecvTransport,
  produceReturnAudio,
  consumeReturnAudio,
  consumePgmPeerAudio,
  produceAdminTalk,
  consumeAdminTalk,
  producePeerTalk,
  consumePeerTalk,
  consumeTalkbackAudio,
  consumeProgramAudio,
  setOnAir,
  setHlsEnabled,
  setClipRecordingEnabled,
  setProgramAudioMixEnabled,
  setAmbientVolume,
  reportAmbientLevel,
  startSrtOutput,
  stopSrtOutput,
  getActivePgmSlots,
  setReturnProducerPaused,
  setPgmSlotVolume,
  connectTransport,
  setPeerRtpCapabilities,
  subscribe,
  resumeConsumer,
  subscribeQcPreview,
  unsubscribeQcPreview,
  cleanupPeer,
  getViewerCount,
  getStats,
  resetAll,
};
