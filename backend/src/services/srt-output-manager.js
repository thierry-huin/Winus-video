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

// Reverted: deliberately delaying video here (even up to 820ms) produced no
// perceptible change at the external decoder, and a live test confirmed
// video and ambient audio were ALREADY correctly in sync on their own --
// the delay is isolated to the PGM commentator's own audio branch, which
// this output never touches directly (see program-audio-mixer.js). Back to
// the plain loopback-only floor (see the audio branch below for the same
// rationale) -- no artificial compensation here.
const VIDEO_SYNC_DELAY_MS = 20;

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

// Builds a minimal, explicit RTP capability set containing ONLY `producer`'s
// own codec (exact mimeType/clockRate/channels/parameters), with an EMPTY
// rtcpFeedback array, instead of handing the Router's full rtpCapabilities
// to transport.consume() -- which is what a real WebRTC viewer's own
// (actually negotiated, browser-reported) capabilities would normally be
// used for, not a stand-in for "just give me everything".
//
// Root cause of a real production bug this fixes: router.rtpCapabilities
// advertises EVERYTHING the router supports, including RTX + nack/pli/fir
// feedback for video -- mediasoup auto-negotiated RTX onto this Consumer
// as a result, even though gst-launch's own `udpsrc ! rtpjitterbuffer !
// ...` never asked for it and has no idea what to do with it. Confirmed in
// the field via a one-off debug dump of videoConsumer.rtpParameters: it
// came back with a SECOND codec entry (`video/rtx`, payloadType 101,
// apt=100) and nine WebRTC-only header extensions, none of which this
// pipeline needs. The instant mediasoup saw ANY loss/jitter on the
// internal loopback relay (even the kernel-buffer overflow from a slow
// downstream SRT link, see the `queue leaky=downstream` comment above) it
// started sending RTX-wrapped retransmissions on that second payload type
// -- which udpsrc's caps (declared for the PRIMARY payload type only)
// rejected outright as "invalid RTP payload", on top of the original lost
// packets. Net effect: close to total video loss while audio (mediasoup
// never auto-adds RTX for Opus) kept flowing fine -- exactly the "SRT
// connects but only ~130kbps, no picture" symptom. Passing this minimal,
// RTX-free capability set means mediasoup never negotiates RTX for this
// Consumer in the first place, so it never has anything to retransmit.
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
    rtpCapabilities: _plainRtpCapabilities(videoProducer),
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
      rtpCapabilities: _plainRtpCapabilities(audioProducer),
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
  // `queue leaky=downstream` right before `mux.` on EACH branch: a plain
  // gst-launch chain with no queue runs udpsrc's own read loop and srtsink's
  // network write on the SAME thread, so if the OUTBOUND srtsink write ever
  // blocks/slows down (congested/bandwidth-limited link to the receiver --
  // this is a caller connecting out over the public internet, not a
  // controlled LAN), that backpressure propagates all the way back and
  // stalls udpsrc's socket reads too. Confirmed in the field: the kernel's
  // UDP receive buffer for the video port filled up and started dropping
  // packets by the tens of thousands (`cat /proc/net/udp`'s drops column),
  // which is what rtpjitterbuffer's "Received invalid RTP payload" warnings
  // actually were -- not a caps/codec problem, but packets arriving stale/
  // out-of-order once udpsrc finally got to read a backed-up kernel buffer.
  // Symptom from the SRT receiver's side: connects fine (TS data IS
  // flowing) but shows a black picture, since what little video data makes
  // it through is corrupted. A `queue` runs its OWN streaming thread
  // (that's the whole point of the element), so inserting one here fully
  // decouples local RTP intake from the outbound SRT push -- a slow/
  // congested link now just makes this queue drop ITS OWN old buffers
  // (bounded to max-size-time below) instead of ever blocking udpsrc.
  const gstArgs = [
    '-e', '-v',
    'mpegtsmux', 'name=mux', 'alignment=7',
    '!', 'srtsink', `uri=${_srtUri(outputRow)}`, `latency=${outputRow.latency_ms || 200}`,
    ..._srtStreamIdArgs(outputRow),
    'udpsrc', `port=${videoPort}`, `caps=${rtpCapsFor('video', videoConsumer.rtpParameters)}`,
    // `latency=${VIDEO_SYNC_DELAY_MS}` (GStreamer's rtpjitterbuffer default
    // is 200ms; a bare loopback hop only needs ~20ms, see the audio branch
    // below and program-audio-mixer.py's own writeup of that fix). Video is
    // a straight passthrough remux with no transcode, while audio (when
    // program audio mixing is on) makes a full extra round trip through
    // program-audio-mixer.py (decode+mix+re-encode) PLUS this output's own
    // Opus->AAC transcode below -- each step has real algorithmic encoder/
    // decoder latency that passthrough video simply never pays. Rather than
    // trying to shave that inherent codec latency down further (diminishing
    // returns), rtpjitterbuffer is the right, idiomatic place to instead
    // hold video back by the SAME amount so the two re-align at the muxer --
    // unlike an `identity ts-offset=...` hack, rtpjitterbuffer's `latency`
    // is correctly reported through GStreamer's normal latency
    // query/negotiation, so mpegtsmux downstream knows to actually wait for
    // it. This only delays THIS output's video -- it never touches the
    // audio pipeline, any other output, or the stream's live WebRTC/HLS/
    // clip-recording viewers.
    '!', 'rtpjitterbuffer', `latency=${VIDEO_SYNC_DELAY_MS}`, '!', videoDepay, '!', videoParse, 'config-interval=-1',
    // `alignment=au` is REQUIRED here, not optional: without it, h264parse
    // (with config-interval=-1 above, needed so a decoder joining mid-stream
    // ever gets SPS/PPS at all) emits the SPS, PPS, and each slice NAL of a
    // single video frame as SEPARATE buffers instead of one combined
    // access-unit buffer. mpegtsmux (a GstAggregator subclass) only pulls
    // ONE buffer per sink pad per aggregation cycle -- with audio ALSO
    // active on its own sink pad, that cycle rate ends up paced to roughly
    // audio's own frame rate, so most cycles only ever pick up a lone SPS/
    // PPS fragment (a few bytes) while the actual slice data for that same
    // frame sits one buffer behind, perpetually arriving "next cycle" and
    // never catching up. Net effect, confirmed in the field via per-stage
    // identity probes: real decodable video was reaching h264parse's output
    // at full rate (matching mediasoup's own ~5Mbps Consumer stats) but
    // ZERO buffers ever reached the muxer once audio was also present (a
    // video-only output on the same source worked perfectly) -- explaining
    // the "SRT connects, ~135kbps, no picture" symptom exactly: only audio
    // (whose aacparse output is already one-buffer-per-frame) ever actually
    // got through. Forcing alignment=au here makes h264parse itself merge
    // SPS+PPS+slice into the ONE buffer mpegtsmux's cycle expects.
    '!', `${isHevc ? 'video/x-h265' : 'video/x-h264'},stream-format=byte-stream,alignment=au`,
    '!', 'queue', 'leaky=downstream', 'max-size-buffers=0', 'max-size-bytes=0', 'max-size-time=1000000000',
    '!', 'mux.',
  ];
  if (audioConsumer) {
    gstArgs.push(
      'udpsrc', `port=${audioPort}`, `caps=${rtpCapsFor('audio', audioConsumer.rtpParameters)}`,
      '!', 'rtpjitterbuffer', 'latency=20', '!', 'rtpopusdepay', '!', 'opusdec',
      '!', 'audioconvert', '!', 'audioresample',
      '!', 'voaacenc', 'bitrate=128000', '!', 'aacparse',
      '!', 'queue', 'leaky=downstream', 'max-size-buffers=0', 'max-size-bytes=0', 'max-size-time=1000000000',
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

  // This Consumer lives on a PlainTransport feeding gst-launch via plain
  // UDP -- unlike a browser's WebRTC Consumer, there's no RTCP feedback
  // loop (PLI) flowing back from gst-launch to ask the Producer for a
  // keyframe. Without this, h264parse/h265parse has nothing decodable to
  // remux (no SPS/PPS/IDR) until the publisher's own encoder happens to
  // emit its next keyframe on its own -- which, if the encoder only
  // keyframes on-demand (e.g. in response to a WebRTC viewer's PLI) rather
  // than on a short fixed interval, may never happen by itself. Symptom
  // without this: SRT handshake/connection succeeds (TS data is flowing)
  // but the decoder shows a permanently black picture. Mirrors what every
  // WebRTC viewer's own Consumer gets for free via its browser's PLI.
  await videoConsumer.requestKeyFrame();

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
