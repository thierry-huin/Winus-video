/**
 * HLS Output Manager
 *
 * Lets any live stream ALSO be served as HLS (.m3u8 + .ts segments), in
 * parallel to the normal low-latency WebRTC path, for playback on devices
 * that can't do WebRTC (e.g. an LG WebOS TV's browser) -- see web/hls.html.
 *
 * Architecture (see the approved plan for the full rationale): this does
 * NOT touch the publisher machine at all. The backend already holds the
 * exact same mediasoup video/audio Producer used to serve every WebRTC
 * viewer -- we just add ONE MORE Consumer of it, on a dedicated PlainTransport
 * pointed at a local UDP port, and feed that into a single gst-launch-1.0
 * process per stream:
 *   - Video: PASSTHROUGH remux only (h264parse, no decode/re-encode) --
 *     the H264 bytes are already encoded for WebRTC, so this costs
 *     essentially nothing. A server-side re-encode (x264enc) was tried to
 *     chase compatibility with one specific Smart TV's native decoder, but
 *     was reverted by design decision: the publisher's encode settings
 *     can't change (would hurt its processing speed), and recoding costs
 *     real server CPU for a benefit that only helps some problem devices.
 *     If the publisher outputs 25p/30p, HLS works broadly as-is; 50p/60p
 *     may simply not work on every device, which is an accepted tradeoff.
 *   - Audio: Opus -> AAC transcode (voaacenc) -- unavoidable, since HLS/TV
 *     playback overwhelmingly expects AAC, not Opus. Cheap (audio-only).
 *   - hlssink2 (confirmed available in this image's gstreamer1.0-plugins-bad;
 *     hlssink3 is NOT packaged on Debian bookworm) accepts 'video' and
 *     'audio' request pads DIRECTLY and muxes to MPEG-TS internally (via its
 *     child splitmuxsink) -- no separate mpegtsmux element needed.
 *
 * The on-screen "stream name + g2g" overlay is intentionally NOT burned into
 * the video here -- see web/hls.html, which renders it as a plain HTML/CSS
 * layer instead (zero extra server transcode cost, trivially restylable).
 */

const { spawn } = require('child_process');
const dgram = require('dgram');
const fs = require('fs');
const path = require('path');

const HLS_DIR = process.env.HLS_DIR || '/app/data/hls';

// streamId -> { process, videoTransport, audioTransport, videoConsumer,
//               audioConsumer, key, dir }
const sessions = new Map();

// Same "bind to port 0, read it, close it" trick used by installer/tools/
// publish.js's reserveUdpPort() -- picks a free local UDP port for
// gst-launch's udpsrc to listen on, which we then tell mediasoup's
// PlainTransport to send RTP to.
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

// Builds the `application/x-rtp,...` caps GStreamer's udpsrc needs, straight
// from the mediasoup Consumer's own negotiated rtpParameters -- so this
// always matches whatever the router actually negotiated (H264 profile,
// payload type, etc.), never a hardcoded guess.
function rtpCapsFor(kind, rtpParameters) {
  const codec = rtpParameters.codecs[0];
  const encodingName = codec.mimeType.split('/')[1].toUpperCase();
  return `application/x-rtp,media=${kind},encoding-name=${encodingName},` +
    `payload=${codec.payloadType},clock-rate=${codec.clockRate}`;
}

// Builds a minimal, explicit RTP capability set containing ONLY `producer`'s
// own codec, with an EMPTY rtcpFeedback array, instead of handing the
// Router's full rtpCapabilities to transport.consume() (see
// srt-output-manager.js's own _plainRtpCapabilities for the full writeup).
// router.rtpCapabilities advertises RTX + nack/pli/fir for video, which
// mediasoup would otherwise auto-negotiate onto this Consumer even though
// gst-launch's own `udpsrc ! rtpjitterbuffer ! ...` has no idea what to do
// with an RTX-wrapped retransmission (confirmed root cause of a real
// black-picture/corrupted-video bug in the sibling srt-output-manager.js --
// same Consumer pattern, so the same latent bug applies here).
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
 * Start (or restart, if already running) HLS output for `streamId`.
 * `router` is mediasoup's Router (see mediasoup-manager.js's getRouter()),
 * `videoProducer`/`audioProducer` are that stream's CURRENT producers
 * (audioProducer may be null/undefined -- HLS still works video-only).
 * `key` is the unguessable per-stream key (see signaling.js's
 * streamHlsKeys) used to namespace the segment directory, so the URL alone
 * doesn't leak the human-readable streamId.
 */
async function startHls(streamId, router, videoProducer, audioProducer, key) {
  await stopHls(streamId); // idempotent: replace any previous session cleanly

  if (!videoProducer || videoProducer.closed) {
    throw new Error(`No video producer to serve HLS from for stream=${streamId}`);
  }

  // HEVC (H.265) safety net: this pipeline's video branch is a fixed H.264
  // passthrough (rtph264depay/h264parse below) -- an HEVC Producer would
  // just feed it garbage. The GUI (installer/video_publisher.py) already
  // auto-disables/unchecks the HLS checkbox whenever HEVC is selected, but
  // this is enforced here too (silently, with a clear log line) so a stale
  // hlsWanted entry from before a codec switch -- or any other future
  // caller of startHls() -- can never actually launch a broken pipeline.
  const videoMime = (videoProducer.rtpParameters?.codecs?.[0]?.mimeType || '').toLowerCase();
  if (videoMime === 'video/h265' || videoMime === 'video/hevc') {
    console.log(`[HLS] ${streamId}: skipped -- HEVC (H.265) video is not supported by this HLS pipeline (H.264-only passthrough)`);
    return;
  }

  const dir = path.join(HLS_DIR, key);
  fs.mkdirSync(dir, { recursive: true });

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

  const gstArgs = [
    '-e', '-v',
    'hlssink2', 'name=hlssink',
    `location=${path.join(dir, 'segment%05d.ts')}`,
    `playlist-location=${path.join(dir, 'playlist.m3u8')}`,
    // playlist-length/max-files used to be 6/8 -- with segments actually
    // landing around ~1s each (hlssink2 cuts on keyframe boundaries, so
    // real duration tracks the publisher's keyframe interval, not this
    // target-duration hint), that only kept 6-8 SECONDS of video on disk.
    // Confirmed in the field: WebOS stuck on a black frame and VLC quitting
    // immediately, both consistent with the player's first few segment
    // fetches 404ing because totally normal startup/network/TLS latency
    // (a few seconds) was enough for the manifest's oldest segments to
    // already be rotated out and deleted before the player could GET them.
    // Widening the window trades a bit more live latency (a handful of
    // extra seconds, fine for passive TV viewing) for not racing every
    // single player's startup against our own segment-deletion clock.
    'target-duration=2', 'playlist-length=12', 'max-files=20',
    'udpsrc', `port=${videoPort}`, `caps=${rtpCapsFor('video', videoConsumer.rtpParameters)}`,
    // `latency=20` (GStreamer's rtpjitterbuffer default is 200ms): this
    // udpsrc is fed ONLY by a mediasoup PlainTransport on the SAME host
    // (127.0.0.1) -- no real network jitter to buffer for, see
    // program-audio-mixer.py/srt-output-manager.js's own writeup of this
    // exact fix (reduces end-to-end latency and audio/video sync drift).
    '!', 'rtpjitterbuffer', 'latency=20', '!', 'rtph264depay', '!', 'h264parse', 'config-interval=-1',
    // `alignment=au` is REQUIRED, not optional, once an audio branch is ALSO
    // muxing into the same (hlssink2-internal, mpegtsmux-based) sink: without
    // it, h264parse emits the SPS, PPS, and each slice NAL of one video frame
    // as SEPARATE buffers, and the muxer (a GstAggregator subclass) only
    // pulls ONE buffer per sink pad per aggregation cycle -- confirmed in the
    // field (see srt-output-manager.js's own writeup of this exact bug) to
    // silently starve ALL real video data while only tiny SPS/PPS fragments
    // get muxed, every cycle, forever. Forcing alignment=au here makes
    // h264parse itself merge SPS+PPS+slice into the ONE buffer per frame the
    // muxer's cycle expects.
    '!', 'video/x-h264,stream-format=byte-stream,alignment=au',
    '!', 'hlssink.video',
  ];
  if (audioConsumer) {
    gstArgs.push(
      'udpsrc', `port=${audioPort}`, `caps=${rtpCapsFor('audio', audioConsumer.rtpParameters)}`,
      '!', 'rtpjitterbuffer', 'latency=20', '!', 'rtpopusdepay', '!', 'opusdec',
      '!', 'audioconvert', '!', 'audioresample',
      '!', 'voaacenc', 'bitrate=128000', '!', 'aacparse',
      '!', 'hlssink.audio',
    );
  }

  const proc = spawn('gst-launch-1.0', gstArgs, { stdio: ['ignore', 'pipe', 'pipe'] });
  proc.stdout.on('data', (d) => console.log(`[HLS:${streamId}] ${d.toString().trim()}`));
  proc.stderr.on('data', (d) => console.log(`[HLS:${streamId}] ${d.toString().trim()}`));
  proc.on('exit', (code) => {
    console.log(`[HLS:${streamId}] gst-launch exited (code=${code})`);
    if (sessions.get(streamId)?.process === proc) sessions.delete(streamId);
  });

  sessions.set(streamId, { process: proc, videoTransport, audioTransport, videoConsumer, audioConsumer, key, dir });

  // Resume only after gst-launch is spawned (udpsrc up), same margin of
  // safety already used elsewhere in this codebase (e.g. publish.js's
  // native Decklink audio branch) to avoid mediasoup pushing the first few
  // RTP packets into a socket nobody is listening on yet.
  await videoConsumer.resume();
  if (audioConsumer) await audioConsumer.resume();

  // Same reasoning as srt-output-manager.js's own requestKeyFrame() call:
  // this Consumer has no RTCP/PLI feedback path back from gst-launch, so
  // without an explicit request here h264parse may have no SPS/PPS/IDR to
  // remux until the publisher's encoder happens to keyframe on its own.
  await videoConsumer.requestKeyFrame();

  console.log(`[HLS] ${streamId}: started (video=${videoPort}${audioPort ? ` audio=${audioPort}` : ''}) -> ${dir}`);
}

/** Stop HLS output for `streamId` (no-op if not running) and remove its segment files. */
function stopHls(streamId) {
  const s = sessions.get(streamId);
  if (!s) return;
  sessions.delete(streamId);
  try { s.process.kill('SIGTERM'); } catch (_) {}
  try { s.videoConsumer?.close(); } catch (_) {}
  try { s.audioConsumer?.close(); } catch (_) {}
  try { s.videoTransport?.close(); } catch (_) {}
  try { s.audioTransport?.close(); } catch (_) {}
  try { fs.rmSync(s.dir, { recursive: true, force: true }); } catch (_) {}
  console.log(`[HLS] ${streamId}: stopped`);
}

function isRunning(streamId) {
  return sessions.has(streamId);
}

function stopAll() {
  for (const streamId of [...sessions.keys()]) stopHls(streamId);
}

module.exports = { startHls, stopHls, isRunning, stopAll };
