/**
 * QC Preview Manager
 *
 * Gives QC Editorial's 4-window monitor grid (web/qc.js) a LOW bitrate/
 * resolution HLS rendition of any stream, instead of the normal full-bitrate
 * WebRTC `subscribe` flow -- see the approved plan this was built from.
 *
 * Why this exists: mediasoup has no simulcast configured anywhere in this
 * stack (see mediasoup-config.js), so every WebRTC Consumer of a stream --
 * including a QC monitor cell -- costs the SAME full egress bitrate as a
 * real viewer. A QC operator watching 4 feeds at once therefore multiplied
 * server egress bandwidth by 4x, competing with the real SRT program
 * outputs. QC monitoring doesn't need WebRTC-grade latency, so this trades a
 * few seconds of latency (plain HLS, confirmed acceptable) for a much
 * smaller, constant bitrate PER STREAM (shared across however many QC
 * clients/cells are currently watching it, not multiplied).
 *
 * Architecture mirrors hls-manager.js's PlainTransport + gst-launch +
 * hlssink2 pattern closely, with one key difference: hls-manager.js's video
 * branch is a PASSTHROUGH remux (cheap, but can't reduce bitrate/
 * resolution). This pipeline actually DECODES and RE-ENCODES video (via
 * decodebin -> x264enc at a reduced resolution/bitrate) since that's the
 * entire point here. Audio is the same Opus -> AAC transcode as
 * hls-manager.js, just at a lower bitrate.
 *
 * Deliberately fully independent of hls-manager.js/streamHlsKeys/hlsWanted
 * (the existing full-bitrate HLS feature for TV/WebOS playback): separate
 * segment directory (HLS_DIR/qc/<key>/, vs HLS_DIR/<key>/), separate
 * internal key map, separate lifecycle (reference-counted by actual QC
 * viewers -- see mediasoup-manager.js's subscribeQcPreview/
 * unsubscribeQcPreview -- not a persisted on/off toggle). Segments are
 * served by the SAME nginx `location /hls/ { root /usr/share/nginx; }`
 * static block (confirmed it already serves arbitrary nested paths), so no
 * nginx/infra changes are needed.
 */

const { spawn } = require('child_process');
const crypto = require('crypto');
const dgram = require('dgram');
const fs = require('fs');
const path = require('path');

const HLS_DIR = process.env.HLS_DIR || '/app/data/hls';

// Reduced quality constants -- a starting point, easy to retune after
// watching this live (see the plan's "tradeoffs to validate" section).
// 480p/~700kbps video is plenty to judge framing/graphics/on-screen issues
// without materially contributing to server egress; 64kbps AAC is plenty to
// judge whether audio is present/roughly in sync, which is all QC needs.
const QC_PREVIEW_WIDTH = parseInt(process.env.QC_PREVIEW_WIDTH || '854', 10);
const QC_PREVIEW_HEIGHT = parseInt(process.env.QC_PREVIEW_HEIGHT || '480', 10);
const QC_PREVIEW_FPS = parseInt(process.env.QC_PREVIEW_FPS || '25', 10);
const QC_PREVIEW_VIDEO_BITRATE_KBPS = parseInt(process.env.QC_PREVIEW_VIDEO_BITRATE_KBPS || '700', 10);
const QC_PREVIEW_AUDIO_BITRATE = parseInt(process.env.QC_PREVIEW_AUDIO_BITRATE || '64000', 10);

// streamId -> { process, videoTransport, audioTransport, videoConsumer, audioConsumer, key, dir }
const sessions = new Map();

// streamId -> unguessable key, minted once (lazily) and kept for the life of
// this backend process -- NOT the same map as ws/signaling.js's
// streamHlsKeys/streamGuestKeys (this feature is fully independent, never
// exposed through those REST endpoints).
const previewKeys = new Map();

function _keyFor(streamId) {
  let key = previewKeys.get(streamId);
  if (!key) {
    key = crypto.randomBytes(9).toString('base64url');
    previewKeys.set(streamId, key);
  }
  return key;
}

/** Public URL path for `streamId`'s CURRENT preview key, regardless of
 * whether a pipeline is running right now -- callers should pair this with
 * isRunning() if they need to know whether it'll actually resolve. */
function getPlaylistUrl(streamId) {
  const key = previewKeys.get(streamId);
  if (!key) return null;
  return `/hls/qc/${encodeURIComponent(key)}/playlist.m3u8`;
}

// Same "bind to port 0, read it, close it" trick as hls-manager.js's own
// reserveUdpPort().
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

// Same caps-from-rtpParameters helper as hls-manager.js/srt-output-manager.js.
function rtpCapsFor(kind, rtpParameters) {
  const codec = rtpParameters.codecs[0];
  const encodingName = codec.mimeType.split('/')[1].toUpperCase();
  return `application/x-rtp,media=${kind},encoding-name=${encodingName},` +
    `payload=${codec.payloadType},clock-rate=${codec.clockRate}`;
}

// Same minimal, RTX-free capability set as hls-manager.js/srt-output-manager.js
// -- see srt-output-manager.js's own _plainRtpCapabilities for the full
// writeup of the real production bug this avoids (mediasoup auto-negotiating
// RTX onto a Consumer that gst-launch's plain `udpsrc` has no idea what to
// do with).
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

// Picks the right RTP depay/parse element pair for whatever this stream's
// video Producer actually negotiated (H.264 or H.265 -- VP8 is registered in
// mediasoup-config.js too, but never actually produced by any publisher/SRT
// input in this codebase, see srt-ingest-manager.js's videoRtpParameters and
// tools/publish.js). Unlike hls-manager.js (passthrough, so H.265 there is a
// hard "unsupported, skip" case), this pipeline decodes anyway via
// `decodebin`, so either codec works identically from here on.
function _videoDepayParse(videoMime) {
  const isHevc = videoMime === 'video/h265' || videoMime === 'video/hevc';
  return isHevc ? ['rtph265depay', '!', 'h265parse'] : ['rtph264depay', '!', 'h264parse'];
}

/**
 * Start (or restart, if already running) the low-bitrate QC preview for
 * `streamId`. `router` is mediasoup's Router, `videoProducer`/
 * `audioProducer` are that stream's CURRENT producers (audioProducer may be
 * null/undefined -- preview still works video-only). Returns the public
 * `/hls/qc/<key>/playlist.m3u8` URL path once gst-launch has been spawned
 * and its Consumers resumed.
 */
async function startQcPreview(streamId, router, videoProducer, audioProducer) {
  await stopQcPreview(streamId); // idempotent: replace any previous session cleanly

  if (!videoProducer || videoProducer.closed) {
    throw new Error(`No video producer to preview for stream=${streamId}`);
  }

  const key = _keyFor(streamId);
  const dir = path.join(HLS_DIR, 'qc', key);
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

  const videoMime = (videoProducer.rtpParameters?.codecs?.[0]?.mimeType || '').toLowerCase();
  const videoDepayParse = _videoDepayParse(videoMime);

  const gstArgs = [
    '-e', '-v',
    'hlssink2', 'name=hlssink',
    `location=${path.join(dir, 'segment%05d.ts')}`,
    `playlist-location=${path.join(dir, 'playlist.m3u8')}`,
    // Slightly wider window than the original attempt: hlssink2 cuts
    // segments on keyframe boundaries (see gop-size below), so with a 1s
    // GOP, real segment duration tracks ~1s regardless of this hint -- the
    // wider playlist-length/max-files gives the player (and this pipeline,
    // if it ever briefly falls behind) more slack before running dry.
    'target-duration=1', 'playlist-length=8', 'max-files=12',
    'udpsrc', `port=${videoPort}`, `caps=${rtpCapsFor('video', videoConsumer.rtpParameters)}`,
    // `latency=20`: this udpsrc is fed ONLY by a mediasoup PlainTransport on
    // the SAME host (127.0.0.1) -- no real network jitter to buffer for,
    // see hls-manager.js/srt-output-manager.js's own writeup of this exact
    // fix.
    '!', 'rtpjitterbuffer', 'latency=20',
    // `queue leaky=downstream` here is CRITICAL, not optional (confirmed by
    // a real production bug this fixes: without it, every stream's video
    // froze/dropped out and cells kept cycling through the no-signal
    // reconnect loop). udpsrc's own socket-read task and everything
    // downstream of it (depay/decode/scale/ENCODE/mux) all run on the SAME
    // thread unless a queue element creates a thread boundary -- and unlike
    // hls-manager.js's cheap passthrough remux, this pipeline's decode+
    // openh264enc re-encode step is real, bursty CPU work (keyframes cost
    // far more than P-frames). The instant that work falls behind for even
    // one frame, the SAME thread can't get back to reading the udpsrc
    // socket in time, the kernel's UDP receive buffer fills up, and RTP
    // packets start getting dropped -- exactly the "Received invalid RTP
    // payload, dropping" warnings seen in the field, which cascade into
    // decode errors, frozen video, and endless client-side reconnects. A
    // queue here (same `leaky=downstream`/unbounded-time settings as
    // srt-output-manager.js's own queue, see its own writeup of the
    // identical thread-blocking symptom) gives intake ITS OWN thread, so a
    // momentary CPU stall drops a few STALE frames from the queue instead
    // of ever blocking the socket read.
    '!', 'queue', 'leaky=downstream', 'max-size-buffers=0', 'max-size-bytes=0', 'max-size-time=1000000000',
    '!', ...videoDepayParse, 'config-interval=-1',
    // Unlike hls-manager.js's passthrough (h264parse straight to hlssink),
    // this ACTUALLY decodes (decodebin auto-selects the right decoder for
    // whichever codec videoDepayParse above produced) then re-encodes at a
    // reduced resolution/bitrate -- the entire point of this module.
    '!', 'decodebin',
    '!', 'videoconvert', '!', 'videoscale', '!', 'videorate',
    // `format=I420` explicitly: openh264enc's sink pad only accepts I420
    // raw video -- forcing it here (rather than leaving format negotiation
    // implicit) guarantees videoconvert lands on exactly what it needs,
    // regardless of whatever raw format decodebin's decoder happens to
    // natively produce for this stream's codec.
    '!', `video/x-raw,format=I420,width=${QC_PREVIEW_WIDTH},height=${QC_PREVIEW_HEIGHT},framerate=${QC_PREVIEW_FPS}/1`,
    // `x264enc` (gst-plugins-ugly) is NOT installed in this image (confirmed
    // via gst-inspect-1.0 -- only gst-plugins-bad's `openh264enc` is
    // available) -- hence this encoder instead of the more commonly
    // documented x264enc. Property names/units differ: `bitrate` here is in
    // bits/sec (not kbit/s), `gop-size` is the keyframe interval (not
    // `key-int-max`), and `complexity=0` is openh264's fastest/lowest-CPU
    // preset (closest equivalent to x264enc's `speed-preset=ultrafast`).
    // `rate-control=1` ('bitrate' mode) makes the `bitrate` property actually
    // apply -- the element's own default ('quality' mode) ignores it.
    // `gop-size` = 1 second of frames (not hls-manager.js's longer GOPs):
    // a tighter keyframe interval means hlssink2 cuts shorter segments and
    // any player/pipeline hiccup resyncs on the NEXT keyframe a lot sooner.
    '!', 'openh264enc', `bitrate=${QC_PREVIEW_VIDEO_BITRATE_KBPS * 1000}`,
    'rate-control=1', 'complexity=0', `gop-size=${QC_PREVIEW_FPS}`,
    '!', 'h264parse', 'config-interval=-1',
    // `alignment=au` required once an audio branch also muxes into the same
    // hlssink2-internal muxer -- see hls-manager.js's own writeup of this
    // exact bug (silent video starvation without it).
    '!', 'video/x-h264,stream-format=byte-stream,alignment=au',
    '!', 'hlssink.video',
  ];
  if (audioConsumer) {
    gstArgs.push(
      'udpsrc', `port=${audioPort}`, `caps=${rtpCapsFor('audio', audioConsumer.rtpParameters)}`,
      // Same queue/thread-decoupling rationale as the video branch above --
      // cheap insurance even though audio transcode alone is rarely the
      // bottleneck, so the audio branch never stalls the shared process in
      // a way that starves the video branch's own thread scheduling.
      '!', 'rtpjitterbuffer', 'latency=20',
      '!', 'queue', 'leaky=downstream', 'max-size-buffers=0', 'max-size-bytes=0', 'max-size-time=1000000000',
      '!', 'rtpopusdepay', '!', 'opusdec',
      '!', 'audioconvert', '!', 'audioresample',
      '!', 'voaacenc', `bitrate=${QC_PREVIEW_AUDIO_BITRATE}`, '!', 'aacparse',
      '!', 'hlssink.audio',
    );
  }

  const proc = spawn('gst-launch-1.0', gstArgs, { stdio: ['ignore', 'pipe', 'pipe'] });
  proc.stdout.on('data', (d) => console.log(`[QcPreview:${streamId}] ${d.toString().trim()}`));
  proc.stderr.on('data', (d) => console.log(`[QcPreview:${streamId}] ${d.toString().trim()}`));
  proc.on('exit', (code) => {
    console.log(`[QcPreview:${streamId}] gst-launch exited (code=${code})`);
    if (sessions.get(streamId)?.process === proc) sessions.delete(streamId);
  });

  sessions.set(streamId, { process: proc, videoTransport, audioTransport, videoConsumer, audioConsumer, key, dir });

  // Resume only after gst-launch is spawned (udpsrc up), same margin of
  // safety as hls-manager.js/srt-output-manager.js.
  await videoConsumer.resume();
  if (audioConsumer) await audioConsumer.resume();

  // No RTCP/PLI feedback path back from gst-launch -- request a keyframe
  // explicitly so decodebin has an IDR to start from immediately instead of
  // waiting for the publisher's encoder to keyframe on its own.
  await videoConsumer.requestKeyFrame();

  console.log(`[QcPreview] ${streamId}: started (video=${videoPort}${audioPort ? ` audio=${audioPort}` : ''}) -> ${dir}`);
  return getPlaylistUrl(streamId);
}

/** Stop the QC preview for `streamId` (no-op if not running) and remove its
 * segment files. Does NOT forget the minted key -- a later restart reuses
 * the same URL, same convention as the other managers' "desired state
 * survives republish" keys. */
function stopQcPreview(streamId) {
  const s = sessions.get(streamId);
  if (!s) return;
  sessions.delete(streamId);
  try { s.process.kill('SIGTERM'); } catch (_) {}
  try { s.videoConsumer?.close(); } catch (_) {}
  try { s.audioConsumer?.close(); } catch (_) {}
  try { s.videoTransport?.close(); } catch (_) {}
  try { s.audioTransport?.close(); } catch (_) {}
  try { fs.rmSync(s.dir, { recursive: true, force: true }); } catch (_) {}
  console.log(`[QcPreview] ${streamId}: stopped`);
}

function isRunning(streamId) {
  return sessions.has(streamId);
}

function stopAll() {
  for (const streamId of [...sessions.keys()]) stopQcPreview(streamId);
}

module.exports = { startQcPreview, stopQcPreview, getPlaylistUrl, isRunning, stopAll };
