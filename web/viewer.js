// Winus Video Viewer — with login + single stream fullscreen
const baseUrl = `${location.protocol}//${location.host}`;
const wsUrl = `wss://${location.host}/ws`;
let ws, device, transport, peerId, authToken, userRole;
// The logged-in username itself (NOT persisted server-side per-connection,
// see the JWT's 'user' claim) -- needed so a 'publisher' account can tell
// WHICH of the streams listed in the admin panel are its own (compared
// against each stream's metadata.user, set server-side from 'produce' in
// ws/signaling.js) vs someone else's, see renderAdminStreamsList.
let currentUsername = null;
let activeConsumer = null;
let activeStreamId = null;

// ── Guest link (?s=<streamId>&k=<key>) ──
// Passwordless, single-stream access for people who shouldn't have to deal
// with accounts (e.g. commentators). See startGuestViewer() below.
let streamLocked = false;
let lockedStreamId = null;
let guestAuth = null; // { streamId, key } while using a guest link
let channelStatus = {};
let streamNames = JSON.parse(localStorage.getItem('winus-stream-names') || '{}');
let requestSeq = 0;
const pending = new Map();

// ── Return audio (Mic/PGM + Talkback) ──
let sendTransport = null;
let pgmProducer = null;
let talkbackProducer = null;
let micOn = false;
let talkbackOn = false;
// PGM "cross-monitor": while this viewer is an active PGM speaker, it also
// consumes (and plays) the audio of every OTHER active PGM speaker on the
// same stream, over the SAME recvTransport already used for the main video/
// audio subscription. pgmOwnSlot is set from produceReturn's response (see
// ensureSendTransport's 'produce' handler) so we never try to consume
// ourselves; pgmPeerAudioEls maps slot -> { consumer, audioEl }.
let pgmOwnSlot = null;
const pgmPeerAudioEls = new Map();
// Per-listener volume for each OTHER active PGM speaker's cross-monitor
// audio (see consumePgmPeerSlot/renderPgmPeerVolumeControls) -- adjusting
// an HTMLMediaElement's .volume is purely local to THIS browser, so this
// only ever changes what THIS commentator hears, never anyone else's mix.
// Deliberately NOT persisted (localStorage): always starts at 100% on a
// fresh page load, but kept in memory for the rest of the session so a
// brief reconnect (slot's audio element torn down/recreated) doesn't
// silently reset a mid-session adjustment.
const pgmPeerVolumes = new Map(); // slot -> 0..1
// Admin -> viewer private talk: the admin's OWN outgoing producer (set while
// they hold down a per-slot "talk" button in the admin panel), and, on the
// RECEIVING viewer's side, the consumer+<audio> currently playing whichever
// admin is talking to them. See startAdminTalk/stopAdminTalk (admin side)
// and consumeAdminTalkAudio/stopAdminTalkAudio (viewer side) below.
let adminTalkProducer = null;
let adminTalkPressed = false;
let adminTalkAudio = null;
// Guest -> guest Latch talk (see togglePeerTalk/startPeerTalk/stopPeerTalk):
// click a peer's "Hablar" button to start, click it again (or a DIFFERENT
// peer's button) to stop/switch -- restores Mic to whatever it was right
// before talking started once it ends -- peerTalkOn is consulted by
// applyPgmState() alongside micOn/talkbackOn for exactly that reason.
let peerTalkProducer = null;
let peerTalkPressed = false;
let peerTalkOn = false;
let peerTalkTargetSlot = null;
// On the RECEIVING end: the consumer+<audio> currently playing whichever
// fellow commentator is Latch-talking to us (see consumePeerTalkAudio).
let peerTalkAudio = null;
// Viewer -> admin Talkback (reverse of the above): while logged in as
// admin/superadmin, plays whichever guest-link viewer is currently holding
// Talkback on a given stream, pushed via 'talkbackAudioChanged'. Keyed by
// streamId since an admin may have several streams' rows visible at once.
const talkbackFromViewerAudioEls = new Map();
// Admin PGM "listen" (monitor-only, never talks back): the ONE stream (if
// any) whose PGM the admin is currently listening to, plus one Consumer/
// <audio> per currently-active slot on it. Only one stream at a time --
// starting a new one stops whichever was previously playing. Reuses the
// same 'consumePgmPeer' request as the PGM cross-monitor feature (see
// consumePgmPeerAudio server-side), since an admin is never itself a PGM
// speaker so there's no "own slot" to skip.
let pgmListenStreamId = null;
const pgmListenAudioEls = new Map(); // slot -> { consumer, audioEl }
// Admin "Escuchar Programa" (see toggleProgramListen): the ONE stream (if
// any) whose REAL final program audio (stream.audioProducer -- ambient, or
// ambient+PGM mixed, see consumeProgramAudio server-side) the admin is
// currently listening to. Deliberately separate state from pgmListenStreamId
// above (which only ever exposes raw, unmixed per-slot commentator audio) --
// both can be active for DIFFERENT streams at once, but not for the SAME
// stream (would just be a confusing double-up of the same commentator audio).
let programListenStreamId = null;
let programListenAudioEl = null; // { consumer, audioEl } -- single Producer, not per-slot
// Guards against the admin panel's periodic full re-render (see
// renderAdminStreamsList) yanking out from under an in-progress slider drag
// or held "talk" button press -- replacing those DOM nodes mid-interaction
// breaks the browser's pointer capture, making them feel unresponsive.
// Self-healing: if the mouse/touch is ever released OUTSIDE the page (e.g.
// dragged off the browser window entirely), no mouseup/touchend DOM event
// fires at all -- none of our onmouseup/onmouseleave/touchend handlers, nor
// the document-level safety net below, would ever run, permanently stuck
// with the panel (VU meters, slider positions, and the Talkback light)
// frozen forever. adminPanelHoldTimer guarantees it auto-clears (and
// immediately re-renders with whatever's current) a few seconds after the
// last hold-start, regardless of whether a matching hold-end ever arrives.
let adminPanelSuspendRender = false;
let adminPanelHoldTimer = null;
function adminPanelHoldStart() {
  adminPanelSuspendRender = true;
  clearTimeout(adminPanelHoldTimer);
  adminPanelHoldTimer = setTimeout(adminPanelHoldEnd, 4000);
}
function adminPanelHoldEnd() {
  clearTimeout(adminPanelHoldTimer);
  const wasSuspended = adminPanelSuspendRender;
  adminPanelSuspendRender = false;
  // Don't wait for the next unrelated broadcast to reflect the panel's
  // current (possibly stale-while-suspended) state -- refresh right away.
  if (wasSuspended) renderAdminStreamsList();
}

// ── Per-device admin "Streams" panel preferences: custom drag-and-drop
// order of stream cards, and which ones have their audio mixer expanded
// (vs collapsed down to just the title) -- explicitly per-browser/device,
// NOT synced server-side, same "each workstation keeps its own layout"
// convention as web/qc.js's own "qc-monitor-prefs".
let adminStreamOrder = [];
let adminHiddenMixers = new Set();
try {
  const savedAdminStreamPrefs = JSON.parse(localStorage.getItem('admin-stream-prefs') || 'null');
  if (savedAdminStreamPrefs) {
    if (Array.isArray(savedAdminStreamPrefs.order)) adminStreamOrder = savedAdminStreamPrefs.order;
    if (Array.isArray(savedAdminStreamPrefs.hiddenMixers)) adminHiddenMixers = new Set(savedAdminStreamPrefs.hiddenMixers);
  }
} catch (_) {}

function saveAdminStreamPrefs() {
  try {
    localStorage.setItem('admin-stream-prefs', JSON.stringify({
      order: adminStreamOrder,
      hiddenMixers: [...adminHiddenMixers],
    }));
  } catch (_) {}
}

// Orders `streams` by the admin's own saved drag-and-drop order (see
// handleStreamDrop below). Any stream NOT yet in that saved order (e.g. one
// that just went live for the first time) is appended at the end, keeping
// its original relative position among other not-yet-ordered streams (a
// stable sort, keyed by original index as the tiebreaker).
function sortStreamsForAdmin(streams) {
  const index = new Map(adminStreamOrder.map((id, i) => [id, i]));
  return streams
    .map((s, i) => ({ s, i }))
    .sort((a, b) => {
      const ai = index.has(a.s.streamId) ? index.get(a.s.streamId) : Infinity;
      const bi = index.has(b.s.streamId) ? index.get(b.s.streamId) : Infinity;
      return ai !== bi ? ai - bi : a.i - b.i;
    })
    .map(({ s }) => s);
}

// Checkbox next to each stream's title (see renderAdminStreamsList): when
// unticked, the card collapses down to just its drag handle + checkbox +
// title, hiding the links row and the whole audio mixer (PGM/Ambiente
// faders, connected guests, Forzar cierre) -- lets an admin managing many
// streams declutter down to only the ones they're actively mixing, without
// losing track of which OTHER streams exist.
function toggleMixerVisibility(streamId, visible) {
  if (visible) adminHiddenMixers.delete(streamId);
  else adminHiddenMixers.add(streamId);
  saveAdminStreamPrefs();
  renderAdminStreamsList();
}

// ── Drag-and-drop reordering of stream cards ──
// Native HTML5 DnD, deliberately gated to start ONLY from the small ⠿
// handle (see its onmousedown/onmouseup below, which flip the card's OWN
// `draggable` attribute just-in-time) rather than making the whole card
// draggable from anywhere -- a stream card is packed with its own
// interactive controls (faders, push-to-talk buttons, the visibility
// checkbox above), and a click-drag starting on any of those should never
// be mistaken for a card-reorder gesture.
let draggedStreamId = null;

function handleStreamDragStart(event, streamId) {
  draggedStreamId = streamId;
  event.dataTransfer.effectAllowed = 'move';
  // Firefox refuses to start a drag at all unless setData is called.
  try { event.dataTransfer.setData('text/plain', streamId); } catch (_) {}
  event.currentTarget.classList.add('dragging');
  // Same "don't let a live re-render yank the DOM out from under an
  // in-progress gesture" guard the volume faders already use (see
  // adminPanelHoldStart's own docs) -- also gets its self-healing 4s
  // timeout for free if dragend somehow never fires.
  adminPanelHoldStart();
}

function handleStreamDragEnd(event) {
  event.currentTarget.classList.remove('dragging');
  event.currentTarget.setAttribute('draggable', 'false');
  document.querySelectorAll('.stream-card.drag-over').forEach((el) => el.classList.remove('drag-over'));
  draggedStreamId = null;
  adminPanelHoldEnd();
}

function handleStreamDragEnter(event) {
  event.preventDefault();
  event.currentTarget.classList.add('drag-over');
}

function handleStreamDragLeave(event) {
  event.currentTarget.classList.remove('drag-over');
}

function handleStreamDrop(event, targetStreamId) {
  event.preventDefault();
  event.currentTarget.classList.remove('drag-over');
  const draggedId = draggedStreamId;
  if (!draggedId || draggedId === targetStreamId) return;
  // Snapshot the CURRENT on-screen order (not just adminStreamOrder, which
  // may not yet mention every live stream) so the drop always reflects
  // exactly what the admin just saw and dragged, regardless of how many
  // streams have never been manually reordered before.
  const order = sortStreamsForAdmin(lastStreams).map((s) => s.streamId);
  const fromIdx = order.indexOf(draggedId);
  if (fromIdx === -1) return;
  order.splice(fromIdx, 1);
  const toIdx = order.indexOf(targetStreamId);
  order.splice(toIdx === -1 ? order.length : toIdx, 0, draggedId);
  adminStreamOrder = order;
  saveAdminStreamPrefs();
  renderAdminStreamsList();
}

// Optional display name the viewer can type ("Tu nombre" field near Mic/Talkback)
// so the admin's PGM slot list shows something more useful than the account
// username -- especially for guest links, where peerUser is the same generic
// "guest:<streamId>" string for whoever holds the link. Persisted across
// reloads; only takes effect for the NEXT time Mic is activated (see
// ensureReturnProducer), not retroactively for an already-active producer.
let displayName = localStorage.getItem('winus-display-name') || '';
// analyser per kind, tapped (monitor-only, not inserted into the actual
// send path) from the raw mic stream so the VU meter can show its level.
// Built lazily in ensureReturnProducers().
let pgmAnalyser = null, talkbackAnalyser = null;
let audioCtx = null;
// Volume of the incoming audio from the publisher (what the viewer hears).
// See setPlaybackVolume()/attachPlaybackAudio() -- NOT applied via
// video.volume (see those functions' comments for why).
let playbackVolume = 1.0;
// Whether the viewer has muted the incoming audio via the speaker icon (see
// selectStream's #mute-hint handler). Kept as its own flag, separate from
// video.muted -- the <video> element's OWN audio output is now permanently
// muted (see attachPlaybackAudio below); actual audibility is governed
// solely by playbackGainNode.gain, which this flag controls.
let playbackMuted = true;
// Web Audio graph for the incoming audio: iOS WebKit (Safari AND "Chrome"
// on iOS -- Apple forces every iOS browser onto WebKit's engine) silently
// ignores HTMLMediaElement.volume entirely -- the slider visibly moves
// (it's a plain <input type=range>, unrelated to media playback) but the
// audible level never changes. This is intentional Apple policy (volume is
// meant to be hardware-buttons-only there), not a bug.
// Tapping the raw incoming AUDIO TRACK directly via createMediaStreamSource
// -- the exact same technique setupIncomingVuMeter()/tapAnalyser() already
// use successfully for the VU meters -- works on iOS (confirmed in the
// field), unlike an earlier createMediaElementSource-on-the-<video> attempt.
// The <video> element is muted PERMANENTLY (see selectStream) and used for
// its video frames only; all actual audio playback happens through this
// separate graph instead.
let playbackSourceNode = null, playbackGainNode = null;
function attachPlaybackAudio(audioTrack) {
  teardownPlaybackAudio();
  if (!audioTrack) return;
  try {
    const ctx = getAudioCtx();
    playbackSourceNode = ctx.createMediaStreamSource(new MediaStream([audioTrack]));
    playbackGainNode = ctx.createGain();
    playbackGainNode.gain.value = playbackMuted ? 0 : playbackVolume;
    playbackSourceNode.connect(playbackGainNode).connect(ctx.destination);
  } catch (err) {
    console.warn('No se pudo crear el grafo de Web Audio para el audio entrante:', err);
  }
}
function teardownPlaybackAudio() {
  try { playbackSourceNode?.disconnect(); } catch (_) {}
  try { playbackGainNode?.disconnect(); } catch (_) {}
  playbackSourceNode = null;
  playbackGainNode = null;
}

// ── Incoming-audio VU meter (stereo L/R) ──
// Purely a monitor tap on the publisher's audio track (never connected to
// an output), so it's entirely independent of the volume slider/video.volume
// above -- it shows the level of what's actually arriving, not what's audible.
// A previous attempt at a ChannelSplitter here didn't isolate L/R (both
// outputs read the same L+R sum) because the SDP negotiated the stream as
// mono (missing 'stereo'/'sprop-stereo' on the Opus codec, see
// backend/src/mediasoup-config.js + tools/publish.js's main audio
// producer) -- Chrome downmixed to mono before the Web Audio graph ever
// saw it, regardless of the ChannelSplitter. Now that those parameters are
// set (and the publisher's main program audio is a genuinely 2-channel
// source -- NOT the commentator's own mono return mic, see pgmAnalyser/
// talkbackAnalyser below, which stay mono on purpose), a real L/R split
// works.
let incomingSourceNode = null;
let incomingSplitterNode = null;
let incomingAnalyserL = null;
let incomingAnalyserR = null;

// ── Audio/video jitter buffer ──
// Fixed low-latency target (0ms = minimum) for the incoming audio track,
// always (see applyAudioBufferTarget below) -- lower = less delay but more
// prone to glitches/dropouts under network jitter; the browser may still
// buffer more than this internally if it detects real jitter, this is just
// a target/hint, not a hard cap. A guest-link (commentator) session ALSO
// gets its VIDEO receiver pinned to this same minimum (see
// applyAudioBufferTarget's own docs) -- a plain logged-in viewer keeps the
// browser's normal, smoother/more jitter-tolerant video buffering instead,
// since nothing they do depends on reacting to it within milliseconds.
const AUDIO_BUFFER_MS = 0;

// ── LOGIN ──
function showLogin() {
  document.getElementById('login-screen').style.display = 'flex';
  document.getElementById('main-screen').style.display = 'none';
  const saved = localStorage.getItem('winus-video-token');
  if (saved) {
    authToken = saved;
    // QC Editorial accounts belong on the dedicated /qc.html app, never here
    // -- see qc.js's own reciprocal bounce for non-QC roles landing there.
    const savedRole = localStorage.getItem('winus-video-role');
    if (savedRole && savedRole.startsWith('qc_')) { location.href = '/qc.html'; return; }
    startViewer();
  }
}

async function doLogin() {
  const user = document.getElementById('login-user').value.trim();
  const pass = document.getElementById('login-pass').value.trim();
  const errEl = document.getElementById('login-error');
  if (!user || !pass) { errEl.textContent = 'Fill in username and password'; return; }
  errEl.textContent = 'Connecting...';
  try {
    const res = await fetch(`${baseUrl}/api/login`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ username: user, password: pass }),
    });
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      errEl.textContent = err.error || 'Invalid credentials';
      return;
    }
    const data = await res.json();
    authToken = data.token;
    userRole = data.role;
    currentUsername = user;
    localStorage.setItem('winus-video-token', authToken);
    localStorage.setItem('winus-video-role', userRole);
    localStorage.setItem('winus-video-username', currentUsername);
    // QC Editorial accounts always go to the dedicated QC app.
    if (userRole && userRole.startsWith('qc_')) { location.href = '/qc.html'; return; }
    // admin/superadmin can use either app -- let them pick instead of
    // assuming Coms (see showAppChooser()/#app-chooser in index.html).
    if (userRole === 'admin' || userRole === 'superadmin') { showAppChooser(); return; }
    startViewer();
  } catch (e) {
    errEl.textContent = `Error: ${e.message}`;
  }
}

function showAppChooser() {
  document.getElementById('login-form-fields').style.display = 'none';
  document.getElementById('app-chooser').style.display = 'block';
}

function enterComs() { startViewer(); }
function enterQc() { location.href = '/qc.html'; }

function logout() {
  localStorage.removeItem('winus-video-token');
  authToken = null;
  disconnectStream();
  stopAllTalkbackFromViewer();
  stopPgmListen();
  stopProgramListen();
  if (ws) ws.close();
  showLogin();
}

function startViewer() {
  document.getElementById('login-screen').style.display = 'none';
  document.getElementById('main-screen').style.display = 'block';
  // Show the Streams/admin panel button for admin/superadmin (full panel,
  // including User Management) AND for publisher (Streams panel only --
  // just enough to generate/copy a stream's guest link, see toggleAdmin's
  // per-role gating and renderAdminStreamsList below). Every other action
  // in that panel (PGM volume, private talk, disconnect guest, force-stop)
  // stays admin/superadmin-only, enforced again server-side regardless of
  // what the UI shows.
  const role = userRole || localStorage.getItem('winus-video-role');
  userRole = role; // ensure the global is populated on the saved-token reload path too
  currentUsername = currentUsername || localStorage.getItem('winus-video-username') || '';
  const btnAdmin = document.getElementById('btn-admin');
  if (role === 'admin' || role === 'superadmin') {
    btnAdmin.textContent = 'Users';
    btnAdmin.style.display = 'inline-block';
  } else if (role === 'publisher') {
    btnAdmin.textContent = 'Streams';
    btnAdmin.style.display = 'inline-block';
  }
  const btnQcLink = document.getElementById('btn-qc-link');
  if (btnQcLink) btnQcLink.style.display = (role === 'admin' || role === 'superadmin') ? 'inline-block' : 'none';
  connect();
}

// Entry point for a "?s=<streamId>&k=<key>" guest link: no login screen, no
// stream picker, no admin/logout affordances -- just that one stream.
function startGuestViewer(streamId, key) {
  streamLocked = true;
  lockedStreamId = streamId;
  guestAuth = { streamId, key };
  document.getElementById('login-screen').style.display = 'none';
  document.getElementById('main-screen').style.display = 'block';
  const logoutBtn = document.querySelector('.header button[onclick="logout()"]');
  if (logoutBtn) logoutBtn.style.display = 'none';
  connect();
}

// ── WS ──
function setStatus(text, cls) {
  const el = document.getElementById('status');
  el.textContent = text;
  el.className = cls;
}

function connect() {
  ws = new WebSocket(wsUrl);
  ws.onopen = () => {
    if (guestAuth) {
      ws.send(JSON.stringify({ type: 'authGuest', streamId: guestAuth.streamId, key: guestAuth.key }));
    } else {
      ws.send(JSON.stringify({ type: 'auth', token: authToken }));
    }
  };
  ws.onclose = () => {
    setStatus('Disconnected — reconnecting...', 'status-error');
    setTimeout(connect, 3000);
  };
  ws.onerror = () => {};
  ws.onmessage = (e) => {
    const msg = JSON.parse(e.data);
    if (msg.requestId && pending.has(msg.requestId)) {
      pending.get(msg.requestId).resolve(msg);
      pending.delete(msg.requestId);
      return;
    }
    handleMessage(msg);
  };
}

function request(type, data = {}) {
  const requestId = ++requestSeq;
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => { pending.delete(requestId); reject(new Error(`${type} timeout`)); }, 10000);
    pending.set(requestId, { resolve: (msg) => { clearTimeout(timer); resolve(msg); }, reject });
    ws.send(JSON.stringify({ type, requestId, ...data }));
  });
}

async function handleMessage(msg) {
  switch (msg.type) {
    case 'auth_ok':
      peerId = msg.peerId;
      userRole = msg.role || userRole;
      if (!streamLocked) {
        localStorage.setItem('winus-video-role', userRole);
        if (userRole === 'admin' || userRole === 'superadmin') {
          document.getElementById('btn-admin').style.display = 'inline-block';
          const btnQcLink = document.getElementById('btn-qc-link');
          if (btnQcLink) btnQcLink.style.display = 'inline-block';
        }
      }
      setStatus('Connected', 'status-ok');
      await setupDevice();
      if (streamLocked) renderStreamList(lastStreams); // retry auto-select now that transport is ready
      break;
    case 'auth_error':
      if (streamLocked) {
        // A guest link that's invalid or whose stream already ended -- there's
        // no login to fall back to, just say so.
        setStatus('Este enlace ya no está disponible (el stream no está activo).', 'status-error');
        break;
      }
      setStatus(`Auth failed: ${msg.error}`, 'status-error');
      localStorage.removeItem('winus-video-token');
      localStorage.removeItem('winus-video-role');
      showLogin();
      break;
    case 'streams': {
      // Admin PGM "listen": stop if the stream we're monitoring just ended.
      if (pgmListenStreamId && !msg.streams.some(s => s.streamId === pgmListenStreamId)) {
        stopPgmListen();
      }
      // Admin "Escuchar Programa": same stop-if-ended check, PLUS re-consume
      // if the stream's audioProducer itself just changed (e.g. "Mezclar
      // PGM" was toggled on/off, or the mix restarted against a new ambient
      // Producer) -- otherwise the admin would keep hearing a stale, closed
      // Producer (silence) until manually toggling the button off and on.
      if (programListenStreamId) {
        const cur = msg.streams.find(s => s.streamId === programListenStreamId);
        if (!cur) stopProgramListen();
        else if (cur.audioProducerId !== (programListenAudioEl?.consumer.producerId || null)) {
          consumeProgramAudio(programListenStreamId);
        }
      }
      if (activeStreamId) {
        const cur = msg.streams.find(s => s.streamId === activeStreamId);
        if (cur && activeConsumer) {
          // Re-subscribe if producer changed OR audio became available
          const hasAudioConsumer = activeConsumers.some(c => c.track?.kind === 'audio');
          if (cur.producerId !== activeConsumer.producerId || (cur.hasAudio && !hasAudioConsumer)) {
            console.log('Stream updated, re-subscribing...');
            disconnectStream();
            renderStreamList(msg.streams);
            selectStream(cur.streamId);
            break;
          }
        }
      }
      renderStreamList(msg.streams);
      updateOnAirBadge(msg.streams);
      renderPeerSidebar(msg.streams);
      break;
    }
    case 'channelStatus':
      channelStatus = msg.channels || {};
      renderStreamList(lastStreams || []);
      break;
    case 'viewerCount':
      document.getElementById('viewers').textContent = `${msg.count} viewer${msg.count !== 1 ? 's' : ''}`;
      break;
    case 'pgmLevels': {
      // Admin-only push (see signaling.js): one VU meter per PGM slot for
      // whichever streams currently have active speakers. No-op (getVuSegments
      // returns []) if the admin panel isn't open / this stream's row hasn't
      // been rendered, so this is safe to receive unconditionally. Uses more
      // segments than the on-video meter (see ADMIN_VU_SEGMENT_COUNT) since
      // these render bigger in the admin panel and benefit from finer detail.
      const levels = msg.levels || [];
      for (let slot = 0; slot < levels.length; slot++) {
        const segments = getVuSegments(`pgm-vu-${msg.streamId}-${slot}`, ADMIN_VU_SEGMENT_COUNT);
        if (segments.length) renderSegmentedMeter(segments, dbLevelToPercent(levels[slot]));
      }
      break;
    }
    case 'ambientLevel': {
      // Admin-only push (see signaling.js): ambient audio level for the
      // stream, mirror of pgmLevels above but a single value per stream
      // (no per-slot breakdown) -- see renderAdminStreamsList's ambient-vu-
      // meter element. Same no-op-if-not-rendered safety as pgmLevels.
      const segments = getVuSegments(`ambient-vu-${msg.streamId}`, ADMIN_VU_SEGMENT_COUNT);
      if (segments.length) renderSegmentedMeter(segments, dbLevelToPercent(msg.level));
      break;
    }
    case 'pgmPeerChanged': {
      // Cross-monitor: another PGM slot on our stream just took a producer or
      // lost one. Only relevant while WE are ourselves an active PGM speaker
      // (pgmProducer set) -- plain viewers never cross-monitor anyone.
      if (pgmProducer && msg.streamId === activeStreamId && msg.slot !== pgmOwnSlot) {
        consumePgmPeerSlot(msg.slot);
      }
      // Admin PGM "listen": the stream we're currently monitoring just had a
      // slot come or go -- (re)consume it (or drop it, if now empty).
      if (pgmListenStreamId === msg.streamId) {
        consumePgmListenSlot(msg.streamId, msg.slot);
      }
      break;
    }
    case 'adminTalkChanged': {
      // An admin started (or stopped) talking privately to US (see the
      // per-slot "talk" button in the admin panel). Push-to-talk: 'active'
      // flips true/false as the admin holds/releases their button.
      if (msg.active) consumeAdminTalkAudio();
      else stopAdminTalkAudio();
      break;
    }
    case 'peerTalkChanged': {
      // A fellow commentator started (or stopped) Latch-talking to US (see
      // the per-peer "Hablar" boxes in the sidebar, renderPeerSidebar).
      if (msg.active) consumePeerTalkAudio();
      else stopPeerTalkAudio();
      break;
    }
    case 'talkbackAudioChanged': {
      // Reverse direction: a guest-link viewer started (or stopped) holding
      // Talkback on msg.streamId. Only admin/superadmin ever receive this
      // push (see signaling.js), so no role check needed here.
      if (msg.active) {
        // An incoming call takes priority over passively monitoring PGM/
        // Programa -- cut both so they don't collide/overlap with the
        // caller's audio in the admin's ears.
        stopPgmListen();
        stopProgramListen();
        consumeTalkbackFromViewer(msg.streamId);
      }
      else stopTalkbackFromViewer(msg.streamId);
      break;
    }
  }
}

async function setupDevice() {
  const caps = await request('getRouterRtpCapabilities');
  device = new mediasoupClient.Device();
  await device.load({ routerRtpCapabilities: caps.rtpCapabilities });
  await request('setRtpCapabilities', { rtpCapabilities: device.rtpCapabilities });

  const tData = await request('createWebRtcTransport');
  transport = device.createRecvTransport({
    id: tData.id,
    iceParameters: tData.iceParameters,
    iceCandidates: tData.iceCandidates,
    dtlsParameters: tData.dtlsParameters,
    iceServers: tData.iceServers,
  });
  transport.on('connect', ({ dtlsParameters }, callback, errback) => {
    request('connectTransport', { transportId: transport.id, dtlsParameters })
      .then(() => callback()).catch(errback);
  });
}

let lastStreams = [];
function renderStreamList(streams) {
  lastStreams = streams;
  // Refresh the peer sidebar boxes (name/volume/VU meter/Hablar button --
  // see renderPeerSidebar) -- a peer's display name can change while we're
  // already monitoring them, cheap no-op if none active.
  renderPeerSidebar(streams);
  const list = document.getElementById('stream-list');
  const noStreams = document.getElementById('no-streams');

  if (streamLocked) {
    // Guest link: never show the picker, just auto-connect to (or drop, if
    // it just ended) the one stream this link is scoped to.
    list.style.display = 'none';
    noStreams.style.display = 'none';
    const target = streams.find(s => s.streamId === lockedStreamId);
    if (target && activeStreamId !== target.streamId) selectStream(target.streamId);
    else if (!target && activeStreamId) disconnectStream();
    return;
  }

  noStreams.style.display = streams.length ? 'none' : 'block';
  list.innerHTML = '';
  for (const s of streams) {
    const btn = document.createElement('button');
    btn.className = 'stream-btn' + (activeStreamId === s.streamId ? ' active' : '');
    btn.dataset.streamId = s.streamId;
    const label = s.streamName || s.streamId.replace('stream-', 'CH ');
    const owner = channelStatus[s.streamId];
    btn.textContent = owner ? `${label} (${owner.user})` : label;
    btn.onclick = () => selectStream(s.streamId);
    list.appendChild(btn);
  }
  if (activeStreamId && !streams.find(s => s.streamId === activeStreamId)) disconnectStream();

  // Keep the admin "Streams" panel (Copiar enlace) in sync too, e.g. when a
  // second/third stream comes online AFTER the admin panel was opened --
  // otherwise it stays frozen showing only whichever streams were live at
  // that exact moment.
  const adminPanel = document.getElementById('admin-panel');
  if (adminPanel && adminPanel.style.display === 'block') renderAdminStreamsList();
}

let activeConsumers = []; // track all active consumers (video + audio)

async function selectStream(streamId) {
  if (activeStreamId === streamId) return;
  // Must come before touching any state below: otherwise a call that
  // arrives before setupDevice() finishes (e.g. the 'streams' message can
  // arrive right after auth_ok, before transport exists yet for a guest
  // link) would mark activeStreamId as already set and never actually
  // subscribe -- nor get retried, since later calls see activeStreamId
  // already matching and skip themselves too.
  if (!transport) return;
  // Close existing consumers
  for (const c of activeConsumers) try { c.close(); } catch (_) {}
  activeConsumers = [];
  activeConsumer = null;
  resetReturnAudio(); // return audio (Mic/Talkback) is tied to the previous stream's publisher
  activeStreamId = streamId;
  // Compare by the button's data-stream-id (set in renderStreamList), NOT
  // btn.textContent -- textContent is the human-readable label (e.g.
  // "Jazz"), never equal to a streamId (e.g. "stream-1"), so this used to
  // silently never match and the just-clicked button lost its highlight
  // immediately instead of staying lit (it only reappeared once the next
  // 'streams' broadcast triggered a full renderStreamList() re-render,
  // which already compared correctly).
  document.querySelectorAll('.stream-btn').forEach(btn => {
    btn.className = 'stream-btn' + (btn.dataset.streamId === streamId ? ' active' : '');
  });
  try {
    const sub = await request('subscribe', { streamId });

    // Handle single or multi-consumer response
    const consumerList = sub.consumers || [sub];
    const tracks = [];

    for (const cd of consumerList) {
      const consumer = await transport.consume({
        id: cd.id, producerId: cd.producerId,
        kind: cd.kind, rtpParameters: cd.rtpParameters,
      });
      activeConsumers.push(consumer);
      if (cd.kind === 'video') activeConsumer = consumer;
      tracks.push(consumer.track);
      await request('resumeConsumer', { consumerId: consumer.id });
    }

    const video = document.getElementById('main-video');
    video.srcObject = new MediaStream(tracks);
    const hasAudio = tracks.some(t => t.kind === 'audio');
    // Permanently muted: actual audio now plays ONLY through the separate
    // Web Audio graph below (see attachPlaybackAudio) -- leaving this
    // unmuted would double up audio (once natively, once via Web Audio).
    video.muted = true;
    video.volume = playbackVolume; // inert now, kept only as a harmless fallback
    // Reset to muted on every stream switch, same as a fresh page load --
    // without this, a newly-selected stream would start audible if a
    // previous one had been unmuted/turned up.
    playbackMuted = true;
    attachPlaybackAudio(hasAudio ? tracks.find(t => t.kind === 'audio') : null);
    video.play().catch(() => {});
    // "Retorno" sidebar box (fader + VU meter for the audio arriving FROM
    // the publisher) -- see #retorno-box/#sidebar-controls in index.html.
    const retornoBox = document.getElementById('retorno-box');
    if (retornoBox) retornoBox.style.display = hasAudio ? 'flex' : 'none';
    setupIncomingVuMeter(hasAudio ? tracks.find(t => t.kind === 'audio') : null);
    // Mute/unmute toggle lives ONLY on the speaker icon now, not the whole
    // video (clicking anywhere on the video used to toggle audio, which was
    // easy to trigger by accident e.g. while trying to look at the image).
    // Fixed-size icon-only button (see #mute-hint CSS) -- the state is shown
    // via the icon + tooltip only, never as button text, so its size never
    // changes and can't shift the sidebar/video layout next to it.
    const muteHint = document.getElementById('mute-hint');
    muteHint.onclick = () => {
      playbackMuted = !playbackMuted;
      if (playbackGainNode) playbackGainNode.gain.value = playbackMuted ? 0 : playbackVolume;
      muteHint.textContent = playbackMuted ? '🔇' : '🔊';
      muteHint.title = playbackMuted ? 'Click to unmute' : 'Audio on';
    };
    const label = lastStreams.find(s => s.streamId === streamId);
    document.getElementById('video-name').textContent = label?.streamName || streamId;
    document.getElementById('video-sidebar-layout').style.display = 'flex';
    document.getElementById('sidebar-controls').style.display = 'flex';
    muteHint.textContent = '🔇';
    muteHint.title = hasAudio ? 'Click to unmute' : 'No audio';
    // Guest-link (commentator) sessions never show Disconnect -- closing the
    // tab/page is enough to drop them, and the button only invited confusion
    // (guest links are locked to a single stream anyway, so there's nowhere
    // else to "go back" to after disconnecting). Regular logged-in viewers/
    // admins keep it, since they can pick a different stream afterwards.
    document.getElementById('btn-disconnect').style.display = streamLocked ? 'none' : 'inline-block';
    const hlsBtn = document.getElementById('btn-hls-link');
    if (hlsBtn) hlsBtn.style.display = streamLocked ? 'none' : 'inline-block';
    startLatencyMonitor();
    updateReturnAudioUI();
    updateReturnAudioAvailability(label?.metadata);
    updateOnAirBadge(lastStreams);
    renderPeerSidebar(lastStreams);
    applyAudioBufferTarget();
  } catch (err) {
    console.error(`Subscribe failed: ${streamId}`, err);
    setStatus(`Error: ${err.message}`, 'status-error');
  }
}

// "ON AIR" box (see setOnAir/onAirChanged server-side): shown whenever the
// CURRENTLY selected/subscribed stream has its publisher-controlled onAir
// flag set, for both admin and guest-link viewers alike. Purely visual --
// unrelated to PGM/Talkback availability/state.
function updateOnAirBadge(streams) {
  const badge = document.getElementById('onair-badge');
  if (!badge) return;
  const s = (streams || lastStreams).find(x => x.streamId === activeStreamId);
  badge.style.display = (s && s.onAir) ? 'flex' : 'none';
}

// Sidebar boxes (see #sidebar-controls/#peer-sidebar-boxes in index.html):
// shown ONLY for guest-link sessions (streamLocked), one box per OTHER
// currently-occupied PGM slot on the active stream (excluding our own, via
// pgmOwnSlot), so commentators can see whether they're accompanied or
// alone. Each box has: a volume fader (local-only, see
// pgmPeerVolumes/setPgmPeerVolume), that peer's own VU meter (fed by a
// per-slot analyser, see consumePgmPeerSlot/startVuMeterLoop), and a Latch
// "Hablar" button (togglePeerTalk) labeled with that peer's name -- no
// separate name label above the fader, the button already shows it. Blue
// while active (see updatePeerTalkButtons, which keeps this in sync
// whenever peerTalkOn/peerTalkTargetSlot change without a full re-render).
function renderPeerSidebar(streams) {
  const container = document.getElementById('peer-sidebar-boxes');
  if (!container) return;
  if (!streamLocked) { container.innerHTML = ''; return; }
  const s = (streams || lastStreams).find(x => x.streamId === activeStreamId);
  const slots = s?.pgmSlots || [];
  const others = [];
  slots.forEach((slot, i) => { if (slot && i !== pgmOwnSlot) others.push({ slot: i, user: slot.user || `Comentarista ${i + 1}` }); });
  if (!others.length) { container.innerHTML = ''; return; }
  container.innerHTML = others.map(({ slot, user }) => {
    const value = Math.round((pgmPeerVolumes.has(slot) ? pgmPeerVolumes.get(slot) : 1) * 100);
    const talking = peerTalkOn && peerTalkTargetSlot === slot;
    return `
    <div class="sidebar-box">
      <div class="sidebar-box-fader-row">
        <div class="fader-vertical-wrap">
          <input type="range" min="0" max="100" value="${value}" aria-label="Volumen del comentarista" title="Volumen de ${user} (solo para vos)"
            oninput="setPgmPeerVolume(${slot}, this.value/100)">
        </div>
        <div id="peer-vu-${slot}" class="sidebar-vu-meter" title="Nivel de ${user}"></div>
      </div>
      <button type="button" class="btn-peer-talk ${talking ? 'active' : ''}" data-slot="${slot}" onclick="togglePeerTalk(${slot})"
        title="Hablarle a ${user} (click para activar/desactivar)">${user}</button>
    </div>`;
  }).join('');
}

// Keeps every peer box's "Hablar" button's active/inactive color in sync
// with peerTalkOn/peerTalkTargetSlot -- called directly from
// startPeerTalk/stopPeerTalk (see togglePeerTalk) instead of going through
// a full renderPeerSidebar() re-render, which would be needlessly heavy
// (rebuilds every fader/VU meter DOM node) just to flip one class.
function updatePeerTalkButtons() {
  document.querySelectorAll('.btn-peer-talk').forEach((btn) => {
    const slot = Number(btn.dataset.slot);
    btn.classList.toggle('active', peerTalkOn && peerTalkTargetSlot === slot);
  });
}

function disconnectStream() {
  for (const c of activeConsumers) try { c.close(); } catch (_) {}
  activeConsumers = [];
  activeConsumer = null;
  activeStreamId = null;
  document.getElementById('main-video').srcObject = null;
  document.getElementById('video-sidebar-layout').style.display = 'none';
  document.getElementById('sidebar-controls').style.display = 'none';
  document.getElementById('video-container').classList.remove('tally-pgm', 'tally-talkback');
  document.getElementById('onair-badge').style.display = 'none';
  renderPeerSidebar([]);
  document.getElementById('return-audio-controls').style.display = 'none';
  document.getElementById('vu-meter').style.display = 'none';
  document.getElementById('retorno-box').style.display = 'none';
  document.getElementById('btn-disconnect').style.display = 'none';
  const hlsBtn = document.getElementById('btn-hls-link');
  if (hlsBtn) hlsBtn.style.display = 'none';
  stopLatencyMonitor();
  resetReturnAudio();
  teardownIncomingVuMeter();
  teardownPlaybackAudio();
  document.querySelectorAll('.stream-btn').forEach(btn => btn.className = 'stream-btn');
}

// ── Return audio: Mic (PGM) + Talkback ──
// Mic = program audio (commentary), mixed by the publisher into the outgoing feed.
// Talkback = private channel to a technician at the publisher; forces Mic off while active.
async function ensureSendTransport() {
  if (sendTransport) return sendTransport;
  const tData = await request('createSendTransport');
  sendTransport = device.createSendTransport({
    id: tData.id,
    iceParameters: tData.iceParameters,
    iceCandidates: tData.iceCandidates,
    dtlsParameters: tData.dtlsParameters,
    iceServers: tData.iceServers,
  });
  sendTransport.on('connect', ({ dtlsParameters }, callback, errback) => {
    request('connectTransport', { transportId: sendTransport.id, dtlsParameters })
      .then(() => callback()).catch(errback);
  });
  sendTransport.on('produce', ({ rtpParameters, appData }, callback, errback) => {
    // 'adminTalk' targets one specific PGM slot's occupant (see startAdminTalk)
    // instead of the current stream's PGM/Talkback channel, so it needs its own
    // request shape/type rather than 'produceReturn'. 'peerTalk' is the guest-
    // to-guest equivalent (see startPeerTalk), always a single target slot.
    const isAdminTalk = appData.returnKind === 'adminTalk';
    const isPeerTalk = appData.returnKind === 'peerTalk';
    const requestType = isAdminTalk ? 'produceAdminTalk' : isPeerTalk ? 'producePeerTalk' : 'produceReturn';
    const payload = isAdminTalk
      ? { streamId: appData.streamId, slot: appData.slot, rtpParameters }
      : isPeerTalk
      ? { streamId: appData.streamId, targetSlot: appData.targetSlot, rtpParameters }
      : { streamId: activeStreamId, kind: appData.returnKind, rtpParameters, displayName: appData.displayName };
    request(requestType, payload).then((resp) => {
      // Cross-monitor: remember which PGM slot the server assigned us so we
      // never try to consume our own audio back (see consumePgmPeerSlot).
      if (appData.returnKind === 'pgm' && Number.isInteger(resp.slot)) pgmOwnSlot = resp.slot;
      callback({ id: resp.producerId });
    }).catch(errback);
  });
  return sendTransport;
}

function setDisplayName(value) {
  displayName = (value || '').trim().slice(0, 30);
  localStorage.setItem('winus-display-name', displayName);
}

const MIC_CONSTRAINTS = { audio: { echoCancellation: true, noiseSuppression: true, autoGainControl: true } };

function getAudioCtx() {
  if (!audioCtx) audioCtx = new (window.AudioContext || window.webkitAudioContext)();
  // Browsers (notably Chrome) can create/leave an AudioContext 'suspended'
  // when it's instantiated outside the synchronous call stack of a user
  // gesture (e.g. after an `await` inside a click handler, as happens in
  // selectStream()). A suspended context silently produces zero-valued
  // analyser reads (flat VU meters) WITHOUT affecting the unrelated native
  // <video> audio pipeline -- resume it eagerly, plus see the global click
  // listener below for a second chance if this attempt is itself blocked.
  if (audioCtx.state === 'suspended') audioCtx.resume().catch(() => {});
  return audioCtx;
}

document.addEventListener('click', () => {
  if (audioCtx && audioCtx.state === 'suspended') audioCtx.resume().catch(() => {});
});

// Monitor-only tap: connects a copy of the mic signal to an analyser so the
// VU meter can show its level, WITHOUT touching the actual track that gets
// sent to the publisher (that track is used raw, unmodified).
function tapAnalyser(stream) {
  const ctx = getAudioCtx();
  const source = ctx.createMediaStreamSource(stream);
  const analyser = ctx.createAnalyser();
  analyser.fftSize = 512;
  source.connect(analyser);
  return analyser;
}

// Volume of the incoming audio (what arrives FROM the publisher), not the
// mic/return audio sent TO it. Drives the Web Audio gain node (works on
// iOS, see attachPlaybackAudio) -- also sets video.volume as a harmless,
// inert fallback (the <video> element itself is permanently muted).
function setPlaybackVolume(value) {
  playbackVolume = Math.min(1, Math.max(0, parseFloat(value) || 0));
  const video = document.getElementById('main-video');
  if (video) video.volume = playbackVolume;
  // Don't fight an active mute: only push the new level through if currently
  // unmuted, same as how the mute button itself drives this gain node.
  if (playbackGainNode && !playbackMuted) playbackGainNode.gain.value = playbackVolume;
}

// Ensures exactly the ONE producer needed for `kind` ('pgm' or 'talkback').
// Deliberately independent per kind (not "ensure both at once"): PGM can now
// fail with "PGM lleno" when all 3 slots are taken, and that must NOT block
// Talkback, which is a completely separate, always-available channel.
async function ensureReturnProducer(kind) {
  if (kind === 'pgm' && pgmProducer) return true;
  if (kind === 'talkback' && talkbackProducer) return true;
  try {
    await ensureSendTransport();
    // Explicit maxBitrate: without it, the browser's default WebRTC Opus
    // encoder picks a much lower bitrate for a plain voice-constrained track
    // (often ~32kbps) than the publisher's outgoing audio (128kbps, see
    // AUDIO_BITRATE in tools/publish.js), leaving return audio quality
    // asymmetric between the two directions for no real reason.
    const RETURN_AUDIO_MAX_BITRATE = 128000;
    const stream = await navigator.mediaDevices.getUserMedia(MIC_CONSTRAINTS);
    try {
      const analyser = tapAnalyser(stream);
      const producer = await sendTransport.produce({
        track: stream.getAudioTracks()[0],
        // displayName only matters for PGM (shown per-slot in the admin panel);
        // Talkback stays anonymous there, so omit it to avoid confusion.
        appData: { returnKind: kind, displayName: kind === 'pgm' ? displayName : undefined },
        encodings: [{ maxBitrate: RETURN_AUDIO_MAX_BITRATE }],
      });
      await producer.pause();
      if (kind === 'pgm') {
        pgmProducer = producer; pgmAnalyser = analyser;
        // Cross-monitor: pick up any commentators already active on this
        // stream. pgmOwnSlot was already set (see ensureSendTransport's
        // 'produce' handler above, which resolves before sendTransport.produce()
        // returns here), so we correctly skip our own slot.
        for (let slot = 0; slot < PGM_MAX_SLOTS; slot++) {
          if (slot !== pgmOwnSlot) consumePgmPeerSlot(slot);
        }
      }
      else { talkbackProducer = producer; talkbackAnalyser = analyser; }
    } catch (err) {
      // Stop the already-granted mic tracks on failure (e.g. "PGM lleno"):
      // otherwise the mic stays "in use" in the browser/OS indicator for no
      // reason, even though no producer was actually created.
      stream.getTracks().forEach((t) => t.stop());
      throw err;
    }
    return true;
  } catch (err) {
    console.error(`No se pudo activar ${kind === 'pgm' ? 'Mic' : 'Talkback'}:`, err);
    // "PGM lleno (3/3 activos)" comes straight from the server (see
    // produceReturnAudio in mediasoup-manager.js) -- show it as-is instead of
    // the generic "no microphone access" message, since the mic itself is
    // fine, there's just no free PGM slot left.
    const full = /PGM lleno/i.test(err.message || '');
    alert(full ? err.message : 'No se pudo acceder al micrófono: ' + err.message);
    return false;
  }
}

// Sets up a monitor-only stereo tap on the publisher's incoming audio
// track: a ChannelSplitter feeds one analyser per channel (L/R). Never
// connected to any output, so it has zero effect on what's actually
// played/heard (that's governed solely by video.volume, see
// setPlaybackVolume()) -- this purely reads the level of what arrived.
function setupIncomingVuMeter(audioTrack) {
  teardownIncomingVuMeter();
  const meterEl = document.getElementById('vu-meter-incoming');
  if (!audioTrack) return;
  try {
    const ctx = getAudioCtx();
    const source = ctx.createMediaStreamSource(new MediaStream([audioTrack]));
    const splitter = ctx.createChannelSplitter(2);
    const analyserL = ctx.createAnalyser();
    const analyserR = ctx.createAnalyser();
    analyserL.fftSize = 512;
    analyserR.fftSize = 512;
    source.connect(splitter);
    splitter.connect(analyserL, 0);
    splitter.connect(analyserR, 1);
    incomingSourceNode = source;
    incomingSplitterNode = splitter;
    incomingAnalyserL = analyserL;
    incomingAnalyserR = analyserR;
    if (meterEl) meterEl.style.display = 'flex';
  } catch (err) {
    console.warn('No se pudo iniciar el v\u00fametro de entrada:', err);
  }
}

function teardownIncomingVuMeter() {
  try { incomingSourceNode?.disconnect(); } catch (_) {}
  try { incomingSplitterNode?.disconnect(); } catch (_) {}
  incomingSourceNode = null;
  incomingSplitterNode = null;
  incomingAnalyserL = null;
  incomingAnalyserR = null;
  const meterEl = document.getElementById('vu-meter-incoming');
  if (meterEl) meterEl.style.display = 'none';
}

// Drives both VU meters (return-audio on the right, incoming-audio on the
// left; both mono, segmented-LED style) from a single rAF loop. Runs
// continuously (checks for active analysers every frame) rather than being
// started/stopped per toggle/stream-change, which keeps this simple and
// self-correcting regardless of how state changes.
function vuRms(analyser, buf) {
  analyser.getByteTimeDomainData(buf);
  let sumSq = 0;
  for (let i = 0; i < buf.length; i++) {
    const v = (buf[i] - 128) / 128;
    sumSq += v * v;
  }
  return Math.sqrt(sumSq / buf.length);
}

// Converts an RMS amplitude (0..~1) to a 0-100% meter reading on a dB scale.
// A plain "rms * constant" linear scale (the previous approach) barely moves
// for typical mic/program levels, since RMS for normal speech/music sits
// well under 1.0 -- human hearing (and every real VU/PPM meter) works
// logarithmically, so converting to dB first and mapping a realistic
// dB window to 0-100% makes normal levels swing across most of the meter
// instead of hugging the bottom.
const VU_MIN_DB = -50; // treated as 0% (near silence/room noise)
const VU_MAX_DB = -8;  // treated as 100% (hot but pre-clipping)
function vuLevelPercent(analyser, buf) {
  const rms = vuRms(analyser, buf);
  if (rms <= 0.0001) return 0; // avoid -Infinity dB for true silence
  const db = 20 * Math.log10(rms);
  return dbLevelToPercent(db);
}

// Same dB->percent mapping as vuLevelPercent, but for a level already
// expressed in dBov (as reported by mediasoup's AudioLevelObserver via the
// 'pgmLevels' push -- see handleMessage) instead of derived from a local
// analyser buffer.
function dbLevelToPercent(db) {
  if (db === null || db === undefined) return 0;
  const pct = ((db - VU_MIN_DB) / (VU_MAX_DB - VU_MIN_DB)) * 100;
  return Math.max(0, Math.min(100, pct));
}

// Lazily builds the fixed stack of <div class="vu-segment"> children for a
// meter container (see the #vu-meter/#vu-meter-incoming CSS) and caches the
// resulting element list on the container itself, so this only runs once
// per container regardless of how many times the meter is (re)rendered.
// `segmentCount` only matters the FIRST time a given container is built
// (e.g. the admin per-slot meters use ADMIN_VU_SEGMENT_COUNT for finer
// resolution than the default, smaller on-video meter).
const VU_SEGMENT_COUNT = 10;
const ADMIN_VU_SEGMENT_COUNT = 20;
function getVuSegments(containerId, segmentCount = VU_SEGMENT_COUNT) {
  const el = document.getElementById(containerId);
  if (!el) return [];
  if (!el._vuSegments) {
    const frag = document.createDocumentFragment();
    const segments = [];
    for (let i = 0; i < segmentCount; i++) {
      const seg = document.createElement('div');
      seg.className = 'vu-segment';
      frag.appendChild(seg);
      segments.push(seg);
    }
    el.appendChild(frag);
    el._vuSegments = segments;
  }
  return el._vuSegments;
}

// Renders pct (0-100) onto a segment stack: segments light up from the
// bottom (index 0, since the container is flex-direction: column-reverse)
// up to the segment matching the current level, colored green/orange/red
// by each segment's own position in the stack (like a hardware meter),
// rather than by the overall level -- so the top red segments only ever
// light up red, never green.
function renderSegmentedMeter(segments, pct) {
  const total = segments.length;
  const litCount = Math.round((pct / 100) * total);
  for (let i = 0; i < total; i++) {
    const seg = segments[i];
    seg.classList.remove('lit-green', 'lit-orange', 'lit-red');
    if (i < litCount) {
      const posPct = ((i + 1) / total) * 100;
      seg.classList.add(posPct > 80 ? 'lit-red' : posPct > 60 ? 'lit-orange' : 'lit-green');
    }
  }
}

function startVuMeterLoop() {
  const buf = new Uint8Array(512);
  const bufIncomingL = new Uint8Array(512);
  const bufIncomingR = new Uint8Array(512);
  const bufPeer = new Uint8Array(512);
  const returnSegments = getVuSegments('vu-meter');
  function frame() {
    const analyser = talkbackOn ? talkbackAnalyser : (micOn ? pgmAnalyser : null);
    renderSegmentedMeter(returnSegments, analyser ? vuLevelPercent(analyser, buf) : 0);
    // Looked up fresh every frame (not cached like returnSegments above)
    // since #vu-meter-incoming-l/-r/#peer-vu-<slot> live inside sidebar
    // boxes that get rebuilt (innerHTML) by renderPeerSidebar --
    // getVuSegments self-heals by rebuilding its segment cache on whatever
    // element currently has that id.
    const incomingSegmentsL = getVuSegments('vu-meter-incoming-l');
    const incomingSegmentsR = getVuSegments('vu-meter-incoming-r');
    if (incomingSegmentsL.length) renderSegmentedMeter(incomingSegmentsL, incomingAnalyserL ? vuLevelPercent(incomingAnalyserL, bufIncomingL) : 0);
    if (incomingSegmentsR.length) renderSegmentedMeter(incomingSegmentsR, incomingAnalyserR ? vuLevelPercent(incomingAnalyserR, bufIncomingR) : 0);
    for (const [slot, entry] of pgmPeerAudioEls) {
      if (!entry.analyser) continue;
      const peerSegments = getVuSegments(`peer-vu-${slot}`);
      if (peerSegments.length) renderSegmentedMeter(peerSegments, vuLevelPercent(entry.analyser, bufPeer));
    }
    requestAnimationFrame(frame);
  }
  requestAnimationFrame(frame);
}

// Besides muting the local track (mediasoup-client's Producer.pause()),
// explicitly tell the server to pause/resume the actual mediasoup Producer.
// mediasoup-client does NOT do this on its own (it only relies on the
// browser sending silence for a disabled track), so without this the
// server-side Producer never truly stops — any hiccup in that local-silence
// behavior (or a publisher-side audio loopback) can leak real mic audio.
function notifyReturnState(kind, paused) {
  request(paused ? 'pauseReturn' : 'resumeReturn', { kind }).catch((err) =>
    console.error(`No se pudo ${paused ? 'pausar' : 'reanudar'} ${kind} en el servidor:`, err));
}

function applyPgmState() {
  if (!pgmProducer) return;
  if (micOn && !talkbackOn && !peerTalkOn) { pgmProducer.resume(); notifyReturnState('pgm', false); }
  else { pgmProducer.pause(); notifyReturnState('pgm', true); }
  updateReturnAudioUI(); // Talkback toggling PGM's actual on/off state must refresh the Mic button + tally too
}

// Mic (PGM) and Talkback are mutually exclusive latch buttons: activating
// one always ends the other first (no restore -- see toggleTalkback below),
// and clicking an already-active one just turns it off, leaving BOTH off
// rather than falling back to whatever was active before.
async function toggleMic() {
  if (!activeStreamId) return;
  if (micOn) {
    micOn = false;
    applyPgmState();
    updateReturnAudioUI();
    return;
  }
  if (talkbackOn) {
    talkbackOn = false;
    try { talkbackProducer?.pause(); } catch (_) {}
    notifyReturnState('talkback', true);
  }
  if (!(await ensureReturnProducer('pgm'))) return;
  micOn = true;
  applyPgmState();
  updateReturnAudioUI();
}

// Talkback is a latch (click to start, click again to stop), NOT push-to-talk.
// Mutually exclusive with Mic (see toggleMic above): starting Talkback always
// ends Mic first, and ending Talkback (by clicking it again) never resumes
// Mic automatically -- it just leaves PGM off too, per the mutual-exclusion
// design above.
async function toggleTalkback() {
  if (!activeStreamId) return;
  if (talkbackOn) {
    talkbackOn = false;
    try { talkbackProducer?.pause(); } catch (_) {}
    notifyReturnState('talkback', true);
    micOn = false;
    applyPgmState();
    updateReturnAudioUI();
    return;
  }
  micOn = false;
  applyPgmState();
  if (!(await ensureReturnProducer('talkback'))) return;
  talkbackOn = true;
  talkbackProducer.resume();
  notifyReturnState('talkback', false);
  updateReturnAudioUI();
}

// Safety net for the admin-talk push-to-talk button (and the admin panel's
// volume-slider hold-render guard) so it can never stay "stuck on": a
// mouseup/touchend landing outside the original button (finger/pointer slid
// off while held, or the DOM node got replaced mid-press by a re-render)
// would otherwise never reach that element's own onmouseup handler at all.
// Harmless no-ops when nothing is currently held. window 'blur' additionally
// covers alt-tabbing away, or the OS/browser stealing focus, while held
// down. NOTE: peerTalk is now a click-to-latch toggle (see togglePeerTalk),
// not press-and-hold, so it deliberately does NOT get reset here -- same as
// Mic/Talkback, it stays on until explicitly toggled off.
document.addEventListener('mouseup', () => { stopAdminTalk(); adminPanelHoldEnd(); });
document.addEventListener('touchend', () => { stopAdminTalk(); adminPanelHoldEnd(); });
document.addEventListener('touchcancel', () => { stopAdminTalk(); adminPanelHoldEnd(); });
window.addEventListener('blur', () => { stopAdminTalk(); adminPanelHoldEnd(); });

function updateReturnAudioUI() {
  const micBtn = document.getElementById('btn-mic');
  const tbBtn = document.getElementById('btn-talkback');
  if (!micBtn || !tbBtn) return;
  // PGM is only ACTUALLY on when the operator turned it on AND neither
  // Talkback nor a guest-to-guest PTT talk is overriding it (see
  // applyPgmState) -- the button must reflect that real state, not just
  // "the operator wants it on", so it visibly turns off while either is
  // active and comes back the moment they end.
  const pgmActuallyOn = micOn && !talkbackOn && !peerTalkOn;
  micBtn.classList.toggle('active', pgmActuallyOn);
  micBtn.title = talkbackOn ? 'Mic OFF (Talkback activo)' : peerTalkOn ? 'Mic OFF (hablando con otro comentarista)' : (micOn ? 'Mic ON' : 'Mic OFF');
  tbBtn.classList.toggle('active', talkbackOn);
  // Tally border around the video, mirrors whichever return-audio channel is live.
  const container = document.getElementById('video-container');
  if (container) {
    container.classList.toggle('tally-pgm', pgmActuallyOn);
    container.classList.toggle('tally-talkback', talkbackOn);
  }
}

// Show/hide the Mic (PGM) / Talkback buttons individually based on the
// publisher's stream metadata (see tools/publish.js's PGM_ENABLED/
// TALKBACK_ENABLED, set via the "Retorno" dialog's "Deshabilitado" option).
// Missing metadata (older publisher builds) defaults to showing both, for
// backward compatibility.
// NOTE: this only governs the RETURN-audio affordances (Mic/Talkback
// buttons, their container, and the #vu-meter showing the return audio's
// OWN level) -- it must NOT touch the incoming-audio VU meter or the
// "Retorno" fader (#retorno-box), since those apply to what's arriving FROM
// the publisher and are equally relevant for admin and regular logged-in
// viewers, not just guest links. Those two are governed solely by whether
// the stream actually carries audio (see selectStream's
// hasAudio/setupIncomingVuMeter).
function updateReturnAudioAvailability(metadata) {
  const micBtn = document.getElementById('btn-mic');
  const tbBtn = document.getElementById('btn-talkback');
  const container = document.getElementById('return-audio-controls');
  const vuMeter = document.getElementById('vu-meter');
  // Display-name input moved out to #video-controls-bar (see index.html)
  // when Mic/Talkback moved back inside the video, but it should still
  // hide/show together with them (same anyAvailable condition as before),
  // since it only matters while this commentator can actually appear in a
  // PGM slot.
  const nameWrap = document.getElementById('display-name-wrap');
  // Mic (PGM) and Talkback are now ONLY ever used by someone holding a
  // guest link (see startGuestViewer/streamLocked) for that ONE specific
  // stream/slot -- each commentator gets their own link, so there's no
  // longer any reason for a regular logged-in viewer OR an admin to talk
  // directly from the main server UI at all. Admins instead reach each
  // commentator individually via the per-slot "talk" button in the admin
  // panel (see startAdminTalk), which is a completely separate mechanism.
  // Also enforced server-side (see the 'produceReturn' WS case), this just
  // keeps the buttons from even appearing for non-guest sessions.
  const isGuestLink = streamLocked;
  const pgmAvailable = isGuestLink && (!metadata || metadata.pgmEnabled !== false);
  const talkbackAvailable = isGuestLink && (!metadata || metadata.talkbackEnabled !== false);
  const anyAvailable = pgmAvailable || talkbackAvailable;
  if (micBtn) micBtn.style.display = pgmAvailable ? 'inline-block' : 'none';
  if (tbBtn) tbBtn.style.display = talkbackAvailable ? 'inline-block' : 'none';
  if (container) container.style.display = anyAvailable ? 'flex' : 'none';
  if (vuMeter) vuMeter.style.display = anyAvailable ? 'flex' : 'none';
  if (nameWrap) nameWrap.style.display = anyAvailable ? 'flex' : 'none';
}

// Cross-monitor: consume + play one other active PGM speaker's audio over
// our existing recvTransport (`transport`, already used for the main video/
// audio subscription -- no separate transport needed). Safe to call for a
// slot that's already being monitored (replaces it) or currently empty
// (server responds {empty:true}, which just tears down any stale entry).
async function consumePgmPeerSlot(slot) {
  if (!activeStreamId || !transport) return;
  try {
    const result = await request('consumePgmPeer', { streamId: activeStreamId, slot });
    stopPgmPeerSlot(slot); // drop any previous consumer/element for this slot first
    if (!result || result.empty) { renderPeerSidebar(); return; }
    const consumer = await transport.consume({
      id: result.id, producerId: result.producerId,
      kind: result.kind, rtpParameters: result.rtpParameters,
    });
    await request('resumeConsumer', { consumerId: consumer.id });
    const audioEl = document.createElement('audio');
    audioEl.autoplay = true;
    audioEl.style.display = 'none';
    audioEl.srcObject = new MediaStream([consumer.track]);
    document.body.appendChild(audioEl);
    audioEl.play().catch(() => {
      // Same autoplay-block workaround as the AudioContext resume above --
      // retry once on the next user gesture.
      const retry = () => { audioEl.play().catch(() => {}); document.removeEventListener('click', retry); };
      document.addEventListener('click', retry);
    });
    // Monitor-only tap (see tapAnalyser) so the peer's sidebar box can show
    // its own VU meter (see startVuMeterLoop), AND -- same iOS fix as the
    // main "Retorno" fader (see attachPlaybackAudio) -- the ACTUAL audible
    // playback for this peer: audioEl itself is muted below and a GainNode
    // off the same source feeds ctx.destination instead, since iOS ignores
    // HTMLMediaElement.volume entirely.
    let analyser = null, analyserSource = null, gainNode = null;
    try {
      const ctx = getAudioCtx();
      analyserSource = ctx.createMediaStreamSource(new MediaStream([consumer.track]));
      analyser = ctx.createAnalyser();
      analyser.fftSize = 512;
      analyserSource.connect(analyser);
      gainNode = ctx.createGain();
      gainNode.gain.value = pgmPeerVolumes.has(slot) ? pgmPeerVolumes.get(slot) : 1;
      analyserSource.connect(gainNode).connect(ctx.destination);
      audioEl.muted = true; // real output now comes from gainNode above
    } catch (err) {
      console.warn(`No se pudo iniciar el audio/vúmetro del comentarista del slot ${slot}:`, err);
      // Fallback: let the hidden <audio> element play natively (works
      // everywhere except iOS -- better than total silence if Web Audio
      // itself is unavailable).
      audioEl.volume = pgmPeerVolumes.has(slot) ? pgmPeerVolumes.get(slot) : 1;
    }
    pgmPeerAudioEls.set(slot, { consumer, audioEl, analyser, analyserSource, gainNode });
    renderPeerSidebar();
  } catch (err) {
    console.error(`No se pudo escuchar al comentarista del slot ${slot}:`, err);
  }
}

function stopPgmPeerSlot(slot) {
  const entry = pgmPeerAudioEls.get(slot);
  if (!entry) return;
  try { entry.consumer.close(); } catch (_) {}
  try { entry.audioEl.pause(); entry.audioEl.srcObject = null; entry.audioEl.remove(); } catch (_) {}
  try { entry.analyserSource?.disconnect(); } catch (_) {}
  try { entry.gainNode?.disconnect(); } catch (_) {}
  pgmPeerAudioEls.delete(slot);
  renderPeerSidebar();
}

function stopAllPgmPeerAudio() {
  for (const slot of Array.from(pgmPeerAudioEls.keys())) stopPgmPeerSlot(slot);
}

function setPgmPeerVolume(slot, value) {
  value = Math.min(1, Math.max(0, value));
  pgmPeerVolumes.set(slot, value);
  const entry = pgmPeerAudioEls.get(slot);
  if (!entry) return;
  // Normal path: drive the GainNode (works on iOS). Fallback path (Web
  // Audio unavailable, see consumePgmPeerSlot's catch): audioEl itself is
  // the one actually playing, unmuted, so adjust its native volume instead.
  if (entry.gainNode) entry.gainNode.gain.value = value;
  else entry.audioEl.volume = value;
}

// Admin -> viewer private talk (admin side): push-to-talk (mousedown/mouseup
// in the admin panel, unlike the viewer's own Mic/Talkback latch buttons
// above). Only one slot at a time per admin -- pressing a different slot's
// button while already talking closes the previous producer first (see
// produceAdminTalk's "last one wins").
async function startAdminTalk(streamId, slot) {
  if (adminTalkPressed) return;
  adminTalkPressed = true;
  try {
    await ensureSendTransport();
    const localStream = await navigator.mediaDevices.getUserMedia(MIC_CONSTRAINTS);
    if (!adminTalkPressed) { localStream.getTracks().forEach(t => t.stop()); return; } // released mid-setup
    const producer = await sendTransport.produce({
      track: localStream.getAudioTracks()[0],
      appData: { returnKind: 'adminTalk', streamId, slot },
      encodings: [{ maxBitrate: 128000 }],
    });
    producer._localStream = localStream;
    adminTalkProducer = producer;
    if (!adminTalkPressed) stopAdminTalk(); // released mid-setup, after the producer was already created
  } catch (err) {
    console.error('No se pudo hablar con el comentarista:', err);
    adminTalkPressed = false;
  }
}

function stopAdminTalk() {
  adminTalkPressed = false;
  if (!adminTalkProducer) return;
  try { adminTalkProducer._localStream?.getTracks().forEach(t => t.stop()); } catch (_) {}
  try { adminTalkProducer.close(); } catch (_) {}
  adminTalkProducer = null;
}

// Guest -> guest Latch talk (see togglePeerTalk, the actual click handler --
// this lower-level function is invoked from there, never bound to a raw
// mousedown/touchstart anymore): unlike startAdminTalk/startTalkback, this
// must PAUSE our own PGM (if we have one) while talking and RESTORE it to
// its pre-talk on/off state once stopped -- see peerTalkOn's comment above
// and applyPgmState(), which already does exactly that once peerTalkOn is
// toggled, no manual state stashing needed. Only one target at a time --
// togglePeerTalk() stops the previous one before starting a new target (see
// its own comment); the server also enforces "last one wins" regardless
// (see producePeerTalk).
async function startPeerTalk(slot) {
  if (peerTalkPressed || !activeStreamId) return;
  peerTalkPressed = true;
  peerTalkTargetSlot = slot;
  peerTalkOn = true;
  applyPgmState(); // pause our own PGM immediately, restored on release
  updatePeerTalkButtons(); // reflect the new active target right away, don't wait on the network
  try {
    await ensureSendTransport();
    const localStream = await navigator.mediaDevices.getUserMedia(MIC_CONSTRAINTS);
    if (!peerTalkPressed) { localStream.getTracks().forEach(t => t.stop()); return; } // released mid-setup
    const producer = await sendTransport.produce({
      track: localStream.getAudioTracks()[0],
      appData: { returnKind: 'peerTalk', streamId: activeStreamId, targetSlot: slot },
      encodings: [{ maxBitrate: 128000 }],
    });
    producer._localStream = localStream;
    peerTalkProducer = producer;
    if (!peerTalkPressed) stopPeerTalk(); // released mid-setup, after the producer was already created
  } catch (err) {
    console.error('No se pudo hablar con el otro comentarista:', err);
    peerTalkPressed = false;
    peerTalkOn = false;
    applyPgmState();
    updatePeerTalkButtons();
  }
}

function stopPeerTalk() {
  if (!peerTalkPressed && !peerTalkProducer) return;
  peerTalkPressed = false;
  peerTalkTargetSlot = null;
  peerTalkOn = false;
  applyPgmState(); // restore PGM to whatever it was right before the press
  updatePeerTalkButtons();
  if (!peerTalkProducer) return;
  try { peerTalkProducer._localStream?.getTracks().forEach(t => t.stop()); } catch (_) {}
  try { peerTalkProducer.close(); } catch (_) {}
  peerTalkProducer = null;
}

// Click handler for each peer sidebar box's "Hablar" button (see
// renderPeerSidebar): clicking the currently-active target's own button
// stops it (toggle off); clicking a DIFFERENT target while already talking
// switches directly to it (stop the old one first -- startPeerTalk() is a
// no-op while peerTalkPressed is already true, so skipping the stop here
// would silently swallow the new target); clicking with nothing active
// simply starts talking to that target.
function togglePeerTalk(slot) {
  if (peerTalkOn && peerTalkTargetSlot === slot) { stopPeerTalk(); return; }
  if (peerTalkOn) stopPeerTalk();
  startPeerTalk(slot);
}

// Admin -> viewer private talk (receiving viewer's side): plays whichever
// admin is currently talking to us over our existing recvTransport, same
// hidden-<audio> pattern as the PGM cross-monitor above.
async function consumeAdminTalkAudio() {
  if (!transport) return;
  try {
    const result = await request('consumeAdminTalk');
    stopAdminTalkAudio();
    if (!result || result.empty) return;
    const consumer = await transport.consume({
      id: result.id, producerId: result.producerId,
      kind: result.kind, rtpParameters: result.rtpParameters,
    });
    await request('resumeConsumer', { consumerId: consumer.id });
    const audioEl = document.createElement('audio');
    audioEl.autoplay = true;
    audioEl.style.display = 'none';
    audioEl.srcObject = new MediaStream([consumer.track]);
    document.body.appendChild(audioEl);
    audioEl.play().catch(() => {
      const retry = () => { audioEl.play().catch(() => {}); document.removeEventListener('click', retry); };
      document.addEventListener('click', retry);
    });
    adminTalkAudio = { consumer, audioEl };
  } catch (err) {
    console.error('No se pudo escuchar al administrador:', err);
  }
}

function stopAdminTalkAudio() {
  if (!adminTalkAudio) return;
  try { adminTalkAudio.consumer.close(); } catch (_) {}
  try { adminTalkAudio.audioEl.pause(); adminTalkAudio.audioEl.srcObject = null; adminTalkAudio.audioEl.remove(); } catch (_) {}
  adminTalkAudio = null;
}

// Guest -> guest push-to-talk (receiving end): plays whichever fellow
// commentator is currently PTT-talking to us, over our existing
// recvTransport. Same hidden-<audio> pattern as consumeAdminTalkAudio.
async function consumePeerTalkAudio() {
  if (!transport) return;
  try {
    const result = await request('consumePeerTalk');
    stopPeerTalkAudio();
    if (!result || result.empty) return;
    const consumer = await transport.consume({
      id: result.id, producerId: result.producerId,
      kind: result.kind, rtpParameters: result.rtpParameters,
    });
    await request('resumeConsumer', { consumerId: consumer.id });
    const audioEl = document.createElement('audio');
    audioEl.autoplay = true;
    audioEl.style.display = 'none';
    audioEl.srcObject = new MediaStream([consumer.track]);
    document.body.appendChild(audioEl);
    audioEl.play().catch(() => {
      const retry = () => { audioEl.play().catch(() => {}); document.removeEventListener('click', retry); };
      document.addEventListener('click', retry);
    });
    peerTalkAudio = { consumer, audioEl };
  } catch (err) {
    console.error('No se pudo escuchar al otro comentarista:', err);
  }
}

function stopPeerTalkAudio() {
  if (!peerTalkAudio) return;
  try { peerTalkAudio.consumer.close(); } catch (_) {}
  try { peerTalkAudio.audioEl.pause(); peerTalkAudio.audioEl.srcObject = null; peerTalkAudio.audioEl.remove(); } catch (_) {}
  peerTalkAudio = null;
}

// Viewer -> admin Talkback (admin side): plays whichever viewer is currently
// holding Talkback on `streamId`, over the admin's own recvTransport (`transport`,
// already used for the main video/audio subscription). Same hidden-<audio>
// pattern as consumeAdminTalkAudio/consumePgmPeerSlot above. Independent of
// the publisher's own consumeReturnAudio -- this is purely additive.
async function consumeTalkbackFromViewer(streamId) {
  if (!transport) return;
  try {
    const result = await request('consumeTalkback', { streamId });
    stopTalkbackFromViewer(streamId);
    if (!result || result.empty) return;
    const consumer = await transport.consume({
      id: result.id, producerId: result.producerId,
      kind: result.kind, rtpParameters: result.rtpParameters,
    });
    await request('resumeConsumer', { consumerId: consumer.id });
    const audioEl = document.createElement('audio');
    audioEl.autoplay = true;
    audioEl.style.display = 'none';
    audioEl.srcObject = new MediaStream([consumer.track]);
    document.body.appendChild(audioEl);
    audioEl.play().catch(() => {
      const retry = () => { audioEl.play().catch(() => {}); document.removeEventListener('click', retry); };
      document.addEventListener('click', retry);
    });
    talkbackFromViewerAudioEls.set(streamId, { consumer, audioEl });
  } catch (err) {
    console.error(`No se pudo escuchar el Talkback del stream ${streamId}:`, err);
  }
}

function stopTalkbackFromViewer(streamId) {
  const entry = talkbackFromViewerAudioEls.get(streamId);
  if (!entry) return;
  try { entry.consumer.close(); } catch (_) {}
  try { entry.audioEl.pause(); entry.audioEl.srcObject = null; entry.audioEl.remove(); } catch (_) {}
  talkbackFromViewerAudioEls.delete(streamId);
}

function stopAllTalkbackFromViewer() {
  for (const streamId of Array.from(talkbackFromViewerAudioEls.keys())) stopTalkbackFromViewer(streamId);
}

// Admin PGM "listen" (monitor-only): toggled per-stream from a button next to
// each stream's PGM box (see renderAdminStreamsList). Only one stream at a
// time -- switching to a different one (or a talkback call coming in, see
// handleMessage's 'talkbackAudioChanged') stops whichever was playing first.
async function togglePgmListen(streamId) {
  if (pgmListenStreamId === streamId) { stopPgmListen(); return; }
  stopPgmListen();
  pgmListenStreamId = streamId;
  renderAdminStreamsList(); // reflect "listening" state on the button right away
  const s = lastStreams.find(x => x.streamId === streamId);
  const slots = s?.pgmSlots || [];
  for (let slot = 0; slot < slots.length; slot++) {
    if (slots[slot]) await consumePgmListenSlot(streamId, slot);
  }
}

function stopPgmListen() {
  if (!pgmListenStreamId) return;
  pgmListenStreamId = null;
  for (const slot of Array.from(pgmListenAudioEls.keys())) stopPgmListenSlot(slot);
  renderAdminStreamsList();
}

// Reuses the same 'consumePgmPeer' request as the PGM cross-monitor feature
// (consumePgmPeerAudio server-side) -- an admin is never itself a PGM
// speaker, so there's no "own slot" to skip there. Safe to call for a slot
// that's already being monitored (replaces it) or currently empty (server
// responds {empty:true}, which just tears down any stale entry).
async function consumePgmListenSlot(streamId, slot) {
  if (pgmListenStreamId !== streamId || !transport) return;
  try {
    const result = await request('consumePgmPeer', { streamId, slot });
    stopPgmListenSlot(slot);
    if (pgmListenStreamId !== streamId) return; // switched away while this was in flight
    if (!result || result.empty) return;
    const consumer = await transport.consume({
      id: result.id, producerId: result.producerId,
      kind: result.kind, rtpParameters: result.rtpParameters,
    });
    await request('resumeConsumer', { consumerId: consumer.id });
    if (pgmListenStreamId !== streamId) { try { consumer.close(); } catch (_) {} return; }
    const audioEl = document.createElement('audio');
    audioEl.autoplay = true;
    audioEl.style.display = 'none';
    audioEl.srcObject = new MediaStream([consumer.track]);
    document.body.appendChild(audioEl);
    audioEl.play().catch(() => {
      const retry = () => { audioEl.play().catch(() => {}); document.removeEventListener('click', retry); };
      document.addEventListener('click', retry);
    });
    pgmListenAudioEls.set(slot, { consumer, audioEl });
  } catch (err) {
    console.error(`No se pudo escuchar el PGM (slot ${slot}) del stream ${streamId}:`, err);
  }
}

function stopPgmListenSlot(slot) {
  const entry = pgmListenAudioEls.get(slot);
  if (!entry) return;
  try { entry.consumer.close(); } catch (_) {}
  try { entry.audioEl.pause(); entry.audioEl.srcObject = null; entry.audioEl.remove(); } catch (_) {}
  pgmListenAudioEls.delete(slot);
}

// Admin "Escuchar Programa" (monitor-only): toggled per-stream from a button
// next to "Escuchar PGM" (see renderAdminStreamsList). Unlike "Escuchar PGM"
// (which fans out to one Consumer per active raw PGM slot, see
// togglePgmListen above), this is always exactly ONE Consumer -- the
// stream's REAL final program audio Producer (stream.audioProducer),
// whatever that currently is. Only one stream at a time, same convention as
// togglePgmListen.
async function toggleProgramListen(streamId) {
  if (programListenStreamId === streamId) { stopProgramListen(); return; }
  stopProgramListen();
  programListenStreamId = streamId;
  renderAdminStreamsList(); // reflect "listening" state on the button right away
  await consumeProgramAudio(streamId);
}

function stopProgramListen() {
  if (!programListenStreamId) return;
  programListenStreamId = null;
  if (programListenAudioEl) {
    try { programListenAudioEl.consumer.close(); } catch (_) {}
    try { programListenAudioEl.audioEl.pause(); programListenAudioEl.audioEl.srcObject = null; programListenAudioEl.audioEl.remove(); } catch (_) {}
    programListenAudioEl = null;
  }
  renderAdminStreamsList();
}

// Reuses the 'consumeProgramAudio' request (consumeProgramAudio server-side).
// Safe to call again for the stream already being monitored (e.g. its
// audioProducer just changed because "Mezclar PGM" was toggled, see the
// 'streams' handler's own re-consume-on-producer-change check) -- replaces
// the existing Consumer/<audio> cleanly. Responds {empty:true} if the stream
// currently has no audio Producer at all, which just tears down any stale
// element.
async function consumeProgramAudio(streamId) {
  if (programListenStreamId !== streamId || !transport) return;
  try {
    const result = await request('consumeProgramAudio', { streamId });
    if (programListenStreamId !== streamId) return; // switched away while this was in flight
    if (programListenAudioEl) {
      try { programListenAudioEl.consumer.close(); } catch (_) {}
      try { programListenAudioEl.audioEl.pause(); programListenAudioEl.audioEl.srcObject = null; programListenAudioEl.audioEl.remove(); } catch (_) {}
      programListenAudioEl = null;
    }
    if (!result || result.empty) return;
    const consumer = await transport.consume({
      id: result.id, producerId: result.producerId,
      kind: result.kind, rtpParameters: result.rtpParameters,
    });
    await request('resumeConsumer', { consumerId: consumer.id });
    if (programListenStreamId !== streamId) { try { consumer.close(); } catch (_) {} return; }
    const audioEl = document.createElement('audio');
    audioEl.autoplay = true;
    audioEl.style.display = 'none';
    audioEl.srcObject = new MediaStream([consumer.track]);
    document.body.appendChild(audioEl);
    audioEl.play().catch(() => {
      const retry = () => { audioEl.play().catch(() => {}); document.removeEventListener('click', retry); };
      document.addEventListener('click', retry);
    });
    programListenAudioEl = { consumer, audioEl };
  } catch (err) {
    console.error(`No se pudo escuchar el programa del stream ${streamId}:`, err);
  }
}

function resetReturnAudio() {
  try { pgmProducer?.close(); } catch (_) {}
  try { talkbackProducer?.close(); } catch (_) {}
  pgmProducer = null;
  talkbackProducer = null;
  pgmAnalyser = null;
  talkbackAnalyser = null;
  micOn = false;
  talkbackOn = false;
  stopAllPgmPeerAudio();
  stopAdminTalkAudio();
  stopPeerTalk();
  stopPeerTalkAudio();
  pgmOwnSlot = null;
  updateReturnAudioUI();
}

function toggleFullscreen() {
  const c = document.getElementById('video-container');
  if (document.fullscreenElement) document.exitFullscreen();
  else c.requestFullscreen().catch(() => {});
}

// Mic/Talkback (#return-audio-controls) normally live inline inside
// #video-controls-bar, alongside Name/stream name/g2g/Fullscreen -- that's
// their correct, "bien situado" position in normal viewing. But the
// Fullscreen API (see toggleFullscreen above) only ever fullscreens
// #video-container, so anything left behind in #video-controls-bar
// (a sibling) simply disappears the moment fullscreen is entered. To keep
// Mic/Talkback usable while fullscreen, physically move that one element
// INTO #video-container (as a bottom-right overlay, see .return-audio-fs)
// on the way in, and back out to its normal spot in the bar on the way out.
// Nothing else in the bar moves -- Name/stream name/g2g/Fullscreen are
// meant to disappear in fullscreen, only Mic/Talkback are the exception.
document.addEventListener('fullscreenchange', () => {
  const videoContainer = document.getElementById('video-container');
  const controls = document.getElementById('return-audio-controls');
  // Normal home: last child of .controls-bar-right, right after the name
  // input, so the on-screen order reads Name, Mic, Talkback (see index.html).
  const rightGroup = document.querySelector('.controls-bar-right');
  if (!videoContainer || !controls || !rightGroup) return;
  if (document.fullscreenElement === videoContainer) {
    videoContainer.appendChild(controls);
    controls.classList.add('return-audio-fs');
  } else {
    rightGroup.appendChild(controls);
    controls.classList.remove('return-audio-fs');
  }
});

// ── Audio/video jitter buffer ──
// Always pins the incoming AUDIO receiver to AUDIO_BUFFER_MS. For a
// guest-link (commentator) session, ALSO pins the incoming VIDEO receiver
// to the same minimum -- a commentator's whole job is reacting LIVE to a
// picture change (a cut, a goal, whatever) by speaking over it, so every ms
// their OWN browser holds that video back before showing it to them is a ms
// their reaction (and therefore their voice reaching the program mix) is
// LATE, stacked on top of everything server-side (PGM mixing, SRT
// transcode, etc.) -- this was previously left at the browser's normal,
// more generous default (smoother under real jitter, but higher latency),
// which is the right tradeoff for a passive logged-in viewer but actively
// works against a commentator. No effect on a non-guest-link session's
// video -- smoothness still wins there, since nothing they do depends on
// reacting to it within milliseconds.
function applyAudioBufferTarget() {
  const audioConsumer = activeConsumers.find(c => c.track && c.track.kind === 'audio');
  _setJitterBufferTarget(audioConsumer, AUDIO_BUFFER_MS);
  if (streamLocked) {
    const videoConsumer = activeConsumers.find(c => c.track && c.track.kind === 'video');
    _setJitterBufferTarget(videoConsumer, AUDIO_BUFFER_MS);
  }
}

function _setJitterBufferTarget(consumer, ms) {
  const receiver = consumer?.rtpReceiver;
  if (!receiver) return;
  try {
    if ('jitterBufferTarget' in receiver) {
      // Newer standard API: target buffer in milliseconds.
      receiver.jitterBufferTarget = ms;
    } else if ('playoutDelayHint' in receiver) {
      // Older Chrome API: target delay in seconds.
      receiver.playoutDelayHint = ms / 1000;
    }
  } catch (err) {
    console.warn('No se pudo ajustar el buffer de jitter:', err);
  }
}

// ── Admin panel ──
function toggleAdmin() {
  const p = document.getElementById('admin-panel');
  const isAdmin = ['admin', 'superadmin'].includes(userRole);
  // User Management (create/delete users, Reset Server) and SRT inputs both
  // stay strictly admin/superadmin-only -- a 'publisher' only ever gets this
  // panel open to reach the Streams list's guest-link buttons (see
  // renderAdminStreamsList's per-role gating below).
  const userMgmt = document.getElementById('user-mgmt-panel');
  if (userMgmt) userMgmt.style.display = isAdmin ? 'block' : 'none';
  const srtPanel = document.getElementById('srt-inputs-panel');
  if (srtPanel) srtPanel.style.display = isAdmin ? 'block' : 'none';
  const srtOutputsPanel = document.getElementById('srt-outputs-panel');
  if (srtOutputsPanel) srtOutputsPanel.style.display = isAdmin ? 'block' : 'none';
  p.style.display = p.style.display === 'none' ? 'block' : 'none';
  if (p.style.display === 'block') {
    if (isAdmin) { loadUsers(); loadSrtInputs(); loadSrtOutputs(); }
    renderAdminStreamsList();
  }
}

// Belt-and-suspenders: re-render the admin "Streams" panel (PGM slots,
// Talkback light) every few seconds while it's visible, on top of the
// normal event-driven re-renders (see renderStreamList/broadcastStreams).
// Cheap (just redraws from the already-received lastStreams, no network
// call) and guards against ever missing a single WS push leaving the panel
// looking frozen/stale.
setInterval(() => {
  const p = document.getElementById('admin-panel');
  if (p && p.style.display === 'block') renderAdminStreamsList();
}, 3000);

// Same belt-and-suspenders rationale as above, for the "Entradas SRT" panel:
// unlike the Streams list (pushed live over the signaling WS, see
// broadcastStreams), SRT input connection status (connected/reconnecting,
// see srt-ingest-manager.js's getStatus()) is only ever computed on demand
// by the REST API -- loadSrtInputs() was previously only called once, when
// the admin panel is first opened, so "Esperando conexi\u00f3n..." could get
// stuck on screen forever even after the input actually connected. This is
// a real network call (unlike the cheap from-cache re-render above), so it
// runs on its own, slightly less aggressive cadence.
setInterval(() => {
  const isAdmin = ['admin', 'superadmin'].includes(userRole);
  if (!isAdmin) return;
  const p = document.getElementById('admin-panel');
  const srtPanel = document.getElementById('srt-inputs-panel');
  if (p && p.style.display === 'block' && srtPanel && srtPanel.style.display !== 'none') {
    loadSrtInputs();
  }
  // Same rationale as above, for the "Salidas SRT" panel (srt-output-manager.js's
  // isRunning() status is likewise only ever computed on demand by the REST API).
  const srtOutputsPanel = document.getElementById('srt-outputs-panel');
  if (p && p.style.display === 'block' && srtOutputsPanel && srtOutputsPanel.style.display !== 'none') {
    loadSrtOutputs();
  }
}, 4000);

// QC editorial incident reporting now lives entirely in the dedicated
// /qc.html + qc.js app (see the plan this was migrated to) -- the embedded
// incident panel/modal that used to live here (and the flat 'qc' role) has
// been removed. QC-capable accounts (qc_coordinator/qc_supervisor/
// qc_engineer/qc_auditor) are redirected to /qc.html at login (see
// doLogin()); admin/superadmin can reach it via the "\u2194 Control de calidad"
// link shown next to Logout (see startViewer()/toggleAdmin's header setup).

const PGM_MAX_SLOTS = 3;

// Converts a linear volume multiplier (0..2, see setPgmVolume/setAmbientVolume
// -- 1.0 = unity gain, matches the <input type=range min=0 max=200> below) to
// a dB readout string, same convention as a real mixing console's channel
// strip (0.0 dB at unity, negative below, positive above, -\u221e at zero)
// instead of a raw 0-200% number.
function volumeToDbLabel(volume) {
  if (!(volume > 0)) return '-\u221e dB';
  const db = 20 * Math.log10(volume);
  return `${db >= 0 ? '+' : ''}${db.toFixed(1)} dB`;
}

// Live-updates a channel strip's dB readout as its fader moves, called from
// the slider's own oninput (see renderPgmSlots) right before the actual
// setPgmVolume/setAmbientVolume network call -- avoids waiting for the next
// full re-render (which is also suspended mid-drag, see adminPanelHoldStart)
// just to reflect the number the admin is actively dragging towards.
function updateChannelDb(inputEl) {
  const dbEl = inputEl.closest('.channel-strip')?.querySelector('.channel-strip-db');
  if (dbEl) dbEl.textContent = volumeToDbLabel(inputEl.value / 100);
}

// Renders ONE mixing-console-style channel strip: a status badge (Libre/
// Activo/Hablando), name, dB readout, vertical fader + narrow VU meter side
// by side (same rotated-<input> technique as .fader-vertical-wrap elsewhere
// in this file), and an optional button at the bottom (push-to-talk for a
// PGM slot, omitted for Ambiente). Shared by both renderPgmSlots' 3 PGM
// slots and its 1 Ambiente strip below, so all 4 sit side by side in the
// same .channel-strip-row with an identical look.
function renderChannelStrip({ label, title, volume, vuId, vuTitle, disabled, statusLabel, statusClass, onFaderInput, faderTitle, button }) {
  const volumePct = Math.round(volume * 100);
  return `
    <div class="channel-strip">
      <span class="channel-strip-status ${statusClass}">${statusLabel}</span>
      <span class="channel-strip-label" title="${title ?? label}">${label}</span>
      <span class="channel-strip-db">${disabled ? '--' : volumeToDbLabel(volume)}</span>
      <div class="channel-strip-fader-row">
        <div class="fader-vertical-wrap channel-strip-fader-wrap">
          <input type="range" min="0" max="200" value="${volumePct}" ${disabled ? 'disabled' : ''}
            onmousedown="adminPanelHoldStart()" onmouseup="adminPanelHoldEnd()"
            ontouchstart="adminPanelHoldStart()" ontouchend="adminPanelHoldEnd()"
            oninput="updateChannelDb(this); ${onFaderInput}" aria-label="Volumen de ${label}" title="${faderTitle ?? 'Volumen'}">
        </div>
        <div id="${vuId}" class="admin-vu-meter-vertical" title="${vuTitle ?? `Nivel de ${label}`}"></div>
      </div>
      ${button ?? ''}
    </div>`;
}

// Per-stream mixer row: one compact vertical channel strip per PGM slot
// (user or "Libre", a volume fader driving setPgmVolume, a segmented VU
// meter fed by the 'pgmLevels' push -- see handleMessage -- and a
// push-to-talk button letting the admin speak PRIVATELY to that one
// commentator, see startAdminTalk/stopAdminTalk) PLUS one more for Ambiente
// (setAmbientVolume, see its own comment) -- all side by side in a single
// row, mixing-console style, instead of one full-width row per commentator.
function renderPgmSlots(s) {
  const slots = s.pgmSlots || new Array(PGM_MAX_SLOTS).fill(null);
  const anyActive = slots.some(Boolean);
  const pgmStrips = slots.map((slot, i) => {
    const label = slot ? (slot.user || 'Hablante') : 'Libre';
    const volume = slot ? (slot.volume ?? 1) : 1;
    const talkHandlers = slot
      ? `onmousedown="adminPanelHoldStart(); startAdminTalk('${s.streamId}', ${i})" ` +
        `onmouseup="adminPanelHoldEnd(); stopAdminTalk()" onmouseleave="adminPanelHoldEnd(); stopAdminTalk()" ` +
        `ontouchstart="event.preventDefault(); adminPanelHoldStart(); startAdminTalk('${s.streamId}', ${i})" ` +
        `ontouchend="event.preventDefault(); adminPanelHoldEnd(); stopAdminTalk()"`
      : '';
    // Per-commentator Talkback status: shown as "Hablando" on the status
    // badge itself (instead of a separate LED dot) only when THIS slot's
    // occupant (matched by peerId, not display name -- names can repeat/be
    // blank) is the one currently, actively speaking on Talkback (see
    // talkbackActive/talkbackPeerId in getActiveStreams) -- not just "has it
    // open" (stays true, paused, for their whole session).
    const talkbackLit = !!(slot && s.talkbackActive && slot.peerId && slot.peerId === s.talkbackPeerId);
    const statusLabel = !slot ? 'Libre' : (talkbackLit ? 'Hablando' : 'Activo');
    const statusClass = !slot ? '' : (talkbackLit ? 'channel-strip-status-talk' : 'channel-strip-status-active');
    return renderChannelStrip({
      label, title: `Slot ${i + 1}: ${label}`, volume, disabled: !slot,
      vuId: `pgm-vu-${s.streamId}-${i}`, vuTitle: 'Nivel PGM',
      statusLabel, statusClass,
      onFaderInput: `setPgmVolume('${s.streamId}', ${i}, this.value/100)`,
      button: `<button type="button" class="btn-admin-talk channel-strip-btn" ${slot ? '' : 'disabled'} ${talkHandlers}
        aria-label="Hablar en privado con ${label}" title="Hablar en privado con este comentarista (mantener presionado)">\ud83c\udf99</button>`,
    });
  }).join('');
  // Ambient-vs-PGM balance in the server-side program mix (see
  // mediasoup-manager.js/program-audio-mixer.js/.py's "volume" element on the
  // ambient branch) -- only actually audible while "Mezclar PGM" is on for
  // this stream (s.programAudioMixEnabled), same as a PGM slot's own fader
  // being disabled while that slot is empty. No talk button -- there's no
  // one to talk to on this channel.
  // "Mezclar PGM" lives as the Ambiente strip's own bottom button (same slot
  // each PGM strip uses for its \ud83c\udf99 talk button), directly below the Ambiente
  // fader it governs -- instead of a separate full-width button up in the
  // stream header, far from the fader it actually affects.
  const mixButton = `<button type="button" class="channel-strip-btn btn-srt-mix ${s.programAudioMixEnabled ? 'active' : ''}"
    onclick="toggleProgramAudioMix('${s.streamId}', ${!s.programAudioMixEnabled})"
    aria-label="${s.programAudioMixEnabled ? 'Dejar de mezclar PGM' : 'Mezclar PGM'}"
    title="Mezclar el PGM de los comentaristas con el audio ambiente en la se\u00f1al de programa">\ud83c\udf9a</button>`;
  const ambientStrip = renderChannelStrip({
    label: 'Ambiente', volume: s.ambientVolume ?? 1, disabled: !s.programAudioMixEnabled,
    vuId: `ambient-vu-${s.streamId}`, vuTitle: 'Nivel de audio ambiente (antes de mezclar PGM)',
    statusLabel: s.programAudioMixEnabled ? 'Activo' : 'Inactivo',
    statusClass: s.programAudioMixEnabled ? 'channel-strip-status-active' : '',
    onFaderInput: `setAmbientVolume('${s.streamId}', this.value/100)`,
    faderTitle: s.programAudioMixEnabled ? 'Volumen de ambiente en la mezcla' : 'Activ\u00e1 \"Mezclar PGM\" para que este control tenga efecto',
    button: mixButton,
  });
  // Whole-group "incoming call" box (see .admin-pgm-slots.talkback-active):
  // lit whenever ANYONE is actively on Talkback for this stream, on top of
  // each PGM strip's own "Hablando" status badge that already pinpoints
  // exactly who.
  const callActive = s.talkbackActive ? ' talkback-active' : '';
  // "Hablar a los 3": same push-to-talk mechanism as each strip's own
  // "\ud83c\udf99" button (startAdminTalk/stopAdminTalk), just targeting slot='all' so
  // the server fans the admin's mic out to EVERY currently active PGM
  // speaker on this stream at once (see produceAdminTalk). Disabled when
  // nobody's on PGM -- nothing to talk to.
  const talkAllHandlers = anyActive
    ? `onmousedown="adminPanelHoldStart(); startAdminTalk('${s.streamId}', 'all')" ` +
      `onmouseup="adminPanelHoldEnd(); stopAdminTalk()" onmouseleave="adminPanelHoldEnd(); stopAdminTalk()" ` +
      `ontouchstart="event.preventDefault(); adminPanelHoldStart(); startAdminTalk('${s.streamId}', 'all')" ` +
      `ontouchend="event.preventDefault(); adminPanelHoldEnd(); stopAdminTalk()"`
    : '';
  // Admin/publisher PGM "listen" (monitor-only, see togglePgmListen): now a
  // compact speaker-icon button pinned bottom-right, right next to "Hablar a
  // los 3" below the fader row, instead of a separate text button up in the
  // stream header.
  const listening = pgmListenStreamId === s.streamId;
  // "Escuchar Programa": the REAL final program audio (ambiente, o
  // ambiente+PGM ya mezclados -- ver consumeProgramAudio), a diferencia de
  // "Escuchar PGM" (solo comentaristas crudos, sin ambiente). Botones
  // separados, uno al lado del otro, para no confundir cu\u00e1l es cu\u00e1l.
  const listeningProgram = programListenStreamId === s.streamId;
  return `<div class="admin-pgm-slots${callActive}">
    <div class="channel-strip-row">${pgmStrips}${ambientStrip}</div>
    <div class="channel-strip-footer">
      <button type="button" class="btn-admin-talk-all" ${anyActive ? '' : 'disabled'} ${talkAllHandlers}
        title="Hablar a los 3 comentaristas a la vez (mantener presionado)">Hablar a los 3</button>
      <button type="button" class="btn-pgm-listen btn-pgm-listen-icon ${listeningProgram ? 'active' : ''}" onclick="toggleProgramListen('${s.streamId}')"
        aria-label="${listeningProgram ? 'Dejar de escuchar Programa' : 'Escuchar Programa'}" title="Escuchar el audio final de programa (ambiente + PGM mezclados, lo mismo que sale por SRT)">\ud83d\udd0a</button>
      <button type="button" class="btn-pgm-listen btn-pgm-listen-icon ${listening ? 'active' : ''}" onclick="togglePgmListen('${s.streamId}')"
        aria-label="${listening ? 'Dejar de escuchar PGM' : 'Escuchar PGM'}" title="Escuchar solo a los comentaristas (crudo, sin ambiente)">\ud83c\udfa7</button>
    </div>
  </div>`;
}

async function setPgmVolume(streamId, slot, volume) {
  try {
    await request('setPgmVolume', { streamId, slot, volume: parseFloat(volume) });
  } catch (err) {
    console.error('No se pudo ajustar el volumen PGM:', err);
  }
}

// Ambient-vs-PGM balance in the server-side program mix (see
// mediasoup-manager.js/program-audio-mixer.js/.py's "volume" element on the
// ambient branch) -- mirrors setPgmVolume above exactly, just a single
// stream-wide value instead of one per PGM slot.
async function setAmbientVolume(streamId, volume) {
  try {
    await request('setAmbientVolume', { streamId, volume: parseFloat(volume) });
  } catch (err) {
    console.error('No se pudo ajustar el volumen de ambiente:', err);
  }
}

// Talkback status: shown as a per-commentator LED next to each PGM slot's
// name (see renderPgmSlots's talkbackDot) rather than one global line here,
// since a viewer/commentator occupying a slot is the normal case this is
// used for. This fallback line only appears for the (rarer) case where the
// current Talkback speaker ISN'T any of this stream's PGM slot occupants
// (e.g. a plain viewer with no PGM/Mic active at all) -- otherwise it stays
// empty, since the per-slot LED already covers it and a second, separate
// indicator for the same person would be redundant/confusing.
function renderTalkbackStatus(s) {
  if (!s.talkbackActive) return '';
  const inSomeSlot = Array.isArray(s.pgmSlots) && s.pgmSlots.some(slot => slot && slot.peerId === s.talkbackPeerId);
  if (inSomeSlot) return '';
  return `
    <div style="display:flex; align-items:center; gap:var(--space-sm); font-size:var(--text-sm); color:var(--color-text-muted); margin-top:var(--space-sm);">
      <span style="width:11px; height:11px; border-radius:50%; display:inline-block; flex-shrink:0;
        background:var(--color-success); "></span>
      <span>Talkback: ${s.talkbackUser || 'activo'}</span>
    </div>`;
}

// Connected guests (see signaling.js's withGuestPeers): one "✖" disconnect
// button per guest-link viewer currently attached to this stream, stacked
// in the stream card's side column (see renderAdminStreamsList) alongside
// "Forzar cierre". Labels with whatever displayName they're using in a PGM
// slot, if they're occupying one (see renderPgmSlots) -- otherwise falls
// back to a generic "Invitado" since every guest of the same stream shares
// the same generic peerUser string server-side ("guest:<streamId>").
function renderConnectedGuests(s) {
  const guests = s.guests || [];
  if (!guests.length) return '';
  const slots = s.pgmSlots || [];
  const rows = guests.map((g) => {
    const slot = slots.find((sl) => sl && sl.peerId === g.peerId);
    const label = slot?.user || 'Invitado';
    return `
    <button type="button" class="btn-disconnect-guest" onclick="disconnectGuest('${g.peerId}')" title="Desconectar a ${label}">✖ ${label}</button>`;
  }).join('');
  return `<div class="stream-card-guests-label">Invitados (${guests.length})</div>${rows}`;
}

// Guest-link generation ("Copiar enlace"): reuses lastStreams (already kept
// up to date by renderStreamList/handleMessage) rather than a separate
// fetch, so this list matches whatever's currently live.
function renderAdminStreamsList() {
  const container = document.getElementById('admin-stream-list');
  if (!container) return;
  // Don't rebuild this panel's DOM while the admin is actively dragging a
  // volume slider or holding a "talk" button (see adminPanelHoldStart):
  // replacing those nodes mid-interaction breaks the browser's pointer
  // capture, which made the sliders feel completely unresponsive. The next
  // 'streams' push after release re-renders normally.
  if (adminPanelSuspendRender) return;
  if (!lastStreams.length) {
    container.innerHTML = '<div style="color:var(--color-text-muted); font-size:var(--text-base); padding:var(--space-xs) 0;">No active streams</div>';
    return;
  }
  // A 'publisher' account ("streamer") sees EVERY stream in this list (just
  // the name -- see GET /api/streams, unrestricted by role) but can only
  // MANAGE (guest link, PGM listen/volume/private talk, connected-guests
  // list) the ones it is CURRENTLY the live owner of, matched via
  // s.metadata.user (set server-side from its own login, see 'produce' in
  // signaling.js) against this browser's own logged-in username. admin/
  // superadmin can always manage every stream. Force-stop stays
  // admin/superadmin-only regardless of ownership (see canManageStream's
  // docs in signaling.js) -- it's more destructive than adjusting your own
  // stream's controls. Every check here is cosmetic only: the server
  // enforces the exact same rule again (see canManageStream in
  // signaling.js), so this can never be bypassed by tampering with the UI.
  const isAdmin = ['admin', 'superadmin'].includes(userRole);
  const isPublisher = userRole === 'publisher';
  container.innerHTML = sortStreamsForAdmin(lastStreams).map(s => {
    const label = s.streamName || s.streamId.replace('stream-', 'CH ');
    const canManage = isAdmin || (isPublisher && s.metadata?.user === currentUsername);
    const forceStopBtn = isAdmin ? `
        <button type="button" class="stream-card-force-stop" onclick="forceStopStream('${s.streamId}')"
          title="Cierra este stream ahora mismo en el servidor, sin afectar a los demás (el publisher deberá volver a iniciarlo)">Forzar cierre</button>` : '';
    // "Encima de los faders": enlace de invitado + enlace HLS, agrupados en
    // una sola fila arriba del bloque de mezcla (ver .stream-card-links-row).
    const linkButtons = canManage ? `
        <span class="link-status" data-stream="${s.streamId}" style="font-size:var(--text-sm); color:var(--color-text-muted); min-width:140px;"></span>
        <button onclick="copyGuestLink('${s.streamId}')" style="background:var(--color-surface-raised); color:var(--color-info); font-size:var(--text-sm); padding:var(--space-xs) var(--space-md);">Copiar enlace</button>
        <button onclick="regenerateGuestLink('${s.streamId}')" style="background:var(--color-surface-raised); color:var(--color-text); font-size:var(--text-sm); padding:var(--space-xs) var(--space-md);"
          title="Genera un enlace nuevo; el viejo deja de servir para conectarse (no desconecta a quién ya está conectado)">New Link</button>` : '';
    // HLS link (WebOS/Smart TV): every logged-in role can generate/copy it
    // (see hlsLinkAuth server-side), unlike the guest link -- so this is
    // shown for EVERY stream row here, not just canManage ones.
    const hlsLinkButton = `
        <span class="hls-link-status" data-stream="${s.streamId}" style="font-size:var(--text-sm); color:var(--color-text-muted); min-width:100px;"></span>
        <button onclick="copyHlsLink('${s.streamId}')" style="background:var(--color-surface-raised); color:var(--color-text); font-size:var(--text-sm); padding:var(--space-xs) var(--space-md);"
          title="Copiar enlace HLS (para reproducir en Smart TV/WebOS)">Copiar HLS</button>`;
    // "A la derecha de los faders, en columna": invitados conectados + forzar
    // cierre (ver .stream-card-side-column). "Mezclar PGM" ahora vive dentro
    // de renderPgmSlots, debajo del fader de Ambiente.
    const sideColumn = canManage ? `
      <div class="stream-card-side-column">
        ${renderConnectedGuests(s)}
        ${forceStopBtn}
      </div>` : '';
    // Per-device "which mixers do I want to see" checkbox (see
    // toggleMixerVisibility) -- unticked collapses the card down to just
    // this header row (drag handle + checkbox + title), hiding the links
    // row and the whole mixer/side column below.
    const mixerVisible = !adminHiddenMixers.has(s.streamId);
    const body = mixerVisible ? `
      <div class="stream-card-links-row">${linkButtons}${hlsLinkButton}</div>
      ${canManage ? renderTalkbackStatus(s) : ''}
      <div class="stream-card-mixer-row">
        <div class="stream-card-mixer-main">${canManage ? renderPgmSlots(s) : ''}</div>
        ${sideColumn}
      </div>` : '';
    // Drag-and-drop reordering (see handleStreamDrop et al.): `draggable`
    // starts as "false" and only the small ⠿ handle flips it to "true" for
    // the duration of the gesture (see the handle's own onmousedown/
    // onmouseup below) -- see those functions' own docs for why the whole
    // card isn't draggable from anywhere.
    return `
    <div class="stream-card" draggable="false"
      ondragstart="handleStreamDragStart(event, '${s.streamId}')" ondragend="handleStreamDragEnd(event)"
      ondragover="event.preventDefault()" ondragenter="handleStreamDragEnter(event)" ondragleave="handleStreamDragLeave(event)"
      ondrop="handleStreamDrop(event, '${s.streamId}')">
      <div class="stream-card-header">
        <span class="stream-card-drag-handle" title="Arrastrar para reordenar"
          onmousedown="this.closest('.stream-card').setAttribute('draggable','true')"
          onmouseup="this.closest('.stream-card').setAttribute('draggable','false')">⠿</span>
        <label class="stream-card-visibility-toggle" title="${mixerVisible ? 'Ocultar mezclador de audio' : 'Mostrar mezclador de audio'}">
          <input type="checkbox" ${mixerVisible ? 'checked' : ''} onchange="toggleMixerVisibility('${s.streamId}', this.checked)">
          <span class="stream-card-title">${label}</span>
        </label>
      </div>
      ${body}
    </div>`;
  }).join('');
}

// Admin "Forzar cierre": kills ONE stream on the server right now, unlike
// Reset Server (which nukes every stream/viewer) -- e.g. a publisher stuck
// disconnected ungracefully, occupying its channel with no way for anyone
// (including that same operator) to republish it without a full reset. See
// the WS 'forceUnpublish' handler in signaling.js.
async function forceStopStream(streamId) {
  if (!confirm(`¿Forzar el cierre del stream "${streamId}"?\n\nCorta la transmisión en el servidor ahora mismo; el resto de streams/viewers no se ven afectados. El publisher deberá volver a iniciarlo.`)) return;
  try {
    await request('forceUnpublish', { streamId });
  } catch (e) {
    alert(`No se pudo forzar el cierre: ${e.message}`);
  }
}

async function copyGuestLink(streamId) {
  const statusEl = document.querySelector(`.link-status[data-stream="${streamId}"]`);
  if (statusEl) statusEl.textContent = 'Generando...';
  try {
    const res = await apiCall('GET', `/api/streams/${encodeURIComponent(streamId)}/link`);
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      if (statusEl) statusEl.textContent = err.error || 'Stream no activo';
      return;
    }
    const { url } = await res.json();
    await navigator.clipboard.writeText(url);
    if (statusEl) {
      statusEl.textContent = '✓ Copiado';
      setTimeout(() => { if (statusEl.textContent === '✓ Copiado') statusEl.textContent = ''; }, 3000);
    }
  } catch (e) {
    if (statusEl) statusEl.textContent = `Error: ${e.message}`;
  }
}

// HLS link (WebOS/Smart TV playback, see hls.html): unlike the guest link,
// EVERY logged-in role (admin/superadmin/publisher/viewer) can generate/copy
// it (see hlsLinkAuth server-side) -- a plain viewer gains no other new
// capability from this. Used both by #btn-hls-link (video-controls-bar, no
// per-stream status element) and by the admin panel's per-row button (which
// does have one, see .hls-link-status) -- falls back to briefly relabeling
// the button itself when no status element is found.
async function copyHlsLink(streamId) {
  if (!streamId) return;
  const statusEl = document.querySelector(`.hls-link-status[data-stream="${streamId}"]`);
  const btn = !statusEl ? document.getElementById('btn-hls-link') : null;
  const originalBtnText = btn ? btn.textContent : null;
  const setStatus = (text) => {
    if (statusEl) statusEl.textContent = text;
    else if (btn) btn.textContent = text;
  };
  const restoreBtn = (delay) => {
    if (btn) setTimeout(() => { btn.textContent = originalBtnText; }, delay);
  };
  setStatus(statusEl ? 'Generando...' : '⏳ HLS');
  try {
    const res = await apiCall('GET', `/api/streams/${encodeURIComponent(streamId)}/hls-link`);
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      setStatus(statusEl ? (err.error || 'Stream no activo') : '✖ HLS');
      restoreBtn(2500);
      return;
    }
    const { url } = await res.json();
    await navigator.clipboard.writeText(url);
    setStatus(statusEl ? '✓ Copiado' : '✓ HLS');
    if (statusEl) setTimeout(() => { if (statusEl.textContent === '✓ Copiado') statusEl.textContent = ''; }, 3000);
    restoreBtn(2500);
  } catch (e) {
    setStatus(statusEl ? `Error: ${e.message}` : '✖ HLS');
    restoreBtn(2500);
  }
}

// Admin "New Link": rotates the guest key (see backend's regenerateStreamGuestLink)
// so the OLD link stops working for any FUTURE connection attempt. Does NOT
// disconnect whoever is already connected with the old link -- use the
// "❌ Desconectar" button per guest (see renderConnectedGuests) for that.
async function regenerateGuestLink(streamId) {
  if (!confirm('¿Generar un enlace nuevo para este stream?\n\nEl enlace viejo dejará de funcionar para NUEVAS conexiones, ' +
    'pero no desconecta a quien ya está conectado con él (usará el botón Desconectar para eso).')) return;
  const statusEl = document.querySelector(`.link-status[data-stream="${streamId}"]`);
  if (statusEl) statusEl.textContent = 'Generando...';
  try {
    const res = await apiCall('POST', `/api/streams/${encodeURIComponent(streamId)}/link/regenerate`);
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      if (statusEl) statusEl.textContent = err.error || 'Error';
      return;
    }
    const { url } = await res.json();
    await navigator.clipboard.writeText(url);
    if (statusEl) {
      statusEl.textContent = '✓ Nuevo enlace copiado';
      setTimeout(() => { if (statusEl.textContent === '✓ Nuevo enlace copiado') statusEl.textContent = ''; }, 3000);
    }
  } catch (e) {
    if (statusEl) statusEl.textContent = `Error: ${e.message}`;
  }
}

// Admin "Disconnect": forcibly kicks a guest-link viewer right now (see
// signaling.js's 'disconnectGuest' WS case).
async function disconnectGuest(peerId) {
  try {
    await request('disconnectGuest', { peerId });
  } catch (e) {
    alert(`No se pudo desconectar al invitado: ${e.message}`);
  }
}

function showAddUser() {
  document.getElementById('add-user-form').style.display = 'block';
  document.getElementById('new-username').value = '';
  document.getElementById('new-password').value = '';
  document.getElementById('new-role').value = 'viewer';
}

async function apiCall(method, path, body) {
  const opts = {
    method,
    headers: { 'Authorization': `Bearer ${authToken}`, 'Content-Type': 'application/json' },
  };
  if (body) opts.body = JSON.stringify(body);
  const res = await fetch(`${baseUrl}${path}`, opts);
  return res;
}

async function loadUsers() {
  const res = await apiCall('GET', '/api/users');
  if (!res.ok) return;
  const users = await res.json();
  const list = document.getElementById('user-list');
  list.innerHTML = users.map(u => `
    <div style="display:flex; align-items:center; gap:var(--space-md); padding:var(--space-sm); border-bottom:1px solid var(--color-border);">
      <span style="flex:1; font-weight:var(--font-weight-bold);">${u.username}</span>
      <select aria-label="Role" onchange="changeRole(${u.id}, this.value)" style="padding:var(--space-xs) var(--space-sm); border-radius:var(--radius-sm); border:1px solid var(--color-border); background:var(--color-bg); color:var(--color-text); font-size:var(--text-sm);">
        <option value="viewer" ${u.role==='viewer'?'selected':''}>viewer</option>
        <option value="publisher" ${u.role==='publisher'?'selected':''}>publisher</option>
        <option value="admin" ${u.role==='admin'?'selected':''}>admin</option>
      </select>
      <button onclick="editPassword(${u.id}, '${u.username}')" style="background:var(--color-surface-raised); font-size:var(--text-sm); padding:var(--space-xs) var(--space-md);">Pass</button>
      <button onclick="deleteUser(${u.id}, '${u.username}')" style="background:var(--color-danger-subtle); font-size:var(--text-sm); padding:var(--space-xs) var(--space-md); color:var(--color-danger-hover);">Delete</button>
    </div>
  `).join('');
}

async function addUser() {
  const username = document.getElementById('new-username').value.trim();
  const password = document.getElementById('new-password').value.trim();
  const role = document.getElementById('new-role').value;
  if (!username || !password) return;
  const res = await apiCall('POST', '/api/users', { username, password, role });
  if (res.ok) {
    document.getElementById('add-user-form').style.display = 'none';
    loadUsers();
  } else {
    const err = await res.json();
    alert(err.error || 'Error creating user');
  }
}

async function changeRole(id, role) {
  await apiCall('PUT', `/api/users/${id}`, { role });
  loadUsers();
}

async function editPassword(id, name) {
  const newPass = prompt(`New password for "${name}":`);
  if (!newPass) return;
  await apiCall('PUT', `/api/users/${id}`, { password: newPass });
  alert(`Password updated for "${name}"`);
}

async function deleteUser(id, name) {
  if (!confirm(`Delete user "${name}"?`)) return;
  await apiCall('DELETE', `/api/users/${id}`);
  loadUsers();
}

async function resetServer() {
  if (!confirm('Reset server? This will disconnect all streams and viewers.')) return;
  const res = await apiCall('POST', '/api/reset');
  if (res.ok) {
    alert('Server reset OK');
    disconnectStream();
  } else {
    alert('Reset failed');
  }
}

// ── Server-side program audio mix (ambiente + PGM, see
// backend/src/services/program-audio-mixer.js) ── ephemeral per-stream
// toggle, same "survives reconnect but not a backend restart" model as the
// HLS checkbox (see setHlsEnabled). Works for a camera stream (publisher
// manages its own) or an SRT-origin one (admin/superadmin only, since those
// have no owning publisher connection) -- gated identically server-side via
// canManageStream.
async function toggleProgramAudioMix(streamId, enabled) {
  try {
    await request('setProgramAudioMix', { streamId, enabled });
  } catch (e) {
    alert(`No se pudo ${enabled ? 'activar' : 'desactivar'} la mezcla de audio de programa: ${e.message}`);
  }
}

// ── SRT contribution inputs (admin/superadmin only, see
// backend/src/services/srt-ingest-manager.js) ──
// null while creating a NEW input; set to that row's id while editing an
// EXISTING one (see editSrtInput/saveSrtInput) -- the single add/edit form
// is reused for both, same pattern as this file's other admin CRUD panels.
let editingSrtInputId = null;
// Populated by loadSrtInputs() on every refresh so editSrtInput(id) can look
// up that row's current values without a second round-trip.
let lastSrtInputs = [];

function showAddSrtInput() {
  editingSrtInputId = null;
  document.getElementById('srt-form-title').textContent = 'Nueva entrada SRT';
  document.getElementById('srt-form-submit-btn').textContent = 'Crear';
  document.getElementById('add-srt-input-form').style.display = 'block';
  document.getElementById('srt-stream-name').value = '';
  document.getElementById('srt-stream-id').value = '';
  document.getElementById('srt-stream-id').disabled = false;
  document.getElementById('srt-stream-id').placeholder = 'ID personalizado (opcional, ej. cancha-1)';
  document.getElementById('srt-mode').value = 'listener';
  document.getElementById('srt-listen-port').value = '';
  document.getElementById('srt-remote-host').value = '';
  document.getElementById('srt-remote-port').value = '';
  document.getElementById('srt-video-codec').value = 'h264';
  document.getElementById('srt-latency-ms').value = '200';
  document.getElementById('srt-passphrase').value = '';
  document.getElementById('srt-passphrase').placeholder = 'Passphrase AES (opcional, 10-79 caracteres)';
  document.getElementById('srt-pbkeylen').value = '16';
  document.getElementById('srt-streamid').value = '';
  document.getElementById('srt-streamid').placeholder = 'Stream ID (opcional, ej. #!::m=publish,r=SX02,u=Publish02,s=pass02)';
  document.getElementById('srt-enabled').checked = true;
  document.getElementById('srt-enabled').closest('label').style.display = 'inline-flex';
  updateSrtModeFields();
}

// Pre-fills the SAME form (see showAddSrtInput) with an existing row's
// values and switches it into "edit" mode (see saveSrtInput). streamId is
// shown but DISABLED -- changing it after creation would orphan any guest/
// HLS links or mediasoup state already keyed on the old one, so it's only
// ever settable at creation time, same immutability as a camera stream's
// own streamId.
function editSrtInput(id) {
  const row = lastSrtInputs.find((i) => i.id === id);
  if (!row) return;
  editingSrtInputId = id;
  document.getElementById('srt-form-title').textContent = `Editar: ${row.stream_name}`;
  document.getElementById('srt-form-submit-btn').textContent = 'Guardar cambios';
  document.getElementById('add-srt-input-form').style.display = 'block';
  document.getElementById('srt-stream-name').value = row.stream_name;
  document.getElementById('srt-stream-id').value = row.stream_id;
  document.getElementById('srt-stream-id').disabled = true;
  document.getElementById('srt-mode').value = row.mode;
  document.getElementById('srt-listen-port').value = row.listen_port || '';
  document.getElementById('srt-remote-host').value = row.remote_host || '';
  document.getElementById('srt-remote-port').value = row.remote_port || '';
  document.getElementById('srt-video-codec').value = row.video_codec;
  document.getElementById('srt-latency-ms').value = row.latency_ms;
  // The real passphrase is never sent to the browser (see index.js's
  // withSrtStatus) -- leave the field blank with a placeholder reflecting
  // whether one is currently set; typing a new value replaces it, leaving
  // it blank keeps whatever's already there (see saveSrtInput).
  document.getElementById('srt-passphrase').value = '';
  document.getElementById('srt-passphrase').placeholder = row.hasPassphrase
    ? 'Cifrado activo \u2014 dejar vac\u00edo para no cambiarlo'
    : 'Passphrase AES (opcional, 10-79 caracteres)';
  document.getElementById('srt-pbkeylen').value = String(row.pbkeylen || 16);
  // Same "never pre-filled, blank = no change" contract as passphrase above
  // (see index.js's withSrtStatus masking / database.js's updateSrtInput).
  document.getElementById('srt-streamid').value = '';
  document.getElementById('srt-streamid').placeholder = row.hasSrtStreamId
    ? 'Stream ID configurado \u2014 dejar vac\u00edo para no cambiarlo'
    : 'Stream ID (opcional, ej. #!::m=publish,r=SX02,u=Publish02,s=pass02)';
  // enabled/disabled is controlled by the dedicated Iniciar/Detener button
  // in the list below, not by this form (the PUT route doesn't accept it).
  document.getElementById('srt-enabled').closest('label').style.display = 'none';
  updateSrtModeFields();
}

function hideSrtInputForm() {
  document.getElementById('add-srt-input-form').style.display = 'none';
  editingSrtInputId = null;
}

// Shows the listen-port field for 'listener' mode, or the remote host/port
// fields for 'caller' mode -- never both, matching the mutually-exclusive
// DB columns (see database.js's srt_inputs schema).
function updateSrtModeFields() {
  const mode = document.getElementById('srt-mode').value;
  document.getElementById('srt-listen-port').style.display = mode === 'listener' ? 'block' : 'none';
  document.getElementById('srt-remote-host').style.display = mode === 'caller' ? 'block' : 'none';
  document.getElementById('srt-remote-port').style.display = mode === 'caller' ? 'block' : 'none';
}

async function saveSrtInput() {
  const streamName = document.getElementById('srt-stream-name').value.trim();
  const streamId = document.getElementById('srt-stream-id').value.trim();
  const mode = document.getElementById('srt-mode').value;
  const listenPort = parseInt(document.getElementById('srt-listen-port').value, 10);
  const remoteHost = document.getElementById('srt-remote-host').value.trim();
  const remotePort = parseInt(document.getElementById('srt-remote-port').value, 10);
  const videoCodec = document.getElementById('srt-video-codec').value;
  const latencyMs = parseInt(document.getElementById('srt-latency-ms').value, 10) || 200;
  const passphrase = document.getElementById('srt-passphrase').value; // '' = "no change" when editing
  const pbkeylen = parseInt(document.getElementById('srt-pbkeylen').value, 10);
  const srtStreamId = document.getElementById('srt-streamid').value.trim(); // '' = "no change" when editing
  const enabled = document.getElementById('srt-enabled').checked;
  if (!streamName) { alert('El nombre es obligatorio'); return; }
  const body = { streamName, mode, videoCodec, latencyMs };
  if (mode === 'listener') body.listenPort = listenPort;
  else { body.remoteHost = remoteHost; body.remotePort = remotePort; }
  if (passphrase) { body.passphrase = passphrase; body.pbkeylen = pbkeylen; }
  if (srtStreamId) body.srtStreamId = srtStreamId;

  let res;
  if (editingSrtInputId) {
    res = await apiCall('PUT', `/api/srt-inputs/${editingSrtInputId}`, body);
  } else {
    if (streamId) body.streamId = streamId;
    body.enabled = enabled;
    res = await apiCall('POST', '/api/srt-inputs', body);
  }
  if (res.ok) {
    hideSrtInputForm();
    loadSrtInputs();
  } else {
    const err = await res.json().catch(() => ({}));
    alert(err.error || 'Error al guardar la entrada SRT');
  }
}

async function loadSrtInputs() {
  const res = await apiCall('GET', '/api/srt-inputs');
  if (!res.ok) return;
  lastSrtInputs = await res.json();
  renderSrtInputs(lastSrtInputs);
}

function renderSrtInputs(inputs) {
  const list = document.getElementById('srt-inputs-list');
  if (!list) return;
  if (!inputs.length) {
    list.innerHTML = '<div style="color:var(--color-text-muted); font-size:var(--text-base); padding:var(--space-xs) 0;">No hay entradas SRT configuradas</div>';
    return;
  }
  list.innerHTML = inputs.map((i) => {
    const connected = i.status?.connected;
    const running = i.status?.running;
    const statusLabel = !i.enabled ? 'Detenido' : (connected ? 'Conectado' : (running ? 'Esperando conexi\u00f3n...' : 'Iniciando...'));
    const statusColor = !i.enabled ? 'var(--color-text-muted)' : (connected ? 'var(--color-success)' : 'var(--color-warning)');
    const target = i.mode === 'listener' ? (i.srtUrl || `puerto ${i.listen_port}`) : `${i.remote_host}:${i.remote_port}`;
    const lockIcon = i.hasPassphrase ? ' \ud83d\udd12' : '';
    const streamIdIcon = i.hasSrtStreamId ? ' \ud83c\udd94' : '';
    return `
    <div style="padding:var(--space-sm); border-bottom:1px solid var(--color-border); display:flex; align-items:center; gap:var(--space-md); flex-wrap:wrap;">
      <span style="flex:1; font-weight:var(--font-weight-bold); min-width:140px; overflow-wrap:anywhere;" title="ID: ${i.stream_id}${i.hasSrtStreamId ? ' \u00b7 Stream ID configurado' : ''}">${i.stream_name}${lockIcon}${streamIdIcon}</span>
      <span style="font-size:var(--text-sm); color:${statusColor}; white-space:nowrap;">\u25cf ${statusLabel}</span>
      <span style="font-size:var(--text-sm); color:var(--color-text-muted); overflow-wrap:anywhere;">${i.mode === 'listener' ? '\ud83d\udce5' : '\ud83d\udce4'} ${target} \u00b7 ${i.video_codec.toUpperCase()}</span>
      <button type="button" class="btn-srt-mix ${i.program_audio_mix_enabled ? 'active' : ''}" onclick="toggleSrtInputMix(${i.id}, ${!i.program_audio_mix_enabled})"
        style="font-size:var(--text-sm); padding:var(--space-xs) var(--space-md);"
        title="Mezclar el PGM de los comentaristas con el audio ambiente de esta entrada">${i.program_audio_mix_enabled ? '\ud83c\udf9a Mezclando PGM' : '\ud83c\udf9a Mezclar PGM'}</button>
      <button type="button" onclick="toggleSrtInputEnabled(${i.id}, ${!i.enabled})"
        style="font-size:var(--text-sm); padding:var(--space-xs) var(--space-md);">${i.enabled ? '\u25a0 Detener' : '\u25b6 Iniciar'}</button>
      <button type="button" onclick="editSrtInput(${i.id})"
        style="font-size:var(--text-sm); padding:var(--space-xs) var(--space-md); background:var(--color-surface-raised); color:var(--color-text);">Editar</button>
      ${i.mode === 'listener' ? `
      <button type="button" onclick="copySrtInputUrl('${i.srtUrl || ''}', this)"
        style="font-size:var(--text-sm); padding:var(--space-xs) var(--space-md); background:var(--color-surface-raised); color:var(--color-info);"
        title="Copiar la URL SRT para pas\u00e1rsela al encoder remoto">Copiar URL</button>` : ''}
      <button type="button" onclick="deleteSrtInput(${i.id}, '${i.stream_name.replace(/'/g, "\\'")}')"
        style="font-size:var(--text-sm); padding:var(--space-xs) var(--space-md); background:var(--color-danger-subtle); color:var(--color-danger-hover);">Eliminar</button>
    </div>`;
  }).join('');
}

async function toggleSrtInputEnabled(id, enabled) {
  const res = await apiCall('POST', `/api/srt-inputs/${id}/${enabled ? 'start' : 'stop'}`);
  if (!res.ok) {
    const err = await res.json().catch(() => ({}));
    alert(err.error || 'No se pudo cambiar el estado de la entrada SRT');
  }
  loadSrtInputs();
}

async function toggleSrtInputMix(id, enabled) {
  const res = await apiCall('POST', `/api/srt-inputs/${id}/program-audio-mix`, { enabled });
  if (!res.ok) {
    const err = await res.json().catch(() => ({}));
    alert(err.error || 'No se pudo cambiar la mezcla de audio de programa');
  }
  loadSrtInputs();
}

async function copySrtInputUrl(url, btn) {
  if (!url) return;
  await navigator.clipboard.writeText(url);
  const original = btn.textContent;
  btn.textContent = '\u2713 Copiado';
  setTimeout(() => { btn.textContent = original; }, 2000);
}

async function deleteSrtInput(id, name) {
  if (!confirm(`\u00bfEliminar la entrada SRT "${name}"? Esto detiene el stream si est\u00e1 activo.`)) return;
  await apiCall('DELETE', `/api/srt-inputs/${id}`);
  loadSrtInputs();
}

// ── SRT program EGRESS outputs (admin/superadmin only, see
// backend/src/services/srt-output-manager.js) -- same "single form reused
// for add/edit" pattern as SRT inputs above, except the source is an
// EXISTING stream (a <select>, see populateSrtOutputSourceSelect) instead of
// a free-typed/auto-generated streamId, and there's no video-codec picker
// (the real codec is detected from the source stream's video Producer when
// the output actually starts, see srt-output-manager.js). ──
let editingSrtOutputId = null;
let lastSrtOutputs = [];

// Populates the "Stream origen" <select> from whatever streams are
// currently live (lastStreams, kept fresh by renderStreamList/handleMessage)
// -- an output's source must reference a stream that actually exists right
// now (see validSourceStreamId in index.js), so there's nothing to type
// here, unlike srt-inputs' optional custom streamId field.
function populateSrtOutputSourceSelect(selectedStreamId) {
  const sel = document.getElementById('srt-output-source-stream');
  if (!sel) return;
  const options = lastStreams.map((s) =>
    `<option value="${s.streamId}">${s.streamName || s.streamId}</option>`);
  sel.innerHTML = options.length
    ? options.join('')
    : '<option value="">No hay streams activos</option>';
  if (selectedStreamId) sel.value = selectedStreamId;
}

function showAddSrtOutput() {
  editingSrtOutputId = null;
  document.getElementById('srt-output-form-title').textContent = 'Nueva salida SRT';
  document.getElementById('srt-output-form-submit-btn').textContent = 'Crear';
  document.getElementById('add-srt-output-form').style.display = 'block';
  document.getElementById('srt-output-name').value = '';
  populateSrtOutputSourceSelect();
  document.getElementById('srt-output-mode').value = 'listener';
  document.getElementById('srt-output-listen-port').value = '';
  document.getElementById('srt-output-remote-host').value = '';
  document.getElementById('srt-output-remote-port').value = '';
  document.getElementById('srt-output-latency-ms').value = '200';
  document.getElementById('srt-output-passphrase').value = '';
  document.getElementById('srt-output-passphrase').placeholder = 'Passphrase AES (opcional, 10-79 caracteres)';
  document.getElementById('srt-output-pbkeylen').value = '16';
  document.getElementById('srt-output-streamid').value = '';
  document.getElementById('srt-output-streamid').placeholder = 'Stream ID (opcional, ej. #!::m=publish,r=SX02,u=Publish02,s=pass02)';
  document.getElementById('srt-output-enabled').checked = true;
  document.getElementById('srt-output-enabled').closest('label').style.display = 'inline-flex';
  updateSrtOutputModeFields();
}

// Pre-fills the SAME form (see showAddSrtOutput) with an existing row's
// values and switches it into "edit" mode (see saveSrtOutput).
function editSrtOutput(id) {
  const row = lastSrtOutputs.find((o) => o.id === id);
  if (!row) return;
  editingSrtOutputId = id;
  document.getElementById('srt-output-form-title').textContent = `Editar: ${row.output_name}`;
  document.getElementById('srt-output-form-submit-btn').textContent = 'Guardar cambios';
  document.getElementById('add-srt-output-form').style.display = 'block';
  document.getElementById('srt-output-name').value = row.output_name;
  populateSrtOutputSourceSelect(row.source_stream_id);
  document.getElementById('srt-output-mode').value = row.mode;
  document.getElementById('srt-output-listen-port').value = row.listen_port || '';
  document.getElementById('srt-output-remote-host').value = row.remote_host || '';
  document.getElementById('srt-output-remote-port').value = row.remote_port || '';
  document.getElementById('srt-output-latency-ms').value = row.latency_ms;
  // Same "never send the real passphrase to the browser" principle as
  // editSrtInput -- see index.js's withSrtOutputStatus.
  document.getElementById('srt-output-passphrase').value = '';
  document.getElementById('srt-output-passphrase').placeholder = row.hasPassphrase
    ? 'Cifrado activo \u2014 dejar vac\u00edo para no cambiarlo'
    : 'Passphrase AES (opcional, 10-79 caracteres)';
  document.getElementById('srt-output-pbkeylen').value = String(row.pbkeylen || 16);
  // Same "never pre-filled, blank = no change" contract as passphrase above.
  document.getElementById('srt-output-streamid').value = '';
  document.getElementById('srt-output-streamid').placeholder = row.hasSrtStreamId
    ? 'Stream ID configurado \u2014 dejar vac\u00edo para no cambiarlo'
    : 'Stream ID (opcional, ej. #!::m=publish,r=SX02,u=Publish02,s=pass02)';
  // enabled/disabled is controlled by the dedicated Iniciar/Detener button
  // in the list below, not by this form (the PUT route doesn't accept it).
  document.getElementById('srt-output-enabled').closest('label').style.display = 'none';
  updateSrtOutputModeFields();
}

function hideSrtOutputForm() {
  document.getElementById('add-srt-output-form').style.display = 'none';
  editingSrtOutputId = null;
}

// Shows the listen-port field for 'listener' mode, or the remote host/port
// fields for 'caller' mode -- mirror of updateSrtModeFields above.
function updateSrtOutputModeFields() {
  const mode = document.getElementById('srt-output-mode').value;
  document.getElementById('srt-output-listen-port').style.display = mode === 'listener' ? 'block' : 'none';
  document.getElementById('srt-output-remote-host').style.display = mode === 'caller' ? 'block' : 'none';
  document.getElementById('srt-output-remote-port').style.display = mode === 'caller' ? 'block' : 'none';
}

async function saveSrtOutput() {
  const outputName = document.getElementById('srt-output-name').value.trim();
  const sourceStreamId = document.getElementById('srt-output-source-stream').value;
  const mode = document.getElementById('srt-output-mode').value;
  const listenPort = parseInt(document.getElementById('srt-output-listen-port').value, 10);
  const remoteHost = document.getElementById('srt-output-remote-host').value.trim();
  const remotePort = parseInt(document.getElementById('srt-output-remote-port').value, 10);
  const latencyMs = parseInt(document.getElementById('srt-output-latency-ms').value, 10) || 200;
  const passphrase = document.getElementById('srt-output-passphrase').value; // '' = "no change" when editing
  const pbkeylen = parseInt(document.getElementById('srt-output-pbkeylen').value, 10);
  const srtStreamId = document.getElementById('srt-output-streamid').value.trim(); // '' = "no change" when editing
  const enabled = document.getElementById('srt-output-enabled').checked;
  if (!outputName) { alert('El nombre es obligatorio'); return; }
  if (!sourceStreamId) { alert('Eleg\u00ed un stream origen'); return; }
  const body = { outputName, sourceStreamId, mode, latencyMs };
  if (mode === 'listener') body.listenPort = listenPort;
  else { body.remoteHost = remoteHost; body.remotePort = remotePort; }
  if (passphrase) { body.passphrase = passphrase; body.pbkeylen = pbkeylen; }
  if (srtStreamId) body.srtStreamId = srtStreamId;

  let res;
  if (editingSrtOutputId) {
    res = await apiCall('PUT', `/api/srt-outputs/${editingSrtOutputId}`, body);
  } else {
    body.enabled = enabled;
    res = await apiCall('POST', '/api/srt-outputs', body);
  }
  if (res.ok) {
    hideSrtOutputForm();
    loadSrtOutputs();
  } else {
    const err = await res.json().catch(() => ({}));
    alert(err.error || 'Error al guardar la salida SRT');
  }
}

async function loadSrtOutputs() {
  const res = await apiCall('GET', '/api/srt-outputs');
  if (!res.ok) return;
  lastSrtOutputs = await res.json();
  renderSrtOutputs(lastSrtOutputs);
}

function renderSrtOutputs(outputs) {
  const list = document.getElementById('srt-outputs-list');
  if (!list) return;
  if (!outputs.length) {
    list.innerHTML = '<div style="color:var(--color-text-muted); font-size:var(--text-base); padding:var(--space-xs) 0;">No hay salidas SRT configuradas</div>';
    return;
  }
  list.innerHTML = outputs.map((o) => {
    const running = o.status?.running;
    const statusLabel = !o.enabled ? 'Detenido' : (running ? 'Enviando' : 'Iniciando...');
    const statusColor = !o.enabled ? 'var(--color-text-muted)' : (running ? 'var(--color-success)' : 'var(--color-warning)');
    const target = o.mode === 'listener' ? (o.srtUrl || `puerto ${o.listen_port}`) : `${o.remote_host}:${o.remote_port}`;
    const lockIcon = o.hasPassphrase ? ' \ud83d\udd12' : '';
    const streamIdIcon = o.hasSrtStreamId ? ' \ud83c\udd94' : '';
    // Looked up from the live streams list (not stored on the row itself) so
    // the label always reflects the source's CURRENT display name.
    const sourceLabel = lastStreams.find((s) => s.streamId === o.source_stream_id)?.streamName || o.source_stream_id;
    return `
    <div style="padding:var(--space-sm); border-bottom:1px solid var(--color-border); display:flex; align-items:center; gap:var(--space-md); flex-wrap:wrap;">
      <span style="flex:1; font-weight:var(--font-weight-bold); min-width:140px; overflow-wrap:anywhere;" title="Origen: ${o.source_stream_id}${o.hasSrtStreamId ? ' \u00b7 Stream ID configurado' : ''}">${o.output_name}${lockIcon}${streamIdIcon}</span>
      <span style="font-size:var(--text-sm); color:var(--color-text-muted); overflow-wrap:anywhere;">\u2190 ${sourceLabel}</span>
      <span style="font-size:var(--text-sm); color:${statusColor}; white-space:nowrap;">\u25cf ${statusLabel}</span>
      <span style="font-size:var(--text-sm); color:var(--color-text-muted); overflow-wrap:anywhere;">${o.mode === 'listener' ? '\ud83d\udce5' : '\ud83d\udce4'} ${target}</span>
      <button type="button" onclick="toggleSrtOutputEnabled(${o.id}, ${!o.enabled})"
        style="font-size:var(--text-sm); padding:var(--space-xs) var(--space-md);">${o.enabled ? '\u25a0 Detener' : '\u25b6 Iniciar'}</button>
      <button type="button" onclick="editSrtOutput(${o.id})"
        style="font-size:var(--text-sm); padding:var(--space-xs) var(--space-md); background:var(--color-surface-raised); color:var(--color-text);">Editar</button>
      ${o.mode === 'listener' ? `
      <button type="button" onclick="copySrtOutputUrl('${o.srtUrl || ''}', this)"
        style="font-size:var(--text-sm); padding:var(--space-xs) var(--space-md); background:var(--color-surface-raised); color:var(--color-info);"
        title="Copiar la URL SRT para pas\u00e1rsela al decoder remoto">Copiar URL</button>` : ''}
      <button type="button" onclick="deleteSrtOutput(${o.id}, '${o.output_name.replace(/'/g, "\\'")}')"
        style="font-size:var(--text-sm); padding:var(--space-xs) var(--space-md); background:var(--color-danger-subtle); color:var(--color-danger-hover);">Eliminar</button>
    </div>`;
  }).join('');
}

async function toggleSrtOutputEnabled(id, enabled) {
  const res = await apiCall('POST', `/api/srt-outputs/${id}/${enabled ? 'start' : 'stop'}`);
  if (!res.ok) {
    const err = await res.json().catch(() => ({}));
    alert(err.error || 'No se pudo cambiar el estado de la salida SRT');
  }
  loadSrtOutputs();
}

async function copySrtOutputUrl(url, btn) {
  if (!url) return;
  await navigator.clipboard.writeText(url);
  const original = btn.textContent;
  btn.textContent = '\u2713 Copiado';
  setTimeout(() => { btn.textContent = original; }, 2000);
}

async function deleteSrtOutput(id, name) {
  if (!confirm(`\u00bfEliminar la salida SRT "${name}"? Esto detiene el env\u00edo si est\u00e1 activo.`)) return;
  await apiCall('DELETE', `/api/srt-outputs/${id}`);
  loadSrtOutputs();
}

// ── Latency measurement: glass-to-glass estimation ──
let latencyTimer = null;
let lastRtt = 0;
function startLatencyMonitor() {
  if (latencyTimer) return;
  // Measure RTT + WebRTC stats every 3 seconds
  latencyTimer = setInterval(async () => {
    if (!activeStreamId) return;
    // HTTP RTT
    try {
      const t0 = performance.now();
      const res = await fetch(`${baseUrl}/health`, { cache: 'no-store' });
      if (res.ok) lastRtt = Math.round(performance.now() - t0);
    } catch {}
    // WebRTC consumer stats for glass-to-glass
    if (activeConsumer) {
      try {
        const stats = await activeConsumer.getStats();
        let g2gReal = null, jbMs = 0, decMs = 0;
        for (const r of stats.values()) {
          if (r.type === 'inbound-rtp' && r.kind === 'video') {
            // estimatedPlayoutTimestamp = NTP capture time of current frame
            if (r.estimatedPlayoutTimestamp) {
              g2gReal = Math.round(Date.now() - r.estimatedPlayoutTimestamp);
            }
            if (r.jitterBufferDelay && r.jitterBufferEmittedCount > 0)
              jbMs = (r.jitterBufferDelay / r.jitterBufferEmittedCount) * 1000;
            if (r.totalDecodeTime && r.framesDecoded > 0)
              decMs = (r.totalDecodeTime / r.framesDecoded) * 1000;
          }
        }
        if (g2gReal !== null && g2gReal > 0 && g2gReal < 30000) {
          // Real glass-to-glass via NTP timestamps
          document.getElementById('latency').textContent = `⏱ g2g: ${g2gReal}ms`;
        } else {
          // Fallback: estimate
          const net = Math.round(lastRtt / 2);
          const g2g = Math.round(33 + net + jbMs + decMs + 16);
          document.getElementById('latency').textContent = `⏱ g2g≈${g2g}ms`;
        }
      } catch {}
    }
  }, 3000);
}
function stopLatencyMonitor() {
  if (latencyTimer) { clearInterval(latencyTimer); latencyTimer = null; }
  document.getElementById('latency').textContent = '';
}

// Start
// A "?s=<streamId>&k=<key>" guest link skips login entirely and locks the
// viewer to that one stream (see startGuestViewer()); anything else falls
// back to the normal username/password flow.
(function start() {
  startVuMeterLoop();
  const nameInput = document.getElementById('display-name-input');
  if (nameInput) nameInput.value = displayName;
  const params = new URLSearchParams(location.search);
  const guestStreamId = params.get('s');
  const guestKey = params.get('k');
  if (guestStreamId && guestKey) {
    startGuestViewer(guestStreamId, guestKey);
  } else {
    showLogin();
  }
})();
