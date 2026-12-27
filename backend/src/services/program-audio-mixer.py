#!/usr/bin/env python3
"""Program Audio Mixer -- server-side worker (one process per stream).

Mixes a stream's "ambient" audio (the stream's normal audio Producer -- a
camera's mic, or the ambient track decoded from an SRT contribution feed,
see srt-ingest-manager.js) with 0..PGM_MAX_SLOTS live commentator (PGM)
audio producers into a single Opus RTP output, which program-audio-mixer.js
re-publishes into mediasoup as the stream's new public audioProducer.

This deliberately reuses the EXACT same technique already proven client-side
in tools/return-audio-receiver.py (a persistent `audiomixer` element, with
each PGM speaker's branch dynamically attached/detached via
request_pad_simple("sink_%u")/release_request_pad() as speakers join/leave)
-- a static `gst-launch-1.0` CLI pipeline cannot add/remove branches from an
already-running pipeline, so this needs the same GObject-level API access.

All inputs/outputs are plain RTP over local UDP (127.0.0.1) -- there is no
WebRTC/ICE/DTLS here at all (unlike return-audio-receiver.py): every port on
both sides is either a mediasoup PlainTransport (owned by
program-audio-mixer.js) or this process's own udpsrc/udpsink, so everything
stays on loopback.

IPC protocol (one JSON object per line)
----------------------------------------
stdin (from program-audio-mixer.js):
  {"cmd": "configure", "ambientPort": N, "ambientCaps": "application/x-rtp,...",
   "outputPort": N, "outputHost": "127.0.0.1", "outputSsrc": N}
  {"cmd": "add-slot", "slot": N, "port": N, "caps": "application/x-rtp,..."}
  {"cmd": "remove-slot", "slot": N}
  {"cmd": "stop"}

stdout (to program-audio-mixer.js):
  {"event": "ready"}
  {"event": "slot-added", "slot": N}
  {"event": "slot-removed", "slot": N}
  {"event": "error", "message": "..."}
"""
from __future__ import annotations

import json
import sys

import gi

gi.require_version("Gst", "1.0")
from gi.repository import Gst, GLib  # noqa: E402

Gst.init(None)


def log(message: str) -> None:
    print(f"[program-audio-mixer] {message}", file=sys.stderr, flush=True)


def emit(event: dict) -> None:
    sys.stdout.write(json.dumps(event) + "\n")
    sys.stdout.flush()


class ProgramAudioMixer:
    def __init__(self) -> None:
        self.pipe = Gst.Pipeline.new("program-audio-mixer")
        self.mixer = Gst.ElementFactory.make("audiomixer", "mixer")
        if not self.mixer:
            raise RuntimeError("audiomixer element not available (gstreamer1.0-plugins-base)")
        # Same rationale as return-audio-receiver.py's PGM mixer: every input
        # here already arrives pre-jitter-buffered (ambient via its own
        # rtpjitterbuffer, each PGM slot likewise) from the SAME host
        # (loopback), so there's no meaningfully different per-branch arrival
        # lag left for GstAggregator's own extra buffering to compensate for.
        self.mixer.set_property("latency", 0)
        self.pipe.add(self.mixer)
        self._slots: dict[int, dict] = {}  # slot -> {"bin":, "mixer_pad":}
        self._ambient_bin = None
        self._ambient_volume = None  # the "volume" element inside _ambient_bin, see configure()
        self._output_bin = None

        bus = self.pipe.get_bus()
        bus.add_signal_watch()
        bus.connect("message", self._on_bus_message)

    def _on_bus_message(self, _bus, message) -> None:
        if message.type == Gst.MessageType.ERROR:
            err, debug = message.parse_error()
            log(f"GStreamer error: {err} ({debug})")
            emit({"event": "error", "message": str(err)})
        elif message.type == Gst.MessageType.EOS:
            log("EOS received")

    def configure(self, ambient_port: int, ambient_caps: str,
                  output_port: int, output_host: str, output_ssrc: int) -> None:
        # Ambient branch: always-present input (mixer.sink_0), built once --
        # unlike PGM slots, the ambient source never comes and goes while
        # this process is alive (program-audio-mixer.js restarts the whole
        # process if the ambient Producer itself is replaced, see its
        # restart-on-republish logic).
        # NOTE: gst-launch-1.0's bare "mime/type,field=value" shorthand (which
        # auto-inserts a capsfilter) is a convenience of the gst-launch CLI
        # tool's OWN pre-processing -- Gst.parse_bin_from_description() (the
        # library function used here) does NOT support it and fails with
        # "no element \"audio\"" (it tries to look up an element literally
        # named "audio"). An explicit `capsfilter caps=...` must be used
        # instead whenever this runs through the library parser.
        # "volume name=ambient_volume": lets set_ambient_volume() (below, see
        # its own docs) adjust the ambient-vs-PGM balance in the final mix
        # live, without tearing down/rebuilding anything -- a GstElement
        # property change takes effect immediately, mid-stream.
        # `rtpjitterbuffer latency=20` (GStreamer's default is 200ms): this
        # udpsrc is fed ONLY by a mediasoup PlainTransport on the SAME host
        # (127.0.0.1, see program-audio-mixer.js's ambientTransport) -- real
        # network jitter simply doesn't exist on that hop, so the 200ms
        # default is pure, wasted latency sitting on top of the ambient
        # audio, stacked with every OTHER rtpjitterbuffer this same voice
        # signal passes through end-to-end (a PGM speaker's own slot branch
        # below, PLUS another one in srt-output-manager.js/hls-manager.js
        # once this mix becomes the stream's public audioProducer) -- this
        # is the main source of the reported "audio arrives noticeably
        # delayed vs video" symptom. 20ms leaves comfortable margin for
        # local thread-scheduling jitter (there is no real packet loss/
        # reordering to recover from on loopback) while cutting ~180ms off
        # this one hop.
        ambient_desc = (
            f"udpsrc port={ambient_port} caps=\"{ambient_caps}\" "
            "! rtpjitterbuffer latency=20 ! rtpopusdepay ! opusdec ! audioconvert ! audioresample "
            "! volume name=ambient_volume "
            "! capsfilter caps=audio/x-raw,format=F32LE,rate=48000,channels=2"
        )
        self._ambient_bin = Gst.parse_bin_from_description(ambient_desc, True)
        self._ambient_volume = self._ambient_bin.get_by_name("ambient_volume")
        self.pipe.add(self._ambient_bin)
        mixer_pad = self.mixer.request_pad_simple("sink_%u")
        self._ambient_bin.sync_state_with_parent()
        link = self._ambient_bin.get_static_pad("src").link(mixer_pad)
        if link != Gst.PadLinkReturn.OK:
            raise RuntimeError(f"Failed to link ambient branch to mixer: {link}")

        # Fixed output branch: re-encode the mixed PCM to Opus and send it as
        # plain RTP to the mediasoup PlainTransport program-audio-mixer.js
        # already created (comedia:true -- it auto-detects us as the sender
        # from the first packet, same convention as every other RTP source
        # in this system, see tools/publish.js).
        output_desc = (
            "audioconvert ! audioresample ! capsfilter caps=audio/x-raw,rate=48000,channels=2 "
            "! opusenc bitrate=128000 "
            f"! rtpopuspay pt=100 ssrc={output_ssrc} "
            f"! udpsink host={output_host} port={output_port} sync=false async=false"
        )
        self._output_bin = Gst.parse_bin_from_description(output_desc, True)
        self.pipe.add(self._output_bin)
        self._output_bin.sync_state_with_parent()
        link2 = self.mixer.get_static_pad("src").link(self._output_bin.get_static_pad("sink"))
        if link2 != Gst.PadLinkReturn.OK:
            raise RuntimeError(f"Failed to link mixer to output branch: {link2}")

        self.pipe.set_state(Gst.State.PLAYING)
        emit({"event": "ready"})

    def add_slot(self, slot: int, port: int, caps: str) -> None:
        self.remove_slot(slot, _silent=True)  # replace any stale branch for this slot first
        # Same `latency=20` loopback-only rationale as the ambient branch
        # above -- this is the hop that matters most for a commentator's own
        # voice (PGM), since it's the FIRST of (at least) two rtpjitterbuffer
        # stages their audio passes through before reaching any output.
        bin_desc = (
            f"udpsrc port={port} caps=\"{caps}\" "
            "! rtpjitterbuffer latency=20 ! rtpopusdepay ! opusdec ! audioconvert ! audioresample "
            "! capsfilter caps=audio/x-raw,format=F32LE,rate=48000,channels=2"
        )
        try:
            audio_bin = Gst.parse_bin_from_description(bin_desc, True)
        except GLib.Error as e:
            log(f"slot {slot}: failed to build input chain: {e}")
            emit({"event": "error", "message": f"slot {slot} build error: {e}"})
            return
        self.pipe.add(audio_bin)
        mixer_pad = self.mixer.request_pad_simple("sink_%u")
        if mixer_pad is None:
            log(f"slot {slot}: failed to get a mixer request pad")
            emit({"event": "error", "message": f"slot {slot}: no mixer pad available"})
            try:
                self.pipe.remove(audio_bin)
            except Exception:  # noqa: BLE001
                pass
            return
        self._slots[slot] = {"bin": audio_bin, "mixer_pad": mixer_pad}
        audio_bin.sync_state_with_parent()
        link = audio_bin.get_static_pad("src").link(mixer_pad)
        if link != Gst.PadLinkReturn.OK:
            log(f"slot {slot}: failed to link input chain to mixer: {link}")
            emit({"event": "error", "message": f"slot {slot}: mixer link failed: {link}"})
            self.remove_slot(slot, _silent=True)
            return
        log(f"slot {slot}: active (port={port})")
        emit({"event": "slot-added", "slot": slot})

    def remove_slot(self, slot: int, _silent: bool = False) -> None:
        entry = self._slots.pop(slot, None)
        if not entry:
            return
        try:
            entry["bin"].set_state(Gst.State.NULL)
            self.pipe.remove(entry["bin"])
        except Exception:  # noqa: BLE001
            pass
        try:
            self.mixer.release_request_pad(entry["mixer_pad"])
        except Exception:  # noqa: BLE001
            pass
        log(f"slot {slot}: torn down")
        if not _silent:
            emit({"event": "slot-removed", "slot": slot})

    def set_ambient_volume(self, volume: float) -> None:
        """Admin-only ambient-vs-PGM balance control (see web/viewer.js's
        ambient fader / mediasoup-manager.js's setAmbientVolume) -- 1.0 is
        unity gain (GStreamer's `volume` element default), same 0..2 range
        as a PGM slot's own per-speaker volume (setPgmSlotVolume). No-op
        (silently ignored) if called before configure() has built the
        ambient branch -- program-audio-mixer.js only ever sends this after
        'configure', but a stray/racing command should never crash the
        whole worker over something this inconsequential."""
        if self._ambient_volume is not None:
            self._ambient_volume.set_property("volume", volume)

    def stop(self) -> None:
        self.pipe.set_state(Gst.State.NULL)


def main() -> None:
    mixer = ProgramAudioMixer()
    loop = GLib.MainLoop()

    def handle_line(line: str) -> None:
        line = line.strip()
        if not line:
            return
        try:
            cmd = json.loads(line)
        except Exception:  # noqa: BLE001
            return
        try:
            if cmd["cmd"] == "configure":
                mixer.configure(
                    cmd["ambientPort"], cmd["ambientCaps"],
                    cmd["outputPort"], cmd.get("outputHost", "127.0.0.1"), cmd["outputSsrc"],
                )
            elif cmd["cmd"] == "add-slot":
                mixer.add_slot(cmd["slot"], cmd["port"], cmd["caps"])
            elif cmd["cmd"] == "remove-slot":
                mixer.remove_slot(cmd["slot"])
            elif cmd["cmd"] == "set-ambient-volume":
                mixer.set_ambient_volume(cmd["volume"])
            elif cmd["cmd"] == "stop":
                mixer.stop()
                loop.quit()
        except Exception as e:  # noqa: BLE001
            log(f"command error ({cmd.get('cmd')}): {e}")
            emit({"event": "error", "message": str(e)})

    def on_stdin(_fd, _cond) -> bool:
        line = sys.stdin.readline()
        if not line:  # stdin closed (parent exited) -- shut down cleanly
            mixer.stop()
            loop.quit()
            return False
        handle_line(line)
        return True

    GLib.io_add_watch(sys.stdin, GLib.IO_IN, on_stdin)
    try:
        loop.run()
    except KeyboardInterrupt:
        mixer.stop()


if __name__ == "__main__":
    main()
