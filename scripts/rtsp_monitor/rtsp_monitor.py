#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
ARM64 RTSP monitor with continuous ncnn NanoDet COCO object detection (low-latency live streaming).

Live pipeline:
    RTSP -> FFmpeg -> raw BGR -> Python/OpenCV
          -> one FFmpeg MJPEG encoder
               -> UDP MPEG-TS :8888 (same format as reference command)
               -> rolling 1-second Matroska/MJPEG segments

Audio pipeline:
    RTSP -> FFmpeg -> PCM s16le -> UDP :8889

CDN pipeline (queue-isolated, NO extra RTSP session):
    annotated BGR frame -> 1-slot queue -> dedicated writer thread
        -> H.264 FFmpeg -> HLS playlist + .ts segments
    finished event MP4 -> immutable event file + fixed stream.mp4 alias
    motion snapshot    -> latest.jpg

Motion:
    3-frame difference on 160x120, every 2 frames.
    Output defaults to 320x240 @ 24 FPS
    (FPS = INPUT_FPS = LIVE_OUTPUT_FPS = 24).

Event recording:
    - about 5s before first confirmed motion
    - until 10s after the last confirmed motion
    - rolling Matroska/MJPEG files are copied into a per-event directory while
      the event is running, so RAM usage does not grow with event duration
    - the moment motion is confirmed, an instant JPEG snapshot goes to
      Telegram (SNAPSHOT_NOTIFY), long before the MP4 even exists
    - after the event, FFmpeg encodes the Matroska/MJPEG parts to H.264 MP4
    - MP4 is uploaded to Telegram through SOCKS5

Latency design (LOW_LATENCY=1, the default):
    - The frame queue holds the NEWEST frame only. The reader keeps draining
      FFmpeg's stdout and drops stale frames instead of replaying them late.
    - The output FFmpeg has NO "-re": it never paces the pipe at a nominal
      frame rate, so a temporary slowdown cannot become permanent lag.
    - The output PTS is anchored to the wall clock using a 1ms rawvideo
      time base. A 24fps/6fps time base on a 12fps feed caused duplicate
      and backwards DTS, encoder failures, and growing receiver latency.
      That is ONE possible "after a while it is 10s behind" symptom.
    - LIVE_OUTPUT_FPS caps the actual PUSH rate independently of motion
      detection. A simple FIFO receiver that never drops stale frames can
      also accumulate lag; lower LIVE_OUTPUT_FPS (6 -> 4 -> 3) if the
      receiver turns out to be the bottleneck.
    - stdin is flushed after every frame, muxer/AVIO buffering is disabled,
      and the UDP tee branch flushes each packet immediately.
    - FFmpeg's CFR video sync is disabled (-vsync 0) on ALL three pipelines
      (input decode, UDP MJPEG tee, HLS H.264). With wall-clock PTS the
      default CFR mode re-writes the timeline to the DECLARED framerate and
      duplicates/drops frames to fill it. Measured: 6fps feed declared as
      25fps produced a 28764-byte 2s HLS segment vs 7332 bytes with
      passthrough - ~4x wasted encodes/packets. One Python write now always
      equals one wire/HLS frame, and the timeline follows real time.
    - HLS uses 1s segments (not 2s) + split_by_time, so a segment closes on
      the time grid instead of waiting for the next keyframe. The bundled
      player sits ~2 segments behind live instead of 3 x 2s. End-to-end HLS
      delay drops from ~6-8s to ~2-3s without losing a segment of safety.

    *** DIAGNOSTIC BLIND SPOT (read this before blaming the receiver) ***
    The burned-in "SENT HH:MM:SS" is stamped at DRAW time, and "age" /
    "lag_avg" measure ONLY how long the frame waited in the Python queue.
    NEITHER can see a backlog BEFORE the frame reaches Python. Therefore
    "SENT shows the current clock, age is tiny, but the picture is 10s
    old" is completely possible: the frame already arrived stale from the
    RTSP demuxer / decoder / raw pipe, and we stamped a fresh clock on it.
    A receiver-side buffer would make the SENT text ITSELF 10s old, so
    that observation rules the receiver out.
    All the single-slot-queue / -re / PTS / pacing work above optimises
    the DOWNSTREAM half only. loop_avg / loop_max (main-loop wall time,
    including the encoder stdin write+flush) was added to expose a stalled
    sender, and INPUT_STALL_RESTART forces an RTSP reconnect - the only
    reliable way to discard buffered frames upstream of Python.

    Wall-clock PTS also keeps rolling segments / event MP4s on real
    elapsed time even when frames were dropped. Set LOW_LATENCY=0 for
    the old no-drop behaviour, or LIVE_WALLCLOCK_PTS=0 for the old
    frame-count timeline if a receiver dislikes timestamp gaps.

Receiver side matters too. MJPEG-in-TS is muxed as private data, so a
player may probe for seconds before showing anything. Suggested ffplay:
    ffplay -fflags +nobuffer -flags low_delay -framedrop -analyzeduration 0 -probesize 32768 -sync ext udp://0.0.0.0:8888
If the player cannot identify the stream, raise -probesize to 1M.
VLC: set network-caching=0 and clock-jitter=0 for the UDP input.

Diagnostic (LIVE_CLOCK_OVERLAY=1, default): every pushed frame carries a
"SENT HH:MM:SS.mmm age=XXms" outlined text at the bottom (transparent
background). Compare that clock with a
phone clock on the receiving machine:
  - gap ~= 0s    -> sender and network are real-time; nothing to fix here
  - gap grows    -> the receiver is accumulating buffer (player / proxy /
                    HLS repackager), fix it there, not in this script
  - age=XXms is the sender-internal frame age and should stay under ~100ms.

A/B control viewer (UDP_VIDEO_URL_EXTRA): unicast UDP reaches only one host,
so set e.g. UDP_VIDEO_URL_EXTRA=udp://192.168.x.x:8890?pkt_size=1316 to send
the exact same encoded packets to a laptop, then open it with the low-latency
ffplay command above. If that window is real-time while the dedicated
receiver is 10s behind, the delay is 100% inside that receiver.

CDN publishing (PUBLISH_ENABLED=1, the default):
    A single LIVE "stream.mp4" cannot be cached by a CDN. MP4 needs its
    moov atom written at the end, browsers need Range/Content-Length, and
    a chunked fMP4 response is no-store passthrough only. What a CDN CAN
    cache is a live HLS playlist plus short immutable segments, and
    FINISHED event MP4s. So this script produces both:

        PUBLISH_DIR/                     (point nginx / CDN origin here)
          hls/stream.m3u8               live URL, no-cache / short TTL
          hls/stream_<epoch>.ts         immutable segments, long TTL
          events/event_<ts>_<id>.mp4    immutable VOD, cache forever
          stream.mp4                    fixed URL = latest event (no-cache)
          latest.json                   pointer to the unique URL (no-cache)
          latest.jpg                    latest motion snapshot (no-cache)
          index.html                    tiny player for local testing

    Segment names use microsecond-epoch numbering so even a restart
    within the same second never reuses a URL with different bytes
    (that would poison a CDN edge cache). The
    HLS muxer writes playlists/segments to .tmp and renames them, so an
    HTTP request can never read a half-written playlist.

    HLS runs in a SEPARATE FFmpeg process fed from a 1-slot QUEUE, not
    from a second RTSP connection. The main loop only does put_nowait();
    one writer thread owns the encoder stdin, so a slow disk or a stalled
    origin can never backpressure the ESP32 low-latency path. HLS thus
    carries the Python overlay (SENT clock / motion boxes / brightness).
    Set HLS_ENABLED=0 to disable, and PUBLIC_BASE_URL (e.g.
    https://cdn.example.com/cam) to append the public MP4 link to the
    Telegram caption.

Important:
    The live Python path does NOT call cv2.imencode().
    MJPEG encoding is performed once by FFmpeg.
    Each frame crosses the pipe ONCE into a writable buffer and is then
    annotated and forwarded in place - no full-frame copies per frame.

All source/log strings are ASCII-safe.
"""

import io
import os
import re
import gzip
import json
import time
import signal
import queue
import shutil
import tempfile
import threading
import subprocess
import statistics
from dataclasses import dataclass, field
from pathlib import Path
from datetime import datetime
from typing import Optional
from urllib.parse import urlparse

import cv2
import numpy as np
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


# ============================================================
# .env loader
# ============================================================
#
# Loads KEY=VALUE pairs from a ".env" file placed next to this script
# (not from the current working directory) into os.environ, BEFORE any
# os.getenv() call below runs. Real environment variables that are
# already set (e.g. exported by systemd/docker) always take priority
# over the .env file: os.environ.setdefault() never overwrites them.
#
# Supported .env syntax:
#   KEY=value
#   KEY="value with spaces"
#   KEY='value'
#   KEY=value  # inline comment (outside quotes, preceded by whitespace)
#   export KEY=value
#   # a comment line
#   (blank lines are ignored)

SCRIPT_DIR = Path(__file__).resolve().parent
ENV_FILE_PATH = Path(os.getenv("ENV_FILE", str(SCRIPT_DIR / ".env")))


def _strip_inline_comment(value: str) -> str:
    """Strip an unquoted ' # comment' suffix from a .env value."""
    in_quote = None
    for idx, ch in enumerate(value):
        if ch in ("'", '"'):
            if in_quote is None:
                in_quote = ch
            elif in_quote == ch:
                in_quote = None
        elif ch == "#" and in_quote is None:
            if idx == 0 or value[idx - 1].isspace():
                return value[:idx].rstrip()
    return value


def load_dotenv(path: Path) -> int:
    if not path.is_file():
        return 0

    loaded = 0
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError as exc:
        print(f"warning: could not read env file {path}: {exc}", flush=True)
        return 0

    for line_number, line in enumerate(raw.splitlines(), 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].lstrip()
        if "=" not in line:
            print(
                f"warning: {path}:{line_number}: ignoring line without '=': {line!r}",
                flush=True,
            )
            continue

        key, _, value = line.partition("=")
        key = key.strip()
        value = _strip_inline_comment(value.strip())

        if not key:
            continue

        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]

        os.environ.setdefault(key, value)
        loaded += 1

    return loaded


_loaded_count = load_dotenv(ENV_FILE_PATH)
if _loaded_count:
    print(
        f"[env] loaded {_loaded_count} value(s) from {ENV_FILE_PATH}",
        flush=True,
    )
else:
    print(
        f"[env] no .env file found at {ENV_FILE_PATH}; "
        f"using process environment / built-in defaults",
        flush=True,
    )


# ============================================================
# Configuration
# ============================================================


def getenv_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def getenv_int(
    name: str,
    default: int,
    minimum: Optional[int] = None,
    maximum: Optional[int] = None,
) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        value = default
    else:
        try:
            value = int(raw.strip())
        except ValueError:
            print(
                f"warning: invalid integer for {name}={raw!r}; "
                f"using default {default}",
                flush=True,
            )
            value = default
    if minimum is not None and value < minimum:
        value = minimum
    if maximum is not None and value > maximum:
        value = maximum
    return value


def getenv_float(
    name: str,
    default: float,
    minimum: Optional[float] = None,
    maximum: Optional[float] = None,
) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        value = default
    else:
        try:
            value = float(raw.strip())
        except ValueError:
            print(
                f"warning: invalid float for {name}={raw!r}; "
                f"using default {default}",
                flush=True,
            )
            value = default
    if minimum is not None and value < minimum:
        value = minimum
    if maximum is not None and value > maximum:
        value = maximum
    return value


RTSP_URL = os.getenv(
    "RTSP_URL",
    "rtsp://192.168.100.2:8554/cam0-outdoor-052c",
).strip()

UDP_VIDEO_URL = os.getenv(
    "UDP_VIDEO_URL",
    "udp://192.168.192.233:8888?pkt_size=1316",
).strip()

# Optional SECOND UDP target for a control viewer.
#
# Unicast UDP reaches only ONE host. Set this to your own machine's IP to
# A/B the exact same encoded stream with a low-latency player, while the
# dedicated receiver keeps getting its own copy:
#   UDP_VIDEO_URL_EXTRA=udp://192.168.x.x:8890?pkt_size=1316
# Empty = disabled (no extra CPU or bandwidth).
UDP_VIDEO_URL_EXTRA = os.getenv("UDP_VIDEO_URL_EXTRA", "").strip()

UDP_AUDIO_URL = os.getenv(
    "UDP_AUDIO_URL",
    "udp://192.168.192.233:8889?pkt_size=1024",
).strip()

WIDTH = getenv_int("WIDTH", 320, minimum=16)
HEIGHT = getenv_int("HEIGHT", 240, minimum=16)
FPS = getenv_int("FPS", 24, minimum=1)

# ------------------------------------------------------------------
# Low-latency live streaming (default ON).
#
# The frame queue holds only the NEWEST frame: the reader keeps draining
# the input FFmpeg's stdout and replaces any unconsumed frame with the
# latest one. Stale frames are dropped instead of being played back late,
# so the UDP stream always shows "now" and a temporary slowdown can never
# turn into permanent lag. The output FFmpeg must not use "-re" either.
#
# Set LOW_LATENCY=0 to restore the old no-drop / backpressure behaviour.
# That keeps event recording on exact wall clock time, but any slowdown
# becomes permanent latency (which is where the ~10s delay came from).
# ------------------------------------------------------------------
LOW_LATENCY = getenv_bool("LOW_LATENCY", True)

# Pending frames in low-latency mode. 1 = true "latest frame only".
LIVE_QUEUE_SIZE = getenv_int("LIVE_QUEUE_SIZE", 1, minimum=1)

# Drop frames that are already stale when the main loop gets them.
#
# The single-slot queue already drops stale frames BEFORE processing, but a
# frame that was freshly queued can still go stale while the main loop is
# busy (event start used to block here for hundreds of ms). Pushing such a
# frame shows old video and, worse, can re-trigger motion logic on a picture
# that no longer matches reality. A frame older than this many milliseconds
# is discarded: no overlay, no push, no HLS, no event state changes.
# 0 disables the check. Default ~3 frame times at 25fps.
MAX_FRAME_AGE_MS = getenv_float("MAX_FRAME_AGE_MS", 120.0, minimum=0.0)

# Low-latency muxer options on the UDP tee branch. Set to 0 if an older
# FFmpeg build rejects one of these child options.
LIVE_MUX_TUNING = getenv_bool("LIVE_MUX_TUNING", True)

# Timestamp the rawvideo output pipes against the real wall clock.
#
# IMPORTANT: rawvideo has no embedded per-frame PTS. FFmpeg therefore uses
# its declared input framerate as the timestamp time base. Using FPS=24 for
# a 12fps feed (or HLS_FPS=6 for a 12fps feed) quantizes wall-clock PTS too
# coarsely: consecutive frames can receive equal/backwards DTS. The log
# showed exactly this, followed by MJPEG encoder failures and broken pipes.
#
# Use a 1ms rawvideo time base when wall-clock PTS is enabled. The actual
# output stream rate is still inferred from packet timestamps; this does NOT
# encode at 1000fps. A one-tick offset after the first frame avoids the
# duplicate zero timestamp FFmpeg can assign to the first two pipe frames.
# Set LIVE_WALLCLOCK_PTS=0 for monotonic frame-count timestamps at the
# effective push rate (LIVE_TIMELINE_FPS).
LIVE_WALLCLOCK_PTS = getenv_bool("LIVE_WALLCLOCK_PTS", True)
RAWVIDEO_WALLCLOCK_RATE = 1000  # 1ms time base, not an encode frame-rate cap

# FFmpeg's DEFAULT video sync mode is CFR: it duplicates or drops frames to
# fill the declared "-framerate", even when every input frame already has a
# wall-clock PTS. Measured on this pipeline (6fps feed, -framerate 25): a 2s
# HLS segment was 28764 bytes with the default sync but 7332 bytes with
# passthrough - i.e. FFmpeg was encoding ~4x as many frames as actually
# arrived. That wastes CPU, inflates every UDP packet stream and makes the
# timeline follow the DECLARED rate instead of real time.
# Passthrough makes each frame written by Python produce exactly ONE encoded
# frame. FFmpeg 5+ deprecates "-vsync 0" in favour of "-fps_mode passthrough"
# and prints a warning on every process start; detect once at startup and use
# the modern spelling when available, falling back for older builds.
# Set LIVE_VSYNC_PASSTHROUGH=0 only if an unusual FFmpeg build misbehaves.
LIVE_VSYNC_PASSTHROUGH = getenv_bool("LIVE_VSYNC_PASSTHROUGH", True)


def _detect_ffmpeg_capabilities() -> tuple:
    """Detect FFmpeg flags once at startup."""
    sync_args = ["-vsync", "0"]
    cfr_args = ["-vsync", "cfr"]
    enc_tb_args = []
    try:
        result = subprocess.run(
            ["ffmpeg", "-hide_banner", "-h", "full"],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=8,
        )
        text = result.stdout.decode("utf-8", errors="ignore")
        if "-fps_mode" in text:
            sync_args = ["-fps_mode", "passthrough"]
            cfr_args = ["-fps_mode", "cfr"]
        if "-enc_time_base" in text:
            enc_tb_args = ["-enc_time_base", "demux"]
    except Exception:
        pass
    return sync_args, cfr_args, enc_tb_args


_FFMPEG_SYNC_ARGS, SYNC_CFR_ARGS, ENC_TIME_BASE_ARGS = _detect_ffmpeg_capabilities()
SYNC_PASSTHROUGH_ARGS = _FFMPEG_SYNC_ARGS if LIVE_VSYNC_PASSTHROUGH else []
if not LIVE_WALLCLOCK_PTS:
    ENC_TIME_BASE_ARGS = []

# Diagnostic overlay: stamp every pushed frame with the SENDER wall clock.
# Compare the number shown on the receiver with a phone clock - that gap is
# the true end-to-end lag including the player's own jitter buffer. Set
# LIVE_CLOCK_OVERLAY=0 once the source of the delay has been located.
LIVE_CLOCK_OVERLAY = getenv_bool("LIVE_CLOCK_OVERLAY", True)

# ------------------------------------------------------------------
# Slow / simple receivers (ESP32, MCU, bare UDP FIFO players).
#
# A simple receiver normally QUEUES every packet and never drops stale
# frames. If we push even slightly faster than it can consume them, its
# FIFO grows second by second and the picture falls further behind, then
# settles at the buffer limit (e.g. ~10s). Dropping old frames on the
# SENDER side does NOT help - it never lowers the push rate.
#
# Cap the push rate independently from motion detection: the detector
# still runs at FPS, the receiver only gets LIVE_OUTPUT_FPS frames.
# 0 = no cap. If it still lags, lower this (6 -> 4 -> 3) or lower
# MJPEG_QUALITY / WIDTH to cut the bytes per frame.
#
# Frames can only be emitted on the source frame grid, so a cap BELOW the
# input rate lands on integer-division grid points (24 -> 12 -> 8 -> 6).
# A cap >= INPUT_FPS is treated as UNCAPPED: gating a 24fps input on a
# 24fps grid adds nothing except jitter-induced random skips. The
# 5-second log line "tx=" shows the actual measured push rate.
# ------------------------------------------------------------------
LIVE_OUTPUT_FPS = getenv_float("LIVE_OUTPUT_FPS", 24.0, minimum=0.0)

# ------------------------------------------------------------------
# CAPTURE frame rate - the real fix for a live drift that GROWS over time.
#
# FPS is only the nominal timeline rate. INPUT_FPS is what the input
# FFmpeg "fps=" filter actually pushes through the rawvideo pipe. Every
# frame travels as WIDTH*HEIGHT*3 raw BGR bytes: at 320x240, 25fps is
# 5.76 MB/s, and with a 6fps push cap ~76% of those bytes are decoded,
# copied through the OS pipe and read by Python only to be discarded.
#
# Measured with a real-time FFmpeg source (verify_backlog.py): if the
# consumer is even 5ms/frame slower than the producer, the backlog grows
# by exactly 5ms x 25fps = 125ms per second and NEVER drains - reaching
# the user's 30s drift in about 4 minutes. Dropping frames downstream
# cannot fix it, because the bytes must be read before they can be dropped.
# Lowering the producer to 8fps with the same slow consumer keeps drift
# flat (+2ms over 6s) because the pipe gets a 125ms gap between frames.
#
# This backlog is INVISIBLE to the SENT overlay: captured_at is stamped
# when Python finishes reading the bytes, so a 30s-old frame still shows
# age=0ms and a current SENT timestamp drawn on top of the old picture.
#
# Defaults to FPS (no behaviour change). Set INPUT_FPS=12 in .env when
# FPS=25 with a 6fps push cap. 12 is an INTEGER MULTIPLE of the 6fps cap,
# so frames land exactly on the push grid: measured tx goes from 5.00fps
# (25fps source) to 6.00fps (12fps source), pipe bandwidth halves from
# 5.76 to 2.76 MB/s, and drift stays flat. 8fps also kills the backlog but
# drops tx to 4.00fps, so it is not the best choice here.
# Motion detection then runs at INPUT_FPS; set DETECT_EVERY_N_FRAMES=1
# to keep roughly the old detection frequency if sensitivity matters.
# ------------------------------------------------------------------
INPUT_FPS = getenv_int("INPUT_FPS", FPS, minimum=1)

# The main loop can never push faster than the decoded input rate. The
# effective rate is therefore min(INPUT_FPS, LIVE_OUTPUT_FPS), unless the
# push cap is disabled (0). Use this rate for GOP sizing and for the
# frame-count timestamp fallback; do not trust a stale HLS_FPS override.
LIVE_TIMELINE_FPS = max(
    1,
    int(round(
        min(float(INPUT_FPS), LIVE_OUTPUT_FPS)
        if LIVE_OUTPUT_FPS > 0 else float(INPUT_FPS)
    )),
)
RAWVIDEO_INPUT_RATE = (
    RAWVIDEO_WALLCLOCK_RATE if LIVE_WALLCLOCK_PTS else LIVE_TIMELINE_FPS
)
RAWVIDEO_WALLCLOCK_ARGS = (
    ["-use_wallclock_as_timestamps", "1"] if LIVE_WALLCLOCK_PTS else []
)
# Strictly monotonic 1ms PTS: avoids equal/backwards DTS even when multiple
# frames arrive within the same millisecond (e.g. burst after a brief stall).
RAWVIDEO_PTS_FILTER = (
    ["-vf", r"setpts=if(isnan(PREV_OUTPTS)\,PTS\,max(PTS\,PREV_OUTPTS+1))"]
    if LIVE_WALLCLOCK_PTS else []
)

# Upstream backlog probe + auto-recovery.
# Healthy: read_exact() blocks for ~1000/INPUT_FPS ms waiting for the next
# frame (pipe empty). Backlog: it returns instantly (pipe never empty).
PIPE_INSTANT_MS = getenv_float("PIPE_INSTANT_MS", 5.0, minimum=0.0)
PIPE_BACKLOG_MS = getenv_float("PIPE_BACKLOG_MS", 8.0, minimum=0.0)
PIPE_BACKLOG_RESTART = getenv_bool("PIPE_BACKLOG_RESTART", True)

# Queue size for the legacy no-drop mode only. Keep it small anyway:
# 25 queued frames at 12 FPS is already ~2s of permanent backlog.
FRAME_QUEUE_SIZE = getenv_int("FRAME_QUEUE_SIZE", 8, minimum=1)

# RTSP reconnect behavior.
# When the camera/server closes the RTSP connection, the input FFmpeg is
# restarted automatically instead of terminating the whole monitor.
RTSP_RECONNECT_DELAY = getenv_float("RTSP_RECONNECT_DELAY", 2.0, minimum=0.1)
RTSP_RECONNECT_MAX_DELAY = getenv_float(
    "RTSP_RECONNECT_MAX_DELAY",
    15.0,
    minimum=RTSP_RECONNECT_DELAY,
)

# Socket-level I/O timeout passed to FFmpeg's RTSP demuxer (microseconds).
# Without this, if the upstream camera/server restarts without cleanly
# closing the TCP connection (very common), FFmpeg can block forever on
# a read() that will never return any data or EOF. The process then never
# exits and the existing reconnect logic (which only triggers on process
# exit) never fires, so the monitor silently freezes until killed by hand.
# Set to "0" or empty to omit the flag entirely (useful if your FFmpeg
# build rejects the "-timeout" option).
RTSP_IO_TIMEOUT_US = os.getenv("RTSP_IO_TIMEOUT_US", "10000000")

# ------------------------------------------------------------------
# Upstream backlog - the part the SENT overlay CANNOT see.
#
# A frame can be 10s old before Python receives a single byte of it:
# RTSP/TCP socket buffers, the demuxer queue and the rawvideo pipe all
# hold frames and replay them late. Nothing downstream can undo that.
# ------------------------------------------------------------------
# "tcp" never loses a packet, but head-of-line blocking makes lag only
# grow on a lossy link. "udp" drops instead of accumulating. Same URL.
RTSP_TRANSPORT = os.getenv("RTSP_TRANSPORT", "tcp").strip().lower()

# ------------------------------------------------------------------
# Optional hardware video DECODER for the input FFmpeg (e.g.
# "h264_v4l2m2m", "hevc_v4l2m2m", "h264_rkmpp", "h264_v4l2").
#
# Software decoding of the camera H.264/H.265 stream is the single
# biggest CPU consumer of the whole pipeline. On SoCs with a V4L2
# m2m / request-API / vendor decode block, naming that decoder here
# offloads most of it from the CPU entirely.
#
# The option is placed BEFORE -i (input decoder selection). Empty =
# software decode (previous behaviour). Check availability first:
#   ffmpeg -hide_banner -decoders | grep -i v4l2m2m
# ------------------------------------------------------------------
INPUT_HW_DECODER = os.getenv("INPUT_HW_DECODER", "").strip()

INPUT_FLUSH_PACKETS = getenv_bool("INPUT_FLUSH_PACKETS", True)

# Main-loop stall watchdog. loop_ms spans frame_queue.get() through the
# encoder stdin write+flush, so a blocked UDP/disk write is visible.
# Above the threshold an RTSP reconnect is forced: it flushes every
# buffer upstream of Python and pulls the picture back to real time.
INPUT_STALL_RESTART = getenv_bool("INPUT_STALL_RESTART", True)
LOOP_STALL_RESTART_MS = getenv_float("LOOP_STALL_RESTART_MS", 3000.0, minimum=100.0)
LOOP_STALL_COOLDOWN_S = getenv_float("LOOP_STALL_COOLDOWN_S", 20.0, minimum=1.0)

# Application-level watchdog, independent of FFmpeg's own timeout.
# If no new frame bytes have been read from FFmpeg's stdout for this many
# seconds, the input FFmpeg is force-killed and restarted even though its
# process may still appear "alive" (this is the actual stall scenario
# described above). Keep this a bit larger than RTSP_IO_TIMEOUT_US so the
# FFmpeg-level timeout normally gets a chance to fire first.
RTSP_STALL_TIMEOUT = getenv_float("RTSP_STALL_TIMEOUT", 20.0, minimum=0.0)

# Put timeout for the legacy no-drop mode (LOW_LATENCY=0) only.
# The low-latency reader never blocks on put().
FRAME_QUEUE_PUT_TIMEOUT = getenv_float("FRAME_QUEUE_PUT_TIMEOUT", 0.5, minimum=0.05)

# Motion processing is deliberately kept cheap enough for 25 FPS:
# detection still runs every N frames, while overlay/brightness run every frame.

# Detection resolution and frequency.
DETECT_WIDTH = getenv_int("DETECT_WIDTH", 160, minimum=16)
DETECT_HEIGHT = getenv_int("DETECT_HEIGHT", 120, minimum=16)
DETECT_EVERY_N_FRAMES = getenv_int("DETECT_EVERY_N_FRAMES", 2, minimum=1)


# ============================================================
# Continuous AI person detection (S905X3 / ncnn)
# ============================================================
AI_ENABLED = getenv_bool("AI_ENABLED", True)
# Model backend:
#   "nanodet" = built-in ncnn.model_zoo NanoDet-m (default, zero extra files)
#   "yolo11"  = custom Ultralytics YOLO11n/YOLOv8n exported to ncnn (.param/.bin)
#               Export on PC: yolo export model=yolo11n.pt format=ncnn imgsz=416
AI_MODEL_TYPE = os.getenv("AI_MODEL_TYPE", "nanodet").strip().lower()
AI_MODEL_PARAM = os.getenv(
    "AI_MODEL_PARAM",
    str(SCRIPT_DIR / "models" / "model.ncnn.param"),
).strip()
AI_MODEL_BIN = os.getenv(
    "AI_MODEL_BIN",
    str(SCRIPT_DIR / "models" / "model.ncnn.bin"),
).strip()
# Leave empty to auto-detect from ncnn net.input_names()/output_names() or .param
AI_MODEL_INPUT = os.getenv("AI_MODEL_INPUT", "").strip()
AI_MODEL_OUTPUT = os.getenv("AI_MODEL_OUTPUT", "").strip()
# ARMv8.2 hardware acceleration on S905X3 (fphp/asimdhp -> FP16, asimddp -> INT8)
AI_FP16 = getenv_bool("AI_FP16", True)
AI_INT8 = getenv_bool("AI_INT8", False)
AI_BACKEND = os.getenv("AI_BACKEND", "compare").strip().lower()
AI_MODEL_TARGET_SIZE = getenv_int("AI_MODEL_TARGET_SIZE", 320, minimum=32)
# Separate general-object display confidence from person/event confidence.
# 0.15 is too permissive for a 320x240 surveillance image and creates many
# visually convincing but incorrect COCO labels. Keep the model-zoo cutoff
# low for diagnostics, then apply stricter application-side thresholds.
AI_PERSON_THRESHOLD = getenv_float("AI_PERSON_THRESHOLD", 0.55, minimum=0.01, maximum=1.0)
AI_DETECTION_THRESHOLD = getenv_float("AI_DETECTION_THRESHOLD", 0.30, minimum=0.01, maximum=1.0)
AI_MODEL_PROB_THRESHOLD = getenv_float("AI_MODEL_PROB_THRESHOLD", 0.05, minimum=0.01, maximum=1.0)
AI_RAW_DIAGNOSTICS = getenv_bool("AI_RAW_DIAGNOSTICS", True)
AI_NMS_THRESHOLD = getenv_float("AI_NMS_THRESHOLD", 0.30, minimum=0.01, maximum=1.0)
# Cheap geometry gates for the COCO person class at the 320x240 source size.
# Tune down for very distant people; set min height/area to 0 to disable.
AI_PERSON_MIN_HEIGHT = getenv_int("AI_PERSON_MIN_HEIGHT", 16, minimum=0)
AI_PERSON_MIN_AREA = getenv_int("AI_PERSON_MIN_AREA", 160, minimum=0)
AI_PERSON_MIN_ASPECT = getenv_float("AI_PERSON_MIN_ASPECT", 0.12, minimum=0.0)
AI_PERSON_MAX_ASPECT = getenv_float("AI_PERSON_MAX_ASPECT", 1.35, minimum=AI_PERSON_MIN_ASPECT)
# Require the same person to be detected in at least 2 of the last 3
# inference results before it can trigger an event or be drawn as a person.
AI_PERSON_CONFIRM_HITS = getenv_int("AI_PERSON_CONFIRM_HITS", 2, minimum=1)
AI_PERSON_CONFIRM_WINDOW = getenv_int("AI_PERSON_CONFIRM_WINDOW", 3, minimum=AI_PERSON_CONFIRM_HITS)
AI_PERSON_TRACK_IOU = getenv_float("AI_PERSON_TRACK_IOU", 0.08, minimum=0.0, maximum=1.0)
AI_CPU_THREADS = getenv_int("AI_CPU_THREADS", 1, minimum=1)
AI_BENCHMARK_WARMUP = getenv_int("AI_BENCHMARK_WARMUP", 3, minimum=1)
AI_BENCHMARK_RUNS = getenv_int("AI_BENCHMARK_RUNS", 15, minimum=3)
AI_RESULT_TTL = getenv_float("AI_RESULT_TTL", 2.0, minimum=0.1)
# Cap inference independently from video output. Latest-frame queue means no backlog.
AI_SUBMIT_FPS = getenv_float("AI_SUBMIT_FPS", 5.0, minimum=0.5)
AI_SUBMIT_INTERVAL = 1.0 / AI_SUBMIT_FPS
# Optional 3-frame motion gate to save CPU/heat on fanless boxes (HK1 Box).
# When enabled, AI runs at AI_SUBMIT_FPS while motion or an event is active,
# and drops to AI_IDLE_SUBMIT_FPS heartbeat when static (0 = pause while idle).
AI_MOTION_GATE = getenv_bool("AI_MOTION_GATE", False)
AI_IDLE_SUBMIT_FPS = getenv_float("AI_IDLE_SUBMIT_FPS", 0.5, minimum=0.0)
AI_MOTION_GATE_HOLD_S = getenv_float("AI_MOTION_GATE_HOLD_S", 2.0, minimum=0.0)
AI_MAX_DETECTIONS = getenv_int("AI_MAX_DETECTIONS", 8, minimum=1)
AI_VULKAN_ICD = os.getenv(
    "AI_VULKAN_ICD",
    "/usr/share/vulkan/icd.d/panfrost_icd.json",
).strip()
AI_VULKAN_EXPERIMENTAL = getenv_bool("AI_VULKAN_EXPERIMENTAL", True)
AI_LOG_METRICS = getenv_bool("AI_LOG_METRICS", True)

# Official COCO-80 label order used by the ncnn Model Zoo NanoDet-m model.
COCO_CLASSES = (
    "Person", "Bicycle", "Car", "Motorcycle", "Airplane", "Bus", "Train",
    "Truck", "Boat", "Traffic light", "Fire hydrant", "Stop sign",
    "Parking meter", "Bench", "Bird", "Cat", "Dog", "Horse", "Sheep",
    "Cow", "Elephant", "Bear", "Zebra", "Giraffe", "Backpack", "Umbrella",
    "Handbag", "Tie", "Suitcase", "Frisbee", "Skis", "Snowboard",
    "Sports ball", "Kite", "Baseball bat", "Baseball glove", "Skateboard",
    "Surfboard", "Tennis racket", "Bottle", "Wine glass", "Cup", "Fork",
    "Knife", "Spoon", "Bowl", "Banana", "Apple", "Sandwich", "Orange",
    "Broccoli", "Carrot", "Hot dog", "Pizza", "Donut", "Cake", "Chair",
    "Couch", "Potted plant", "Bed", "Dining table", "Toilet", "TV",
    "Laptop", "Mouse", "Remote", "Keyboard", "Cell phone", "Microwave",
    "Oven", "Toaster", "Sink", "Refrigerator", "Book", "Clock", "Vase",
    "Scissors", "Teddy bear", "Hair drier", "Toothbrush",
)

# 3-frame motion parameters at DETECT_WIDTH x DETECT_HEIGHT.
MOTION_THRESHOLD = getenv_int("MOTION_THRESHOLD", 22, minimum=1, maximum=255)
MIN_MOTION_AREA = getenv_int("MIN_MOTION_AREA", 25, minimum=1)
MAX_MOTION_BOXES = getenv_int("MAX_MOTION_BOXES", 8, minimum=1)
_raw_kernel = getenv_int("MORPH_KERNEL_SIZE", 3, minimum=1)
MORPH_KERNEL_SIZE = _raw_kernel if _raw_kernel % 2 == 1 else _raw_kernel + 1
DILATE_ITERATIONS = getenv_int("DILATE_ITERATIONS", 1, minimum=0)
MOTION_CONFIRM_FRAMES = getenv_int("MOTION_CONFIRM_FRAMES", 2, minimum=1)
BOX_MERGE_PADDING = getenv_int("BOX_MERGE_PADDING", 7, minimum=0)

# Event timing.
PRE_EVENT_SECONDS = getenv_float("PRE_EVENT_SECONDS", 5.0, minimum=0.0)
POST_EVENT_SECONDS = getenv_float("POST_EVENT_SECONDS", 10.0, minimum=0.5)
MAX_EVENT_SECONDS = getenv_float("MAX_EVENT_SECONDS", 120.0, minimum=5.0)
EVENT_ENCODE_TIMEOUT = getenv_float("EVENT_ENCODE_TIMEOUT", 180.0, minimum=10.0)

# Rolling MJPEG storage.
SEGMENT_SECONDS = getenv_float("SEGMENT_SECONDS", 1.0, minimum=0.5)
SEGMENT_COUNT = getenv_int("SEGMENT_COUNT", 20, minimum=5)
ROLLING_SEGMENT_DIR = os.getenv(
    "ROLLING_SEGMENT_DIR",
    "/dev/shm/rtsp_motion_segments",
)
EVENT_SEGMENT_DIR = os.getenv(
    "EVENT_SEGMENT_DIR",
    "/tmp/rtsp_motion_events",
)

# FFmpeg MJPEG encoder.
# Leave as "mjpeg" unless your platform provides a hardware MJPEG encoder.
MJPEG_ENCODER = os.getenv(
    "MJPEG_ENCODER",
    "mjpeg",
)
MJPEG_QUALITY = os.getenv(
    "MJPEG_QUALITY",
    "3",
)

# Event H.264 encoder.
# Examples on different ARM platforms can include h264_v4l2m2m or h264_rkmpp,
# but the exact name depends on the FFmpeg build/SoC.
EVENT_H264_ENCODER = os.getenv(
    "EVENT_H264_ENCODER",
    "libx264",
)
EVENT_VIDEO_BITRATE = os.getenv(
    "EVENT_VIDEO_BITRATE",
    "550k",
).strip()
EVENT_X264_PRESET = os.getenv(
    "EVENT_X264_PRESET",
    "superfast",
).strip()
# Offline event MP4 quality (libx264 only).
# CRF avoids ABR bitrate starvation / macroblock collapse during violent
# motion. Set EVENT_X264_CRF=0 to fall back to pure -b:v EVENT_VIDEO_BITRATE.
EVENT_X264_CRF = getenv_int("EVENT_X264_CRF", 23, minimum=0, maximum=51)
EVENT_VIDEO_MAXRATE = os.getenv("EVENT_VIDEO_MAXRATE", "800k").strip()
EVENT_VIDEO_BUFSIZE = os.getenv("EVENT_VIDEO_BUFSIZE", "1600k").strip()
# Empty by default: "-tune zerolatency" is for live streaming and degrades
# offline MP4 quality (disables lookahead/AQ/B-frames/rc-lookahead).
EVENT_X264_TUNE = os.getenv("EVENT_X264_TUNE", "").strip()

# Telegram.
# Credentials are intentionally not embedded in this derivative; configure
# them in .env or the service environment.
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
TELEGRAM_SOCKS5 = os.getenv("TELEGRAM_SOCKS5", "").strip()


# Snapshots and event MP4s share this queue. Give it a couple of extra
# slots so a slow MP4 upload does not make the instant JPEG get dropped.
TELEGRAM_QUEUE_SIZE = getenv_int("TELEGRAM_QUEUE_SIZE", 4, minimum=1)

# SOCKS5 / Telegram network tuning (the main timeout source)
# Connect timeout needs to be generous for slow/high-latency SOCKS proxies.
TELEGRAM_CONNECT_TIMEOUT = getenv_float("TELEGRAM_CONNECT_TIMEOUT", 30.0, minimum=1.0)
TELEGRAM_READ_TIMEOUT = getenv_float("TELEGRAM_READ_TIMEOUT", 300.0, minimum=5.0)
TELEGRAM_MAX_RETRIES = getenv_int("TELEGRAM_MAX_RETRIES", 3, minimum=1)
TELEGRAM_RETRY_BACKOFF = getenv_float("TELEGRAM_RETRY_BACKOFF", 2.0, minimum=0.1)

# ------------------------------------------------------------------
# Instant snapshot notifications.
#
# A motion MP4 only exists after POST_EVENT_SECONDS (10s) plus H.264
# encoding. A JPEG snapshot can go out the moment motion is confirmed.
#   - SNAPSHOT_MIN_INTERVAL throttles back-to-back events (0 = no throttle)
#   - NOTIFY_QUIET_HOURS suppresses SNAPSHOTS only (MP4s are still sent),
#     format "23:00-07:00", crossing midnight is supported
# ------------------------------------------------------------------
SNAPSHOT_NOTIFY = getenv_bool("SNAPSHOT_NOTIFY", True)
SNAPSHOT_JPEG_QUALITY = getenv_int("SNAPSHOT_JPEG_QUALITY", 85, minimum=1, maximum=100)
SNAPSHOT_MIN_INTERVAL = getenv_float("SNAPSHOT_MIN_INTERVAL", 30.0, minimum=0.0)
NOTIFY_QUIET_HOURS = os.getenv("NOTIFY_QUIET_HOURS", "").strip()


# ------------------------------------------------------------------
# CDN publishing: local static directory used as the CDN / nginx origin.
#
# A SINGLE LIVE "stream.mp4" is not CDN-cacheable (moov is written at the
# end, browsers need Range/Content-Length, chunked fMP4 = no-store only).
# Two formats ARE cacheable, and this script produces both:
#   1. live HLS  : short immutable .ts segments + a tiny no-cache .m3u8
#   2. event VOD : finished, immutable .mp4 files (+ a fixed no-cache alias)
#
# PUBLISH_DIR is just a directory. Point nginx (or a CDN origin pull) at
# it; no application server is needed. PUBLISH_ENABLED=0 disables ALL
# publishing without touching the live UDP / Telegram paths.
#
# PUBLIC_BASE_URL is the public prefix, e.g. https://cdn.example.com/cam
# It is OPTIONAL: local files still work with a relative URL. When set,
# the public MP4 link is appended to the Telegram caption.
# ------------------------------------------------------------------
PUBLISH_ENABLED = getenv_bool("PUBLISH_ENABLED", True)
PUBLISH_DIR = os.getenv(
    "PUBLISH_DIR",
    str(SCRIPT_DIR / "public"),
)
PUBLIC_BASE_URL = os.getenv("PUBLIC_BASE_URL", "").strip().rstrip("/")

# Number of immutable event MP4s kept in events/. Old ones are pruned so
# the origin directory cannot grow forever. 0 = keep everything.
PUBLISH_KEEP_EVENTS = getenv_int("PUBLISH_KEEP_EVENTS", 20, minimum=0)
PUBLISH_LATEST_JPG = getenv_bool("PUBLISH_LATEST_JPG", True)

# ------------------------------------------------------------------
# Live HLS output - ONE RTSP session, queue-isolated writer.
#
# HLS is fed by the SAME annotated BGR frames the main loop already has.
# The main loop only does a non-blocking put_nowait() into a 1-slot queue
# (drop stale on full). A dedicated thread owns the H.264 -> HLS FFmpeg
# process and its stdin. If the disk / origin stalls, ONLY that thread
# blocks: the raw BGR pipe feeding UDP/ESP32 is untouched, so the
# "grows to 10s" lag cannot come back.
#
# No second RTSP connection, no second decode/scale. HLS therefore DOES
# carry the Python overlay (SENT clock, motion boxes, brightness).
#
# HLS uses the same 1ms wall-clock time base as the UDP output. HLS_FPS
# below is only the GOP/keyframe cadence and is derived from the effective
# push rate, not used as the rawvideo timestamp time base.
# ------------------------------------------------------------------
HLS_ENABLED = getenv_bool("HLS_ENABLED", True)
# HLS_FPS controls GOP/keyframe cadence only. The HLS rawvideo input uses
# RAWVIDEO_INPUT_RATE (1000Hz when wall-clock timestamps are enabled), so
# actual frame-arrival spacing is not quantized to the GOP rate. Derive GOP
# cadence from the effective submitted FPS; a stale HLS_FPS override must
# not make a 12fps feed look like 6fps.
# HLS frame cadence must match the frames actually submitted by main().
# An old HLS_FPS=6 override with a 12fps feed creates duplicate timestamps
# and makes the live playlist timeline run at the wrong rate. Keep the env
# variable readable for diagnostics, but derive the active value safely.
HLS_FPS = LIVE_TIMELINE_FPS
HLS_QUEUE_SIZE = max(1, int(os.getenv("HLS_QUEUE_SIZE", "1")))
# HLS end-to-end latency is roughly (HLS_TIME x hls.js liveSyncDurationCount)
# plus one segment still being encoded. 2s segments + count=3 used to mean
# ~6-8s of playback delay. 1s segments + count=2 bring that down to ~2-3s
# while still leaving one segment of safety against a missing/Cold edge
# segment. Do NOT go below 1s with MPEG-TS: sub-second segments add heavy
# per-segment TS/m3u8 overhead and some players cannot handle them.
HLS_TIME = float(os.getenv("HLS_TIME", "1"))
# Number of segments kept in the live playlist AND on disk. FFmpeg's
# delete_segments removes a .ts as soon as it falls out of this window, so
# 5 x 2s = only ~10s of origin lifetime: a CDN edge or a player holding a
# playlist for a few seconds gets a 404 on every segment. With 1s segments
# the default is 30 x 1s = ~30s: still only a few MB, but it keeps the old
# 30s safety window for CDN edge propagation. Raise further if your CDN has
# slow edge propagation.
HLS_LIST_SIZE = int(os.getenv("HLS_LIST_SIZE", "30"))
# HLS segments MUST begin at an IDR/keyframe. split_by_time cuts at an
# arbitrary timestamp and can start a TS segment with P/B frames that depend
# on the previous segment. That is a common cause of persistent mosaic/block
# corruption after segment switches, seeks, CDN cache misses, or packet loss.
# Keep this setting only for backward-compatible env parsing; it is ignored.
HLS_SPLIT_BY_TIME = False
HLS_H264_ENCODER = os.getenv("HLS_H264_ENCODER", "libx264")
HLS_VIDEO_BITRATE = os.getenv("HLS_VIDEO_BITRATE", "700k")
HLS_X264_PRESET = os.getenv("HLS_X264_PRESET", "ultrafast")
HLS_RESTART_DELAY = float(os.getenv("HLS_RESTART_DELAY", "2.0"))
HLS_RESTART_MAX_DELAY = float(os.getenv("HLS_RESTART_MAX_DELAY", "30.0"))

DISPLAY = getenv_bool("DISPLAY", False)
DEBUG = getenv_bool("DEBUG", True)


# ============================================================
# Global stop
# ============================================================

STOP_EVENT = threading.Event()


def log(message: str) -> None:
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{now}] {message}", flush=True)


def signal_handler(signum, frame):
    STOP_EVENT.set()
    log("received stop signal")


signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)


# ============================================================
# Telegram (SOCKS5-optimised)
# ============================================================

def _mask_url_credentials(url: str) -> str:
    """Hide username/password when logging a URL (RTSP, SOCKS5, HTTP)."""
    if not url:
        return ""
    try:
        p = urlparse(url)
        if p.username or p.password:
            netloc = p.hostname or ""
            if ":" in netloc and not netloc.startswith("["):
                netloc = f"[{netloc}]"
            if p.port:
                netloc = f"{netloc}:{p.port}"
            return p._replace(netloc=f"***:***@{netloc}").geturl()
        return url
    except Exception:
        return "***"


def _mask_proxy_url(url: str) -> str:
    """Hide credentials when logging a proxy URL."""
    return _mask_url_credentials(url)


def stop_process(
    proc: Optional[subprocess.Popen],
    close_stdin: bool = False,
    close_stdout: bool = False,
    timeout: float = 2.0,
) -> None:
    """Gracefully terminate a subprocess, falling back to kill."""
    if proc is None:
        return
    if close_stdin and proc.stdin is not None:
        try:
            proc.stdin.close()
        except Exception:
            pass
    try:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                proc.kill()
                try:
                    proc.wait(timeout=1.0)
                except Exception:
                    pass
    except Exception:
        pass
    if close_stdout and proc.stdout is not None:
        try:
            proc.stdout.close()
        except Exception:
            pass


class TelegramClient:
    def __init__(self, bot_token: str, chat_id: str, socks5_url: str):
        self.bot_token = bot_token.strip()
        self.chat_id = chat_id.strip()
        self.socks5_url = socks5_url.strip()
        self.session = requests.Session()
        self.session.trust_env = False  # never pick up system HTTP_PROXY

        # Only retry idempotent GETs at the urllib3 layer. POST uploads
        # (sendVideo/sendPhoto) use their own retry loop that re-opens the
        # file from byte 0 and honors STOP_EVENT. Retrying POSTs in urllib3
        # risks sending an unrewound file stream and multiplying retry count.
        retry = Retry(
            total=TELEGRAM_MAX_RETRIES,
            connect=TELEGRAM_MAX_RETRIES,
            read=TELEGRAM_MAX_RETRIES,
            backoff_factor=TELEGRAM_RETRY_BACKOFF,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset(["GET"]),
            raise_on_status=False,
        )
        adapter = HTTPAdapter(max_retries=retry, pool_connections=4, pool_maxsize=4)
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)

        if self.socks5_url:
            # socks5h = resolve hostname through the proxy (recommended)
            self.session.proxies.update({
                "http": self.socks5_url,
                "https": self.socks5_url,
            })
            log(f"telegram socks5 configured: {_mask_url_credentials(self.socks5_url)}")
        elif self.enabled:
            log("telegram socks5 not configured (direct connection)")

        self.base_url = f"https://api.telegram.org/bot{self.bot_token}"
        self._timeout = (TELEGRAM_CONNECT_TIMEOUT, TELEGRAM_READ_TIMEOUT)

    @property
    def enabled(self) -> bool:
        return bool(self.bot_token and self.chat_id)

    def check_socks_support(self) -> None:
        """Verify that requests can use SOCKS5 (needs PySocks)."""
        if not self.enabled or not self.socks5_url:
            return
        try:
            import socks  # noqa: F401
            version = getattr(socks, "__version__", "unknown")
            log(f"PySocks loaded: {version}")
        except ImportError:
            raise RuntimeError(
                "SOCKS5 support unavailable. "
                "Install with: pip install 'requests[socks]' PySocks"
            )

    def test_proxy(self, timeout: Optional[float] = None) -> bool:
        """
        Test SOCKS5 reachability to Telegram.
        Uses a short connect timeout first, then a full API call.
        """
        if not self.enabled:
            log("telegram notifications disabled (token or chat_id empty)")
            return True

        if not self.socks5_url:
            log("telegram proxy test skipped (no socks configured)")
            return True

        connect_to = timeout or min(20.0, TELEGRAM_CONNECT_TIMEOUT)
        try:
            # 1) Cheap connectivity check (just reach the API host)
            r = self.session.get(
                "https://api.telegram.org",
                timeout=(connect_to, 15),
            )
            log(f"telegram proxy basic test: HTTP {r.status_code}")

            # 2) Real bot API call (getMe) - proves token + proxy both work
            if self.bot_token:
                me = self.request("GET", "getMe", timeout=(connect_to, 20))
                if me and me.get("ok"):
                    username = me.get("result", {}).get("username", "?")
                    log(f"telegram bot ok: @{username}")
                    return True
                log("telegram getMe failed (token or network)")
                return False
            return True

        except requests.exceptions.ConnectTimeout:
            log(
                f"telegram proxy CONNECT TIMEOUT after {connect_to}s - "
                f"proxy may be down, slow, or blocked"
            )
            return False
        except requests.exceptions.ProxyError as exc:
            log(f"telegram proxy error: {exc}")
            return False
        except requests.exceptions.SSLError as exc:
            log(f"telegram SSL error through proxy: {exc}")
            return False
        except Exception as exc:
            log(
                f"telegram proxy test failed: "
                f"{type(exc).__name__}: {exc}"
            )
            return False

    def request(
        self,
        method: str,
        endpoint: str,
        timeout: Optional[tuple] = None,
        **kwargs,
    ) -> Optional[dict]:
        if not self.bot_token or not self.chat_id:
            return None

        url = f"{self.base_url}/{endpoint.lstrip('/')}"
        to = timeout or self._timeout

        try:
            response = self.session.request(
                method=method,
                url=url,
                timeout=to,
                **kwargs,
            )
            response.raise_for_status()
            result = response.json()
            if not result.get("ok"):
                log(f"telegram api error: {result}")
                return None
            return result
        except requests.exceptions.ConnectTimeout:
            log(f"telegram connect timeout ({to[0]}s) for {endpoint}")
        except requests.exceptions.ReadTimeout:
            log(f"telegram read timeout ({to[1]}s) for {endpoint}")
        except requests.exceptions.ProxyError as exc:
            log(f"telegram proxy error: {exc}")
        except requests.RequestException as exc:
            log(f"telegram network error: {exc}")
        except Exception as exc:
            log(f"telegram request error: {type(exc).__name__}: {exc}")
        return None

    def send_video(self, video_path: str, caption: str) -> bool:
        if not os.path.isfile(video_path):
            log(f"telegram video not found: {video_path}")
            return False

        size_mb = os.path.getsize(video_path) / (1024 * 1024)
        log(f"telegram upload start: {size_mb:.2f} MB")

        # Manual retry loop on top of urllib3 Retry for large file uploads
        last_error = None
        for attempt in range(1, TELEGRAM_MAX_RETRIES + 1):
            try:
                with open(video_path, "rb") as fp:
                    result = self.request(
                        "POST",
                        "sendVideo",
                        data={
                            "chat_id": self.chat_id,
                            "caption": caption,
                            "supports_streaming": "true",
                        },
                        files={
                            "video": (
                                os.path.basename(video_path),
                                fp,
                                "video/mp4",
                            )
                        },
                        timeout=self._timeout,
                    )

                if result is not None:
                    log(f"telegram upload success (attempt {attempt})")
                    return True

                last_error = "api returned not-ok"
            except Exception as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                log(f"telegram upload attempt {attempt} failed: {last_error}")

            if attempt < TELEGRAM_MAX_RETRIES:
                sleep_s = TELEGRAM_RETRY_BACKOFF * (2 ** (attempt - 1))
                log(f"telegram retry in {sleep_s:.1f}s ...")
                if STOP_EVENT.wait(sleep_s):
                    break

        log(f"telegram upload failed after {TELEGRAM_MAX_RETRIES} attempts: {last_error}")
        return False

    def send_photo(self, photo_path: str, caption: str) -> bool:
        """Send a small JPEG snapshot using the same retry policy."""
        if not os.path.isfile(photo_path):
            log(f"telegram snapshot not found: {photo_path}")
            return False

        last_error = None
        for attempt in range(1, TELEGRAM_MAX_RETRIES + 1):
            try:
                with open(photo_path, "rb") as fp:
                    result = self.request(
                        "POST",
                        "sendPhoto",
                        data={
                            "chat_id": self.chat_id,
                            "caption": caption,
                        },
                        files={
                            "photo": (
                                os.path.basename(photo_path),
                                fp,
                                "image/jpeg",
                            )
                        },
                        timeout=self._timeout,
                    )
                if result is not None:
                    log(f"telegram snapshot sent (attempt {attempt})")
                    return True
                last_error = "api returned not-ok"
            except Exception as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                log(
                    f"telegram snapshot attempt {attempt} failed: "
                    f"{last_error}"
                )

            if attempt < TELEGRAM_MAX_RETRIES:
                sleep_s = TELEGRAM_RETRY_BACKOFF * (2 ** (attempt - 1))
                if STOP_EVENT.wait(sleep_s):
                    break

        log(
            f"telegram snapshot failed after "
            f"{TELEGRAM_MAX_RETRIES} attempts: {last_error}"
        )
        return False


class TelegramWorker:
    def __init__(self, client: TelegramClient):
        self.client = client
        self.jobs = queue.Queue(maxsize=TELEGRAM_QUEUE_SIZE)
        self.thread = threading.Thread(
            target=self._run,
            name="telegram-worker",
            daemon=True,
        )
        self.thread.start()

    def _submit(self, kind: str, path: str, caption: str) -> bool:
        if not self.client.enabled:
            return False
        try:
            self.jobs.put_nowait((kind, path, caption))
            return True
        except queue.Full:
            log(f"telegram queue full; dropping {kind} upload")
            return False

    def submit(self, video_path: str, caption: str) -> bool:
        """Existing MP4 event path - keep the 2-argument signature."""
        return self._submit("video", video_path, caption)

    def submit_photo(self, photo_path: str, caption: str) -> bool:
        return self._submit("photo", photo_path, caption)

    def _run(self):
        while not STOP_EVENT.is_set() or not self.jobs.empty():
            try:
                kind, path, caption = self.jobs.get(timeout=0.5)
            except queue.Empty:
                continue

            try:
                if kind == "photo":
                    self.client.send_photo(path, caption)
                else:
                    self.client.send_video(path, caption)
            finally:
                try:
                    os.remove(path)
                except FileNotFoundError:
                    pass
                except OSError as exc:
                    log(f"failed to remove {kind} file: {exc}")
                self.jobs.task_done()


def _silent_remove(path: str) -> None:
    try:
        os.remove(path)
    except OSError:
        pass


def in_quiet_hours(now=None) -> bool:
    """
    True when NOTIFY_QUIET_HOURS (e.g. "23:00-07:00") covers `now`.
    Ranges crossing midnight are supported; malformed text is ignored.
    """
    if not NOTIFY_QUIET_HOURS:
        return False
    try:
        start_s, end_s = NOTIFY_QUIET_HOURS.split("-", 1)

        def to_minutes(text):
            hh, mm = text.strip().split(":")
            return (int(hh) * 60 + int(mm)) % 1440

        start, end = to_minutes(start_s), to_minutes(end_s)
    except Exception:
        return False

    if now is None:
        now = datetime.now()
    cur = now.hour * 60 + now.minute
    if start <= end:
        return start <= cur < end
    return cur >= start or cur < end


class SnapshotNotifier:
    """
    Send an instant JPEG the moment a motion event is confirmed, long
    before the MP4 exists (that one needs POST_EVENT_SECONDS + H.264).

    This is the ONE place that calls cv2.imencode(): it runs once per
    event, not once per frame, so the live path is unaffected. The JPEG
    goes into the existing Telegram worker queue, so the main loop never
    waits on the network.
    """

    def __init__(
        self,
        worker: TelegramWorker,
        publisher: Optional["MediaPublisher"] = None,
    ):
        self.worker = worker
        self.publisher = publisher
        self.last_sent = 0.0
        # One-slot queue: only the newest pending snapshot matters. The main
        # loop must never wait on JPEG encoding or an fsync here.
        self.jobs = queue.Queue(maxsize=1)
        self.thread = threading.Thread(
            target=self._run,
            name="snapshot-worker",
            daemon=True,
        )
        self.thread.start()

    def _run(self):
        while not STOP_EVENT.is_set() or not self.jobs.empty():
            try:
                job = self.jobs.get(timeout=0.5)
            except queue.Empty:
                continue

            try:
                self._encode_and_submit(job)
            except Exception as exc:
                log(
                    f"snapshot worker error: "
                    f"{type(exc).__name__}: {exc}"
                )
            finally:
                self.jobs.task_done()

    def _encode_and_submit(self, job) -> None:
        frame_copy, wall_now, event_id, brightness, box_count = job

        ok, encoded = cv2.imencode(
            ".jpg",
            frame_copy,
            [int(cv2.IMWRITE_JPEG_QUALITY), SNAPSHOT_JPEG_QUALITY],
        )
        if not ok:
            log("snapshot jpeg encode failed")
            return

        jpeg_bytes = encoded.tobytes()

        # Reuse the SAME encoded JPEG as a static CDN URL. Both the atomic
        # write (fsync) and the temp file run on THIS thread, not the loop.
        if self.publisher is not None:
            try:
                self.publisher.publish_snapshot(jpeg_bytes)
            except OSError as exc:
                log(f"publish: latest.jpg failed: {exc}")

        if not self.worker.client.enabled:
            return

        fd, path = tempfile.mkstemp(
            prefix="rtsp_snap_",
            suffix=".jpg",
        )
        try:
            with os.fdopen(fd, "wb") as fp:
                fp.write(jpeg_bytes)
        except OSError as exc:
            log(f"snapshot write failed: {exc}")
            _silent_remove(path)
            return

        caption = (
            f"PERSON {wall_now.strftime('%Y-%m-%d %H:%M:%S')} "
            f"event={event_id} boxes={box_count} "
            f"brightness={brightness:.0f}"
        )
        if not self.worker.submit_photo(path, caption):
            _silent_remove(path)
            return

        log(f"snapshot queued: event={event_id}")

    def on_event_start(
        self,
        frame,
        event_id: int,
        brightness: float,
        box_count: int,
    ) -> bool:
        """Non-blocking handoff. Safe to call on the hot live path."""
        if not SNAPSHOT_NOTIFY:
            return False

        wall_now = datetime.now()
        if in_quiet_hours(wall_now):
            return False

        mono_now = time.monotonic()
        if mono_now - self.last_sent < SNAPSHOT_MIN_INTERVAL:
            return False

        # The frame buffer is reused by the reader on the next iteration,
        # so copy it before handing it to another thread.
        try:
            frame_copy = frame.copy()
        except Exception:
            return False

        try:
            self.jobs.put_nowait(
                (frame_copy, wall_now, event_id, brightness, box_count)
            )
        except queue.Full:
            try:
                self.jobs.get_nowait()
                self.jobs.task_done()
            except queue.Empty:
                pass
            try:
                self.jobs.put_nowait(
                    (frame_copy, wall_now, event_id, brightness, box_count)
                )
            except queue.Full:
                return False

        self.last_sent = mono_now
        return True


# ============================================================
# FFmpeg helpers
# ============================================================

def ensure_dir(path_text: str) -> Path:
    path = Path(path_text)
    try:
        path.mkdir(parents=True, exist_ok=True)
        return path
    except OSError:
        fallback = Path(tempfile.gettempdir()) / path.name
        fallback.mkdir(parents=True, exist_ok=True)
        log(f"directory fallback: {fallback}")
        return fallback


def cleanup_rolling_dir(path: Path) -> None:
    for item in path.glob("seg_*.mkv"):
        try:
            item.unlink()
        except OSError:
            pass


def cleanup_stale_event_dirs(event_root: Path) -> None:
    """Remove orphaned event_* directories left behind by a prior crash."""
    max_age = max(3600.0, MAX_EVENT_SECONDS * 4.0)
    now = time.time()
    removed = 0
    try:
        entries = list(event_root.glob("event_*"))
    except OSError:
        return
    for entry in entries:
        if not entry.is_dir():
            continue
        try:
            if now - entry.stat().st_mtime > max_age:
                shutil.rmtree(entry)
                removed += 1
        except OSError:
            pass
    if removed:
        log(f"cleaned up {removed} stale event dir(s) in {event_root}")


# ============================================================
# CDN publishing: static files for nginx / CDN origin pull
# ============================================================
#
# Every file is written to a ".tmp" sibling and then os.replace()d into
# place. A CDN / nginx request therefore never sees a half-written MP4,
# playlist, JSON pointer or JPEG. This matters a lot for Range requests.

def _gzip_bytes(data: bytes) -> bytes:
    """
    Deterministic gzip (mtime=0) for nginx "gzip_static on".

    A fixed mtime keeps the output byte-identical across restarts, so the
    publish step can compare sizes instead of rewriting the file (and
    invalidating the CDN edge copy) on every launch.
    """
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=9, mtime=0) as fh:
        fh.write(data)
    return buf.getvalue()


def _atomic_write_bytes(dst: Path, data: bytes) -> None:
    tmp = dst.with_name(dst.name + ".tmp")
    try:
        with tmp.open("wb") as fp:
            fp.write(data)
            fp.flush()
            os.fsync(fp.fileno())
        os.replace(tmp, dst)
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass


def _atomic_copy_file(src: str, dst: Path) -> None:
    tmp = dst.with_name(dst.name + ".tmp")
    try:
        shutil.copyfile(src, tmp)
        os.replace(tmp, dst)
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass


def _atomic_link_or_copy(src: Path, dst: Path) -> None:
    """Atomically expose an immutable file at dst via hardlink, or copy."""
    tmp = dst.with_name(dst.name + ".tmp")
    try:
        try:
            tmp.unlink()
        except OSError:
            pass
        try:
            os.link(src, tmp)
        except OSError:
            shutil.copyfile(src, tmp)
        os.replace(tmp, dst)
    finally:
        try:
            tmp.unlink()
        except OSError:
            pass


PLAYER_MARKER = "hls-debug-player-v8"

PLAYER_PAGE = r"""<!doctype html>
<html lang="en" data-theme="dark">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>RTSP Monitor - Live Console</title>
<style>
:root{
  --bg:#060a13; --ink:#e9effc; --muted:#8794b0; --dim:#5d6b8a;
  --panel:rgba(17,25,43,.74); --panel2:rgba(11,18,32,.90);
  --line:rgba(125,165,255,.15); --line2:rgba(125,165,255,.28);
  --accent:#628cff; --accent2:#26d3ee; --good:#3ce6a2;
  --warn:#ffc857; --bad:#ff6070; --glow:rgba(98,140,255,.34);
  --shadow:0 18px 46px rgba(0,0,0,.46);
}
html[data-theme="light"]{
  --bg:#eaf0fb; --ink:#16203a; --muted:#5c6c8c; --dim:#8492ac;
  --panel:rgba(255,255,255,.80); --panel2:rgba(255,255,255,.94);
  --line:rgba(35,70,140,.14); --line2:rgba(35,70,140,.26);
  --accent:#315fe0; --accent2:#0a9fbe; --good:#0d9b68;
  --warn:#b8790a; --bad:#d8394a; --glow:rgba(49,95,224,.20);
  --shadow:0 18px 46px rgba(30,55,110,.16);
}
*{box-sizing:border-box}
html,body{min-height:100%}
body{
  margin:0;background:var(--bg);color:var(--ink);
  font:14px/1.55 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;
  transition:background .35s,color .35s;overflow-x:hidden;
}
/* ---------- animated ambient background ---------- */
.aurora{position:fixed;inset:-25%;z-index:-2;pointer-events:none;filter:blur(70px);opacity:.85;transition:opacity .4s}
html[data-theme="light"] .aurora{opacity:.34}
.aurora i{position:absolute;display:block;border-radius:50%;mix-blend-mode:screen}
.aurora i:nth-child(1){width:48vw;height:48vw;left:2%;top:0;background:radial-gradient(circle,rgba(70,105,255,.58),transparent 70%);animation:drift1 24s ease-in-out infinite alternate}
.aurora i:nth-child(2){width:42vw;height:42vw;right:0;top:22%;background:radial-gradient(circle,rgba(20,210,225,.42),transparent 70%);animation:drift2 29s ease-in-out infinite alternate}
.aurora i:nth-child(3){width:36vw;height:36vw;left:34%;bottom:-6%;background:radial-gradient(circle,rgba(150,80,255,.34),transparent 70%);animation:drift3 33s ease-in-out infinite alternate}
@keyframes drift1{to{transform:translate(14vw,9vh) scale(1.2)}}
@keyframes drift2{to{transform:translate(-13vw,-8vh) scale(.85)}}
@keyframes drift3{to{transform:translate(9vw,-12vh) scale(1.15)}}
.grid{position:fixed;inset:0;z-index:-1;pointer-events:none;
  background-image:linear-gradient(rgba(255,255,255,.032) 1px,transparent 1px),linear-gradient(90deg,rgba(255,255,255,.032) 1px,transparent 1px);
  background-size:46px 46px;
  -webkit-mask-image:linear-gradient(to bottom,rgba(0,0,0,.95),transparent 88%);
  mask-image:linear-gradient(to bottom,rgba(0,0,0,.95),transparent 88%)}
html[data-theme="light"] .grid{background-image:linear-gradient(rgba(30,70,140,.055) 1px,transparent 1px),linear-gradient(90deg,rgba(30,70,140,.055) 1px,transparent 1px)}
/* ---------- shell ---------- */
.wrap{max-width:1300px;margin:0 auto;padding:26px 22px 40px}
.panel{background:var(--panel);border:1px solid var(--line);border-radius:18px;
  box-shadow:var(--shadow);-webkit-backdrop-filter:blur(14px);backdrop-filter:blur(14px);
  position:relative}
.panel::before{content:'';position:absolute;left:18px;right:18px;top:0;height:1px;pointer-events:none;
  background:linear-gradient(90deg,transparent,rgba(125,165,255,.42),transparent)}
.top{display:flex;align-items:center;gap:16px;padding:14px 20px;margin-bottom:18px;flex-wrap:wrap;
  animation:rise .6s both}
.brand{display:flex;align-items:center;gap:12px;margin-right:auto}
.logo{width:40px;height:40px;border-radius:12px;position:relative;flex:none;
  background:linear-gradient(145deg,var(--accent),var(--accent2));box-shadow:0 6px 22px var(--glow)}
.logo::before{content:'';position:absolute;inset:9px;border:2px solid rgba(255,255,255,.92);border-radius:50%}
.logo::after{content:'';position:absolute;left:50%;top:50%;width:6px;height:6px;margin:-3px;border-radius:50%;background:#fff;animation:blip 2.2s infinite}
@keyframes blip{0%,100%{box-shadow:0 0 0 0 rgba(255,255,255,.7)}60%{box-shadow:0 0 0 9px rgba(255,255,255,0)}}
.brand h1{margin:0;font-size:17px;letter-spacing:.02em;font-weight:650}
.brand p{margin:1px 0 0;font-size:11px;color:var(--muted);letter-spacing:.12em;text-transform:uppercase}
.live-badge{display:inline-flex;align-items:center;gap:8px;padding:6px 12px;border-radius:999px;
  border:1px solid rgba(255,96,112,.4);background:rgba(255,96,112,.10);color:var(--bad);
  font:700 11px/1 ui-monospace,monospace;letter-spacing:.16em}
.dot{width:8px;height:8px;border-radius:50%;background:var(--bad);animation:pulse 1.8s infinite}
@keyframes pulse{0%{box-shadow:0 0 0 0 rgba(255,96,112,.6)}70%{box-shadow:0 0 0 11px rgba(255,96,112,0)}100%{box-shadow:0 0 0 0 rgba(255,96,112,0)}}
.clock{font:600 13px/1 ui-monospace,monospace;color:var(--muted);letter-spacing:.08em;min-width:76px;text-align:right}
.btn{border:1px solid var(--line);background:var(--panel2);color:var(--ink);border-radius:10px;
  padding:8px 12px;font:600 11px/1 system-ui,sans-serif;letter-spacing:.05em;cursor:pointer;
  transition:transform .18s,border-color .18s,box-shadow .18s,background .18s;white-space:nowrap}
.btn:hover{transform:translateY(-2px);border-color:var(--accent);box-shadow:0 7px 20px var(--glow)}
.btn:active{transform:translateY(0)}
.tools{display:flex;gap:8px;flex-wrap:wrap}
/* ---------- layout ---------- */
.main{display:grid;grid-template-columns:minmax(0,1fr) 316px;gap:18px;align-items:start}
@media(max-width:940px){.main{grid-template-columns:1fr}}
.card{padding:16px 18px 18px}
.card + .card{margin-top:18px}
.hd{display:flex;align-items:center;gap:10px;margin-bottom:14px}
.hd h2{margin:0;font-size:12px;letter-spacing:.16em;text-transform:uppercase;color:var(--muted);font-weight:700}
.hd .sp{flex:1}
.chip{padding:4px 10px;border-radius:999px;font:700 10px/1 ui-monospace,monospace;letter-spacing:.1em;
  border:1px solid var(--line2);background:rgba(125,165,255,.10);color:var(--muted);transition:.25s}
.chip.good{color:var(--good);border-color:rgba(60,230,162,.42);background:rgba(60,230,162,.12)}
.chip.bad{color:var(--bad);border-color:rgba(255,96,112,.42);background:rgba(255,96,112,.12)}
.chip.warn{color:var(--warn);border-color:rgba(255,200,87,.42);background:rgba(255,200,87,.12)}
/* ---------- video screen ---------- */
.screen{position:relative;aspect-ratio:16/9;background:#04070d;border-radius:14px;overflow:hidden;
  border:1px solid var(--line2);box-shadow:inset 0 0 60px rgba(0,0,0,.7),0 0 0 1px rgba(0,0,0,.3)}
.screen video{width:100%;height:100%;object-fit:contain;display:block;background:#04070d}
.corner{position:absolute;width:24px;height:24px;pointer-events:none;z-index:3;opacity:.85;
  border-color:var(--accent2);border-style:solid;border-width:0;filter:drop-shadow(0 0 5px var(--accent2))}
.corner.tl{left:12px;top:12px;border-left-width:2px;border-top-width:2px}
.corner.tr{right:12px;top:12px;border-right-width:2px;border-top-width:2px}
.corner.bl{left:12px;bottom:12px;border-left-width:2px;border-bottom-width:2px}
.corner.br{right:12px;bottom:12px;border-right-width:2px;border-bottom-width:2px}
.scan{position:absolute;left:0;right:0;top:-14%;height:14%;pointer-events:none;z-index:2;
  background:linear-gradient(to bottom,transparent,rgba(90,190,255,.13),transparent);animation:scan 7s linear infinite}
@keyframes scan{to{top:112%}}
.hud{position:absolute;left:0;right:0;top:0;z-index:3;display:flex;align-items:center;gap:10px;
  padding:14px 18px;font:700 11px/1 ui-monospace,monospace;letter-spacing:.12em;
  text-shadow:0 1px 7px rgba(0,0,0,.95);
  background:linear-gradient(to bottom,rgba(0,0,0,.68),transparent);pointer-events:none}
.hud .tag{display:inline-flex;align-items:center;gap:7px;color:#fff}
.hud .tag i{width:7px;height:7px;border-radius:50%;background:var(--bad);animation:pulse 1.8s infinite}
.hud .r{margin-left:auto;color:rgba(255,255,255,.82)}
.hud .rec{color:#fff;opacity:.8}
.spinner{position:absolute;inset:0;z-index:4;display:grid;place-items:center;pointer-events:none;
  background:rgba(4,7,13,.55);transition:opacity .5s}
.spinner.hide{opacity:0}
.spinner b{width:46px;height:46px;border-radius:50%;border:2px solid rgba(255,255,255,.16);
  border-top-color:var(--accent2);animation:spin 1s linear infinite}
.spinner span{position:absolute;margin-top:82px;font:600 10px/1 ui-monospace,monospace;letter-spacing:.18em;color:rgba(255,255,255,.7)}
@keyframes spin{to{transform:rotate(360deg)}}
.screen.flash{animation:flash .5s ease-out}
@keyframes flash{0%{box-shadow:0 0 0 0 rgba(60,230,162,.55),0 0 44px rgba(60,230,162,.55),inset 0 0 60px rgba(0,0,0,.7)}
                 100%{box-shadow:0 0 0 14px rgba(60,230,162,0),0 0 0 rgba(60,230,162,0),inset 0 0 60px rgba(0,0,0,.7)}}
.under{display:flex;align-items:center;gap:12px;margin-top:12px;flex-wrap:wrap;font-size:11px;color:var(--muted)}
.under a{color:var(--accent2);text-decoration:none;border-bottom:1px dashed currentColor}
.under a:hover{color:var(--accent)}
.bar{position:relative;height:6px;border-radius:99px;background:rgba(125,165,255,.13);overflow:hidden;flex:1;min-width:120px}
.bar>i{display:block;height:100%;width:0%;border-radius:99px;position:relative;overflow:hidden;
  background:linear-gradient(90deg,var(--accent),var(--accent2));transition:width .6s ease}
.bar>i::after{content:'';position:absolute;inset:0;
  background:linear-gradient(90deg,transparent,rgba(255,255,255,.5),transparent);animation:shimmer 1.7s linear infinite}
@keyframes shimmer{from{transform:translateX(-100%)}to{transform:translateX(100%)}}
/* ---------- telemetry ---------- */
.stats{display:grid;grid-template-columns:1fr 1fr;gap:10px}
.stat{padding:12px 13px;border:1px solid var(--line);border-radius:13px;background:var(--panel2);
  position:relative;overflow:hidden;animation:rise .6s both;
  transition:transform .2s,border-color .2s,box-shadow .2s}
.stat:hover{transform:translateY(-3px);border-color:var(--line2);box-shadow:0 10px 26px var(--glow)}
.stat:nth-child(1){animation-delay:.05s}.stat:nth-child(2){animation-delay:.12s}
.stat:nth-child(3){animation-delay:.19s}.stat:nth-child(4){animation-delay:.26s}
.stat::before{content:'';position:absolute;left:0;top:0;bottom:0;width:2px;background:linear-gradient(var(--accent),var(--accent2))}
.stat .k{font:700 9px/1 ui-monospace,monospace;letter-spacing:.14em;color:var(--dim);text-transform:uppercase}
.stat .v{margin-top:7px;font:700 20px/1 ui-monospace,monospace;letter-spacing:-.02em;color:var(--ink);
  font-variant-numeric:tabular-nums}
.stat .v small{font-size:11px;font-weight:500;color:var(--muted);margin-left:3px}
.heart{display:flex;align-items:flex-end;gap:3px;height:26px;margin-top:14px}
.heart i{flex:1;height:35%;border-radius:2px;background:linear-gradient(var(--accent),var(--accent2));
  opacity:.8;animation:beat 1.15s ease-in-out infinite}
.heart i:nth-child(2){animation-delay:.10s}.heart i:nth-child(3){animation-delay:.20s}
.heart i:nth-child(4){animation-delay:.30s}.heart i:nth-child(5){animation-delay:.40s}
.heart i:nth-child(6){animation-delay:.50s}.heart i:nth-child(7){animation-delay:.60s}
.heart i:nth-child(8){animation-delay:.70s}.heart i:nth-child(9){animation-delay:.80s}
.heart i:nth-child(10){animation-delay:.90s}.heart i:nth-child(11){animation-delay:1.00s}
.heart i:nth-child(12){animation-delay:1.10s}
.heart.off i{background:var(--dim);opacity:.28;animation:none;height:18%}
.heart.bad i{background:var(--bad)}
@keyframes beat{0%,100%{height:22%}50%{height:100%}}
.mini-links{display:flex;flex-wrap:wrap;gap:7px;margin-top:12px}
.mini-links a{font:600 10px/1 ui-monospace,monospace;letter-spacing:.06em;text-decoration:none;
  color:var(--accent2);padding:7px 9px;border:1px solid var(--line);border-radius:8px;background:var(--panel2);transition:.18s}
.mini-links a:hover{transform:translateY(-2px);border-color:var(--accent);box-shadow:0 6px 16px var(--glow)}
.vodwrap{position:relative;border-radius:10px;overflow:hidden}
#vod{width:100%;border-radius:10px;background:#04070d;display:block;max-height:190px}
.vod-empty{position:absolute;inset:0;display:grid;place-content:center;text-align:center;pointer-events:none;
  font:700 10px/1 ui-monospace,monospace;letter-spacing:.14em;color:var(--dim);
  background:linear-gradient(145deg,#080d18,#101a2c);transition:opacity .45s}
.vod-empty span{display:block;width:32px;height:32px;margin:0 auto 12px;border-radius:50%;
  border:1px dashed var(--line2);animation:spin 9s linear infinite}
.vod-empty.hide{opacity:0}
/* ---------- log ---------- */
.logcard{margin-top:18px;padding:0;overflow:hidden;animation:rise .6s .3s both}
.loghd{display:flex;align-items:center;gap:9px;padding:13px 18px;border-bottom:1px solid var(--line)}
.loghd h2{margin:0;font-size:12px;letter-spacing:.16em;text-transform:uppercase;color:var(--muted);font-weight:700}
.loghd .sp{flex:1}
.leds{display:flex;gap:6px;margin-right:6px}
.leds i{width:9px;height:9px;border-radius:50%;display:block}
.leds i:nth-child(1){background:#ff5f57}.leds i:nth-child(2){background:#febc2e}.leds i:nth-child(3){background:#28c840}
#log{height:232px;overflow:auto;padding:12px 18px 16px;
  font:12px/1.65 ui-monospace,SFMono-Regular,Consolas,monospace;background:var(--panel2)}
#log::-webkit-scrollbar{width:8px}#log::-webkit-scrollbar-thumb{background:var(--line2);border-radius:9px}
#log::after{content:'_';display:inline-block;color:var(--accent2);font-weight:700;animation:caret 1s steps(1) infinite}
@keyframes caret{50%{opacity:0}}
.line{display:flex;gap:10px;padding:2px 8px;border-left:2px solid transparent;animation:slidein .3s both}
.line .ts{color:var(--dim);flex:none}.line .tg{flex:none;width:44px;color:var(--accent2);font-weight:700}
.line .tx{word-break:break-word;color:var(--muted)}
.line.OK .tg,.line.OK .tx{color:var(--good)}
.line.ERR{background:rgba(255,96,112,.07);border-left-color:var(--bad)}
.line.ERR .tg,.line.ERR .tx{color:var(--bad)}
.line.WARN .tg,.line.WARN .tx{color:var(--warn)}
@keyframes slidein{from{opacity:0;transform:translateX(-10px)}to{opacity:1;transform:none}}
@keyframes rise{from{opacity:0;transform:translateY(16px)}to{opacity:1;transform:none}}
.foot{text-align:center;margin-top:20px;font:600 10px/1 ui-monospace,monospace;
  letter-spacing:.14em;color:var(--dim);text-transform:uppercase}
.toast{position:fixed;right:24px;bottom:24px;z-index:99;padding:12px 18px;border-radius:12px;
  border:1px solid var(--line2);background:var(--panel2);color:var(--ink);font-weight:600;font-size:12px;
  box-shadow:var(--shadow);opacity:0;transform:translateY(14px) scale(.96);pointer-events:none;
  transition:opacity .28s,transform .28s}
.toast.show{opacity:1;transform:none}
.toast.good{border-color:rgba(60,230,162,.5)}.toast.bad{border-color:rgba(255,96,112,.5)}
html[data-theme="light"] .stat .k,html[data-theme="light"] .foot{color:#5a6b8c}
html[data-theme="light"] #log .line .tx{color:#33415e}
html[data-theme="light"] #log .line .ts{color:#6a7a98}
html[data-theme="light"] #log .line .tg{color:#08788f}
html[data-theme="light"] .line.OK .tg,html[data-theme="light"] .line.OK .tx{color:#0a7d54}
html[data-theme="light"] .vod-empty{color:#a3b4d2}
@media(prefers-reduced-motion:reduce){*{animation-duration:.001s!important;transition-duration:.001s!important}}
</style>
</head>
<body>
<div class="aurora"><i></i><i></i><i></i></div>
<div class="grid"></div>

<div class="wrap">
  <header class="top panel">
    <div class="brand">
      <div class="logo"></div>
      <div>
        <h1>RTSP Monitor <span style="color:var(--accent2)">/ Live Console</span></h1>
        <p>hls-debug-player-v8 &middot; zero external requests</p>
      </div>
    </div>
    <span class="live-badge"><i class="dot"></i> LIVE</span>
    <span class="clock" id="clock">--:--:--</span>
    <div class="tools">
      <button class="btn" id="themeBtn" title="Toggle theme">THEME</button>
      <button class="btn" id="snapBtn" title="Save current frame as PNG">SNAPSHOT</button>
      <button class="btn" id="fsBtn" title="Fullscreen video">FULLSCREEN</button>
    </div>
  </header>

  <div class="main">
    <section class="panel card">
      <div class="hd"><h2>Live stream</h2><span class="sp"></span><span class="chip" id="stateChip">INIT</span></div>
      <div class="screen" id="screen">
        <video id="live" controls autoplay muted playsinline></video>
        <span class="corner tl"></span><span class="corner tr"></span>
        <span class="corner bl"></span><span class="corner br"></span>
        <div class="scan"></div>
        <div class="hud"><span class="tag"><i></i> LIVE</span><span class="rec" id="hudClock">00:00:00</span><span class="r" id="hudRes">---- x ----</span></div>
        <div class="spinner" id="spinner"><b></b><span>WAITING FOR STREAM</span></div>
      </div>
      <div class="under">
        <span>PLAYLIST</span><a href="hls/stream.m3u8" target="_blank" rel="noopener">hls/stream.m3u8</a>
        <span class="sp" style="flex:1"></span><span>BUFFER</span>
        <span class="bar"><i id="barFill"></i></span>
      </div>
    </section>

    <aside>
      <div class="panel card">
        <div class="hd"><h2>Telemetry</h2><span class="sp"></span><span class="chip" id="rateChip">-- FPS</span></div>
        <div class="stats">
          <div class="stat"><div class="k">Resolution</div><div class="v" id="sRes">--</div></div>
          <div class="stat"><div class="k">Buffer</div><div class="v" id="sBuf">0.0<small>s</small></div></div>
          <div class="stat"><div class="k">Latency</div><div class="v" id="sLat">--<small>s</small></div></div>
          <div class="stat"><div class="k">Segments</div><div class="v" id="sSeg">0</div></div>
        </div>
        <div class="heart off" id="heart">
          <i></i><i></i><i></i><i></i><i></i><i></i><i></i><i></i><i></i><i></i><i></i><i></i>
        </div>
      </div>

      <div class="panel card">
        <div class="hd"><h2>Latest motion event</h2></div>
        <div class="vodwrap">
          <video id="vod" controls playsinline></video>
          <div class="vod-empty" id="vodEmpty"><span></span>NO EVENT RECORDED YET</div>
        </div>
        <div class="mini-links">
          <a href="stream.mp4">stream.mp4</a><a href="latest.json">latest.json</a>
          <a href="latest.jpg">latest.jpg</a><a href="hls.min.js">hls.min.js</a>
        </div>
      </div>
    </aside>
  </div>

  <section class="panel logcard">
    <div class="loghd">
      <div class="leds"><i></i><i></i><i></i></div>
      <h2>Diagnostics</h2><span class="sp"></span>
      <button class="btn" id="copyBtn">COPY</button>
      <button class="btn" id="clearBtn">CLEAR</button>
    </div>
    <div id="log"></div>
  </section>

  <div class="foot">RTSP Monitor &middot; HLS over CDN origin &middot; local-only assets</div>
</div>
<div class="toast" id="toast"></div>

<script>
(function(){
'use strict';
function $(id){return document.getElementById(id);}
var out=$('log'), raw=[];
function pad(n){return n<10?'0'+n:''+n;}
function stamp(){var d=new Date();return pad(d.getHours())+':'+pad(d.getMinutes())+':'+pad(d.getSeconds());}
function esc(s){return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;');}
function say(s,tag){
  var t=stamp(), tg=tag||'INFO';
  raw.push(t+' ['+tg+'] '+s);
  var d=document.createElement('div');
  d.className='line '+(tg==='ERR'?'ERR':tg==='OK'?'OK':tg==='WARN'?'WARN':'');
  d.innerHTML='<span class="ts">'+t+'</span><span class="tg">'+tg+'</span><span class="tx">'+esc(s)+'</span>';
  out.appendChild(d);
  while(out.childElementCount>200){out.removeChild(out.firstChild);}
  out.scrollTop=out.scrollHeight;
}
function ok(s){say(s,'OK');}
function fail(s){say(s,'ERR');}
var toastTimer;
function toast(msg,kind){
  var t=$('toast');t.textContent=msg;t.className='toast show '+(kind||'');
  clearTimeout(toastTimer);toastTimer=setTimeout(function(){t.className='toast';},2300);
}
function setState(txt,kind){
  var c=$('stateChip');c.textContent=txt;c.className='chip '+(kind||'');
  var h=$('heart');
  h.className='heart '+(kind==='good'?'':kind==='bad'?'bad':'off');
}

/* ---- CSP self-diagnosis -------------------------------------------
   hls.js attaches MediaSource by assigning video.src = "blob:...".
   A CSP with only "default-src 'self'" (no media-src) blocks that, so
   sourceopen never fires and NOT A SINGLE .ts request is ever made.
   Listen for the browser's own violation event so the page explains the
   real cause instead of silently stalling at "attaching media". */
var cspBlocked=false;
document.addEventListener('securitypolicyviolation',function(e){
  var uri=String(e.blockedURI||''), dir=String(e.violatedDirective||'');
  fail('CSP BLOCKED '+dir+' -> '+uri);
  if(/blob:/i.test(uri)||/media-src|default-src/i.test(dir)){
    fail("FIX: add media-src 'self' blob: + worker-src 'self' blob: + connect-src 'self' to your Content-Security-Policy header. Without blob: media, hls.js can NEVER request a .ts");
    setState('CSP BLOCKED','bad');
    toast('CSP blocked blob: media','bad');
    cspBlocked=true;
  }
});

/* ---- clock + telemetry ---- */
var hlsRef=null, segCount=0, lastFrames=0, lastAt=0;
function tick(){
  var d=new Date(), t=pad(d.getHours())+':'+pad(d.getMinutes())+':'+pad(d.getSeconds());
  $('clock').textContent=t;$('hudClock').textContent=t;
  var v=$('live');
  if(v.videoWidth){
    $('sRes').textContent=v.videoWidth+' x '+v.videoHeight;
    $('hudRes').textContent=v.videoWidth+' x '+v.videoHeight+'  |  '+t;
  }
  try{
    var q=v.getVideoPlaybackQuality?v.getVideoPlaybackQuality():null;
    if(q&&lastAt){
      var f=q.totalVideoFrames-lastFrames, dt=(performance.now()-lastAt)/1000;
      if(dt>0.4){$('rateChip').textContent=Math.max(0,Math.round(f/dt))+' FPS';}
    }
    if(q){lastFrames=q.totalVideoFrames;lastAt=performance.now();}
  }catch(e){}
  try{
    if(v.buffered&&v.buffered.length){
      var b=Math.max(0,v.buffered.end(v.buffered.length-1)-v.currentTime);
      $('sBuf').innerHTML=b.toFixed(1)+'<small>s</small>';
      $('barFill').style.width=Math.min(100,b/10*100).toFixed(1)+'%';
    }
  }catch(e){}
  try{
    if(hlsRef&&typeof hlsRef.latency==='number'&&isFinite(hlsRef.latency)){
      $('sLat').innerHTML=hlsRef.latency.toFixed(1)+'<small>s</small>';
    }
  }catch(e){}
  $('sSeg').textContent=String(segCount);
}
setInterval(tick,1000);tick();

/* ---- toolbar ---- */
function setTheme(t){
  document.documentElement.setAttribute('data-theme',t);
  try{localStorage.setItem('rtsp_theme',t);}catch(e){}
  $('themeBtn').textContent=(t==='dark'?'LIGHT':'DARK')+' MODE';
}
try{setTheme(localStorage.getItem('rtsp_theme')||'dark');}catch(e){setTheme('dark');}
$('themeBtn').onclick=function(){
  var n=document.documentElement.getAttribute('data-theme')==='dark'?'light':'dark';
  setTheme(n);toast('Theme: '+n,'good');say('theme switched to '+n);
};
$('fsBtn').onclick=function(){
  var s=$('screen');
  if(document.fullscreenElement){document.exitFullscreen();return;}
  if(s.requestFullscreen){var p=s.requestFullscreen();if(p&&p.catch){p.catch(function(){});}}
  else{fail('fullscreen not supported by this browser');}
};
$('snapBtn').onclick=function(){
  var v=$('live');
  if(!v.videoWidth){toast('No video frame yet','bad');fail('snapshot: no decoded frame');return;}
  try{
    var c=document.createElement('canvas');c.width=v.videoWidth;c.height=v.videoHeight;
    c.getContext('2d').drawImage(v,0,0,c.width,c.height);
    var a=document.createElement('a');a.download='snapshot_'+Date.now()+'.png';
    a.href=c.toDataURL('image/png');a.click();
    ok('snapshot saved '+c.width+'x'+c.height);toast('Snapshot saved','good');
  }catch(e){fail('snapshot failed: '+e);toast('Snapshot blocked','bad');}
};
$('clearBtn').onclick=function(){out.innerHTML='';raw=[];say('log cleared');};
$('copyBtn').onclick=function(){
  var txt=raw.join('\n');
  try{
    if(navigator.clipboard&&navigator.clipboard.writeText){
      navigator.clipboard.writeText(txt).then(function(){toast('Log copied','good');},function(){fail('clipboard blocked');});
    }else{fail('clipboard API unavailable (needs HTTPS or localhost)');}
  }catch(e){fail('clipboard failed: '+e);}
};

/* ---- LOCAL ONLY. This page must NEVER contact the public internet. ---- */
var video=$('live');
var LOCAL_JS='./hls.min.js';
var candidates=['hls/stream.m3u8','stream.m3u8'];
var nativeSupport='';
var lastFragAt=Date.now();
var rebuildTimer=null, rebuildCount=0;
var isVodPlaylist=false;
var MAX_LOCAL_TRIES=6;
var NO_FRAG_REBUILD_MS=12000;

function flash(){var s=$('screen');s.classList.remove('flash');void s.offsetWidth;s.classList.add('flash');}
function hideSpinner(){$('spinner').classList.add('hide');}

/* Retry the SAME local URL; there is deliberately no CDN fallback.
   EdgeOne truncates a single response at ~150KB / ~13s (verified: bytes
   0-65535 and 65536-131071 return 206, but a 476KB range resets at ~148KB).
   So try a whole-file <script> first; if it stalls or the returned JS is
   truncated (window.Hls missing), fall back to fetching the file in 64KB
   Range chunks which each complete, then run it inline. */
var booted=false;
var CHUNK_SIZE=64*1024;
function bootPlayer(){
  if(booted){return;}
  booted=true;
  boot();
}
function loadLocalHls(attempt){
  if(window.Hls){ok('hls.js ready');bootPlayer();return;}
  if(attempt>=MAX_LOCAL_TRIES){
    fail('hls.min.js unreachable after '+MAX_LOCAL_TRIES+' LOCAL attempts; NO external CDN will be tried');
    fail('fix: copy hls.min.js next to rtsp_monitor.py on the SCRIPT host, restart it, then hard-refresh');
    setState('NO PLAYER','bad');toast('hls.min.js missing','bad');
    return;
  }
  var wait=attempt===0?0:Math.min(5000,600*Math.pow(2,attempt-1));
  setTimeout(function(){
    say('loading hls.js (attempt '+(attempt+1)+'/'+MAX_LOCAL_TRIES+'): '+LOCAL_JS);
    var wholeFailed=false, timer=null;
    function giveUpWhole(reason){
      if(wholeFailed){return;}
      wholeFailed=true;
      if(timer){clearTimeout(timer);timer=null;}
      say('whole-file load '+reason+' -> chunked range fetch','WARN');
      loadChunked(0);
    }
    var s=document.createElement('script');
    s.src=LOCAL_JS+(attempt?'?retry='+attempt+'&t='+Date.now():'');
    timer=setTimeout(function(){giveUpWhole('timed out (10s, likely truncated by CDN)');},10000);
    s.onload=function(){
      if(wholeFailed){return;}
      if(timer){clearTimeout(timer);timer=null;}
      if(window.Hls){ok('hls.js loaded (whole file)');bootPlayer();}
      else{giveUpWhole('loaded but window.Hls undefined (truncated/corrupt)');}
    };
    s.onerror=function(){giveUpWhole('request failed (no status, likely (failed) 0 bytes)');};
    document.head.appendChild(s);
  },wait);
}
/* Fetch hls.min.js in 64KB Range chunks (each completes on EdgeOne),
   concatenate, then execute inline. CSP allows inline scripts
   (script-src 'self' 'unsafe-inline'), so textContent execution works. */
function loadChunked(badTries){
  badTries=badTries||0;
  say('chunked load: fetching hls.min.js in '+(CHUNK_SIZE/1024)+'KB ranges');
  fetch(LOCAL_JS,{method:'GET',headers:{'Range':'bytes=0-0'},cache:'no-store'})
    .then(function(r){
      if(r.status!==206){throw new Error('no range support (status '+r.status+')');}
      var cr=r.headers.get('content-range')||'';
      var m=cr.match(/\/(\d+)\s*$/);
      var total=m?parseInt(m[1],10):0;
      if(!total){throw new Error('no total size in content-range: '+cr);}
      say('chunked load: total='+total+' bytes in '+Math.ceil(total/CHUNK_SIZE)+' parts');
      var bufs=[], got=0;
      function next(start){
        if(start>=total){assemble();return;}
        var end=Math.min(start+CHUNK_SIZE-1,total-1);
        fetch(LOCAL_JS,{headers:{'Range':'bytes='+start+'-'+end},cache:'no-store'})
          .then(function(rr){return rr.arrayBuffer();})
          .then(function(ab){
            var u=new Uint8Array(ab);
            bufs.push(u);got+=u.length;
            if(u.length<CHUNK_SIZE||got>=total){assemble();}
            else{next(start+CHUNK_SIZE);}
          })
          .catch(function(e){chunkFail('range fetch error: '+e);});
      }
      function assemble(){
        try{
          var all=new Uint8Array(total),p=0,i;
          for(i=0;i<bufs.length;i++){all.set(bufs[i],p);p+=bufs[i].length;}
          var code=new TextDecoder('utf-8').decode(all);
          var sc=document.createElement('script');
          sc.textContent=code;
          document.head.appendChild(sc);
          if(window.Hls){ok('hls.js loaded (chunked, '+bufs.length+' parts)');bootPlayer();}
          else{chunkFail('assembled but window.Hls undefined (still truncated)');}
        }catch(e){chunkFail('assemble error: '+e);}
      }
      next(0);
    })
    .catch(function(e){chunkFail('range head error: '+e);});
  function chunkFail(msg){
    say('chunked load FAILED: '+msg,'WARN');
    if(badTries<MAX_LOCAL_TRIES){
      say('retrying chunked load (round '+(badTries+1)+')','WARN');
      setTimeout(function(){loadChunked(badTries+1);},1500);
    }else{
      fail('hls.min.js could not be loaded even chunked; check origin reachability');
      setState('NO PLAYER','bad');
    }
  }
}

/* One pass over the candidate paths. cb(null) means "not ready YET". */
function probeOnce(i,cb){
  if(i>=candidates.length){cb(null);return;}
  var url=candidates[i];
  fetch(url,{cache:'no-store'}).then(function(r){
    if(!r.ok){say('GET '+url+' -> HTTP '+r.status);return probeOnce(i+1,cb);}
    return r.text().then(function(txt){
      var segs=txt.split('\n').filter(function(l){return /\.ts\s*$/.test(l.trim());});
      say('GET '+url+' -> HTTP '+r.status+'  bytes='+txt.length+'  segments='+segs.length);
      if(!segs.length){return probeOnce(i+1,cb);}
      cb({url:url,segs:segs});
    });
  }).catch(function(e){
    say('GET '+url+' failed: '+e,'WARN');return probeOnce(i+1,cb);
  });
}

/* A transient 404 while FFmpeg is warming up must NOT kill playback. */
function findPlaylist(cb,attempt){
  attempt=attempt||0;
  setState(attempt?'WAITING '+attempt:'DETECTING','warn');
  probeOnce(0,function(res){
    if(res){
      ok('playlist ready: '+res.url+'  segments='+res.segs.length);
      var base=res.url.slice(0,res.url.lastIndexOf('/')+1);
      var segUrl=base+res.segs[res.segs.length-1].trim();
      fetch(segUrl,{method:'HEAD',cache:'no-store'}).then(function(sr){
        if(sr.ok){ok('segment reachable: '+segUrl.split('/').pop()+' -> HTTP '+sr.status);}
        else{fail('segment UNREACHABLE: '+segUrl.split('/').pop()+' -> HTTP '+sr.status);}
      }).catch(function(e){fail('segment HEAD failed: '+e);});
      cb(res.url);return;
    }
    if(attempt===0||attempt%5===0){
      say('no usable playlist yet (attempt '+(attempt+1)+'); FFmpeg may still be cutting the first segment','WARN');
    }
    setTimeout(function(){findPlaylist(cb,attempt+1);},Math.min(3000,500+attempt*250));
  });
}

function scheduleRebuild(ms){
  if(rebuildTimer||cspBlocked){return;}
  rebuildCount++;
  setState('RECONNECTING','warn');
  rebuildTimer=setTimeout(function(){
    rebuildTimer=null;
    say('rebuilding player (round '+rebuildCount+')','WARN');
    try{if(hlsRef){hlsRef.destroy();}}catch(e){}
    hlsRef=null;
    isVodPlaylist=false;
    lastFragAt=Date.now();
    findPlaylist(function(u){startPlayer(u);},0);
  },ms||1200);
}

function startPlayer(url){
  var canMSE=!!(window.Hls&&Hls.isSupported());
  if(!canMSE&&nativeSupport){
    ok('hls.js unavailable -> falling back to native HLS');setState('NATIVE HLS','good');
    video.src=url;hideSpinner();return;
  }
  if(!window.Hls){fail('hls.js MISSING -> no src, browser will never request a .ts');setState('NO PLAYER','bad');return;}
  if(!Hls.isSupported()){fail('Hls.isSupported() is false (MSE unavailable)');setState('MSE UNAVAILABLE','bad');return;}

  try{if(hlsRef){hlsRef.destroy();}}catch(e){}
  /* Stay 2 x 1s segments behind the live edge: one segment may still be
     being encoded / propagating to the CDN edge, the other is safety
     against a single edge MISS. This used to be 3 x 2s (~6-8s latency).
     lowLatencyMode + a higher catch-up rate keep the gap from growing. */
  var h=new Hls({
    lowLatencyMode:true,
    liveSyncDurationCount:2,
    maxLiveSyncPlaybackRate:1.5,
    debug:false,
    manifestLoadingMaxRetry:6,
    manifestLoadingRetryDelay:600,
    levelLoadingMaxRetry:6,
    levelLoadingRetryDelay:600,
    fragLoadingMaxRetry:5,
    fragLoadingRetryDelay:400,
    startFragPrefetch:true,
    backBufferLength:12
  });
  hlsRef=h;
  lastFragAt=Date.now();
  h.on(Hls.Events.MEDIA_ATTACHED,function(){say('media attached -> loadSource '+url);h.loadSource(url);});
  h.on(Hls.Events.MANIFEST_PARSED,function(e,d){
    ok('MANIFEST_PARSED levels='+d.levels.length);setState('CONNECTING','warn');
    var p=video.play();
    if(p&&p.catch){p.catch(function(err){say('autoplay blocked ('+err.name+'); click play','WARN');setState('CLICK PLAY','warn');});}
  });
  h.on(Hls.Events.LEVEL_LOADED,function(e,d){
    /* hls.js 1.6.x exposes LevelDetails.fragments, NOT .segments.
       Reading .segments.length here used to throw; hls.js catches listener
       exceptions and re-emits them as "internalException fatal=false" on
       every live playlist refresh, which also skipped the VOD detection. */
    var det=d.details||{};
    var frags=det.fragments||det.segments||[];
    say('LEVEL_LOADED segments='+frags.length);
    segCount=frags.length;
    isVodPlaylist=(det.live===false);
    if(isVodPlaylist){say('playlist has ENDLIST -> stall watchdog disabled','WARN');}
  });
  h.on(Hls.Events.FRAG_LOADED,function(e,d){
    lastFragAt=Date.now();
    ok('SEGMENT LOADED '+String(d.frag.url).split('/').pop());
    flash();hideSpinner();setState('LIVE','good');
  });
  h.on(Hls.Events.FRAG_BUFFERED,function(){hideSpinner();});
  h.on(Hls.Events.ERROR,function(e,d){
    fail('HLS ERROR type='+d.type+' details='+d.details+' fatal='+d.fatal+(d.response?' http='+d.response.code:''));
    if(!d.fatal){return;}
    var typ=String(d.type||''), det=String(d.details||'');
    if(typ==='networkError'){
      if(/manifest|levelLoad/i.test(det)){
        say('manifest/level fatal -> rebuild','WARN');scheduleRebuild(1200);
      }else{
        say('fragment network error -> startLoad() again','WARN');
        try{h.startLoad();}catch(err){scheduleRebuild(1200);}
      }
    }else if(typ==='mediaError'){
      say('media error -> recoverMediaError()','WARN');
      try{h.recoverMediaError();}catch(err){scheduleRebuild(1200);}
    }else{
      say('other fatal -> rebuild','WARN');scheduleRebuild(1200);
    }
  });
  say('Hls created, attaching media...');setState('CONNECTING','warn');
  h.attachMedia(video);
}

function boot(){
  nativeSupport=video.canPlayType('application/vnd.apple.mpegurl');
  say('native HLS support: '+(nativeSupport||'no')+' (not trusted on Chromium; MSE takes priority)');
  say('window.Hls: '+(window.Hls?'yes':'no')+'  Hls.isSupported(): '+(window.Hls?Hls.isSupported():'n/a'));
  findPlaylist(function(u){startPlayer(u);},0);
  refreshVod();
}

function refreshVod(){
  fetch('latest.json',{cache:'no-store'}).then(function(r){return r.json();}).then(function(j){
    if(j&&j.url){$('vod').src=j.url;$('vodEmpty').classList.add('hide');}
  }).catch(function(){});
}

/* If no .ts arrived for 12s the player is stuck (the "no ts requests"
   symptom). Rebuild it instead of waiting forever. */
setInterval(function(){
  if(!hlsRef||rebuildTimer||isVodPlaylist){return;}
  if(Date.now()-lastFragAt>NO_FRAG_REBUILD_MS){
    fail('NO SEGMENT for '+(NO_FRAG_REBUILD_MS/1000)+'s -> forcing player rebuild');
    scheduleRebuild(500);
  }
},4000);
setInterval(refreshVod,15000);

say('console ready - hls-debug-player-v8 - ZERO external requests');
loadLocalHls(0);
})();
</script>
</body>
</html>
"""


class MediaPublisher:
    """
    Publishes finished media into a plain directory.

    CDN-correct layout:
      * immutable, uniquely named files in events/ -> cache forever
      * one small no-cache pointer (latest.json) -> always fresh
      * a fixed stream.mp4 alias -> the URL the user asked for, but it
        MUST be served no-cache (or no-store) or a CDN will keep serving
        the previous event under the same name.
    """

    def __init__(self, root_text: str):
        self.root = ensure_dir(root_text)
        # Build subdirs RELATIVE to the resolved root. Using ensure_dir()
        # for them could silently fall back to /tmp/<name> and split the
        # HLS files away from the events / index.html if the parent is
        # not writable.
        self.hls_dir = self.root / "hls"
        self.events_dir = self.root / "events"
        try:
            self.hls_dir.mkdir(parents=True, exist_ok=True)
            self.events_dir.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            log(f"publish: cannot create subdirectories: {exc}")
        if PUBLISH_ENABLED:
            try:
                player = self.root / "index.html"
                # Upgrade an older player page in place. The old one loaded
                # hls.js ONLY from a public CDN, which silently leaves the
                # <video> with no src on an offline LAN: the browser then
                # never requests a single .ts segment.
                needs_write = True
                if player.exists():
                    try:
                        current = player.read_text(
                            encoding="utf-8",
                            errors="ignore",
                        )
                        needs_write = PLAYER_MARKER not in current
                    except OSError:
                        needs_write = False
                if needs_write:
                    _atomic_write_bytes(
                        player,
                        PLAYER_PAGE.encode("ascii"),
                    )
            except OSError as exc:
                log(f"publish: player page write failed: {exc}")

            # Vendor hls.js into the served directory so a player on an
            # OFFLINE LAN does not depend on a public CDN. Put hls.min.js
            # next to this script; it is published on every startup.
            try:
                src = SCRIPT_DIR / "hls.min.js"
                if not src.is_file():
                    log(
                        "publish: WARNING - SCRIPT_DIR/hls.min.js is MISSING. "
                        "The v4 player has NO external CDN fallback, so the "
                        "web page will never request a .ts segment. Copy "
                        "hls.min.js next to this script and restart."
                    )
                if src.is_file():
                    dst = self.root / "hls.min.js"
                    if (
                        not dst.is_file()
                        or dst.stat().st_size != src.stat().st_size
                    ):
                        _atomic_copy_file(str(src), dst)
                        log("publish: bundled hls.min.js (offline player)")

                    # Pre-compressed sibling for "gzip_static on".
                    #
                    # The origin uplink is the real bottleneck: this file
                    # is 541870 B raw and the measured CDN pull-back rate
                    # is only 3.6-34 KB/s, so a raw fetch hits the edge's
                    # ~13s origin timeout and the body is cut off halfway
                    # (DevTools "(failed)" with no HTTP status). gzip -9
                    # gives 162547 B, which normally fits the budget.
                    try:
                        gz_bytes = _gzip_bytes(src.read_bytes())
                        gz_dst = self.root / "hls.min.js.gz"
                        if (
                            not gz_dst.is_file()
                            or gz_dst.stat().st_size != len(gz_bytes)
                        ):
                            _atomic_write_bytes(gz_dst, gz_bytes)
                            log(
                                f"publish: hls.min.js.gz "
                                f"{src.stat().st_size} -> {len(gz_bytes)} "
                                f"bytes (nginx gzip_static)"
                            )
                    except OSError as exc:
                        log(f"publish: hls.min.js.gz failed: {exc}")
            except OSError as exc:
                log(f"publish: hls.min.js copy failed: {exc}")

    def public_url(self, relative: str) -> str:
        if PUBLIC_BASE_URL:
            return f"{PUBLIC_BASE_URL}/{relative}"
        return relative

    def publish_event_mp4(
        self,
        mp4_path: str,
        session: "EventSession",
        motion_count: int,
    ) -> Optional[str]:
        """
        Returns the PUBLIC URL of the unique immutable event file, or None.
        Must be called BEFORE the Telegram worker takes ownership of the
        temp MP4 (it deletes the temp file after uploading).
        """
        if not PUBLISH_ENABLED:
            return None

        start = datetime.fromtimestamp(session.start_time)
        name = (
            f"event_{start.strftime('%Y%m%d_%H%M%S')}"
            f"_{session.event_id:04d}.mp4"
        )
        unique = self.events_dir / name

        _atomic_copy_file(mp4_path, unique)
        # Fixed alias: the "stream.mp4" URL. Served no-cache by nginx.
        # Hardlink avoids a second full MP4 write on eMMC/SD (unique is immutable).
        _atomic_link_or_copy(unique, self.root / "stream.mp4")

        duration = max(
            0.0,
            (session.end_time or time.time()) - session.start_time,
        )
        size = unique.stat().st_size
        payload = {
            "event_id": session.event_id,
            "start": start.strftime("%Y-%m-%d %H:%M:%S"),
            "start_epoch": round(session.start_time, 3),
            "duration": round(duration, 2),
            "motion_regions": motion_count,
            "bytes": size,
            "url": f"events/{name}",
            "fixed_url": "stream.mp4",
            "updated": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
        if PUBLIC_BASE_URL:
            payload["public_url"] = self.public_url(f"events/{name}")
            payload["public_fixed_url"] = self.public_url("stream.mp4")

        _atomic_write_bytes(
            self.root / "latest.json",
            (
                json.dumps(payload, ensure_ascii=True, indent=2) + "\n"
            ).encode("ascii"),
        )

        self._prune_events()
        log(
            f"published event mp4: {payload['url']} "
            f"({size / (1024 * 1024):.2f} MB) + stream.mp4"
        )
        # For an external caption we want the immutable URL, not the alias.
        return payload.get("public_url")

    def _prune_events(self) -> None:
        if PUBLISH_KEEP_EVENTS <= 0:
            return
        try:
            files = sorted(
                self.events_dir.glob("event_*.mp4"),
                key=lambda p: p.name,
            )
        except OSError:
            return
        for old in files[:-PUBLISH_KEEP_EVENTS]:
            try:
                old.unlink()
            except OSError:
                pass

    def publish_snapshot(self, jpeg_bytes: bytes) -> None:
        if not PUBLISH_ENABLED or not PUBLISH_LATEST_JPG:
            return
        try:
            _atomic_write_bytes(
                self.root / "latest.jpg",
                jpeg_bytes,
            )
        except OSError as exc:
            log(f"publish: latest.jpg failed: {exc}")


def cleanup_hls_dir(hls_dir: Path) -> None:
    """
    Remove genuinely stale segments, but keep recent ones so a viewer that
    cached the old playlist does not get an instant 404 on a restart.
    Epoch-based numbering already guarantees no URL is ever reused.
    """
    max_age = max(60.0, HLS_TIME * max(1, HLS_LIST_SIZE) * 4)
    now = time.time()
    try:
        items = list(hls_dir.iterdir())
    except OSError:
        return
    for item in items:
        try:
            if not item.is_file():
                continue
            if item.name.endswith(".tmp"):
                item.unlink()
                continue
            if item.name.startswith("stream_") and item.suffix == ".ts":
                if now - item.stat().st_mtime > max_age:
                    item.unlink()
        except OSError:
            pass


def build_hls_command(hls_dir: Path) -> list:
    """
    rawvideo pipe -> H.264 -> HLS.

    The input is the ALREADY DECODED, ALREADY ANNOTATED BGR frame that the
    main loop pushes into the UDP encoder. There is no RTSP input here, so
    the camera only ever serves ONE session. Keep the option list aligned
    with the offline HLS probe: untested muxer flags must not be added.
    """
    playlist = hls_dir / "stream.m3u8"
    segment = hls_dir / "stream_%06d.ts"
    gop = max(1, int(round(HLS_FPS * HLS_TIME)))

    command = [
        "ffmpeg",
        "-hide_banner",
        "-loglevel", "warning",
        "-y",

        # Dedicated writer thread pushes annotated BGR frames in real time.
        "-f", "rawvideo",
        "-pix_fmt", "bgr24",
        "-video_size", f"{WIDTH}x{HEIGHT}",
        # The 1ms input time base preserves real arrival-time spacing even
        # when the actual feed is 6/12/24fps. Using HLS_FPS here would
        # quantize PTS to 1/6 or 1/12 second and produce duplicate DTS.
        "-framerate", str(RAWVIDEO_INPUT_RATE),
        *RAWVIDEO_WALLCLOCK_ARGS,
        "-i", "pipe:0",

        "-map", "0:v",
        "-an",
        # Nudge every frame after the first by one 1ms tick. FFmpeg can
        # assign PTS=0 to both the first and second raw-pipe frames at
        # process startup; this prevents the startup-only DTS collision.
        *RAWVIDEO_PTS_FILTER,
        # Do NOT let FFmpeg duplicate/drop frames. Each submitted frame is
        # encoded once and its wall-clock PTS preserves elapsed time.
        *SYNC_PASSTHROUGH_ARGS,
        "-c:v", HLS_H264_ENCODER,
        *ENC_TIME_BASE_ARGS,
        "-pix_fmt", "yuv420p",
        "-b:v", HLS_VIDEO_BITRATE,
        # Force an IDR every HLS_TIME seconds so segments really are
        # HLS_TIME long and each starts with a keyframe.
        "-g", str(gop),
        "-keyint_min", str(gop),
        "-sc_threshold", "0",
        # Request an IDR on the media timeline, not merely every N submitted
        # frames. The HLS queue intentionally drops stale frames under load;
        # frame-count-only GOP timing can therefore drift from segment time.
        "-force_key_frames", f"expr:gte(t,n_forced*{HLS_TIME:g})",
    ]
    if HLS_H264_ENCODER == "libx264":
        command += [
            "-preset", HLS_X264_PRESET,
            "-tune", "zerolatency",
            # Closed GOPs ensure a segment never references frames from the
            # preceding TS segment.
            "-x264-params", "open-gop=0:scenecut=0",
        ]

    # Do not use split_by_time: it permits non-keyframe segment boundaries.
    # independent_segments is valid because force_key_frames requests IDRs
    # on the HLS segment timeline. The muxer may make a segment slightly
    # longer than HLS_TIME while waiting for the next IDR; this is preferable
    # to publishing undecodable segment starts.
    hls_flags = "delete_segments+omit_endlist+temp_file+independent_segments"

    command += [
        "-f", "hls",
        "-hls_time", f"{HLS_TIME:g}",
        "-hls_list_size", str(HLS_LIST_SIZE),
        # temp_file         -> atomic playlist/segment rename (CDN safe)
        # omit_endlist      -> stays a LIVE playlist, no ENDLIST
        # independent_segments -> every .ts can be cached/decoded alone
        # delete_segments   -> origin dir does not grow forever
        # split_by_time     -> cut on the time grid, not the next keyframe
        "-hls_flags",
        hls_flags,
        # epoch_us numbering: a restart NEVER reuses a segment URL with
        # different bytes, which would poison a CDN edge cache. Plain
        # "epoch" (seconds) is not enough - a restart within the same
        # second range can still collide. Microseconds cannot.
        "-hls_start_number_source", "epoch_us",
        "-hls_segment_filename", str(segment),
        "-hls_allow_cache", "1",
        str(playlist),
    ]
    return command


def write_all(pipe, payload: bytes) -> None:
    """Write exactly one complete rawvideo frame or raise an error.

    A short write would shift every subsequent byte boundary because rawvideo
    has no per-frame headers. Keep writing the remainder until the whole frame
    has been accepted by the pipe.
    """
    view = memoryview(payload)
    offset = 0
    total = len(view)
    while offset < total:
        written = pipe.write(view[offset:])
        if written is None or written <= 0:
            raise BrokenPipeError("rawvideo pipe accepted zero bytes")
        offset += written
    pipe.flush()


def clear_frame_queue(frame_queue: queue.Queue) -> int:
    """Discard queued frames when an FFmpeg process generation changes."""
    discarded = 0
    while True:
        try:
            frame_queue.get_nowait()
            discarded += 1
        except queue.Empty:
            return discarded


def sampled_bgr_stats(frame: np.ndarray) -> tuple:
    """Cheap sampled chroma/luma diagnostics for the decoded BGR source."""
    sample = frame[::16, ::16, :].astype(np.int16, copy=False)
    hi = sample.max(axis=2)
    lo = sample.min(axis=2)
    chroma = float((hi - lo).mean())
    # Approximate luma only for detecting a nearly uniform/blank source frame.
    luma = (29 * sample[:, :, 0] + 150 * sample[:, :, 1] + 77 * sample[:, :, 2]) >> 8
    luma_std = float(luma.std())
    return chroma, luma_std


class OutputFrameWriter:
    """Non-blocking latest-frame writer for the UDP/rolling FFmpeg process.

    The main video loop only replaces a one-frame queue slot. A dedicated
    thread owns all writes/flushes, so FFmpeg pipe backpressure cannot stall
    RTSP frame consumption, AI result handling, or HLS submission.
    """

    def __init__(self, process):
        self.queue = queue.Queue(maxsize=1)
        self._process_lock = threading.Lock()
        self.process = process
        self.stop_event = threading.Event()
        self.broken_event = threading.Event()
        self.thread = threading.Thread(
            target=self._run, name="udp-output-writer", daemon=True
        )
        self.dropped = 0
        self.written = 0
        self.last_error = ""
        self.last_write_at = time.monotonic()
        self.write_started_at = 0.0
        self.write_busy = threading.Event()

    def start(self):
        self.thread.start()

    def set_process(self, process):
        # Never feed a frame captured for the previous FFmpeg process into
        # the replacement process. Start the new rawvideo stream at a clean
        # frame boundary using the next freshly captured frame.
        discarded = clear_frame_queue(self.queue)
        with self._process_lock:
            self.process = process
        self.broken_event.clear()
        if discarded:
            log(f"output writer discarded {discarded} stale frame(s) on restart")

    def get_process(self):
        with self._process_lock:
            return self.process

    def submit(self, payload):
        if self.stop_event.is_set():
            return False
        try:
            self.queue.put_nowait(payload)
            return True
        except queue.Full:
            try:
                self.queue.get_nowait()
            except queue.Empty:
                pass
            self.dropped += 1
            try:
                self.queue.put_nowait(payload)
                return True
            except queue.Full:
                self.dropped += 1
                return False

    def take_dropped(self):
        count = self.dropped
        self.dropped = 0
        return count

    def stalled(self, timeout=3.0):
        return (
            self.write_busy.is_set()
            and time.monotonic() - self.write_started_at > timeout
        )

    def _run(self):
        while not self.stop_event.is_set():
            try:
                payload = self.queue.get(timeout=0.2)
            except queue.Empty:
                continue
            proc = self.get_process()
            if proc is None or proc.poll() is not None:
                self.broken_event.set()
                continue
            self.write_started_at = time.monotonic()
            self.write_busy.set()
            try:
                if len(payload) != WIDTH * HEIGHT * 3:
                    raise ValueError(
                        f"invalid UDP rawvideo frame size: {len(payload)}"
                    )
                write_all(proc.stdin, payload)
                self.written += 1
                self.last_write_at = time.monotonic()
            except (BrokenPipeError, OSError, ValueError) as exc:
                self.last_error = f"{type(exc).__name__}: {exc}"
                # Do not let an old process report breakage after a replacement.
                if self.get_process() is proc:
                    self.broken_event.set()
                    log(f"output ffmpeg writer failed: {self.last_error}")
            finally:
                self.write_busy.clear()

    def close(self, terminate_process=True):
        self.stop_event.set()
        proc = self.get_process()
        # Terminating first releases a writer blocked in a pipe write. Do not
        # close BufferedWriter from another thread while it owns its lock.
        if terminate_process and proc is not None:
            try:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=2.0)
                    except subprocess.TimeoutExpired:
                        proc.kill()
            except Exception:
                pass
        if self.thread.is_alive():
            self.thread.join(timeout=2.0)
        try:
            if proc is not None and proc.stdin:
                proc.stdin.close()
        except Exception:
            pass


class HlsPublisher:
    """
    Queue-isolated H.264 -> HLS pipeline.

    submit() is called from the MAIN LOOP and must never block: it only
    replaces the single queued frame. ONE dedicated thread owns the FFmpeg
    process and its stdin, so a slow disk / stalled origin can never
    backpressure the low-latency UDP/ESP32 path.
    """

    def __init__(self, hls_dir: Path):
        self.hls_dir = hls_dir
        self.playlist = hls_dir / "stream.m3u8"
        self.queue = queue.Queue(maxsize=HLS_QUEUE_SIZE)
        self.process = None
        self.thread = None
        self._drop_lock = threading.Lock()
        self._dropped = 0

    def submit(self, payload: bytes) -> None:
        """Non-blocking latest-frame handoff. Safe to call every frame."""
        try:
            self.queue.put_nowait(payload)
        except queue.Full:
            try:
                self.queue.get_nowait()
                with self._drop_lock:
                    self._dropped += 1
            except queue.Empty:
                pass
            try:
                self.queue.put_nowait(payload)
            except queue.Full:
                pass

    def take_dropped(self) -> int:
        with self._drop_lock:
            n = self._dropped
            self._dropped = 0
            return n

    def start(self) -> None:
        if not (HLS_ENABLED and PUBLISH_ENABLED):
            return
        cleanup_hls_dir(self.hls_dir)
        self.thread = threading.Thread(
            target=self._supervise,
            name="hls-writer",
            daemon=True,
        )
        self.thread.start()

    def _spawn(self) -> subprocess.Popen:
        command = build_hls_command(self.hls_dir)
        if DEBUG:
            log("hls ffmpeg: " + " ".join(command))
        proc = subprocess.Popen(
            command,
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            bufsize=1024 * 1024,
        )
        threading.Thread(
            target=stderr_reader,
            args=(proc, "HLS"),
            daemon=True,
        ).start()
        return proc

    def _supervise(self) -> None:
        delay = HLS_RESTART_DELAY
        while not STOP_EVENT.is_set():
            # Called only while NO ffmpeg process is running, so deleting
            # stale .tmp files here is safe. It also keeps the origin dir
            # bounded across many restarts.
            cleanup_hls_dir(self.hls_dir)
            started_at = time.monotonic()
            try:
                # A restarted rawvideo process must not inherit a frame from
                # the previous process generation.
                discarded = clear_frame_queue(self.queue)
                if discarded:
                    log(f"HLS discarded {discarded} stale frame(s) on restart")
                # Keep a LOCAL reference: close() may set self.process to
                # None from the main thread while we are still writing.
                proc = self._spawn()
                self.process = proc
            except Exception as exc:
                log(
                    f"hls ffmpeg start failed: "
                    f"{type(exc).__name__}: {exc}"
                )
                if STOP_EVENT.wait(delay):
                    break
                delay = min(
                    delay * 1.5,
                    HLS_RESTART_MAX_DELAY,
                )
                continue

            # Pump queued frames into the encoder stdin. This is the ONLY
            # place that may block; the main loop never waits on it. Frames
            # arriving while we are blocked are replaced in the 1-slot
            # queue, so HLS always encodes "now", never a backlog.
            while not STOP_EVENT.is_set():
                if proc.poll() is not None:
                    break
                try:
                    payload = self.queue.get(timeout=0.25)
                except queue.Empty:
                    continue
                try:
                    if len(payload) != WIDTH * HEIGHT * 3:
                        raise ValueError(
                            f"invalid HLS rawvideo frame size: {len(payload)}"
                        )
                    write_all(proc.stdin, payload)
                except (BrokenPipeError, OSError, ValueError):
                    break

            if STOP_EVENT.is_set():
                break

            rc = proc.poll()
            if time.monotonic() - started_at > 30.0:
                delay = HLS_RESTART_DELAY
            log(
                f"hls ffmpeg exited (rc={rc}); "
                f"restarting in {delay:.0f}s"
            )
            self._kill()
            if STOP_EVENT.wait(delay):
                break
            delay = min(delay * 1.5, HLS_RESTART_MAX_DELAY)

    def _kill(self) -> None:
        proc = self.process
        self.process = None
        stop_process(proc, close_stdin=True, timeout=2.0)

    def close(self) -> None:
        self._kill()
        # A stopped publisher must not leave a "live" playlist behind.
        try:
            self.playlist.unlink()
        except OSError:
            pass
        if self.thread is not None and self.thread.is_alive():
            try:
                self.thread.join(timeout=2.0)
            except Exception:
                pass


def start_input_ffmpeg() -> subprocess.Popen:
    command = [
        "ffmpeg",
        "-hide_banner",
        "-nostdin",
        "-rtsp_transport", RTSP_TRANSPORT,
        "-fflags", "+nobuffer+discardcorrupt+genpts",
        "-max_delay", "0",
        "-flags", "low_delay",
        "-use_wallclock_as_timestamps", "1",
        "-probesize", "50000",
        "-analyzeduration", "100000",
    ]

    # RTSP demuxer socket I/O timeout (microseconds). This is what makes
    # FFmpeg actually exit (instead of blocking forever) when the upstream
    # connection stalls, e.g. right after the camera/RTSP server restarts.
    try:
        timeout_us = int(RTSP_IO_TIMEOUT_US) if RTSP_IO_TIMEOUT_US else 0
    except ValueError:
        timeout_us = 0

    if timeout_us > 0:
        command += ["-timeout", str(timeout_us)]

    if INPUT_HW_DECODER:
        # Hardware video decoder. Decoder selection MUST come before -i.
        command += ["-c:v", INPUT_HW_DECODER]

    command += [
        "-i", RTSP_URL,

        # Video -> raw BGR.
        "-map", "0:v:0",
        "-vf", f"fps={INPUT_FPS},scale={WIDTH}:{HEIGHT}:flags=fast_bilinear",
        # fps= already defines the capture grid. Default CFR sync would
        # duplicate/drop frames AGAIN on the way out of the demuxer, adding
        # invisible frames to the raw pipe for Python to drain.
        *SYNC_PASSTHROUGH_ARGS,
        "-pix_fmt", "bgr24",
        "-f", "rawvideo",
        # The AUDIO output had this already; the rawvideo pipe did not.
        # Without it AVIO may hold back bytes of a BGR frame.
        *(["-flush_packets", "1"] if INPUT_FLUSH_PACKETS else []),
        "pipe:1",

        # Audio -> PCM -> UDP 8889.
        "-map", "0:a:0?",
        "-af", "aresample=async=1",
        "-c:a", "pcm_s16le",
        "-ar", "44100",
        "-ac", "2",
        # Prevent AVIO from holding back several PCM blocks before sending.
        "-flush_packets", "1",
        "-f", "s16le",
        UDP_AUDIO_URL,

        "-loglevel", "warning",
    ]

    if DEBUG:
        masked_cmd = [
            _mask_url_credentials(arg) if arg == RTSP_URL else arg
            for arg in command
        ]
        log("input ffmpeg: " + " ".join(masked_cmd))

    return subprocess.Popen(
        command,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        bufsize=1024 * 1024,
    )


def start_output_ffmpeg(rolling_dir: Path) -> subprocess.Popen:
    pattern = str(rolling_dir / "seg_%03d.mkv")

    # IMPORTANT:
    # The live UDP branch still matches the user's known-good reference
    # command (mjpeg / q=3 / yuvj420p / mpegts over UDP). Do NOT switch it
    # to H.264: the receiver expects MJPEG-in-TS. The rolling event branch
    # stays Matroska so FFmpeg can read it as a normal MJPEG stream when
    # building the MP4.
    #
    # Low-latency notes:
    #   * The input PTS is anchored to the wall clock. Without that, FFmpeg
    #     timestamps by frame COUNT and the TS timeline slowly drifts away
    #     from real time, which makes the receiver's buffer grow for as long
    #     as the stream runs (the "after a while it is 10s behind" symptom).
    #   * NO "-re". "-re" paces the input at the nominal FPS, so any backlog
    #     (one slow detection frame, a GC pause, an RTSP hiccup) gets
    #     replayed in real time and NEVER catches up. A one-off stall then
    #     becomes permanent lag. Without "-re" the encoder drains the pipe
    #     as fast as it can and latency self-heals on the next frame.
    #   * flush_packets=1 / max_delay=0 stop the mpegts and AVIO layers from
    #     holding whole JPEG frames in their buffers.
    #   * mpegts_flags=+resend_headers re-emits PAT/PMT frequently so a
    #     receiver that joins late identifies the stream quickly.
    # Keep TS overhead LOW: every extra PAT/PMT/PCR is another UDP packet
    # an MCU receiver has to interrupt on. Measured on 24 frames:
    # resend_headers alone = 131 TS packets, adding pat_pmt_at_frames +
    # pcr_period=20 = 147 (+12%). resend_headers alone is enough.
    # LIVE_MUX_TUNING=0 falls back to the plain reference mpegts branch on
    # older FFmpeg builds that do not know these child options.
    if LIVE_MUX_TUNING:
        mpegts_opts = (
            "[f=mpegts"
            ":max_delay=0"
            ":flush_packets=1"
            ":mpegts_flags=+resend_headers]"
        )
    else:
        mpegts_opts = "[f=mpegts]"

    branches = [mpegts_opts + f"'{UDP_VIDEO_URL}'"]

    # Optional mirror for an A/B control viewer on another machine.
    if UDP_VIDEO_URL_EXTRA:
        branches.append(
            mpegts_opts + f"'{UDP_VIDEO_URL_EXTRA}'"
        )

    branches.append(
        f"[f=segment:segment_time={SEGMENT_SECONDS}"
        f":segment_wrap={SEGMENT_COUNT}"
        f":reset_timestamps=1"
        f":segment_format=matroska]'{pattern}'"
    )
    tee_output = "|".join(branches)

    # Use the same high-resolution PTS clock as HLS. The previous code
    # declared -framerate FPS (often 24) while the loop actually submitted
    # about 12fps. That coarse 1/FPS time base caused repeated/backwards DTS.

    command = [
        "ffmpeg",
        "-hide_banner",
        "-nostdin",
        "-loglevel", "warning",

        # Python sends annotated BGR frames in real time, one per read.
        "-f", "rawvideo",
        "-pix_fmt", "bgr24",
        "-video_size", f"{WIDTH}x{HEIGHT}",
        "-framerate", str(RAWVIDEO_INPUT_RATE),
        *RAWVIDEO_WALLCLOCK_ARGS,
        "-i", "pipe:0",

        "-map", "0:v",
        "-an",
        # Avoid a duplicate zero PTS on the first two frames after startup.
        *RAWVIDEO_PTS_FILTER,
        # One Python write = one coded JPEG frame. Default CFR sync would
        # duplicate frames whenever real arrival lags behind -framerate,
        # turning a temporary hiccup into extra packets on the wire.
        *SYNC_PASSTHROUGH_ARGS,
        "-c:v", MJPEG_ENCODER,
        # Preserve the 1ms demux time base so bursty frames do not get
        # quantized back to 1/24s and trigger Non-monotonic DTS warnings.
        *ENC_TIME_BASE_ARGS,
        "-q:v", str(MJPEG_QUALITY),
        "-pix_fmt", "yuvj420p",

        # Prevent the muxer / AVIO layer from holding a whole frame back.
        "-max_delay", "0",
        "-muxdelay", "0",
        "-muxpreload", "0",
        "-flush_packets", "1",
        "-fflags", "+nobuffer+flush_packets",

        "-f", "tee",
        tee_output,
    ]

    if DEBUG:
        log("output ffmpeg: " + " ".join(command))

    return subprocess.Popen(
        command,
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        bufsize=1024 * 1024,
    )


def stderr_reader(process: subprocess.Popen, name: str) -> None:
    if process.stderr is None:
        return

    try:
        for line in iter(process.stderr.readline, b""):
            if not line:
                break
            text = line.decode("utf-8", errors="ignore").strip()
            if text:
                log(f"[{name}] {text}")
    except Exception:
        pass


def read_exact(stream, size: int) -> Optional[bytes]:
    chunks = []
    remaining = size

    while remaining:
        chunk = stream.read(remaining)
        if not chunk:
            return None
        chunks.append(chunk)
        remaining -= len(chunk)

    return b"".join(chunks)


def read_exact_into(stream, buf: bytearray) -> bool:
    """
    Zero-copy read_exact: fills buf directly from the stream.

    Saves one full-frame bytes allocation + copy per frame (24 x 230KB/s).
    Falls back to read_exact() + slice-assign when the stream does not
    expose readinto(). Returns False on EOF (buf content is garbage then).
    """
    readinto = getattr(stream, "readinto", None)
    if readinto is None:
        data = read_exact(stream, len(buf))
        if data is None:
            return False
        buf[:len(data)] = data
        return True

    mv = memoryview(buf)
    pos = 0
    total = len(buf)
    while pos < total:
        n = readinto(mv[pos:])
        if not n:
            return False
        pos += n
    return True


class FrameClock:
    """
    Thread-safe "time of last frame received from FFmpeg" marker.

    This exists because a stalled upstream RTSP connection does not always
    make FFmpeg exit or error out (e.g. the camera reboots without sending
    a TCP FIN/RST, so the socket just goes quiet). In that case decoder.poll()
    stays None and the reader thread stays "alive" (blocked inside a
    blocking read()), so the pre-existing "process exited" reconnect check
    never fires and the monitor freezes indefinitely.

    main() checks stalled() independently of process/thread liveness and
    force-restarts the input FFmpeg when it fires.
    """

    def __init__(self) -> None:
        self._last_ts = time.monotonic()

    def touch(self) -> None:
        self._last_ts = time.monotonic()

    def stalled(self, timeout: float) -> bool:
        if timeout <= 0:
            return False
        return (time.monotonic() - self._last_ts) > timeout


class LiveStats:
    """Counters shared between the frame reader and the main loop."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._dropped = 0
        # Upstream backlog probe, filled by the reader thread.
        self._pipe_wait_sum = 0.0
        self._pipe_reads = 0
        self._pipe_instant = 0

    def add_drop(self, count: int = 1) -> None:
        with self._lock:
            self._dropped += count

    def add_pipe_read(self, wait_ms: float, instant: bool) -> None:
        with self._lock:
            self._pipe_wait_sum += wait_ms
            self._pipe_reads += 1
            if instant:
                self._pipe_instant += 1

    def take_pipe(self):
        """Return (avg read wait in ms, % of zero-wait reads)."""
        with self._lock:
            reads = self._pipe_reads
            total = self._pipe_wait_sum
            instant = self._pipe_instant
            self._pipe_wait_sum = 0.0
            self._pipe_reads = 0
            self._pipe_instant = 0
        if not reads:
            return 0.0, 0.0
        return total / reads, 100.0 * instant / reads

    def take_dropped(self) -> int:
        with self._lock:
            value = self._dropped
            self._dropped = 0
            return value


def frame_reader_worker(
    decoder,
    frame_size: int,
    frame_queue: queue.Queue,
    stop_event: threading.Event,
    reader_stop_event: threading.Event,
    frame_clock: "FrameClock",
    live_stats: "LiveStats",
    low_latency: bool,
) -> None:
    """
    Dedicated producer thread.

    LOW_LATENCY mode:
        The queue holds the newest frame only. The reader NEVER blocks on
        put(): it keeps draining FFmpeg's stdout so the OS pipe stays empty,
        and replaces any unconsumed frame with the latest one. Stale frames
        are dropped on purpose - replaying them late is exactly what turns
        a one-off slowdown into permanent latency.

    Legacy mode (LOW_LATENCY=0):
        Bounded queue with backpressure, no intentional frame dropping.

    Queued items are (writable_bgr_buffer, captured_at_monotonic), so the
    main loop can measure how old the frame it is about to send really is,
    and annotate the buffer IN PLACE without copying it first.

    If the RTSP connection reaches EOF, only this reader exits. main() then
    reconnects the input FFmpeg without stopping the output pipeline.
    """
    log("Frame reader thread started")
    queue_block_start = None

    while not stop_event.is_set() and not reader_stop_event.is_set():
        if decoder.poll() is not None:
            log("Frame reader thread: decoder exited")
            break

        # How long the read had to WAIT is the upstream backlog probe.
        # ~1000/INPUT_FPS ms => pipe empty, frames are fresh.
        # ~0 ms => pipe always has data, frames are being replayed late.
        read_start = time.monotonic()
        # Fresh writable buffer per frame: the queue may still own the
        # previous buffer while this read is already in progress.
        raw = bytearray(frame_size)
        if not read_exact_into(decoder.stdout, raw):
            if not stop_event.is_set() and not reader_stop_event.is_set():
                log("Frame reader thread: RTSP input EOF")
            break
        read_ms = (time.monotonic() - read_start) * 1000.0
        live_stats.add_pipe_read(read_ms, read_ms < PIPE_INSTANT_MS)

        captured_at = time.monotonic()

        # Data actually arrived from FFmpeg: the pipeline is alive.
        frame_clock.touch()

        item = (raw, captured_at)

        if low_latency:
            # Drop the stale frame (if any) and publish the newest one.
            # Never wait on a full queue - keep reading the pipe instead.
            try:
                frame_queue.get_nowait()
                live_stats.add_drop()
            except queue.Empty:
                pass

            try:
                frame_queue.put_nowait(item)
            except queue.Full:
                # The consumer may have taken a slot between the calls.
                # Keep whatever frame is already queued and move on.
                pass
            continue

        while not stop_event.is_set() and not reader_stop_event.is_set():
            try:
                frame_queue.put(item, timeout=FRAME_QUEUE_PUT_TIMEOUT)
                break
            except queue.Full:
                # Keep waiting. Do not discard raw.
                if queue_block_start is None:
                    queue_block_start = time.monotonic()
                    log("frame queue full; applying backpressure (no frame drop)")
                continue

        if queue_block_start is not None:
            blocked_for = time.monotonic() - queue_block_start
            log(f"frame queue recovered after {blocked_for:.2f}s")
            queue_block_start = None

    log("Frame reader thread exiting")



# ============================================================
# AI runtime and resource metrics
# ============================================================

class ProcessMetrics:
    """Low-overhead process/cgroup/GPU metrics; no psutil dependency."""

    def __init__(self):
        self.last_wall = time.monotonic()
        self.last_proc = self._proc_cpu_ticks()
        self.last_cgroup = self._cgroup_cpu_usec()
        self.cpu_count = max(1, os.cpu_count() or 1)
        self.gpu_load_paths = self._find_gpu_load_paths()

    @staticmethod
    def _proc_cpu_ticks():
        try:
            fields = Path("/proc/self/stat").read_text().split()
            return int(fields[13]) + int(fields[14])
        except Exception:
            return None

    @staticmethod
    def _cgroup_cpu_usec():
        for p in (Path("/sys/fs/cgroup/cpu.stat"),
                  Path("/sys/fs/cgroup/cpu/cpuacct.usage")):
            try:
                raw = p.read_text()
                if p.name == "cpu.stat":
                    for line in raw.splitlines():
                        k, _, v = line.partition(" ")
                        if k == "usage_usec":
                            return int(v)
                else:
                    return int(raw.strip()) / 1000.0
            except Exception:
                pass
        return None

    @staticmethod
    def _find_gpu_load_paths():
        candidates = []
        for pattern in (
            "/sys/class/devfreq/*gpu*/load",
            "/sys/class/devfreq/*mali*/load",
            "/sys/devices/platform/*gpu*/utilization",
        ):
            candidates.extend(Path("/").glob(pattern.lstrip("/")))
        return list(dict.fromkeys(candidates))

    @staticmethod
    def _rss_mb():
        try:
            for line in Path("/proc/self/status").read_text().splitlines():
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024.0
        except Exception:
            pass
        return 0.0

    @staticmethod
    def _cgroup_memory_mb():
        for p in (Path("/sys/fs/cgroup/memory.current"),
                  Path("/sys/fs/cgroup/memory/memory.usage_in_bytes")):
            try:
                return int(p.read_text().strip()) / (1024.0 * 1024.0)
            except Exception:
                pass
        return None

    def sample(self):
        now = time.monotonic()
        elapsed = max(0.001, now - self.last_wall)
        cpu_pct = None

        cur_cgroup = self._cgroup_cpu_usec()
        if cur_cgroup is not None and self.last_cgroup is not None:
            # cgroup CPU time is aggregate for all processes in the service.
            delta = max(0.0, cur_cgroup - self.last_cgroup)
            cpu_pct = 100.0 * delta / (elapsed * 1_000_000.0)
        else:
            cur_proc = self._proc_cpu_ticks()
            if cur_proc is not None and self.last_proc is not None:
                ticks = os.sysconf("SC_CLK_TCK")
                cpu_pct = 100.0 * ((cur_proc - self.last_proc) / ticks) / elapsed

        self.last_wall = now
        self.last_proc = self._proc_cpu_ticks()
        self.last_cgroup = cur_cgroup

        gpu_load = None
        for path in self.gpu_load_paths:
            try:
                raw = path.read_text().strip()
                match = re.search(r"\d+", raw)
                if match:
                    gpu_load = float(match.group(0))
                    break
            except Exception:
                pass

        return {
            "cpu_pct": cpu_pct,
            "rss_mb": self._rss_mb(),
            "cgroup_mem_mb": self._cgroup_memory_mb(),
            "gpu_load": gpu_load,
        }


def _box_iou(a, b):
    ax, ay, aw, ah = a[:4]
    bx, by, bw, bh = b[:4]
    x1, y1 = max(ax, bx), max(ay, by)
    x2, y2 = min(ax + aw, bx + bw), min(ay + ah, by + bh)
    inter = max(0, x2 - x1) * max(0, y2 - y1)
    union = aw * ah + bw * bh - inter
    return inter / union if union > 0 else 0.0


class PersonTemporalFilter:
    """Low-cost greedy association; reject one-frame person hallucinations."""

    def __init__(self):
        self.tracks = []

    @staticmethod
    def _near(a, b):
        ax, ay, aw, ah = a[:4]
        bx, by, bw, bh = b[:4]
        acx, acy = ax + aw * 0.5, ay + ah * 0.5
        bcx, bcy = bx + bw * 0.5, by + bh * 0.5
        distance = ((acx - bcx) ** 2 + (acy - bcy) ** 2) ** 0.5
        scale = max(12.0, 0.55 * max((aw * aw + ah * ah) ** 0.5,
                                    (bw * bw + bh * bh) ** 0.5))
        return distance <= scale

    def update(self, detections):
        ordered = sorted(detections, key=lambda d: d[4], reverse=True)
        used = set()
        next_tracks = []
        for track in self.tracks:
            best_i, best_quality = None, -1.0
            for i, det in enumerate(ordered):
                if i in used:
                    continue
                overlap = _box_iou(track["box"], det)
                near = self._near(track["box"], det)
                if overlap >= AI_PERSON_TRACK_IOU or near:
                    quality = overlap + (0.25 if near else 0.0)
                    if quality > best_quality:
                        best_i, best_quality = i, quality
            history = list(track["history"])
            if best_i is not None:
                det = ordered[best_i]
                used.add(best_i)
                history = (history + [1])[-AI_PERSON_CONFIRM_WINDOW:]
                next_tracks.append({"box": det, "history": history})
            else:
                history = (history + [0])[-AI_PERSON_CONFIRM_WINDOW:]
                if any(history):
                    next_tracks.append({"box": track["box"], "history": history})

        for i, det in enumerate(ordered):
            if i not in used:
                next_tracks.append({"box": det, "history": [1]})

        self.tracks = next_tracks
        return [t["box"] for t in self.tracks
                if sum(t["history"]) >= AI_PERSON_CONFIRM_HITS
                and t["history"][-1] == 1]


@dataclass
class _DetRect:
    x: float
    y: float
    w: float
    h: float


@dataclass
class _DetObject:
    label: int
    prob: float
    rect: _DetRect


def _parse_ncnn_param_blobs(param_path: str) -> tuple:
    """Fallback input/output blob name extraction from an ncnn .param file."""
    input_name = ""
    last_output = ""
    try:
        lines = Path(param_path).read_text(encoding="utf-8", errors="ignore").splitlines()
    except OSError:
        return input_name, last_output
    for line in lines[2:]:
        parts = line.strip().split()
        if len(parts) < 4:
            continue
        layer_type = parts[0]
        try:
            in_cnt = int(parts[2])
            out_cnt = int(parts[3])
        except ValueError:
            continue
        blob_start = 4
        out_start = blob_start + in_cnt
        if out_cnt > 0 and len(parts) >= out_start + out_cnt:
            if layer_type == "Input" and not input_name:
                input_name = parts[out_start]
            last_output = parts[out_start]
    return input_name, last_output


def _detect_yolo_imgsz(param_path: Path) -> Optional[int]:
    """
    Infer exported square imgsz from sibling metadata.yaml or the
    pnnx_fold_anchor_points MemoryData count in model.ncnn.param.
    """
    meta = param_path.with_name("metadata.yaml")
    if meta.is_file():
        try:
            text = meta.read_text(encoding="utf-8", errors="ignore")
            m = re.search(r"(?m)^imgsz:\s*\n\s*-\s*(\d+)\s*\n\s*-\s*(\d+)", text)
            if m and m.group(1) == m.group(2):
                return int(m.group(1))
        except Exception:
            pass
    try:
        text = param_path.read_text(encoding="utf-8", errors="ignore")
        m = re.search(r"MemoryData\s+\S*anchor_points\S*\s+\d+\s+\d+\s+\S+\s+0=(\d+)", text)
        if m:
            anchors = int(m.group(1))
            if anchors > 0 and anchors % 21 == 0:
                grid = round((anchors / 21.0) ** 0.5)
                if 21 * grid * grid == anchors:
                    return grid * 32
    except Exception:
        pass
    return None


class YOLO11NcnnDetector:
    """
    Ultralytics YOLO11 / YOLOv8 ncnn detector using raw ncnn.Net().

    Expects PNNX/ncnn export from:
        yolo export model=yolo11n.pt format=ncnn imgsz=416
    Enables ARMv8.2 FP16 (fphp/asimdhp) and optional INT8 (asimddp) flags on
    CPU/NEON, letterbox-pads to target_size, and outputs _DetObject instances
    compatible with PersonAIWorker._infer().
    """

    def __init__(
        self,
        ncnn_mod,
        param_path: str,
        bin_path: str,
        target_size: int = 416,
        prob_threshold: float = 0.30,
        nms_threshold: float = 0.30,
        num_threads: int = 2,
        use_gpu: bool = False,
        use_fp16: bool = True,
        use_int8: bool = False,
        input_name: str = "",
        output_name: str = "",
    ):
        param_file = Path(param_path)
        bin_file = Path(bin_path)
        if not param_file.is_file() or not bin_file.is_file():
            raise RuntimeError(
                f"YOLO11 ncnn model files not found: param={param_file} bin={bin_file}. "
                "Export with: yolo export model=yolo11n.pt format=ncnn imgsz=416 "
                "and place model.ncnn.param + model.ncnn.bin in that location."
            )

        self.ncnn = ncnn_mod
        self.target_size = int(target_size)
        detected_imgsz = _detect_yolo_imgsz(param_file)
        if detected_imgsz is not None and detected_imgsz != self.target_size:
            log(
                f"[AI] WARNING: AI_MODEL_TARGET_SIZE={self.target_size} does not "
                f"match exported YOLO11 model imgsz={detected_imgsz} "
                f"({param_file.name}); auto-switching to {detected_imgsz} to "
                f"prevent anchor-point mismatch garbage"
            )
            self.target_size = detected_imgsz
        self.prob_threshold = float(prob_threshold)
        self.nms_threshold = float(nms_threshold)
        self.last_raw_summary = []
        self.last_raw_max = 0.0

        net = ncnn_mod.Net()
        opt = net.opt
        opt.num_threads = int(num_threads)
        opt.use_vulkan_compute = bool(use_gpu)
        if not use_gpu:
            if use_fp16:
                for attr in (
                    "use_fp16_packed",
                    "use_fp16_storage",
                    "use_fp16_arithmetic",
                ):
                    if hasattr(opt, attr):
                        setattr(opt, attr, True)
            if use_int8 and hasattr(opt, "use_int8_inference"):
                opt.use_int8_inference = True

        rc_p = net.load_param(str(param_file))
        rc_b = net.load_model(str(bin_file))
        if rc_p != 0 or rc_b != 0:
            raise RuntimeError(
                f"Failed to load ncnn model (param rc={rc_p}, bin rc={rc_b}): "
                f"{param_file} / {bin_file}"
            )
        self.net = net

        in_names = []
        out_names = []
        try:
            in_names = list(net.input_names())
            out_names = list(net.output_names())
        except Exception:
            pass
        fallback_in, fallback_out = _parse_ncnn_param_blobs(str(param_file))
        self.input_name = input_name or (in_names[0] if in_names else fallback_in) or "in0"
        self.output_name = output_name or (out_names[-1] if out_names else fallback_out) or "out0"
        self._diag_logged = False
        log(
            f"[AI] YOLO11 files: param={param_file} ({param_file.stat().st_size}B) "
            f"bin={bin_file} ({bin_file.stat().st_size}B) "
            f"in_names={in_names} out_names={out_names}"
        )

    def _letterbox(self, frame: np.ndarray) -> tuple:
        orig_h, orig_w = frame.shape[:2]
        size = self.target_size
        scale = min(size / float(orig_w), size / float(orig_h))
        new_w = max(1, int(round(orig_w * scale)))
        new_h = max(1, int(round(orig_h * scale)))
        pad_w = size - new_w
        pad_h = size - new_h
        left = pad_w // 2
        right = pad_w - left
        top = pad_h // 2
        bottom = pad_h - top
        resized = cv2.resize(frame, (new_w, new_h), interpolation=cv2.INTER_LINEAR)
        padded = cv2.copyMakeBorder(
            resized, top, bottom, left, right,
            cv2.BORDER_CONSTANT, value=(114, 114, 114),
        )
        return padded, scale, left, top, orig_w, orig_h

    def _decode_predictions(
        self,
        raw: np.ndarray,
        scale: float,
        left: int,
        top: int,
        orig_w: int,
        orig_h: int,
    ) -> list:
        arr = np.asarray(raw, dtype=np.float32)
        while arr.ndim > 2 and arr.shape[0] == 1:
            arr = arr[0]
        if arr.ndim != 2:
            raise RuntimeError(f"unexpected YOLO11 output shape: {arr.shape}")

        # Standard Ultralytics export is (4 + num_classes, num_anchors), e.g.
        # (84, 3549) at 416, (84, 2100) at 320, or (5, 3549) for 1-class model.
        if arr.shape[0] <= 256 and arr.shape[1] > arr.shape[0]:
            pred = arr.T
        else:
            pred = arr
        if pred.shape[1] < 5:
            raise RuntimeError(f"unexpected YOLO11 channel count: {pred.shape}")

        boxes_xywh = pred[:, :4]
        scores_mat = pred[:, 4:]
        if not self._diag_logged:
            self._diag_logged = True
            log(
                f"[AI-DIAG] raw_shape={tuple(raw.shape)} pred_shape={tuple(pred.shape)} "
                f"boxes_min={float(np.nanmin(boxes_xywh)):.3f} boxes_max={float(np.nanmax(boxes_xywh)):.3f} "
                f"scores_min={float(np.nanmin(scores_mat)):.3f} scores_max={float(np.nanmax(scores_mat)):.3f} "
                f"nan_count={int(np.isnan(arr).sum())} inf_count={int(np.isinf(arr).sum())}"
            )
        scores_mat = np.where(np.isfinite(scores_mat), scores_mat, 0.0)
        class_ids = np.argmax(scores_mat, axis=1)
        confs = scores_mat[np.arange(pred.shape[0]), class_ids]

        if confs.size:
            top_k = min(5, confs.size)
            top_idx = np.argpartition(confs, -top_k)[-top_k:]
            top_idx = top_idx[np.argsort(confs[top_idx])[::-1]]
            self.last_raw_max = float(confs[top_idx[0]])
            self.last_raw_summary = [
                (int(class_ids[i]), float(confs[i])) for i in top_idx
            ]
        else:
            self.last_raw_max = 0.0
            self.last_raw_summary = []

        mask = (confs >= self.prob_threshold) & np.all(np.isfinite(boxes_xywh), axis=1)
        if not np.any(mask):
            return []

        boxes_f = boxes_xywh[mask]
        confs_f = confs[mask]
        classes_f = class_ids[mask]

        # Cap NMS input to top-200 candidates so a bad/saturated model export
        # cannot stall the AI thread or blow up CPU during NMS.
        if confs_f.size > 200:
            keep_top = np.argpartition(confs_f, -200)[-200:]
            boxes_f = boxes_f[keep_top]
            confs_f = confs_f[keep_top]
            classes_f = classes_f[keep_top]

        cx = boxes_f[:, 0]
        cy = boxes_f[:, 1]
        bw = boxes_f[:, 2]
        bh = boxes_f[:, 3]
        x1 = np.clip((cx - bw * 0.5 - left) / scale, 0.0, float(orig_w - 1))
        y1 = np.clip((cy - bh * 0.5 - top) / scale, 0.0, float(orig_h - 1))
        x2 = np.clip((cx + bw * 0.5 - left) / scale, 0.0, float(orig_w))
        y2 = np.clip((cy + bh * 0.5 - top) / scale, 0.0, float(orig_h))
        w = np.maximum(0.0, x2 - x1)
        h = np.maximum(0.0, y2 - y1)

        nms_boxes = np.stack([x1, y1, w, h], axis=1).tolist()
        nms_scores = confs_f.tolist()
        nms_classes = classes_f.astype(int).tolist()

        if hasattr(cv2.dnn, "NMSBoxesBatched"):
            indices = cv2.dnn.NMSBoxesBatched(
                nms_boxes, nms_scores, nms_classes,
                self.prob_threshold, self.nms_threshold,
            )
            keep = list(np.asarray(indices).reshape(-1)) if len(indices) else []
        else:
            keep = []
            for cls_id in set(nms_classes):
                cls_idx = [i for i, c in enumerate(nms_classes) if c == cls_id]
                sub_boxes = [nms_boxes[i] for i in cls_idx]
                sub_scores = [nms_scores[i] for i in cls_idx]
                res = cv2.dnn.NMSBoxes(
                    sub_boxes, sub_scores,
                    self.prob_threshold, self.nms_threshold,
                )
                if len(res):
                    for j in np.asarray(res).reshape(-1):
                        keep.append(cls_idx[int(j)])

        out = []
        for idx in keep:
            bx, by, bw_i, bh_i = nms_boxes[idx]
            if bw_i <= 0.0 or bh_i <= 0.0:
                continue
            out.append(_DetObject(
                label=nms_classes[idx],
                prob=float(nms_scores[idx]),
                rect=_DetRect(float(bx), float(by), float(bw_i), float(bh_i)),
            ))
        out.sort(key=lambda obj: obj.prob, reverse=True)
        return out

    def __call__(self, frame: np.ndarray) -> list:
        padded, scale, left, top, orig_w, orig_h = self._letterbox(frame)
        padded = np.ascontiguousarray(padded, dtype=np.uint8)
        mat_in = self.ncnn.Mat.from_pixels(
            padded,
            self.ncnn.Mat.PixelType.PIXEL_BGR2RGB,
            self.target_size,
            self.target_size,
        )
        mat_in.substract_mean_normalize(
            [0.0, 0.0, 0.0],
            [1.0 / 255.0, 1.0 / 255.0, 1.0 / 255.0],
        )
        ex = self.net.create_extractor()
        ex.input(self.input_name, mat_in)
        ret, mat_out = ex.extract(self.output_name)
        if ret != 0:
            raise RuntimeError(
                f"ncnn extract({self.output_name!r}) failed with rc={ret}"
            )
        return self._decode_predictions(
            np.array(mat_out), scale, left, top, orig_w, orig_h
        )


class PersonAIWorker:
    """
    Latest-frame asynchronous AI detector worker.
    Supports built-in ncnn.model_zoo NanoDet and custom Ultralytics YOLO11/YOLOv8
    ncnn exports (with ARMv8.2 FP16/INT8 options). Benchmarks NEON and Vulkan
    at startup when AI_BACKEND=compare, then selects the lower median latency.
    """

    def __init__(self, width, height):
        # Configure the Vulkan loader before importing/initializing ncnn.
        if AI_VULKAN_EXPERIMENTAL:
            os.environ.setdefault("PAN_I_WANT_A_BROKEN_VULKAN_DRIVER", "1")
        if AI_VULKAN_ICD and Path(AI_VULKAN_ICD).is_file():
            os.environ.setdefault("VK_DRIVER_FILES", AI_VULKAN_ICD)
        runtime_dir = os.getenv("XDG_RUNTIME_DIR", "")
        if not runtime_dir or not Path(runtime_dir).is_dir():
            uid = os.getuid() if hasattr(os, "getuid") else 0
            runtime_dir = f"/tmp/runtime-ncnn-{uid}"
            Path(runtime_dir).mkdir(mode=0o700, parents=True, exist_ok=True)
            try:
                os.chmod(runtime_dir, 0o700)
            except OSError:
                pass
            os.environ["XDG_RUNTIME_DIR"] = runtime_dir

        if AI_MODEL_TYPE not in ("nanodet", "yolo11", "yolov8", "yolo"):
            raise RuntimeError(
                f"AI_MODEL_TYPE={AI_MODEL_TYPE!r} invalid; expected nanodet or yolo11"
            )
        self.model_type = "yolo11" if AI_MODEL_TYPE in ("yolo11", "yolov8", "yolo") else "nanodet"

        try:
            import ncnn
            NanoDet = None
            if self.model_type == "nanodet":
                from ncnn.model_zoo.nanodet import NanoDet
        except Exception as exc:
            raise RuntimeError(
                "AI_ENABLED=1 but ncnn Python bindings/model_zoo are unavailable. "
                "Build/install ncnn with NCNN_PYTHON=ON; Vulkan comparison also "
                "requires NCNN_VULKAN=ON. Original motion-only mode is not used."
            ) from exc

        self.ncnn = ncnn
        self.NanoDet = NanoDet
        self.width = width
        self.height = height
        self.lock = threading.Lock()
        self.queue = queue.Queue(maxsize=1)
        self.stop_event = threading.Event()
        self.thread = None
        self.models = {}
        self.selected_backend = None
        self.last_boxes = []
        self.last_result_at = 0.0
        self.last_infer_ms = 0.0
        self.last_sequence = 0
        self.infer_count = 0
        self.infer_time_sum = 0.0
        self.infer_time_max = 0.0
        self.window_start = time.monotonic()
        self.window_count = 0
        self.queue_dropped = 0
        self.last_error = ""

        if AI_BACKEND not in ("compare", "neon", "vulkan"):
            raise RuntimeError("AI_BACKEND must be compare, neon, or vulkan")

        neon_supported = True
        try:
            neon_supported = bool(ncnn.cpu_support_arm_neon())
        except Exception:
            pass
        log(f"[AI] ncnn loaded; ARM NEON={neon_supported}")

        self._load_model("neon", use_gpu=False)

        vulkan_count = 0
        try:
            vulkan_count = int(ncnn.get_gpu_count())
        except Exception as exc:
            log(f"[AI] ncnn Vulkan device query unavailable: {exc}")

        if AI_BACKEND in ("compare", "vulkan") and vulkan_count > 0:
            try:
                self._load_model("vulkan", use_gpu=True)
            except Exception as exc:
                log(f"[AI] Vulkan model initialization failed: {type(exc).__name__}: {exc}")
        elif AI_BACKEND in ("compare", "vulkan"):
            log("[AI] ncnn reports no Vulkan device; Vulkan backend unavailable")

        if AI_MODEL_TYPE in ("yolo11", "yolov8", "yolo") and AI_BACKEND == "compare":
            log(
                "[AI] WARNING: AI_BACKEND=compare will benchmark experimental "
                "Vulkan/PanVK; if the process restarts right after "
                "'[AI-RAW] backend=vulkan', set AI_BACKEND=neon in .env"
            )
        if AI_BACKEND == "neon":
            self.selected_backend = "neon"
        elif AI_BACKEND == "vulkan":
            if "vulkan" not in self.models:
                raise RuntimeError(
                    "AI_BACKEND=vulkan requested but ncnn could not initialize PanVK"
                )
            self.selected_backend = "vulkan"
        else:
            self.selected_backend = self._benchmark_and_select()

        log(f"[AI] selected backend={self.selected_backend}")
        self.thread = threading.Thread(
            target=self._run,
            name="person-ai",
            daemon=True,
        )
        self.thread.start()

    def _load_model(self, backend, use_gpu):
        if self.model_type == "yolo11":
            detector = YOLO11NcnnDetector(
                ncnn_mod=self.ncnn,
                param_path=AI_MODEL_PARAM,
                bin_path=AI_MODEL_BIN,
                target_size=AI_MODEL_TARGET_SIZE,
                prob_threshold=AI_DETECTION_THRESHOLD,
                nms_threshold=AI_NMS_THRESHOLD,
                num_threads=AI_CPU_THREADS,
                use_gpu=use_gpu,
                use_fp16=AI_FP16,
                use_int8=AI_INT8,
                input_name=AI_MODEL_INPUT,
                output_name=AI_MODEL_OUTPUT,
            )
            self.models[backend] = detector
            log(
                f"[AI] YOLO11 ncnn model loaded: backend={backend}, "
                f"target={detector.target_size}, threads={AI_CPU_THREADS}, "
                f"fp16={AI_FP16}, int8={AI_INT8}, "
                f"in={detector.input_name}, out={detector.output_name}, "
                f"display_threshold={AI_DETECTION_THRESHOLD:.2f}"
            )
            return

        detector = self.NanoDet(
            target_size=AI_MODEL_TARGET_SIZE,
            prob_threshold=min(AI_MODEL_PROB_THRESHOLD, AI_DETECTION_THRESHOLD),
            nms_threshold=AI_NMS_THRESHOLD,
            num_threads=AI_CPU_THREADS,
            use_gpu=use_gpu,
        )
        self.models[backend] = detector
        log(
            f"[AI] NanoDet model loaded: backend={backend}, "
            f"target={AI_MODEL_TARGET_SIZE}, model_threshold={min(AI_MODEL_PROB_THRESHOLD, AI_DETECTION_THRESHOLD):.2f}, "
            f"display_threshold={AI_DETECTION_THRESHOLD:.2f}, threads={AI_CPU_THREADS}"
        )

    def _infer(self, backend, frame):
        started = time.perf_counter()
        model = self.models[backend]
        objects = model(frame)
        elapsed_ms = (time.perf_counter() - started) * 1000.0
        detections = []
        raw_summary = list(getattr(model, "last_raw_summary", []) or [])
        raw_max = float(getattr(model, "last_raw_max", 0.0) or 0.0)
        use_model_raw = hasattr(model, "last_raw_summary")
        for obj in objects:
            score = float(obj.prob)
            label_id = int(obj.label)
            if not use_model_raw:
                raw_max = max(raw_max, score)
                raw_summary.append((label_id, score))
            if score < AI_DETECTION_THRESHOLD:
                continue
            label_id = int(obj.label)
            if 0 <= label_id < len(COCO_CLASSES):
                label_name = COCO_CLASSES[label_id]
            else:
                label_name = f"Class-{label_id}"
            # ncnn.model_zoo returns Detect_Object instances. In current
            # ncnn builds the box is exposed as obj.rect=(x, y, w, h), not
            # obj.x/obj.y/obj.w/obj.h. Keep compatibility with both layouts.
            rect = getattr(obj, "rect", None)
            if rect is not None:
                if all(hasattr(rect, name) for name in ("x", "y")):
                    rx = float(rect.x)
                    ry = float(rect.y)
                    rw = float(getattr(rect, "width", getattr(rect, "w", 0.0)))
                    rh = float(getattr(rect, "height", getattr(rect, "h", 0.0)))
                else:
                    try:
                        rx, ry, rw, rh = (float(v) for v in rect[:4])
                    except Exception as rect_exc:
                        raise TypeError(
                            f"unsupported Detect_Object.rect={type(rect).__name__}: {rect!r}"
                        ) from rect_exc
            elif all(hasattr(obj, name) for name in ("x", "y", "w", "h")):
                rx, ry, rw, rh = (float(getattr(obj, name)) for name in ("x", "y", "w", "h"))
            else:
                attrs = [name for name in dir(obj) if not name.startswith("_")]
                raise TypeError(
                    "unsupported ncnn Detect_Object layout; "
                    f"type={type(obj).__name__}, attrs={attrs[:30]}"
                )

            # Reject malformed / empty boxes before clipping to the source frame.
            if not all(np.isfinite(v) for v in (rx, ry, rw, rh)) or rw <= 0 or rh <= 0:
                continue
            x1 = max(0, min(self.width - 1, int(round(rx))))
            y1 = max(0, min(self.height - 1, int(round(ry))))
            x2 = max(0, min(self.width, int(round(rx + rw))))
            y2 = max(0, min(self.height, int(round(ry + rh))))
            if x2 <= x1 or y2 <= y1:
                continue
            detections.append((x1, y1, x2 - x1, y2 - y1, score, label_id, label_name))
        detections.sort(key=lambda item: item[4], reverse=True)
        if AI_RAW_DIAGNOSTICS:
            now = time.monotonic()
            last = getattr(self, "_last_raw_diag", 0.0)
            if now - last >= 5.0:
                self._last_raw_diag = now
                top = sorted(raw_summary, key=lambda item: item[1], reverse=True)[:5]
                top_text = ", ".join(
                    f"{COCO_CLASSES[label] if 0 <= label < len(COCO_CLASSES) else label}:{score:.3f}"
                    for label, score in top
                ) or "none"
                log(
                    f"[AI-RAW] backend={backend} raw={len(raw_summary)} "
                    f"accepted={len(detections)} max={raw_max:.3f} "
                    f"threshold={AI_DETECTION_THRESHOLD:.2f} top=[{top_text}] "
                    f"frame={frame.shape[1]}x{frame.shape[0]} "
                    f"mean={float(np.mean(frame)):.1f}"
                )
        return detections[:AI_MAX_DETECTIONS], elapsed_ms

    def _benchmark_and_select(self):
        if "vulkan" not in self.models:
            log("[AI] comparison: Vulkan unavailable; using NEON")
            return "neon"

        sample = np.zeros((self.height, self.width, 3), dtype=np.uint8)
        timings = {}
        for backend in ("neon", "vulkan"):
            try:
                for _ in range(AI_BENCHMARK_WARMUP):
                    self._infer(backend, sample)
                values = []
                for _ in range(AI_BENCHMARK_RUNS):
                    _, elapsed = self._infer(backend, sample)
                    values.append(elapsed)
                timings[backend] = {
                    "median": statistics.median(values),
                    "mean": statistics.fmean(values),
                    "p95": sorted(values)[min(
                        len(values) - 1,
                        int(0.95 * (len(values) - 1))
                    )],
                }
                log(
                    f"[AI-BENCH] {backend}: "
                    f"median={timings[backend]['median']:.2f}ms "
                    f"mean={timings[backend]['mean']:.2f}ms "
                    f"p95={timings[backend]['p95']:.2f}ms "
                    f"fps={1000.0 / max(0.01, timings[backend]['mean']):.2f}"
                )
            except Exception as exc:
                log(f"[AI-BENCH] {backend} failed: {type(exc).__name__}: {exc}")

        if "neon" not in timings and "vulkan" not in timings:
            raise RuntimeError("Both NanoDet inference backends failed")
        if "vulkan" not in timings:
            return "neon"
        if "neon" not in timings:
            return "vulkan"
        return min(timings, key=lambda key: timings[key]["median"])

    def submit(self, frame):
        if self.stop_event.is_set():
            return
        # Own a stable frame copy; the caller reuses its FFmpeg byte buffer.
        item = frame.copy()
        try:
            self.queue.put_nowait(item)
        except queue.Full:
            try:
                self.queue.get_nowait()
            except queue.Empty:
                pass
            with self.lock:
                self.queue_dropped += 1
            try:
                self.queue.put_nowait(item)
            except queue.Full:
                with self.lock:
                    self.queue_dropped += 1

    def snapshot(self):
        with self.lock:
            boxes = list(self.last_boxes)
            age = (
                time.monotonic() - self.last_result_at
                if self.last_result_at else float("inf")
            )
            return {
                "boxes": boxes if age <= AI_RESULT_TTL else [],
                "age": age,
                "infer_ms": self.last_infer_ms,
                "sequence": self.last_sequence,
                "backend": self.selected_backend,
                "fps": self.window_count / max(
                    0.001, time.monotonic() - self.window_start
                ),
                "queue_dropped": self.queue_dropped,
                "error": self.last_error,
            }

    def _run(self):
        while not self.stop_event.is_set():
            try:
                frame = self.queue.get(timeout=0.25)
            except queue.Empty:
                continue

            with self.lock:
                backend = self.selected_backend
            try:
                boxes, elapsed_ms = self._infer(backend, frame)
            except Exception as exc:
                message = f"{type(exc).__name__}: {exc}"
                log(f"[AI] {backend} inference failed: {message}")
                # Runtime fallback is automatic if the selected PanVK path
                # fails after startup. Keep the service alive on ARM NEON.
                if backend == "vulkan" and "neon" in self.models:
                    with self.lock:
                        self.selected_backend = "neon"
                    log("[AI] falling back to ARM NEON")
                    try:
                        boxes, elapsed_ms = self._infer("neon", frame)
                    except Exception as cpu_exc:
                        with self.lock:
                            self.last_error = f"{type(cpu_exc).__name__}: {cpu_exc}"
                        continue
                else:
                    with self.lock:
                        self.last_error = message
                    continue

            with self.lock:
                self.last_boxes = boxes
                self.last_result_at = time.monotonic()
                self.last_infer_ms = elapsed_ms
                self.last_sequence += 1
                self.infer_count += 1
                self.window_count += 1
                self.infer_time_sum += elapsed_ms
                self.infer_time_max = max(self.infer_time_max, elapsed_ms)
                self.last_error = ""

            if time.monotonic() - self.window_start >= 5.0:
                with self.lock:
                    elapsed = max(0.001, time.monotonic() - self.window_start)
                    ai_fps = self.window_count / elapsed
                    avg_ms = self.infer_time_sum / max(1, self.window_count)
                    max_ms = self.infer_time_max
                    self.window_start = time.monotonic()
                    self.window_count = 0
                    self.infer_time_sum = 0.0
                    self.infer_time_max = 0.0
                log(
                    f"[AI] backend={self.selected_backend} "
                    f"fps={ai_fps:.2f} avg={avg_ms:.2f}ms max={max_ms:.2f}ms"
                )

    def stop(self):
        self.stop_event.set()
        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=2.0)


# ============================================================
# Motion detection
# ============================================================

# Reuse the morphology kernel instead of allocating one for every detection.
MOTION_KERNEL = cv2.getStructuringElement(
    cv2.MORPH_ELLIPSE,
    (MORPH_KERNEL_SIZE, MORPH_KERNEL_SIZE),
)


def detect_motion(gray1, gray2, gray3):
    diff1 = cv2.absdiff(gray1, gray2)
    diff2 = cv2.absdiff(gray2, gray3)

    _, mask1 = cv2.threshold(
        diff1,
        MOTION_THRESHOLD,
        255,
        cv2.THRESH_BINARY,
    )

    _, mask2 = cv2.threshold(
        diff2,
        MOTION_THRESHOLD,
        255,
        cv2.THRESH_BINARY,
    )

    motion = cv2.bitwise_and(mask1, mask2)

    motion = cv2.morphologyEx(
        motion,
        cv2.MORPH_OPEN,
        MOTION_KERNEL,
        iterations=1,
    )

    if DILATE_ITERATIONS:
        motion = cv2.dilate(
            motion,
            MOTION_KERNEL,
            iterations=DILATE_ITERATIONS,
        )

    contours, _ = cv2.findContours(
        motion,
        cv2.RETR_EXTERNAL,
        cv2.CHAIN_APPROX_SIMPLE,
    )

    boxes = []
    scale_x = WIDTH / DETECT_WIDTH
    scale_y = HEIGHT / DETECT_HEIGHT

    for contour in contours:
        area = cv2.contourArea(contour)
        if area < MIN_MOTION_AREA:
            continue

        x, y, w, h = cv2.boundingRect(contour)
        if w < 5 or h < 5:
            continue

        x1 = max(0, int(x * scale_x))
        y1 = max(0, int(y * scale_y))
        x2 = min(WIDTH - 1, int((x + w) * scale_x))
        y2 = min(HEIGHT - 1, int((y + h) * scale_y))

        boxes.append(
            (x1, y1, x2 - x1, y2 - y1, area)
        )

    boxes.sort(key=lambda item: item[4], reverse=True)
    return boxes[:MAX_MOTION_BOXES]


def merge_boxes(boxes):
    if not boxes:
        return []

    merged = [(x, y, w, h) for x, y, w, h, _ in boxes]
    p = BOX_MERGE_PADDING

    # Iterate until no pair overlaps/touches so bridging boxes (A-C-B) merge cleanly.
    changed = True
    while changed and len(merged) > 1:
        changed = False
        result = []
        for x, y, w, h in merged:
            x2 = x + w
            y2 = y + h
            did_merge = False
            for i, (ox, oy, ow, oh) in enumerate(result):
                ox2 = ox + ow
                oy2 = oy + oh
                if not (
                    x2 < ox - p or
                    x > ox2 + p or
                    y2 < oy - p or
                    y > oy2 + p
                ):
                    nx1 = min(x, ox)
                    ny1 = min(y, oy)
                    nx2 = max(x2, ox2)
                    ny2 = max(y2, oy2)
                    result[i] = (nx1, ny1, nx2 - nx1, ny2 - ny1)
                    did_merge = True
                    changed = True
                    break
            if not did_merge:
                result.append((x, y, w, h))
        merged = result

    return merged[:MAX_MOTION_BOXES]


# ============================================================
# Drawing
# ============================================================

_OUTLINE_OFFSETS = ((-1, 0), (1, 0), (0, -1), (0, 1))


def put_outlined_text(frame, text, origin, scale, color) -> None:
    """
    Draw text with a TRANSPARENT 1px outline (no background bar).

    OpenCV 5 shifts the text baseline when `thickness` differs, so the
    usual "thick black + thin white" pair renders as two misaligned
    copies of the text. Every putText() here uses thickness=1 and the
    outline is built from same-thickness copies at 1px cardinal offsets
    (5 calls/line instead of 9, ~44% less overlay CPU).
    """
    x, y = origin
    font = cv2.FONT_HERSHEY_SIMPLEX
    for dx, dy in _OUTLINE_OFFSETS:
        cv2.putText(
            frame, text, (x + dx, y + dy),
            font, scale, (0, 0, 0), 1, cv2.LINE_AA,
        )
    cv2.putText(
        frame, text, origin,
        font, scale, color, 1, cv2.LINE_AA,
    )


def draw_live_clock(frame, captured_at: float, loop_ms: float = 0.0) -> None:
    """
    Burn the sender wall clock into the frame.

    WARNING: this is the DRAW clock, NOT the CAPTURE clock. A frame that
    was captured 10s ago but only now reaches Python still gets a fresh
    SENT time here. "age" is only the Python queue wait, so neither value
    can detect an upstream (RTSP / FFmpeg / pipe) backlog. loop_ms is the
    PREVIOUS frame's main-loop wall time and CAN expose a stalled sender.
    """
    stamp = datetime.fromtimestamp(
        time.time()
    ).strftime("%H:%M:%S.%f")[:-3]
    age_ms = (time.monotonic() - captured_at) * 1000.0
    text = f"SENT {stamp} age={age_ms:.0f}ms loop={loop_ms:.0f}ms"

    # Transparent background: no bar, just outlined white text.
    put_outlined_text(
        frame,
        text,
        (5, HEIGHT - 6),
        0.40,
        (255, 255, 255),
    )


def draw_boxes(frame, detections) -> None:
    """Draw every detected COCO object with its name and confidence."""
    font_scale = max(0.34, min(0.55, round(WIDTH / 750.0, 2)))
    box_thickness = max(1, int(WIDTH / 200.0))
    best = max(detections, key=lambda item: item[4]) if detections else None

    for item in detections:
        x, y, w, h, score = item[:5]
        label_name = item[6] if len(item) > 6 else "Object"
        is_best = item is best
        color = (0, 220, 0) if not is_best else (0, 255, 255)
        x2 = min(WIDTH - 1, x + w)
        y2 = min(HEIGHT - 1, y + h)
        cv2.rectangle(frame, (x, y), (x2, y2), color, box_thickness)
        caption = f"{label_name} {score * 100:.1f}%"
        text_y = max(12, y - 4)
        (tw, th), baseline = cv2.getTextSize(
            caption, cv2.FONT_HERSHEY_SIMPLEX, font_scale, 1
        )
        # Solid dark label background improves legibility on bright scenes.
        bx1 = max(0, x)
        by1 = max(0, text_y - th - baseline - 2)
        bx2 = min(WIDTH - 1, bx1 + tw + 4)
        by2 = min(HEIGHT - 1, text_y + baseline)
        cv2.rectangle(frame, (bx1, by1), (bx2, by2), color, -1)
        cv2.putText(
            frame, caption, (bx1 + 2, text_y),
            cv2.FONT_HERSHEY_SIMPLEX, font_scale,
            (0, 0, 0), 1, cv2.LINE_AA,
        )


def draw_info(frame, brightness, detections, person_count, event_active, ai_state=None) -> None:
    """Show detection totals, top-ranked object, backend and AI FPS."""
    percent = brightness * 100.0 / 255.0
    scale = max(0.34, min(0.48, round(WIDTH / 800.0, 2)))
    y1 = int(HEIGHT * 0.075)
    y2 = int(HEIGHT * 0.16)
    y3 = int(HEIGHT * 0.245)
    put_outlined_text(frame, f"Brightness: {brightness:.1f} ({percent:.1f}%)", (8, y1), scale, (255, 255, 255))
    status = f"Objects: {len(detections)}  Persons: {person_count}"
    if event_active:
        status += " EVENT"
    put_outlined_text(frame, status, (8, y2), scale, (0, 255, 255))
    if detections:
        best = max(detections, key=lambda item: item[4])
        best_text = f"BEST: {best[6]} {best[4] * 100:.1f}%"
    else:
        best_text = "BEST: none"
    if ai_state:
        best_text += f"  AI:{ai_state.get('fps', 0.0):.1f}FPS {ai_state.get('backend', 'n/a')}"
        if ai_state.get("error"):
            best_text = "AI ERROR: " + str(ai_state["error"])[:70]
    put_outlined_text(frame, best_text, (8, y3), scale, (0, 255, 0))


# ============================================================
# Event segment manager
# ============================================================

@dataclass
class EventSession:
    event_id: int
    start_time: float
    event_dir: Path
    seen_sources: dict
    end_requested: bool = False
    end_time: float = 0.0
    finalize_after: float = 0.0
    next_part: int = 0
    copy_lock: threading.Lock = field(default_factory=threading.Lock, repr=False)


class EventSegmentManager:
    """
    Copies rolling MJPEG segments into per-event directories while motion is
    active. This means an event can last much longer than the rolling window
    without losing its earlier video and without storing frames in Python RAM.
    """

    def __init__(self, rolling_dir: Path, event_root: Path):
        self.rolling_dir = rolling_dir
        self.event_root = event_root
        self.lock = threading.Lock()
        self.sessions = {}
        self.next_id = 1
        self.callback = None

        self.thread = threading.Thread(
            target=self._run,
            name="segment-manager",
            daemon=True,
        )
        self.thread.start()

    def set_callback(self, callback):
        self.callback = callback

    def start_event(self, start_time: float) -> int:
        with self.lock:
            event_id = self.next_id
            self.next_id += 1

            event_dir = self.event_root / (
                f"event_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{event_id:04d}"
            )
            event_dir.mkdir(parents=True, exist_ok=True)

            session = EventSession(
                event_id=event_id,
                start_time=start_time,
                event_dir=event_dir,
                seen_sources={},
                next_part=0,
            )
            self.sessions[event_id] = session

        # Do NOT copy the rolling window here. This method is called from
        # the hot main loop; copying 20 MJPEG segments (several MB each at
        # q=1) would block live streaming for hundreds of ms. The background
        # _run() thread copies every session on its 0.2s tick, so the
        # pre-event window is captured within 200ms with zero loop cost.
        log(
            f"event session started: id={event_id}, "
            f"dir={event_dir}"
        )
        return event_id

    def request_finish(self, event_id: int, end_time: float) -> None:
        with self.lock:
            session = self.sessions.get(event_id)
            if session is None:
                return

            session.end_requested = True
            session.end_time = end_time
            # Wait for the current segment to roll/close cleanly.
            session.finalize_after = (
                time.time()
                + SEGMENT_SECONDS
                + 0.60
            )

    def _list_stable_segments(self):
        items = []

        try:
            paths = list(self.rolling_dir.glob("seg_*.mkv"))
        except OSError:
            return items

        now = time.time()
        all_segs = []

        for path in paths:
            try:
                st = path.stat()
            except OSError:
                continue

            if st.st_size <= 0:
                continue

            all_segs.append((st.st_mtime, path))

        if not all_segs:
            return items

        all_segs.sort(key=lambda item: item[0])
        # The newest segment is normally the file FFmpeg is STILL writing.
        # Copying it after only 0.15s of quietness can capture a truncated /
        # half-flushed Matroska file ("File ended prematurely"), which later
        # causes corrupt frames or duplicate out-of-order copies in concat.txt.
        # Only allow copying the newest segment if it has been untouched for
        # longer than a full segment period (e.g. input stalled or stopping).
        newest_idx = len(all_segs) - 1
        quiet_active_s = max(1.0, SEGMENT_SECONDS + 0.35)
        for idx, (mtime, path) in enumerate(all_segs):
            age = now - mtime
            if idx == newest_idx:
                if age < quiet_active_s:
                    continue
            elif age < 0.40:
                continue
            items.append((mtime, path))

        return items

    def _copy_segments_for_session(self, session: EventSession):
        with session.copy_lock:
            self._copy_segments_for_session_locked(session)

    def _copy_segments_for_session_locked(self, session: EventSession):
        segments = self._list_stable_segments()

        for mtime, src in segments:
            # Include the pre-event rolling window, then every later segment.
            if mtime < session.start_time - PRE_EVENT_SECONDS - SEGMENT_SECONDS:
                continue

            try:
                st_before = src.stat()
            except OSError:
                continue

            signature = (st_before.st_mtime_ns, st_before.st_size)
            source_key = src.name

            # A wrapped file name may be reused. Copy it again when its
            # timestamp/size changes.
            if session.seen_sources.get(source_key) == signature:
                continue

            dst = session.event_dir / (
                f"part_{session.next_part:05d}.mkv"
            )
            tmp = dst.with_name(dst.name + ".tmp")

            try:
                shutil.copyfile(src, tmp)
                st_after = src.stat()
                if (
                    st_after.st_mtime_ns != st_before.st_mtime_ns
                    or st_after.st_size != st_before.st_size
                ):
                    # Source was modified/overwritten mid-copy; discard and retry.
                    _silent_remove(str(tmp))
                    continue
                os.replace(tmp, dst)
            except OSError:
                _silent_remove(str(tmp))
                # The rolling file may be replaced while copying. Retry later.
                continue

            session.seen_sources[source_key] = signature
            session.next_part += 1

    def _finish_ready_sessions(self):
        ready = []
        now = time.time()

        # Snapshot sessions that are ready to finalize without holding
        # self.lock during segment file copies, so start_event() and
        # request_finish() on the hot main loop never block on disk I/O.
        with self.lock:
            candidates = [
                session
                for session in self.sessions.values()
                if session.end_requested
            ]

        done_ids = []
        for session in candidates:
            # Capture any final closed rolling segment first.
            self._copy_segments_for_session(session)

            if now < session.finalize_after:
                continue

            try:
                files = sorted(
                    session.event_dir.glob("part_*.mkv"),
                    key=lambda p: p.name,
                )
            except OSError:
                files = []

            done_ids.append((session.event_id, files))

        if done_ids:
            with self.lock:
                for event_id, files in done_ids:
                    session = self.sessions.pop(event_id, None)
                    if session is not None:
                        ready.append((session, files))

        for session, files in ready:
            if self.callback is not None:
                self.callback(
                    session,
                    files,
                )

    def _run(self):
        while not STOP_EVENT.is_set():
            with self.lock:
                sessions = list(self.sessions.values())

            for session in sessions:
                self._copy_segments_for_session(session)

            self._finish_ready_sessions()
            STOP_EVENT.wait(0.20)

    def close(self):
        if self.thread is not None and self.thread.is_alive():
            try:
                self.thread.join(timeout=1.5)
            except Exception:
                pass


def cleanup_event_dir(event_dir: Path) -> None:
    try:
        shutil.rmtree(event_dir)
    except OSError as exc:
        log(f"failed to remove event dir: {exc}")


# ============================================================
# Event MP4 encoding
# ============================================================

def encode_event_mp4(
    event_dir: Path,
    segment_files,
    output_path: str,
) -> bool:
    if not segment_files:
        log("event has no segments")
        return False

    concat_file = event_dir / "concat.txt"

    try:
        # Files are already copied out of the rolling directory, so wrapping
        # cannot modify them while the encoder reads them.
        # They are Matroska segments carrying MJPEG video.
        ordered = sorted(
            segment_files,
            key=lambda p: p.name,
        )

        with concat_file.open("w", encoding="ascii") as fp:
            for path in ordered:
                escaped = path.as_posix().replace("'", "'\\''")
                fp.write(f"file '{escaped}'\n")

        target_fps = max(1, LIVE_TIMELINE_FPS)
        gop = max(1, target_fps * 2)
        keyint_min = max(1, target_fps)

        command = [
            "ffmpeg",
            "-hide_banner",
            "-nostdin",
            "-loglevel", "warning",
            "-f", "concat",
            "-safe", "0",
            "-fflags", "+genpts",
            "-i", str(concat_file),
            "-an",
            # Explicitly convert full-range MJPEG (yuvj420p) to standard
            # limited-range yuv420p so Telegram / browsers / mobile decoders
            # do not misinterpret chroma range or fail on yuvj420p MP4s.
            "-vf", "scale=in_range=full:out_range=tv,format=yuv420p",
            "-color_range", "tv",
            *SYNC_CFR_ARGS,
            "-r", str(target_fps),
            "-c:v", EVENT_H264_ENCODER,
            "-g", str(gop),
            "-keyint_min", str(keyint_min),
            "-sc_threshold", "0",
            "-movflags", "+faststart",
            "-y", output_path,
        ]

        insert_at = command.index("-c:v") + 2
        if EVENT_H264_ENCODER == "libx264":
            x264_opts = [
                "-preset", EVENT_X264_PRESET,
                "-profile:v", "main",
            ]
            if EVENT_X264_TUNE:
                x264_opts += ["-tune", EVENT_X264_TUNE]
            if EVENT_X264_CRF > 0:
                x264_opts += ["-crf", str(EVENT_X264_CRF)]
                if EVENT_VIDEO_MAXRATE:
                    x264_opts += ["-maxrate", EVENT_VIDEO_MAXRATE]
                if EVENT_VIDEO_BUFSIZE:
                    x264_opts += ["-bufsize", EVENT_VIDEO_BUFSIZE]
            else:
                x264_opts += ["-b:v", EVENT_VIDEO_BITRATE]
            command[insert_at:insert_at] = x264_opts
        else:
            command[insert_at:insert_at] = ["-b:v", EVENT_VIDEO_BITRATE]

        if DEBUG:
            log("event ffmpeg: " + " ".join(command))

        process = subprocess.Popen(
            command,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )

        try:
            _, stderr = process.communicate(timeout=EVENT_ENCODE_TIMEOUT)
            rc = process.returncode
        except subprocess.TimeoutExpired:
            log(
                f"event ffmpeg timed out after {EVENT_ENCODE_TIMEOUT:.0f}s; "
                f"killing encoder"
            )
            stop_process(process, timeout=2.0)
            return False

        stderr_text = (
            stderr.decode("utf-8", errors="ignore").strip()
            if stderr else ""
        )
        # Filter out the harmless swscaler yuvj420p deprecation notice, but
        # log all other warnings (e.g. "File ended prematurely", corrupt
        # packets, DTS errors) even when rc == 0 so corruption is never hidden.
        important_warnings = [
            line.strip()
            for line in stderr_text.splitlines()
            if line.strip() and "deprecated pixel format used" not in line
        ]

        if rc == 0 and os.path.isfile(output_path):
            size = os.path.getsize(output_path)
            if size > 1000:
                if important_warnings:
                    log(
                        "event ffmpeg warnings: "
                        + " | ".join(important_warnings)[:1500]
                    )
                log(
                    f"event mp4 ready: "
                    f"{size / (1024 * 1024):.2f} MB"
                )
                return True

        if stderr_text:
            log(
                f"event ffmpeg: {stderr_text[:1500]}"
            )

        return False

    except Exception as exc:
        log(
            f"event mp4 encode failed: "
            f"{type(exc).__name__}: {exc}"
        )
        return False


def process_finished_event(
    session: EventSession,
    segment_files,
    telegram_worker: TelegramWorker,
    motion_count: int,
    publisher: Optional[MediaPublisher],
) -> None:
    event_dir = session.event_dir

    fd, mp4_path = tempfile.mkstemp(
        prefix="motion_",
        suffix=".mp4",
    )
    os.close(fd)

    try:
        ok = encode_event_mp4(
            event_dir,
            segment_files,
            mp4_path,
        )

        if not ok:
            try:
                os.remove(mp4_path)
            except OSError:
                pass
            return

        duration = max(
            0.0,
            session.end_time - session.start_time,
        )

        start_text = datetime.fromtimestamp(
            session.start_time
        ).strftime("%Y-%m-%d %H:%M:%S")

        # Publish BEFORE the Telegram worker takes ownership: it DELETES
        # the temp MP4 as soon as the upload finishes. Copying afterwards
        # would race with that delete.
        public_url = None
        if publisher is not None:
            try:
                public_url = publisher.publish_event_mp4(
                    mp4_path,
                    session,
                    motion_count,
                )
            except Exception as exc:
                log(
                    f"publish event mp4 failed: "
                    f"{type(exc).__name__}: {exc}"
                )

        caption = (
            "Person detection event\n"
            f"Time: {start_text}\n"
            f"Duration: about {duration:.1f}s\n"
            f"Person detections: {motion_count}\n"
            f"Video: {WIDTH}x{HEIGHT}@{LIVE_TIMELINE_FPS}fps"
        )
        if public_url:
            caption += f"\nReplay: {public_url}"

        if telegram_worker.submit(
            mp4_path,
            caption,
        ):
            mp4_path = None

    finally:
        cleanup_event_dir(event_dir)

        if mp4_path:
            try:
                os.remove(mp4_path)
            except OSError:
                pass


# ============================================================
# Main
# ============================================================

def main():
    live_queue_size = (
        LIVE_QUEUE_SIZE if LOW_LATENCY else FRAME_QUEUE_SIZE
    )
    # Push cap applies only BELOW the input frame rate. A cap >= INPUT_FPS
    # would gate frames on a grid as tight as the frame grid itself, where
    # ordinary arrival jitter makes the check randomly fail (at 24/24 the
    # measured tx wobbles around ~23fps instead of a clean 24). Treat it
    # as uncapped instead; tx then simply equals INPUT_FPS.
    tx_interval = (
        1.0 / LIVE_OUTPUT_FPS
        if 0 < LIVE_OUTPUT_FPS < INPUT_FPS
        else 0.0
    )
    next_tx_at = 0.0

    log("ARM64 RTSP person-AI monitor starting (low-latency live)")
    log(f"rtsp source: {_mask_url_credentials(RTSP_URL)} (transport={RTSP_TRANSPORT})")
    log(
        f"output: {WIDTH}x{HEIGHT}, nominal={FPS}fps, "
        f"capture={INPUT_FPS}fps, live_timeline={LIVE_TIMELINE_FPS}fps"
    )
    log(
        f"AI: enabled={AI_ENABLED} model={AI_MODEL_TYPE} backend={AI_BACKEND} "
        f"target={AI_MODEL_TARGET_SIZE} threads={AI_CPU_THREADS} "
        f"fp16={AI_FP16} int8={AI_INT8} "
        f"person_threshold={AI_PERSON_THRESHOLD:.2f} "
        f"motion_gate={AI_MOTION_GATE}"
    )
    if LOW_LATENCY:
        log(
            f"frame queue: {live_queue_size} frame(s), "
            f"latest-frame / drop-stale enabled"
        )
        log("live pacing: -re disabled, mux buffering disabled")
        log(
            f"live timeline: wall-clock PTS, {RAWVIDEO_WALLCLOCK_RATE}Hz time base "
            f"(effective push rate {LIVE_TIMELINE_FPS}fps)"
            if LIVE_WALLCLOCK_PTS
            else f"live timeline: monotonic frame-count PTS at {LIVE_TIMELINE_FPS}fps"
        )
        requested_hls_fps = os.getenv("HLS_FPS")
        if requested_hls_fps:
            try:
                if int(round(float(requested_hls_fps))) != HLS_FPS:
                    log(
                        f"WARNING: ignoring HLS_FPS={requested_hls_fps}; "
                        f"actual submitted rate is {LIVE_TIMELINE_FPS}fps, "
                        f"so HLS GOP rate is forced to {HLS_FPS}fps"
                    )
            except ValueError:
                log(f"WARNING: invalid HLS_FPS={requested_hls_fps}; using {HLS_FPS}")
    else:
        log(
            f"frame queue: {live_queue_size} frames, "
            f"legacy no-drop backpressure enabled"
        )
    if LIVE_CLOCK_OVERLAY:
        log(
            "diagnostic: SENT wall clock overlaid at bottom; "
            "compare it with a phone clock to measure real lag"
        )
    if UDP_VIDEO_URL_EXTRA:
        log(f"mirror UDP target: {UDP_VIDEO_URL_EXTRA}")
    if LIVE_OUTPUT_FPS > 0 and tx_interval > 0:
        log(
            f"push rate cap: {LIVE_OUTPUT_FPS:g} fps "
            f"(detector still runs at {INPUT_FPS})"
        )
    elif LIVE_OUTPUT_FPS > 0:
        log(
            f"push rate cap: {LIVE_OUTPUT_FPS:g} >= INPUT_FPS "
            f"{INPUT_FPS} -> uncapped, every frame is sent"
        )
    else:
        log("push rate cap: disabled (LIVE_OUTPUT_FPS=0)")
    log(
        f"upstream probe: healthy pipe_wait is ~{1000.0 / max(1, INPUT_FPS):.0f}ms "
        f"(pipe empty); ~0ms means backlog is growing"
    )
    if LIVE_OUTPUT_FPS > 0 and INPUT_FPS > 2 * LIVE_OUTPUT_FPS:
        log(
            f"WARNING: INPUT_FPS={INPUT_FPS} but push cap is "
            f"{LIVE_OUTPUT_FPS:g}fps; ~{(1 - LIVE_OUTPUT_FPS / INPUT_FPS) * 100:.0f}% "
            f"of decoded frames cross the rawvideo pipe "
            f"({WIDTH * HEIGHT * 3 * INPUT_FPS / 1e6:.1f} MB/s) only to be "
            f"discarded. If pipe_wait stays near 0ms, set INPUT_FPS=12 in .env"
        )
    log(
        f"AI input: {WIDTH}x{HEIGHT}, model target={AI_MODEL_TARGET_SIZE}, "
        f"backend={AI_BACKEND}"
    )
    log(
        f"AI filters: object_conf={AI_DETECTION_THRESHOLD:.2f}, "
        f"person_conf={AI_PERSON_THRESHOLD:.2f}, "
        f"person_min_h={AI_PERSON_MIN_HEIGHT}px, min_area={AI_PERSON_MIN_AREA}px, "
        f"aspect={AI_PERSON_MIN_ASPECT:.2f}-{AI_PERSON_MAX_ASPECT:.2f}, "
        f"temporal={AI_PERSON_CONFIRM_HITS}/{AI_PERSON_CONFIRM_WINDOW}"
    )
    log(
        f"event: pre={PRE_EVENT_SECONDS}s, "
        f"post={POST_EVENT_SECONDS}s, "
        f"max={MAX_EVENT_SECONDS}s"
    )
    log(
        f"mjpeg encoder: {MJPEG_ENCODER}, q={MJPEG_QUALITY}"
    )
    log(
        f"event h264 encoder: {EVENT_H264_ENCODER}"
    )
    log(
        f"telegram timeouts: connect={TELEGRAM_CONNECT_TIMEOUT}s "
        f"read={TELEGRAM_READ_TIMEOUT}s retries={TELEGRAM_MAX_RETRIES}"
    )
    if SNAPSHOT_NOTIFY:
        log(
            f"snapshot notify: on, min interval="
            f"{SNAPSHOT_MIN_INTERVAL:.0f}s, "
            f"quiet hours={NOTIFY_QUIET_HOURS or 'none'}"
        )

    # Load and benchmark both inference backends before opening RTSP/FFmpeg
    # processes. A missing ncnn runtime/model therefore fails cleanly without
    # leaving stream subprocesses behind.
    ai_worker = PersonAIWorker(WIDTH, HEIGHT) if AI_ENABLED else None
    system_metrics = ProcessMetrics()
    last_ai_sequence = 0
    last_ai_submit_at = 0.0
    last_person_seen = 0.0
    last_gate_motion_at = 0.0
    ai_idle_interval = (1.0 / AI_IDLE_SUBMIT_FPS) if AI_IDLE_SUBMIT_FPS > 0 else 0.0
    person_temporal_filter = PersonTemporalFilter()

    publisher = None
    hls_publisher = None
    hls_active = False
    if PUBLISH_ENABLED:
        publisher = MediaPublisher(PUBLISH_DIR)
        hls_publisher = HlsPublisher(publisher.hls_dir)
        log(f"cdn origin dir: {publisher.root}")
        if PUBLIC_BASE_URL:
            log(f"cdn base url: {PUBLIC_BASE_URL}")
        log(
            "cdn urls: hls/stream.m3u8 (live), "
            "stream.mp4 (latest event / no-cache), "
            "events/*.mp4 (immutable), latest.json, latest.jpg"
        )
        if HLS_ENABLED:
            log(
                f"hls: 1 RTSP session, queue={HLS_QUEUE_SIZE} frame(s), "
                f"wall-clock PTS={LIVE_WALLCLOCK_PTS}, "
                f"timebase={RAWVIDEO_INPUT_RATE}Hz, GOP rate={HLS_FPS}fps, "
                f"segment={HLS_TIME:g}s x {HLS_LIST_SIZE}, "
                f"encoder={HLS_H264_ENCODER}"
            )
            hls_publisher.start()
            hls_active = True
        else:
            log("hls: disabled (HLS_ENABLED=0)")
    else:
        log("cdn publishing: disabled (PUBLISH_ENABLED=0)")

    rolling_dir = ensure_dir(ROLLING_SEGMENT_DIR)
    event_root = ensure_dir(EVENT_SEGMENT_DIR)
    cleanup_rolling_dir(rolling_dir)
    cleanup_stale_event_dirs(event_root)

    telegram = TelegramClient(
        TELEGRAM_BOT_TOKEN,
        TELEGRAM_CHAT_ID,
        TELEGRAM_SOCKS5,
    )

    try:
        telegram.check_socks_support()
    except RuntimeError as exc:
        log(f"FATAL: {exc}")
        if ai_worker is not None:
            ai_worker.stop()
        return

    if not telegram.test_proxy():
        log(
            "WARNING: Telegram SOCKS5 proxy test failed. "
            "Uploads will likely fail until the proxy is fixed. "
            "Check TELEGRAM_SOCKS5, network reachability, and proxy auth."
        )
        # Continue anyway - the monitor itself is still useful without Telegram.

    telegram_worker = TelegramWorker(telegram)
    snapshot_notifier = SnapshotNotifier(
        telegram_worker,
        publisher,
    )

    # Both FFmpeg processes are restartable. Previously the output ffmpeg
    # exiting or a broken stdin simply broke the main loop and killed the
    # whole monitor. A UDP receiver going away / a slow disk should not take
    # down the live pipeline, so restart it with backoff instead.
    decoder = start_input_ffmpeg()
    encoder = start_output_ffmpeg(rolling_dir)
    output_writer = OutputFrameWriter(encoder)
    output_writer.start()
    log(
        f"output writer: async latest-frame queue=1, "
        f"AI inference cap={AI_SUBMIT_FPS:.1f}fps"
    )
    frame_clock = FrameClock()
    live_stats = LiveStats()
    output_restart_delay = RTSP_RECONNECT_DELAY

    def restart_output_ffmpeg(reason: str) -> bool:
        """
        Replace a dead/stuck output ffmpeg.
        Returns True to keep running (even on transient failure, caller
        retries with backoff), or False only when STOP_EVENT is set.
        """
        nonlocal encoder, output_restart_delay
        log(f"output ffmpeg failed ({reason}); restarting in "
            f"{output_restart_delay:.1f}s")
        # The writer thread may currently own stdin's BufferedWriter lock.
        # Terminate the process first to unblock it; never close stdin here.
        stop_process(encoder, close_stdin=False, timeout=2.0)

        if STOP_EVENT.wait(output_restart_delay):
            return False

        try:
            encoder = start_output_ffmpeg(rolling_dir)
            output_writer.set_process(encoder)
            threading.Thread(
                target=stderr_reader,
                args=(encoder, "OUTPUT"),
                daemon=True,
            ).start()
            output_restart_delay = RTSP_RECONNECT_DELAY
            log("output ffmpeg restarted")
            return True
        except Exception as exc:
            log(
                f"output ffmpeg restart failed: "
                f"{type(exc).__name__}: {exc} (will retry)"
            )
            output_restart_delay = min(
                output_restart_delay * 1.5,
                RTSP_RECONNECT_MAX_DELAY,
            )
            return True


    def start_decoder_reader(current_decoder):
        reader_stop_event = threading.Event()
        # Give the fresh process a full stall window to connect and start
        # delivering frames before the watchdog can consider it stalled.
        frame_clock.touch()
        thread = threading.Thread(
            target=frame_reader_worker,
            args=(
                current_decoder,
                frame_size,
                frame_queue,
                STOP_EVENT,
                reader_stop_event,
                frame_clock,
                live_stats,
                LOW_LATENCY,
            ),
            name="frame-reader",
            daemon=True,
        )
        thread.start()
        return thread, reader_stop_event

    threading.Thread(
        target=stderr_reader,
        args=(encoder, "OUTPUT"),
        daemon=True,
    ).start()

    # Event manager callback is bound after the manager exists.
    event_manager = EventSegmentManager(
        rolling_dir,
        event_root,
    )

    # Main-thread event state.
    event_active = False
    event_id = None
    event_start_time = 0.0
    last_motion_time = 0.0
    event_motion_count = 0
    event_count_lock = threading.Lock()
    event_count_by_id = {}

    def event_ready_callback(session, files):
        with event_count_lock:
            motion_count = event_count_by_id.pop(
                session.event_id,
                0,
            )

        threading.Thread(
            target=process_finished_event,
            args=(
                session,
                files,
                telegram_worker,
                motion_count,
                publisher,
            ),
            name=f"event-worker-{session.event_id}",
            daemon=True,
        ).start()

    event_manager.set_callback(
        event_ready_callback
    )

    prev_prev_gray = None
    prev_gray = None
    current_boxes = []
    current_person_boxes = []
    last_brightness = 0.0

    frame_index = 0
    motion_confirm_count = 0
    frame_size = WIDTH * HEIGHT * 3
    frame_queue = queue.Queue(maxsize=live_queue_size)

    # Start stderr logging for the first decoder.
    threading.Thread(
        target=stderr_reader,
        args=(decoder, "INPUT"),
        daemon=True,
    ).start()

    # Start the first reader after frame_size/frame_queue exist.
    reader_thread, reader_stop_event = start_decoder_reader(decoder)

    # Prevent an input reconnect from hammering the RTSP server.
    reconnect_delay = RTSP_RECONNECT_DELAY

    stat_start = time.monotonic()
    stat_frames = 0
    stat_tx = 0
    stat_age_sum = 0.0
    stat_age_max = 0.0
    stat_loop_sum = 0.0
    stat_loop_max = 0.0
    prev_loop_ms = 0.0
    last_stall_restart = 0.0
    total_frames = 0
    stat_stale = 0
    last_source_color_log = 0.0
    force_reconnect = False
    try:
        while not STOP_EVENT.is_set():
            if (
                encoder.poll() is not None
                or output_writer.broken_event.is_set()
                or output_writer.stalled()
            ):
                reason = (
                    "broken/stalled stdin"
                    if output_writer.broken_event.is_set() or output_writer.stalled()
                    else "process exited"
                )
                if not restart_output_ffmpeg(reason):
                    break
                continue

            # RTSP input may legitimately disappear temporarily. Reconnect
            # only the input side; do not stop the monitor/output pipeline.
            #
            # The stalled() check is what actually fixes "no auto-recovery
            # after the upstream RTSP restarts": in that scenario FFmpeg's
            # process can stay running and the reader thread can stay
            # "alive" (blocked in a blocking read()) forever, so neither of
            # the other two conditions would ever fire on their own.
            is_stalled = frame_clock.stalled(RTSP_STALL_TIMEOUT)
            if (
                force_reconnect
                or decoder.poll() is not None
                or not reader_thread.is_alive()
                or is_stalled
            ):
                if force_reconnect:
                    log("reconnecting RTSP input (forced backlog/stall flush)")
                elif is_stalled and decoder.poll() is None:
                    log(
                        f"input ffmpeg produced no data for "
                        f"{RTSP_STALL_TIMEOUT:.0f}s (likely stalled after "
                        f"upstream restart); forcing reconnect"
                    )
                else:
                    log("input ffmpeg/reader stopped; reconnecting RTSP")
                force_reconnect = False

                reader_stop_event.set()
                # Stop decoder FIRST so any blocking stdout.readinto() in
                # reader_thread unblocks immediately via EOF instead of
                # waiting out the full join timeout.
                stop_process(decoder, timeout=2.0)

                try:
                    reader_thread.join(timeout=1.0)
                except Exception:
                    pass

                if decoder.stdout is not None:
                    try:
                        decoder.stdout.close()
                    except Exception:
                        pass

                prev_prev_gray = None
                prev_gray = None
                motion_confirm_count = 0
                current_boxes = []
                current_person_boxes = []
                person_temporal_filter.tracks.clear()

                if STOP_EVENT.wait(reconnect_delay):
                    break

                reconnect_delay = min(
                    reconnect_delay * 1.5,
                    RTSP_RECONNECT_MAX_DELAY,
                )

                try:
                    decoder = start_input_ffmpeg()

                    threading.Thread(
                        target=stderr_reader,
                        args=(decoder, "INPUT"),
                        daemon=True,
                    ).start()

                    reader_thread, reader_stop_event = start_decoder_reader(decoder)

                    # A successful reconnect should immediately return the
                    # retry interval to its normal value.
                    reconnect_delay = RTSP_RECONNECT_DELAY
                    log("RTSP input reconnected")
                except Exception as exc:
                    log(
                        f"RTSP reconnect failed: "
                        f"{type(exc).__name__}: {exc}"
                    )
                    continue

            try:
                raw, captured_at = frame_queue.get(timeout=1.0)
            except queue.Empty:
                continue

            loop_start = time.monotonic()
            frame_age_ms = (time.monotonic() - captured_at) * 1000.0

            # Drop stale frames BEFORE any work. A frame that waited too
            # long is already old news: pushing it shows delayed video, and
            # running motion detection on it produces bogus "violent motion"
            # because the three-frame diff now spans hundreds of ms. That
            # false positive starts an event (and a snapshot) on every stall.
            # Clear the detection history too, so the next fresh frame does
            # not diff against an ancient baseline.
            if MAX_FRAME_AGE_MS > 0 and frame_age_ms > MAX_FRAME_AGE_MS:
                stat_stale += 1
                live_stats.add_drop()
                prev_prev_gray = None
                prev_gray = None
                motion_confirm_count = 0
                continue

            stat_age_sum += frame_age_ms
            stat_age_max = max(stat_age_max, frame_age_ms)

            frame_view = np.frombuffer(
                raw,
                dtype=np.uint8,
            ).reshape((HEIGHT, WIDTH, 3))
            # raw is a WRITABLE bytearray now, so this view is writable:
            # motion detection / brightness below only READ it, then the
            # overlay for transmitted frames is drawn IN PLACE and the
            # encoder gets a flat zero-copy view of the same buffer.
            frame = frame_view

            # Diagnose whether the decoded RTSP source itself occasionally
            # becomes monochrome/near-blank. UDP and HLS share this source;
            # if both look gray, this distinguishes upstream decode/camera
            # output from downstream encoder/transport color handling.
            color_now = time.monotonic()
            if color_now - last_source_color_log >= 2.0:
                source_chroma, source_luma_std = sampled_bgr_stats(frame_view)
                color_note = " LOW_CHROMA" if source_chroma < 5.0 else ""
                flat_note = " LOW_DETAIL" if source_luma_std < 4.0 else ""
                log(
                    f"source_color chroma_mean={source_chroma:.1f} "
                    f"luma_std={source_luma_std:.1f}"
                    f"{color_note}{flat_note}"
                )
                last_source_color_log = color_now

            # Decide FIRST whether this frame will be transmitted. With the
            # 24/24 config every frame is pushed; with a lower cap (e.g.
            # LIVE_OUTPUT_FPS=6 at INPUT_FPS=24) ~75% are dropped. Skipping
            # frame.copy() + 27 putText() calls on dropped frames is a real
            # but small saving (~0.163ms/frame measured), and it also keeps
            # detection sensitivity unchanged at full INPUT_FPS.
            push_frame = True
            if tx_interval:
                tx_now = time.monotonic()
                if tx_now < next_tx_at:
                    push_frame = False
                else:
                    # Absolute grid: advance exactly ONE slot per push, so
                    # the average rate equals the cap no matter how the
                    # frame arrival jitters. (The old relative anchor
                    # "next = push_time + interval" lost a slot whenever a
                    # frame arrived just before the grid, which is why a
                    # 6fps cap once measured 5.00fps in the tx= log.)
                    next_tx_at += tx_interval
                    if next_tx_at < tx_now:
                        # A stall left the grid behind real time; re-anchor
                        # to now instead of bursting through missed slots.
                        next_tx_at = tx_now + tx_interval

            now = time.time()

            # ----------------------------------------------------
            # Brightness (+ optional 3-frame motion gate for AI).
            # ----------------------------------------------------
            if frame_index % max(1, DETECT_EVERY_N_FRAMES) == 0:
                gray_small = cv2.cvtColor(frame_view, cv2.COLOR_BGR2GRAY)
                gray_small = cv2.resize(
                    gray_small,
                    (DETECT_WIDTH, DETECT_HEIGHT),
                    interpolation=cv2.INTER_AREA,
                )
                if AI_MOTION_GATE and ai_worker is not None:
                    gray_blur = cv2.GaussianBlur(gray_small, (3, 3), 0)
                    if prev_prev_gray is not None and prev_gray is not None:
                        if detect_motion(prev_prev_gray, prev_gray, gray_blur):
                            last_gate_motion_at = time.monotonic()
                    prev_prev_gray = prev_gray
                    prev_gray = gray_blur
                brightness = float(cv2.mean(gray_small)[0])
                last_brightness = brightness
            else:
                brightness = last_brightness

            # ----------------------------------------------------
            # Continuous AI COCO object detection (person events remain person-only).
            # The worker owns a one-slot latest-frame queue; inference
            # never blocks the RTSP / UDP / HLS main loop.
            # ----------------------------------------------------
            new_ai_result = False
            ai_gate_state = "off"
            if ai_worker is not None:
                ai_submit_now = time.monotonic()
                if AI_MOTION_GATE:
                    motion_hot = (
                        event_active
                        or (
                            last_gate_motion_at > 0.0
                            and (ai_submit_now - last_gate_motion_at) <= AI_MOTION_GATE_HOLD_S
                        )
                    )
                    if motion_hot:
                        ai_gate_state = "active"
                        submit_interval = AI_SUBMIT_INTERVAL
                    else:
                        ai_gate_state = "idle"
                        submit_interval = ai_idle_interval
                else:
                    submit_interval = AI_SUBMIT_INTERVAL

                if (
                    submit_interval > 0.0
                    and (ai_submit_now - last_ai_submit_at) >= submit_interval
                ):
                    ai_worker.submit(frame_view)
                    last_ai_submit_at = ai_submit_now
                ai_state = ai_worker.snapshot()
                if ai_state["sequence"] != last_ai_sequence:
                    last_ai_sequence = ai_state["sequence"]
                    new_ai_result = True
                    raw_boxes = list(ai_state["boxes"])
                    person_candidates = []
                    for item in raw_boxes:
                        if len(item) <= 5 or item[5] != 0 or item[4] < AI_PERSON_THRESHOLD:
                            continue
                        x, y, w, h, score = item[:5]
                        area = w * h
                        aspect = w / max(1.0, float(h))
                        if AI_PERSON_MIN_HEIGHT and h < AI_PERSON_MIN_HEIGHT:
                            continue
                        if AI_PERSON_MIN_AREA and area < AI_PERSON_MIN_AREA:
                            continue
                        if aspect < AI_PERSON_MIN_ASPECT or aspect > AI_PERSON_MAX_ASPECT:
                            continue
                        person_candidates.append(item)

                    current_person_boxes = person_temporal_filter.update(person_candidates)
                    # Hide unconfirmed person candidates from the overlay, but
                    # retain other COCO classes at the stricter display threshold.
                    non_person_boxes = [item for item in raw_boxes
                                        if len(item) > 5 and item[5] != 0]
                    current_boxes = non_person_boxes + current_person_boxes
                    current_boxes.sort(key=lambda item: item[4], reverse=True)
                    current_boxes = current_boxes[:AI_MAX_DETECTIONS]
                    if current_person_boxes:
                        last_person_seen = time.monotonic()
                else:
                    # Keep the last confirmed result only while it remains fresh.
                    if ai_state["age"] <= AI_RESULT_TTL:
                        current_person_boxes = [item for item in current_boxes
                                                if len(item) > 5 and item[5] == 0]
                    else:
                        current_boxes = []
                        current_person_boxes = []
                        person_temporal_filter.tracks.clear()
                confirmed_motion = bool(current_person_boxes)
            else:
                current_boxes = []
                current_person_boxes = []
                confirmed_motion = False


            # ----------------------------------------------------
            # Event state (does not need a writable frame).
            # ----------------------------------------------------
            event_started_now = False
            new_positive_ai_result = (
                ai_worker is not None
                and new_ai_result
                and bool(current_person_boxes)
                and ai_state["age"] <= AI_RESULT_TTL
            )
            if confirmed_motion:
                if not event_active:
                    event_active = True
                    event_start_time = max(
                        0.0,
                        now - PRE_EVENT_SECONDS,
                    )
                    last_motion_time = now
                    event_motion_count = len(current_person_boxes)

                    event_id = event_manager.start_event(
                        event_start_time
                    )

                    with event_count_lock:
                        event_count_by_id[
                            event_id
                        ] = event_motion_count

                    log(
                        f"person event start: id={event_id}"
                    )
                    event_started_now = True
                elif new_positive_ai_result:
                    last_motion_time = now
                    event_motion_count = max(
                        event_motion_count,
                        len(current_person_boxes),
                    )

                    if event_id is not None:
                        with event_count_lock:
                            event_count_by_id[
                                event_id
                            ] = event_motion_count

            # ----------------------------------------------------
            # Overlay ONLY for frames that are sent (or for the one
            # frame an event-start snapshot needs). raw is writable,
            # so the overlay is drawn IN PLACE - no full-frame copy.
            # put_outlined_text() draws each line 9 times (8 neighbours
            # + foreground), so with a push cap below INPUT_FPS this
            # also skips all putText work on dropped frames.
            # ----------------------------------------------------
            need_annotate = push_frame or event_started_now
            if need_annotate:
                frame = frame_view
                draw_boxes(frame, current_boxes)
                draw_info(
                    frame,
                    brightness,
                    current_boxes,
                    len(current_person_boxes),
                    event_active,
                    ai_state if ai_worker is not None else None,
                )
                if LIVE_CLOCK_OVERLAY:
                    draw_live_clock(
                        frame, captured_at, prev_loop_ms
                    )

            # Instant Telegram snapshot on the FULLY annotated frame.
            # Runs once per event, never in the per-frame live path.
            if event_started_now:
                snapshot_notifier.on_event_start(
                    frame,
                    event_id,
                    brightness,
                    len(current_person_boxes),
                )

            # ----------------------------------------------------
            # One raw BGR write. FFmpeg performs the only MJPEG
            # encode and also writes the UDP live stream.
            #
            # Push-rate cap: AI inference runs asynchronously and independently;
            # only the copy / overlay / write are skipped on dropped
            # frames, so detection sensitivity is unchanged.
            # ----------------------------------------------------
            if push_frame:
                # Snapshot once into immutable bytes before handing the frame
                # to two independent writer threads. This removes any chance
                # that a writable NumPy/raw buffer is changed while either
                # FFmpeg process is consuming it. At 320x240 this copy is small
                # (230,400 bytes/frame) and bounded by the output FPS.
                payload = frame_view.tobytes(order="C")
                if len(payload) != frame_size:
                    log(
                        f"drop malformed output frame: {len(payload)} bytes; "
                        f"expected {frame_size}"
                    )
                else:
                    output_writer.submit(payload)
                    stat_tx += 1
                    if hls_active:
                        hls_publisher.submit(payload)

            # ----------------------------------------------------
            # Event end decision. The manager will wait for the
            # current rolling segment to close before finalizing.
            # ----------------------------------------------------
            if event_active:
                if (
                    now - event_start_time
                    >= MAX_EVENT_SECONDS
                ):
                    end_time = now
                    log(
                        f"max event duration reached: id={event_id}"
                    )

                    if event_id is not None:
                        event_manager.request_finish(
                            event_id,
                            end_time,
                        )

                    event_active = False
                    event_start_time = 0.0
                    last_motion_time = 0.0
                    event_motion_count = 0
                    event_id = None

                elif (
                    last_motion_time > 0
                    and now - last_motion_time
                    >= POST_EVENT_SECONDS
                ):
                    end_time = now

                    log(
                        f"person event end: id={event_id}"
                    )

                    if event_id is not None:
                        event_manager.request_finish(
                            event_id,
                            end_time,
                        )

                    event_active = False
                    event_start_time = 0.0
                    last_motion_time = 0.0
                    event_motion_count = 0
                    event_id = None

            # ----------------------------------------------------
            # Optional preview.
            # ----------------------------------------------------
            if DISPLAY:
                # frame_view is writable now, so imshow() accepts it
                # whether or not this frame was annotated.
                cv2.imshow("RTSP Motion", frame_view)
                key = cv2.waitKey(1) & 0xFF
                if key in (27, ord("q")):
                    STOP_EVENT.set()
                    break

            prev_loop_ms = (time.monotonic() - loop_start) * 1000.0
            stat_loop_sum += prev_loop_ms
            stat_loop_max = max(stat_loop_max, prev_loop_ms)

            frame_index += 1
            total_frames += 1
            stat_frames += 1

            elapsed = time.monotonic() - stat_start
            if elapsed >= 5.0:
                avg_age = stat_age_sum / max(1, stat_frames)
                avg_loop = stat_loop_sum / max(1, stat_frames)
                dropped = live_stats.take_dropped()
                pipe_wait, drain_pct = live_stats.take_pipe()

                # A stalled main loop means the sender is not keeping up.
                # Reconnecting the RTSP input discards every buffered frame
                # upstream of Python, which no queue tuning can do.
                if (
                    INPUT_STALL_RESTART
                    and stat_loop_max >= LOOP_STALL_RESTART_MS
                    and time.monotonic() - last_stall_restart
                    >= LOOP_STALL_COOLDOWN_S
                ):
                    last_stall_restart = time.monotonic()
                    log(
                        f"main loop stalled {stat_loop_max:.0f}ms; "
                        f"forcing RTSP reconnect to flush upstream backlog"
                    )
                    force_reconnect = True

                # Upstream pipe backlog is invisible to age/lag/loop metrics.
                # When read_exact() keeps returning instantly, the OS pipe is
                # never empty and FFmpeg (plus the RTSP socket buffers behind
                # it) is replaying frames produced seconds ago. No downstream
                # queue tuning can flush those bytes; only reconnecting the
                # RTSP input discards them and pulls the picture back to now.
                if (
                    PIPE_BACKLOG_RESTART
                    and stat_frames >= INPUT_FPS * 2
                    and pipe_wait < PIPE_BACKLOG_MS
                    and drain_pct > 80.0
                    and time.monotonic() - last_stall_restart
                    >= LOOP_STALL_COOLDOWN_S
                ):
                    last_stall_restart = time.monotonic()
                    log(
                        f"upstream pipe full (wait={pipe_wait:.0f}ms, "
                        f"instant reads={drain_pct:.0f}%); forcing RTSP "
                        f"reconnect to flush buffered frames"
                    )
                    force_reconnect = True

                ai_state = ai_worker.snapshot() if ai_worker is not None else {}
                resource_state = system_metrics.sample()
                ai_fps = float(ai_state.get("fps", 0.0))
                ai_ms = float(ai_state.get("infer_ms", 0.0))
                cpu_pct = resource_state.get("cpu_pct")
                rss_mb = resource_state.get("rss_mb", 0.0)
                cgroup_mem_mb = resource_state.get("cgroup_mem_mb")
                gpu_load = resource_state.get("gpu_load")
                cpu_text = f"{cpu_pct:.1f}%" if cpu_pct is not None else "n/a"
                gpu_text = f"{gpu_load:.0f}%" if gpu_load is not None else "n/a"
                mem_text = (
                    f"{cgroup_mem_mb:.1f}MB"
                    if cgroup_mem_mb is not None else f"{rss_mb:.1f}MB"
                )
                ai_err = str(ai_state.get("error", "") or "").strip()
                ai_err_text = f" ai_err={ai_err[:120]}" if ai_err else ""
                ai_gate_text = f" ai_gate={ai_gate_state}" if AI_MOTION_GATE else ""
                log(
                    f"fps={stat_frames / elapsed:.2f} "
                    f"tx={stat_tx / elapsed:.2f} "
                    f"infps={INPUT_FPS} "
                    f"pipe_wait={pipe_wait:.0f}ms "
                    f"drain={drain_pct:.0f}% "
                    f"dropped={dropped} "
                    f"stale={stat_stale} "
                    f"hlsq={hls_publisher.take_dropped() if hls_active else 0} "
                    f"udpq={output_writer.take_dropped()} "
                    f"lag_avg={avg_age:.0f}ms "
                    f"lag_max={stat_age_max:.0f}ms "
                    f"loop_avg={avg_loop:.0f}ms "
                    f"loop_max={stat_loop_max:.0f}ms "
                    f"ai_model={AI_MODEL_TYPE} "
                    f"ai_backend={ai_state.get('backend', 'off')} "
                    f"ai_fps={ai_fps:.2f} ai_ms={ai_ms:.1f} "
                    f"ai_qdrop={ai_state.get('queue_dropped', 0)}"
                    f"{ai_gate_text} "
                    f"cpu={cpu_text} mem={mem_text} py_rss={rss_mb:.1f}MB gpu={gpu_text} "
                    f"objects={len(current_boxes)} person={len(current_person_boxes)} "
                    f"event={event_active}"
                    f"{ai_err_text}"
                )
                stat_frames = 0
                stat_tx = 0
                stat_age_sum = 0.0
                stat_age_max = 0.0
                stat_loop_sum = 0.0
                stat_loop_max = 0.0
                stat_stale = 0
                stat_start = time.monotonic()

    except KeyboardInterrupt:
        STOP_EVENT.set()

    except Exception as exc:
        log(
            f"main loop error: "
            f"{type(exc).__name__}: {exc}"
        )

    finally:
        log("stopping")
        STOP_EVENT.set()
        if ai_worker is not None:
            ai_worker.stop()

        # Stop the independent HLS process first so it cannot leave a
        # "live" playlist pointing at a publisher that no longer exists.
        if hls_publisher is not None:
            try:
                hls_publisher.close()
            except Exception as exc:
                log(
                    f"hls publisher stop error: "
                    f"{type(exc).__name__}: {exc}"
                )

        # If an event is active, ask the manager to finish what it has.
        if event_active and event_id is not None:
            try:
                event_manager.request_finish(
                    event_id,
                    time.time(),
                )
            except Exception:
                pass

        try:
            reader_stop_event.set()
        except Exception:
            pass

        stop_process(decoder, timeout=2.0)

        try:
            if reader_thread.is_alive():
                reader_thread.join(timeout=1.0)
        except Exception:
            pass

        try:
            if decoder.stdout:
                decoder.stdout.close()
        except Exception:
            pass

        try:
            output_writer.close(terminate_process=True)
        except Exception as exc:
            log(f"output writer stop error: {type(exc).__name__}: {exc}")

        try:
            event_manager.close()
        except Exception:
            pass

        if DISPLAY:
            try:
                cv2.destroyAllWindows()
            except Exception:
                pass

        if telegram.enabled:
            deadline = time.monotonic() + 10.0
            while (
                not telegram_worker.jobs.empty()
                and time.monotonic() < deadline
            ):
                time.sleep(0.2)

        log(f"total frames: {total_frames}")
        log("exited")


if __name__ == "__main__":
    main()
