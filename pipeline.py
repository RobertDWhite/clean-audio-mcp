"""The clean-audio pipeline: probe -> transcribe -> match -> mute -> remux.

Everything here is blocking and runs on the single worker thread. Long steps
check `job.cancelled` and run their subprocesses through `job.run`, which the
cancel tool can kill.
"""

import hashlib
import json
import math
import os
import re
import shutil
import subprocess
import time
from dataclasses import dataclass, field, replace
from pathlib import Path

import httpx

import words

WHISPER_URL = os.environ.get("WHISPER_URL", "http://speaches.riffado.svc.cluster.local:8000/v1").rstrip("/")
WHISPER_MODEL = os.environ.get("WHISPER_MODEL", "deepdml/faster-whisper-large-v3-turbo-ct2")
WHISPER_TIMEOUT = float(os.environ.get("WHISPER_TIMEOUT", "900"))
CHUNK_SECONDS = float(os.environ.get("CHUNK_SECONDS", "600"))
CHUNK_OVERLAP = 5.0
PLEX_URL = os.environ.get("PLEX_URL", "").rstrip("/")
PLEX_TOKEN = os.environ.get("PLEX_TOKEN", "")
TRACK_TITLE = os.environ.get("CLEAN_TRACK_TITLE", "English (Clean)")
# "sidecar": write "<name>.en.Clean.mka" (+ ".srt") beside the original, which
# Jellyfin lists as an extra audio track; the original is not touched.
# "track": remux the clean track into the original file (Plex).
DEFAULT_OUTPUT = os.environ.get("DEFAULT_OUTPUT", "sidecar")
OUTPUTS = ("sidecar", "track")
SIDECAR_TAG = os.environ.get("CLEAN_SIDECAR_TAG", "Clean")
# Extra sidecar versions written next to the default one: "Name=tier+tier;...".
EXTRA_VARIANTS = {
    name.strip(): [t.strip() for t in tiers.split("+") if t.strip()]
    for name, _, tiers in (v.partition("=") for v in os.environ.get("CLEAN_EXTRA_VARIANTS", "Light=fword+shit").split(";"))
    if name.strip()
}
JELLYFIN_URL = os.environ.get("JELLYFIN_URL", "").rstrip("/")
JELLYFIN_API_KEY = os.environ.get("JELLYFIN_API_KEY", "")
STATE_DIR = Path(os.environ.get("STATE_DIR", "/state"))
SCRATCH_DIR = Path(os.environ.get("SCRATCH_DIR", "/scratch"))
ALLOWED_ROOTS = tuple(
    os.path.normpath(p.strip())
    for p in os.environ.get("ALLOWED_ROOTS", "/movies,/documentaries_movies,/tv,/documentaries_series").split(",")
    if p.strip()
)
VIDEO_EXTS = {".mkv", ".mp4", ".m4v"}
TEXT_SUB_CODECS = {"subrip", "ass", "ssa", "mov_text", "webvtt", "text"}
ENGLISH = {"eng", "en", "english"}

# Channel order produced by channelsplit / expected by join for each layout.
LAYOUTS = {
    "mono": ["FC"],
    "stereo": ["FL", "FR"],
    "2.1": ["FL", "FR", "LFE"],
    "3.0": ["FL", "FR", "FC"],
    "3.1": ["FL", "FR", "FC", "LFE"],
    "4.0": ["FL", "FR", "FC", "BC"],
    "4.1": ["FL", "FR", "FC", "LFE", "BC"],
    "5.0": ["FL", "FR", "FC", "BL", "BR"],
    "5.0(side)": ["FL", "FR", "FC", "SL", "SR"],
    "5.1": ["FL", "FR", "FC", "LFE", "BL", "BR"],
    "5.1(side)": ["FL", "FR", "FC", "LFE", "SL", "SR"],
    "6.1": ["FL", "FR", "FC", "LFE", "BC", "SL", "SR"],
    "7.1": ["FL", "FR", "FC", "LFE", "BL", "BR", "SL", "SR"],
    "7.1(wide)": ["FL", "FR", "FC", "LFE", "BL", "BR", "FLC", "FRC"],
    "7.1(wide-side)": ["FL", "FR", "FC", "LFE", "FLC", "FRC", "SL", "SR"],
}
DEFAULT_LAYOUT = {1: "mono", 2: "stereo", 6: "5.1(side)", 8: "7.1"}


class Cancelled(Exception):
    pass


class PipelineError(Exception):
    pass


@dataclass
class Options:
    tiers: list[str] = field(default_factory=lambda: list(words.DEFAULT_TIERS))
    extra_words: list[str] = field(default_factory=list)
    allow_words: list[str] = field(default_factory=list)
    method: str = "auto"  # auto | center | midside | mute
    dry_run: bool = False
    force: bool = False
    audio_stream: int | None = None
    subtitles: bool = True
    pad_before: float = 0.10
    pad_after: float = 0.15
    skip_times: list[float] = field(default_factory=list)
    extra_windows: list[list[float]] = field(default_factory=list)
    retranscribe: bool = False
    output: str = DEFAULT_OUTPUT  # sidecar | track
    variant: str | None = None  # sidecar label, e.g. "Light" -> ".en.Clean-Light.mka"
    extra_variants: bool = True  # also write EXTRA_VARIANTS (default sidecar only)


# ---------------------------------------------------------------------------
# Paths and probing
# ---------------------------------------------------------------------------

def check_path(path: str) -> Path:
    real = os.path.realpath(path)
    if not any(real == root or real.startswith(root + os.sep) for root in ALLOWED_ROOTS):
        raise PipelineError(f"{path} is outside the allowed roots {list(ALLOWED_ROOTS)}")
    p = Path(real)
    if not p.is_file():
        raise PipelineError(f"{path} is not a file")
    if p.suffix.lower() not in VIDEO_EXTS:
        raise PipelineError(f"unsupported container {p.suffix}; supported: {sorted(VIDEO_EXTS)}")
    return p


VARIANT_RE = re.compile(r"^[A-Za-z0-9]{1,20}$")
_SIDECAR_RE = re.compile(rf"^(?P<stem>.+)\.en\.{re.escape(SIDECAR_TAG)}(?:-(?P<variant>[A-Za-z0-9]+))?\.(?:mka|srt)$")


def track_title(variant: str | None = None) -> str:
    """"English (Clean)", or "English (Clean - Light)" for a variant."""
    if not variant:
        return TRACK_TITLE
    return TRACK_TITLE[:-1] + f" - {variant})" if TRACK_TITLE.endswith(")") else f"{TRACK_TITLE} - {variant}"


def is_clean_title(title: str | None) -> bool:
    return bool(title) and (title == TRACK_TITLE or title.startswith(track_title("x")[: -len("x)")]))


def sidecar_paths(src: Path, variant: str | None = None) -> tuple[Path, Path]:
    """Jellyfin external-file naming: "<video stem>.en.Clean.mka" is parsed as
    language "en", title "Clean"; a variant becomes ".en.Clean-Light.mka"."""
    tag = f"{SIDECAR_TAG}-{variant}" if variant else SIDECAR_TAG
    base = f"{src.stem}.en.{tag}"
    return src.with_name(base + ".mka"), src.with_name(base + ".srt")


def sidecar_split(path: Path) -> tuple[str, str | None] | None:
    """(video stem, variant) for a sidecar file name, else None."""
    m = _SIDECAR_RE.match(path.name)
    return (m.group("stem"), m.group("variant")) if m else None


def is_sidecar(path: Path) -> bool:
    return sidecar_split(path) is not None


def all_sidecars(src: Path) -> list[Path]:
    """Every clean sidecar (all variants) belonging to this video."""
    return sorted(p for p in src.parent.iterdir() if (sidecar_split(p) or ("",))[0] == src.stem)


def check_sidecar_path(path: str) -> Path:
    real = os.path.realpath(path)
    if not any(real.startswith(root + os.sep) for root in ALLOWED_ROOTS):
        raise PipelineError(f"{path} is outside the allowed roots {list(ALLOWED_ROOTS)}")
    p = Path(real)
    if not (p.is_file() and is_sidecar(p)):
        raise PipelineError(f"{path} is not a clean sidecar file")
    return p


def _cleanup_tmp(directory: Path, prefix: str) -> None:
    # Names like "[UHD BluRay, 2160p]" are glob character classes, so match by prefix.
    for p in directory.iterdir():
        if p.name.startswith(prefix) and ".clean-audio.tmp" in p.name:
            p.unlink(missing_ok=True)


def ffprobe(path: Path) -> dict:
    out = subprocess.run(
        ["ffprobe", "-v", "error", "-print_format", "json", "-show_format", "-show_streams", "-show_chapters", str(path)],
        capture_output=True, text=True, timeout=120,
    )
    if out.returncode != 0:
        raise PipelineError(f"ffprobe failed: {out.stderr.strip()[-500:]}")
    return json.loads(out.stdout)


def _tags(stream: dict) -> dict:
    return {k.lower(): v for k, v in (stream.get("tags") or {}).items()}


def summarize_streams(info: dict) -> list[dict]:
    out, rel = [], {"audio": 0, "subtitle": 0, "video": 0}
    for s in info.get("streams", []):
        kind = s.get("codec_type")
        if kind not in rel:
            continue
        tags = _tags(s)
        entry = {
            "index": s["index"],
            "type": kind,
            "type_index": rel[kind],
            "codec": s.get("codec_name"),
            "language": tags.get("language"),
            # MP4 has no per-track title; the clean track is named via handler_name.
            "title": tags.get("title") or (tags.get("handler_name") if tags.get("handler_name") == TRACK_TITLE else None),
            "default": bool((s.get("disposition") or {}).get("default")),
        }
        if kind == "audio":
            entry["channels"] = s.get("channels")
            entry["layout"] = s.get("channel_layout")
        rel[kind] += 1
        out.append(entry)
    return out


def audio_streams(info: dict) -> list[dict]:
    return [s for s in summarize_streams(info) if s["type"] == "audio"]


def clean_tracks(info: dict) -> list[dict]:
    return [s for s in summarize_streams(info) if s["title"] == TRACK_TITLE]


def pick_audio(info: dict, wanted: int | None) -> dict:
    streams = [s for s in audio_streams(info) if s["title"] != TRACK_TITLE]
    if not streams:
        raise PipelineError("no audio streams")
    if wanted is not None:
        for s in streams:
            if s["type_index"] == wanted:
                return s
        raise PipelineError(f"audio stream {wanted} not found; have {[s['type_index'] for s in streams]}")
    english = [s for s in streams if (s["language"] or "und").lower() in ENGLISH | {"und"}]
    pool = english or streams
    # Prefer the default track, then the one with the most channels.
    return sorted(pool, key=lambda s: (not s["default"], -(s["channels"] or 0), s["type_index"]))[0]


def resolve_layout(stream: dict) -> str | None:
    layout = (stream.get("layout") or "").strip()
    if layout in LAYOUTS:
        return layout
    return DEFAULT_LAYOUT.get(stream.get("channels") or 0)


# ---------------------------------------------------------------------------
# Transcription
# ---------------------------------------------------------------------------

def _cache_key(path: Path, stream: dict, duration: float) -> str:
    raw = f"{path}|{stream['type_index']}|{round(duration, 1)}|{WHISPER_MODEL}"
    return hashlib.sha1(raw.encode()).hexdigest()[:16]


def _whisper(client: httpx.Client, audio: Path, prompt: str | None = None) -> dict:
    data = {
        "model": WHISPER_MODEL,
        "language": "en",
        "response_format": "verbose_json",
        "timestamp_granularities[]": ["word", "segment"],
        "temperature": "0",
        "vad_filter": "true",
    }
    if prompt:
        data["prompt"] = prompt
    for attempt in range(3):
        try:
            with audio.open("rb") as fh:
                r = client.post(f"{WHISPER_URL}/audio/transcriptions", data=data,
                                files={"file": (audio.name, fh, "audio/flac")})
            r.raise_for_status()
            return r.json()
        except (httpx.TransportError, httpx.HTTPStatusError) as e:
            if attempt == 2:
                raise PipelineError(f"whisper request failed: {e}") from e
            time.sleep(10 * (attempt + 1))
    raise AssertionError("unreachable")


def extract_speech(job, src: Path, stream: dict, layout: str | None, work: Path) -> Path:
    """16 kHz mono FLAC of the dialogue, for Whisper. Reads the whole source
    track, so it is only done when a transcript or rescue pass needs it."""
    flac = work / "speech.flac"
    if flac.exists():
        return flac
    # Dialogue sits in the centre channel on surround mixes; transcribing it
    # alone keeps music and effects from drowning words.
    if layout and "FC" in LAYOUTS[layout] and len(LAYOUTS[layout]) > 2:
        af = "pan=mono|c0=FC"
    else:
        af = "aresample=async=1"
    # Level the speech for Whisper; quiet centre channels transcribe poorly.
    af += ",dynaudnorm=f=150:g=15"
    job.stage("extracting speech audio")
    job.run(["ffmpeg", "-nostdin", "-v", "error", "-y", "-i", str(src), "-map", f"0:{stream['index']}",
             "-af", f"asetpts=PTS-STARTPTS,{af}", "-ac", "1", "-ar", "16000", "-c:a", "flac", str(flac)])
    return flac


def transcribe(job, src: Path, stream: dict, layout: str | None, duration: float, work: Path, force: bool) -> list[dict]:
    """Word list [{start, end, word, probability}] for the chosen audio stream."""
    cache = STATE_DIR / "transcripts" / f"{_cache_key(src, stream, duration)}.json"
    if cache.exists() and not force:
        job.log(f"using cached transcript {cache.name}")
        return json.loads(cache.read_text())["words"]
    flac = extract_speech(job, src, stream, layout, work)

    n_chunks = max(1, math.ceil(duration / CHUNK_SECONDS))
    all_words: list[dict] = []
    with httpx.Client(timeout=WHISPER_TIMEOUT) as client:
        for i in range(n_chunks):
            job.check()
            job.stage(f"transcribing chunk {i + 1}/{n_chunks}", progress=i / n_chunks)
            offset = i * CHUNK_SECONDS
            chunk = work / f"chunk{i:03d}.flac"
            job.run(["ffmpeg", "-nostdin", "-v", "error", "-y", "-ss", f"{offset}", "-i", str(flac),
                     "-t", f"{CHUNK_SECONDS + CHUNK_OVERLAP}", "-c:a", "flac", str(chunk)])
            result = _whisper(client, chunk)
            chunk.unlink(missing_ok=True)
            # Chunks overlap by CHUNK_OVERLAP; each owns the words that start
            # in its [lo, hi) slice so the overlap is not counted twice.
            lo = offset + (CHUNK_OVERLAP / 2 if i else 0)
            hi = offset + CHUNK_SECONDS + CHUNK_OVERLAP / 2 if i < n_chunks - 1 else math.inf
            for w in result.get("words") or []:
                start = w["start"] + offset
                if lo <= start < hi:
                    all_words.append({"start": round(start, 3), "end": round(w["end"] + offset, 3),
                                      "word": w["word"].strip(), "probability": round(w.get("probability", 0), 3)})
    cache.parent.mkdir(parents=True, exist_ok=True)
    cache.write_text(json.dumps({"path": str(src), "stream": stream["type_index"], "model": WHISPER_MODEL,
                                 "created": time.time(), "words": all_words}))
    return all_words


def context(word_list: list[dict], i: int, span: int = 6) -> str:
    return " ".join(w["word"] for w in word_list[max(0, i - span): i + span + 1])


def find_hits(matcher: words.Matcher, word_list: list[dict]) -> list[dict]:
    tiers = matcher.match_sequence([w["word"] for w in word_list])
    hits = []
    for i, (w, tier) in enumerate(zip(word_list, tiers)):
        if tier:
            hits.append({"start": w["start"], "end": w["end"], "word": w["word"], "tier": tier,
                         "probability": w["probability"], "source": "whisper", "context": context(word_list, i)})
    return hits


# ---------------------------------------------------------------------------
# Subtitles: cross-check whisper against the subtitle text
# ---------------------------------------------------------------------------

_SRT_TIME = re.compile(r"(\d+):(\d{2}):(\d{2})[,.](\d{3})\s*-->\s*(\d+):(\d{2}):(\d{2})[,.](\d{3})")
_TAG = re.compile(r"<[^>]+>|\{[^}]*\}")


def parse_srt(text: str) -> list[dict]:
    cues = []
    for block in re.split(r"\r?\n\s*\r?\n", text.replace("﻿", "")):
        lines = block.strip().splitlines()
        for j, line in enumerate(lines):
            m = _SRT_TIME.search(line)
            if m:
                g = list(map(int, m.groups()))
                start = g[0] * 3600 + g[1] * 60 + g[2] + g[3] / 1000
                end = g[4] * 3600 + g[5] * 60 + g[6] + g[7] / 1000
                cues.append({"start": start, "end": end, "text": "\n".join(lines[j + 1:])})
                break
    return cues


def _fmt_srt_time(t: float) -> str:
    ms = int(round(max(t, 0) * 1000))
    h, ms = divmod(ms, 3_600_000)
    m, ms = divmod(ms, 60_000)
    s, ms = divmod(ms, 1000)
    return f"{h:02d}:{m:02d}:{s:02d},{ms:03d}"


def write_srt(cues: list[dict], path: Path) -> None:
    path.write_text("\n".join(f"{i}\n{_fmt_srt_time(c['start'])} --> {_fmt_srt_time(c['end'])}\n{c['text']}\n"
                              for i, c in enumerate(cues, 1)), encoding="utf-8")


def find_subtitles(job, src: Path, info: dict, work: Path) -> tuple[list[dict], str] | None:
    """English text subtitles: a sidecar .srt first, then an embedded track."""
    stem = src.stem
    sidecars = sorted(p for p in src.parent.iterdir()
                      if p.suffix.lower() == ".srt" and p.name.startswith(stem) and not is_sidecar(p))
    def lang_rank(p: Path) -> int:
        parts = [x.lower() for x in p.name[len(stem):].split(".")]
        if "forced" in parts:
            return 9
        if any(x in ENGLISH for x in parts):
            return 0 if not ({"sdh", "hi", "cc"} & set(parts)) else 1
        return 2 if len(parts) <= 2 else 9
    for p in sorted(sidecars, key=lang_rank):
        if lang_rank(p) < 9:
            return parse_srt(p.read_text(encoding="utf-8", errors="replace")), f"sidecar {p.name}"
    for s in summarize_streams(info):
        if s["type"] == "subtitle" and s["codec"] in TEXT_SUB_CODECS and (s["language"] or "").lower() in ENGLISH \
                and s["title"] != TRACK_TITLE and "forced" not in (s["title"] or "").lower():
            out = work / "embedded.srt"
            job.run(["ffmpeg", "-nostdin", "-v", "error", "-y", "-i", str(src), "-map", f"0:{s['index']}",
                     "-c:s", "srt", str(out)])
            return parse_srt(out.read_text(encoding="utf-8", errors="replace")), f"embedded subtitle #{s['type_index']}"
    return None


def subtitle_rescue(job, matcher, cues, hits, get_flac, work: Path) -> tuple[list[dict], list[dict]]:
    """For cues whose text has more profanity than whisper found nearby, re-run
    whisper on just that window with the cue text as the prompt."""
    rescued, unresolved = [], []
    suspicious = []
    for cue in cues:
        found = words.find_in_text(matcher, _TAG.sub("", cue["text"]))
        if not found:
            continue
        near = [h for h in hits if cue["start"] - 1.5 <= h["start"] <= cue["end"] + 1.5]
        if len(near) < len(found):
            suspicious.append((cue, found, len(near)))
    if not suspicious:
        return rescued, unresolved
    job.log(f"{len(suspicious)} subtitle cue(s) have profanity whisper missed; rescuing")
    flac = get_flac()
    with httpx.Client(timeout=120) as client:
        for n, (cue, found, have) in enumerate(suspicious):
            job.check()
            job.stage(f"subtitle rescue {n + 1}/{len(suspicious)}", progress=n / len(suspicious))
            lo = max(cue["start"] - 1.0, 0)
            clip = work / "rescue.flac"
            job.run(["ffmpeg", "-nostdin", "-v", "error", "-y", "-ss", f"{lo}", "-i", str(flac),
                     "-t", f"{cue['end'] - lo + 1.0}", "-c:a", "flac", str(clip)])
            text = " ".join(_TAG.sub("", cue["text"]).split())
            try:
                result = _whisper(client, clip, prompt=text)
            except PipelineError as e:
                unresolved.append({"start": cue["start"], "end": cue["end"], "text": text, "reason": str(e)})
                continue
            got = []
            ws = result.get("words") or []
            for i, tier in enumerate(matcher.match_sequence([w["word"] for w in ws])):
                if not tier:
                    continue
                start, end = ws[i]["start"] + lo, ws[i]["end"] + lo
                if any(abs(h["start"] - start) < 0.3 for h in hits + rescued):
                    continue
                got.append({"start": round(start, 3), "end": round(end, 3), "word": ws[i]["word"].strip(),
                            "tier": tier, "probability": round(ws[i].get("probability", 0), 3),
                            "source": "subtitle-rescue", "context": text})
            rescued.extend(got)
            if have + len(got) < len(found):
                unresolved.append({"start": round(cue["start"], 3), "end": round(cue["end"], 3), "text": text,
                                   "expected": found, "whisper_found": have + len(got)})
    return rescued, unresolved


# ---------------------------------------------------------------------------
# Rendering the clean track
# ---------------------------------------------------------------------------

def build_windows(hits: list[dict], opts: Options, duration: float) -> list[list[float]]:
    spans = []
    for h in hits:
        if any(h["start"] - 0.05 <= t <= h["end"] + 0.05 for t in opts.skip_times):
            h["skipped"] = True
            continue
        start, end = h["start"] - opts.pad_before, h["end"] + opts.pad_after
        if end - start < 0.25:
            mid = (start + end) / 2
            start, end = mid - 0.125, mid + 0.125
        spans.append([max(0.0, start), min(duration, end)])
    spans.extend([float(a), float(b)] for a, b in opts.extra_windows)
    spans.sort()
    merged: list[list[float]] = []
    for s in spans:
        if merged and s[0] <= merged[-1][1] + 0.15:
            merged[-1][1] = max(merged[-1][1], s[1])
        else:
            merged.append(list(s))
    return [[round(a, 3), round(b, 3)] for a, b in merged]


def _cmd_file(path: Path, windows, target: str, on: float, off: float) -> None:
    lines = [f"0.0 {target} volume {off};"]
    for a, b in windows:
        lines.append(f"{a:.3f} {target} volume {on};")
        lines.append(f"{b:.3f} {target} volume {off};")
    path.write_text("\n".join(lines) + "\n")


def build_filter(method: str, layout: str | None, stream_index: int, windows, work: Path) -> tuple[str, int]:
    """filter_complex text and output channel count. Windows are applied with
    asendcmd driving named volume filters; asetnsamples keeps the switch
    granularity at 10 ms."""
    head = f"[0:{stream_index}]asetpts=PTS-STARTPTS,aresample=48000,asetnsamples=n=480:p=0"
    if method == "center":
        chans = LAYOUTS[layout]
        fc = chans.index("FC")
        _cmd_file(work / "fc.cmd", windows, "volume@fc", 0, 1)
        split_pads = "".join(f"[c{i}]" for i in range(len(chans)))
        parts = [f"{head},channelsplit=channel_layout={layout}{split_pads}",
                 f"[c{fc}]asendcmd=f={work / 'fc.cmd'},volume@fc=volume=1:precision=float[cfc]"]
        join_pads = "".join("[cfc]" if i == fc else f"[c{i}]" for i in range(len(chans)))
        # Explicit map: join otherwise routes inputs by channel name, not order.
        jmap = "|".join(f"{i}.0-{c}" for i, c in enumerate(chans))
        parts.append(f"{join_pads}join=inputs={len(chans)}:channel_layout={layout}:map={jmap}[out]")
        return ";".join(parts), min(len(chans), 6)
    if method == "midside":
        # Swap the mix for its side (L-R) signal during each window: centred
        # dialogue cancels while wide music/effects keep playing.
        _cmd_file(work / "o.cmd", windows, "volume@o", 0, 1)
        _cmd_file(work / "s.cmd", windows, "volume@s", 1, 0)
        return ";".join([
            f"{head},aformat=channel_layouts=stereo,asplit=2[o][s]",
            f"[o]asendcmd=f={work / 'o.cmd'},volume@o=volume=1:precision=float[o2]",
            f"[s]pan=stereo|c0=0.5*c0-0.5*c1|c1=0.5*c1-0.5*c0,asendcmd=f={work / 's.cmd'},"
            f"volume@s=volume=0:precision=float[s2]",
            "[o2][s2]amix=inputs=2:normalize=0[out]",
        ]), 2
    _cmd_file(work / "m.cmd", windows, "volume@m", 0, 1)
    return f"{head},asendcmd=f={work / 'm.cmd'},volume@m=volume=1:precision=float[out]", 0


def choose_method(requested: str, layout: str | None) -> str:
    has_fc = bool(layout) and "FC" in LAYOUTS[layout] and len(LAYOUTS[layout]) > 2
    if requested == "auto":
        if has_fc:
            return "center"
        return "midside" if layout == "stereo" else "mute"
    if requested == "center" and not has_fc:
        raise PipelineError(f"method=center needs a surround layout with a centre channel; this track is {layout}")
    if requested == "midside" and layout != "stereo":
        raise PipelineError(f"method=midside needs a stereo track; this track is {layout}")
    if requested not in {"center", "midside", "mute"}:
        raise PipelineError("method must be auto, center, midside or mute")
    return requested


def render(job, src: Path, stream: dict, layout: str | None, method: str, windows, duration: float, work: Path) -> Path:
    graph, out_ch = build_filter(method, layout, stream["index"], windows, work)
    graph_file = work / "graph.txt"
    graph_file.write_text(graph)
    channels = out_ch or min(stream.get("channels") or 2, 6)
    bitrate = {1: "192k", 2: "256k"}.get(channels, "640k")
    out = work / "clean.mka"
    cmd = ["ffmpeg", "-nostdin", "-v", "error", "-y", "-progress", "pipe:1", "-i", str(src),
           "-/filter_complex", str(graph_file), "-map", "[out]", "-ac", str(channels),
           "-c:a", "eac3", "-b:a", bitrate, "-metadata:s:a:0", "language=eng",
           "-metadata:s:a:0", f"title={TRACK_TITLE}", str(out)]
    job.stage("rendering clean audio", progress=0)
    job.run(cmd, progress_total=duration)
    return out


# ---------------------------------------------------------------------------
# Muxing
# ---------------------------------------------------------------------------

def _mkv_track_ids(path: Path) -> list[dict]:
    out = subprocess.run(["mkvmerge", "-J", str(path)], capture_output=True, text=True, timeout=120)
    if out.returncode not in (0, 1):
        raise PipelineError(f"mkvmerge -J failed: {out.stdout[-500:]}")
    return json.loads(out.stdout).get("tracks", [])


def _free_space_ok(target_dir: Path, needed: int) -> None:
    st = os.statvfs(target_dir)
    free = st.f_bavail * st.f_frsize
    if free < needed * 1.05 + 2 * 1024**3:
        raise PipelineError(f"not enough free space on the NAS: need ~{needed / 1024**3:.1f} GiB, "
                            f"have {free / 1024**3:.1f} GiB")


def mux(job, src: Path, info: dict, stream: dict, clean_audio: Path | None, clean_srt: Path | None,
        drop_existing: bool) -> Path:
    """Write the remuxed file next to the source and return its temp path."""
    size = src.stat().st_size
    _free_space_ok(src.parent, size)
    tmp = src.with_name(f".{src.stem}.clean-audio.tmp{src.suffix}")
    tmp.unlink(missing_ok=True)
    start = float(next((s.get("start_time") for s in info["streams"] if s["index"] == stream["index"]), 0) or 0)
    delay_ms = int(round(start * 1000))
    if src.suffix.lower() == ".mkv":
        cmd = ["mkvmerge", "--gui-mode", "-o", str(tmp)]
        if drop_existing:
            tracks = _mkv_track_ids(src)
            drop_a = [str(t["id"]) for t in tracks if t["type"] == "audio" and t["properties"].get("track_name") == TRACK_TITLE]
            drop_s = [str(t["id"]) for t in tracks if t["type"] == "subtitles" and t["properties"].get("track_name") == TRACK_TITLE]
            if drop_a:
                cmd += ["--audio-tracks", "!" + ",".join(drop_a)]
            if drop_s:
                cmd += ["--subtitle-tracks", "!" + ",".join(drop_s)]
        cmd.append(str(src))
        for extra in (clean_audio, clean_srt):
            if extra:
                cmd += ["--language", "0:eng", "--track-name", f"0:{TRACK_TITLE}", "--default-track-flag", "0:no"]
                if extra is clean_audio and delay_ms:
                    cmd += ["--sync", f"0:{delay_ms}"]
                cmd.append(str(extra))
        job.stage("remuxing", progress=0)
        job.run(cmd, ok_codes=(0, 1), gui_progress=True)
    else:
        # MP4/M4V: ffmpeg remux; no clean subtitle track.
        cmd = ["ffmpeg", "-nostdin", "-v", "error", "-y", "-i", str(src)]
        if clean_audio:
            if delay_ms:
                cmd += ["-itsoffset", f"{start}"]
            cmd += ["-i", str(clean_audio)]
        cmd += ["-map", "0"]
        if drop_existing:
            for s in clean_tracks(info):
                cmd += ["-map", f"-0:{s['index']}"]
        n_audio = len([s for s in audio_streams(info)]) - (len([s for s in clean_tracks(info) if s["type"] == "audio"]) if drop_existing else 0)
        if clean_audio:
            cmd += ["-map", "1:a:0"]
        cmd += ["-c", "copy", "-map_metadata", "0", "-movflags", "+faststart"]
        if clean_audio:
            cmd += [f"-metadata:s:a:{n_audio}", f"title={TRACK_TITLE}", f"-metadata:s:a:{n_audio}", f"handler_name={TRACK_TITLE}",
                    f"-metadata:s:a:{n_audio}", "language=eng", f"-disposition:a:{n_audio}", "0"]
        cmd.append(str(tmp))
        job.stage("remuxing", progress=0)
        job.run(cmd)
    return tmp


def verify_and_replace(job, src: Path, tmp: Path, before: dict, expect_delta: int) -> dict:
    job.stage("verifying")
    after = ffprobe(tmp)
    n_before = len(before["streams"])
    n_after = len(after["streams"])
    d_before = float(before["format"].get("duration") or 0)
    d_after = float(after["format"].get("duration") or 0)
    problems = []
    if n_after != n_before + expect_delta:
        problems.append(f"stream count {n_before} -> {n_after}, expected {n_before + expect_delta}")
    if d_before and abs(d_after - d_before) > 2.0:
        problems.append(f"duration {d_before:.1f}s -> {d_after:.1f}s")
    v_before = [s for s in before["streams"] if s.get("codec_type") == "video"]
    v_after = [s for s in after["streams"] if s.get("codec_type") == "video"]
    if [s.get("codec_name") for s in v_before] != [s.get("codec_name") for s in v_after]:
        problems.append("video streams changed")
    if problems:
        tmp.unlink(missing_ok=True)
        raise PipelineError("remux verification failed: " + "; ".join(problems))
    mode = src.stat().st_mode
    os.chmod(tmp, mode & 0o7777)
    os.replace(tmp, src)
    job.log(f"replaced {src.name} ({n_before} -> {n_after} streams)")
    return after


def write_sidecars(job, src: Path, info: dict, stream: dict, clean_audio: Path, clean_srt: Path | None,
                   variant: str | None = None) -> list[str]:
    """Write the clean audio (and redacted subtitles) beside the source. The
    source audio's start offset is baked in so Jellyfin can pair it with the
    video as-is."""
    audio_dest, srt_dest = sidecar_paths(src, variant)
    title = track_title(variant)
    _free_space_ok(src.parent, clean_audio.stat().st_size)
    tmp = src.with_name(f".{src.stem}.clean-audio.tmp.mka")
    tmp.unlink(missing_ok=True)
    start = float(next((s.get("start_time") for s in info["streams"] if s["index"] == stream["index"]), 0) or 0)
    cmd = ["mkvmerge", "--gui-mode", "-o", str(tmp), "--title", title,
           "--language", "0:eng", "--track-name", f"0:{title}", "--default-track-flag", "0:no"]
    if round(start * 1000):
        cmd += ["--sync", f"0:{int(round(start * 1000))}"]
    cmd.append(str(clean_audio))
    job.stage("writing sidecar", progress=0)
    job.run(cmd, ok_codes=(0, 1), gui_progress=True)

    job.stage("verifying")
    after = ffprobe(tmp)
    problems = []
    n_audio = len([s for s in after["streams"] if s.get("codec_type") == "audio"])
    if n_audio != 1 or len(after["streams"]) != 1:
        problems.append(f"{len(after['streams'])} streams, expected 1 audio")
    d_before = float(info["format"].get("duration") or 0)
    d_after = float(after["format"].get("duration") or 0)
    if d_before and abs(d_after - d_before) > 2.0:
        problems.append(f"duration {d_before:.1f}s -> {d_after:.1f}s")
    if problems:
        tmp.unlink(missing_ok=True)
        raise PipelineError("sidecar verification failed: " + "; ".join(problems))
    mode = src.stat().st_mode & 0o666
    os.chmod(tmp, mode)
    os.replace(tmp, audio_dest)
    _register(str(audio_dest), str(src))
    written = [str(audio_dest)]
    if clean_srt:
        tmp_srt = src.with_name(f".{src.stem}.clean-audio.tmp.srt")
        shutil.copyfile(clean_srt, tmp_srt)
        os.chmod(tmp_srt, mode)
        os.replace(tmp_srt, srt_dest)
        written.append(str(srt_dest))
    elif srt_dest.exists():
        # Rebuilt without subtitles: don't leave a stale redacted copy behind.
        srt_dest.unlink()
    job.log("wrote " + ", ".join(Path(w).name for w in written))
    return written


def delete_sidecars(job, paths: list[Path]) -> list[str]:
    """Delete clean sidecars; the .mka only if its sole track is ours."""
    deleted = []
    for p in paths:
        if not p.exists():
            continue
        if not is_sidecar(p):
            raise PipelineError(f"{p.name} is not a clean sidecar; not deleting it")
        if p.suffix == ".mka":
            audio = audio_streams(ffprobe(p))
            if len(audio) != 1 or not is_clean_title(audio[0]["title"]):
                raise PipelineError(f"{p.name} does not look like a clean-audio sidecar; not deleting it")
        p.unlink()
        if p.suffix == ".mka":
            _register(str(p), None)
        deleted.append(str(p))
        job.log(f"deleted {p.name}")
    return deleted


def jellyfin_refresh(job, paths: list[str]) -> str:
    """Tell Jellyfin the folder changed so it picks up the external tracks.
    Needs Jellyfin to see the media at the same paths as this pod."""
    if not (JELLYFIN_URL and JELLYFIN_API_KEY):
        return "jellyfin not configured"
    try:
        r = httpx.post(f"{JELLYFIN_URL}/Library/Media/Updated", timeout=30,
                       headers={"Authorization": f'MediaBrowser Token="{JELLYFIN_API_KEY}"'},
                       json={"Updates": [{"Path": p, "UpdateType": "Modified"} for p in paths]})
        r.raise_for_status()
        return f"reported {len(paths)} path(s) to Jellyfin"
    except Exception as e:  # noqa: BLE001 - a failed refresh must not fail the job
        job.log(f"jellyfin refresh failed: {e}")
        return f"jellyfin refresh failed: {e}"


# ---------------------------------------------------------------------------
# Plex
# ---------------------------------------------------------------------------

def plex_refresh(job, src: Path) -> str:
    if not (PLEX_URL and PLEX_TOKEN):
        return "plex not configured"
    headers = {"X-Plex-Token": PLEX_TOKEN, "Accept": "application/json"}
    try:
        with httpx.Client(timeout=30, headers=headers) as client:
            sections = client.get(f"{PLEX_URL}/library/sections").json()["MediaContainer"].get("Directory", [])
            for sec in sections:
                for loc in sec.get("Location", []):
                    root = loc["path"].rstrip("/")
                    if str(src).startswith(root + "/"):
                        client.get(f"{PLEX_URL}/library/sections/{sec['key']}/refresh",
                                   params={"path": str(src.parent)}).raise_for_status()
                        return f"refreshed '{sec['title']}' at {src.parent}"
        return "no Plex section contains this path"
    except Exception as e:  # noqa: BLE001 - a failed refresh must not fail the job
        job.log(f"plex refresh failed: {e}")
        return f"plex refresh failed: {e}"


# ---------------------------------------------------------------------------
# Jobs
# ---------------------------------------------------------------------------

def run_clean(job, path: str, opts: Options) -> dict:
    src = check_path(path)
    matcher = words.Matcher(opts.tiers, opts.extra_words, set(opts.allow_words))
    work = SCRATCH_DIR / job.id
    work.mkdir(parents=True, exist_ok=True)
    try:
        job.stage("probing")
        info = ffprobe(src)
        duration = float(info["format"].get("duration") or 0)
        if duration <= 0:
            raise PipelineError("could not read duration")
        if opts.output not in OUTPUTS:
            raise PipelineError(f"output must be one of {list(OUTPUTS)}")
        if opts.variant and not VARIANT_RE.match(opts.variant):
            raise PipelineError("variant must be 1-20 letters/digits")
        if opts.variant and opts.output != "sidecar":
            raise PipelineError("variant is only supported with output=sidecar")
        existing = clean_tracks(info)
        audio_dest, _ = sidecar_paths(src, opts.variant)
        if opts.output == "track" and existing and not opts.force and not opts.dry_run:
            raise PipelineError(f"already has a '{TRACK_TITLE}' track; pass force=true to rebuild it")

        # The requested version plus, for a plain sidecar run, the extra ones
        # (e.g. Light = f-words and sh-words only). Ones already on disk are
        # skipped unless force.
        extras = {}
        if opts.output == "sidecar" and not opts.variant and opts.extra_variants:
            for name, tiers in EXTRA_VARIANTS.items():
                if VARIANT_RE.match(name) and tiers:
                    extras[name] = words.Matcher(tiers, [], set(opts.allow_words))
        todo = {}
        if opts.output == "sidecar" and not opts.force and not opts.dry_run:
            for name in [opts.variant, *extras]:
                dest, _ = sidecar_paths(src, name)
                if dest.exists():
                    job.log(f"{dest.name} already exists; skipping it (force=true rebuilds)")
                else:
                    todo[name] = True
            if not todo:
                raise PipelineError(f"{audio_dest.name} already exists; pass force=true to rebuild it")
        else:
            todo = dict.fromkeys([opts.variant, *extras], True)

        stream = pick_audio(info, opts.audio_stream)
        layout = resolve_layout(stream)
        method = choose_method(opts.method, layout)
        job.log(f"audio #{stream['type_index']} {stream['codec']} {stream.get('layout') or stream.get('channels')}ch "
                f"lang={stream['language']} -> method {method}")

        word_list = transcribe(job, src, stream, layout, duration, work, opts.retranscribe)
        hits = find_hits(matcher, word_list)
        job.log(f"whisper: {len(word_list)} words, {len(hits)} matches")

        subs_source, unresolved, cues, rescued = None, [], None, []
        if opts.subtitles:
            job.stage("checking subtitles")
            found = find_subtitles(job, src, info, work)
            if found:
                cues, subs_source = found
                rescued, unresolved = subtitle_rescue(
                    job, matcher, cues, hits, lambda: extract_speech(job, src, stream, layout, work), work)
                hits = sorted(hits + rescued, key=lambda h: h["start"])
                job.log(f"subtitles ({subs_source}): +{len(rescued)} rescued, {len(unresolved)} unresolved")
        want_srt = cues is not None and (src.suffix.lower() == ".mkv" or opts.output == "sidecar")

        report = _version_report(hits, build_windows(hits, opts, duration))
        report.update({
            "path": str(src),
            "audio_stream": stream,
            "layout": layout,
            "method": method,
            "tiers": opts.tiers,
            "duration": duration,
            "words_transcribed": len(word_list),
            "hits": hits,
            "subtitles": subs_source,
            "unresolved_subtitle_cues": unresolved,
            "dry_run": opts.dry_run,
            "output": opts.output,
            "variant": opts.variant,
            "output_path": str(audio_dest) if opts.output == "sidecar" else str(src),
        })
        versions = {opts.variant: (matcher, hits, report["windows"])}
        report["variants"] = []
        for name, vm in extras.items():
            # Same transcript and rescued words, re-matched against the narrower list.
            vhits = find_hits(vm, word_list) + [dict(h) for h in rescued if vm.tier_of(h["word"])]
            vhits.sort(key=lambda h: h["start"])
            vwin = build_windows(vhits, replace(opts, extra_windows=[]), duration)
            versions[name] = (vm, vhits, vwin)
            report["variants"].append({"variant": name, "tiers": vm.tiers,
                                       "output_path": str(sidecar_paths(src, name)[0]),
                                       "exists": name not in todo, **_version_report(vhits, vwin)})
        job.save_report(report)
        if opts.dry_run:
            job.log("dry run: nothing written")
            return {"summary": _summary(report), "applied": False}
        if not report["windows"]:
            job.log("no profanity found; file left untouched")
            return {"summary": _summary(report), "applied": False}

        written = []
        for name in todo:
            vm, _, windows = versions[name]
            if not windows:
                job.log(f"{track_title(name)}: nothing to mute; not written")
                continue
            clean_srt = None
            if want_srt:
                clean_srt = work / "clean.srt"
                write_srt([{**c, "text": words.redact_text(vm, c["text"])} for c in cues], clean_srt)
            job.check()
            if len(todo) > 1:
                job.log(f"rendering {track_title(name)}")
            clean_audio = render(job, src, stream, layout, method, windows, duration, work)
            job.check()
            if opts.output == "sidecar":
                written += write_sidecars(job, src, info, stream, clean_audio, clean_srt, name)
            else:
                tmp = mux(job, src, info, stream, clean_audio, clean_srt, drop_existing=bool(existing))
                delta = 1 + (1 if clean_srt else 0) - len(existing)
                verify_and_replace(job, src, tmp, info, delta)
                written.append(str(src))
        report["written"] = written
        report["refresh"] = jellyfin_refresh(job, written) if opts.output == "sidecar" else plex_refresh(job, src)
        report["applied"] = True
        job.save_report(report)
        return {"summary": _summary(report), "applied": True, "written": written, "refresh": report["refresh"]}
    finally:
        shutil.rmtree(work, ignore_errors=True)
        # A successful run has already renamed its temp file into place.
        _cleanup_tmp(src.parent, f".{src.stem}")


def _version_report(hits: list[dict], windows: list[list[float]]) -> dict:
    by_tier: dict[str, int] = {}
    by_word: dict[str, int] = {}
    for h in hits:
        if h.get("skipped"):
            continue
        by_tier[h["tier"]] = by_tier.get(h["tier"], 0) + 1
        key = words.normalize(h["word"])
        by_word[key] = by_word.get(key, 0) + 1
    return {"by_tier": by_tier, "by_word": dict(sorted(by_word.items(), key=lambda kv: -kv[1])),
            "windows": windows, "muted_seconds": round(sum(b - a for a, b in windows), 2)}


def run_remove(job, path: str) -> dict:
    """Given a sidecar, delete it (and its partner). Given a video, delete its
    sidecars and remux out any embedded clean tracks."""
    if Path(path).suffix.lower() in (".mka", ".srt"):
        side = check_sidecar_path(path)
        stem, variant = sidecar_split(side)
        deleted = delete_sidecars(job, list(sidecar_paths(side.with_name(stem + ".mkv"), variant)))
        return {"deleted": deleted, "refresh": jellyfin_refresh(job, deleted)}
    src = check_path(path)
    out: dict = {"deleted": delete_sidecars(job, all_sidecars(src))}
    if out["deleted"]:
        out["refresh"] = jellyfin_refresh(job, out["deleted"])
    info = ffprobe(src)
    existing = clean_tracks(info)
    if existing:
        stream = pick_audio(info, None)
        tmp = mux(job, src, info, stream, None, None, drop_existing=True)
        verify_and_replace(job, src, tmp, info, -len(existing))
        out["removed_tracks"] = len(existing)
        out["plex"] = plex_refresh(job, src)
    if not out["deleted"] and not existing:
        out["message"] = f"no clean sidecars and no '{TRACK_TITLE}' tracks"
    return out


REGISTRY = STATE_DIR / "sidecars.json"


def _registry() -> dict[str, str]:
    try:
        return json.loads(REGISTRY.read_text())
    except (FileNotFoundError, ValueError):
        return {}


def _register(sidecar: str, video: str | None) -> None:
    """Sidecar -> video map, so clean_list needn't walk the whole share."""
    reg = _registry()
    if video:
        reg[sidecar] = video
    else:
        reg.pop(sidecar, None)
    REGISTRY.parent.mkdir(parents=True, exist_ok=True)
    tmp = REGISTRY.with_name(".sidecars.json")
    tmp.write_text(json.dumps(reg, indent=0))
    tmp.replace(REGISTRY)


def list_sidecars(orphans_only: bool = False, scan: bool = False, limit: int = 500) -> list[dict]:
    """Clean sidecars, flagging ones whose video is gone (e.g. Radarr upgraded
    or renamed the movie). Reads the registry of sidecars this server wrote;
    scan=True walks the share instead (slow over NFS)."""
    if not scan:
        out = []
        for side, video in sorted(_registry().items()):
            if not os.path.exists(side):
                _register(side, None)
                continue
            exists = os.path.exists(video)
            if orphans_only and exists:
                continue
            out.append({"sidecar": side, "video": video if exists else None,
                        "variant": (sidecar_split(Path(side)) or (None, None))[1], "orphaned": not exists,
                        "subtitles": os.path.exists(side[:-4] + ".srt")})
        return out[:limit]
    out = []
    for root in ALLOWED_ROOTS:
        if not os.path.isdir(root):
            continue
        for dirpath, dirnames, filenames in os.walk(root):
            dirnames[:] = [d for d in dirnames if not d.startswith(".")]
            names = set(filenames)
            for name in filenames:
                split = sidecar_split(Path(name))
                if not split or not name.endswith(".mka"):
                    continue
                stem, variant = split
                video = next((stem + ext for ext in (".mkv", ".mp4", ".m4v") if stem + ext in names), None)
                if orphans_only and video:
                    continue
                out.append({"sidecar": os.path.join(dirpath, name),
                            "video": os.path.join(dirpath, video) if video else None,
                            "variant": variant, "orphaned": video is None,
                            "subtitles": name[:-4] + ".srt" in names})
                if len(out) >= limit:
                    return out
    return out


def _summary(report: dict) -> str:
    n = sum(report["by_tier"].values())
    top = ", ".join(f"{w}×{c}" for w, c in list(report["by_word"].items())[:8])
    s = f"{n} word(s) muted in {len(report['windows'])} window(s), {report['muted_seconds']}s total"
    if top:
        s += f" — {top}"
    for v in report.get("variants") or []:
        s += (f"; {v['variant']}: {sum(v['by_tier'].values())} word(s), {v['muted_seconds']}s"
              + (" (already exists)" if v.get("exists") else ""))
    if report["unresolved_subtitle_cues"]:
        s += f"; {len(report['unresolved_subtitle_cues'])} subtitle cue(s) need review"
    return s
