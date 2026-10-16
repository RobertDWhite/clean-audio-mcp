"""clean-audio-mcp — make "English (Clean)" (profanity-muted) audio for movies.

A FastMCP streamable-HTTP server with a single background worker. Tools queue
jobs; the worker transcribes the chosen audio track with Whisper (speaches,
OpenAI-compatible), matches profanity against tiered word lists, cross-checks
the subtitle text, mutes just the dialogue during each hit (centre channel on
surround mixes, centre-cancel on stereo) and encodes the result as E-AC-3.
By default it is written as an external "<name>.en.Clean.mka" (plus a redacted
".en.Clean.srt") beside the video, which Jellyfin lists as an extra audio
track; output="track" remuxes it into the file instead, for Plex.

Auth (client -> this server): static bearer MCP_TOKEN. /healthz is open.
"""

import asyncio
import json
import logging
import os
import queue
import re
import subprocess
import threading
import time
import traceback
import uuid
from pathlib import Path
from typing import Any, Literal, Optional

import httpx
from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse
from starlette.routing import Route

import pipeline
import words

MCP_TOKEN = os.environ.get("MCP_TOKEN", "")
# Optional Matrix hookshot generic webhook; finished jobs are posted there.
NOTIFY_WEBHOOK_URL = os.environ.get("NOTIFY_WEBHOOK_URL", "")
# httpx logs every request URL at INFO; the webhook URL is a credential.
logging.getLogger("httpx").setLevel(logging.WARNING)
PORT = int(os.environ.get("PORT", "8080"))
JOBS_DIR = pipeline.STATE_DIR / "jobs"
REPORTS_DIR = pipeline.STATE_DIR / "reports"

Tier = Literal["strong", "slurs", "mild", "religious", "fword", "shit"]


# ---------------------------------------------------------------------------
# Jobs
# ---------------------------------------------------------------------------

class Job:
    def __init__(self, kind: str, path: str, params: dict, job_id: str | None = None):
        self.id = job_id or time.strftime("%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:6]
        self.kind = kind
        self.path = path
        self.params = params
        self.status = "queued"
        self.stage_name = ""
        self.progress: float | None = None
        self.created = time.time()
        self.started: float | None = None
        self.finished: float | None = None
        self.result: Any = None
        self.error: str | None = None
        self.logs: list[str] = []
        self.cancelled = False
        self.failed = False
        self._proc: subprocess.Popen | None = None
        self._lock = threading.Lock()

    # -- called from the pipeline ------------------------------------------
    def log(self, msg: str) -> None:
        line = f"{time.strftime('%H:%M:%S')} {msg}"
        print(f"[{self.id}] {msg}", flush=True)
        self.logs = (self.logs + [line])[-80:]
        self.save()

    def stage(self, name: str, progress: float | None = None) -> None:
        if name != self.stage_name:
            self.log(name)
        self.stage_name = name
        self.progress = progress
        self.save()

    def check(self) -> None:
        if self.cancelled:
            raise pipeline.Cancelled()

    def run(self, cmd: list[str], ok_codes=(0,), progress_total: float | None = None, gui_progress: bool = False) -> None:
        self.check()
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                                stdin=subprocess.DEVNULL)
        with self._lock:
            self._proc = proc
        stderr_lines: list[str] = []
        t = threading.Thread(target=lambda: stderr_lines.extend(proc.stderr), daemon=True)
        t.start()
        last_save = 0.0
        stdout_tail: list[str] = []
        for line in proc.stdout:
            stdout_tail = (stdout_tail + [line])[-20:]
            p = None
            if progress_total and line.startswith("out_time_us="):
                try:
                    p = int(line.split("=", 1)[1]) / 1e6 / progress_total
                except ValueError:
                    pass
            elif gui_progress and line.startswith("#GUI#progress"):
                m = re.search(r"(\d+)%", line)
                p = int(m.group(1)) / 100 if m else None
            if p is not None and time.time() - last_save > 5:
                self.progress = max(0.0, min(p, 1.0))
                self.save()
                last_save = time.time()
        proc.wait()
        t.join(timeout=5)
        with self._lock:
            self._proc = None
        if self.cancelled:
            raise pipeline.Cancelled()
        if proc.returncode not in ok_codes:
            tail = ("".join(stderr_lines) or "".join(stdout_tail)).strip()[-1500:]
            raise pipeline.PipelineError(f"{Path(cmd[0]).name} exited {proc.returncode}: {tail}")

    def save_report(self, report: dict) -> None:
        REPORTS_DIR.mkdir(parents=True, exist_ok=True)
        (REPORTS_DIR / f"{self.id}.json").write_text(json.dumps(report, indent=1))

    # -- bookkeeping ---------------------------------------------------------
    def cancel(self) -> None:
        self.cancelled = True
        with self._lock:
            if self._proc and self._proc.poll() is None:
                self._proc.terminate()

    def to_dict(self, logs: bool = False) -> dict:
        d = {
            "id": self.id, "kind": self.kind, "path": self.path, "status": self.status,
            "stage": self.stage_name,
            "progress": None if self.progress is None else round(self.progress, 3),
            "created": self.created, "started": self.started, "finished": self.finished,
            "params": self.params, "result": self.result, "error": self.error,
        }
        if logs:
            d["logs"] = self.logs
        return d

    def save(self) -> None:
        JOBS_DIR.mkdir(parents=True, exist_ok=True)
        tmp = JOBS_DIR / f".{self.id}.json"
        tmp.write_text(json.dumps(self.to_dict(logs=True)))
        tmp.replace(JOBS_DIR / f"{self.id}.json")

    @classmethod
    def load(cls, d: dict) -> "Job":
        job = cls(d["kind"], d["path"], d.get("params") or {}, job_id=d["id"])
        for k in ("status", "created", "started", "finished", "result", "error", "progress"):
            setattr(job, k, d.get(k))
        job.stage_name = d.get("stage") or ""
        job.logs = d.get("logs") or []
        return job


JOBS: dict[str, Job] = {}
QUEUE: "queue.Queue[str]" = queue.Queue()


def _restore_jobs() -> None:
    if not JOBS_DIR.exists():
        return
    for f in sorted(JOBS_DIR.glob("*.json")):
        try:
            job = Job.load(json.loads(f.read_text()))
        except Exception as e:  # noqa: BLE001
            print(f"skipping unreadable job file {f}: {e}", flush=True)
            continue
        if job.status == "running":
            job.status = "queued"
            job.logs.append(f"{time.strftime('%H:%M:%S')} requeued after restart")
        JOBS[job.id] = job
        if job.status == "queued":
            QUEUE.put(job.id)


def _worker() -> None:
    while True:
        job_id = QUEUE.get()
        job = JOBS.get(job_id)
        if not job or job.status != "queued":
            continue
        job.status = "running"
        job.started = time.time()
        job.save()
        try:
            if job.kind == "clean":
                opts = pipeline.Options(**job.params)
                job.result = pipeline.run_clean(job, job.path, opts)
            elif job.kind == "remove":
                job.result = pipeline.run_remove(job, job.path)
            job.status = "done"
            job.stage("done", progress=1.0)
        except pipeline.Cancelled:
            job.status = "cancelled"
            job.log("cancelled")
        except Exception as e:  # noqa: BLE001
            job.failed = True
            job.status = "failed"
            job.error = str(e) if isinstance(e, pipeline.PipelineError) else f"{type(e).__name__}: {e}"
            job.log(f"failed: {job.error}")
            if not isinstance(e, pipeline.PipelineError):
                traceback.print_exc()
        finally:
            job.finished = time.time()
            job.save()
            _notify(job)


def _title(path: str) -> str:
    """Movie folder name ("Die Hard (1988)"), or the file name for episodes."""
    p = Path(path)
    if is_sidecar := pipeline.is_sidecar(p):
        p = p.with_name(pipeline.sidecar_split(p)[0])
    movie_roots = ("/movies", "/documentaries_movies")
    if any(str(p).startswith(r + "/") for r in movie_roots) and p.parent.name not in ("", *movie_roots):
        return p.parent.name + (" (orphan sidecar)" if is_sidecar else "")
    return p.stem if p.suffix else p.name


def _notify(job: Job) -> None:
    """Post a finished job to the Matrix room behind NOTIFY_WEBHOOK_URL."""
    if not NOTIFY_WEBHOOK_URL:
        return
    result = job.result if isinstance(job.result, dict) else {}
    params = job.params or {}
    if job.status == "failed":
        label, detail = "❌ Failed", job.error or ""
    elif job.status == "cancelled":
        label, detail = "⏹️ Cancelled", ""
    elif job.kind == "remove":
        n = len(result.get("deleted") or []) + (result.get("removed_tracks") or 0)
        label, detail = "🗑️ Removed", result.get("message") or f"{n} clean file(s)/track(s) removed"
    elif params.get("dry_run"):
        label, detail = "🔎 Dry run ready for review", result.get("summary", "")
    elif result.get("applied"):
        where = "sidecar" if params.get("output") == "sidecar" else "track in file"
        if params.get("variant"):
            where += f" '{pipeline.track_title(params['variant'])}'"
        elif len(result.get("written") or []) > 1:
            names = [pipeline.sidecar_split(Path(w)) for w in result["written"] if w.endswith(".mka")]
            if len(names) > 1:
                where = "sidecars: " + ", ".join(pipeline.track_title(n[1]) for n in names if n)
        label, detail = f"✅ Clean audio written ({where})", result.get("summary", "")
    else:
        label, detail = "✅ Nothing to mute", result.get("summary", "")
    elapsed = ""
    if job.started and job.finished:
        mins, secs = divmod(int(job.finished - job.started), 60)
        elapsed = f"{mins}m{secs:02d}s"
    meta = " · ".join(x for x in (
        params.get("method") if job.kind == "clean" and params.get("method") != "auto" else "",
        "+".join(params.get("tiers") or []) if job.kind == "clean" else "",
        elapsed, f"job {job.id}") if x)
    title = _title(job.path)
    esc = lambda t: (str(t).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;"))
    plain = "\n".join(x for x in (f"🔇 Clean audio · {label}", title, detail, meta) if x)
    html = "<br>".join(x for x in (
        f"<b>🔇 Clean audio</b> · {esc(label)}", esc(title),
        f"<i>{esc(detail)}</i>" if detail else "", f"<small>{esc(meta)}</small>") if x)
    try:
        httpx.post(NOTIFY_WEBHOOK_URL, json={"text": plain, "html": html}, timeout=10).raise_for_status()
    except Exception as e:  # noqa: BLE001 - notification is best-effort
        print(f"[{job.id}] webhook notify failed: {e}", flush=True)


def _enqueue(kind: str, path: str, params: dict) -> dict:
    real = os.path.realpath(path)
    for other in JOBS.values():
        if other.path == real and other.status in ("queued", "running"):
            return {"error": f"job {other.id} is already {other.status} for this file", "job": other.to_dict()}
    job = Job(kind, real, params)
    JOBS[job.id] = job
    job.save()
    QUEUE.put(job.id)
    ahead = sum(1 for j in JOBS.values() if j.status in ("queued", "running")) - 1
    return {"job_id": job.id, "status": job.status, "jobs_ahead": ahead}


# ---------------------------------------------------------------------------
# MCP tools
# ---------------------------------------------------------------------------

mcp = FastMCP(
    "clean-audio",
    instructions=(
        "Makes 'English (Clean)' (profanity-muted) audio for movie/TV files. By default it writes "
        "'<name>.en.Clean.mka' and a redacted '<name>.en.Clean.srt' beside the video, which Jellyfin "
        "lists as an extra audio/subtitle track; the video file is never modified. It also writes a 'Light' "
        "version ('<name>.en.Clean-Light.mka': f-words and sh-words only) unless extra_variants=false. "
        "output='track' instead "
        "remuxes the clean track into the video file (for Plex). Typical flow: clean_find -> clean_inspect -> "
        "clean_start(dry_run=true) -> clean_report to review -> clean_start(dry_run=false) to write it. "
        "Transcripts are cached, so the second run skips Whisper. Jobs run one at a time; poll clean_status."
    ),
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)


def _walk_find(query: str, limit: int) -> list[dict]:
    terms = query.lower().split()
    out = []
    for root in pipeline.ALLOWED_ROOTS:
        if not os.path.isdir(root):
            continue
        for dirpath, dirnames, filenames in os.walk(root):
            depth = dirpath[len(root):].count(os.sep)
            if depth >= 3:
                dirnames[:] = []
            dirnames[:] = [d for d in dirnames if not d.startswith(".")]
            for name in filenames:
                if Path(name).suffix.lower() in pipeline.VIDEO_EXTS and not name.startswith("."):
                    full = os.path.join(dirpath, name)
                    if all(t in full.lower() for t in terms):
                        out.append({"path": full, "size_gb": round(os.path.getsize(full) / 1024**3, 2)})
                        if len(out) >= limit:
                            return out
    return out


def _plex_find(query: str, limit: int) -> list[dict]:
    headers = {"X-Plex-Token": pipeline.PLEX_TOKEN, "Accept": "application/json"}
    with httpx.Client(timeout=20, headers=headers) as client:
        r = client.get(f"{pipeline.PLEX_URL}/search", params={"query": query, "limit": str(limit)})
        r.raise_for_status()
        out = []
        for item in r.json()["MediaContainer"].get("Metadata", []):
            if item.get("type") not in ("movie", "episode"):
                continue
            for media in item.get("Media", []):
                for part in media.get("Part", []):
                    title = item.get("title")
                    if item.get("type") == "episode":
                        title = f"{item.get('grandparentTitle')} S{item.get('parentIndex', 0):02d}E{item.get('index', 0):02d} {title}"
                    out.append({"title": title, "year": item.get("year"), "path": part.get("file"),
                                "size_gb": round((part.get("size") or 0) / 1024**3, 2),
                                "resolution": media.get("videoResolution"),
                                "audio": f"{media.get('audioCodec')} {media.get('audioChannels')}ch"})
        return out[:limit]


@mcp.tool()
async def clean_find(query: str, limit: int = 15) -> Any:
    """Find movie/episode files by title. Uses Plex search (title, year, file
    path) and falls back to a filename search of the media share."""
    if pipeline.PLEX_URL and pipeline.PLEX_TOKEN:
        try:
            hits = await asyncio.to_thread(_plex_find, query, limit)
            if hits:
                return hits
        except Exception as e:  # noqa: BLE001
            print(f"plex search failed, falling back to filesystem: {e}", flush=True)
    return await asyncio.to_thread(_walk_find, query, limit)


@mcp.tool()
async def clean_inspect(path: str) -> Any:
    """Streams in a file, which audio track would be cleaned and how, whether
    clean sidecars or an embedded clean track already exist, and whether a
    transcript is cached."""
    def _inspect():
        src = pipeline.check_path(path)
        info = pipeline.ffprobe(src)
        streams = pipeline.summarize_streams(info)
        out: dict[str, Any] = {
            "path": str(src),
            "size_gb": round(src.stat().st_size / 1024**3, 2),
            "duration_min": round(float(info["format"].get("duration") or 0) / 60, 1),
            "streams": streams,
            "has_clean_track": bool(pipeline.clean_tracks(info)),
            "clean_sidecars": [p.name for p in pipeline.all_sidecars(src)],
            "sidecar_subtitles": sorted(p.name for p in src.parent.iterdir()
                                        if p.suffix.lower() == ".srt" and p.name.startswith(src.stem)),
        }
        try:
            stream = pipeline.pick_audio(info, None)
            layout = pipeline.resolve_layout(stream)
            out["would_clean"] = {"audio_stream": stream["type_index"], "layout": layout,
                                  "method": pipeline.choose_method("auto", layout)}
            key = pipeline._cache_key(src, stream, float(info["format"].get("duration") or 0))
            out["transcript_cached"] = (pipeline.STATE_DIR / "transcripts" / f"{key}.json").exists()
        except pipeline.PipelineError as e:
            out["would_clean"] = {"error": str(e)}
        return out
    try:
        return await asyncio.to_thread(_inspect)
    except pipeline.PipelineError as e:
        return {"error": str(e)}


@mcp.tool()
async def clean_start(
    path: str,
    dry_run: bool = True,
    tiers: Optional[list[Tier]] = None,
    extra_words: Optional[list[str]] = None,
    allow_words: Optional[list[str]] = None,
    method: Literal["auto", "center", "midside", "mute"] = "auto",
    audio_stream: Optional[int] = None,
    force: bool = False,
    subtitles: bool = True,
    pad_before: float = 0.10,
    pad_after: float = 0.15,
    skip_times: Optional[list[float]] = None,
    extra_windows: Optional[list[list[float]]] = None,
    retranscribe: bool = False,
    output: Optional[Literal["sidecar", "track"]] = None,
    variant: Optional[str] = None,
    extra_variants: bool = True,
) -> Any:
    """Queue a clean-audio job for one file.

    dry_run (default true): transcribe and report hits only; nothing is written.
      Run again with dry_run=false to write the track (the transcript is cached).
    tiers: word lists to mute; default strong+slurs+mild. "religious" (god,
      jesus, christ as exclamations) is opt-in. "god damn" is always muted with
      strong. "fword" and "shit" are narrow subsets of strong for a lighter edit
      (tiers=["fword", "shit"] mutes only f-words and sh-words).
    extra_words / allow_words: add or exempt words (plain words or regexes).
    method: auto picks "center" for surround (mute the centre channel only,
      music and effects keep playing), "midside" for stereo (cancel centred
      dialogue), else "mute" (silence all channels).
    audio_stream: audio track number (0-based among audio tracks); default is
      the default/most-channel English track.
    force: rebuild if clean sidecars / a clean track already exist.
    subtitles: cross-check against English subtitles, re-run Whisper on cues
      it missed, and write redacted "English (Clean)" subtitles alongside.
    pad_before / pad_after: seconds of padding around each word.
    skip_times: seconds; hits overlapping any of these are left unmuted
      (use for false positives from clean_report).
    extra_windows: [[start, end], ...] seconds to mute in addition.
    retranscribe: ignore the cached transcript.
    output: "sidecar" (default) writes "<name>.en.Clean.mka" (~0.5 GB) and
      "<name>.en.Clean.srt" next to the video without touching it; Jellyfin
      shows them as extra "Clean" audio/subtitle tracks. "track" instead
      remuxes the clean audio into the video file as an extra non-default
      track (Plex), which rewrites the whole file.
    variant: sidecar label for an additional version alongside the default
      one, e.g. variant="Strong" with tiers=["strong"] writes
      "<name>.en.Clean-Strong.mka" titled "English (Clean - Strong)". Letters and
      digits only; sidecar output only.
    extra_variants (default true): a plain sidecar run (no variant) also writes
      the lighter version(s) from CLEAN_EXTRA_VARIANTS, by default "Light"
      (f-words and sh-words only) as "<name>.en.Clean-Light.mka". Same
      transcript, one extra render. Versions already on disk are skipped
      unless force. Set false to write only the main version.
    """
    params = {
        "dry_run": dry_run,
        "tiers": list(tiers) if tiers else list(words.DEFAULT_TIERS),
        "extra_words": extra_words or [],
        "allow_words": allow_words or [],
        "method": method,
        "audio_stream": audio_stream,
        "force": force,
        "subtitles": subtitles,
        "pad_before": pad_before,
        "pad_after": pad_after,
        "skip_times": skip_times or [],
        "extra_windows": extra_windows or [],
        "retranscribe": retranscribe,
        "output": output or pipeline.DEFAULT_OUTPUT,
        "variant": variant or None,
        "extra_variants": extra_variants,
    }
    try:
        words.Matcher(params["tiers"], params["extra_words"], set(params["allow_words"]))
        await asyncio.to_thread(pipeline.check_path, path)
    except (ValueError, pipeline.PipelineError) as e:
        return {"error": str(e)}
    return _enqueue("clean", path, params)


@mcp.tool()
async def clean_remove(path: str) -> Any:
    """Undo a clean job. Given a video, delete all its ".en.Clean*.mka/.srt"
    sidecars (every variant) and remux out any embedded 'English (Clean)'
    track. Given a sidecar path (one variant, or an orphan from clean_list),
    delete just that sidecar pair."""
    check = pipeline.check_sidecar_path if Path(path).suffix.lower() in (".mka", ".srt") else pipeline.check_path
    try:
        await asyncio.to_thread(check, path)
    except pipeline.PipelineError as e:
        return {"error": str(e)}
    return _enqueue("remove", path, {})


@mcp.tool()
async def clean_list(orphans_only: bool = False, scan: bool = False, limit: int = 500) -> Any:
    """Clean sidecars and the video each belongs to. Orphans (video renamed or
    upgraded by Radarr/Sonarr) have video=null: re-run clean_start on the new
    file (cached transcripts don't carry over) and clean_remove the orphan.
    scan=true walks the whole media share instead of the server's own record
    (finds sidecars made elsewhere; takes minutes over NFS)."""
    return await asyncio.to_thread(pipeline.list_sidecars, orphans_only, scan, limit)


@mcp.tool()
async def clean_status(job_id: Optional[str] = None, limit: int = 15) -> Any:
    """One job (with its log) or the most recent jobs."""
    if job_id:
        job = JOBS.get(job_id)
        return job.to_dict(logs=True) if job else {"error": f"unknown job {job_id}"}
    recent = sorted(JOBS.values(), key=lambda j: j.created, reverse=True)[:limit]
    return [{k: v for k, v in j.to_dict().items() if k not in ("params",)} for j in recent]


@mcp.tool()
async def clean_report(job_id: str, tier: Optional[Tier] = None, limit: int = 300) -> Any:
    """What a clean job found: per-word counts, every hit with timestamp and
    context, mute windows, and subtitle cues Whisper could not confirm (review
    those, then add extra_windows/skip_times and re-run)."""
    f = REPORTS_DIR / f"{job_id}.json"
    if not f.exists():
        job = JOBS.get(job_id)
        return {"error": "no report yet", "status": job.status if job else "unknown job"}
    report = json.loads(f.read_text())
    hits = report.get("hits", [])
    if tier:
        hits = [h for h in hits if h["tier"] == tier]
    for h in hits:
        h["at"] = time.strftime("%H:%M:%S", time.gmtime(h["start"])) + f".{int(h['start'] * 10) % 10}"
    report["hits_total"] = len(hits)
    report["hits"] = hits[:limit]
    report["windows_total"] = len(report.get("windows", []))
    report["windows"] = report.get("windows", [])[:limit]
    return report


@mcp.tool()
async def clean_cancel(job_id: str) -> Any:
    """Cancel a queued or running job. A running remux is killed before the
    original file is replaced, so the source is never left half-written."""
    job = JOBS.get(job_id)
    if not job:
        return {"error": f"unknown job {job_id}"}
    if job.status == "queued":
        job.status = "cancelled"
        job.finished = time.time()
        job.save()
    elif job.status == "running":
        job.cancel()
    return job.to_dict()


@mcp.tool()
async def clean_wordlist() -> Any:
    """The built-in word tiers (regexes matched against whole, lowercased words)
    and which are on by default."""
    return {"default_tiers": words.DEFAULT_TIERS, "tiers": words.TIERS, "track_title": pipeline.TRACK_TITLE}


# ---------------------------------------------------------------------------
# HTTP app: bearer auth + health probe around the MCP endpoint (/mcp)
# ---------------------------------------------------------------------------

class BearerAuthMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        if request.url.path == "/healthz":
            return await call_next(request)
        if MCP_TOKEN:
            if request.headers.get("authorization", "") != f"Bearer {MCP_TOKEN}":
                return JSONResponse({"error": "unauthorized"}, status_code=401)
        return await call_next(request)


async def _healthz(_request: Request) -> PlainTextResponse:
    return PlainTextResponse("ok")


app = mcp.streamable_http_app()
app.add_middleware(BearerAuthMiddleware)
app.router.routes.append(Route("/healthz", _healthz, methods=["GET"]))


if __name__ == "__main__":
    import uvicorn

    _restore_jobs()
    threading.Thread(target=_worker, daemon=True, name="worker").start()
    uvicorn.run(app, host="0.0.0.0", port=PORT)
