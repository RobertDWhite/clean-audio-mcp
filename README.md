# clean-audio-mcp

MCP server that adds an **"English (Clean)"** audio track to movie/TV files:
Whisper transcribes the dialogue, profanity is matched against tiered word
lists, and only the dialogue is muted for each hit, so music and effects keep
playing. The result is remuxed into the file as an extra non-default E-AC-3
track (plus a redacted subtitle track for MKV), and Plex shows it as another
audio stream.

## Pipeline

1. **Probe** — pick the default/most-channel English audio track.
2. **Transcribe** — the centre channel (surround) or the downmix (stereo),
   levelled with `dynaudnorm`, in 10-minute chunks against an
   OpenAI-compatible Whisper endpoint (speaches) with word timestamps.
   Transcripts are cached in `/state/transcripts`, so re-runs are instant.
3. **Match** — `words.py` tiers: `strong`, `slurs`, `mild` (default on) and
   `religious` (opt-in), plus per-job `extra_words` / `allow_words`.
4. **Subtitle cross-check** — if an English sidecar or embedded text subtitle
   has more profanity in a cue than Whisper found nearby, that window is
   re-transcribed with the cue text as the prompt. Anything still missing is
   listed in the report as `unresolved_subtitle_cues`.
5. **Render** — `asendcmd` switches a named `volume` filter at each window:
   - `center` (surround): mute only FC.
   - `midside` (stereo): swap in the side signal (L−R), which cancels centred
     dialogue while keeping wide music/effects.
   - `mute`: silence all channels.
6. **Mux** — `mkvmerge` (MKV) or `ffmpeg` (MP4) to a hidden temp file beside
   the source, verify stream count/duration/video codecs, then atomic rename.
   A partial Plex refresh of that folder follows.

`clean_remove` drops the clean tracks again, so the operation is reversible.

## Tools

| Tool | Purpose |
|------|---------|
| `clean_find` | Find files by title (Plex search, filesystem fallback) |
| `clean_inspect` | Streams, chosen track/method, existing clean track, cached transcript |
| `clean_start` | Queue a job (`dry_run` defaults to true) |
| `clean_status` | Job progress and log |
| `clean_report` | Hits with timestamps and context, windows, unresolved cues |
| `clean_cancel` | Cancel a queued/running job |
| `clean_remove` | Queue removal of the clean tracks |
| `clean_wordlist` | Show tiers |

## Config (env)

| Var | Default |
|-----|---------|
| `MCP_TOKEN` | bearer token (required in prod) |
| `WHISPER_URL` | `http://speaches.riffado.svc.cluster.local:8000/v1` |
| `WHISPER_MODEL` | `deepdml/faster-whisper-large-v3-turbo-ct2` |
| `ALLOWED_ROOTS` | `/movies,/documentaries_movies,/tv,/documentaries_series` |
| `PLEX_URL`, `PLEX_TOKEN` | optional; search + refresh |
| `CLEAN_TRACK_TITLE` | `English (Clean)` |
| `STATE_DIR`, `SCRATCH_DIR` | `/state`, `/scratch` |

Mount media at the same paths Plex uses so refreshes line up.
