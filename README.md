# clean-audio-mcp

MCP server that makes an **"English (Clean)"** audio track for movie/TV files:
Whisper transcribes the dialogue, profanity is matched against tiered word
lists, and only the dialogue is muted for each hit, so music and effects keep
playing.

By default the result is written **beside** the video as external files that
Jellyfin lists as extra tracks; the video itself is never modified:

```
Die Hard (1988) [Bluray-2160p].mkv               # untouched
Die Hard (1988) [Bluray-2160p].en.Clean.mka      # E-AC-3, ~0.5 GB, "English (Clean)"
Die Hard (1988) [Bluray-2160p].en.Clean.srt      # redacted subtitles (if English subs exist)
Die Hard (1988) [Bluray-2160p].en.Clean-Light.mka  # f-words and sh-words only, "English (Clean - Light)"
Die Hard (1988) [Bluray-2160p].en.Clean-Light.srt
```

Jellyfin parses `.en.Clean` as language English, title "Clean". Every sidecar
run writes both versions by default: the full one and **Light**
(`CLEAN_EXTRA_VARIANTS`, default `Light=fword+shit`). They share one
transcript, so Light costs one extra render. Versions already on disk are
skipped unless `force`; `extra_variants=false` writes only the main one. Other
one-off versions can be added with `variant`, e.g. `tiers=["strong"],
variant="Strong"` writes `.en.Clean-Strong.mka`. Plex ignores
`.mka` files (it has no external-audio support), but it will list the `.srt`
as another English subtitle. `output="track"` instead remuxes the clean audio
into the video file as an extra non-default track, which is the only way to
get it into Plex.

## Pipeline

1. **Probe** — pick the default/most-channel English audio track.
2. **Transcribe** — the centre channel (surround) or the downmix (stereo),
   levelled with `dynaudnorm`, in 10-minute chunks against an
   OpenAI-compatible Whisper endpoint (speaches) with word timestamps.
   Transcripts are cached in `/state/transcripts`, so re-runs are instant.
3. **Match** — `words.py` tiers: `strong`, `slurs`, `mild` (default on) and
   `religious` (opt-in), plus per-job `extra_words` / `allow_words`. `fword`
   and `shit` are narrow subsets of `strong` for lighter edits.
4. **Subtitle cross-check** — if an English sidecar or embedded text subtitle
   has more profanity in a cue than Whisper found nearby, that window is
   re-transcribed with the cue text as the prompt. Anything still missing is
   listed in the report as `unresolved_subtitle_cues`.
5. **Render** — `asendcmd` switches a named `volume` filter at each window:
   - `center` (surround): mute only FC.
   - `midside` (stereo): swap in the side signal (L−R), which cancels centred
     dialogue while keeping wide music/effects.
   - `mute`: silence all channels.
6. **Write** — `sidecar` (default): `mkvmerge` wraps the audio (with the
   source track's start offset baked in) to a hidden temp file, which is
   verified (one audio stream, duration) and renamed into place; then
   Jellyfin is told about the new files. `track`: `mkvmerge` (MKV) or `ffmpeg`
   (MP4) remux to a temp file, verify stream count/duration/video codecs,
   atomic rename over the source, partial Plex refresh.

`clean_remove` deletes the sidecars / remuxes the track back out.

Sidecars are named after the video, so when Radarr/Sonarr upgrades or renames
a file the old sidecar is orphaned. `clean_list orphans_only=true` finds them.

## Tools

| Tool | Purpose |
|------|---------|
| `clean_find` | Find files by title (Plex search, filesystem fallback) |
| `clean_inspect` | Streams, chosen track/method, existing sidecars/clean track, cached transcript |
| `clean_start` | Queue a job (`dry_run` defaults to true) |
| `clean_status` | Job progress and log |
| `clean_report` | Hits with timestamps and context, windows, unresolved cues |
| `clean_cancel` | Cancel a queued/running job |
| `clean_remove` | Delete a video's sidecars (or a given orphan sidecar); remux out an embedded clean track |
| `clean_list` | All clean sidecars and their videos; flags orphans |
| `clean_wordlist` | Show tiers |

## Config (env)

| Var | Default |
|-----|---------|
| `MCP_TOKEN` | bearer token (required in prod) |
| `WHISPER_URL` | `http://speaches.riffado.svc.cluster.local:8000/v1` |
| `WHISPER_MODEL` | `deepdml/faster-whisper-large-v3-turbo-ct2` |
| `ALLOWED_ROOTS` | `/movies,/documentaries_movies,/tv,/documentaries_series` |
| `DEFAULT_OUTPUT` | `sidecar` (or `track`) |
| `CLEAN_SIDECAR_TAG` | `Clean` (the title part of `.en.<tag>.mka`) |
| `CLEAN_EXTRA_VARIANTS` | `Light=fword+shit` (extra versions per sidecar run, `Name=tier+tier;...`; empty to disable) |
| `JELLYFIN_URL`, `JELLYFIN_API_KEY` | optional; notify Jellyfin of new sidecars |
| `PLEX_URL`, `PLEX_TOKEN` | optional; search, and refresh in `track` mode |
| `NOTIFY_WEBHOOK_URL` | optional; Matrix hookshot generic webhook, posted when a job finishes (done, dry run, failed, removed) |
| `CLEAN_TRACK_TITLE` | `English (Clean)` |
| `STATE_DIR`, `SCRATCH_DIR` | `/state`, `/scratch` |

Mount media at the same paths Plex and Jellyfin use so refreshes line up.
