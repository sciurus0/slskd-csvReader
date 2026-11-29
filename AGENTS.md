# slskd-csvReader — agent instructions

Python tooling that pipelines CSV / Spotify playlist tracks into an [slskd](https://github.com/slskd/slskd) download queue over HTTP.

**Product UI name:** Playlist Downloader (`webapp/`).  
**Design system:** cassette-futurism

## Layout

- Active development tree: this directory (`DEV`). Production copy: sibling `PROD/`.
- Does **not** contain the slskd daemon; it expects an HTTP API (local default `http://localhost:5030`).
- Operator console: `webapp/` (FastAPI + static desk). Brand as **Playlist Downloader**; cassette-futurism amber CRT (D002) with viewport-aware shell (D001).
- **Primary desk:** playlists, Run/Dry-run pipeline, Process queue, Resume checkpoint, Cancel job. Running jobs lock other actions; **Cancel job** (`POST /api/runs/{id}/cancel`) unlocks.
- **Advanced** (collapsed on the desk): merge/trim/reconcile/retry/cleanup/report + SLSKD tuning and extra pipeline flags — same `/api/runs/*` routes, not CLI-only.
- Searches wait for SLSKD Soulseek login after VPN flaps instead of skip-failing the queue. Resume at checkpoint end logs “nothing left to search” (no Soulseek traffic).

## Local setup

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
```

## Cursor Cloud specific instructions

Cloud agents run on Ubuntu and do **not** have your home SLSKD daemon or local download library. This file is the cloud contract (User Rules and Mac rule-symlinks do not load). Push before switching devices or starting a Cloud Agent.

- Install via `.cursor/environment.json` (`pip install -r requirements.txt` in a venv).
- Secrets/dashboard if needed: host URL and credentials for a reachable slskd instance (values used in `slskd_config.py`). Prefer not committing real endpoints.
- Cloud-safe work: pure python, dry-run paths, unit-style parsing of fixtures under `fixtures/`, docs, refactors that don't require a live slskd.
- Do **not** assume `localhost:5030` is available or that queue mutations are reversible in cloud — skip live queue runs unless a test endpoint is provided as a secret.
- Product board: [slskd-csvReader #2](https://github.com/users/sciurus0/projects/2).

## Git

Remote: https://github.com/sciurus0/slskd-csvReader

When the work on a PR for this repo is done (complete, not a draft), merge it with `gh pr merge` after required checks pass, or enable auto-merge. If merge is blocked, report the blocker; do not force-push or admin-bypass. Merge only that PR.
