(() => {
  const statusBody = document.getElementById("status-body");
  const logBody = document.getElementById("log-body");
  const logFocusLabel = document.getElementById("log-focus-label");
  const message = document.getElementById("message");
  const playlistList = document.getElementById("playlist-list");
  const libraryList = document.getElementById("library-list");
  const authBanner = document.getElementById("auth-banner");
  const authDetail = document.getElementById("auth-detail");
  const reauthCommand = document.getElementById("reauth-command");
  const reauthRow = document.getElementById("reauth-row");
  const reauthHint = document.getElementById("reauth-hint");
  const authAttempt = document.getElementById("auth-attempt");
  const ledRun = document.getElementById("led-run");
  const ledRunLabel = document.getElementById("led-run-label");
  const ledSpotify = document.getElementById("led-spotify");
  const ledSpotifyLabel = document.getElementById("led-spotify-label");
  const themeToggle = document.getElementById("theme-toggle");
  const jobPill = document.getElementById("job-pill");
  const jobPillText = document.getElementById("job-pill-text");
  const jobPillSpinner = jobPill ? jobPill.querySelector(".spinner") : null;
  const jobLine = document.getElementById("job-line");
  const busyLock = document.getElementById("busy-lock");
  const cancelJobBtn = document.getElementById("cancel-job");
  const jobIdEl = document.getElementById("job-id");
  const runHistory = document.getElementById("run-history");
  const confirmBar = document.getElementById("confirm-bar");
  const confirmText = document.getElementById("confirm-text");
  const confirmYes = document.getElementById("confirm-yes");
  const confirmNo = document.getElementById("confirm-no");
  const THEME_KEY = "playlist-downloader-theme";
  const THEMES = ["dark", "light", "system"];
  const runButtons = () => document.querySelectorAll(
    "button[id^='btn-'], button[data-action], button[data-playlist-action], #refresh-library, #save-library-selection, #library-select-all, #library-select-none, #copy-reauth"
  );
  const BUSY_TITLE = "Desk locked — cancel the running job first";

  let pollTimer = null;
  let playlists = [];
  let library = [];
  let busy = false;
  let focusRunId = null;
  let focusWasRunning = false;
  let recentRuns = [];
  let confirmResolver = null;

  function applyTheme(theme) {
    const next = THEMES.includes(theme) ? theme : "dark";
    document.documentElement.setAttribute("data-theme", next);
    try { localStorage.setItem(THEME_KEY, next); } catch (_) { /* ignore */ }
    if (themeToggle) {
      themeToggle.textContent = "Theme: " + next;
      themeToggle.setAttribute("aria-pressed", next === "light" ? "true" : "false");
    }
  }

  function initTheme() {
    let saved = "dark";
    try { saved = localStorage.getItem(THEME_KEY) || "dark"; } catch (_) { /* ignore */ }
    applyTheme(saved);
  }

  function setLed(el, labelEl, state, label) {
    if (el) el.setAttribute("data-state", state);
    if (labelEl) labelEl.textContent = label;
  }

  function showMessage(text, kind) {
    message.hidden = !text;
    message.textContent = text || "";
    message.className = "message" + (kind ? " " + kind : "");
  }

  function showRefreshResult(text, kind) {
    showMessage(text, kind);
    if (text) message.scrollIntoView({ block: "nearest" });
  }

  function showAuthAttempt(text, kind) {
    if (!authAttempt) return;
    authAttempt.hidden = !text;
    authAttempt.textContent = text || "";
    authAttempt.className = "message" + (kind ? " " + kind : "");
    if (text && authBanner) {
      authBanner.hidden = false;
      authBanner.scrollIntoView({ block: "nearest" });
    }
  }

  function formatWhen(ts) {
    if (ts == null || !Number.isFinite(Number(ts))) return "";
    try {
      return new Date(Number(ts) * 1000).toLocaleString();
    } catch (_) {
      return "";
    }
  }

  function renderJobStatus(run) {
    const status = run ? (run.status || "idle") : "idle";
    const action = run ? (run.action || "run") : "";
    if (jobPill) {
      jobPill.className = "status-pill " + status;
    }
    if (jobPillText) jobPillText.textContent = status;
    if (jobPillSpinner) {
      const spin = status === "running" || status === "starting" || status === "queued";
      jobPillSpinner.hidden = !spin;
    }
    if (!run) {
      if (jobLine) {
        jobLine.textContent = "No run yet — start a pipeline or ops action.";
        jobLine.className = "job-line muted";
      }
      if (jobIdEl) {
        jobIdEl.hidden = true;
        jobIdEl.textContent = "";
      }
      if (logFocusLabel) logFocusLabel.textContent = "—";
      setLed(ledRun, ledRunLabel, "idle", "RUN IDLE");
      return;
    }
    const exit =
      run.returncode != null && run.returncode !== undefined
        ? " · exit " + run.returncode
        : "";
    if (jobLine) {
      jobLine.textContent = action + exit;
      jobLine.className = "job-line";
    }
    if (jobIdEl) {
      jobIdEl.hidden = false;
      jobIdEl.textContent = run.id || "";
    }
    if (logFocusLabel) {
      logFocusLabel.textContent = status.toUpperCase() + " · " + action;
    }
    if (status === "running" || status === "starting" || status === "queued") {
      setLed(ledRun, ledRunLabel, "run", "RUN " + String(action).toUpperCase());
    } else if (status === "failed") {
      setLed(ledRun, ledRunLabel, "error", "RUN FAILED");
    } else if (status === "succeeded") {
      setLed(ledRun, ledRunLabel, "ok", "RUN OK");
    } else {
      setLed(ledRun, ledRunLabel, "idle", "RUN IDLE");
    }
  }

  function renderHistory(runs, selectedId) {
    recentRuns = runs || [];
    if (!runHistory) return;
    if (!recentRuns.length) {
      runHistory.innerHTML = '<li class="muted">No runs yet.</li>';
      return;
    }
    runHistory.innerHTML = "";
    recentRuns.forEach((run) => {
      const li = document.createElement("li");
      const btn = document.createElement("button");
      btn.type = "button";
      const st = run.status || "idle";
      btn.className = "run-history-item " + st + (run.id === selectedId ? " selected" : "");
      btn.dataset.runId = run.id;
      const top = document.createElement("div");
      top.className = "run-history-top";
      const name = document.createElement("span");
      name.className = "run-history-name";
      name.textContent = run.action || run.id;
      const pill = document.createElement("span");
      pill.className = "status-pill " + st;
      pill.textContent = st;
      top.appendChild(name);
      top.appendChild(pill);
      const when = document.createElement("span");
      when.className = "run-history-time";
      when.textContent = formatWhen(run.finished_at || run.started_at);
      btn.appendChild(top);
      btn.appendChild(when);
      btn.addEventListener("click", () => {
        focusRunId = run.id;
        refreshLog(run.id, { announce: false, selectOnly: true }).catch(() => {});
        renderHistory(recentRuns, focusRunId);
      });
      li.appendChild(btn);
      runHistory.appendChild(li);
    });
  }

  function numOrNull(id) {
    const el = document.getElementById(id);
    if (!el || el.value === "" || el.value == null) return null;
    const n = Number(el.value);
    return Number.isFinite(n) ? n : null;
  }

  function val(id) {
    const el = document.getElementById(id);
    return el ? (el.value || "").trim() : "";
  }

  function checked(id) {
    const el = document.getElementById(id);
    return !!(el && el.checked);
  }

  function selectionMode() {
    const el = document.querySelector('input[name="selection"]:checked');
    return el ? el.value : "saved";
  }

  function hideConfirm() {
    if (confirmBar) confirmBar.hidden = true;
    if (confirmResolver) {
      const resolve = confirmResolver;
      confirmResolver = null;
      resolve(false);
    }
  }

  function confirmLive(label) {
    // In-desk confirm — window.confirm is often blocked or easy to miss,
    // which made Run pipeline look like a dead click.
    return new Promise((resolve) => {
      hideConfirm();
      confirmResolver = resolve;
      if (confirmText) {
        confirmText.textContent =
          "Run “" + label + "”? This may change queue/ledger/checkpoint state.";
      }
      if (confirmBar) {
        confirmBar.hidden = false;
        confirmBar.scrollIntoView({ block: "nearest", behavior: "smooth" });
      }
      if (confirmYes) confirmYes.focus();
      showMessage("Confirm the run in Job status (or Cancel).", null);
    });
  }

  if (confirmYes) {
    confirmYes.addEventListener("click", () => {
      const resolve = confirmResolver;
      confirmResolver = null;
      if (confirmBar) confirmBar.hidden = true;
      if (resolve) resolve(true);
    });
  }
  if (confirmNo) {
    confirmNo.addEventListener("click", () => {
      const resolve = confirmResolver;
      confirmResolver = null;
      if (confirmBar) confirmBar.hidden = true;
      if (resolve) resolve(false);
      showMessage("Cancelled — no run started.", null);
    });
  }

  function setBusy(isBusy) {
    busy = isBusy;
    if (busyLock) busyLock.hidden = !isBusy;
    if (cancelJobBtn) {
      cancelJobBtn.hidden = !isBusy;
      cancelJobBtn.disabled = false;
    }
    runButtons().forEach((btn) => {
      if (btn.dataset.action === "refresh" || btn.id === "copy-reauth") return;
      if (btn.classList.contains("tab")) return;
      if (btn.id === "cancel-job") return;
      btn.disabled = isBusy;
      if (isBusy) {
        btn.title = BUSY_TITLE;
      } else if (btn.title === BUSY_TITLE) {
        btn.title = "";
      }
    });
    playlistList.querySelectorAll("input").forEach((cb) => { cb.disabled = isBusy; });
    libraryList.querySelectorAll("input").forEach((cb) => { cb.disabled = isBusy; });
    updatePipelineButtons();
  }

  const PIPELINE_TITLES = {
    "btn-pipeline": "Live: export → merge → search/enqueue via SLSKD",
    "btn-pipeline-dry": "Same pipeline steps without live queue mutations",
  };

  function updatePipelineButtons() {
    const anyEnabled = playlists.some((pl) => pl.enabled);
    const sel = selectionMode();
    const needsSaved = sel === "saved" || sel === "saved_indices";
    ["btn-pipeline", "btn-pipeline-dry"].forEach((id) => {
      const btn = document.getElementById(id);
      if (!btn) return;
      const block = busy || (needsSaved && !anyEnabled && sel === "saved");
      btn.disabled = block;
      if (busy) {
        btn.title = BUSY_TITLE;
      } else if (block && needsSaved) {
        btn.title = "Enable at least one saved playlist";
      } else {
        btn.title = PIPELINE_TITLES[id] || btn.getAttribute("title") || "";
      }
    });
  }

  async function cancelActiveJob() {
    if (!focusRunId) {
      showMessage("No active run to cancel.", "error");
      return;
    }
    if (cancelJobBtn) cancelJobBtn.disabled = true;
    try {
      const res = await fetch("/api/runs/" + encodeURIComponent(focusRunId) + "/cancel", {
        method: "POST",
      });
      if (!res.ok) {
        const detail = await res.text();
        throw new Error(detail || ("cancel " + res.status));
      }
      const data = await res.json();
      showMessage("Cancel requested — unlocking desk.", "ok");
      renderJobStatus(data);
      await refreshLog(data.id || focusRunId, { announce: false });
      await refreshStatus();
    } catch (err) {
      showMessage("Cancel failed: " + (err && err.message ? err.message : err), "error");
      if (cancelJobBtn && busy) cancelJobBtn.disabled = false;
    }
  }

  if (cancelJobBtn) {
    cancelJobBtn.addEventListener("click", () => {
      cancelActiveJob();
    });
  }

  const REAUTH_HINTS = {
    reauth: "Access tokens refresh on their own. This banner means the refresh token is missing, expired, or revoked (about 6 months from the last Mac login). Re-auth on a Mac — the NAS cannot open the login page.",
    config: "Spotify rejected the app credentials. Check the client id and secret in config.ini or the environment. Stored tokens were left in place.",
    retry: "Spotify did not answer the token refresh. Wait a moment and use Refresh. Stored tokens were left in place."
  };

  function renderAuth(token) {
    if (!token || token.ok) {
      authBanner.hidden = true;
      return;
    }
    const action = token.action || "reauth";
    authBanner.hidden = false;
    authDetail.textContent = token.detail || "Spotify tokens unavailable";
    const showReauth = action === "reauth";
    if (reauthRow) reauthRow.hidden = !showReauth;
    if (reauthHint) {
      if (action === "reauth") {
        reauthHint.textContent = "Refresh token opens a Spotify sign-in window on this computer. The server does not open that window.";
      } else {
        reauthHint.textContent = REAUTH_HINTS[action] || REAUTH_HINTS.reauth;
      }
    }
    reauthCommand.textContent = token.reauth_command || "NAS_HOST=nas bash scripts/nas-spotify-reauth.sh";
  }

  function renderWorkspace(data) {
    const saved = data.saved_playlists || {};
    const ckpt = data.checkpoint || {};
    const token = data.spotify_token || {};
    const lines = [
      "workspace:  " + data.workspace,
      "slskd:      " + data.slskd_base_url,
      "queue:      " + (data.queue_rows == null ? "(missing)" : data.queue_rows + " rows"),
      "ledger:     " + (data.ledger_rows == null ? "(missing)" : data.ledger_rows + " rows"),
      "saved:      " + (saved.enabled || 0) + "/" + (saved.count || 0) + " enabled",
      "checkpoint: " + (ckpt.exists ? "yes (" + ckpt.size + " B)" : "none"),
      "spotify:    " + (
        token.ok
          ? "ok"
          : token.action === "config"
            ? "CHECK CONFIG"
            : token.action === "retry"
              ? "RETRY"
              : "NEEDS REAUTH"
      ) + " — " + (token.detail || ""),
    ];
    if (saved.names && saved.names.length) {
      lines.push("playlists:  " + saved.names.join(", "));
    }
    if (data.active_run) {
      lines.push("active:     " + data.active_run.action + " (" + data.active_run.id + ")");
    } else {
      lines.push("active:     none");
    }
    statusBody.textContent = lines.join("\n");
    renderAuth(token);
    if (token.ok) {
      setLed(ledSpotify, ledSpotifyLabel, "ok", "SPOTIFY OK");
    } else if (token && Object.keys(token).length) {
      const action = token.action || "reauth";
      const ledLabel = action === "config"
        ? "SPOTIFY CONFIG"
        : action === "retry"
          ? "SPOTIFY WAIT"
          : "SPOTIFY REAUTH";
      setLed(ledSpotify, ledSpotifyLabel, "error", ledLabel);
    } else {
      setLed(ledSpotify, ledSpotifyLabel, "unknown", "SPOTIFY —");
    }
  }

  async function refreshStatus() {
    const res = await fetch("/api/status");
    if (!res.ok) throw new Error("status " + res.status);
    const data = await res.json();
    renderWorkspace(data);

    const recent = data.recent_runs || [];
    const active = data.active_run || null;
    const focus =
      active ||
      (focusRunId && recent.find((r) => r.id === focusRunId)) ||
      recent[0] ||
      null;

    if (focus) {
      focusRunId = focus.id;
      renderHistory(recent, focusRunId);
      await refreshLog(focus.id, { announce: false });
      if (focus.status === "running" || (active && active.id === focus.id)) {
        schedulePoll(focus.id);
      } else {
        clearPoll();
      }
    } else {
      focusRunId = null;
      renderHistory(recent, null);
      renderJobStatus(null);
      logBody.textContent = "(none)";
      clearPoll();
    }
    setBusy(!!active);
  }

  async function refreshLog(runId, { announce = false, selectOnly = false } = {}) {
    const res = await fetch("/api/runs/" + encodeURIComponent(runId));
    if (!res.ok) return;
    const data = await res.json();
    focusRunId = data.id || runId;
    const header =
      "[" + data.status + "] " + data.action + " " + data.id +
      (data.returncode != null ? " exit=" + data.returncode : "") +
      "\n\n";
    const tail = data.log_tail || "(empty log)";
    logBody.textContent = header + tail;
    const emptyResume = /Checkpoint complete \(\d+\/\d+\).*nothing left to search/i.test(tail);
    if (emptyResume && data.status && data.status !== "running") {
      renderJobStatus({
        ...data,
        action: (data.action || "resume") + " · nothing left to search",
      });
      showMessage(
        "Checkpoint already complete — no SLSKD searches. Use Process queue for a fresh pass, or clear checkpoint.",
        "ok"
      );
    } else {
      renderJobStatus(data);
    }
    renderHistory(recentRuns, focusRunId);

    const isActive = data.status === "running" || data.status === "starting" || data.status === "queued";
    if (isActive) {
      focusWasRunning = true;
      setBusy(true);
      schedulePoll(runId);
      return;
    }

    if (selectOnly) {
      clearPoll();
      return;
    }

    clearPoll();
    setBusy(false);
    if (announce || focusWasRunning) {
      showMessage(
        data.status === "succeeded" ? "Run finished OK" : "Run failed (see log)",
        data.status === "succeeded" ? "ok" : "error"
      );
      focusWasRunning = false;
      try {
        const st = await fetch("/api/status");
        if (st.ok) {
          const payload = await st.json();
          renderWorkspace(payload);
          renderHistory(payload.recent_runs || [], focusRunId);
        }
      } catch (_) { /* ignore */ }
    }
  }

  async function refreshStatusQuiet() {
    try { await refreshStatus(); } catch (_) { /* ignore */ }
  }

  function schedulePoll(runId) {
    clearPoll();
    pollTimer = setInterval(() => {
      refreshLog(runId, { announce: true }).catch(() => {});
    }, 2000);
  }

  function clearPoll() {
    if (pollTimer) {
      clearInterval(pollTimer);
      pollTimer = null;
    }
  }

  function renderSaved() {
    if (!playlists.length) {
      playlistList.innerHTML =
        '<li class="muted">No saved playlists. Refresh Library from Spotify and save a selection.</li>';
      updatePipelineButtons();
      return;
    }
    playlistList.innerHTML = "";
    playlists.forEach((pl) => {
      const li = document.createElement("li");
      li.className = "playlist-row";
      const label = document.createElement("label");
      label.className = "switch-row";
      const input = document.createElement("input");
      input.type = "checkbox";
      input.checked = !!pl.enabled;
      input.addEventListener("change", () => savePlaylistUpdates([{ id: pl.id, enabled: input.checked }]));
      const track = document.createElement("span");
      track.className = "switch-track";
      const name = document.createElement("span");
      name.className = "playlist-name";
      name.textContent = pl.name || pl.id;
      label.appendChild(input);
      label.appendChild(track);
      label.appendChild(name);
      li.appendChild(label);
      playlistList.appendChild(li);
    });
    updatePipelineButtons();
  }

  function renderLibrary() {
    if (!library.length) {
      libraryList.innerHTML = '<li class="muted">No library playlists loaded.</li>';
      return;
    }
    libraryList.innerHTML = "";
    library.forEach((pl) => {
      const li = document.createElement("li");
      li.className = "playlist-row";
      const label = document.createElement("label");
      label.className = "library-check";
      const input = document.createElement("input");
      input.type = "checkbox";
      input.dataset.id = pl.id;
      input.dataset.name = pl.name || "";
      const name = document.createElement("span");
      name.className = "playlist-name";
      const tracks = pl.tracks_total != null && pl.tracks_total >= 0 ? " (" + pl.tracks_total + ")" : "";
      name.textContent = (pl.index ? pl.index + ". " : "") + (pl.name || pl.id) + tracks;
      label.appendChild(input);
      label.appendChild(name);
      li.appendChild(label);
      libraryList.appendChild(li);
    });
  }

  async function loadPlaylists() {
    try {
      const res = await fetch("/api/playlists");
      if (!res.ok) throw new Error("playlists " + res.status);
      const data = await res.json();
      playlists = data.playlists || [];
      renderSaved();
    } catch (e) {
      playlistList.innerHTML = '<li class="muted">Failed to load playlists.</li>';
    }
  }

  async function savePlaylistUpdates(updates) {
    const res = await fetch("/api/playlists", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ updates }),
    });
    if (!res.ok) {
      showMessage("Failed to update playlist selection", "error");
      return;
    }
    const data = await res.json();
    playlists = data.playlists || [];
    renderSaved();
    await refreshStatusQuiet();
  }

  async function start(path, body, { confirmLabel } = {}) {
    if (confirmLabel) {
      const ok = await confirmLive(confirmLabel);
      if (!ok) return;
    }
    showMessage("Starting…");
    setBusy(true);
    focusWasRunning = true;
    renderJobStatus({ status: "starting", action: "starting", id: "…" });
    const res = await fetch(path, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: body ? JSON.stringify(body) : "{}",
    });
    const data = await res.json().catch(() => ({}));
    if (res.status === 409) {
      showMessage(data.detail || "Busy — another run is already active", "error");
      setBusy(true);
      await refreshStatus();
      return;
    }
    if (!res.ok) {
      showMessage(data.detail || ("HTTP " + res.status), "error");
      renderJobStatus({ status: "failed", action: "start", id: "", returncode: res.status });
      focusWasRunning = false;
      setBusy(false);
      return;
    }
    focusRunId = data.id;
    showMessage("Running “" + data.action + "”…", null);
    renderJobStatus({
      status: "running",
      action: data.action,
      id: data.id,
    });
    renderHistory(
      [{ status: "running", action: data.action, id: data.id, started_at: Date.now() / 1000 }].concat(recentRuns),
      focusRunId
    );
    schedulePoll(data.id);
    await refreshLog(data.id, { announce: false });
  }

  function pipelineBody(forceDry) {
    const settle = numOrNull("opt-settle");
    return {
      selection: selectionMode(),
      saved_indices: val("saved-indices"),
      pick: val("pick-indices"),
      playlist_id: val("playlist-ids"),
      dry_run: forceDry || checked("opt-dry-run"),
      skip_slskd: checked("opt-skip-slskd"),
      force_full_import: checked("opt-force-full"),
      continue_on_export_error: checked("opt-continue-export"),
      no_save_picks: checked("opt-no-save-picks"),
      date: val("opt-date"),
      download_settle_seconds: settle,
      skip_pending_csv: checked("opt-skip-pending"),
      no_trim_queue: checked("opt-no-trim"),
      csv: val("opt-csv"),
      checkpoint_file: val("opt-checkpoint"),
    };
  }

  function tuningBody(extra) {
    return Object.assign({
      batch_size: numOrNull("tune-batch"),
      delay: numOrNull("tune-delay"),
      formats: val("tune-formats"),
      exclude: val("tune-exclude"),
      queue_limit: numOrNull("tune-queue-limit"),
      download_settle_seconds: numOrNull("tune-settle"),
      debug: checked("tune-debug"),
      skip_pending_csv: checked("tune-skip-pending"),
      no_trim_queue: checked("tune-no-trim"),
    }, extra || {});
  }

  // Tabs
  document.querySelectorAll(".tab").forEach((tab) => {
    tab.addEventListener("click", () => {
      document.querySelectorAll(".tab").forEach((t) => {
        t.classList.toggle("active", t === tab);
        t.setAttribute("aria-selected", t === tab ? "true" : "false");
      });
      const name = tab.dataset.tab;
      document.getElementById("tab-saved").hidden = name !== "saved";
      document.getElementById("tab-library").hidden = name !== "library";
    });
  });

  document.querySelectorAll("button[data-playlist-action]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const enabled = btn.dataset.playlistAction === "select-all";
      if (!playlists.length) return;
      savePlaylistUpdates(playlists.map((pl) => ({ id: pl.id, enabled })));
    });
  });

  document.getElementById("refresh-library").addEventListener("click", async () => {
    showMessage("Fetching Spotify library…");
    try {
      const res = await fetch("/api/spotify/library");
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        showMessage(data.detail || ("HTTP " + res.status), "error");
        await refreshStatusQuiet();
        return;
      }
      library = data.playlists || [];
      renderLibrary();
      showMessage("Loaded " + library.length + " playlist(s) from Spotify", "ok");
    } catch (e) {
      showMessage(String(e), "error");
    }
  });

  document.getElementById("library-select-all").addEventListener("click", () => {
    libraryList.querySelectorAll("input[type=checkbox]").forEach((cb) => { cb.checked = true; });
  });
  document.getElementById("library-select-none").addEventListener("click", () => {
    libraryList.querySelectorAll("input[type=checkbox]").forEach((cb) => { cb.checked = false; });
  });

  document.getElementById("save-library-selection").addEventListener("click", async () => {
    const selected = [];
    libraryList.querySelectorAll("input[type=checkbox]:checked").forEach((cb) => {
      selected.push({ id: cb.dataset.id, name: cb.dataset.name || "" });
    });
    if (!selected.length) {
      showMessage("Select at least one library playlist", "error");
      return;
    }
    const res = await fetch("/api/playlists", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        selected,
        replace_enabled_set: checked("replace-enabled-set"),
      }),
    });
    const data = await res.json().catch(() => ({}));
    if (!res.ok) {
      showMessage(data.detail || "Save failed", "error");
      return;
    }
    playlists = data.playlists || [];
    renderSaved();
    showMessage("Saved " + selected.length + " playlist(s) into saved_playlists.json", "ok");
    await refreshStatusQuiet();
    document.querySelector('.tab[data-tab="saved"]').click();
  });

  document.querySelectorAll(".refresh-spotify-token").forEach((btn) => {
    btn.addEventListener("click", () => {
      const popup = window.open("", "spotify-login", "popup,width=520,height=760");
      refreshSpotifyToken(popup);
    });
  });

  function sleep(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }

  function refreshAttemptText(data) {
    if (data.ok) return "Spotify token is ready.";
    if (data.authorize_url) return "Spotify sign-in is opening on this computer. Finish it in that window.";
    return data.detail || "Spotify token was not refreshed";
  }

  async function waitForClientLogin(popup) {
    for (let i = 0; i < 90; i++) {
      await sleep(2000);
      try {
        const res = await fetch("/api/spotify/token-status");
        const token = await res.json();
        if (token.ok) {
          if (popup && !popup.closed) popup.close();
          return true;
        }
      } catch (_) { /* keep waiting */ }
      if (popup && popup.closed) {
        showAuthAttempt("The sign-in window closed before Spotify finished.", "error");
        return false;
      }
    }
    showAuthAttempt("Spotify sign-in did not finish. Click Refresh token to try again.", "error");
    return false;
  }

  async function refreshSpotifyToken(popup) {
    const buttons = document.querySelectorAll(".refresh-spotify-token");
    buttons.forEach((b) => {
      if (!b.dataset.label) b.dataset.label = b.textContent.trim();
      b.disabled = true;
      b.textContent = "Checking…";
    });
    showAuthAttempt("Checking the saved Spotify login…");
    try {
      const res = await fetch("/api/spotify/token-refresh", { method: "POST" });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        if (popup && !popup.closed) popup.close();
        const text = data.detail || ("HTTP " + res.status);
        showAuthAttempt(text, "error");
        showRefreshResult(text, "error");
        return;
      }
      if (data.authorize_url) {
        const text = refreshAttemptText(data);
        showAuthAttempt(text);
        if (popup) popup.location = data.authorize_url;
        else window.location.assign(data.authorize_url);
        const ready = await waitForClientLogin(popup);
        if (ready) {
          showAuthAttempt("Signed in. Spotify token is ready.", "ok");
          showRefreshResult("Signed in. Spotify token is ready.", "ok");
          await refreshStatusQuiet();
        }
        return;
      }
      if (popup && !popup.closed) popup.close();
      const text = refreshAttemptText(data);
      const kind = data.ok ? "ok" : "error";
      showAuthAttempt(text, kind);
      showRefreshResult(text, kind);
      await refreshStatusQuiet();
    } catch (err) {
      if (popup && !popup.closed) popup.close();
      const text = String(err);
      showAuthAttempt(text, "error");
      showRefreshResult(text, "error");
    } finally {
      buttons.forEach((b) => {
        b.disabled = false;
        if (b.dataset.label) b.textContent = b.dataset.label;
      });
    }
  }

  document.getElementById("copy-reauth").addEventListener("click", async () => {
    const text = reauthCommand.textContent || "";
    try {
      await navigator.clipboard.writeText(text);
      showMessage("Copied re-auth command", "ok");
    } catch (_) {
      showMessage("Copy failed — select the command manually", "error");
    }
  });

  document.getElementById("btn-pipeline").addEventListener("click", () => {
    const body = pipelineBody(false);
    const label = body.dry_run ? "Dry-run pipeline" : "Run pipeline";
    start("/api/runs/pipeline", body, { confirmLabel: body.dry_run ? null : label });
  });
  document.getElementById("btn-pipeline-dry").addEventListener("click", () => {
    start("/api/runs/pipeline", pipelineBody(true));
  });

  document.querySelector('button[data-action="refresh"]').addEventListener("click", () => {
    refreshStatus().catch((e) => showMessage(String(e), "error"));
  });

  document.getElementById("btn-reconcile").addEventListener("click", () => {
    start("/api/runs/reconcile", {
      reconcile_from_csv: val("reconcile-csv"),
      reconcile_log: val("reconcile-log"),
    }, { confirmLabel: "Reconcile downloads" });
  });
  document.getElementById("btn-trim").addEventListener("click", () => {
    start("/api/runs/trim", {
      dry_run: false,
      no_backup: checked("trim-no-backup"),
    }, { confirmLabel: "Trim queue" });
  });
  document.getElementById("btn-trim-dry").addEventListener("click", () => {
    start("/api/runs/trim", { dry_run: true, no_backup: checked("trim-no-backup") });
  });
  document.getElementById("btn-merge").addEventListener("click", () => {
    start("/api/runs/merge", {
      dry_run: false,
      force_full_import: checked("merge-force"),
      date: val("merge-date"),
    }, { confirmLabel: "Merge only" });
  });
  document.getElementById("btn-merge-dry").addEventListener("click", () => {
    start("/api/runs/merge", {
      dry_run: true,
      force_full_import: checked("merge-force"),
      date: val("merge-date"),
    });
  });
  document.getElementById("btn-retry").addEventListener("click", () => {
    start("/api/runs/slskd", tuningBody({ retry_failed: true }), { confirmLabel: "Retry failed" });
  });
  document.getElementById("btn-gen-report").addEventListener("click", () => {
    start("/api/runs/slskd", tuningBody({ gen_report: true }));
  });
  document.getElementById("btn-cleanup-validate").addEventListener("click", () => {
    start("/api/runs/cleanup", { validate_only: true });
  });
  document.getElementById("btn-cleanup-ephemeral").addEventListener("click", () => {
    start("/api/runs/cleanup", { ephemeral: true }, { confirmLabel: "Cleanup ephemeral CSVs" });
  });
  document.getElementById("btn-slskd-only").addEventListener("click", () => {
    start("/api/runs/slskd", tuningBody({}), { confirmLabel: "Process queue" });
  });
  document.getElementById("btn-resume").addEventListener("click", () => {
    start("/api/runs/slskd", tuningBody({ resume: true }), { confirmLabel: "Resume from checkpoint" });
  });

  document.querySelectorAll('input[name="selection"]').forEach((el) => {
    el.addEventListener("change", updatePipelineButtons);
  });

  if (themeToggle) {
    themeToggle.addEventListener("click", () => {
      const cur = document.documentElement.getAttribute("data-theme") || "dark";
      const idx = THEMES.indexOf(cur);
      applyTheme(THEMES[(idx + 1) % THEMES.length]);
    });
  }

  initTheme();
  refreshStatus().catch((e) => {
    statusBody.textContent = String(e);
    showMessage(String(e), "error");
    setLed(ledRun, ledRunLabel, "error", "RUN ERROR");
  });
  loadPlaylists();
})();
