(() => {
  "use strict";

  const state = {
    snapshot: null,
    events: [],
    activeTab: "runs",
    exploringRepoId: null,
    exploringData: null,
    editingRepoId: null,
    previewCache: null,
    authTab: "user",
    ws: null,
  };

  const $ = (id) => document.getElementById(id);

  function esc(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function fmtBytes(n) {
    let x = Number(n || 0);
    const units = ["B", "KiB", "MiB", "GiB", "TiB"];
    for (const u of units) {
      if (Math.abs(x) < 1024 || u === "TiB") return u === "B" ? `${Math.round(x)} B` : `${x.toFixed(2)} ${u}`;
      x /= 1024;
    }
    return `${x.toFixed(2)} TiB`;
  }

  function fmtTime(ts) {
    if (!ts) return "never";
    return new Date(ts * 1000).toTimeString().slice(0, 8);
  }

  function fmtCountdown(sec) {
    if (sec === null || sec === undefined) return "";
    const s = Math.max(0, Math.round(sec));
    const m = Math.floor(s / 60);
    const r = s % 60;
    return m > 0 ? `${m}m ${String(r).padStart(2, "0")}s` : `${r}s`;
  }

  function matchGlobClient(name, pattern) {
    const escaped = pattern.replace(/[.+^${}()|[\]\\]/g, "\\$&").replace(/\*/g, ".*").replace(/\?/g, ".");
    return new RegExp(`^${escaped}$`, "i").test(name);
  }

  function filterAssetsClient(assets, incRaw, excRaw) {
    const inc = incRaw.split(/[,;\n]+/).map((s) => s.trim()).filter(Boolean);
    const exc = excRaw.split(/[,;\n]+/).map((s) => s.trim()).filter(Boolean);
    return assets.map((a) => {
      const incOk = inc.length === 0 || inc.some((p) => matchGlobClient(a.name, p));
      const excHit = exc.length > 0 && exc.some((p) => matchGlobClient(a.name, p));
      return { ...a, matched: incOk && !excHit };
    });
  }

  async function api(method, url, body) {
    const opts = { method, headers: {} };
    if (body !== undefined) {
      opts.headers["Content-Type"] = "application/json";
      opts.body = JSON.stringify(body);
    }
    const res = await fetch(url, opts);
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.detail || `HTTP ${res.status}`);
    return data;
  }

  /* ---------- WebSocket ---------- */
  function connectWs() {
    const proto = location.protocol === "https:" ? "wss" : "ws";
    const ws = new WebSocket(`${proto}://${location.host}/ws/telemetry`);
    state.ws = ws;

    ws.onopen = () => {
      $("wsDot").className = "dot dot--ok";
      $("wsLabel").textContent = "Live relay telemetry";
    };
    ws.onclose = () => {
      $("wsDot").className = "dot dot--warn";
      $("wsLabel").textContent = "Reconnecting…";
      setTimeout(connectWs, 1500);
    };
    ws.onmessage = (ev) => {
      const msg = JSON.parse(ev.data);
      if (msg.type === "snapshot") {
        state.snapshot = msg;
        renderTopBar(msg);
        renderTelemetry(msg);
        renderRepos(msg.repos || []);
        renderRuns(msg.runs || []);
      } else if (msg.type === "events_init") {
        state.events = msg.events || [];
        renderEvents();
      } else if (msg.type === "event" && msg.event) {
        state.events.push(msg.event);
        if (state.events.length > 200) state.events.shift();
        renderEvents();
      }
    };
  }

  /* ---------- Top Bar ---------- */
  function renderTopBar(snap) {
    const w = snap.watcher || {};
    const btnW = $("btnToggleWatcher");
    const wDot = $("watcherDot");
    const wLbl = $("watcherLabel");

    if (w.enabled) {
      btnW.className = "pill pill--btn pill--active";
      wDot.className = "dot dot--ok";
      wLbl.textContent = w.polling_now
        ? "Polling GitHub…"
        : `Watching · next ${fmtCountdown(w.next_poll_in)}`;
    } else {
      btnW.className = "pill pill--btn";
      wDot.className = "dot";
      wLbl.textContent = "Watcher Paused";
    }

    $("defaultChannelCaption").textContent = `Default channel: ${w.default_channel_title || w.default_channel_id || "Saved Messages"}`;

    const gh = snap.github || {};
    if (gh.limit) {
      $("ghRateText").textContent = `${gh.remaining}/${gh.limit}${gh.has_token ? " PAT" : ""}`;
    } else {
      $("ghRateText").textContent = gh.has_token ? "PAT Ready" : "Public (60/hr)";
    }

    const acc = snap.account || {};
    if (acc.authorized && acc.identity) {
      $("tgDot").className = "dot dot--cyan";
      const id = acc.identity;
      const prefix = id.is_bot ? "Bot " : "";
      const handle = id.username ? `@${id.username}` : id.first_name || "Connected";
      const cap = id.is_premium ? "4 GB" : "2 GB";
      $("tgPillText").textContent = `${prefix}${handle} · ${cap}`;
    } else {
      $("tgDot").className = "dot";
      $("tgPillText").textContent = "Telegram Not Connected";
    }

    const flood = snap.transfer?.flood_wait_s || 0;
    $("floodPill").classList.toggle("hidden", flood <= 0.1);
    if (flood > 0.1) $("floodText").textContent = `FLOOD ${Math.ceil(flood)}s`;
  }

  /* ---------- Telemetry Strip ---------- */
  function renderTelemetry(snap) {
    const tr = snap.transfer || {};
    $("kpiDl").textContent = Number(tr.download_mbps || 0).toFixed(1);
    $("kpiUl").textContent = Number(tr.upload_mbps || 0).toFixed(1);
    $("kpiSockets").textContent = String(tr.active_sockets || 0);
    $("kpiQueue").textContent = String(snap.watcher?.queue_depth || 0);

    const card = $("activeTransferCard");
    const run = tr.active_run;
    if (!run) {
      card.className = "active-transfer active-transfer--idle";
      card.innerHTML = `<span class="mono-dim">Pipeline idle — waiting for new GitHub releases or a manual mirror trigger.</span>`;
      return;
    }

    const pct = run.total_bytes > 0 ? Math.min(100, Math.round((run.transferred_bytes / run.total_bytes) * 100)) : 0;
    const stageLbl = (tr.stage || run.status || "").toUpperCase();
    card.className = "active-transfer active-transfer--busy";
    card.innerHTML = `
      <div class="run-top">
        <div class="run-title-group">
          <span class="badge badge--cyan">${esc(stageLbl)}</span>
          <strong class="mono">${esc(run.repo_slug)} ${esc(run.tag_name)}</strong>
          ${run.dry_run ? `<span class="badge badge--violet">DRY RUN</span>` : ""}
        </div>
        <span class="mono-dim">${esc(tr.asset_name || "")} &middot; ${pct}%</span>
      </div>
      <div class="prog-rail"><div class="prog-fill" style="width:${pct}%"></div></div>
    `;
  }

  /* ---------- Watched Repos Pane ---------- */
  function renderRepos(repos) {
    $("repoCountBadge").textContent = `${repos.length} repo${repos.length === 1 ? "" : "s"}`;
    const list = $("repoList");

    if (!repos.length) {
      list.innerHTML = `
        <div class="empty-box">
          <p>No GitHub repositories watched yet.</p>
          <p class="muted small">Add any public or private <code>owner/repo</code>, set include/exclude asset globs, and mirror stable or beta releases directly into Telegram.</p>
          <button id="btnEmptyAddRepo" class="btn btn--primary btn--sm" type="button">+ Watch First Repo</button>
        </div>`;
      const btn = $("btnEmptyAddRepo");
      if (btn) btn.onclick = () => openRepoDrawer(null);
      return;
    }

    list.innerHTML = repos
      .map((r) => {
        const globText = r.include_globs ? `INC: ${r.include_globs}` : "ALL ASSETS";
        const excText = r.exclude_globs ? `EXC: ${r.exclude_globs}` : "";
        const exploring = r.id === state.exploringRepoId ? "exploring" : "";
        return `
          <div class="repo-card ${r.enabled ? "" : "disabled"} ${exploring}">
            <div class="repo-card-top">
              <span class="repo-slug">${esc(r.slug)}</span>
              <label class="switch" title="Enable/disable watching">
                <input type="checkbox" class="repo-enable-toggle" data-id="${esc(r.id)}" ${r.enabled ? "checked" : ""} />
                <span class="slider"></span>
              </label>
            </div>

            <div class="repo-tags-row">
              ${r.watch_stable ? `<span class="badge badge--emerald">STABLE</span>` : ""}
              ${r.watch_prereleases ? `<span class="badge badge--violet">BETA</span>` : ""}
              <span class="badge badge--cyan" title="${esc(globText)}">${esc(globText.slice(0, 26))}${globText.length > 26 ? "…" : ""}</span>
              ${excText ? `<span class="badge badge--neutral" title="${esc(excText)}">${esc(excText.slice(0, 20))}</span>` : ""}
              ${r.target_channel_id ? `<span class="badge badge--neutral">&rarr; ${esc(r.target_channel_title || r.target_channel_id)}</span>` : ""}
            </div>

            <div class="repo-meta">
              <span>Latest GH: <strong style="color:var(--ink-sub)">${esc(r.latest_seen_tag || "—")}</strong></span>
              <span>Mirrored: <strong style="color:var(--accent-emerald)">${esc(r.last_mirrored_tag || "none")}</strong></span>
            </div>
            ${r.last_error ? `<div class="alert alert--error small">${esc(r.last_error)}</div>` : ""}

            <div class="repo-card-actions">
              <button class="btn btn--secondary btn--xs btn-explore" data-id="${esc(r.id)}" type="button">Releases</button>
              <button class="btn btn--ghost btn--xs btn-check" data-id="${esc(r.id)}" type="button">Check</button>
              <button class="btn btn--ghost btn--xs btn-edit" data-id="${esc(r.id)}" type="button">Edit</button>
              <button class="btn btn--danger btn--xs btn-del" data-id="${esc(r.id)}" type="button" style="margin-left:auto">Remove</button>
            </div>
          </div>`;
      })
      .join("");

    list.querySelectorAll(".repo-enable-toggle").forEach((inp) => {
      inp.onchange = () => api("PATCH", `/api/repos/${inp.dataset.id}`, { enabled: inp.checked });
    });
    list.querySelectorAll(".btn-explore").forEach((b) => {
      b.onclick = () => openReleaseExplorer(b.dataset.id);
    });
    list.querySelectorAll(".btn-check").forEach((b) => {
      b.onclick = async () => {
        b.disabled = true;
        try { await api("POST", `/api/repos/${b.dataset.id}/poll`); } finally { b.disabled = false; }
      };
    });
    list.querySelectorAll(".btn-edit").forEach((b) => {
      b.onclick = () => {
        const repo = (state.snapshot?.repos || []).find((x) => x.id === b.dataset.id);
        if (repo) openRepoDrawer(repo);
      };
    });
    list.querySelectorAll(".btn-del").forEach((b) => {
      b.onclick = async () => {
        await api("DELETE", `/api/repos/${b.dataset.id}`);
        if (state.exploringRepoId === b.dataset.id) {
          state.exploringRepoId = null;
          $("explorerRepoLabel").textContent = "";
        }
      };
    });
  }

  /* ---------- Mirror Feed ---------- */
  function runStatusBadge(st) {
    if (st === "completed") return "badge--emerald";
    if (st === "dry_run") return "badge--violet";
    if (st === "failed") return "badge--rose";
    return "badge--cyan";
  }

  function renderRuns(runs) {
    $("runsCountPill").textContent = String(runs.length);
    const el = $("runsView");
    if (!runs.length) {
      el.innerHTML = `
        <div class="empty-box">
          <p>No releases mirrored yet.</p>
          <p class="muted small">Enable the auto-watcher in the top bar or click <strong>Releases</strong> on any watched repository to mirror or dry-run a tag immediately.</p>
        </div>`;
      return;
    }

    el.innerHTML = runs
      .map((r) => {
        const chips = (r.assets || [])
          .map((a) => {
            const msg = a.tg_message_id ? ` #${a.tg_message_id}` : "";
            const ver = a.verified ? " ✓SHA" : "";
            const cls = a.status === "posted" ? "asset-chip asset-chip--matched" : "asset-chip";
            return `<span class="${cls}">${esc(a.name)} (${esc(a.size_human || fmtBytes(a.size))})${ver}${msg}</span>`;
          })
          .join("");

        return `
          <div class="run-card">
            <div class="run-top">
              <div class="run-title-group">
                <span class="badge ${runStatusBadge(r.status)}">${esc(r.status.toUpperCase())}</span>
                <span class="badge ${r.is_prerelease ? "badge--violet" : "badge--emerald"}">${r.is_prerelease ? "BETA" : "STABLE"}</span>
                <strong class="mono">${esc(r.repo_slug)}</strong>
                <code>${esc(r.tag_name)}</code>
                ${r.header_msg_id ? `<span class="mono-dim">header #${r.header_msg_id}</span>` : ""}
              </div>
              <div class="run-title-group">
                <span class="mono-dim">&rarr; ${esc(r.target_channel_title || r.target_channel_id)} &middot; ${fmtTime(r.completed_at || r.created_at)}</span>
                <button class="btn btn--ghost btn--xs btn-remirror" data-repo="${esc(r.repo_id)}" data-ghid="${r.github_release_id}" data-dry="${r.dry_run ? "1" : "0"}" type="button">Re-mirror</button>
              </div>
            </div>
            ${r.error_message ? `<div class="alert alert--error small">${esc(r.error_message)}</div>` : ""}
            <div class="asset-chips">${chips || `<span class="mono-dim">Header only (0 matched assets)</span>`}</div>
          </div>`;
      })
      .join("");

    el.querySelectorAll(".btn-remirror").forEach((b) => {
      b.onclick = () =>
        api("POST", `/api/repos/${b.dataset.repo}/mirror`, {
          github_release_id: Number(b.dataset.ghid),
          dry_run: b.dataset.dry === "1",
          force: true,
        });
    });
  }

  /* ---------- Live Release Explorer ---------- */
  function setActiveTab(tab) {
    state.activeTab = tab;
    $("tabRuns").classList.toggle("active", tab === "runs");
    $("tabExplorer").classList.toggle("active", tab === "explorer");
    $("runsView").classList.toggle("hidden", tab !== "runs");
    $("explorerView").classList.toggle("hidden", tab !== "explorer");
  }

  async function openReleaseExplorer(repoId) {
    state.exploringRepoId = repoId;
    setActiveTab("explorer");
    const box = $("explorerView");
    box.innerHTML = `<div class="empty-box"><p class="mono-dim">Fetching live GitHub releases…</p></div>`;
    if (state.snapshot) renderRepos(state.snapshot.repos || []);

    try {
      const data = await api("GET", `/api/repos/${repoId}/releases`);
      state.exploringData = data;
      $("explorerRepoLabel").textContent = `· ${data.repo.slug}`;
      renderExplorer(data);
    } catch (err) {
      box.innerHTML = `<div class="alert alert--error">${esc(err.message)}</div>`;
    }
  }

  function renderExplorer(data) {
    const box = $("explorerView");
    const rels = data.releases || [];
    if (!rels.length) {
      box.innerHTML = `<div class="empty-box"><p>No published releases found for <code>${esc(data.repo.slug)}</code>.</p></div>`;
      return;
    }

    box.innerHTML = `<div class="explorer-list">` + rels
      .map((rel) => {
        const statusCls =
          rel.mirror_status === "completed"
            ? "badge--emerald"
            : rel.mirror_status === "dry_run"
            ? "badge--violet"
            : rel.mirror_status === "seen"
            ? "badge--neutral"
            : "badge--cyan";

        const chips = (rel.assets || [])
          .map((a) => {
            const cls = a.matched ? "asset-chip asset-chip--matched" : "asset-chip asset-chip--skipped";
            return `<span class="${cls}" title="${esc(a.reason)}">${a.matched ? "✓ " : ""}${esc(a.name)} (${esc(a.size_human)})</span>`;
          })
          .join("");

        return `
          <div class="release-card">
            <div class="rel-top">
              <div class="run-title-group">
                <span class="badge ${rel.is_prerelease ? "badge--violet" : "badge--emerald"}">${rel.is_prerelease ? "BETA" : "STABLE"}</span>
                <strong>${esc(rel.name)}</strong>
                <code>${esc(rel.tag_name)}</code>
                <span class="badge ${statusCls}">${esc(rel.mirror_status.toUpperCase())}</span>
              </div>
              <div class="run-title-group">
                <span class="mono-dim">${rel.matched_count}/${rel.total_assets} matched (${esc(rel.matched_human)})</span>
                <button class="btn btn--ghost btn--xs btn-mirror-dry" data-ghid="${rel.github_release_id}" type="button">Dry-Run</button>
                <button class="btn btn--primary btn--xs btn-mirror-live" data-ghid="${rel.github_release_id}" type="button">Mirror Now</button>
              </div>
            </div>
            ${rel.body_preview ? `<div class="rel-body-snippet">${esc(rel.body_preview)}</div>` : ""}
            <div class="asset-chips">${chips || `<span class="mono-dim">No assets attached</span>`}</div>
          </div>`;
      })
      .join("") + `</div>`;

    box.querySelectorAll(".btn-mirror-dry").forEach((b) => {
      b.onclick = async () => {
        await api("POST", `/api/repos/${data.repo.id}/mirror`, {
          github_release_id: Number(b.dataset.ghid),
          dry_run: true,
        });
        setActiveTab("runs");
      };
    });
    box.querySelectorAll(".btn-mirror-live").forEach((b) => {
      b.onclick = async () => {
        await api("POST", `/api/repos/${data.repo.id}/mirror`, {
          github_release_id: Number(b.dataset.ghid),
          dry_run: false,
        });
        setActiveTab("runs");
      };
    });
  }

  /* ---------- Event Log ---------- */
  function renderEvents() {
    const el = $("eventLog");
    $("logCount").textContent = `${state.events.length} entries`;
    const atBottom = el.scrollHeight - el.scrollTop - el.clientHeight < 40;
    el.innerHTML = state.events
      .map(
        (ev) => `
        <div class="log-row">
          <span class="log-ts">${fmtTime(ev.created_at)}</span>
          <span class="log-lvl--${esc(ev.level)}">${esc(ev.level.toUpperCase())}</span>
          <span class="log-msg">${esc(ev.message)}</span>
        </div>`
      )
      .join("");
    if (atBottom) el.scrollTop = el.scrollHeight;
  }

  /* ---------- Add / Edit Repo Drawer ---------- */
  function closeOverlay(id) {
    $(id).classList.add("hidden");
    $(id).setAttribute("aria-hidden", "true");
  }

  function openRepoDrawer(repo) {
    state.editingRepoId = repo ? repo.id : null;
    state.previewCache = null;
    $("repoDrawerErr").classList.add("hidden");
    $("repoPreviewBox").classList.add("hidden");
    $("repoDrawerTitle").textContent = repo ? `Edit ${repo.slug}` : "Watch GitHub Repository";
    $("repoSlug").value = repo ? repo.slug : "";
    $("repoSlug").disabled = Boolean(repo);
    $("repoWatchStable").checked = repo ? repo.watch_stable : true;
    $("repoWatchPre").checked = repo ? repo.watch_prereleases : true;
    $("repoVerifySha").checked = repo ? repo.verify_sha256 : true;
    $("repoPostNotes").checked = repo ? repo.post_notes : true;
    $("repoIncludeGlobs").value = repo ? repo.include_globs : "";
    $("repoExcludeGlobs").value = repo ? repo.exclude_globs : "";
    $("repoTargetChannel").value = repo ? repo.target_channel_id : "";
    $("repoPreChannel").value = repo ? repo.prerelease_channel_id : "";
    $("repoTopicId").value = repo && repo.topic_id ? repo.topic_id : "";
    $("initialActionBox").classList.toggle("hidden", Boolean(repo));

    $("repoOverlay").classList.remove("hidden");
    $("repoOverlay").setAttribute("aria-hidden", "false");
    if (repo) inspectRepoPreview();
  }

  async function inspectRepoPreview() {
    const slug = $("repoSlug").value.trim();
    const errEl = $("repoDrawerErr");
    errEl.classList.add("hidden");
    if (!slug) return;

    try {
      $("btnInspectRepo").disabled = true;
      const res = await api("POST", "/api/github/preview", {
        slug,
        include_globs: $("repoIncludeGlobs").value,
        exclude_globs: $("repoExcludeGlobs").value,
      });
      state.previewCache = res;
      renderRepoPreview();
    } catch (err) {
      $("repoPreviewBox").classList.add("hidden");
      errEl.textContent = err.message;
      errEl.classList.remove("hidden");
    } finally {
      $("btnInspectRepo").disabled = false;
    }
  }

  function renderRepoPreview() {
    const box = $("repoPreviewBox");
    const data = state.previewCache;
    if (!data) {
      box.classList.add("hidden");
      return;
    }
    box.classList.remove("hidden");
    const rel = data.latest_release;
    if (!rel) {
      box.innerHTML = `<div class="mono-dim">${esc(data.repo.slug)} found — no published releases yet.</div>`;
      return;
    }

    const filtered = filterAssetsClient(rel.assets || [], $("repoIncludeGlobs").value, $("repoExcludeGlobs").value);
    const matched = filtered.filter((a) => a.matched);
    const matchedBytes = matched.reduce((acc, a) => acc + (a.size || 0), 0);

    box.innerHTML = `
      <div class="preview-head">
        <div>
          <strong class="mono">${esc(data.repo.slug)}</strong>
          <code>${esc(rel.tag_name)}</code>
          <span class="badge ${rel.is_prerelease ? "badge--violet" : "badge--emerald"}">${rel.is_prerelease ? "BETA" : "STABLE"}</span>
        </div>
        <span class="badge badge--cyan">${matched.length}/${filtered.length} assets matched (${fmtBytes(matchedBytes)})</span>
      </div>
      ${filtered
        .map(
          (a) => `
          <div class="preview-row ${a.matched ? "" : "preview-row--skip"}">
            <span>${a.matched ? "✓ " : "× "}${esc(a.name)}</span>
            <span>${esc(a.size_human)}</span>
          </div>`
        )
        .join("")}
    `;
  }

  async function saveRepo() {
    const errEl = $("repoDrawerErr");
    errEl.classList.add("hidden");
    const topicRaw = $("repoTopicId").value.trim();

    const common = {
      watch_stable: $("repoWatchStable").checked,
      watch_prereleases: $("repoWatchPre").checked,
      include_globs: $("repoIncludeGlobs").value.trim(),
      exclude_globs: $("repoExcludeGlobs").value.trim(),
      target_channel_id: $("repoTargetChannel").value.trim(),
      target_channel_title: $("repoTargetChannel").value.trim(),
      prerelease_channel_id: $("repoPreChannel").value.trim(),
      prerelease_channel_title: $("repoPreChannel").value.trim(),
      topic_id: topicRaw ? Number(topicRaw) : null,
      verify_sha256: $("repoVerifySha").checked,
      post_notes: $("repoPostNotes").checked,
    };

    try {
      $("btnSaveRepo").disabled = true;
      if (state.editingRepoId) {
        await api("PATCH", `/api/repos/${state.editingRepoId}`, common);
      } else {
        const slug = $("repoSlug").value.trim();
        if (!slug) throw new Error("Enter a GitHub repository (owner/repo).");
        const initialAction = document.querySelector('input[name="initialAction"]:checked')?.value || "seed_only";
        await api("POST", "/api/repos", {
          slug,
          ...common,
          initial_action: initialAction,
        });
      }
      closeOverlay("repoOverlay");
    } catch (err) {
      errEl.textContent = err.message;
      errEl.classList.remove("hidden");
    } finally {
      $("btnSaveRepo").disabled = false;
    }
  }

  /* ---------- Settings & Auth Drawer ---------- */
  function showAlert(id, msg, ok) {
    const el = $(id);
    el.textContent = msg;
    el.className = `alert mt-xs ${ok ? "alert--ok" : "alert--error"}`;
    el.classList.remove("hidden");
  }

  function setAuthTab(tab) {
    state.authTab = tab;
    document.querySelectorAll(".auth-tab").forEach((b) => b.classList.toggle("active", b.dataset.authTab === tab));
    $("userAuthPanel").classList.toggle("hidden", tab !== "user");
    $("botAuthPanel").classList.toggle("hidden", tab !== "bot");
  }

  async function openSettings() {
    $("settingsOverlay").classList.remove("hidden");
    $("settingsOverlay").setAttribute("aria-hidden", "false");
    $("authMsg").classList.add("hidden");
    $("settingsMsg").classList.add("hidden");

    const [cfg, auth] = await Promise.all([api("GET", "/api/settings"), api("GET", "/api/auth/status")]);

    if (cfg.api_id) $("cfgApiId").value = cfg.api_id;
    $("cfgApiHash").value = "";
    $("cfgApiHash").placeholder = cfg.has_api_hash ? `Saved (${cfg.api_hash_preview})` : "32-char hex hash";
    $("cfgGithubToken").value = "";
    $("cfgGithubToken").placeholder = cfg.has_github_token
      ? `Saved (${cfg.github_token_preview}) — paste new token to replace`
      : "Raises API limit 60/hr -> 5,000/hr & unlocks private repos";
    $("cfgDefaultChannelId").value = cfg.default_channel_id || "me";
    $("cfgPollInterval").value = cfg.poll_interval_seconds || 300;
    $("cfgUploadWorkers").value = cfg.upload_workers || 8;
    $("cfgPostCooldown").value = cfg.post_cooldown_s || 2.5;
    $("cfgMaxNotes").value = cfg.max_notes_chars || 2800;
    $("cfgKeepDownloads").checked = Boolean(cfg.keep_downloads);
    if (auth.phone) $("authPhone").value = auth.phone;

    setAuthTab(auth.auth_mode === "bot" ? "bot" : "user");
    renderAuthBox(auth);
    loadChannelsDropdown(false);
  }

  function renderAuthBox(auth) {
    if (auth.authorized && auth.identity) {
      $("signedInBanner").classList.remove("hidden");
      $("authFormsWrap").classList.add("hidden");
      const id = auth.identity;
      const role = id.is_bot ? "Telegram Bot (MTProto)" : "Telegram User Account";
      const cap = id.is_premium ? "4 GB Premium cap" : "2 GB MTProto cap";
      $("signedIdentity").textContent = `${id.first_name || ""} ${id.username ? "(@" + id.username + ")" : ""}`.trim();
      $("signedMeta").textContent = `${role} · DC${auth.dc_id || "?"} · ${cap} · ${auth.cryptg_enabled ? "cryptg ON" : "pyaes"}`;
    } else {
      $("signedInBanner").classList.add("hidden");
      $("authFormsWrap").classList.remove("hidden");
      if (auth.awaiting_2fa) $("otpStepBox").classList.remove("hidden");
    }
  }

  async function loadChannelsDropdown(refresh) {
    try {
      const res = await api("GET", `/api/channels?refresh=${refresh ? "true" : "false"}`);
      const sel = $("cfgDefaultChannelSelect");
      const list = res.channels || [];
      $("channelPickHint").textContent = res.is_bot
        ? "Bot mode: add the bot to your channel as an admin, post anything in the channel, then click Refresh. Or paste the channel's ID or a post link below."
        : "";
      if (!list.length) {
        sel.innerHTML = `<option value="">${
          res.is_bot ? "No channels yet: make the bot an admin of one, then Refresh" : "Connect the bot or a user account above first"
        }</option>`;
        return;
      }
      sel.innerHTML = (res.is_bot ? `<option value="">Choose a channel…</option>` : "") + list
        .map((c) => `<option value="${esc(c.id)}" data-title="${esc(c.title)}">${esc(c.title)}${c.username ? " (@" + esc(c.username) + ")" : ""}</option>`)
        .join("");
      const cur = $("cfgDefaultChannelId").value;
      if ([...sel.options].some((o) => o.value === cur)) sel.value = cur;
    } catch {
      // Ignore when offline
    }
  }

  /* ---------- Event Wiring ---------- */
  function bindEvents() {
    $("btnAddRepo").onclick = () => openRepoDrawer(null);
    $("btnOpenSettings").onclick = openSettings;
    $("btnAccountPill").onclick = openSettings;

    $("tabRuns").onclick = () => setActiveTab("runs");
    $("tabExplorer").onclick = () => setActiveTab("explorer");

    $("btnToggleWatcher").onclick = async () => {
      const currently = Boolean(state.snapshot?.watcher?.enabled);
      await api("POST", "/api/watcher/toggle", { enabled: !currently });
    };
    $("btnPollNow").onclick = async () => {
      $("btnPollNow").disabled = true;
      try { await api("POST", "/api/watcher/poll"); } finally { $("btnPollNow").disabled = false; }
    };

    document.querySelectorAll("[data-close]").forEach((b) => {
      b.onclick = () => closeOverlay(b.dataset.close);
    });
    document.querySelectorAll(".overlay").forEach((ov) => {
      ov.onclick = (e) => {
        if (e.target === ov) closeOverlay(ov.id);
      };
    });

    $("btnInspectRepo").onclick = inspectRepoPreview;
    $("repoIncludeGlobs").oninput = renderRepoPreview;
    $("repoExcludeGlobs").oninput = renderRepoPreview;
    $("btnSaveRepo").onclick = saveRepo;

    document.querySelectorAll(".auth-tab").forEach((b) => {
      b.onclick = () => setAuthTab(b.dataset.authTab);
    });

    $("btnSaveApiCreds").onclick = async () => {
      const apiId = Number($("cfgApiId").value);
      const apiHash = $("cfgApiHash").value.trim();
      if (!apiId || !apiHash) return showAlert("authMsg", "Enter both API ID and API Hash.", false);
      try {
        const st = await api("POST", "/api/auth/credentials", { api_id: apiId, api_hash: apiHash, auth_mode: state.authTab });
        renderAuthBox(st);
        showAlert("authMsg", "API credentials saved.", true);
      } catch (err) {
        showAlert("authMsg", err.message, false);
      }
    };

    $("btnSendOtp").onclick = async () => {
      const phone = $("authPhone").value.trim();
      if (!phone) return showAlert("authMsg", "Enter your phone number with country code.", false);
      try {
        await api("POST", "/api/auth/user/start", { phone });
        $("otpStepBox").classList.remove("hidden");
        showAlert("authMsg", `Login code sent to ${phone}.`, true);
      } catch (err) {
        showAlert("authMsg", err.message, false);
      }
    };

    $("btnVerifyOtp").onclick = async () => {
      try {
        const res = await api("POST", "/api/auth/user/verify", {
          code: $("authOtp").value.trim(),
          password: $("auth2fa").value || null,
        });
        if (res.step === "2fa_required") {
          showAlert("authMsg", "Enter your 2FA password and click Complete Sign-In again.", false);
          $("auth2fa").focus();
        } else if (res.step === "authorized") {
          renderAuthBox(res.status);
          showAlert("authMsg", "Signed into Telegram user session.", true);
          loadChannelsDropdown(true);
        }
      } catch (err) {
        showAlert("authMsg", err.message, false);
      }
    };

    $("btnConnectBot").onclick = async () => {
      const tok = $("authBotToken").value.trim();
      if (!tok) return showAlert("authMsg", "Paste your @BotFather token.", false);
      try {
        const st = await api("POST", "/api/auth/bot", {
          api_id: Number($("cfgApiId").value) || null,
          api_hash: $("cfgApiHash").value.trim() || null,
          bot_token: tok,
        });
        renderAuthBox(st);
        showAlert("authMsg", "Bot connected over MTProto (2 GB file limit active).", true);
        if ($("cfgDefaultChannelId").value.trim() === "me") $("cfgDefaultChannelId").value = "";
        loadChannelsDropdown(true);
      } catch (err) {
        showAlert("authMsg", err.message, false);
      }
    };

    $("btnLogout").onclick = async () => {
      const st = await api("POST", "/api/auth/logout");
      renderAuthBox(st);
      showAlert("authMsg", "Signed out.", true);
      loadChannelsDropdown(true);
    };

    $("btnRefreshChannels").onclick = () => loadChannelsDropdown(true);
    $("cfgDefaultChannelSelect").onchange = () => {
      const sel = $("cfgDefaultChannelSelect");
      if (sel.value) {
        $("cfgDefaultChannelId").value = sel.value;
        delete $("cfgDefaultChannelId").dataset.title;
      }
    };

    $("btnVerifyChannel").onclick = async () => {
      const target = $("cfgDefaultChannelId").value.trim();
      if (!target) return showAlert("settingsMsg", "Enter a channel @username or -100... ID.", false);
      try {
        const res = await api("POST", "/api/channels/verify", { target });
        $("cfgDefaultChannelId").value = res.resolved_id;
        $("cfgDefaultChannelId").dataset.title = res.title;
        showAlert("settingsMsg", `Verified: "${res.title}" (ID ${res.resolved_id}). Click Save to use it.`, true);
      } catch (err) {
        showAlert("settingsMsg", err.message, false);
      }
    };

    $("btnSaveSettings").onclick = async () => {
      const sel = $("cfgDefaultChannelSelect");
      const chId = $("cfgDefaultChannelId").value.trim() || "me";
      const matchedOpt = [...sel.options].find((o) => o.value === chId);
      const chTitle = matchedOpt
        ? matchedOpt.dataset.title || matchedOpt.textContent
        : $("cfgDefaultChannelId").dataset.title || chId;

      const payload = {
        default_channel_id: chId,
        default_channel_title: chTitle,
        poll_interval_seconds: Number($("cfgPollInterval").value),
        upload_workers: Number($("cfgUploadWorkers").value),
        post_cooldown_s: Number($("cfgPostCooldown").value),
        max_notes_chars: Number($("cfgMaxNotes").value),
        keep_downloads: $("cfgKeepDownloads").checked,
      };
      const tok = $("cfgGithubToken").value.trim();
      if (tok) payload.github_token = tok;

      try {
        await api("PUT", "/api/settings", payload);
        showAlert("settingsMsg", "Configuration saved.", true);
      } catch (err) {
        showAlert("settingsMsg", err.message, false);
      }
    };
  }

  bindEvents();
  connectWs();
})();
