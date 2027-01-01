(() => {
  "use strict";

  const state = {
    live: true,
    filterState: "",
    query: "",
    overview: null,
    jobs: [],
    cache: null,
    selectedJobId: null,
    logStream: "job",
    logOffset: 0,
    logBuffer: "",
  };

  const $ = (id) => document.getElementById(id);

  function esc(s) {
    return String(s ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function fmtBytes(bytes) {
    if (bytes == null) return "-";
    const u = ["B", "KiB", "MiB", "GiB", "TiB"];
    let v = Number(bytes);
    let i = 0;
    while (v >= 1024 && i < u.length - 1) {
      v /= 1024;
      i++;
    }
    return `${v.toFixed(i >= 2 ? 1 : 0)} ${u[i]}`;
  }

  function fmtDur(sec) {
    if (sec == null || sec < 0) return "-";
    sec = Math.round(sec);
    const h = Math.floor(sec / 3600);
    const m = Math.floor((sec % 3600) / 60);
    const s = sec % 60;
    if (h > 0) return `${h}h ${m}m`;
    if (m > 0) return `${m}m ${s}s`;
    return `${s}s`;
  }

  function fmtRel(ts) {
    if (!ts) return "-";
    const d = Math.max(0, Math.round(Date.now() / 1000 - ts));
    if (d < 60) return `${d}s ago`;
    if (d < 3600) return `${Math.floor(d / 60)}m ago`;
    if (d < 86400) return `${Math.floor(d / 3600)}h ago`;
    return `${Math.floor(d / 86400)}d ago`;
  }

  function fmtHM(ts) {
    const d = new Date(ts * 1000);
    return d.toISOString().slice(11, 16);
  }

  function statePill(st) {
    const cls =
      st === "succeeded"
        ? "pill-ok"
        : st === "running" || st === "staging" || st === "collecting"
          ? "pill-info"
          : st === "queued"
            ? "pill-warn"
            : st === "failed" || st === "timed_out"
              ? "pill-err"
              : "pill-muted";
    return `<span class="pill ${cls}">${esc(st)}</span>`;
  }

  function renderKpis(ov) {
    const c = ov.job_counts || {};
    const active = (c.running || 0) + (c.staging || 0) + (c.collecting || 0);
    const queued = c.queued || 0;
    const ok = c.succeeded || 0;
    const bad = (c.failed || 0) + (c.timed_out || 0);
    const workers = ov.workers || [];
    const online = workers.filter((w) => w.reachable === true && !w.paused).length;
    const cache = ov.cache || { total_bytes: ov.cache_bytes || 0, layer_count: 0, ref_count: 0 };

    $("kpi-strip").innerHTML = `
      <button type="button" class="kpi ${state.filterState === "running" ? "active-kpi" : ""}" data-filter="running" title="Show active cells">
        <div class="kpi-label">Active</div>
        <div class="kpi-val mono">${active}</div>
        <div class="kpi-sub">${online}/${workers.length} hosts</div>
      </button>
      <button type="button" class="kpi ${state.filterState === "queued" ? "active-kpi" : ""}" data-filter="queued" title="Show queued cells">
        <div class="kpi-label">Queued</div>
        <div class="kpi-val mono">${queued}</div>
        <div class="kpi-sub">waiting</div>
      </button>
      <button type="button" class="kpi ${state.filterState === "succeeded" ? "active-kpi" : ""}" data-filter="succeeded" title="Show succeeded cells">
        <div class="kpi-label">Succeeded</div>
        <div class="kpi-val mono" style="color:var(--ok)">${ok}</div>
        <div class="kpi-sub">exit 0</div>
      </button>
      <button type="button" class="kpi ${state.filterState === "failed" ? "active-kpi" : ""}" data-filter="failed" title="Show failed / timed out cells">
        <div class="kpi-label">Failed</div>
        <div class="kpi-val mono" style="color:${bad ? "var(--err)" : "inherit"}">${bad}</div>
        <div class="kpi-sub">${c.canceled || 0} stop</div>
      </button>
      <button type="button" class="kpi" data-jump="cache-section" title="Jump to image cache">
        <div class="kpi-label">Cache</div>
        <div class="kpi-val mono">${fmtBytes(cache.total_bytes)}</div>
        <div class="kpi-sub">${cache.ref_count || 0} refs · ${cache.layer_count || 0}L</div>
      </button>
    `;

    $("kpi-strip").querySelectorAll(".kpi").forEach((btn) => {
      btn.addEventListener("click", () => {
        if (btn.dataset.jump) {
          $(btn.dataset.jump)?.scrollIntoView({ behavior: "smooth", block: "start" });
          return;
        }
        setStateFilter(btn.dataset.filter || "");
        $("cells-section")?.scrollIntoView({ behavior: "smooth", block: "start" });
      });
    });
  }

  function buildSparkline(samples) {
    if (!samples || samples.length < 2) {
      return `<div class="spark-box"><div class="spark-head"><span>24 h telemetry</span><span>no samples yet</span></div></div>`;
    }
    const W = 300;
    const H = 36;
    const mems = samples.map((s) => Number(s.mem_available_mb ?? 0));
    const loads = samples.map((s) => Number(s.load1 ?? 0));
    const maxMem = Math.max(1024, ...mems);
    const maxLoad = Math.max(4, ...loads);

    const ptsMem = mems
      .map((v, i) => {
        const x = (i / (mems.length - 1)) * W;
        const y = H - (v / maxMem) * (H - 6) - 3;
        return `${x.toFixed(1)},${y.toFixed(1)}`;
      })
      .join(" ");
    const areaMem = `0,${H} ${ptsMem} ${W},${H}`;

    const ptsLoad = loads
      .map((v, i) => {
        const x = (i / (loads.length - 1)) * W;
        const y = H - (v / maxLoad) * (H - 6) - 3;
        return `${x.toFixed(1)},${y.toFixed(1)}`;
      })
      .join(" ");

    const lastMem = (mems[mems.length - 1] / 1024).toFixed(1);
    const lastLoad = loads[loads.length - 1].toFixed(2);
    return `
      <div class="spark-box">
        <div class="spark-head">
          <span>RAM (blue) · Load (amber)</span>
          <span class="mono">${lastMem}G · ${lastLoad}</span>
        </div>
        <svg class="spark-svg" viewBox="0 0 ${W} ${H}" preserveAspectRatio="none">
          <polygon points="${areaMem}" fill="color-mix(in srgb, var(--accent) 20%, transparent)" />
          <polyline points="${ptsMem}" fill="none" stroke="var(--accent)" stroke-width="1.6" />
          <polyline points="${ptsLoad}" fill="none" stroke="var(--warn)" stroke-width="1.4" stroke-dasharray="3 2" />
        </svg>
      </div>
    `;
  }

  function renderWorkers(workers) {
    if (!workers || !workers.length) {
      $("workers-grid").innerHTML = `<div class="empty-card">No workers configured.</div>`;
      return;
    }
    $("workers-grid").innerHTML = workers
      .map((w) => {
        const cfg = w.config || {};
        const probe = w.probe || w.latest_sample || {};
        const badges = [];
        if (w.paused) {
          badges.push(`<span class="pill pill-warn">${w.hard_pause ? "HARD PAUSED" : "PAUSED"}</span>`);
        } else if (w.reachable === true) {
          badges.push(`<span class="pill pill-ok">ONLINE</span>`);
        } else if (w.reachable === false) {
          badges.push(`<span class="pill pill-err">OFFLINE</span>`);
        } else {
          badges.push(`<span class="pill pill-muted">IDLE</span>`);
        }
        if (cfg.stop_on_battery) {
          badges.push(
            probe.on_battery
              ? `<span class="pill pill-err">BAT</span>`
              : `<span class="pill pill-ok">AC</span>`
          );
        }
        if ((cfg.allowed_gateways || []).length || (cfg.allowed_subnets || []).length) {
          badges.push(
            probe.network_ok === false
              ? `<span class="pill pill-err">OFF LAN</span>`
              : `<span class="pill pill-ok">LAN</span>`
          );
        }

        const maxJobs = cfg.max_jobs || 1;
        const active = w.active_jobs || [];
        const dots = Array.from({ length: maxJobs }, (_, i) =>
          `<span class="slot-dot ${i < active.length ? "filled" : ""}"></span>`
        ).join("");

        const capMem = cfg.max_memory_mb || 16384;
        const usedMem = active.reduce((acc, j) => acc + (j.current_mem_mb || 0), 0);
        const unfaulted = w.unfaulted_mb || 0;
        const pctUsed = Math.min(100, (usedMem / capMem) * 100);
        const pctUnf = Math.min(100 - pctUsed, (unfaulted / capMem) * 100);
        const memAvail = probe.mem_available_mb != null ? `${(probe.mem_available_mb / 1024).toFixed(1)}G` : "-";
        const spoolFree = probe.spool_free_gb != null ? `${Number(probe.spool_free_gb).toFixed(0)}G` : "-";
        const loadStr = probe.load1 != null ? Number(probe.load1).toFixed(2) : "-";

        const chips = active.length
          ? `<div class="active-chips">${active
              .map(
                (j) =>
                  `<button class="cell-chip mono" type="button" title="${esc(j.id)}" data-job="${esc(j.id)}">[${j.runtime === "container" ? "ctr" : "vm"}] ${esc(j.id)}</button>`
              )
              .join("")}</div>`
          : "";

        return `
          <div class="worker-card">
            <div class="wc-top">
              <div class="wc-name">
                <span class="mono">${esc(w.host)}</span>
                <span class="slot-dots" title="${active.length}/${maxJobs} slots">${dots}</span>
              </div>
              <div class="wc-badges">${badges.join("")}</div>
            </div>
            <div class="meter-block">
              <div class="meter-row">
                <span>RAM <span class="mono">${((usedMem + unfaulted) / 1024).toFixed(1)}/${(capMem / 1024).toFixed(0)}G</span></span>
                <span class="muted mono">${memAvail} free</span>
              </div>
              <div class="bar" title="Solid = faulted RSS, hatched = committed unfaulted RAM">
                <div class="bar-seg-used" style="width:${pctUsed.toFixed(1)}%"></div>
                <div class="bar-seg-unfaulted" style="width:${pctUnf.toFixed(1)}%"></div>
              </div>
              <div class="wc-stats">
                <div class="wc-stat"><span>Slots</span><strong class="mono">${active.length}/${maxJobs}</strong></div>
                <div class="wc-stat"><span>Load1</span><strong class="mono">${loadStr}</strong></div>
                <div class="wc-stat"><span>Spool</span><strong class="mono">${spoolFree}</strong></div>
              </div>
            </div>
            ${chips}
            ${buildSparkline(w.samples || [])}
          </div>
        `;
      })
      .join("");

    $("workers-grid").querySelectorAll(".cell-chip").forEach((btn) => {
      btn.addEventListener("click", () => openInspector(btn.dataset.job));
    });
  }

  function renderTimeline(jobs, workers) {
    const box = $("timeline-box");
    const withTimes = (jobs || [])
      .filter((j) => j.started_at && j.host)
      .slice(0, 40)
      .sort((a, b) => a.started_at - b.started_at);
    if (!withTimes.length) {
      box.innerHTML = `<div class="muted">No started cells yet.</div>`;
      return;
    }
    const now = Date.now() / 1000;
    const minT = Math.min(...withTimes.map((j) => j.started_at));
    const maxT = Math.max(...withTimes.map((j) => j.finished_at || now));
    const span = Math.max(30, maxT - minT);

    const hostOrder = (workers || []).map((w) => w.host);
    for (const j of withTimes) {
      if (!hostOrder.includes(j.host)) hostOrder.push(j.host);
    }
    const activeHosts = hostOrder.filter((h) => withTimes.some((j) => j.host === h));
    const hostsToDraw = activeHosts.length ? activeHosts : hostOrder;

    const isNarrow = window.innerWidth <= 640;
    const W = isNarrow ? 340 : 880;
    const padL = isNarrow ? 44 : 74;
    const padR = 8;
    const padT = 18;
    const laneH = isNarrow ? 11 : 15;
    const laneGap = 3;
    const hostPad = 5;

    const colorOf = (st) =>
      st === "succeeded"
        ? "var(--ok)"
        : st === "running" || st === "staging"
          ? "var(--accent)"
          : st === "failed" || st === "timed_out"
            ? "var(--err)"
            : "var(--muted)";

    // Pack concurrent jobs into non-overlapping swimlanes per host
    const hostBlocks = hostsToDraw.map((h) => {
      const hJobs = withTimes.filter((j) => j.host === h);
      const laneEnds = [];
      const placed = [];
      for (const j of hJobs) {
        const endT = j.finished_at || now;
        let lane = laneEnds.findIndex((t) => t <= j.started_at);
        if (lane === -1) {
          lane = laneEnds.length;
          laneEnds.push(endT);
        } else {
          laneEnds[lane] = endT;
        }
        placed.push({ job: j, lane, endT });
      }
      const lanes = Math.max(1, laneEnds.length);
      return { host: h, placed, lanes };
    });

    const totalH =
      padT +
      hostBlocks.reduce((acc, b) => acc + b.lanes * (laneH + laneGap) + hostPad * 2, 0) +
      6;

    let svg = "";
    const ticks = isNarrow ? [0, 0.5, 1] : [0, 0.25, 0.5, 0.75, 1];
    for (const frac of ticks) {
      const x = padL + frac * (W - padL - padR);
      const anchor = frac === 0 ? "start" : frac === 1 ? "end" : "middle";
      const label = fmtHM(minT + frac * span);
      svg += `<line x1="${x.toFixed(1)}" y1="${padT - 3}" x2="${x.toFixed(1)}" y2="${totalH - 3}" stroke="var(--border)" stroke-width="0.8" stroke-dasharray="2 3" />`;
      svg += `<text x="${x.toFixed(1)}" y="11" text-anchor="${anchor}" fill="var(--muted)" font-size="9.5" font-family="ui-monospace,monospace">${label}</text>`;
    }

    let y = padT;
    for (const blk of hostBlocks) {
      const blockH = blk.lanes * (laneH + laneGap) + hostPad * 2;
      svg += `<text x="2" y="${(y + hostPad + laneH - 1).toFixed(1)}" fill="var(--muted)" font-size="${isNarrow ? 9.5 : 11}" font-family="ui-monospace,monospace">${esc(blk.host)}</text>`;
      for (const item of blk.placed) {
        const j = item.job;
        const x1 = padL + ((j.started_at - minT) / span) * (W - padL - padR);
        const w = Math.max(3, ((item.endT - j.started_at) / span) * (W - padL - padR));
        const by = y + hostPad + item.lane * (laneH + laneGap);
        svg += `<g class="tl-bar" data-job="${esc(j.id)}" style="cursor:pointer">
          <rect x="${x1.toFixed(1)}" y="${by.toFixed(1)}" width="${w.toFixed(1)}" height="${laneH}" rx="2.5" fill="${colorOf(j.state)}" opacity="0.88">
            <title>${esc(j.id)} (${esc(j.state)}, ${fmtDur(item.endT - j.started_at)})</title>
          </rect>
        </g>`;
      }
      y += blockH;
      svg += `<line x1="${padL}" y1="${y.toFixed(1)}" x2="${W - padR}" y2="${y.toFixed(1)}" stroke="var(--border)" stroke-width="1" />`;
    }

    box.innerHTML = `<svg class="timeline-svg" viewBox="0 0 ${W} ${totalH}">${svg}</svg>`;
    box.querySelectorAll(".tl-bar").forEach((el) => {
      el.addEventListener("click", () => openInspector(el.dataset.job));
    });
  }

  function matchesFilter(jobState, filter) {
    if (!filter) return true;
    if (filter === "running") return jobState === "running" || jobState === "staging" || jobState === "collecting";
    if (filter === "failed") return jobState === "failed" || jobState === "timed_out";
    return jobState === filter;
  }

  function setStateFilter(next) {
    state.filterState = next;
    $("state-filters").querySelectorAll(".fbtn").forEach((b) => {
      b.classList.toggle("active", (b.dataset.state || "") === next);
    });
    if (state.overview) renderKpis(state.overview);
    renderJobs();
  }

  function renderJobs() {
    const q = state.query.trim().toLowerCase();
    const list = (state.jobs || []).filter((j) => {
      if (!matchesFilter(j.state, state.filterState)) return false;
      if (q) {
        const hay = `${j.id} ${j.project} ${j.host || ""} ${j.reason || ""}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });

    const container = $("jobs-list");
    if (!list.length) {
      container.innerHTML = `<div class="empty-card">No matching cells.</div>`;
      return;
    }
    const now = Date.now() / 1000;
    container.innerHTML = list
      .map((j) => {
        const m = j.manifest || {};
        const dur = j.started_at ? (j.finished_at || now) - j.started_at : null;
        const netTag = m.network === "internet" ? "net" : "offline";
        const rtTag = m.runtime === "container" ? "ctr" : "vm";
        const deps = (j.after || []).length ? `${j.after.length} dep` : "";
        const sel = j.id === state.selectedJobId ? "selected" : "";
        const resTxt = j.reason && j.reason !== "ok" ? j.reason : (j.exit_code != null && j.exit_code !== 0 ? `exit ${j.exit_code}` : "");
        const preempt = j.preemptions ? `${j.preemptions} preempt` : "";
        const memG = m.memory_mb ? `${(m.memory_mb / 1024).toFixed(m.memory_mb % 1024 === 0 ? 0 : 1)}G` : "-";

        const parts = [
          `<span class="kv mono">${esc(j.host || "unassigned")}</span>`,
          `<span class="kv mono">${rtTag}</span>`,
          `<span class="kv mono">${m.vcpus ?? "-"}c ${memG}</span>`,
          `<span class="kv">${netTag}</span>`,
          `<span class="kv mono">${fmtDur(dur)}</span>`,
        ];
        if (deps) parts.push(`<span class="kv">${esc(deps)}</span>`);
        if (preempt) parts.push(`<span class="kv" style="color:var(--warn)">${esc(preempt)}</span>`);
        if (resTxt) parts.push(`<span class="kv-reason">${esc(resTxt)}</span>`);

        return `
          <button type="button" role="listitem" class="cell-card ${sel}" data-job="${esc(j.id)}">
            <div class="cc-top">
              <span class="mono cc-id" title="${esc(j.id)}">${esc(j.id)}</span>
              ${statePill(j.state)}
            </div>
            <div class="cc-meta">${parts.join("")}</div>
          </button>
        `;
      })
      .join("");

    container.querySelectorAll(".cell-card").forEach((el) => {
      el.addEventListener("click", () => openInspector(el.dataset.job));
    });
  }

  function renderCache(cache) {
    if (!cache) return;
    $("cache-summary").textContent = `${cache.ref_count || 0} refs · ${cache.layer_count || 0}L · ${fmtBytes(cache.total_bytes || 0)}`;
    const refBySha = {};
    for (const r of cache.refs || []) {
      (refBySha[r.sha256] ||= []).push(r.name);
    }
    const layers = cache.layers || [];
    const container = $("cache-list");
    if (!layers.length) {
      container.innerHTML = `<div class="empty-card">Image cache is empty.</div>`;
      return;
    }
    container.innerHTML = layers
      .map((l) => {
        const names = (refBySha[l.sha256] || [])
          .map((n) => `<span class="pill pill-info mono ref-pill" title="${esc(n)}">${esc(n)}</span>`)
          .join("");
        const parentStr = l.parent_sha256 ? l.parent_sha256.slice(0, 12) : "base";
        return `
          <div class="cache-card" role="listitem">
            <div class="cc-top">
              <div class="cc-refs">${names || `<span class="muted">(backing layer)</span>`}</div>
              <span class="mono" style="white-space:nowrap;font-weight:600">${fmtBytes(l.size_bytes)}</span>
            </div>
            <div class="cc-meta mono">
              <span class="kv">${esc(l.sha256.slice(0, 12))}</span>
              <span class="kv">← ${esc(parentStr)}</span>
              <span class="kv">${fmtRel(l.last_used_at)}</span>
            </div>
          </div>
        `;
      })
      .join("");
  }

  async function openInspector(jobId) {
    state.selectedJobId = jobId;
    state.logOffset = 0;
    state.logBuffer = "";
    $("inspector").classList.remove("hidden");
    $("insp-title").textContent = jobId;
    $("insp-log").textContent = "Loading…";
    renderJobs();
    await refreshInspector();
  }

  async function refreshInspector() {
    if (!state.selectedJobId) return;
    const jid = encodeURIComponent(state.selectedJobId);
    const [detailRes, logRes] = await Promise.all([
      fetch(`./v1/jobs/${jid}`),
      fetch(`./v1/jobs/${jid}/logs?stream=${encodeURIComponent(state.logStream)}&offset=${state.logOffset}`),
    ]);
    if (detailRes.ok) {
      const d = await detailRes.json();
      const m = d.manifest || {};
      $("insp-sub").innerHTML = `${statePill(d.state)} <span class="mono">${esc(d.host || "unassigned")}</span> <span>${esc(d.reason || "")}</span>`;
      $("insp-meta").innerHTML = `
        <div><strong>Project / Runtime</strong>${esc(d.project)} · <span class="mono">${esc(m.runtime || "vm")}</span></div>
        <div><strong>Resources</strong><span class="mono">${m.vcpus}c · ${m.memory_mb}M · ${m.disk_gb}G</span></div>
        <div><strong>Network</strong><span class="mono">${esc(m.network)}${m.runtime === "container" ? "" : " · " + esc(m.firmware)}</span></div>
        <div><strong>Image</strong><span class="mono">${esc(m.image_from)}</span></div>
        <div><strong>Preemptions</strong><span class="mono">${d.preemptions} / ${m.max_preemptions ?? 3}</span></div>
        <div><strong>Outputs</strong><span class="mono">${(d.outputs || []).length} file(s)</span></div>
      `;
    }
    if (logRes.ok) {
      const lg = await logRes.json();
      if (lg.data) {
        state.logBuffer += lg.data;
        state.logOffset = lg.next_offset;
      }
      const pre = $("insp-log");
      pre.textContent = state.logBuffer || "(no output yet)";
      if ($("log-autoscroll").checked) {
        pre.scrollTop = pre.scrollHeight;
      }
    }
  }

  async function refreshAll() {
    try {
      const [ovR, jobsR, cacheR] = await Promise.all([
        fetch("./v1/overview"),
        fetch("./v1/jobs?limit=150"),
        fetch("./v1/cache"),
      ]);
      if (!ovR.ok) throw new Error(`HTTP ${ovR.status}`);
      state.overview = await ovR.json();
      state.jobs = jobsR.ok ? await jobsR.json() : [];
      state.cache = cacheR.ok ? await cacheR.json() : null;

      if (state.overview.hub_host && $("hub-subtitle")) {
        $("hub-subtitle").textContent = `Cross-machine VM & container fleet · ${state.overview.hub_host}`;
      }
      renderKpis(state.overview);
      renderWorkers(state.overview.workers || []);
      renderTimeline(state.jobs, state.overview.workers || []);
      renderJobs();
      renderCache(state.cache);
      if (state.selectedJobId) {
        await refreshInspector();
      }
      const d = new Date();
      $("updated-at").textContent = d.toISOString().slice(11, 19) + "Z";
      $("live-pill").className = state.live ? "pill pill-ok" : "pill pill-muted";
      $("live-pill").textContent = state.live ? "● Live" : "Paused";
    } catch (e) {
      $("live-pill").className = "pill pill-err";
      $("live-pill").textContent = "Offline";
    }
  }

  $("toggle-live").addEventListener("click", () => {
    state.live = !state.live;
    $("toggle-live").textContent = state.live ? "Pause" : "Resume";
    $("live-pill").className = state.live ? "pill pill-ok" : "pill pill-muted";
    $("live-pill").textContent = state.live ? "● Live" : "Paused";
  });
  $("refresh-now").addEventListener("click", refreshAll);
  $("search-input").addEventListener("input", (e) => {
    state.query = e.target.value;
    renderJobs();
  });
  $("state-filters").querySelectorAll(".fbtn").forEach((btn) => {
    btn.addEventListener("click", () => setStateFilter(btn.dataset.state || ""));
  });
  $("insp-close").addEventListener("click", () => {
    state.selectedJobId = null;
    $("inspector").classList.add("hidden");
    renderJobs();
  });
  document.querySelectorAll(".log-tabs .fbtn").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".log-tabs .fbtn").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      state.logStream = btn.dataset.stream;
      state.logOffset = 0;
      state.logBuffer = "";
      refreshInspector();
    });
  });
  window.addEventListener("resize", () => {
    if (state.overview) renderTimeline(state.jobs, state.overview.workers || []);
  });

  refreshAll();
  setInterval(() => {
    if (state.live) refreshAll();
  }, 2500);
})();
