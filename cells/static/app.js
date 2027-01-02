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

  function fmtGiB(mb) {
    if (mb == null) return "-";
    return `${(Number(mb) / 1024).toFixed(Number(mb) % 1024 === 0 ? 0 : 1)}G`;
  }

  function fmtDur(sec) {
    if (sec == null || sec < 0) return "-";
    sec = Math.round(sec);
    const h = Math.floor(sec / 3600);
    const m = Math.floor((sec % 3600) / 60);
    const s = sec % 60;
    if (h > 0) return `${h}h${String(m).padStart(2, "0")}m`;
    if (m > 0) return `${m}m${String(s).padStart(2, "0")}s`;
    return `${s}s`;
  }

  function fmtRel(ts) {
    if (!ts) return "-";
    const d = Math.max(0, Math.round(Date.now() / 1000 - ts));
    if (d < 60) return `${d}s`;
    if (d < 3600) return `${Math.floor(d / 60)}m`;
    if (d < 86400) return `${Math.floor(d / 3600)}h`;
    return `${Math.floor(d / 86400)}d`;
  }

  function fmtHM(ts) {
    const d = new Date(ts * 1000);
    return d.toISOString().slice(11, 16);
  }

  function stateColor(st) {
    if (st === "succeeded") return "var(--green)";
    if (st === "running" || st === "staging" || st === "collecting") return "var(--blue)";
    if (st === "queued") return "var(--amber)";
    if (st === "failed" || st === "timed_out") return "var(--red)";
    return "var(--muted)";
  }

  function stateLabel(st) {
    const color = stateColor(st);
    return `<span class="st-label" style="--st-color:${color}"><span class="st-sq" aria-hidden="true"></span>${esc(st)}</span>`;
  }

  function renderKpis(ov) {
    const c = ov.job_counts || {};
    const active = (c.running || 0) + (c.staging || 0) + (c.collecting || 0);
    const queued = c.queued || 0;
    const ok = c.succeeded || 0;
    const bad = (c.failed || 0) + (c.timed_out || 0);
    const canceled = c.canceled || 0;
    const finished = ok + bad;
    const passRate = finished > 0 ? `${Math.round((ok / finished) * 100)}%` : "-";
    const workers = ov.workers || [];
    const online = workers.filter((w) => w.reachable === true && !w.paused).length;
    const cache = ov.cache || { total_bytes: ov.cache_bytes || 0, layer_count: 0, ref_count: 0 };

    const activeJobs = ov.active_jobs || [];
    const totalActiveCpus = activeJobs.reduce((acc, j) => acc + Number((j.manifest || {}).vcpus || 0), 0);
    const totalCapCpus = workers.reduce((acc, w) => acc + Number((w.config || {}).max_vcpus || 0), 0);
    const queuedJobs = (state.jobs || []).filter((j) => j.state === "queued");
    const queuedMemMb = queuedJobs.reduce((acc, j) => acc + Number((j.manifest || {}).memory_mb || 0), 0);

    $("kpi-strip").innerHTML = `
      <button type="button" class="kpi ${state.filterState === "running" ? "active-kpi" : ""}" data-filter="running" style="--kpi-accent:var(--blue);--kpi-val-color:${active ? "var(--blue)" : "var(--ink)"}" title="Show active cells">
        <div class="kpi-label">Active</div>
        <div class="kpi-val mono">${active}</div>
        <div class="kpi-sub">${online}/${workers.length} online${totalCapCpus ? ` · ${totalActiveCpus}/${totalCapCpus}c` : ""}</div>
      </button>
      <button type="button" class="kpi ${state.filterState === "queued" ? "active-kpi" : ""}" data-filter="queued" style="--kpi-accent:var(--amber);--kpi-val-color:${queued ? "var(--amber)" : "var(--ink)"}" title="Show queued cells">
        <div class="kpi-label">Queued</div>
        <div class="kpi-val mono">${queued}</div>
        <div class="kpi-sub">${queued ? `${fmtGiB(queuedMemMb)} req` : "idle queue"}</div>
      </button>
      <button type="button" class="kpi ${state.filterState === "succeeded" ? "active-kpi" : ""}" data-filter="succeeded" style="--kpi-accent:var(--green);--kpi-val-color:var(--green)" title="Show succeeded cells">
        <div class="kpi-label">Succeeded</div>
        <div class="kpi-val mono">${ok}</div>
        <div class="kpi-sub">rate ${passRate}</div>
      </button>
      <button type="button" class="kpi ${state.filterState === "failed" ? "active-kpi" : ""}" data-filter="failed" style="--kpi-accent:var(--red);--kpi-val-color:${bad ? "var(--red)" : "var(--ink)"}" title="Show failed / timed out cells">
        <div class="kpi-label">Failed</div>
        <div class="kpi-val mono">${bad}</div>
        <div class="kpi-sub">${canceled} canceled</div>
      </button>
      <button type="button" class="kpi" data-jump="cache-section" style="--kpi-accent:var(--violet)" title="Jump to image cache">
        <div class="kpi-label">Image Cache</div>
        <div class="kpi-val mono">${fmtBytes(cache.total_bytes)}</div>
        <div class="kpi-sub">${cache.ref_count || 0} refs · ${cache.layer_count || 0} layers</div>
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

  function buildSingleSeriesChart({ label, color, values, unit, floorMin, floorMax, refValue, refColor, refLabel }) {
    const clean = (values || []).map((v) => Number(v ?? 0));
    if (clean.length < 2) {
      return `
        <div class="wc-band wc-chart">
          <div class="chart-head">
            <span class="chart-title"><span class="dot-sq" style="background:${color}"></span>${esc(label)}</span>
            <span class="chart-val muted">--</span>
          </div>
          <div class="chart-empty">awaiting samples</div>
          <div class="chart-range"><span>24h</span><span>no history</span></div>
        </div>
      `;
    }

    const W = 280;
    const H = 40;
    const dataMin = Math.min(...clean);
    const dataMax = Math.max(...clean);
    const minV = floorMin != null ? Math.min(floorMin, dataMin) : dataMin;
    const maxV = Math.max(floorMax ?? 1, dataMax, refValue != null ? refValue * 1.15 : 0);
    const span = Math.max(0.01, maxV - minV);

    const yOf = (v) => H - 3 - ((v - minV) / span) * (H - 6);
    const pts = clean
      .map((v, i) => `${((i / (clean.length - 1)) * W).toFixed(1)},${yOf(v).toFixed(1)}`)
      .join(" ");
    const area = `0,${H} ${pts} ${W},${H}`;
    const last = clean[clean.length - 1];

    let refLine = "";
    if (refValue != null && refValue >= minV && refValue <= maxV) {
      const ry = yOf(refValue).toFixed(1);
      refLine = `<line x1="0" y1="${ry}" x2="${W}" y2="${ry}" stroke="${refColor || "var(--red)"}" stroke-width="1" stroke-dasharray="3 2" opacity="0.85" />`;
    }

    const gridLines = `
      <line x1="0" y1="${(H * 0.25).toFixed(1)}" x2="${W}" y2="${(H * 0.25).toFixed(1)}" stroke="var(--rule)" stroke-width="0.6" opacity="0.6" />
      <line x1="0" y1="${(H * 0.5).toFixed(1)}" x2="${W}" y2="${(H * 0.5).toFixed(1)}" stroke="var(--rule)" stroke-width="0.6" opacity="0.6" />
      <line x1="0" y1="${(H * 0.75).toFixed(1)}" x2="${W}" y2="${(H * 0.75).toFixed(1)}" stroke="var(--rule)" stroke-width="0.6" opacity="0.6" />
    `;

    const fmt = (v) => (unit === "G" ? `${v.toFixed(1)}G` : v.toFixed(2));
    const rightMeta = refLabel ? `${refLabel}` : `max ${fmt(dataMax)}`;

    return `
      <div class="wc-band wc-chart">
        <div class="chart-head">
          <span class="chart-title"><span class="dot-sq" style="background:${color}"></span>${esc(label)}</span>
          <span class="chart-val" style="color:${color}">${fmt(last)}</span>
        </div>
        <svg class="chart-svg" viewBox="0 0 ${W} ${H}" preserveAspectRatio="none" aria-hidden="true">
          ${gridLines}
          <polygon points="${area}" fill="color-mix(in srgb, ${color} 18%, transparent)" />
          ${refLine}
          <polyline points="${pts}" fill="none" stroke="${color}" stroke-width="1.6" />
        </svg>
        <div class="chart-range">
          <span>min ${fmt(dataMin)}</span>
          <span>${esc(rightMeta)}</span>
        </div>
      </div>
    `;
  }

  function renderWorkers(workers) {
    const grid = $("workers-grid");
    if (!workers || !workers.length) {
      grid.innerHTML = `<div class="empty-band">No workers configured.</div>`;
      return;
    }

    const totalSlots = workers.reduce((acc, w) => acc + Number((w.config || {}).max_jobs || 0), 0);
    const usedSlots = workers.reduce((acc, w) => acc + (w.active_jobs || []).length, 0);
    const totalMemAvailMb = workers.reduce((acc, w) => {
      const p = w.probe || w.latest_sample || {};
      return acc + Number(p.mem_available_mb || 0);
    }, 0);
    $("workers-summary").textContent = `${workers.length} hosts · ${usedSlots}/${totalSlots} slots · ${fmtGiB(totalMemAvailMb)} avail`;

    const cols = Math.min(3, workers.length);
    grid.style.setProperty("--worker-cols", String(cols));

    const now = Date.now() / 1000;

    grid.innerHTML = workers
      .map((w, idx) => {
        const cfg = w.config || {};
        const probe = w.probe || w.latest_sample || {};
        const samples = w.samples || [];

        let statusAccent = "var(--muted)";
        const flags = [];
        if (w.paused) {
          statusAccent = "var(--amber)";
          flags.push(`<span class="flag-warn">${w.hard_pause ? "HARD PAUSE" : "PAUSED"}</span>`);
        } else if (w.reachable === true) {
          statusAccent = "var(--green)";
          flags.push(`<span class="flag-ok">ONLINE</span>`);
        } else if (w.reachable === false) {
          statusAccent = "var(--red)";
          flags.push(`<span class="flag-err">OFFLINE</span>`);
        } else {
          flags.push(`<span class="flag-muted">IDLE</span>`);
        }
        if (cfg.stop_on_battery) {
          flags.push(probe.on_battery ? `<span class="flag-err">BAT</span>` : `<span class="flag-ok">AC</span>`);
        }
        if ((cfg.allowed_gateways || []).length || (cfg.allowed_subnets || []).length) {
          flags.push(probe.network_ok === false ? `<span class="flag-err">OFF-LAN</span>` : `<span class="flag-ok">LAN</span>`);
        }

        const active = w.active_jobs || [];
        const maxJobs = cfg.max_jobs || 1;
        const maxVcpus = cfg.max_vcpus || 0;
        const usedVcpus = active.reduce((acc, j) => acc + Number(j.vcpus || 0), 0);
        const capMem = cfg.max_memory_mb || 16384;
        const usedMem = active.reduce((acc, j) => acc + Number(j.current_mem_mb || 0), 0);
        const unfaulted = Number(w.unfaulted_mb || 0);
        const reserveMem = cfg.reserve_mem_mb != null ? Number(cfg.reserve_mem_mb) : null;
        const preemptMem = cfg.preempt_below_mem_mb != null ? Number(cfg.preempt_below_mem_mb) : null;

        const pctUsed = Math.min(100, (usedMem / capMem) * 100);
        const pctUnf = Math.min(100 - pctUsed, (unfaulted / capMem) * 100);

        const slotBlocks = Array.from({ length: maxJobs }, (_, i) => {
          const j = active[i];
          if (!j) return `<span class="slot-blk"></span>`;
          return `<span class="slot-blk ${j.runtime === "container" ? "filled-ctr" : "filled"}" title="${esc(j.id)}"></span>`;
        }).join("");

        const roleTxt = cfg.avoid_production_ok === false ? "prod-fallback" : (cfg.transport || "worker");
        const weightTxt = cfg.placement_weight != null ? `w:${cfg.placement_weight}` : "";
        const capsTxt = (cfg.capabilities || []).join(" · ");

        const memAvailG = probe.mem_available_mb != null ? fmtGiB(probe.mem_available_mb) : "-";
        const loadStr = probe.load1 != null ? Number(probe.load1).toFixed(2) : "-";
        const spoolStr = probe.spool_free_gb != null ? `${Number(probe.spool_free_gb).toFixed(0)}G` : "-";
        const diskWarn = cfg.reserve_disk_gb != null && probe.spool_free_gb != null && probe.spool_free_gb < cfg.reserve_disk_gb;

        const memSeriesG = samples.map((s) => Number(s.mem_available_mb ?? 0) / 1024);
        const loadSeries = samples.map((s) => Number(s.load1 ?? 0));
        const preemptG = preemptMem != null ? preemptMem / 1024 : null;

        const ramChart = buildSingleSeriesChart({
          label: "RAM free",
          color: "var(--blue)",
          values: memSeriesG,
          unit: "G",
          floorMin: 0,
          floorMax: Math.max(4, capMem / 1024),
          refValue: preemptG,
          refColor: "var(--red)",
          refLabel: preemptG != null ? `preempt ${preemptG.toFixed(0)}G` : "",
        });

        const loadChart = buildSingleSeriesChart({
          label: "Load 1m",
          color: "var(--amber)",
          values: loadSeries,
          unit: "",
          floorMin: 0,
          floorMax: Math.max(2, maxVcpus ? Math.min(8, maxVcpus * 0.5) : 4),
          refValue: null,
          refLabel: maxVcpus ? `cap ${maxVcpus}c` : "",
        });

        const jobsHtml = active.length
          ? active
              .map((j) => {
                const dur = j.started_at ? fmtDur(now - j.started_at) : "-";
                const rtCls = j.runtime === "container" ? "rt-ctr" : "rt-vm";
                const memTxt = j.current_mem_mb ? fmtGiB(j.current_mem_mb) : fmtGiB(j.memory_mb);
                return `
                  <button type="button" class="wc-job-row ${rtCls}" data-job="${esc(j.id)}" title="${esc(j.id)}">
                    <span class="wc-job-id">${esc(j.id)}</span>
                    <span class="wc-job-spec">${j.runtime === "container" ? "CTR" : "VM"} · ${j.vcpus}c ${memTxt} · ${dur}</span>
                  </button>
                `;
              })
              .join("")
          : `<div class="wc-jobs-empty">no active cells</div>`;

        const noRight = (idx + 1) % cols === 0 || idx === workers.length - 1;

        return `
          <div class="worker-col ${noRight ? "no-right-border" : ""}" style="--w-accent:${statusAccent}">
            <div class="wc-band wc-head">
              <div class="wc-title-row">
                <span class="wc-name mono">${esc(w.host)}</span>
                <div class="wc-flags">${flags.join("")}</div>
              </div>
              <div class="wc-submeta">
                <span>${esc([roleTxt, weightTxt, capsTxt].filter(Boolean).join(" · "))}</span>
                <span class="slot-blocks" title="${active.length}/${maxJobs} slots">${slotBlocks}</span>
              </div>
            </div>

            <div class="wc-band wc-ram">
              <div class="ram-head">
                <span class="micro-label">RAM Committed</span>
                <span class="mono"><strong>${fmtGiB(usedMem + unfaulted)}</strong> / ${fmtGiB(capMem)}</span>
              </div>
              <div class="ram-bar" title="Solid = faulted RSS, hatched = committed unfaulted RAM">
                <div class="bar-seg-used" style="width:${pctUsed.toFixed(1)}%"></div>
                <div class="bar-seg-unfaulted" style="width:${pctUnf.toFixed(1)}%"></div>
              </div>
              <div class="ram-foot">
                <span class="ram-legend-item"><i class="dot-sq dot-blue"></i>${fmtGiB(usedMem)} rss</span>
                <span class="ram-legend-item"><i class="dot-sq dot-amber"></i>${fmtGiB(unfaulted)} pend</span>
                <span>${memAvailG} free${reserveMem != null ? ` · res ${fmtGiB(reserveMem)}` : ""}</span>
              </div>
            </div>

            <div class="wc-band wc-stats">
              <div class="wc-stat">
                <span class="micro-label">Slots</span>
                <span class="wc-stat-val" style="color:${active.length ? "var(--blue)" : "inherit"}">${active.length}/${maxJobs}</span>
              </div>
              <div class="wc-stat">
                <span class="micro-label">vCPU</span>
                <span class="wc-stat-val">${usedVcpus}/${maxVcpus || "-"}</span>
              </div>
              <div class="wc-stat">
                <span class="micro-label">Load1</span>
                <span class="wc-stat-val" style="color:${probe.load1 > (maxVcpus || 4) ? "var(--amber)" : "inherit"}">${loadStr}</span>
              </div>
              <div class="wc-stat">
                <span class="micro-label">Spool</span>
                <span class="wc-stat-val" style="color:${diskWarn ? "var(--red)" : "inherit"}">${spoolStr}</span>
              </div>
            </div>

            ${ramChart}
            ${loadChart}

            <div class="wc-band wc-jobs">
              <span class="micro-label">Active Cells (${active.length})</span>
              ${jobsHtml}
            </div>
          </div>
        `;
      })
      .join("");

    grid.querySelectorAll(".wc-job-row").forEach((btn) => {
      btn.addEventListener("click", () => openInspector(btn.dataset.job));
    });
  }

  function renderTimeline(jobs, workers) {
    const box = $("timeline-box");
    const withTimes = (jobs || [])
      .filter((j) => j.started_at && j.host)
      .slice(0, 60)
      .sort((a, b) => a.started_at - b.started_at);
    if (!withTimes.length) {
      box.innerHTML = `<div class="muted mono">No started cells yet.</div>`;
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

    const isNarrow = window.innerWidth <= 720;
    const W = isNarrow ? 340 : 1040;
    const padL = isNarrow ? 64 : 88;
    const padR = 8;
    const padT = isNarrow ? 24 : 26;
    const laneH = isNarrow ? 16 : 22;
    const laneGap = 4;
    const hostPad = 6;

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
      return { host: h, placed, lanes: Math.max(1, laneEnds.length) };
    });

    const totalH =
      padT +
      hostBlocks.reduce((acc, b) => acc + b.lanes * (laneH + laneGap) + hostPad * 2, 0) +
      4;

    let svg = "";
    const ticks = isNarrow ? [0, 0.5, 1] : [0, 0.2, 0.4, 0.6, 0.8, 1];
    for (const frac of ticks) {
      const x = padL + frac * (W - padL - padR);
      const anchor = frac === 0 ? "start" : frac === 1 ? "end" : "middle";
      const label = fmtHM(minT + frac * span);
      svg += `<line x1="${x.toFixed(1)}" y1="${padT - 2}" x2="${x.toFixed(1)}" y2="${totalH - 2}" stroke="var(--rule)" stroke-width="0.7" />`;
      svg += `<text x="${x.toFixed(1)}" y="${isNarrow ? 15 : 16}" text-anchor="${anchor}" fill="var(--muted)" font-size="${isNarrow ? 14 : 15}" font-family="ui-monospace,monospace">${label}</text>`;
    }

    let y = padT;
    for (const blk of hostBlocks) {
      const blockH = blk.lanes * (laneH + laneGap) + hostPad * 2;
      svg += `<text x="2" y="${(y + hostPad + laneH - 3).toFixed(1)}" fill="var(--ink)" font-weight="700" font-size="${isNarrow ? 14 : 16}" font-family="ui-monospace,monospace">${esc(blk.host)}</text>`;
      for (const item of blk.placed) {
        const j = item.job;
        const x1 = padL + ((j.started_at - minT) / span) * (W - padL - padR);
        const w = Math.max(3, ((item.endT - j.started_at) / span) * (W - padL - padR));
        const by = y + hostPad + item.lane * (laneH + laneGap);
        const col = stateColor(j.state);
        const durTxt = fmtDur(item.endT - j.started_at);
        const showLabel = !isNarrow && w > 72;
        svg += `<g class="tl-bar" data-job="${esc(j.id)}" style="cursor:pointer">
          <rect x="${x1.toFixed(1)}" y="${by.toFixed(1)}" width="${w.toFixed(1)}" height="${laneH}" fill="${col}">
            <title>${esc(j.id)} · ${esc(j.state)} · ${durTxt}</title>
          </rect>
          ${showLabel ? `<text x="${(x1 + 6).toFixed(1)}" y="${(by + laneH - 5).toFixed(1)}" fill="#ffffff" font-size="13" font-weight="700" font-family="ui-monospace,monospace">${esc(durTxt)}</text>` : ""}
        </g>`;
      }
      y += blockH;
      svg += `<line x1="0" y1="${y.toFixed(1)}" x2="${W - padR}" y2="${y.toFixed(1)}" stroke="var(--rule)" stroke-width="1" />`;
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
    $("state-filters").querySelectorAll(".tab-btn").forEach((b) => {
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

    const countEl = $("jobs-count");
    if (countEl) {
      countEl.textContent = list.length === (state.jobs || []).length ? `${list.length}` : `${list.length}/${(state.jobs || []).length}`;
    }

    const container = $("jobs-list");
    if (!list.length) {
      container.innerHTML = `<div class="empty-band">No matching cells.</div>`;
      return;
    }

    const now = Date.now() / 1000;
    container.innerHTML = list
      .map((j) => {
        const m = j.manifest || {};
        const dur = j.started_at ? (j.finished_at || now) - j.started_at : null;
        const rtTag = m.runtime === "container" ? "ctr" : "vm";
        const rtCls = m.runtime === "container" ? "rt-ctr-txt" : "rt-vm-txt";
        const netTag = m.network === "internet" ? "internet" : "offline";
        const memG = m.memory_mb ? fmtGiB(m.memory_mb) : "-";
        const sel = j.id === state.selectedJobId ? "selected" : "";
        const stCol = stateColor(j.state);

        const details = [];
        if ((j.after || []).length) details.push(`${j.after.length} dep`);
        if (j.preemptions) details.push(`${j.preemptions} preempt`);
        if (j.reason && j.reason !== "ok") details.push(j.reason);
        else if (j.exit_code != null && j.exit_code !== 0) details.push(`exit ${j.exit_code}`);
        const detailTxt = details.join(" · ") || (j.exit_code === 0 ? "exit 0" : "-");
        const detailCls =
          j.state === "failed" || j.state === "timed_out"
            ? "has-err"
            : j.preemptions
              ? "has-warn"
              : "";

        return `
          <button type="button" role="listitem" class="cell-row ${sel}" style="--st-color:${stCol}" data-job="${esc(j.id)}">
            ${stateLabel(j.state)}
            <span class="c-id" title="${esc(j.id)}">${esc(j.id)}</span>
            <span class="c-proj">${esc(j.project || "-")}</span>
            <span class="c-host">${esc(j.host || "-")}</span>
            <span class="c-rt ${rtCls}">${rtTag}</span>
            <span class="c-spec">${m.vcpus ?? "-"}c · ${memG}</span>
            <span class="c-net">${netTag}</span>
            <span class="c-dur ta-r">${fmtDur(dur)}</span>
            <span class="c-detail ${detailCls}" title="${esc(detailTxt)}">${esc(detailTxt)}</span>
            <span class="cell-mobile-meta">
              <span>${esc(j.host || "unassigned")}</span>
              <span class="${rtCls}">${rtTag}</span>
              <span>${m.vcpus ?? "-"}c ${memG}</span>
              <span>${netTag}</span>
              <span>${fmtDur(dur)}</span>
              ${detailTxt !== "-" ? `<span class="${detailCls}">${esc(detailTxt)}</span>` : ""}
            </span>
          </button>
        `;
      })
      .join("");

    container.querySelectorAll(".cell-row").forEach((el) => {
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
    const maxBytes = Math.max(1, ...layers.map((l) => Number(l.size_bytes || 0)));
    const container = $("cache-list");
    if (!layers.length) {
      container.innerHTML = `<div class="empty-band">Image cache is empty.</div>`;
      return;
    }
    container.innerHTML = layers
      .map((l) => {
        const names = (refBySha[l.sha256] || [])
          .map((n) => `<span class="cache-ref-name" title="${esc(n)}">${esc(n)}</span>`)
          .join("");
        const parentStr = l.parent_sha256 ? l.parent_sha256.slice(0, 12) : "base";
        const pct = Math.max(2, Math.round((Number(l.size_bytes || 0) / maxBytes) * 100));
        return `
          <div class="cache-row" role="listitem">
            <div class="cache-refs">${names || `<span class="muted mono">(backing layer)</span>`}</div>
            <span class="cache-sha">${esc(l.sha256.slice(0, 12))}</span>
            <span class="cache-sha cache-parent muted">${esc(parentStr)}</span>
            <span class="cache-size ta-r">${fmtBytes(l.size_bytes)}</span>
            <div class="cache-bar-track" title="${pct}% of largest layer">
              <div class="cache-bar-fill" style="width:${pct}%"></div>
            </div>
            <span class="cache-age ta-r">${fmtRel(l.last_used_at)}</span>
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
      $("insp-sub").innerHTML = `${stateLabel(d.state)} <span class="mono">${esc(d.host || "unassigned")}</span> <span class="muted">${esc(d.reason || "")}</span>`;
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

  function updateLiveIndicator(mode) {
    const el = $("live-status");
    const lbl = $("live-label");
    el.className = `live-status is-${mode}`;
    lbl.textContent = mode.toUpperCase();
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
        $("hub-subtitle").textContent = state.overview.hub_host;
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
      updateLiveIndicator(state.live ? "live" : "paused");
    } catch (e) {
      updateLiveIndicator("offline");
    }
  }

  $("toggle-live").addEventListener("click", () => {
    state.live = !state.live;
    $("toggle-live").textContent = state.live ? "Pause" : "Resume";
    updateLiveIndicator(state.live ? "live" : "paused");
  });
  $("refresh-now").addEventListener("click", refreshAll);
  $("search-input").addEventListener("input", (e) => {
    state.query = e.target.value;
    renderJobs();
  });
  $("state-filters").querySelectorAll(".tab-btn").forEach((btn) => {
    btn.addEventListener("click", () => setStateFilter(btn.dataset.state || ""));
  });
  $("insp-close").addEventListener("click", () => {
    state.selectedJobId = null;
    $("inspector").classList.add("hidden");
    renderJobs();
  });
  document.querySelectorAll(".log-tabs .tab-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".log-tabs .tab-btn").forEach((b) => b.classList.remove("active"));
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
