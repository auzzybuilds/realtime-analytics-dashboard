(() => {
  "use strict";

  const WINDOW_SECONDS = 60;
  const REFRESH_MS = 1000;
  const state = {
    lastData: null,
    failures: 0,
    timer: null,
    resizeFrame: null,
  };

  const $ = (id) => document.getElementById(id);
  const intFmt = new Intl.NumberFormat("en-US");
  const COLORS = {
    ember: "#f26a2e",
    emberSoft: "#ffb38f",
    bone: "#f4f1ec",
    ink: "#0a0a0a",
    muted: "rgba(244, 241, 236, 0.58)",
    faint: "rgba(244, 241, 236, 0.36)",
    grid: "rgba(244, 241, 236, 0.08)",
  };

  function fmtInt(value) {
    return intFmt.format(Math.round(Number(value) || 0));
  }

  function fmtRate(value) {
    const num = Number(value) || 0;
    return num >= 100 ? num.toFixed(0) : num.toFixed(1);
  }

  function fmtPercent(rate, digits = 2) {
    return `${((Number(rate) || 0) * 100).toFixed(digits)}%`;
  }

  function setText(id, text) {
    const node = $(id);
    if (node) node.textContent = text;
  }

  function niceMax(value, minimum, steps = 4) {
    const raw = Math.max(Number(value) || 0, minimum);
    const rough = raw / steps;
    const magnitude = Math.pow(10, Math.floor(Math.log10(rough)));
    const candidates = [1, 2, 2.5, 5, 10].map((m) => m * magnitude);
    const step = candidates.find((c) => c >= rough) || candidates[candidates.length - 1];
    return step * steps;
  }

  function setupCanvas(canvas) {
    const rect = canvas.getBoundingClientRect();
    const width = Math.max(rect.width, 20);
    const height = Math.max(rect.height, 20);
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    if (canvas.width !== Math.round(width * dpr) || canvas.height !== Math.round(height * dpr)) {
      canvas.width = Math.round(width * dpr);
      canvas.height = Math.round(height * dpr);
    }
    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, width, height);
    return { ctx, width, height };
  }

  function drawLineChart(canvas, series, valueKey, options) {
    const { ctx, width, height } = setupCanvas(canvas);
    const pad = { top: 14, right: 10, bottom: 25, left: 38 };
    const plotW = Math.max(width - pad.left - pad.right, 10);
    const plotH = Math.max(height - pad.top - pad.bottom, 10);
    const values = series.map((point) => Number(point[valueKey]) || 0);
    const maxValue = niceMax(Math.max(...values, 0), options.minMax, 4);
    const ticks = 4;
    const font = "11px 'IBM Plex Sans', sans-serif";

    ctx.font = font;
    ctx.textBaseline = "middle";
    for (let i = 0; i <= ticks; i += 1) {
      const y = pad.top + plotH - (i / ticks) * plotH;
      ctx.strokeStyle = COLORS.grid;
      ctx.lineWidth = 1;
      ctx.beginPath();
      ctx.moveTo(pad.left, Math.round(y) + 0.5);
      ctx.lineTo(pad.left + plotW, Math.round(y) + 0.5);
      ctx.stroke();

      const tickValue = (maxValue * i) / ticks;
      ctx.fillStyle = COLORS.faint;
      ctx.textAlign = "right";
      const label = options.percent
        ? `${Math.round(tickValue)}%`
        : tickValue >= 10
          ? Math.round(tickValue).toString()
          : tickValue.toFixed(1);
      ctx.fillText(label, pad.left - 8, y);
    }

    if (!series.length) {
      ctx.fillStyle = COLORS.faint;
      ctx.textAlign = "center";
      ctx.fillText("Waiting for events…", pad.left + plotW / 2, pad.top + plotH / 2);
      return;
    }

    const xFor = (index) =>
      pad.left + (series.length === 1 ? plotW : (index / (series.length - 1)) * plotW);
    const yFor = (value) => pad.top + plotH - (Math.min(value, maxValue) / maxValue) * plotH;

    const gradient = ctx.createLinearGradient(0, pad.top, 0, pad.top + plotH);
    gradient.addColorStop(0, options.fillTop);
    gradient.addColorStop(1, options.fillBottom);

    ctx.beginPath();
    values.forEach((value, index) => {
      const x = xFor(index);
      const y = yFor(value);
      if (index === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.lineTo(xFor(values.length - 1), pad.top + plotH);
    ctx.lineTo(xFor(0), pad.top + plotH);
    ctx.closePath();
    ctx.fillStyle = gradient;
    ctx.fill();

    ctx.beginPath();
    values.forEach((value, index) => {
      const x = xFor(index);
      const y = yFor(value);
      if (index === 0) ctx.moveTo(x, y);
      else ctx.lineTo(x, y);
    });
    ctx.strokeStyle = options.color;
    ctx.lineWidth = 2;
    ctx.lineJoin = "round";
    ctx.lineCap = "round";
    ctx.stroke();

    const lastIndex = values.length - 1;
    const lastX = xFor(lastIndex);
    const lastY = yFor(values[lastIndex]);
    ctx.beginPath();
    ctx.arc(lastX, lastY, 4.2, 0, Math.PI * 2);
    ctx.fillStyle = COLORS.ink;
    ctx.fill();
    ctx.lineWidth = 2;
    ctx.strokeStyle = options.color;
    ctx.stroke();

    const labelIndexes = new Set([0, Math.floor(lastIndex / 3), Math.floor((lastIndex * 2) / 3), lastIndex]);
    ctx.fillStyle = COLORS.faint;
    ctx.font = font;
    ctx.textBaseline = "alphabetic";
    labelIndexes.forEach((index) => {
      const label = series[index]?.label?.slice(3) || "";
      ctx.textAlign = index === 0 ? "left" : index === lastIndex ? "right" : "center";
      ctx.fillText(label, xFor(index), height - 5);
    });
  }

  function renderTopPages(pages, totalEvents) {
    const container = $("topPages");
    container.replaceChildren();
    if (!pages || pages.length === 0) {
      const empty = document.createElement("p");
      empty.className = "empty";
      empty.textContent = "Waiting for events…";
      container.appendChild(empty);
      return;
    }
    const max = Math.max(...pages.map((page) => page.events), 1);
    pages.slice(0, 6).forEach((page, index) => {
      const row = document.createElement("div");
      row.className = "bar-row";

      const rank = document.createElement("span");
      rank.className = "bar-rank";
      rank.textContent = String(index + 1).padStart(2, "0");

      const name = document.createElement("span");
      name.className = "bar-page";
      name.textContent = page.page;
      name.title = page.page;

      const track = document.createElement("div");
      track.className = "bar-track";
      const fill = document.createElement("div");
      fill.className = "bar-fill";
      fill.style.width = `${Math.max((page.events / max) * 100, 3)}%`;
      track.appendChild(fill);

      const value = document.createElement("span");
      value.className = "bar-value";
      value.textContent = fmtInt(page.events);
      const share = document.createElement("span");
      share.className = "bar-share";
      share.textContent = totalEvents ? fmtPercent(page.events / totalEvents, 1) : "0%";
      value.appendChild(share);

      row.append(rank, name, track, value);
      container.appendChild(row);
    });
  }

  function renderStatusStrip(breakdown, totalEvents) {
    const strip = $("statusStrip");
    strip.replaceChildren();
    const groups = { "2xx": 0, "3xx": 0, "4xx": 0, "5xx": 0 };
    (breakdown || []).forEach((item) => {
      const group = `${Math.floor(Number(item.status) / 100)}xx`;
      if (group in groups) groups[group] += Number(item.events) || 0;
    });
    Object.entries(groups).forEach(([label, count]) => {
      const chip = document.createElement("span");
      chip.className = `status-chip${label === "4xx" || label === "5xx" ? " err" : ""}`;
      const name = document.createElement("span");
      name.textContent = label;
      const value = document.createElement("strong");
      value.textContent = totalEvents ? `${((count / totalEvents) * 100).toFixed(1)}%` : "0%";
      chip.append(name, value);
      strip.appendChild(chip);
    });
  }

  function renderFeed(events) {
    const body = $("feedBody");
    body.replaceChildren();
    if (!events || events.length === 0) {
      const row = document.createElement("tr");
      const cell = document.createElement("td");
      cell.colSpan = 5;
      cell.className = "empty";
      cell.textContent = "Waiting for events…";
      row.appendChild(cell);
      body.appendChild(row);
      return;
    }
    events.slice(0, 8).forEach((event) => {
      const row = document.createElement("tr");

      const time = document.createElement("td");
      time.textContent = new Date(event.ts_ms).toISOString().slice(11, 19);

      const page = document.createElement("td");
      page.className = "page-cell";
      page.textContent = event.page;

      const statusCell = document.createElement("td");
      const badge = document.createElement("span");
      badge.className = `badge${event.status >= 400 ? " err" : ""}`;
      badge.textContent = String(event.status);
      statusCell.appendChild(badge);

      const latency = document.createElement("td");
      latency.textContent = `${Math.round(Number(event.latency_ms) || 0)} ms`;

      const device = document.createElement("td");
      device.textContent = event.device || "—";

      row.append(time, page, statusCell, latency, device);
      body.appendChild(row);
    });
  }

  function renderCharts(data) {
    drawLineChart($("trafficChart"), data.series || [], "events", {
      color: COLORS.ember,
      fillTop: "rgba(242, 106, 46, 0.30)",
      fillBottom: "rgba(242, 106, 46, 0.01)",
      minMax: 5,
      percent: false,
    });
    drawLineChart(
      $("errorChart"),
      (data.series || []).map((point) => ({
        ...point,
        error_pct: (Number(point.error_rate) || 0) * 100,
      })),
      "error_pct",
      {
        color: COLORS.emberSoft,
        fillTop: "rgba(255, 179, 143, 0.26)",
        fillBottom: "rgba(255, 179, 143, 0.01)",
        minMax: 5,
        percent: true,
      },
    );
  }

  function render(data) {
    const windowSeconds = Number(data.window_seconds) || WINDOW_SECONDS;
    state.lastData = data;

    setText("clock", `${new Date(data.generated_at).toISOString().slice(11, 19)} UTC`);
    setText("epsValue", fmtRate(data.current_events_per_second));
    setText("epsMeta", `Peak ${fmtInt(data.peak_events_per_second)}/s · avg ${fmtRate(data.events_per_second_avg)}/s`);

    const errorRateNode = $("errorRateValue");
    errorRateNode.textContent = fmtPercent(data.error_rate);
    errorRateNode.classList.toggle("alert", Number(data.error_rate) >= 0.05);
    setText("errorRateMeta", `${fmtInt(data.window_errors)} errors / ${fmtInt(data.window_events)} requests`);

    setText("windowEventsValue", fmtInt(data.window_events));
    setText("windowEventsMeta", `Last ${windowSeconds}s · ${fmtInt(data.total_events)} total`);

    setText("latencyValue", `${Math.round(Number(data.latency_p95_ms) || 0)} ms`);
    setText("latencyMeta", `Avg ${Math.round(Number(data.latency_avg_ms) || 0)} ms · simulated latency`);

    setText("trafficWindow", `Last ${windowSeconds}s`);
    setText("windowEventsFoot", fmtInt(data.window_events));
    setText("peakEpsFoot", fmtInt(data.peak_events_per_second));
    setText("avgEpsFoot", fmtRate(data.events_per_second_avg));

    const errorBadge = $("errorRateBadge");
    errorBadge.textContent = fmtPercent(data.error_rate);
    errorBadge.classList.toggle("alert", Number(data.error_rate) >= 0.05);

    setText("topPagesWindow", `Last ${windowSeconds}s`);
    renderTopPages(data.top_pages, data.window_events);
    renderStatusStrip(data.status_breakdown, data.window_events);
    renderFeed(data.recent_events);
    renderCharts(data);

    if (data.started_at) {
      const started = new Date(data.started_at).toISOString().slice(11, 19);
      setText("runInfo", `Collecting since ${started} UTC · ${fmtInt(data.total_events)} events consumed`);
    }
  }

  function setLive(isLive) {
    const pill = $("livePill");
    pill.classList.toggle("offline", !isLive);
    setText("liveLabel", isLive ? "Live" : "Reconnecting");
  }

  async function poll() {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 4000);
    try {
      const response = await fetch(`/api/metrics?window=${WINDOW_SECONDS}`, {
        cache: "no-store",
        signal: controller.signal,
      });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      const data = await response.json();
      state.failures = 0;
      setLive(true);
      render(data);
    } catch (error) {
      state.failures += 1;
      setLive(false);
    } finally {
      clearTimeout(timeout);
      window.clearTimeout(state.timer);
      state.timer = window.setTimeout(poll, REFRESH_MS);
    }
  }

  window.addEventListener("resize", () => {
    if (state.resizeFrame) window.cancelAnimationFrame(state.resizeFrame);
    state.resizeFrame = window.requestAnimationFrame(() => {
      if (state.lastData) renderCharts(state.lastData);
    });
  });

  poll();
})();
