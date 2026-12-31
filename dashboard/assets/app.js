(function () {
  "use strict";

  var SVG_NS = "http://www.w3.org/2000/svg";
  var PAYLOAD = null;
  var ACTIVE_TAB = "overview";
  var VIEWED_SNAP_KEY = null;
  var LAST_TRIGGER_EL = null;

  var FILTERS = {
    overview: { from: "", to: "", route: "ALL", airline: "ALL" },
    cashflow: { from: "", to: "", method: "ALL" },
    payment: { from: "", to: "", method: "ALL" },
    operations: { from: "", to: "", route: "ALL", airline: "ALL", outcome: "ALL" },
    health: { run_id: "ALL", status: "ALL", severity: "ALL" }
  };

  function toBig(val) {
    if (val === null || val === undefined || val === "") return 0n;
    return BigInt(String(val));
  }

  function formatUsdCents(centsVal) {
    var c = typeof centsVal === "bigint" ? centsVal : toBig(centsVal);
    var neg = c < 0n;
    var abs = neg ? -c : c;
    var dollars = abs / 100n;
    var rem = abs % 100n;
    var dStr = dollars.toString().replace(/\B(?=(\d{3})+(?!\d))/g, ",");
    var rStr = rem.toString().padStart(2, "0");
    return (neg ? "-$" : "$") + dStr + "." + rStr;
  }

  function formatPct(numVal, denVal) {
    var n = typeof numVal === "bigint" ? numVal : toBig(numVal);
    var d = typeof denVal === "bigint" ? denVal : toBig(denVal);
    if (d === 0n) return "\u2014";
    var neg = (n < 0n) !== (d < 0n);
    var an = n < 0n ? -n : n;
    var ad = d < 0n ? -d : d;
    // Half-up rounding to 2 decimal places: (an * 10000 + ad / 2) / ad
    var scaled = (an * 10000n + (ad / 2n)) / ad;
    var whole = scaled / 100n;
    var frac = (scaled % 100n).toString().padStart(2, "0");
    return (neg ? "-" : "") + whole.toString() + "." + frac + "%";
  }

  function formatHours(secVal, countVal) {
    var s = typeof secVal === "bigint" ? secVal : toBig(secVal);
    var cnt = typeof countVal === "bigint" ? countVal : toBig(countVal);
    if (cnt === 0n) return "\u2014";
    var den = cnt * 3600n;
    var scaled = (s * 100n + (den / 2n)) / den;
    var whole = scaled / 100n;
    var frac = (scaled % 100n).toString().padStart(2, "0");
    return whole.toString() + "." + frac + " hrs";
  }

  function formatInt(val) {
    var n = typeof val === "bigint" ? val : toBig(val);
    var neg = n < 0n;
    var abs = neg ? -n : n;
    return (neg ? "-" : "") + abs.toString().replace(/\B(?=(\d{3})+(?!\d))/g, ",");
  }

  function el(tag, attrs, children) {
    var node = document.createElement(tag);
    if (attrs) {
      Object.keys(attrs).forEach(function (k) {
        var v = attrs[k];
        if (v === null || v === undefined || v === false) return;
        if (k === "className") node.className = v;
        else if (k === "text") node.textContent = String(v);
        else if (k.indexOf("on") === 0 && typeof v === "function") {
          node.addEventListener(k.slice(2).toLowerCase(), v);
        } else {
          node.setAttribute(k, v === true ? "" : String(v));
        }
      });
    }
    if (children) {
      (Array.isArray(children) ? children : [children]).forEach(function (c) {
        if (c === null || c === undefined) return;
        if (typeof c === "string" || typeof c === "number") {
          node.appendChild(document.createTextNode(String(c)));
        } else {
          node.appendChild(c);
        }
      });
    }
    return node;
  }

  function svgEl(tag, attrs, children) {
    var node = document.createElementNS(SVG_NS, tag);
    if (attrs) {
      Object.keys(attrs).forEach(function (k) {
        var v = attrs[k];
        if (v === null || v === undefined) return;
        if (k === "text") node.textContent = String(v);
        else if (k.indexOf("on") === 0 && typeof v === "function") {
          node.addEventListener(k.slice(2).toLowerCase(), v);
        } else {
          node.setAttribute(k, String(v));
        }
      });
    }
    if (children) {
      (Array.isArray(children) ? children : [children]).forEach(function (c) {
        if (c) node.appendChild(c);
      });
    }
    return node;
  }

  function clearNode(node) {
    while (node.firstChild) node.removeChild(node.firstChild);
  }

  function expandCalendarDays(days) {
    if (!days.length) return [];
    var sorted = days.slice().sort();
    var start = new Date(sorted[0] + "T00:00:00Z");
    var end = new Date(sorted[sorted.length - 1] + "T00:00:00Z");
    var out = [];
    var guard = 0;
    while (start <= end && guard < 120) {
      out.push(start.toISOString().slice(0, 10));
      start.setUTCDate(start.getUTCDate() + 1);
      guard += 1;
    }
    return out;
  }

  function uniqSorted(arr) {
    var seen = {};
    arr.forEach(function (v) { if (v) seen[v] = true; });
    return Object.keys(seen).sort();
  }

  function getSnap() {
    if (!PAYLOAD || !PAYLOAD.snapshots) return null;
    return PAYLOAD.snapshots[VIEWED_SNAP_KEY] || null;
  }

  function openDrill(title, contentNodes, triggerEl) {
    LAST_TRIGGER_EL = triggerEl || document.activeElement;
    var titleEl = document.getElementById("drill-title");
    var bodyEl = document.getElementById("drill-body");
    var backdrop = document.getElementById("drill-backdrop");
    titleEl.textContent = title;
    clearNode(bodyEl);
    (Array.isArray(contentNodes) ? contentNodes : [contentNodes]).forEach(function (n) {
      if (n) bodyEl.appendChild(n);
    });
    backdrop.hidden = false;
    document.getElementById("drill-close-btn").focus();
  }

  function closeDrill() {
    var backdrop = document.getElementById("drill-backdrop");
    if (backdrop.hidden) return;
    backdrop.hidden = true;
    if (LAST_TRIGGER_EL && typeof LAST_TRIGGER_EL.focus === "function") {
      LAST_TRIGGER_EL.focus();
    }
  }

  function showUnavailable(reason) {
    var banner = document.getElementById("unavailable-banner");
    clearNode(banner);
    banner.appendChild(el("strong", { text: "Snapshot unavailable. " }));
    banner.appendChild(document.createTextNode(reason + " Regenerate with: "));
    banner.appendChild(el("code", { text: "uv run travel-dwh report --dataset golden" }));
    banner.hidden = false;
    ["panel-overview", "panel-payments", "panel-operations", "panel-health"].forEach(function (id) {
      var p = document.getElementById(id);
      clearNode(p);
      p.appendChild(el("div", { className: "empty-state", text: "Snapshot unavailable — KPI figures disabled until a valid payload is regenerated." }));
    });
  }

  function initFiltersForSnap(snap, preserve) {
    var cohortDates = uniqSorted(snap.mart_booking_cohort_daily.map(function (r) { return r.booking_date_utc; }));
    var cashDates = uniqSorted(snap.mart_cashflow_daily.map(function (r) { return r.transaction_date_utc; }));
    var payDates = uniqSorted(snap.mart_payment_daily.map(function (r) { return r.attempt_date_utc; }));
    var fltDates = uniqSorted(snap.mart_flight_daily.map(function (r) { return r.flight_date_local; }));

    function setRange(fObj, dates) {
      var minD = dates.length ? dates[0] : "";
      var maxD = dates.length ? dates[dates.length - 1] : "";
      if (!preserve || !fObj.from || !fObj.to) {
        fObj.from = minD;
        fObj.to = maxD;
        return true;
      }
      if (maxD && fObj.from > maxD || minD && fObj.to < minD) {
        return false;
      }
      return true;
    }

    var ok1 = setRange(FILTERS.overview, cohortDates);
    var ok2 = setRange(FILTERS.cashflow, cashDates);
    var ok3 = setRange(FILTERS.payment, payDates);
    var ok4 = setRange(FILTERS.operations, fltDates);

    var overlapBanner = document.getElementById("overlap-banner");
    if (preserve && !(ok1 && ok2 && ok3 && ok4)) {
      overlapBanner.textContent = "Notice: Active date filter range does not overlap all panels in snapshot " + VIEWED_SNAP_KEY + ". Use Reset to view full coverage.";
      overlapBanner.hidden = false;
    } else {
      overlapBanner.hidden = true;
    }
  }

  function renderHeader() {
    var snap = getSnap();
    if (!snap) return;
    document.getElementById("badge-mode").textContent = "mode: " + (PAYLOAD.mode || "\u2014");
    document.getElementById("badge-flight-source").textContent = "flights: " + (PAYLOAD.flight_source || "\u2014");
    document.getElementById("meta-dataset").textContent = PAYLOAD.dataset_id || "\u2014";
    document.getElementById("meta-cutoff").textContent = snap.cutoff_utc || "\u2014";
    document.getElementById("meta-viewed").textContent = (snap.release_id || "\u2014") + " (" + VIEWED_SNAP_KEY + ")";
    document.getElementById("meta-active").textContent = PAYLOAD.active_release_id || "\u2014";
    document.getElementById("meta-exported").textContent = PAYLOAD.exported_at_utc || "\u2014";
    document.getElementById("meta-digest").textContent = (snap.business_digest || "\u2014").slice(0, 16) + "...";

    var toggleWrap = document.getElementById("snapshot-toggle-wrap");
    var hasAB = Boolean(PAYLOAD.snapshots && PAYLOAD.snapshots.A && PAYLOAD.snapshots.B);
    toggleWrap.hidden = !hasAB;
    if (hasAB) {
      document.getElementById("btn-snap-A").setAttribute("aria-pressed", String(VIEWED_SNAP_KEY === "A"));
      document.getElementById("btn-snap-B").setAttribute("aria-pressed", String(VIEWED_SNAP_KEY === "B"));
    }

    // Separate persistent incident overlay (NEVER hidden when toggling A/B!)
    var inc = PAYLOAD.health && PAYLOAD.health.latest_c_incident;
    var incBanner = document.getElementById("incident-banner");
    if (inc) {
      clearNode(incBanner);
      incBanner.appendChild(el("strong", { text: "Latest Attempted Run Rejected (" + (inc.batch_id || "batch") + " · " + (inc.check_id || "GATE") + " " + (inc.reason_code || "FAILED") + "): " }));
      incBanner.appendChild(document.createTextNode((inc.error_summary || "Validation gate blocked promotion.") + " Active validated release remains " + (inc.active_release_preserved || PAYLOAD.active_release_id || "\u2014") + ". "));
      var openBtn = el("button", {
        type: "button",
        className: "btn btn-sm",
        text: "Inspect in Pipeline Health",
        onClick: function () { activateTab("health"); }
      });
      incBanner.appendChild(openBtn);
      incBanner.hidden = false;
    } else {
      incBanner.hidden = true;
    }

    var sampBanner = document.getElementById("sample-banner");
    if (snap.sampled_drill) {
      sampBanner.textContent = "Bounded large-volume snapshot: all KPI tiles reflect complete SQL marts; transaction drill drawers display the first " + snap.drill_sample_limit + " stable primary-key examples out of " + formatInt(snap.total_booking_population) + " bookings.";
      sampBanner.hidden = false;
    } else {
      sampBanner.hidden = true;
    }
  }

  function makeKpiCard(cfg) {
    var valCls = "kpi-value" + (cfg.tone === "pos" ? " val-pos" : (cfg.tone === "neg" ? " val-neg" : ""));
    var details = el("details", { className: "kpi-meta" }, [
      el("summary", { text: cfg.source + " · Formula & SQL" }),
      el("div", { text: "Formula: " + cfg.formula }),
      cfg.sql ? el("pre", { className: "sql-box", text: cfg.sql }) : null
    ]);
    return el("article", { className: "card kpi-card", "data-kpi": cfg.code }, [
      el("div", { className: "kpi-label" }, [
        el("span", { text: cfg.title }),
        el("span", { className: "kpi-code", text: cfg.code })
      ]),
      el("div", { className: valCls, text: cfg.value }),
      el("div", { className: "kpi-sub", text: cfg.sub || "" }),
      details
    ]);
  }

  function makeTable(headers, rows, numericCols) {
    var numSet = {};
    (numericCols || []).forEach(function (i) { numSet[i] = true; });
    var thead = el("thead", null, el("tr", null, headers.map(function (h, i) {
      return el("th", { className: numSet[i] ? "num" : "", text: h });
    })));
    var tbody = el("tbody", null, rows.map(function (r) {
      return el("tr", null, r.map(function (cell, i) {
        var td = el("td", { className: numSet[i] ? "num" : "" });
        if (cell && typeof cell === "object" && cell.nodeType) td.appendChild(cell);
        else td.textContent = cell === null || cell === undefined ? "\u2014" : String(cell);
        return td;
      }));
    }));
    return el("div", { className: "table-scroll" }, el("table", null, [thead, tbody]));
  }

  function makeHorizontalBarSvg(items, labelFn, valueFn, formatFn, onSelect, ariaLabel) {
    var rowH = 30;
    var padTop = 10;
    var leftW = 135;
    var rightW = 95;
    var barMaxW = 340;
    var totalW = leftW + barMaxW + rightW;
    var totalH = Math.max(60, padTop + items.length * rowH + 10);
    var maxV = 1n;
    items.forEach(function (it) {
      var v = valueFn(it);
      if (v > maxV) maxV = v;
    });
    var svg = svgEl("svg", {
      class: "chart-svg",
      viewBox: "0 0 " + totalW + " " + totalH,
      role: "img",
      "aria-label": ariaLabel
    });
    items.forEach(function (it, idx) {
      var y = padTop + idx * rowH;
      var v = valueFn(it);
      var w = Number((v * BigInt(barMaxW)) / maxV);
      if (v > 0n && w < 4) w = 4;
      var g = svgEl("g", { style: onSelect ? "cursor:pointer;" : "" });
      if (onSelect) {
        g.addEventListener("click", function () { onSelect(it); });
      }
      g.appendChild(svgEl("text", { x: leftW - 8, y: y + 17, "text-anchor": "end", fill: "#0f243d", "font-size": "12", "font-weight": "600", text: labelFn(it) }));
      g.appendChild(svgEl("rect", { x: leftW, y: y + 4, width: barMaxW, height: 18, rx: 3, fill: "#eef3f9" }));
      g.appendChild(svgEl("rect", { x: leftW, y: y + 4, width: w, height: 18, rx: 3, fill: "#0d7a6f" }));
      g.appendChild(svgEl("text", { x: leftW + barMaxW + 8, y: y + 17, fill: "#0f243d", "font-size": "12", "font-weight": "700", text: formatFn(it) }));
      svg.appendChild(g);
    });
    return svg;
  }

  function makeSignedCashSvg(rows, onSelect) {
    var width = 620;
    var height = 220;
    var padL = 68;
    var padR = 20;
    var padT = 22;
    var padB = 46;
    var plotW = width - padL - padR;
    var plotH = height - padT - padB;

    var maxAbs = 100n;
    rows.forEach(function (r) {
      var v = toBig(r.net_flow_cents);
      var av = v < 0n ? -v : v;
      if (av > maxAbs) maxAbs = av;
    });
    var zeroY = padT + plotH / 2;

    var svg = svgEl("svg", {
      class: "chart-svg",
      viewBox: "0 0 " + width + " " + height,
      role: "img",
      "aria-label": "K03 Daily Signed Net Cash Flow bar chart with explicit zero baseline"
    });
    // Zero line
    svg.appendChild(svgEl("line", { x1: padL, y1: zeroY, x2: width - padR, y2: zeroY, stroke: "#0f243d", "stroke-width": "1.5" }));
    svg.appendChild(svgEl("text", { x: padL - 6, y: zeroY + 4, "text-anchor": "end", fill: "#475569", "font-size": "11", text: "$0" }));
    svg.appendChild(svgEl("text", { x: padL - 6, y: padT + 8, "text-anchor": "end", fill: "#0d7a6f", "font-size": "10", text: "+" + formatUsdCents(maxAbs) }));
    svg.appendChild(svgEl("text", { x: padL - 6, y: padT + plotH, "text-anchor": "end", fill: "#b91c1c", "font-size": "10", text: "-" + formatUsdCents(maxAbs) }));

    var step = plotW / Math.max(1, rows.length);
    var barW = Math.max(8, Math.min(44, step * 0.65));

    rows.forEach(function (r, idx) {
      var v = toBig(r.net_flow_cents);
      var av = v < 0n ? -v : v;
      var barH = Number((av * BigInt(Math.floor(plotH / 2 - 4))) / maxAbs);
      if (av > 0n && barH < 3) barH = 3;
      var x = padL + idx * step + (step - barW) / 2;
      var y = v >= 0n ? zeroY - barH : zeroY;
      var fill = v >= 0n ? "#0d7a6f" : "#b91c1c";

      var g = svgEl("g", { style: "cursor:pointer;" });
      g.addEventListener("click", function () { onSelect(r); });
      g.appendChild(svgEl("rect", { x: x, y: y, width: barW, height: barH, rx: 2, fill: fill }));
      if (rows.length <= 16 || idx % Math.ceil(rows.length / 10) === 0) {
        g.appendChild(svgEl("text", { x: x + barW / 2, y: height - 18, "text-anchor": "middle", fill: "#475569", "font-size": "10", text: r.transaction_date_utc.slice(5) }));
      }
      if (r.transaction_date_utc === "2025-01-10" && v < 0n) {
        g.appendChild(svgEl("text", { x: x + barW / 2, y: y + barH + 13, "text-anchor": "middle", fill: "#b91c1c", "font-size": "10", "font-weight": "700", text: formatUsdCents(v) }));
      }
      svg.appendChild(g);
    });
    return svg;
  }

  function makeCohortSeriesSvg(seriesRows, onSelectDay) {
    var width = 620;
    var height = 210;
    var padL = 68;
    var padR = 20;
    var padT = 20;
    var padB = 42;
    var plotW = width - padL - padR;
    var plotH = height - padT - padB;
    var maxV = 100n;
    seriesRows.forEach(function (r) {
      if (r.paid_cents > maxV) maxV = r.paid_cents;
      if (r.net_cents > maxV) maxV = r.net_cents;
    });
    var svg = svgEl("svg", {
      class: "chart-svg",
      viewBox: "0 0 " + width + " " + height,
      role: "img",
      "aria-label": "Daily booking cohort Paid vs Net Collected chart"
    });
    svg.appendChild(svgEl("line", { x1: padL, y1: padT + plotH, x2: width - padR, y2: padT + plotH, stroke: "#94a3b8", "stroke-width": "1" }));
    svg.appendChild(svgEl("text", { x: padL - 6, y: padT + 8, "text-anchor": "end", fill: "#475569", "font-size": "10", text: formatUsdCents(maxV) }));
    svg.appendChild(svgEl("text", { x: padL - 6, y: padT + plotH, "text-anchor": "end", fill: "#475569", "font-size": "10", text: "$0" }));

    var step = plotW / Math.max(1, seriesRows.length);
    var paidPts = [];
    var netPts = [];
    seriesRows.forEach(function (r, idx) {
      var cx = padL + idx * step + step / 2;
      var py = padT + plotH - Number((r.paid_cents * BigInt(plotH)) / maxV);
      var ny = padT + plotH - Number((r.net_cents * BigInt(plotH)) / maxV);
      paidPts.push(cx.toFixed(1) + "," + py.toFixed(1));
      netPts.push(cx.toFixed(1) + "," + ny.toFixed(1));
    });
    if (paidPts.length > 1) {
      svg.appendChild(svgEl("polyline", { points: paidPts.join(" "), fill: "none", stroke: "#1d4ed8", "stroke-width": "2.5" }));
      svg.appendChild(svgEl("polyline", { points: netPts.join(" "), fill: "none", stroke: "#0d7a6f", "stroke-width": "2.5", "stroke-dasharray": "5 3" }));
    }
    seriesRows.forEach(function (r, idx) {
      var cx = padL + idx * step + step / 2;
      var py = padT + plotH - Number((r.paid_cents * BigInt(plotH)) / maxV);
      var ny = padT + plotH - Number((r.net_cents * BigInt(plotH)) / maxV);
      var g = svgEl("g", { style: "cursor:pointer;" });
      g.addEventListener("click", function () { onSelectDay(r.day); });
      g.appendChild(svgEl("circle", { cx: cx, cy: py, r: 4.5, fill: "#1d4ed8" }));
      g.appendChild(svgEl("circle", { cx: cx, cy: ny, r: 4.5, fill: "#0d7a6f" }));
      if (seriesRows.length <= 14 || idx % Math.ceil(seriesRows.length / 8) === 0) {
        g.appendChild(svgEl("text", { x: cx, y: height - 16, "text-anchor": "middle", fill: "#475569", "font-size": "10", text: r.day.slice(5) }));
      }
      svg.appendChild(g);
    });
    return svg;
  }

  function openBookingDrill(snap, title, bookingIds, triggerEl, filterWindow) {
    var idSet = {};
    bookingIds.forEach(function (id) { idSet[id] = true; });
    var bookings = (snap.drill_bookings || []).filter(function (b) { return idSet[b.booking_id]; });
    var payments = (snap.drill_payments || []).filter(function (p) { return idSet[p.booking_id]; });
    var payIds = {};
    payments.forEach(function (p) { payIds[p.payment_id] = true; });
    var refunds = (snap.drill_refunds || []).filter(function (r) { return payIds[r.payment_id]; });
    var events = (snap.drill_events || []).filter(function (e) { return idSet[e.booking_id]; });

    var nodes = [];
    if (!bookings.length) {
      nodes.push(el("div", { className: "empty-state", text: snap.sampled_drill ? "Selected booking is outside the bounded 20-row embedded sample. Inspect full detail via CLI / DuckDB." : "No matching booking rows." }));
      openDrill(title, nodes, triggerEl);
      return;
    }

    nodes.push(el("h3", { text: "Bookings (" + bookings.length + ")" }));
    nodes.push(makeTable(
      ["Booking", "Customer (Tier)", "Route", "Booked (UTC)", "Receipt (UTC)", "Paid", "Refund", "Net", "Status"],
      bookings.map(function (b) {
        return [
          el("span", { className: "mono", text: b.booking_id }),
          b.customer_id + " (" + b.tier_at_booking + ")",
          b.origin + "\u2192" + b.destination + " (" + b.airline_code + ")",
          b.booked_at_utc,
          b.received_at_utc || "\u2014",
          formatUsdCents(b.paid_cents),
          formatUsdCents(b.refund_cents),
          formatUsdCents(b.net_cents),
          b.last_event_type
        ];
      }),
      [5, 6, 7]
    ));

    nodes.push(el("h3", { text: "Payment Attempts (" + payments.length + ")" }));
    nodes.push(makeTable(
      ["Payment", "Booking", "Method", "Status", "Attempted (UTC)", "Receipt (UTC)", "Requested", "Captured", "Scope"],
      payments.map(function (p) {
        var outFlag = filterWindow && (p.attempt_date_utc < filterWindow.from || p.attempt_date_utc > filterWindow.to);
        return [
          el("span", { className: "mono", text: p.payment_id }),
          el("span", { className: "mono", text: p.booking_id }),
          p.method,
          el("span", { className: "badge " + (p.status === "SUCCEEDED" ? "badge-pass" : "badge-fail"), text: p.status }),
          p.attempted_at_utc,
          p.received_at_utc || "\u2014",
          formatUsdCents(p.requested_cents),
          formatUsdCents(p.captured_cents),
          outFlag ? el("span", { className: "badge badge-warn", text: "outside-filter" }) : "in-window"
        ];
      }),
      [6, 7]
    ));

    nodes.push(el("h3", { text: "Refund Requests (" + refunds.length + ")" }));
    nodes.push(makeTable(
      ["Refund", "Payment", "Status", "Requested (UTC)", "Resolved (UTC)", "Receipt (UTC)", "Requested", "Effective", "Scope"],
      refunds.map(function (r) {
        var outFlag = filterWindow && (r.resolution_date_utc < filterWindow.from || r.resolution_date_utc > filterWindow.to);
        return [
          el("span", { className: "mono", text: r.refund_id }),
          el("span", { className: "mono", text: r.payment_id }),
          el("span", { className: "badge " + (r.status === "SUCCEEDED" ? "badge-pass" : "badge-muted"), text: r.status }),
          r.requested_at_utc,
          r.resolved_at_utc,
          r.received_at_utc || "\u2014",
          formatUsdCents(r.amount_cents),
          formatUsdCents(r.effective_refund_cents),
          outFlag ? el("span", { className: "badge badge-warn", text: "outside-filter" }) : "in-window"
        ];
      }),
      [6, 7]
    ));

    if (events.length) {
      nodes.push(el("h3", { text: "Booking Status Timeline (" + events.length + ")" }));
      nodes.push(makeTable(
        ["Event", "Booking", "Seq", "Type", "Occurred (UTC)"],
        events.map(function (e) {
          return [el("span", { className: "mono", text: e.event_id }), e.booking_id, e.sequence_no, e.event_type, e.occurred_at_utc];
        }),
        [2]
      ));
    }

    openDrill(title, nodes, triggerEl);
  }

  function renderOverview() {
    var panel = document.getElementById("panel-overview");
    clearNode(panel);
    var snap = getSnap();
    if (!snap) return;

    var f = FILTERS.overview;
    var allRoutes = uniqSorted(snap.mart_booking_cohort_daily.map(function (r) { return r.origin + "\u2192" + r.destination; }));
    var allAirlines = uniqSorted(snap.mart_booking_cohort_daily.map(function (r) { return r.airline_code; }));

    panel.appendChild(el("h2", { className: "lead-question", text: "Overview \u00b7 Why did net collected change?" }));

    var filterBar = el("div", { className: "filter-bar" }, [
      el("div", { className: "filter-group" }, [
        el("label", { for: "ov-from", text: "Booking UTC From" }),
        el("input", { id: "ov-from", type: "date", value: f.from, onChange: function (e) { f.from = e.target.value; renderOverview(); } })
      ]),
      el("div", { className: "filter-group" }, [
        el("label", { for: "ov-to", text: "Booking UTC To" }),
        el("input", { id: "ov-to", type: "date", value: f.to, onChange: function (e) { f.to = e.target.value; renderOverview(); } })
      ]),
      el("div", { className: "filter-group" }, [
        el("label", { for: "ov-route", text: "Directed Route" }),
        el("select", { id: "ov-route", onChange: function (e) { f.route = e.target.value; renderOverview(); } }, [
          el("option", { value: "ALL", text: "All routes", selected: f.route === "ALL" })
        ].concat(allRoutes.map(function (rt) {
          return el("option", { value: rt, text: rt, selected: f.route === rt });
        })))
      ]),
      el("div", { className: "filter-group" }, [
        el("label", { for: "ov-airline", text: "Carrier" }),
        el("select", { id: "ov-airline", onChange: function (e) { f.airline = e.target.value; renderOverview(); } }, [
          el("option", { value: "ALL", text: "All carriers", selected: f.airline === "ALL" })
        ].concat(allAirlines.map(function (al) {
          return el("option", { value: al, text: al, selected: f.airline === al });
        })))
      ]),
      el("button", {
        type: "button",
        className: "btn",
        id: "btn-reset-overview",
        text: "Reset",
        onClick: function () {
          f.route = "ALL";
          f.airline = "ALL";
          initFiltersForSnap(snap, false);
          renderOverview();
        }
      })
    ]);
    panel.appendChild(filterBar);

    var filtered = snap.mart_booking_cohort_daily.filter(function (r) {
      if (f.from && r.booking_date_utc < f.from) return false;
      if (f.to && r.booking_date_utc > f.to) return false;
      if (f.route !== "ALL" && (r.origin + "\u2192" + r.destination) !== f.route) return false;
      if (f.airline !== "ALL" && r.airline_code !== f.airline) return false;
      return true;
    });

    if (!filtered.length) {
      panel.appendChild(el("div", { className: "empty-state", id: "ov-empty" }, [
        el("p", { text: "No records for these filters." }),
        el("button", {
          type: "button",
          className: "btn btn-primary",
          text: "Reset Filters",
          onClick: function () {
            f.route = "ALL";
            f.airline = "ALL";
            initFiltersForSnap(snap, false);
            renderOverview();
          }
        })
      ]));
      return;
    }

    var bookingCount = 0n, paidCount = 0n, paidCents = 0n, refundCents = 0n, netCents = 0n, refPaidCount = 0n;
    filtered.forEach(function (r) {
      bookingCount += toBig(r.booking_count);
      paidCount += toBig(r.paid_count);
      paidCents += toBig(r.paid_cents);
      refundCents += toBig(r.refund_cents);
      netCents += toBig(r.net_cents);
      refPaidCount += toBig(r.refunded_paid_count);
    });

    // K11 Repeat Customer Rate recomputed from filtered mart_refund_impact (or exact precomputed when bounded)!
    var k11Num = 0n, k11Den = 0n, k11Supported = true;
    var impactRows = snap.mart_refund_impact || [];
    if (snap.k11_exact_all_period && snap.k11_truncated) {
      var isFull = f.route === "ALL" && f.airline === "ALL" &&
        (!f.from || f.from === snap.calendar_bounds.booking_min) &&
        (!f.to || f.to === snap.calendar_bounds.booking_max);
      if (isFull) {
        k11Num = toBig(snap.k11_exact_all_period.repeat_customers);
        k11Den = toBig(snap.k11_exact_all_period.paying_customers);
      } else {
        k11Supported = false;
      }
    } else {
      var custCounts = {};
      impactRows.forEach(function (r) {
        if (f.from && r.booking_date_utc < f.from) return;
        if (f.to && r.booking_date_utc > f.to) return;
        if (f.route !== "ALL" && (r.origin + "\u2192" + r.destination) !== f.route) return;
        if (f.airline !== "ALL" && r.airline_code !== f.airline) return;
        custCounts[r.customer_id] = (custCounts[r.customer_id] || 0) + 1;
      });
      Object.keys(custCounts).forEach(function (cid) {
        k11Den += 1n;
        if (custCounts[cid] >= 2) k11Num += 1n;
      });
    }

    var sqls = PAYLOAD.sql_excerpts || {};
    var kpiGrid = el("div", { className: "kpi-grid" }, [
      makeKpiCard({
        code: "K01", title: "Paid Booking Value", value: formatUsdCents(paidCents),
        sub: formatInt(paidCount) + " paid bookings", source: "mart_booking_cohort_daily",
        formula: "SUM(paid_cents) over booking UTC cohort", sql: sqls.mart_booking_cohort_daily, tone: "pos"
      }),
      makeKpiCard({
        code: "K01-K02", title: "Cohort Refunds", value: formatUsdCents(refundCents),
        sub: formatInt(refPaidCount) + " refunded paid bookings", source: "mart_booking_cohort_daily",
        formula: "SUM(refund_cents) resolved through cutoff", sql: sqls.int_booking_economics
      }),
      makeKpiCard({
        code: "K02", title: "Net Collected by Cohort", value: formatUsdCents(netCents),
        sub: "Cohort sales minus cumulative refunds", source: "mart_booking_cohort_daily",
        formula: "SUM(paid_cents) - SUM(refund_cents)", sql: sqls.mart_booking_cohort_daily, tone: netCents < 0n ? "neg" : "pos"
      }),
      makeKpiCard({
        code: "K05", title: "Booking Conversion", value: formatPct(paidCount, bookingCount),
        sub: formatInt(paidCount) + " / " + formatInt(bookingCount) + " created", source: "mart_booking_cohort_daily",
        formula: "SUM(paid_count) / SUM(booking_count)"
      }),
      makeKpiCard({
        code: "K06", title: "Refund Incidence (Cohort)", value: formatPct(refPaidCount, paidCount),
        sub: formatInt(refPaidCount) + " / " + formatInt(paidCount) + " ever-paid", source: "mart_booking_cohort_daily",
        formula: "SUM(refunded_paid_count) / SUM(paid_count)"
      }),
      makeKpiCard({
        code: "K07", title: "Refund Amount Ratio", value: formatPct(refundCents, paidCents),
        sub: formatUsdCents(refundCents) + " / " + formatUsdCents(paidCents), source: "mart_booking_cohort_daily",
        formula: "SUM(refund_cents) / SUM(paid_cents)"
      }),
      makeKpiCard({
        code: "K11", title: "Repeat Customer Rate",
        value: k11Supported ? formatPct(k11Num, k11Den) : "CLI required",
        sub: k11Supported ? (formatInt(k11Num) + " / " + formatInt(k11Den) + " paying customers") : "Recompute filtered distinct customers via CLI",
        source: "mart_refund_impact", formula: "COUNT(customers >= 2 paid bookings) / COUNT(paying customers)"
      })
    ]);
    panel.appendChild(kpiGrid);

    // Daily cohort series (zero-filled across selected span)
    var dayMap = {};
    filtered.forEach(function (r) {
      var cur = dayMap[r.booking_date_utc] || { booking_count: 0n, paid_count: 0n, paid_cents: 0n, refund_cents: 0n, net_cents: 0n };
      cur.booking_count += toBig(r.booking_count);
      cur.paid_count += toBig(r.paid_count);
      cur.paid_cents += toBig(r.paid_cents);
      cur.refund_cents += toBig(r.refund_cents);
      cur.net_cents += toBig(r.net_cents);
      dayMap[r.booking_date_utc] = cur;
    });
    var calDays = expandCalendarDays(Object.keys(dayMap));
    var seriesRows = calDays.map(function (d) {
      var m = dayMap[d] || { booking_count: 0n, paid_count: 0n, paid_cents: 0n, refund_cents: 0n, net_cents: 0n };
      return { day: d, booking_count: m.booking_count, paid_count: m.paid_count, paid_cents: m.paid_cents, refund_cents: m.refund_cents, net_cents: m.net_cents };
    });

    // K12 Top Routes
    var routeTotals = {};
    filtered.forEach(function (r) {
      var key = r.origin + "\u2192" + r.destination;
      var cur = routeTotals[key] || { key: key, origin: r.origin, destination: r.destination, paid_cents: 0n, net_cents: 0n, booking_count: 0n };
      cur.paid_cents += toBig(r.paid_cents);
      cur.net_cents += toBig(r.net_cents);
      cur.booking_count += toBig(r.booking_count);
      routeTotals[key] = cur;
    });
    var topRoutes = Object.keys(routeTotals).map(function (k) { return routeTotals[k]; }).sort(function (a, b) {
      if (a.paid_cents !== b.paid_cents) return b.paid_cents > a.paid_cents ? 1 : -1;
      if (a.origin !== b.origin) return a.origin < b.origin ? -1 : 1;
      return a.destination < b.destination ? -1 : 1;
    }).slice(0, 10);

    function drillForDay(dayStr, trig) {
      var bIds = (snap.drill_bookings || []).filter(function (b) {
        if (b.booking_date_utc !== dayStr) return false;
        if (f.route !== "ALL" && (b.origin + "\u2192" + b.destination) !== f.route) return false;
        if (f.airline !== "ALL" && b.airline_code !== f.airline) return false;
        return true;
      }).map(function (b) { return b.booking_id; });
      openBookingDrill(snap, "Cohort Day Drill \u00b7 " + dayStr + " (" + VIEWED_SNAP_KEY + ")", bIds, trig, null);
    }

    var twoCol = el("div", { className: "two-col" }, [
      el("div", { className: "card" }, [
        el("h3", { text: "Daily Booking Cohort (Paid vs Net)" }),
        el("p", { className: "section-note", text: "Solid blue = Paid (K01), dashed teal = Net (K02). Click a day point or table button to drill to bookings & receipts." }),
        el("div", { className: "chart-wrap" }, makeCohortSeriesSvg(seriesRows, function (d) { drillForDay(d, null); })),
        makeTable(
          ["Booking UTC", "Created", "Paid", "Paid Value", "Refunds", "Net", "Drill"],
          seriesRows.map(function (r) {
            return [
              r.day, formatInt(r.booking_count), formatInt(r.paid_count),
              formatUsdCents(r.paid_cents), formatUsdCents(r.refund_cents), formatUsdCents(r.net_cents),
              el("button", { type: "button", className: "btn btn-sm", text: "Inspect", onClick: function (ev) { drillForDay(r.day, ev.currentTarget); } })
            ];
          }),
          [1, 2, 3, 4, 5]
        )
      ]),
      el("div", { className: "card" }, [
        el("h3", { text: "K12 Top Directed Routes (" + topRoutes.length + " shown)" }),
        el("p", { className: "section-note", text: "Ranked by K01 Paid Booking Value descending (tie: origin, destination). Click a bar to filter." }),
        el("div", { className: "chart-wrap" }, makeHorizontalBarSvg(
          topRoutes,
          function (r) { return r.key; },
          function (r) { return r.paid_cents; },
          function (r) { return formatUsdCents(r.paid_cents); },
          function (r) { f.route = (f.route === r.key ? "ALL" : r.key); renderOverview(); },
          "K12 Top Directed Routes horizontal bar chart"
        )),
        makeTable(
          ["Directed Route", "Created", "K01 Paid", "K02 Net", "Filter"],
          topRoutes.map(function (r) {
            return [
              r.key, formatInt(r.booking_count), formatUsdCents(r.paid_cents), formatUsdCents(r.net_cents),
              el("button", {
                type: "button",
                className: "btn btn-sm",
                text: f.route === r.key ? "Clear" : "Filter",
                onClick: function () { f.route = (f.route === r.key ? "ALL" : r.key); renderOverview(); }
              })
            ];
          }),
          [1, 2, 3]
        )
      ])
    ]);
    panel.appendChild(twoCol);

    // A -> B comparison table when both A and B exist (golden story!)
    if (PAYLOAD.ab_comparison && PAYLOAD.ab_comparison.booking_deltas) {
      var cmp = PAYLOAD.ab_comparison;
      var card = el("div", { className: "card section-card" }, [
        el("h3", { text: "A \u2192 B Snapshot Change Table (Why Net Fell by " + formatUsdCents(cmp.net_delta_cents) + ")" }),
        el("p", { className: "section-note", text: "B receives late refund R3 (resolved 2025-01-10, received 2025-01-13) and P2 replay (0 new payment attempts). B1 net drops from $80.00 to $70.00; Jan 1 cohort drops from $280.00 to $270.00." }),
        makeTable(
          ["Booking", "Booking UTC", "Customer (Tier)", "A Net", "B Net", "Delta (B - A)", "Drill"],
          cmp.booking_deltas.map(function (d) {
            return [
              el("span", { className: "mono", text: d.booking_id }),
              d.booking_date_utc,
              d.customer_id + " (" + d.tier_at_booking + ")",
              formatUsdCents(d.a_net_cents),
              formatUsdCents(d.b_net_cents),
              el("span", { className: d.delta_cents < 0 ? "badge badge-fail" : "badge badge-muted", text: formatUsdCents(d.delta_cents) }),
              el("button", {
                type: "button",
                className: "btn btn-sm",
                text: "Trace " + d.booking_id,
                onClick: function (ev) { openBookingDrill(snap, "Booking Trace \u00b7 " + d.booking_id + " (" + VIEWED_SNAP_KEY + ")", [d.booking_id], ev.currentTarget, null); }
              })
            ];
          }),
          [3, 4, 5]
        )
      ]);
      panel.appendChild(card);
    }
  }

  function renderPayments() {
    var panel = document.getElementById("panel-payments");
    clearNode(panel);
    var snap = getSnap();
    if (!snap) return;

    var fc = FILTERS.cashflow;
    var fp = FILTERS.payment;
    var allMethods = uniqSorted(
      snap.mart_cashflow_daily.map(function (r) { return r.method; })
        .concat(snap.mart_payment_daily.map(function (r) { return r.method; }))
    );

    panel.appendChild(el("h2", { className: "lead-question", text: "Payments & Refunds \u00b7 Why is a day negative?" }));

    // Fan-out warning box (P2 bad LEFT JOIN $600 vs correct $500)
    if (snap.fanout_demo) {
      var fo = snap.fanout_demo;
      panel.appendChild(el("div", { className: "fanout-box" }, [
        el("strong", { text: "Why separate pre-aggregation matters (Fan-Out Audit): " }),
        document.createTextNode(
          "A naive booking \u2192 payment LEFT JOIN refund multiplies P2 ($100.00) across R1 and R3, inflating total capture to " +
          formatUsdCents(fo.bad_left_join_capture_cents) + " (+" + formatUsdCents(fo.inflation_cents) + " error). " +
          "Pre-aggregating captures and refunds independently by booking_id yields the exact " +
          formatUsdCents(fo.correct_capture_cents) + " capture and " + formatUsdCents(fo.correct_net_cents) + " net."
        ),
        PAYLOAD.sql_excerpts && PAYLOAD.sql_excerpts.fanout_demo ? el("details", { className: "kpi-meta" }, [
          el("summary", { text: "Inspect isolated warehouse/analyses/fanout_demo.sql (never used in production KPIs)" }),
          el("pre", { className: "sql-box", text: PAYLOAD.sql_excerpts.fanout_demo })
        ]) : null
      ]));
    }

    // Separate Cashflow Movement filters
    panel.appendChild(el("div", { className: "filter-bar" }, [
      el("div", { className: "filter-group" }, [
        el("label", { for: "cf-from", text: "Movement UTC From (Cashflow)" }),
        el("input", { id: "cf-from", type: "date", value: fc.from, onChange: function (e) { fc.from = e.target.value; renderPayments(); } })
      ]),
      el("div", { className: "filter-group" }, [
        el("label", { for: "cf-to", text: "Movement UTC To (Cashflow)" }),
        el("input", { id: "cf-to", type: "date", value: fc.to, onChange: function (e) { fc.to = e.target.value; renderPayments(); } })
      ]),
      el("div", { className: "filter-group" }, [
        el("label", { for: "cf-method", text: "Inherited Method (Cashflow)" }),
        el("select", { id: "cf-method", onChange: function (e) { fc.method = e.target.value; renderPayments(); } }, [
          el("option", { value: "ALL", text: "All methods", selected: fc.method === "ALL" })
        ].concat(allMethods.map(function (m) {
          return el("option", { value: m, text: m, selected: fc.method === m });
        })))
      ]),
      el("button", {
        type: "button",
        className: "btn",
        id: "btn-reset-cashflow",
        text: "Reset Cashflow",
        onClick: function () { fc.method = "ALL"; initFiltersForSnap(snap, false); renderPayments(); }
      })
    ]));

    var cfRows = snap.mart_cashflow_daily.filter(function (r) {
      if (fc.from && r.transaction_date_utc < fc.from) return false;
      if (fc.to && r.transaction_date_utc > fc.to) return false;
      if (fc.method !== "ALL" && r.method !== fc.method) return false;
      return true;
    });

    var capCents = 0n, refCents = 0n, netFlow = 0n, succRefCnt = 0n, resSec = 0n;
    cfRows.forEach(function (r) {
      capCents += toBig(r.capture_cents);
      refCents += toBig(r.refund_cents);
      netFlow += toBig(r.net_flow_cents);
      succRefCnt += toBig(r.successful_refund_count);
      resSec += toBig(r.resolution_seconds);
    });

    // Separate Payment Attempt filters
    var payRows = snap.mart_payment_daily.filter(function (r) {
      if (fp.from && r.attempt_date_utc < fp.from) return false;
      if (fp.to && r.attempt_date_utc > fp.to) return false;
      if (fp.method !== "ALL" && r.method !== fp.method) return false;
      return true;
    });
    var attCnt = 0n, sucCnt = 0n, failCnt = 0n, attCap = 0n;
    payRows.forEach(function (r) {
      attCnt += toBig(r.attempt_count);
      sucCnt += toBig(r.success_count);
      failCnt += toBig(r.failed_count);
      attCap += toBig(r.captured_cents);
    });

    var sqls = PAYLOAD.sql_excerpts || {};
    panel.appendChild(el("div", { className: "kpi-grid" }, [
      makeKpiCard({ code: "K03-IN", title: "Movement Captures", value: formatUsdCents(capCents), sub: "UTC attempt date inflows", source: "mart_cashflow_daily", formula: "SUM(capture_cents)", tone: "pos" }),
      makeKpiCard({ code: "K03-OUT", title: "Movement Refunds", value: formatUsdCents(-refCents), sub: formatInt(succRefCnt) + " resolved successful refunds", source: "mart_cashflow_daily", formula: "-SUM(refund_cents)", tone: refCents > 0n ? "neg" : "" }),
      makeKpiCard({ code: "K03", title: "Net Cash Flow", value: formatUsdCents(netFlow), sub: "Movement window (not booking cohort)", source: "mart_cashflow_daily", formula: "SUM(capture_cents) - SUM(refund_cents)", sql: sqls.mart_cashflow_daily, tone: netFlow < 0n ? "neg" : "pos" }),
      makeKpiCard({ code: "K08", title: "Avg Refund Resolution", value: formatHours(resSec, succRefCnt), sub: formatInt(resSec) + " s / " + formatInt(succRefCnt) + " requests", source: "mart_cashflow_daily", formula: "SUM(resolution_seconds) / (3600 * SUM(successful_refund_count))" }),
      makeKpiCard({ code: "K04", title: "Payment Success Rate", value: formatPct(sucCnt, attCnt), sub: formatInt(sucCnt) + " / " + formatInt(attCnt) + " (" + formatInt(failCnt) + " failed)", source: "mart_payment_daily", formula: "SUM(success_count) / SUM(attempt_count)", sql: sqls.mart_payment_daily })
    ]));

    function drillCashDay(row, trig) {
      var moves = (snap.drill_movements || []).filter(function (m) {
        if (m.transaction_date_utc !== row.transaction_date_utc) return false;
        if (row.method && row.method !== "ALL" && m.method !== row.method) return false;
        if (fc.method !== "ALL" && m.method !== fc.method) return false;
        return true;
      });
      var bIds = uniqSorted(moves.map(function (m) { return m.booking_id; }));
      var nodes = [
        el("h3", { text: "Signed Cash Movements on " + row.transaction_date_utc + (row.method ? " (" + row.method + ")" : "") }),
        makeTable(
          ["Kind", "Movement ID", "Booking", "Method", "Event Time (UTC)", "Receipt (UTC)", "Signed Amount", "Full Timeline"],
          moves.map(function (m) {
            return [
              el("span", { className: "badge " + (m.movement_kind === "CAPTURE" ? "badge-pass" : "badge-fail"), text: m.movement_kind }),
              el("span", { className: "mono", text: m.movement_id }),
              el("span", { className: "mono", text: m.booking_id }),
              m.method,
              m.event_at_utc,
              m.received_at_utc || "\u2014",
              formatUsdCents(m.signed_cents),
              el("button", {
                type: "button",
                className: "btn btn-sm",
                text: "Booking Timeline",
                onClick: function (ev) {
                  openBookingDrill(snap, "Full Booking Timeline \u00b7 " + m.booking_id, [m.booking_id], ev.currentTarget, { from: fc.from, to: fc.to });
                }
              })
            ];
          }),
          [6]
        )
      ];
      if (!moves.length) {
        nodes.push(el("div", { className: "empty-state", text: snap.sampled_drill ? "Selected movement is outside bounded 20-row embedded sample." : "No movements recorded for this selection." }));
      } else if (bIds.length) {
        nodes.push(el("p", { className: "section-note", text: "Note: Clicking Booking Timeline displays the full booking lifecycle and marks movements outside the active cashflow date window." }));
      }
      openDrill("Cashflow Movement Drill \u00b7 " + row.transaction_date_utc, nodes, trig);
    }

    if (!cfRows.length) {
      panel.appendChild(el("div", { className: "empty-state", text: "No records for these cashflow filters." }));
    } else {
      // Aggregate daily signed cash for K03 chart across selected methods
      var byDay = {};
      cfRows.forEach(function (r) {
        var cur = byDay[r.transaction_date_utc] || { transaction_date_utc: r.transaction_date_utc, capture_cents: 0n, refund_cents: 0n, net_flow_cents: 0n };
        cur.capture_cents += toBig(r.capture_cents);
        cur.refund_cents += toBig(r.refund_cents);
        cur.net_flow_cents += toBig(r.net_flow_cents);
        byDay[r.transaction_date_utc] = cur;
      });
      var cfSeries = Object.keys(byDay).sort().map(function (d) { return byDay[d]; });

      panel.appendChild(el("div", { className: "card section-card" }, [
        el("h3", { text: "K03 Daily Signed Net Cash Flow (Explicit Zero Line)" }),
        el("p", { className: "section-note", text: "Captures appear on payment attempt UTC date; refunds appear as negative outflows on resolution UTC date (never receipt date). Click any bar or row to inspect movements." }),
        el("div", { className: "chart-wrap" }, makeSignedCashSvg(cfSeries, function (r) { drillCashDay(r, null); })),
        makeTable(
          ["Transaction UTC", "Method", "Capture", "Refunds", "Net Flow", "Refund Cnt", "Avg Res", "Drill"],
          cfRows.map(function (r) {
            return [
              r.transaction_date_utc, r.method, formatUsdCents(r.capture_cents), formatUsdCents(-toBig(r.refund_cents)),
              el("span", { className: toBig(r.net_flow_cents) < 0n ? "badge badge-fail" : "badge badge-pass", text: formatUsdCents(r.net_flow_cents) }),
              formatInt(r.successful_refund_count), formatHours(r.resolution_seconds, r.successful_refund_count),
              el("button", { type: "button", className: "btn btn-sm", text: "Movements", onClick: function (ev) { drillCashDay(r, ev.currentTarget); } })
            ];
          }),
          [2, 3, 4, 5, 6]
        )
      ]));
    }

    // Separate Payment Attempts Panel (own Attempt Date Range filter!)
    var paySection = el("div", { className: "card section-card" }, [
      el("h3", { text: "K04 Payment Attempts by UTC Attempt Date & Method" }),
      el("div", { className: "filter-bar" }, [
        el("div", { className: "filter-group" }, [
          el("label", { for: "pm-from", text: "Attempt UTC From" }),
          el("input", { id: "pm-from", type: "date", value: fp.from, onChange: function (e) { fp.from = e.target.value; renderPayments(); } })
        ]),
        el("div", { className: "filter-group" }, [
          el("label", { for: "pm-to", text: "Attempt UTC To" }),
          el("input", { id: "pm-to", type: "date", value: fp.to, onChange: function (e) { fp.to = e.target.value; renderPayments(); } })
        ]),
        el("div", { className: "filter-group" }, [
          el("label", { for: "pm-method", text: "Attempt Method" }),
          el("select", { id: "pm-method", onChange: function (e) { fp.method = e.target.value; renderPayments(); } }, [
            el("option", { value: "ALL", text: "All methods", selected: fp.method === "ALL" })
          ].concat(allMethods.map(function (m) {
            return el("option", { value: m, text: m, selected: fp.method === m });
          })))
        ]),
        el("button", {
          type: "button",
          className: "btn",
          text: "Reset Attempts",
          onClick: function () { fp.method = "ALL"; initFiltersForSnap(snap, false); renderPayments(); }
        })
      ]),
      payRows.length ? makeTable(
        ["Attempt UTC", "Method", "Attempts", "Succeeded", "Failed", "K04 Success %", "Captured"],
        payRows.map(function (r) {
          return [
            r.attempt_date_utc, r.method, formatInt(r.attempt_count), formatInt(r.success_count),
            formatInt(r.failed_count), formatPct(r.success_count, r.attempt_count), formatUsdCents(r.captured_cents)
          ];
        }),
        [2, 3, 4, 5, 6]
      ) : el("div", { className: "empty-state", text: "No records for these payment attempt filters." })
    ]);
    panel.appendChild(paySection);
  }

  function renderOperations() {
    var panel = document.getElementById("panel-operations");
    clearNode(panel);
    var snap = getSnap();
    if (!snap) return;

    var fo = FILTERS.operations;
    var allRoutes = uniqSorted(snap.mart_flight_daily.map(function (r) { return r.origin + "\u2192" + r.destination; }));
    var allAirlines = uniqSorted(snap.mart_flight_daily.map(function (r) { return r.airline_code; }));
    var outcomes = ["ON_TIME", "DELAYED", "CANCELLED", "DIVERTED", "UNKNOWN"];

    panel.appendChild(el("h2", { className: "lead-question", text: "Flight Operations \u00b7 Which routes need attention?" }));
    panel.appendChild(el("div", { className: "filter-bar" }, [
      el("div", { className: "filter-group" }, [
        el("label", { for: "op-from", text: "Local Flight From" }),
        el("input", { id: "op-from", type: "date", value: fo.from, onChange: function (e) { fo.from = e.target.value; renderOperations(); } })
      ]),
      el("div", { className: "filter-group" }, [
        el("label", { for: "op-to", text: "Local Flight To" }),
        el("input", { id: "op-to", type: "date", value: fo.to, onChange: function (e) { fo.to = e.target.value; renderOperations(); } })
      ]),
      el("div", { className: "filter-group" }, [
        el("label", { for: "op-route", text: "Directed Route" }),
        el("select", { id: "op-route", onChange: function (e) { fo.route = e.target.value; renderOperations(); } }, [
          el("option", { value: "ALL", text: "All routes", selected: fo.route === "ALL" })
        ].concat(allRoutes.map(function (rt) {
          return el("option", { value: rt, text: rt, selected: fo.route === rt });
        })))
      ]),
      el("div", { className: "filter-group" }, [
        el("label", { for: "op-airline", text: "Reporting Carrier" }),
        el("select", { id: "op-airline", onChange: function (e) { fo.airline = e.target.value; renderOperations(); } }, [
          el("option", { value: "ALL", text: "All carriers", selected: fo.airline === "ALL" })
        ].concat(allAirlines.map(function (al) {
          return el("option", { value: al, text: al, selected: fo.airline === al });
        })))
      ]),
      el("div", { className: "filter-group" }, [
        el("label", { for: "op-outcome", text: "Outcome (Impact Only)" }),
        el("select", { id: "op-outcome", onChange: function (e) { fo.outcome = e.target.value; renderOperations(); } }, [
          el("option", { value: "ALL", text: "All outcomes", selected: fo.outcome === "ALL" })
        ].concat(outcomes.map(function (o) {
          return el("option", { value: o, text: o, selected: fo.outcome === o });
        })))
      ]),
      el("button", {
        type: "button",
        className: "btn",
        id: "btn-reset-ops",
        text: "Reset",
        onClick: function () { fo.route = "ALL"; fo.airline = "ALL"; fo.outcome = "ALL"; initFiltersForSnap(snap, false); renderOperations(); }
      })
    ]));

    var fltRows = snap.mart_flight_daily.filter(function (r) {
      if (fo.from && r.flight_date_local < fo.from) return false;
      if (fo.to && r.flight_date_local > fo.to) return false;
      if (fo.route !== "ALL" && (r.origin + "\u2192" + r.destination) !== fo.route) return false;
      if (fo.airline !== "ALL" && r.airline_code !== fo.airline) return false;
      return true;
    });

    if (!fltRows.length) {
      panel.appendChild(el("div", { className: "empty-state", text: "No records for these flight filters." }));
      return;
    }

    var fltCnt = 0n, canCnt = 0n, divCnt = 0n, eligCnt = 0n, delCnt = 0n;
    fltRows.forEach(function (r) {
      fltCnt += toBig(r.flight_count);
      canCnt += toBig(r.cancelled_count);
      divCnt += toBig(r.diverted_count);
      eligCnt += toBig(r.eligible_count);
      delCnt += toBig(r.delayed_count);
    });
    var unkCnt = fltCnt - canCnt - divCnt - eligCnt;
    var onTimeCnt = eligCnt - delCnt;

    var sqls = PAYLOAD.sql_excerpts || {};
    panel.appendChild(el("div", { className: "kpi-grid" }, [
      makeKpiCard({ code: "LEGS", title: "Scheduled Legs (All)", value: formatInt(fltCnt), sub: "Includes unbooked legs (flight grain)", source: "mart_flight_daily", formula: "SUM(flight_count)", sql: sqls.mart_flight_daily }),
      makeKpiCard({ code: "K09", title: "Flight Cancellation Rate", value: formatPct(canCnt, fltCnt), sub: formatInt(canCnt) + " / " + formatInt(fltCnt) + " legs", source: "mart_flight_daily", formula: "SUM(cancelled_count) / SUM(flight_count)" }),
      makeKpiCard({ code: "K10", title: "Arrival Delay Rate (>=15m)", value: formatPct(delCnt, eligCnt), sub: formatInt(delCnt) + " / " + formatInt(eligCnt) + " eligible arrivals", source: "mart_flight_daily", formula: "SUM(delayed_count) / SUM(eligible_count) (null when eligible=0)" }),
      makeKpiCard({ code: "DIV/UNK", title: "Diverted / Unknown Delay", value: formatInt(divCnt) + " / " + formatInt(unkCnt), sub: "Excluded from K10 denominator", source: "mart_flight_daily", formula: "diverted_count and non-cancelled/non-diverted null-delay legs" })
    ]));

    // Route disruption summary
    var byRoute = {};
    fltRows.forEach(function (r) {
      var key = r.origin + "\u2192" + r.destination + " (" + r.airline_code + ")";
      var cur = byRoute[key] || { key: key, route: r.origin + "\u2192" + r.destination, airline_code: r.airline_code, flight_count: 0n, cancelled_count: 0n, diverted_count: 0n, eligible_count: 0n, delayed_count: 0n };
      cur.flight_count += toBig(r.flight_count);
      cur.cancelled_count += toBig(r.cancelled_count);
      cur.diverted_count += toBig(r.diverted_count);
      cur.eligible_count += toBig(r.eligible_count);
      cur.delayed_count += toBig(r.delayed_count);
      byRoute[key] = cur;
    });
    var routeList = Object.keys(byRoute).sort().map(function (k) { return byRoute[k]; });

    function drillRouteLegs(rObj, trig) {
      var legs = (snap.drill_flights || []).filter(function (l) {
        if (fo.from && l.flight_date_local < fo.from) return false;
        if (fo.to && l.flight_date_local > fo.to) return false;
        if ((l.origin + "\u2192" + l.destination) !== rObj.route) return false;
        if (l.airline_code !== rObj.airline_code) return false;
        return true;
      });
      var nodes = [
        el("h3", { text: "Scheduled Legs for " + rObj.key + " (" + legs.length + ")" }),
        el("p", { className: "section-note", text: "Flight operational status (CANCELLED/DELAYED/ON_TIME) is distinct from booking lifecycle status (PAID/CANCELLED/EXPIRED)." }),
        makeTable(
          ["Flight ID", "Local Date", "Flight No", "Dep", "Outcome", "Delay (min)", "Linked Paid Bookings"],
          legs.map(function (l) {
            var linked = (snap.mart_refund_impact || []).filter(function (m) { return m.flight_id === l.flight_id; });
            return [
              el("span", { className: "mono", text: l.flight_id }),
              l.flight_date_local, l.flight_no, l.scheduled_dep_hhmm,
              el("span", { className: "badge " + (l.outcome === "ON_TIME" ? "badge-pass" : (l.outcome === "CANCELLED" ? "badge-fail" : "badge-warn")), text: l.outcome }),
              l.arr_delay_min === null || l.arr_delay_min === undefined ? "\u2014" : String(l.arr_delay_min),
              linked.length ? el("button", {
                type: "button",
                className: "btn btn-sm",
                text: "Inspect (" + linked.length + ")",
                onClick: function (ev) { openBookingDrill(snap, "Paid Bookings on " + l.flight_id, linked.map(function (m) { return m.booking_id; }), ev.currentTarget, null); }
              }) : "0 (unbooked leg)"
            ];
          }),
          [5]
        )
      ];
      openDrill("Flight Route Drill \u00b7 " + rObj.key, nodes, trig);
    }

    // Outcome breakdown & K06 by flight outcome
    var impFiltered = (snap.mart_refund_impact || []).filter(function (r) {
      if (fo.from && r.flight_date_local < fo.from) return false;
      if (fo.to && r.flight_date_local > fo.to) return false;
      if (fo.route !== "ALL" && (r.origin + "\u2192" + r.destination) !== fo.route) return false;
      if (fo.airline !== "ALL" && r.airline_code !== fo.airline) return false;
      if (fo.outcome !== "ALL" && r.outcome !== fo.outcome) return false;
      return true;
    });
    var impByOutcome = {};
    outcomes.forEach(function (o) { impByOutcome[o] = { paid: 0n, refunded: 0n, paid_cents: 0n, refund_cents: 0n }; });
    impFiltered.forEach(function (r) {
      var b = impByOutcome[r.outcome] || { paid: 0n, refunded: 0n, paid_cents: 0n, refund_cents: 0n };
      b.paid += 1n;
      if (r.has_refund) b.refunded += 1n;
      b.paid_cents += toBig(r.paid_cents);
      b.refund_cents += toBig(r.refund_cents);
      impByOutcome[r.outcome] = b;
    });
    var legCountsByOutcome = { ON_TIME: onTimeCnt, DELAYED: delCnt, CANCELLED: canCnt, DIVERTED: divCnt, UNKNOWN: unkCnt };

    panel.appendChild(el("div", { className: "two-col" }, [
      el("div", { className: "card" }, [
        el("h3", { text: "Route Operations & Delay Rate (K09 / K10)" }),
        makeTable(
          ["Route (Carrier)", "Legs", "K09 Cancel %", "Eligible", "K10 Delay %", "Drill"],
          routeList.map(function (r) {
            return [
              r.key, formatInt(r.flight_count),
              formatPct(r.cancelled_count, r.flight_count) + " (" + formatInt(r.cancelled_count) + "/" + formatInt(r.flight_count) + ")",
              formatInt(r.eligible_count),
              formatPct(r.delayed_count, r.eligible_count) + " (" + formatInt(r.delayed_count) + "/" + formatInt(r.eligible_count) + ")",
              el("button", { type: "button", className: "btn btn-sm", text: "Legs", onClick: function (ev) { drillRouteLegs(r, ev.currentTarget); } })
            ];
          }),
          [1, 3]
        )
      ]),
      el("div", { className: "card" }, [
        el("h3", { text: "Five Flight Outcomes & K06 Paid Refund Incidence" }),
        el("p", { className: "section-note", text: "Caveat: Refund rates across flight outcomes reflect synthetic simulation rules, cohort ages, and late receipts — not causal real-world airline behavior. Outcome filter narrows paid impact only." }),
        makeTable(
          ["Flight Outcome", "Leg Sample", "Paid Sample", "Refunded Paid", "K06 Incidence"],
          outcomes.map(function (o) {
            var imp = impByOutcome[o];
            return [
              o, formatInt(legCountsByOutcome[o]), formatInt(imp.paid), formatInt(imp.refunded),
              formatPct(imp.refunded, imp.paid) + " (" + formatInt(imp.refunded) + "/" + formatInt(imp.paid) + ")"
            ];
          }),
          [1, 2, 3]
        )
      ])
    ]));
  }

  function renderHealth() {
    var panel = document.getElementById("panel-health");
    clearNode(panel);
    var h = PAYLOAD.health;
    panel.appendChild(el("h2", { className: "lead-question", text: "Pipeline Health \u00b7 Can this release be trusted?" }));

    if (!h) {
      panel.appendChild(el("div", { className: "empty-state", text: "NOT_RUN \u2014 Run health audit metadata is missing from this export." }));
      return;
    }

    var fh = FILTERS.health;
    var allRuns = uniqSorted((h.mart_run_health || []).map(function (r) { return r.run_id; }));
    var allStatuses = uniqSorted((h.mart_run_health || []).map(function (r) { return r.status; }));
    var allSevs = uniqSorted((h.mart_run_health || []).map(function (r) { return r.severity; }));

    var latest = h.latest_attempt || {};
    panel.appendChild(el("div", { className: "kpi-grid" }, [
      makeKpiCard({ code: "ACTIVE", title: "Active Release", value: h.active_release_id ? ("gen " + h.active_generation) : "NONE", sub: h.active_release_id || "No committed release", source: "current.json", formula: "Atomic pointer target", tone: "pos" }),
      makeKpiCard({ code: "LATEST", title: "Latest Attempted Run", value: latest.status || "NOT_RUN", sub: (latest.batch_id ? ("batch " + latest.batch_id + " · ") : "") + (latest.run_id || "\u2014"), source: "audit/journal.jsonl", formula: "Newest run attempt (may fail without altering active release)", tone: latest.status === "FAILED" ? "neg" : "pos" }),
      makeKpiCard({ code: "REPLAY", title: "Audited Replays", value: formatInt((h.replay_summary && h.replay_summary.total_audited_replays) || 0), sub: "Duplicate identical deliveries skipped cleanly", source: "raw_dispositions / journal", formula: "SUM(duplicates) on succeeded runs" }),
      makeKpiCard({ code: "LATE", title: "Late Business Events", value: formatInt(h.late_business_events_total || 0), sub: "Delivery WARN count: " + formatInt(h.delivery_warnings_total || 0), source: "audit/journal.jsonl", formula: "Events predating prior cutoff received in new window" })
    ]));

    // Detailed C Incident Panel (when present)
    if (h.latest_c_incident) {
      var inc = h.latest_c_incident;
      var qRows = inc.quarantine_records || [];
      panel.appendChild(el("div", { className: "card section-card", style: "border-left: 5px solid #b91c1c;" }, [
        el("h3", { text: "Blocked Release Incident \u00b7 " + (inc.batch_id || "Run") + " (" + (inc.check_id || "GATE") + " / " + (inc.reason_code || "FAILED") + ")" }),
        el("p", { text: inc.error_summary || "Candidate rejected by quality gate." }),
        el("p", { className: "section-note", text: "Run ID: " + inc.run_id + " | Active release preserved: " + (inc.active_release_preserved || "\u2014") + " | Quarantined rows: " + formatInt(inc.quarantined_rows || 0) + " | Evidence: " + (inc.evidence_path || "\u2014") }),
        qRows.length ? makeTable(
          ["Batch", "Feed", "Locator", "Reason", "Business Key", "Observed", "Expected"],
          qRows.map(function (q) {
            return [
              q.batch_id, q.feed, (q.source_file || "\u2014") + ":" + (q.source_row_number || "\u2014"),
              el("span", { className: "badge badge-fail", text: q.reason_code }),
              el("span", { className: "mono", text: q.business_key || "\u2014" }),
              JSON.stringify(q.observed), JSON.stringify(q.expected)
            ];
          }),
          []
        ) : null
      ]));
    }

    // Run / check / severity filters ONLY (no business filters!)
    panel.appendChild(el("div", { className: "filter-bar" }, [
      el("div", { className: "filter-group" }, [
        el("label", { for: "hl-run", text: "Run ID" }),
        el("select", { id: "hl-run", onChange: function (e) { fh.run_id = e.target.value; renderHealth(); } }, [
          el("option", { value: "ALL", text: "All runs", selected: fh.run_id === "ALL" })
        ].concat(allRuns.map(function (rid) {
          return el("option", { value: rid, text: rid, selected: fh.run_id === rid });
        })))
      ]),
      el("div", { className: "filter-group" }, [
        el("label", { for: "hl-status", text: "Check Status" }),
        el("select", { id: "hl-status", onChange: function (e) { fh.status = e.target.value; renderHealth(); } }, [
          el("option", { value: "ALL", text: "All statuses", selected: fh.status === "ALL" })
        ].concat(allStatuses.map(function (st) {
          return el("option", { value: st, text: st, selected: fh.status === st });
        })))
      ]),
      el("div", { className: "filter-group" }, [
        el("label", { for: "hl-sev", text: "Severity" }),
        el("select", { id: "hl-sev", onChange: function (e) { fh.severity = e.target.value; renderHealth(); } }, [
          el("option", { value: "ALL", text: "All severities", selected: fh.severity === "ALL" })
        ].concat(allSevs.map(function (sv) {
          return el("option", { value: sv, text: sv, selected: fh.severity === sv });
        })))
      ]),
      el("button", {
        type: "button",
        className: "btn",
        text: "Reset Health Filters",
        onClick: function () { fh.run_id = "ALL"; fh.status = "ALL"; fh.severity = "ALL"; renderHealth(); }
      })
    ]));

    var rows = (h.mart_run_health || []).filter(function (r) {
      if (fh.run_id !== "ALL" && r.run_id !== fh.run_id) return false;
      if (fh.status !== "ALL" && r.status !== fh.status) return false;
      if (fh.severity !== "ALL" && r.severity !== fh.severity) return false;
      return true;
    });

    panel.appendChild(el("div", { className: "card section-card" }, [
      el("h3", { text: "mart_run_health Check Inventory (" + rows.length + " rows)" }),
      rows.length ? makeTable(
        ["Run ID", "Batch", "Check ID", "Status", "Severity", "Failures", "Reason", "Evidence", "Inspect"],
        rows.map(function (r) {
          var bCls = r.status === "PASS" ? "badge-pass" : (r.status === "WARN" ? "badge-warn" : (r.status === "FAIL" ? "badge-fail" : "badge-muted"));
          return [
            el("span", { className: "mono", text: r.run_id }),
            r.batch_id || "\u2014",
            el("span", { className: "mono", text: r.check_id }),
            el("span", { className: "badge " + bCls, text: r.status }),
            r.severity || "\u2014",
            r.failures === null || r.failures === undefined ? "\u2014" : formatInt(r.failures),
            r.reason_code || "\u2014",
            el("span", { className: "mono", text: r.evidence_path || "\u2014" }),
            el("button", {
              type: "button",
              className: "btn btn-sm",
              text: "Detail",
              onClick: function (ev) {
                openDrill("Check Evidence \u00b7 " + r.check_id, [
                  el("p", { text: "Run: " + r.run_id + " | Batch: " + (r.batch_id || "\u2014") + " | Status: " + r.status + " | Reason: " + (r.reason_code || "none") }),
                  el("h3", { text: "Observed" }),
                  el("pre", { className: "sql-box", text: JSON.stringify(r.observed, null, 2) }),
                  el("h3", { text: "Expected" }),
                  el("pre", { className: "sql-box", text: JSON.stringify(r.expected, null, 2) }),
                  el("p", { className: "section-note", text: "Evidence path: " + (r.evidence_path || "\u2014") + " | Checked at: " + (r.checked_at_utc || "\u2014") })
                ], ev.currentTarget);
              }
            })
          ];
        }),
        [5]
      ) : el("div", { className: "empty-state", text: "No check rows match the selected health filters." })
    ]));
  }

  function renderActiveTab() {
    renderHeader();
    if (ACTIVE_TAB === "overview") renderOverview();
    else if (ACTIVE_TAB === "payments") renderPayments();
    else if (ACTIVE_TAB === "operations") renderOperations();
    else if (ACTIVE_TAB === "health") renderHealth();
  }

  function activateTab(tabName) {
    ACTIVE_TAB = tabName;
    var btns = document.querySelectorAll("#main-tablist .tab-btn");
    btns.forEach(function (b) {
      var active = b.getAttribute("data-tab") === tabName;
      b.setAttribute("aria-selected", String(active));
      b.setAttribute("tabindex", active ? "0" : "-1");
    });
    ["overview", "payments", "operations", "health"].forEach(function (t) {
      document.getElementById("panel-" + t).hidden = (t !== tabName);
    });
    renderActiveTab();
  }

  function setupEvents() {
    var tabButtons = Array.prototype.slice.call(document.querySelectorAll("#main-tablist .tab-btn"));
    tabButtons.forEach(function (btn, idx) {
      btn.addEventListener("click", function () {
        activateTab(btn.getAttribute("data-tab"));
      });
      btn.addEventListener("keydown", function (ev) {
        var nextIdx = null;
        if (ev.key === "ArrowRight") nextIdx = (idx + 1) % tabButtons.length;
        else if (ev.key === "ArrowLeft") nextIdx = (idx - 1 + tabButtons.length) % tabButtons.length;
        else if (ev.key === "Home") nextIdx = 0;
        else if (ev.key === "End") nextIdx = tabButtons.length - 1;
        if (nextIdx !== null) {
          ev.preventDefault();
          tabButtons[nextIdx].focus();
          activateTab(tabButtons[nextIdx].getAttribute("data-tab"));
        }
      });
    });

    ["A", "B"].forEach(function (k) {
      var b = document.getElementById("btn-snap-" + k);
      if (b) {
        b.addEventListener("click", function () {
          if (!PAYLOAD || !PAYLOAD.snapshots || !PAYLOAD.snapshots[k]) return;
          VIEWED_SNAP_KEY = k;
          initFiltersForSnap(PAYLOAD.snapshots[k], true);
          renderActiveTab();
        });
      }
    });

    document.getElementById("drill-close-btn").addEventListener("click", closeDrill);
    document.getElementById("drill-backdrop").addEventListener("click", function (ev) {
      if (ev.target === ev.currentTarget) closeDrill();
    });
    document.addEventListener("keydown", function (ev) {
      if (ev.key === "Escape") closeDrill();
    });
  }

  function boot() {
    setupEvents();
    var scriptEl = document.getElementById("travel-dwh-payload");
    if (!scriptEl) {
      showUnavailable("Embedded data block is missing.");
      return;
    }
    try {
      PAYLOAD = JSON.parse(scriptEl.textContent || "");
    } catch (_err) {
      showUnavailable("Embedded JSON payload could not be parsed.");
      return;
    }
    if (!PAYLOAD || PAYLOAD.schema_version !== 1 || !PAYLOAD.snapshots || typeof PAYLOAD.snapshots !== "object") {
      showUnavailable("Unsupported or invalid payload schema version.");
      return;
    }
    VIEWED_SNAP_KEY = PAYLOAD.default_snapshot || Object.keys(PAYLOAD.snapshots)[0];
    if (!VIEWED_SNAP_KEY || !PAYLOAD.snapshots[VIEWED_SNAP_KEY]) {
      showUnavailable("No valid business snapshot present.");
      return;
    }
    initFiltersForSnap(PAYLOAD.snapshots[VIEWED_SNAP_KEY], false);
    activateTab("overview");
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", boot);
  } else {
    boot();
  }
})();
