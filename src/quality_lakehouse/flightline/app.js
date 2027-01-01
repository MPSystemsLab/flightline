"use strict";
// The UI reads saved pipeline evidence. It cannot alter a hold or publish a live table.
const paths = {
  panels: "M3 4h18v16H3zM3 9h18M10 9v11",
  database: "M3 6a9 3 0 1 0 18 0 9 3 0 1 0-18 0M3 6v12a9 3 0 0 0 18 0V6M3 12a9 3 0 0 0 18 0",
  refresh: "M21 4v6h-6M3 20v-6h6M4 9a8.5 8.5 0 0 1 15-3l2 4M20 15a8.5 8.5 0 0 1-15 3l-2-4",
  layers: "M2 7l10-5 10 5-10 5zM2 12l10 5 10-5M2 17l10 5 10-5",
  download: "M12 3v12m-5-5 5 5 5-5M4 15v5h16v-5",
  down: "m6 9 6 6 6-6",
  right: "m9 6 6 6-6 6",
  left: "m15 6-6 6 6 6",
  up: "m6 15 6-6 6 6",
  shield: "m12 2 8 3v6q0 7-8 11-8-4-8-11V5zm-4 9 3 3 5-5",
  file: "M5 2h10l4 4v16H5zM14 2v6h5M9 12h6M9 16h6",
  list: "M4 4h16v16H4zM4 10h16M4 15h16M10 4v16",
  compare: "M3 4h7v16H3zM14 4h7v16h-7z",
  help: "M22 12a10 10 0 1 1-20 0 10 10 0 0 1 20 0M9 9a3 3 0 1 1 5 2q-2 1-2 3m0 3v.1",
  search: "M18 10.5a7.5 7.5 0 1 1-15 0 7.5 7.5 0 1 1 15 0M16 16l5 5",
  sliders: "M3 7h4m4 0h10M3 17h10m4 0h4M7 5h4v4H7zM13 15h4v4h-4z",
  x: "M6 6l12 12M18 6 6 18",
  tick: "m5 12 5 5 9-10",
  check: "M22 12a10 10 0 1 1-20 0 10 10 0 0 1 20 0m-14 0 3 3 5-6",
  alert: "M10 4q2-3 4 0l8 14q1 3-2 3H4q-3 0-2-3zM12 9v5m0 3v.1",
  motor:
    "M22 12a10 10 0 1 1-20 0 10 10 0 0 1 20 0M15 12a3 3 0 1 1-6 0 3 3 0 1 1 6 0M12 9l3-6M15 12l6 3M12 15l-3 6M9 12l-6-3",
  play: "M6 3v18l15-9z",
  copy: "M8 8h12v13H8zM4 16V3h12",
  arrow: "M4 12h16m-6-6 6 6-6 6",
  bars: "M5 19V9M12 19V4M19 19v-6",
};
const $ = (id) => document.getElementById(id);
const icon = (name) =>
  '<svg aria-hidden="true" viewBox="0 0 24 24"><path d="' + paths[name] + '"/></svg>';
for (const i of document.querySelectorAll("i[data-icon]")) i.innerHTML = icon(i.dataset.icon);
const fmt = (n) => n.toLocaleString("en-US");
const samples = {
  fleet: ["Fleet sample", "12 engines · Balanced row count"],
  fd001: ["FD001", "200 engines · Train and test splits"],
  toy: ["Toy batch", "5 engines · Original nine rows"],
};
const labels = {
  absent_engine: "Missing engine",
  missing_cycle: "Missing cycle",
  duplicate_reading: "Duplicate cycle",
  invalid_row: "Invalid sensor",
};
const esc = (v) =>
  String(v).replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");
const key = (e) => e.split + "-" + e.engine;
const id = (e) =>
  (["test", "train"].includes(e.split) ? e.split.toUpperCase() : "ENG") +
  "-" +
  String(e.engine).padStart(3, "0");
const reason = (e) => e.findings[0]?.reason;
const label = (e) => labels[reason(e)] || "Accepted";
const expected = (r) => r.engines.reduce((s, e) => s + e.expected, 0);
const eligible = (e) => (e.status === "held" ? 0 : e.received);
const badge = (text, kind) => '<span class="badge ' + kind + '">' + text + "</span>";
// Acknowledgment belongs to this tab and this exact input, never the Delta status.
const size = 7;
let reviewed = new Set();
const scope = () => "flightline.reviewed." + sample.incoming.fingerprint;
function restoreReview() {
  try {
    reviewed = new Set(JSON.parse(sessionStorage.getItem(scope()) || "[]"));
  } catch {
    reviewed = new Set();
  }
}
function reviewLabel(e) {
  return e.status === "accepted" ? "" : reviewed.has(key(e)) ? "reviewed" : "pending";
}
function mark(e) {
  const k = key(e);
  if (reviewed.has(k)) reviewed.delete(k);
  else reviewed.add(k);
  let stored = true;
  try {
    sessionStorage.setItem(scope(), JSON.stringify([...reviewed]));
  } catch {
    stored = false;
  }
  const current = offset;
  if ($("pending").checked) {
    selectRows();
    offset = Math.min(current, Math.max(0, Math.floor((filtered.length - 1) / size) * size));
    renderRows();
  } else renderRows(k);
  const target = $("mark") || $("clearAll") || $("filter");
  target.focus({ preventScroll: true });
  if (
    !target.getClientRects().length ||
    target.getBoundingClientRect().top < 0 ||
    target.getBoundingClientRect().bottom > innerHeight
  )
    target.scrollIntoView({ block: "center" });
  toast(
    (reviewed.has(k) ? "Review recorded" : "Review undone") +
      " · Engine still held" +
      (stored ? "" : " · Memory only"),
  );
}

let sample,
  run,
  stage,
  kind,
  filtered = [],
  offset = 0,
  view = "review",
  jobs = [],
  loadIndex = 0,
  poll,
  toastTimer;
const isSmall = () => matchMedia("(max-width:1040px)").matches;
const activeJob = () => jobs[0]?.status === "running";
function toast(text) {
  clearTimeout(toastTimer);
  $("toast").textContent = text;
  $("toast").hidden = false;
  toastTimer = setTimeout(() => ($("toast").hidden = true), 3200);
}
function showProblem(text) {
  $("problem").hidden = !text;
  $("problem").textContent = text;
}
const menus = { choose: "batches", download: "formats", filter: "options" };
function closeMenus(except) {
  for (const [id, menu] of Object.entries(menus))
    if (id !== except) {
      $(menu).hidden = true;
      $(id).setAttribute("aria-expanded", "false");
    }
}
for (const [button, menu] of Object.entries(menus)) {
  $(button).onclick = () => {
    closeMenus(button);
    $(menu).hidden = !$(menu).hidden;
    $(button).setAttribute("aria-expanded", String(!$(menu).hidden));
  };
}
document.addEventListener("click", (e) => {
  if (!e.target.closest(".anchor")) closeMenus();
});
document.addEventListener("focusin", (e) => {
  for (const [id, menu] of Object.entries(menus))
    if (!$(menu).hidden && !$(id).parentElement.contains(e.target)) closeMenus();
});
document.addEventListener("keydown", (e) => {
  if ($("modal").open) return;
  if (e.key === "Escape")
    for (const [id, menu] of Object.entries(menus))
      if (!$(menu).hidden) {
        closeMenus();
        $(id).focus();
      }
  if (
    e.key === "/" &&
    view === "review" &&
    !e.ctrlKey &&
    !e.metaKey &&
    !e.altKey &&
    !e.target.matches("input,select")
  ) {
    e.preventDefault();
    $("search").focus();
  }
});
async function json(path, options) {
  const response = await fetch("/api/" + path, options);
  if (!response.ok) throw Error("Request failed");
  return response.json();
}
function menuBatches() {
  $("batches").innerHTML = Object.entries(samples)
    .map(
      ([value, [title, desc]]) =>
        `<button data-name="${value}" class="${value === sample?.name ? "active" : ""}">${icon("layers")}<span>${title}<small>${desc}</small></span>${value === sample?.name ? icon("tick") : ""}</button>`,
    )
    .join("");
  for (const b of $("batches").querySelectorAll("button"))
    b.onclick = () => {
      closeMenus();
      $("choose").focus();
      load(b.dataset.name);
    };
}
async function load(name) {
  const token = ++loadIndex;
  showProblem("");
  $("loading").hidden = false;
  try {
    const result = await json("batches/" + name);
    if (token !== loadIndex) return;
    sample = result;
    restoreReview();
    $("current").textContent = samples[name][0];
    menuBatches();
    setStage("incoming");
    page(view);
  } catch {
    if (token === loadIndex)
      showProblem("Could not load this sample. Check the local server and select the batch again.");
  } finally {
    if (token === loadIndex) $("loading").hidden = true;
  }
}
function page(which) {
  $("toast").hidden = true;
  if (!sample) return;
  view = which;
  closeMenus();
  for (const b of document.querySelectorAll("[data-page]"))
    b.setAttribute("aria-pressed", String(b.dataset.page === view));
  const lab = view === "lab";
  $("review").hidden = lab;
  $("lab").hidden = !lab;
  $("exports").hidden = lab;
  $("compare").hidden = lab;
  $("back").hidden = !lab;
  $("title").textContent = lab ? "Replay lab" : "Batch review";
  $("source").textContent =
    (lab ? "Corrected sample" : stage === "incoming" ? "Incoming batch" : "Corrected batch") +
    " · Saved Spark + Delta results";
  if (lab) renderLab();
  window.scrollTo(0, 0);
}
for (const b of document.querySelectorAll("[data-page]")) b.onclick = () => page(b.dataset.page);
$("back").onclick = () => page("review");
function setStage(next, focusKey) {
  stage = next;
  run = sample[stage];
  kind = run.held_engines ? "held" : "accepted";
  if (focusKey) kind = run.engines.find((e) => key(e) === focusKey).status;
  const groups = [...new Set(run.engines.map((e) => e.split))];
  $("splitLabel").hidden = groups.length < 2;
  $("split").innerHTML =
    '<option value="">All splits</option>' +
    groups.map((g) => "<option>" + g + "</option>").join("");
  $("issue").innerHTML =
    '<option value="">All findings</option>' +
    [...new Set(run.engines.map(reason).filter(Boolean))]
      .map((r) => '<option value="' + r + '">' + labels[r] + "</option>")
      .join("");
  $("issue").disabled = !run.held_engines;
  $("pending").disabled = !run.held_engines;
  $("stage").hidden = stage === "incoming";
  $("stage").innerHTML =
    '<strong>Corrected sample · All histories accepted</strong><button class="link" id="original">' +
    icon("left") +
    "Incoming batch</button>";
  $("original").onclick = () => {
    setStage("incoming");
    page("review");
  };
  const total = expected(run),
    withheld = run.raw_rows - run.eligible_rows;
  const cards = [
    [
      "Rows received",
      fmt(run.raw_rows),
      " / " + fmt(total),
      run.raw_rows === total ? "Matches manifest total" : "Below manifest total",
      "layers",
      "blue",
    ],
    [
      "Engines held",
      run.held_engines,
      " / " + run.engines.length,
      withheld ? fmt(withheld) + " rows withheld" : "No rows withheld",
      "alert",
      "amber",
    ],
    [
      "Engines accepted",
      run.accepted_engines,
      " / " + run.engines.length,
      ((100 * run.accepted_engines) / run.engines.length).toFixed(1) + "% of engines",
      "check",
      "green",
    ],
    [
      "Eligible rows",
      fmt(run.eligible_rows),
      "",
      ((100 * run.eligible_rows) / run.raw_rows).toFixed(1) + "% of received rows",
      "bars",
      "purple",
    ],
  ];
  $("summary").innerHTML = cards
    .map(
      ([title, v, total, desc, i, color]) =>
        `<div class="metric"><span class="mark ${color}">${icon(i)}</span><div class="label">${title}</div><div class="big">${v}<span>${total}</span></div><small>${desc}</small></div>`,
    )
    .join("");
  $("status").innerHTML = [
    ["held", "Held", run.held_engines],
    ["accepted", "Accepted", run.accepted_engines],
    ["all", "All", run.engines.length],
  ]
    .map(([v, t, c]) => `<button data-kind="${v}">${t}<span>${c}</span></button>`)
    .join("");
  for (const b of $("status").querySelectorAll("button"))
    b.onclick = () => {
      kind = b.dataset.kind;
      if (kind === "accepted") {
        $("issue").value = "";
        $("pending").checked = false;
      }
      selectRows();
    };
  clearFilters();
  if (focusKey) {
    const index = filtered.findIndex((e) => key(e) === focusKey);
    if (index >= 0) {
      offset = Math.floor(index / size) * size;
      renderRows(focusKey);
    }
  }
}
function clearFilters() {
  $("pending").checked = false;
  $("search").value = $("issue").value = $("split").value = "";
  selectRows();
}
function selectRows() {
  const q = $("search").value.trim().toLowerCase(),
    split = $("split").value,
    issue = $("issue").value;
  const count = Number(!!split) + Number(!!issue) + Number($("pending").checked);
  $("applied").hidden = !count;
  $("applied").textContent = count;
  for (const b of $("status").querySelectorAll("button"))
    b.setAttribute("aria-pressed", String(b.dataset.kind === kind));
  filtered = run.engines.filter(
    (e) =>
      (!$("pending").checked || reviewLabel(e) === "pending") &&
      (kind === "all" || kind === e.status) &&
      (!split || e.split === split) &&
      (!issue || reason(e) === issue) &&
      (id(e) + " " + label(e) + " " + e.split + " " + e.engine).toLowerCase().includes(q),
  );
  const order = ["absent_engine", "missing_cycle", "duplicate_reading", "invalid_row"];
  const priority = (e) => (reason(e) ? order.indexOf(reason(e)) : 9);
  filtered.sort((a, b) => priority(a) - priority(b));
  offset = 0;
  renderRows();
}
$("search").oninput = selectRows;
$("split").onchange = selectRows;
$("pending").onchange = () => {
  if ($("pending").checked) kind = "held";
  selectRows();
};
$("issue").onchange = () => {
  if ($("issue").value) kind = "held";
  selectRows();
};
$("clearFilter").onclick = () => {
  clearFilters();
  closeMenus();
  $("filter").focus();
};
$("next").onclick = () => {
  offset += size;
  renderRows();
};
$("prev").onclick = () => {
  offset -= size;
  renderRows();
};
function renderRows(focusKey) {
  const visible = filtered.slice(offset, offset + size);
  const head =
    '<div class="row columns" aria-hidden="true"><span>Engine</span><span>Rows</span><span>Finding</span></div>';
  $("rows").innerHTML = visible.length
    ? head +
      visible
        .map(
          (e) =>
            `<button class="row" data-key="${key(e)}" aria-label="${id(e)}, ${e.received} of ${e.expected} rows, ${label(e)} ${reviewLabel(e)}"><span class="tag"><i>${icon("motor")}</i>${id(e)}</span><span class="ratio">${e.received}<em> / ${e.expected}</em></span>${badge(label(e), reason(e) ? "amber" : "green")}${reviewLabel(e) === "reviewed" ? '<i title="Reviewed" class="reviewed">' + icon("check") + "</i>" : icon("right")}</button>`,
        )
        .join("")
    : '<div class="empty"><h3>No matching engines</h3><p>Try a different status or clear the search and filters.</p><button class="btn white" id="clearAll">Show all engines</button></div>';
  $("range").textContent =
    (visible.length ? offset + 1 + "–" + (offset + visible.length) + " of " : "") +
    filtered.length +
    " engines";
  const total = run.held_engines;
  $("progress").textContent = total
    ? run.engines.filter((e) => reviewLabel(e) === "reviewed").length +
      " of " +
      total +
      " holds reviewed"
    : "";
  $("prev").parentElement.hidden = filtered.length <= size;
  $("prev").disabled = offset === 0;
  $("next").disabled = offset + size >= filtered.length;
  $("csv").disabled = !filtered.length;
  $("csvCount").textContent = filtered.length + " engines across all matching pages";
  for (const b of $("rows").querySelectorAll("button.row"))
    b.onclick = () => choose(b.dataset.key, true);
  if ($("clearAll"))
    $("clearAll").onclick = () => {
      kind = "all";
      clearFilters();
      $("search").focus();
    };
  choose(focusKey || keyOrEmpty(visible[0]));
}
function keyOrEmpty(e) {
  return e ? key(e) : "";
}

function explanation(e) {
  const f = e.findings[0];
  if (!f)
    return (
      "All " +
      e.expected +
      " expected cycles are present and passed validation. Every row is eligible."
    );
  switch (f.reason) {
    case "absent_engine":
      return (
        "The manifest expects " +
        e.expected +
        " cycles for " +
        id(e) +
        ". No readings arrived. This engine would be invisible if we checked only the rows received."
      );
    case "missing_cycle":
      return (
        "Cycle " +
        f.cycle +
        " never arrived. The remaining " +
        e.received +
        " readings are held together to prevent a gap in the history."
      );
    case "duplicate_reading":
      return e.findings.length === 1
        ? "Cycle " +
            f.cycle +
            " appears " +
            esc(f.detail) +
            ". Both copies and the rest of this engine’s history are withheld."
        : e.findings.length +
            " cycles arrived more than once. The extra rows can hide missing readings from other engines.";
    case "invalid_row":
      return (
        "Line " +
        f.line +
        " at cycle " +
        f.cycle +
        " failed validation. " +
        esc(f.detail) +
        ". A matching row count cannot catch this error."
      );
  }
}
function coverage(e) {
  const faults = e.findings.map((f) => f.cycle);
  if (e.expected > 12)
    return (
      '<div class="legend">' +
      (reason(e)
        ? "Finding at cycle " + faults.join(", ") + " of " + e.expected
        : "All " + e.expected + " cycles passed") +
      "</div>"
    );
  const absent = reason(e) === "absent_engine";
  const cells = Array.from({ length: e.expected }, (_, i) => {
    const bad = faults.includes(i + 1),
      gap = absent || (bad && reason(e) === "missing_cycle");
    return (
      '<b class="' +
      (gap ? "gap" : bad ? "fault" : "") +
      '" title="Cycle ' +
      (i + 1) +
      (gap ? " missing" : bad ? " flagged" : " valid") +
      '">' +
      (i + 1) +
      "</b>"
    );
  }).join("");
  return (
    '<div class="cells">' +
    cells +
    '</div><div class="legend">' +
    (absent
      ? "All cycles missing"
      : reason(e) === "missing_cycle"
        ? "Dashed outline indicates a missing cycle"
        : reason(e)
          ? "Amber indicates a flagged cycle"
          : "All cycles passed") +
    "</div>"
  );
}
function choose(k, jump = false) {
  const index = filtered.findIndex((e) => key(e) === k);
  const e = filtered[index];
  for (const b of $("rows").querySelectorAll("button.row"))
    b.setAttribute("aria-pressed", String(b.dataset.key === k));
  $("detail").hidden = !e;
  if (!e) return;
  const held = e.status === "held";
  $("detail").innerHTML = `
 <div class="between top"><div><div class="line"><h2>${id(e)}</h2>${badge(held ? "Held" : "Accepted", held ? "amber" : "green")}</div><small>Engine details · ${e.split}.txt</small></div>
 <div class="pair"><button id="older" class="square" aria-label="Previous engine" ${index === 0 ? "disabled" : ""}>${icon("left")}</button><button id="newer" class="square" aria-label="Next engine" ${index === filtered.length - 1 ? "disabled" : ""}>${icon("right")}</button></div></div>
 <div class="evidence ${held ? "" : "good"}"><h3>${icon(held ? "alert" : "check")}${held ? label(e) : "Complete history"}</h3><p>${explanation(e)}</p></div>
 <div class="cover"><div class="between"><h3>Cycle coverage</h3><button id="evidence" class="link">View evidence ${icon("right")}</button></div>${coverage(e)}</div>
 <div class="values"><div><small>Expected</small><strong>${e.expected}</strong></div><div><small>Received</small><strong>${e.received}</strong></div><div><small>Eligible</small><strong>${eligible(e)}</strong></div></div>
 <div class="btns">${held ? '<button id="mark" class="btn ' + (reviewed.has(k) ? "green" : "primary") + '" aria-pressed="' + reviewed.has(k) + '">' + icon("tick") + (reviewed.has(k) ? "Reviewed · Undo" : "Mark reviewed") + "</button>" : ""}<button id="paired" class="btn white">${icon("compare")}Compare engine</button><button id="up" class="link">${icon("up")}Back to queue</button></div>`;
  function move(delta) {
    const target = key(filtered[index + delta]);
    offset = Math.floor((index + delta) / size) * size;
    renderRows(target);
    const b = $(delta > 0 ? "newer" : "older");
    (b.disabled ? $("detail") : b).focus({ preventScroll: true });
  }
  $("older").onclick = () => move(-1);
  $("newer").onclick = () => move(1);
  $("up").onclick = () => {
    $("queueHeading").scrollIntoView({ block: "start" });
    $("rows").querySelector("[aria-pressed=true]").focus({ preventScroll: true });
  };
  if (held) $("mark").onclick = () => mark(e);
  $("paired").onclick = () => compare(e);
  $("evidence").onclick = () => evidence(e);
  if (jump && isSmall()) {
    $("detail").focus({ preventScroll: true });
    $("detail").scrollIntoView({ block: "start" });
  }
}
function modal(title, html) {
  $("modalTitle").textContent = title;
  $("body").innerHTML = html;
  $("modal").showModal();
  $("modal").scrollTop = 0;
}
$("close").onclick = () => $("modal").close();
$("modal").onclick = (e) => {
  if (e.target === $("modal")) {
    const r = $("modal").getBoundingClientRect();
    if (e.clientX < r.left || e.clientX > r.right || e.clientY < r.top || e.clientY > r.bottom)
      $("modal").close();
  }
};
function evidence(e) {
  const findings = e.findings
    .map(
      (f) =>
        `<div><span>${f.cycle ? "Cycle " + f.cycle : "All cycles"}</span><span>${f.line ? "Line " + f.line : "No line"}</span><span>${esc(f.detail)}</span></div>`,
    )
    .join("");
  modal(
    id(e) + " · Evidence",
    `<h3>Manifest and source</h3><p>manifest.csv expects ${e.expected} cycles for engine ${e.engine} in ${e.split}.txt. The input contains ${e.received} rows.</p>
 ${findings ? '<div class="compare evidenceList"><div><span>Scope</span><span>First line</span><span>Detail</span></div>' + findings + "</div>" : "<p>No validation findings.</p>"}
 <h3>Decision</h3><p>${e.status === "held" ? "Hold this entire history and request a corrected source file. The dashboard cannot override a failed check." : "Accept all " + eligible(e) + " rows."}</p>
 <div class="modalBtns"><button class="btn primary" id="saveEvidence">${icon("download")}Export evidence</button></div>`,
  );
  $("saveEvidence").onclick = () =>
    saveJSON(run.run_id + "-" + id(e), {
      run_id: run.run_id,
      fingerprint: run.fingerprint,
      engine: e,
      review: reviewLabel(e),
    });
}
function compare(e) {
  const a = sample.incoming,
    b = sample.corrected;
  let text, metrics;
  if (e) {
    const [p, q] = [a, b].map((r) => r.engines.find((t) => key(t) === key(e)));
    text = reason(p) ? explanation(p) : "This history passed both runs.";
    metrics = [
      ["Finding", label(p), label(q)],
      ["Expected", p.expected, q.expected],
      ["Received", p.received, q.received],
      ["Eligible", eligible(p), eligible(q)],
    ];
  } else {
    text = {
      fleet:
        "Five duplicate readings conceal four missing cycles for ENG-007 and one for ENG-009. ENG-012 also has an invalid sensor reading.",
      toy: "One engine never arrived. Another has a missing cycle. A duplicate and an invalid reading account for two more holds.",
      fd001:
        "One repeated reading offsets one missing cycle. A third engine has a corrupt sensor reading. Both batches have the same total row count.",
    }[sample.name];
    metrics = [
      ["Rows received", a.raw_rows, b.raw_rows],
      ["Engines held", a.held_engines, b.held_engines],
      ["Accepted", a.accepted_engines, b.accepted_engines],
      ["Rows withheld", a.raw_rows - a.eligible_rows, b.raw_rows - b.eligible_rows],
      ["Eligible rows", a.eligible_rows, b.eligible_rows],
    ];
  }
  const next = stage === "incoming" ? "corrected" : "incoming";
  modal(
    e ? id(e) + " · Compare" : samples[sample.name][0] + " · Compare runs",
    `<h3>${e ? "Engine history" : fmt(b.visible - a.visible) + " more eligible rows after correction"}</h3><p>${text}</p>
 <div class="compare"><div><span>Measure</span><span>Incoming</span><span>Corrected</span></div>${metrics.map(([t, x, y]) => "<div><span>" + t + "</span><span>" + fmt(x) + '</span><span class="' + (x !== y ? "change" : "") + '">' + fmt(y) + "</span></div>").join("")}</div>
 <p>The corrected run uses a separate clean sample. Missing measurements are never guessed.</p>
 <div class="modalBtns"><button id="goLab" class="btn white">${icon("refresh")}Replay lab</button><button id="switch" class="btn primary">View ${next} ${e ? "engine" : "batch"}${icon("arrow")}</button></div>`,
  );
  $("goLab").onclick = () => {
    $("modal").close();
    page("lab");
  };
  $("switch").onclick = () => {
    $("modal").close();
    setStage(next, e && key(e));
    page("review");
    if (e) choose(key(e), true);
  };
}
$("compare").onclick = () => {
  if (sample) compare();
};
$("guide").onclick = () =>
  modal(
    "Using Flightline",
    `
<h3>1 · Find the missing engine</h3><p>Choose Fleet sample. The row count matches, but ENG-007 is absent. The manifest lists every expected engine and cycle. Select a row to inspect the decision.</p>
<h3>2 · Review the hold</h3><p>One failed check blocks the entire engine history. View evidence shows source line numbers when a line exists. Accepted histories supply the eligible rows.</p>
<h3>3 · Compare and replay</h3><p>Compare runs pairs a faulty sample with a clean reference. Replay lab verifies the corrected file twice in temporary Spark tables. It never writes to the primary lakehouse.</p>
<h3>4 · Keep a record</h3><p>Mark reviewed tracks progress in this tab. It never releases a held engine. Use Filters to show only pending holds. Export saves all filtered engines as CSV or both saved reports as JSON. Use / to search and Escape to close a menu. Each sample uses simulated data.</p>`,
  );
function saveFile(name, content, type) {
  const link = document.createElement("a");
  link.href = URL.createObjectURL(new Blob([content], { type }));
  link.download = name;
  link.click();
  setTimeout(() => URL.revokeObjectURL(link.href), 1000);
  closeMenus();
  toast("Exported " + name);
}
function saveJSON(name, obj) {
  saveFile(name + ".json", JSON.stringify(obj, null, 2) + "\n", "application/json");
}
$("report").onclick = () => {
  if (sample)
    saveJSON(sample.name + "-report", {
      ...sample,
      reviewed_holds: sample.incoming.engines.filter((e) => reviewLabel(e) === "reviewed").map(key),
      live_checks: jobs.filter((j) => j.name === sample.name && j.status !== "running"),
    });
};
$("csv").onclick = () => {
  const header = "run_id,split,engine,expected,received,eligible,status,finding,review";
  const lines = filtered.map((e) =>
    [
      run.run_id,
      e.split,
      e.engine,
      e.expected,
      e.received,
      eligible(e),
      e.status,
      reason(e) || "",
      reviewLabel(e),
    ].join(","),
  );
  saveFile(
    run.run_id + "-engines.csv",
    [header, ...lines, ""].join("\r\n"),
    "text/csv;charset=utf-8",
  );
};

function renderLab() {
  const r = sample.replay;
  $("lab").innerHTML = `<div class="grid">
 <div class="panel">
 <div class="labTitle"><h2>Replay the corrected batch</h2>${badge("Saved check", "blue")}</div>
 <p>What happens if the same file arrives twice? Both passes use the same run ID, <strong>${r.run_id}</strong>.</p>
 <div class="values"><div><small>First pass</small><strong>${fmt(r.first)}</strong></div><div><small>Second pass</small><strong>${fmt(r.second)}</strong></div><div><small>Unique rows</small><strong>${fmt(r.distinct)}</strong></div></div>
 <div class="proof green"><h3 class="line">${icon("check")}No duplicate readings</h3><p>One publication remained. The original publication time stayed the same.</p></div>
 <h3>Run a fresh check</h3>
 <p>Start Spark locally, publish the clean sample and replay it in a temporary Delta catalog. Allow a few minutes. You can keep reviewing while this runs.</p>
 <button class="btn primary" id="verify"></button><small class="hint" id="hint"></small>
 </div>
 <div class="panel"><div class="labTitle"><h2>Session history</h2><span class="mark blue">${icon("refresh")}</span></div><p>Last 10 checks on this local server</p><div id="sessions" aria-live="polite"></div></div></div>`;
  $("verify").onclick = start;
  updateJobs();
}
function updateJobs() {
  $("running").hidden = !activeJob();
  if (view !== "lab" || !sample) return;
  const busy = activeJob(),
    btn = $("verify");
  btn.disabled = busy || !sample.available;
  btn.innerHTML = busy
    ? '<i class="spin">' + icon("refresh") + "</i>Replay in progress"
    : icon("play") + "Run Spark replay";
  $("hint").textContent = !sample.available
    ? "Local FD001 files are missing. Review the saved results or choose another sample."
    : busy
      ? samples[jobs[0].name][0] + " is running. Only one replay can run at a time."
      : "Uses this computer only. The main lakehouse stays unchanged.";
  $("sessions").innerHTML = jobs.length
    ? jobs
        .map(
          (
            j,
            i,
          ) => `<div class="resultLine"><div><strong>${samples[j.name][0]}</strong><small>${new Date(j.started).toLocaleTimeString()}${j.seconds ? " · " + j.seconds + " s" : ""}</small></div>${badge({ running: "Running", failed: "Failed", verified: "Verified" }[j.status], { running: "blue", failed: "amber", verified: "green" }[j.status])}
 <p>${j.proof ? fmt(j.proof.distinct) + " unique rows after both passes. One publication." : esc(j.stage)}</p>${j.proof ? '<button class="link" data-job="' + i + '">' + icon("download") + "Save check</button>" : ""}</div>`,
        )
        .join("")
    : '<div class="empty"><h3>No live checks yet</h3><p>Start a replay to see its progress and measured result here.</p></div>';
  for (const b of $("sessions").querySelectorAll("button"))
    b.onclick = () => saveJSON(jobs[b.dataset.job].name + "-replay", jobs[b.dataset.job]);
}
let sequence = 0;
async function refresh() {
  const request = ++sequence;
  clearTimeout(poll);
  try {
    const result = await json("replays");
    if (request !== sequence) return;
    const old = activeJob();
    jobs = result;
    updateJobs();
    if (old && !activeJob()) toast("Replay " + (jobs[0]?.status || "ended") + " · See Replay lab");
    if (activeJob()) poll = setTimeout(refresh, 2500);
  } catch {
    if (request !== sequence) return;
    showProblem("Cannot reach the local replay service. Restart the server if needed and reload.");
    if (activeJob()) poll = setTimeout(refresh, 5000);
  }
}
async function start() {
  if (activeJob() || !sample.available) return;
  $("verify").disabled = true;
  showProblem("");
  try {
    await json("replays/" + sample.name, { method: "POST", headers: { "X-Flightline": "verify" } });
  } catch {
    showProblem("Replay could not start. Check local files and any running job, then try again.");
  }
  await refresh();
}
menuBatches();
load("fleet");
refresh();
