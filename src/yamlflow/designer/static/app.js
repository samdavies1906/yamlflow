/* yamlflow designer.
 *
 * Every form here is generated from /api/catalog, which the library builds from its
 * stage registry: Pydantic JSON Schemas plus docstrings. Nothing in this file knows
 * about particular stage types. The only special keys are the workflow structure itself
 * (steps of jobs, extract/transform/load, input) and the generic schema extensions
 * `x-ref` (stage | temp_table) and `x-ui` (sql).
 */
"use strict";

const CATEGORIES = ["extract", "transform", "load"];
// Bump when the saved workflow's shape changes (v2: steps / parallel groups, no
// variables, connections, catalogs or spark sections).
const STORAGE_KEY = "yamlflow-designer:v2";

const ENGINE_KEY = "yamlflow-designer:engine";
// Catalog shapes (schema.CATALOG_FORMAT) this page can drive.
const CATALOG_FORMATS = [1];

const S = {
  catalog: null,
  engine: null, // label of the engine version in use, from /api/engines
  engines: [],
  wf: null,
  open: new WeakSet(), // expanded stage objects
};

// Shared with the docs site: h(), isEmpty, showScalar, resolve(), analyze() live in common.js.
let uid = 0;
const nextId = () => `f${++uid}`;

/** Text box value -> number / bool / string, keeping ${VARS} as strings. */
function parseScalar(text, { bools = false } = {}) {
  const t = text.trim();
  if (t === "") return undefined;
  if (/^-?\d+$/.test(t)) return parseInt(t, 10);
  if (/^-?\d*\.\d+$/.test(t)) return parseFloat(t);
  if (bools && (t === "true" || t === "false")) return t === "true";
  return text;
}

// ------------------------------------------------------------------ field editors
/**
 * One editor for one schema node.
 * value: current value; set(v): store a new value (undefined removes the key).
 * ctx: {root, refs: {stages, tempTables}, category}
 */
function editor(schema, value, set, ctx, id) {
  const a = analyze(schema, ctx.root);
  const ref = a["x-ref"];
  if (ref === "stage") return refSelect(ctx.refs.stages, value, set, id, "Pick a stage");
  if (ref === "temp_table" && ctx.category === "extract")
    return refSelect(ctx.refs.tempTables, value, set, id, "Pick a temp table another job loads");

  switch (a.kind) {
    case "enum": {
      const sel = h("select", { id, onchange: (e) => set(e.target.value === "" ? undefined : JSON.parse(e.target.value)) },
        h("option", { value: "" }, a.default !== undefined ? `default (${showScalar(a.default)})` : "—"),
        a.values.map((v) => h("option", { value: JSON.stringify(v), selected: value === v }, String(v))));
      return sel;
    }
    case "bool":
      return h("select", { id, onchange: (e) => set(e.target.value === "" ? undefined : e.target.value === "true") },
        h("option", { value: "" }, a.default !== undefined ? `default (${a.default})` : "—"),
        h("option", { value: "true", selected: value === true }, "true"),
        h("option", { value: "false", selected: value === false }, "false"));
    case "string":
      if (isCode(a))
        return h("textarea", { id, class: "code", spellcheck: "false", value: value ?? "", placeholder: placeholder(a),
          oninput: (e) => set(e.target.value || undefined) });
      return h("input", { id, value: value ?? "", placeholder: placeholder(a), autocomplete: "off",
        oninput: (e) => set(e.target.value === "" ? undefined : e.target.value) });
    case "scalar":
    case "any":
      return h("input", { id, value: showScalar(value), placeholder: placeholder(a), autocomplete: "off",
        oninput: (e) => set(parseScalar(e.target.value, { bools: a.kind === "any" })) });
    case "list":
    case "strlist":
      return listEditor(Array.isArray(value) ? value : value === undefined ? [] : [value], set, a, id);
    case "objlist":
      return objListEditor(value || [], set, a.items, ctx);
    case "object":
      return objectEditor(a, value, set, ctx);
    case "map":
      return mapEditor(value || {}, set, a.values, ctx, id);
    case "tagged":
      return taggedEditor(a, value, set, ctx);
    case "union":
      return h("input", { id, value: showScalar(value), placeholder: placeholder(a),
        oninput: (e) => set(parseScalar(e.target.value, { bools: true })) });
  }
}

function placeholder(a) {
  if (a.default !== undefined && a.default !== null && !isEmpty(a.default)) return `default: ${showScalar(a.default)}`;
  return a.examples ? String(a.examples[0]) : "";
}

function refSelect(names, value, set, id, prompt) {
  names = names || [];
  const all = [...new Set([...names, ...(value && !names.includes(value) ? [value] : [])])];
  return h("select", { id, onchange: (e) => set(e.target.value || undefined) },
    h("option", { value: "" }, all.length ? prompt : "(nothing available yet)"),
    all.map((n) => h("option", { value: n, selected: n === value }, n)));
}

function listEditor(items, set, a, id) {
  const box = h("div", { class: "list" });
  const emit = () => set(items.length ? [...items] : undefined);
  const paint = () => {
    box.replaceChildren(
      ...items.map((v, i) =>
        h("div", { class: "inline" },
          isCode(a)
            ? h("textarea", { class: "code", spellcheck: "false", value: v ?? "",
                oninput: (e) => { items[i] = e.target.value; emit(); } })
            : h("input", { value: showScalar(v), autocomplete: "off",
                oninput: (e) => { items[i] = a.items && a.items.kind === "scalar" ? parseScalar(e.target.value) : e.target.value; emit(); } }),
          h("button", { type: "button", class: "ghost danger", title: "Remove", onclick: () => { items.splice(i, 1); emit(); paint(); } }, "✕"))),
      h("div", {}, h("button", { type: "button", class: "ghost", id: items.length ? undefined : id,
        onclick: () => { items.push(""); paint(); box.querySelectorAll("input, textarea").forEach((x, i, l) => i === l.length - 1 && x.focus()); } }, "+ add")));
  };
  paint();
  return box;
}

function objListEditor(items, set, itemSchema, ctx) {
  const box = h("div", { class: "list" });
  const emit = () => set(items.length ? items : undefined);
  const paint = () => {
    box.replaceChildren(
      ...items.map((v, i) =>
        h("div", { class: "subform" },
          h("div", { class: "inline" }, h("strong", {}, `#${i + 1}`),
            h("button", { type: "button", class: "ghost danger", onclick: () => { items.splice(i, 1); emit(); paint(); } }, "Remove")),
          editor(itemSchema, v, (nv) => { items[i] = nv ?? {}; emit(); }, ctx))),
      h("div", {}, h("button", { type: "button", class: "ghost", onclick: () => { items.push({}); emit(); paint(); } }, "+ add")));
  };
  paint();
  return box;
}

function objectEditor(a, value, set, ctx) {
  const box = h("div", {});
  const paint = () => {
    if (value === undefined && a.nullable) {
      box.replaceChildren(h("button", { type: "button", class: "ghost", onclick: () => { value = {}; set(value); paint(); } }, `+ ${a.title || "add"}`));
      return;
    }
    value = value || {};
    const grid = fieldGrid(a, value, (k, v) => { if (v === undefined) delete value[k]; else value[k] = v; set(value); }, ctx);
    box.replaceChildren(h("div", { class: "subform" }, grid,
      a.nullable ? h("div", {}, h("button", { type: "button", class: "ghost danger", onclick: () => { value = undefined; set(undefined); paint(); } }, "Remove")) : null));
  };
  paint();
  return box;
}

function taggedEditor(a, value, set, ctx) {
  const box = h("div", { class: "list" });
  const tagOf = (o) => (o.properties[a.prop].const ?? (o.properties[a.prop].enum || [])[0]);
  const paint = () => {
    const current = a.options.find((o) => value && tagOf(o) === value[a.prop]);
    const sel = h("select", { onchange: (e) => { value = e.target.value ? { [a.prop]: e.target.value } : undefined; set(value); paint(); } },
      h("option", { value: "" }, `Choose ${a.prop}…`),
      a.options.map((o) => h("option", { value: tagOf(o), selected: current === o }, tagOf(o))));
    const parts = [sel];
    if (current) {
      const sub = { ...current, properties: { ...current.properties } };
      delete sub.properties[a.prop];
      if (current.description) parts.push(h("p", { class: "hint" }, current.description));
      const tag = tagOf(current);
      parts.push(fieldGrid(sub, value, (k, v) => { if (v === undefined) delete value[k]; else value[k] = v; set(value); },
        { ...ctx, doc: ctx.doc ? `${ctx.doc}.${tag}` : undefined }));
    }
    box.replaceChildren(...parts);
  };
  paint();
  return box;
}

function mapEditor(obj, set, valueSchema, ctx, id) {
  const entries = Object.entries(obj);
  const box = h("div", { class: "list" });
  const emit = () => {
    const out = {};
    for (const [k, v] of entries) if (k) out[k] = v;
    set(Object.keys(out).length ? out : undefined);
  };
  const complex = ["object", "objlist", "map", "tagged"].includes(valueSchema.kind);
  const paint = () => {
    box.replaceChildren(
      ...entries.map((entry, i) => {
        const key = h("input", { value: entry[0], placeholder: "key", autocomplete: "off", oninput: (e) => { entry[0] = e.target.value; emit(); } });
        const del = h("button", { type: "button", class: "ghost danger", title: "Remove", onclick: () => { entries.splice(i, 1); emit(); paint(); } }, "✕");
        const val = complex
          ? editor(valueSchema, entry[1], (v) => { entry[1] = v; emit(); }, ctx)
          : h("input", { value: showScalar(entry[1]), placeholder: "value", autocomplete: "off",
              oninput: (e) => { entry[1] = parseScalar(e.target.value, { bools: true }) ?? ""; emit(); } });
        return complex ? h("div", { class: "subform" }, h("div", { class: "inline" }, key, del), val) : h("div", { class: "inline" }, key, val, del);
      }),
      h("div", {}, h("button", { type: "button", class: "ghost", id: entries.length ? undefined : id, onclick: () => { entries.push(["", complex ? {} : ""]); paint(); } }, "+ add")));
  };
  paint();
  return box;
}



// ------------------------------------------------------------------ cross-field rules
/**
 * The engine publishes each model's cross-field rules as `x-rules` (see yamlflow/rules.py).
 * This is the only place they are interpreted. They are never hard-coded per stage:
 *   one_of        {groups: [[f..], ..], required}  using one group hides the others
 *   any_of        {fields}                         at least one must be given
 *   only_when     {fields, when}                   hidden unless `when` holds
 *   required_when {fields, when}                   required while `when` holds
 * `when` maps a field to the allowed values, or to {given: true} / {given: false}
 * (the field is set / is not set).
 * A field that already has a value is never hidden, so the engine's error about it
 * stays fixable.
 */
function ruleState(schema, value) {
  const props = schema.properties || {};
  const given = (k) => !isEmpty(value?.[k]);
  const effective = (k) => (value?.[k] !== undefined ? value[k] : props[k]?.default);
  const holds = (when) => Object.entries(when).every(([k, allowed]) =>
    Array.isArray(allowed) ? allowed.includes(effective(k)) : allowed.given === false ? !given(k) : given(k));
  const hidden = new Set();
  const required = new Set();
  const notes = [];
  const names = (fs) => fs.join(" / ");
  for (const r of schema["x-rules"] || []) {
    if (r.kind === "one_of") {
      const used = r.groups.filter((g) => g.some(given));
      if (used.length === 1) r.groups.filter((g) => g !== used[0]).flat().forEach((f) => hidden.add(f));
      else notes.push(`${r.required ? "Give" : "Optionally give"} one of: ${r.groups.map(names).join("  or  ")}`);
      if (used.length > 1) notes.push("Only one of these may be set; clear the others.");
    } else if (r.kind === "any_of") {
      if (!r.fields.some(given)) notes.push(`Give at least one of: ${names(r.fields)}`);
    } else if (r.kind === "only_when") {
      if (!holds(r.when)) r.fields.forEach((f) => hidden.add(f));
    } else if (r.kind === "required_when") {
      if (holds(r.when)) r.fields.forEach((f) => required.add(f));
    }
  }
  for (const k of [...hidden]) if (given(k) || required.has(k)) hidden.delete(k);
  return { hidden, required, notes };
}

/** All properties of an object schema as labelled fields. Unset optional ones fold away. */
function fieldGrid(schema, value, setKey, ctx, { exclude = [], fold = true } = {}) {
  const props = Object.entries(schema.properties || {}).filter(([k]) => !exclude.includes(k));
  const required = new Set(schema.required || []);
  const main = h("div", { class: "grid" });
  const more = h("div", { class: "grid" });
  const notes = h("div", { class: "rule-notes" });
  const fields = {};
  const update = () => {
    const st = ruleState(schema, value);
    for (const [key, f] of Object.entries(fields)) {
      f.el.hidden = st.hidden.has(key);
      f.star.hidden = !(required.has(key) || st.required.has(key));
      // A field that becomes required moves out of "More options".
      if (st.required.has(key) && f.el.parentNode === more) main.append(f.el);
    }
    const shown = [...more.children].filter((c) => !c.hidden).length;
    summary.textContent = `More options (${shown})`;
    details.hidden = shown === 0;
    notes.replaceChildren(...st.notes.map((n) => h("div", {}, n)));
  };
  const set = (k, v) => { setKey(k, v); update(); };
  for (const [key, prop] of props) {
    const a = analyze(prop, ctx.root);
    const id = nextId();
    const wide = ["object", "objlist", "map", "tagged", "list", "strlist"].includes(a.kind) || isCode(a);
    const star = h("span", { class: "req", title: "required" }, "*");
    const doc = ctx.doc ? `${ctx.doc}.${key}` : undefined;
    const el = h("div", { class: `field${wide ? " wide" : ""}`, "data-doc": doc },
      h("label", { for: id }, key, star),
      editor(prop, value?.[key], (v) => set(key, v), { ...ctx, doc }, id),
      a.description ? h("div", { class: "desc" }, a.description) : null);
    fields[key] = { el, star };
    const visible = !fold || required.has(key) || !isEmpty(value?.[key]);
    (visible ? main : more).append(el);
  }
  const summary = h("summary", {});
  const details = h("details", { class: "more" }, summary, more);
  update();
  return h("div", {}, notes, main, more.children.length ? details : null);
}

// ------------------------------------------------------------------ workflow model
function blankWorkflow() {
  return { name: "my_workflow", jobs: [blankJob("job_1")] };
}
function blankJob(name) {
  return { name, extract: [], transform: [], load: [] };
}

// `jobs:` mirrors the YAML: a list of steps run top to bottom. A step is a job, or
// {parallel: [jobs]} whose jobs start together.
const stepJobs = (step) => (step && step.parallel ? step.parallel : [step]);
const allJobs = () => S.wf.jobs.flatMap(stepJobs);
function setStep(i, jobs) {
  if (!jobs.length) S.wf.jobs.splice(i, 1);
  else S.wf.jobs[i] = jobs.length === 1 ? jobs[0] : { parallel: jobs };
}
function newJobName() { return uniqueName("job", new Set(allJobs().map((j) => j.name))); }

/** Move a job from step `si` to step `ti`; a target before the first or after the last is a new step. */
function moveJob(job, si, ti) {
  const from = stepJobs(S.wf.jobs[si]).filter((j) => j !== job);
  if (ti < 0 || ti >= S.wf.jobs.length) {
    setStep(si, from);
    if (ti < 0) S.wf.jobs.unshift(job); else S.wf.jobs.push(job);
  } else {
    const to = [...stepJobs(S.wf.jobs[ti]), job];
    setStep(ti, to);
    setStep(si, from); // after: removing an empty step shifts indexes after it
  }
}
const stageName = (st, cat, i) => st.name || `${cat}_${i + 1}`;

function tempTablesLoaded(exceptJob) {
  const out = [];
  for (const job of allJobs())
    if (job !== exceptJob)
      for (const st of job.load || []) if (st.type === "temp" && st.table) out.push(st.table);
  return out;
}

function stageDef(cat, type) {
  return (S.catalog.stages[cat] || []).find((e) => e.type === type || e.aliases.includes(type));
}

function uniqueName(base, taken) {
  let n = 1;
  while (taken.has(`${base}_${n}`)) n++;
  return `${base}_${n}`;
}

// ------------------------------------------------------------------ rendering
// Re-rendering inside a blur/change handler while a click is also re-rendering throws,
// so renders are batched to the next animation frame.
let renderQueued = false;
function render() {
  if (renderQueued) return;
  renderQueued = true;
  requestAnimationFrame(() => { renderQueued = false; paintEditor(); });
}

function paintEditor() {
  const root = document.getElementById("editor");
  const y = window.scrollY;
  // The steps sit on one line (the track), as they run: top to bottom.
  const steps = h("div", { class: "steps-track" }, gap(0), ...S.wf.jobs.flatMap((st, si) => [stepBlock(st, si), gap(si + 1)]));
  root.replaceChildren(workflowCard(), runOrderCard(), steps,
    h("div", { class: "card" }, h("button", { type: "button", class: "primary", onclick: () => {
      S.wf.jobs.push(blankJob(newJobName())); render(); changed(); } }, "+ Add step"),
      h("p", { class: "hint" }, "Steps run top to bottom; each starts when the one above has finished. " +
        "Drag a step or job (⠿) onto another step to run them in parallel, or between steps to make it a step of its own. " +
        "A job can only read temp tables loaded in an earlier step.")));
  window.scrollTo(0, y);
}

function workflowCard() {
  // Fields and help text come from the engine's WorkflowConfig model.
  const wf = S.wf;
  const top = S.catalog.workflow_fields;
  return h("div", { class: "card" }, h("h2", { "data-doc": "workflow" }, "Workflow"),
    fieldGrid(top, wf, (k, v) => { if (v === undefined) delete wf[k]; else wf[k] = v; changed(); }, { root: top, refs: {}, doc: "workflow" },
      { fold: false, exclude: ["engine"] }),
    top.properties?.engine ? h("p", { class: "hint", "data-doc": "workflow.engine" },
      "The file is stamped ", h("code", {}, `engine: ${S.catalog.version}`), ", the version picked at the top, which checks it.") : null,
    h("p", { class: "hint" }, "Connections and Iceberg catalogs are set on each stage. Spark settings are given when the job is submitted."));
}




// ------------------------------------------------------------------ drag and drop
// Drag a step (its ⠿ handle) or a job (the ⠿ on its card). Drop it on a step to run it in
// parallel with that step's jobs, or on the gap between steps to make it a step of its own.
let drag = null; // {kind: "step" | "job", si, job}

function startDrag(e, what, card) {
  drag = what;
  e.dataTransfer.effectAllowed = "move";
  e.dataTransfer.setData("text/plain", what.kind);
  if (card) e.dataTransfer.setDragImage(card, 20, 20);
  document.body.classList.add("dragging");
}
function endDrag() {
  drag = null;
  document.body.classList.remove("dragging");
  document.querySelectorAll(".drop-over").forEach((el) => el.classList.remove("drop-over"));
}

/** target: {merge: stepIndex} joins that step; {gap: i} becomes a new step before step i. */
function applyDrop(target) {
  if (!drag) return;
  // Work on arrays of jobs; the source keeps its slot (emptied) so indexes stay valid.
  const steps = S.wf.jobs.map((st) => [...stepJobs(st)]);
  const moving = drag.kind === "step" ? steps[drag.si] : [drag.job];
  steps[drag.si] = drag.kind === "step" ? [] : steps[drag.si].filter((j) => j !== drag.job);
  if ("merge" in target) steps[target.merge].push(...moving);
  else steps.splice(target.gap, 0, [...moving]);
  S.wf.jobs = steps.filter((a) => a.length).map((a) => (a.length === 1 ? a[0] : { parallel: a }));
  endDrag();
  render(); changed();
}

function dropZone(el, target, canDrop = () => true) {
  el.addEventListener("dragover", (e) => {
    if (!drag || !canDrop()) return;
    e.preventDefault(); e.stopPropagation();
    e.dataTransfer.dropEffect = "move";
    document.querySelectorAll(".drop-over").forEach((x) => x !== el && x.classList.remove("drop-over"));
    el.classList.add("drop-over");
  });
  el.addEventListener("dragleave", (e) => { if (!el.contains(e.relatedTarget)) el.classList.remove("drop-over"); });
  el.addEventListener("drop", (e) => { e.preventDefault(); e.stopPropagation(); applyDrop(target); });
  return el;
}

function gap(i) {
  // A gap next to the dragged step itself would change nothing.
  const pointless = () => drag.kind === "step" && (i === drag.si || i === drag.si + 1);
  return dropZone(h("div", { class: "step-gap", "data-label": "Drop here to run as its own step" }), { gap: i },
    () => !pointless());
}

/** Compact, draggable overview of the run order, above the full job cards. */
function runOrderCard() {
  const n = S.wf.jobs.length;
  const rows = [];
  const outlineGap = (i) => {
    const el = gap(i);
    el.classList.add("outline-gap");
    return el;
  };
  rows.push(outlineGap(0));
  S.wf.jobs.forEach((step, si) => {
    const jobs = stepJobs(step);
    const row = h("div", { class: `outline-step${jobs.length > 1 ? " parallel" : ""}`,
        "data-label": `Run in parallel with step ${si + 1}` },
      h("span", { class: "drag-handle", draggable: "true", title: "Drag the whole step",
        ondragstart: (e) => startDrag(e, { kind: "step", si }, e.target.closest(".outline-step")), ondragend: endDrag }, "⠿"),
      h("strong", {}, `Step ${si + 1}`),
      h("span", { class: "step-note" }, jobs.length > 1 ? "in parallel:" : ""),
      jobs.map((job) => h("span", { class: "pill job-pill", draggable: "true", title: "Drag this job",
        ondragstart: (e) => { e.stopPropagation(); startDrag(e, { kind: "job", si, job }, e.target); }, ondragend: endDrag,
        onclick: () => document.querySelectorAll(".job")[allJobs().indexOf(job)]?.scrollIntoView({ behavior: "smooth", block: "start" }) },
        job.name)));
    rows.push(dropZone(row, { merge: si }, () => !(drag.si === si && (drag.kind === "step" || jobs.length === 1))));
    rows.push(outlineGap(si + 1));
  });
  return h("div", { class: "card run-order" },
    h("div", { class: "card-head", "data-doc": "workflow.jobs" }, h("h2", {}, "Run order"),
      h("span", { class: "hint" }, n > 1 ? "Steps run top to bottom. Drag a job or step onto another step to run them together, or between steps to split it out." : "")),
    h("div", { class: "track" }, rows));
}

function stepBlock(step, si) {
  const jobs = stepJobs(step);
  const n = S.wf.jobs.length;
  const swap = (d) => { const t = si + d; if (t < 0 || t >= n) return; [S.wf.jobs[si], S.wf.jobs[t]] = [S.wf.jobs[t], S.wf.jobs[si]]; render(); changed(); };
  const section = h("section", { class: `step${jobs.length > 1 ? " parallel" : ""}`,
      "data-label": `Drop to run in parallel with step ${si + 1}` },
    h("div", { class: "step-head", "data-doc": jobs.length > 1 ? "parallel" : "workflow.jobs" },
      h("span", { class: "drag-handle", draggable: "true", title: "Drag onto another step to run in parallel with it, or between steps to reorder",
        ondragstart: (e) => startDrag(e, { kind: "step", si }, e.target.closest(".step")), ondragend: endDrag }, "⠿"),
      h("h3", {}, `Step ${si + 1}`),
      h("span", { class: "step-note" }, jobs.length > 1
        ? `${jobs.length} jobs start together${si + 1 < n ? `; step ${si + 2} waits for all of them` : ""}`
        : si === 0 ? "runs first" : `starts when step ${si} has finished`),
      h("span", { style: "flex:1" }),
      h("button", { type: "button", class: "ghost", title: "Move step up", onclick: () => swap(-1) }, "↑"),
      h("button", { type: "button", class: "ghost", title: "Move step down", onclick: () => swap(1) }, "↓"),
      h("button", { type: "button", class: "ghost", onclick: () => {
          setStep(si, [...jobs, blankJob(newJobName())]); render(); changed(); } }, "+ Parallel job")),
    h("div", { class: "step-jobs" }, jobs.map((job) => jobCard(job, si, jobs))));
  // Dropping a step on itself, or a job on the step it's already alone in, changes nothing.
  return dropZone(section, { merge: si }, () => !(drag.si === si && (drag.kind === "step" || jobs.length === 1)));
}

function jobCard(job, si, siblings) {
  const schema = S.catalog.job_fields;
  const last = S.wf.jobs.length - 1;
  return h("div", { class: "card job" },
    h("div", { class: "card-head", "data-doc": "job" },
      h("span", { class: "drag-handle", draggable: "true", title: "Drag onto another step to run in parallel with it, or between steps to make it its own step",
        ondragstart: (e) => { e.stopPropagation(); startDrag(e, { kind: "job", si, job }, e.target.closest(".job")); }, ondragend: endDrag }, "⠿"),
      h("input", { class: "job-name", value: job.name, "aria-label": "Job name", "data-doc": "job.name", onchange: (e) => {
          job.name = e.target.value.trim() || job.name; render(); changed(); } }),
      h("span", { style: "flex:1" }),
      h("button", { type: "button", class: "ghost", title: si === 0 ? "Move to a new first step" : `Move into step ${si}`,
        onclick: () => { moveJob(job, si, si - 1); render(); changed(); } }, "↑"),
      h("button", { type: "button", class: "ghost", title: si === last ? "Move to a new last step" : `Move into step ${si + 2}`,
        onclick: () => { moveJob(job, si, si + 1); render(); changed(); } }, "↓"),
      siblings.length > 1 ? h("button", { type: "button", class: "ghost", title: "Run on its own, as a new step after this one",
        onclick: () => { setStep(si, siblings.filter((j) => j !== job)); S.wf.jobs.splice(si + 1, 0, job); render(); changed(); } }, "⇥ own step") : null,
      h("button", { type: "button", class: "ghost", title: "Duplicate (runs in parallel with this job)", onclick: () => {
          const copy = structuredClone(job); copy.name = uniqueName(job.name, new Set(allJobs().map((j) => j.name)));
          for (const st of copy.load) if (st.type === "temp") delete st.table;
          setStep(si, [...siblings, copy]); render(); changed(); } }, "⧉"),
      h("button", { type: "button", class: "ghost danger", title: "Delete job", onclick: () => {
          if (!confirm(`Delete job ${job.name}?`)) return; setStep(si, siblings.filter((j) => j !== job)); render(); changed(); } }, "✕")),
    h("details", { class: "more", style: "margin-top:8px" }, h("summary", {}, "Job settings"),
      fieldGrid(schema, job, (k, v) => { if (v === undefined) delete job[k]; else job[k] = v; changed(); }, { root: schema, refs: {}, doc: "job" },
        { fold: false })),
    CATEGORIES.map((cat) => sectionBlock(job, cat)));
}

function chip(label, on, toggle) {
  const input = h("input", { type: "checkbox", checked: on });
  const el = h("label", { class: `chip${on ? " on" : ""}` }, input, label);
  input.addEventListener("change", () => { el.classList.toggle("on", input.checked); toggle(input.checked); });
  return el;
}

function sectionBlock(job, cat) {
  job[cat] = job[cat] || [];
  const list = job[cat];
  const defs = S.catalog.stages[cat] || [];
  const add = h("select", { "aria-label": `Add ${cat} stage`, onchange: (e) => {
      const type = e.target.value; if (!type) return;
      const st = { type };
      if (cat === "extract") {
        const taken = new Set(job.extract.map((s) => s.name));
        st.name = uniqueName(type, taken);
      }
      list.push(st); S.open.add(st); render(); changed(); } },
    h("option", { value: "" }, `+ Add ${cat}…`),
    defs.map((d) => h("option", { value: d.type, title: d.description }, `${d.type}: ${d.title}`)));
  const required = cat !== "transform";
  return h("div", { class: `section ${cat}` },
    h("div", { class: "section-head" }, h("h3", { "data-doc": cat }, cat), add),
    list.length ? list.map((st, i) => stageCard(job, cat, st, i))
      : h("div", { class: "empty" }, required ? `A job needs at least one ${cat} stage.` : "No transforms: loads receive the extract directly."));
}

function earlierStages(job, cat, index) {
  const names = job.extract.map((s, i) => stageName(s, "extract", i));
  if (cat === "extract") return [];
  const ts = job.transform.map((s, i) => stageName(s, "transform", i));
  return cat === "transform" ? [...names, ...ts.slice(0, index)] : [...names, ...ts];
}

function stageCard(job, cat, st, i) {
  const def = stageDef(cat, st.type);
  const list = job[cat];
  const open = S.open.has(st);
  const name = stageName(st, cat, i);
  const toggle = () => { open ? S.open.delete(st) : S.open.add(st); render(); };
  const move = (d) => { const t = i + d; if (t < 0 || t >= list.length) return; [list[i], list[t]] = [list[t], list[i]]; render(); changed(); };
  const head = h("div", { class: "stage-head", "data-doc": def ? `${cat}.${def.type}` : cat,
      onclick: (e) => { if (!e.target.closest("button")) toggle(); } },
    h("span", { "aria-hidden": "true" }, open ? "▾" : "▸"),
    h("span", { class: "type" }, st.type),
    h("span", { class: "title" }, name, def ? h("small", {}, def.title) : h("small", {}, "unknown type")),
    h("button", { type: "button", class: "ghost", title: "Move up", onclick: () => move(-1) }, "↑"),
    h("button", { type: "button", class: "ghost", title: "Move down", onclick: () => move(1) }, "↓"),
    h("button", { type: "button", class: "ghost danger", title: "Remove stage", onclick: () => { list.splice(i, 1); render(); changed(); } }, "✕"));
  if (!open) return h("div", { class: `stage ${cat}` }, head);

  const refs = {
    stages: earlierStages(job, cat, i),
    tempTables: tempTablesLoaded(job),
  };
  const ctx = { root: def ? def.schema : {}, refs, category: cat, doc: def ? `${cat}.${def.type}` : undefined };
  const set = (k, v) => { if (v === undefined) delete st[k]; else st[k] = v; changed(); };
  const body = h("div", { class: "stage-body" });
  if (def?.description) body.append(h("p", { class: "about" }, def.description));

  const nameId = nextId();
  body.append(h("div", { class: "grid" },
    h("div", { class: "field", "data-doc": "stage.name" },
      h("label", { for: nameId }, "name", cat === "extract" ? h("span", { class: "req" }, "*") : null),
      h("input", { id: nameId, value: st.name ?? "", placeholder: cat === "extract" ? "" : name, autocomplete: "off",
        onchange: (e) => { set("name", e.target.value.trim() || undefined); render(); } }),
      h("div", { class: "desc" }, cat === "extract" ? "How transforms, loads and SQL refer to this data." : "Optional; shown in logs.")),
    cat !== "extract" ? inputField(st, cat, i, refs.stages, set, def?.inputs, allJobs().indexOf(job)) : null));

  // description sits with name and input, above the type's own options.
  const common = S.catalog.stage_fields;
  const commonCtx = { root: common, refs, doc: "stage" };
  const others = Object.keys(common.properties || {}).filter((k) => k !== "description");
  body.append(fieldGrid(common, st, set, commonCtx, { exclude: others, fold: false }));

  if (def) body.append(fieldGrid(def.schema, st, set, ctx));
  else body.append(h("p", { class: "hint" }, `“${st.type}” is not a registered ${cat} type in this engine version.`));

  body.append(h("details", { class: "more" }, h("summary", {}, "Stage settings"),
    fieldGrid(common, st, set, commonCtx, { exclude: ["input", "description"], fold: false })));
  return h("div", { class: `stage ${cat}` }, head, body);
}

/**
 * The stage's `input:`. The widget follows the type's input limits from the catalog:
 * a single dropdown for one-input stages, chips for stages that take several.
 */
function inputField(st, cat, i, names, set, limits = { min: 1, max: 1, text: "takes exactly 1 input" }, ji = 0) {
  const selected = new Set(st.input === undefined ? [] : [].concat(st.input));
  // What the stage reads when `input` is left empty. The engine works this out
  // (JobConfig.input_plan) and sends it with every preview refresh; until then, or if
  // the file doesn't parse, fall back to describing the rule.
  const fallback = cat === "transform" ? (i === 0 ? "the extract (when there is one)" : "the previous transform") : "the job's output (last transform)";
  let dflt = fallback;
  let noDefault = false;
  const fromPlan = () => {
    const plan = S.inputs?.[ji]?.[cat]?.[i];
    noDefault = false;
    if (!plan) { dflt = fallback; return; }
    if (plan.length) { dflt = plan.join(", "); return; }
    if (limits.min > 0) noDefault = true;
    dflt = limits.min > 0 ? "none" : "no input (refer to stages by name in SQL)";
  };
  const single = limits.max === 1;
  const id = nextId();
  const box = h("div", {});
  const desc = h("div", { class: "desc" });
  const update = () => { const v = [...selected]; set("input", v.length === 0 ? undefined : v.length === 1 ? v[0] : v); };
  const paint = () => {
    fromPlan();
    const n = selected.size;
    // Several picked on a one-input stage (e.g. imported YAML): keep chips so they can be unticked.
    if (single && n <= 1) {
      box.replaceChildren(h("select", { id, onchange: (e) => { selected.clear(); if (e.target.value) selected.add(e.target.value); update(); } },
        h("option", { value: "" }, `default: ${dflt}`),
        names.map((nm) => h("option", { value: nm, selected: selected.has(nm) }, nm))));
    } else if (names.length) {
      box.replaceChildren(h("div", { class: "chips" }, names.map((nm) =>
        chip(nm, selected.has(nm), (on) => { on ? selected.add(nm) : selected.delete(nm); update(); paint(); }))));
    } else {
      box.replaceChildren(h("div", { class: "empty" }, "No earlier stages."));
    }
    hint();
  };
  // Only the text changes when a new plan arrives; the picker itself stays put.
  const hint = () => {
    const n = selected.size;
    const tooMany = limits.max !== null && n > limits.max;
    const tooFew = n > 0 && n < limits.min;
    const missing = n === 0 && noDefault;
    if (single && n <= 1) {
      const first = box.querySelector("select option");
      if (first) first.textContent = noDefault ? "pick an input" : `default: ${dflt}`;
    }
    desc.className = tooMany || tooFew || missing ? "desc warn" : "desc";
    if (missing) {
      desc.textContent = `This stage ${limits.text}. There is no default here (the job has several extracts), so pick one.`;
      return;
    }
    // With an explicit input the plan just echoes it, so only describe the default when empty.
    desc.textContent = single
      ? `This stage ${limits.text}.` + (n === 0 ? ` Default: ${dflt}.` : "") + (tooMany ? ` ${n} are picked; untick all but one.` : "")
      : `This stage ${limits.text}; tick each one.` + (n === 0 && limits.min < 2 ? ` Default: ${dflt}.` : "") +
        (tooFew ? ` ${n} picked so far.` : "");
  };
  paint();
  inputHints.add(() => { if (!desc.isConnected) return false; fromPlan(); hint(); return true; });
  return h("div", { class: "field wide", "data-doc": "stage.input" }, h("label", { for: id }, "input"), box, desc);
}

// ------------------------------------------------------------------ preview & validation
let timer = null;
let seq = 0;
function changed() {
  localStorage.setItem(STORAGE_KEY, JSON.stringify(S.wf));
  clearTimeout(timer);
  timer = setTimeout(refresh, 300);
}

// Input fields on screen, re-labelled whenever the engine sends a new input plan.
const inputHints = new Set();
function updateInputHints() {
  for (const fn of [...inputHints]) if (!fn()) inputHints.delete(fn);
}

/** A field edited as code (SQL, a script): a multi-line, monospaced box. */
function isCode(a) { return a["x-ui"] === "sql" || a["x-ui"] === "code"; }

/** URL of an endpoint of the engine version in use (this server answers or proxies). */
const api = (path, engine = S.engine) => `/e/${encodeURIComponent(engine)}${path}`;

async function refresh() {
  const mine = ++seq;
  S.wf.engine = S.catalog.version; // the stamp: always the version that validated it
  const res = await fetch(api("/api/render"), { method: "POST", headers: { "content-type": "application/json" },
    body: JSON.stringify({ workflow: S.wf }) });
  if (mine !== seq) return; // a newer edit is in flight
  if (!res.ok) { showStatus("bad", `✕ Engine ${S.engine} did not answer (${res.status}). Pick another version or try again.`); return; }
  const out = await res.json();
  S.yaml = out.yaml;
  S.inputs = out.inputs;
  updateInputHints();
  document.getElementById("tab-yaml").textContent = out.yaml;
  showStatus(out.ok ? "ok" : "bad",
    `${out.ok ? "✓ Valid workflow." : `✕ ${out.errors.length} problem${out.errors.length === 1 ? "" : "s"}. See Problems.`} Checked by engine ${S.catalog.version}.`);
  document.getElementById("err-count").textContent = out.ok ? "" : `(${out.errors.length})`;
  document.getElementById("tab-errors").replaceChildren(out.ok
    ? h("p", { class: "hint" }, "No problems. This file passes the same validation the engine runs before starting Spark.")
    : h("ul", { class: "errors" }, out.errors.map((e) => h("li", {}, e))));
  document.getElementById("tab-plan").replaceChildren(planView(out.graph));
}

function showStatus(kind, text) {
  const status = document.getElementById("status");
  status.className = `status ${kind}`;
  status.textContent = text;
  if (S.notice) status.append(h("div", { class: "notice" }, S.notice));
}

function planView(graph) {
  if (!graph) return h("p", { class: "hint" }, "Fix the problems to see the run plan.");
  const unread = Object.entries(graph.temp_tables).filter(([, v]) => !v.readers.length);
  return h("div", {},
    dagView(graph.dag),
    h("div", { class: "dag-legend" },
      [["input", "input"], ["join", "join right"], ["view", "named in SQL"], ["temp", "temp table"]].map(([k, t]) =>
        h("span", {}, h("i", { class: `edge-key ${k}` }), t))),
    unread.length ? h("p", { class: "hint" }, "Temp tables nothing reads: ",
      unread.map(([t, v], n) => [n ? ", " : "", h("code", {}, t), ` (${v.writer})`])) : null);
}

/** The run as a DAG: steps top to bottom, a step's jobs side by side, each job's stages
 * flowing down inside its box. Boxes are laid out by CSS; the edges are drawn over them
 * from where the boxes landed, and redrawn whenever the panel changes size. */
function dagView(dag) {
  const inJob = (e) => e.kind !== "temp";
  const preds = {};
  for (const e of dag.edges.filter(inJob)) (preds[e.to] ||= []).push(e.from);
  const nodes = {};
  const box = h("div", { class: "dag" });
  dag.steps.forEach((step, si) => {
    const jobs = step.jobs.map((job) => {
      const depth = {};
      const rows = [];
      const index = { extract: 0, transform: 0, load: 0 };
      for (const n of job.nodes) {  // stages come in an order where inputs are earlier
        depth[n.id] = Math.max(-1, ...(preds[n.id] || []).map((p) => depth[p] ?? -1)) + 1;
        const at = index[n.category]++;
        const el = h("button", { type: "button", class: `dag-node ${n.category}`, "data-id": n.id,
            title: `${n.category}: ${n.type}${n.detail ? `\n${n.detail}` : ""}\nClick to open this stage`,
            onclick: () => openStage(job.name, n.category, at) },
          h("span", { class: "dag-type" }, n.type), h("span", { class: "dag-name" }, n.name.split(/(?<=_)/).flatMap((part) => [part, h("wbr")])),  // break after _
          n.detail ? h("span", { class: "dag-detail" }, n.detail) : null);
        nodes[n.id] = el;
        (rows[depth[n.id]] ||= []).push(el);
      }
      return h("div", { class: "dag-job" },
        h("div", { class: "dag-job-name", onclick: () => openStage(job.name) }, job.name),
        rows.map((r) => h("div", { class: "dag-row" }, r)));
    });
    box.append(h("div", { class: "dag-step" },
      h("div", { class: "dag-step-label" }, `Step ${si + 1}${jobs.length > 1 ? `: ${jobs.length} jobs in parallel` : ""}`),
      h("div", { class: "dag-jobs" }, jobs)));
  });

  const NS = "http://www.w3.org/2000/svg";
  const svg = document.createElementNS(NS, "svg");
  svg.classList.add("dag-edges");
  box.append(svg);
  const draw = () => {
    const origin = box.getBoundingClientRect();
    if (!origin.width) return;  // the tab is hidden
    svg.setAttribute("width", box.scrollWidth);
    svg.setAttribute("height", box.scrollHeight);
    const parts = [`<defs>${["input", "join", "view", "temp"].map((k) =>
      `<marker id="dag-arrow-${k}" class="${k}" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z"/></marker>`).join("")}</defs>`];
    for (const e of dag.edges) {
      const a = nodes[e.from]?.getBoundingClientRect(), b = nodes[e.to]?.getBoundingClientRect();
      if (!a || !b) continue;
      const dx = box.scrollLeft - origin.left, dy = box.scrollTop - origin.top;
      const x1 = a.left + a.width / 2 + dx, y1 = a.bottom + dy;
      const x2 = b.left + b.width / 2 + dx, y2 = b.top + dy - 1;
      const bend = Math.max(18, (y2 - y1) / 2);
      parts.push(`<path class="${e.kind}" marker-end="url(#dag-arrow-${e.kind})" d="M${x1},${y1} C${x1},${y1 + bend} ${x2},${y2 - bend} ${x2},${y2}"/>`);
    }
    svg.innerHTML = parts.join("");
  };
  new ResizeObserver(() => requestAnimationFrame(draw)).observe(box);
  return box;
}

/** Scroll the editor to a job, or open one of its stages (category, index) and go to it. */
function openStage(jobName, cat, i) {
  const ji = allJobs().findIndex((j) => j.name === jobName);
  if (ji < 0) return;
  const st = cat ? allJobs()[ji][cat]?.[i] : null;
  if (st) S.open.add(st);
  paintEditor();
  const card = document.querySelectorAll(".job")[ji];
  const target = st ? card?.querySelectorAll(`.section.${cat} .stage`)[i] : card;
  target?.scrollIntoView({ behavior: "smooth", block: "start" });
}

// ------------------------------------------------------------------ toolbar
function setupToolbar() {
  document.querySelectorAll(".tabs button").forEach((b) => b.addEventListener("click", () => {
    document.querySelectorAll(".tabs button").forEach((x) => x.setAttribute("aria-selected", x === b));
    for (const t of ["yaml", "plan", "errors"]) document.getElementById(`tab-${t}`).hidden = t !== b.dataset.tab;
  }));
  document.getElementById("btn-new").onclick = () => {
    if (!confirm("Start a new workflow? The current one is replaced.")) return;
    S.wf = blankWorkflow(); render(); changed();
  };
  document.getElementById("btn-copy").onclick = async () => {
    await navigator.clipboard.writeText(S.yaml || "");
    const b = document.getElementById("btn-copy"); b.textContent = "Copied"; setTimeout(() => (b.textContent = "Copy YAML"), 1200);
  };
  document.getElementById("btn-download").onclick = () => {
    const a = h("a", { href: URL.createObjectURL(new Blob([S.yaml || ""], { type: "text/yaml" })), download: `${S.wf.name || "workflow"}.yaml` });
    a.click(); URL.revokeObjectURL(a.href);
  };
  const dlg = document.getElementById("import-dialog");
  document.getElementById("btn-import").onclick = () => { document.getElementById("import-error").textContent = ""; dlg.showModal(); };
  document.getElementById("import-file").onchange = async (e) => {
    const f = e.target.files[0]; if (f) document.getElementById("import-text").value = await f.text();
  };
  document.getElementById("import-ok").onclick = async () => {
    const res = await fetch(api("/api/parse"), { method: "POST", headers: { "content-type": "application/json" },
      body: JSON.stringify({ yaml: document.getElementById("import-text").value }) });
    const out = await res.json();
    if (!out.ok) { document.getElementById("import-error").textContent = out.errors.join("\n"); return; }
    S.wf = { ...blankWorkflow(), ...out.workflow };
    dlg.close();
    // Open the file with the engine version it was written for, when this designer has it.
    const want = S.wf.engine;
    S.notice = null;
    const match = want && S.engines.find((e) => e.label === want || e.label === `v${want}` || `v${e.label}` === want);
    if (match && match.label !== S.engine) {
      await useEngine(match.label);
      S.notice = `Opened with engine ${match.label}, the version this file was written for.`;
    } else if (want && !match && want !== S.catalog.version) {
      S.notice = `This file was written for engine ${want}, which this designer doesn't offer. It is checked against ${S.catalog.version} and will be saved stamped ${S.catalog.version}.`;
    }
    render(); changed();
  };
}

// ------------------------------------------------------------------ docs links
// Ctrl+click (⌘+click on a Mac) on anything with a docs path opens that part of the docs
// site in a new tab. The paths are the docs site's anchors (see docs.js).
function docsLink(e) {
  if (!(e.ctrlKey || e.metaKey) || e.button !== 0) return;
  const el = e.target.closest("[data-doc]");
  if (!el) return;
  e.preventDefault(); e.stopPropagation();
  if (e.type === "click") window.open(`${api("/docs/")}#${el.dataset.doc}`, "_blank", "noopener");
}
// mousedown too, so the click doesn't also open a dropdown, focus a field or toggle a stage.
document.addEventListener("mousedown", docsLink, true);
document.addEventListener("click", docsLink, true);
// Holding Ctrl/⌘ shows what is linked.
const docKeys = (e) => document.body.classList.toggle("doc-keys", e.ctrlKey || e.metaKey);
window.addEventListener("keydown", docKeys);
window.addEventListener("keyup", docKeys);
window.addEventListener("blur", () => document.body.classList.remove("doc-keys"));

// Show any unexpected error on the page instead of leaving a half-drawn editor.
function showCrash(err) {
  console.error(err);
  let box = document.getElementById("crash");
  if (!box) {
    box = h("div", { id: "crash", class: "crash" });
    document.body.prepend(box);
  }
  box.replaceChildren(
    h("strong", {}, "The designer hit an error: "), String(err?.message || err), " ",
    h("button", { type: "button", onclick: () => { localStorage.removeItem(STORAGE_KEY); location.reload(); } },
      "Start a new workflow"),
    h("span", { class: "hint" }, " (your current one is in the YAML tab if it rendered; copy it first)"));
}
window.addEventListener("error", (e) => showCrash(e.error || e.message));
window.addEventListener("unhandledrejection", (e) => showCrash(e.reason));

// ------------------------------------------------------------------ engine versions
/** Switch to another engine version: its catalog drives every form from now on. */
async function useEngine(label) {
  const res = await fetch(api("/api/catalog", label));
  if (!res.ok) throw new Error(`engine ${label} did not answer (${res.status})`);
  const catalog = await res.json();
  if (!CATALOG_FORMATS.includes(catalog.format))
    throw new Error(`engine ${label} publishes catalog format ${catalog.format ?? "(none)"}; this designer understands ${CATALOG_FORMATS.join(", ")}. Upgrade the designer front end, or pick another version.`);
  S.catalog = catalog;
  S.engine = label;
  localStorage.setItem(ENGINE_KEY, label);
  const pick = document.getElementById("engine");
  pick.value = label;
  pick.title = `Engine ${catalog.version}: forms, validation and docs come from this version`;
  const tag = document.getElementById("engine-tag");
  tag.textContent = `engine ${label}`;
  tag.title = pick.title;
  document.getElementById("docs-link").href = api("/docs/");
  const url = new URL(location.href);
  url.searchParams.set("engine", label);
  history.replaceState(null, "", url);
}

function setupEnginePicker() {
  const pick = document.getElementById("engine");
  pick.replaceChildren(...S.engines.map((e) => h("option", { value: e.label }, `engine ${e.label}`)));
  // One version: plain text. A disabled select drawn as text looks different in every browser.
  pick.hidden = S.engines.length < 2;
  document.getElementById("engine-tag").hidden = !pick.hidden;
  pick.onchange = async () => {
    const before = S.engine;
    try {
      await useEngine(pick.value);
      S.notice = `Now checking against engine ${S.catalog.version}; the file will be stamped with it.`;
      render(); refresh();
    } catch (err) {
      pick.value = before;
      alert(err.message);
    }
  };
}

async function main() {
  const listed = await (await fetch("/api/engines")).json();
  S.engines = listed.engines;
  const labels = S.engines.map((e) => e.label);
  const asked = new URLSearchParams(location.search).get("engine");
  const start = [asked, localStorage.getItem(ENGINE_KEY), listed.default].find((l) => l && labels.includes(l));
  setupEnginePicker();
  try {
    await useEngine(start);
  } catch (err) {
    if (start === listed.default) throw err;
    await useEngine(listed.default);
  }
  try { S.wf = JSON.parse(localStorage.getItem(STORAGE_KEY)) || blankWorkflow(); } catch { S.wf = blankWorkflow(); }
  setupToolbar();
  render();
  refresh();
}
main();
