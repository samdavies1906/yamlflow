/* yamlflow docs site.
 *
 * Like the designer, every page here is generated from the engine's catalog (the same
 * document as /api/catalog): stage registry, option JSON Schemas, docstrings, x-rules and
 * input limits. Nothing in this file knows about particular stage types, so a new stage
 * or plugin is documented as soon as the engine has it.
 *
 * Anchors are dotted paths, shared with the designer's Ctrl+click links:
 *   workflow, workflow.jobs, parallel, job, job.cache, stage, stage.input,
 *   extract, extract.s3, extract.s3.path, extract.database.connection.secret.secret_id
 * A tagged union adds its tag (field.tag.option). List items and map values add nothing.
 */
"use strict";

const CATS = ["extract", "transform", "load"];
const D = { catalog: null, models: {} }; // models: $defs name -> anchor of that model

// ------------------------------------------------------------------ text helpers
/** Docstring -> paragraphs; single newlines are just wrapping. */
function paras(text, cls = "desc") {
  if (!text) return null;
  return text.split(/\n\s*\n/).map((p) => h("p", { class: cls }, p.replace(/\s*\n\s*/g, " ")));
}
const code = (t) => h("code", {}, String(t));
const link = (id, text) => h("a", { href: `#${id}` }, text ?? id);
const joinNodes = (nodes, sep) => nodes.flatMap((n, i) => (i ? [sep, n] : [n]));
const refName = (s) => (s && s.$ref ? s.$ref.split("/").pop() : null);

function whenText(when) {
  return joinNodes(Object.entries(when).map(([k, v]) =>
    h("span", {}, code(k), Array.isArray(v) ? [" is ", joinNodes(v.map(code), " or ")] : v.given === false ? " is not set" : " is set")), " and ");
}
const fieldList = (fs, sep = ", ") => joinNodes(fs.map(code), sep);

/** One sentence per x-rule (see yamlflow/rules.py). */
function ruleSentence(r) {
  const many = (fs) => (fs.length > 1 ? "are" : "is");
  switch (r.kind) {
    case "one_of": {
      const groups = joinNodes(r.groups.map((g) => h("span", {}, fieldList(g, " + "))), ", or ");
      return h("li", {}, r.required ? "Give exactly one of: " : "Give at most one of: ", groups,
        r.when ? [" (when ", whenText(r.when), ")"] : null, ".");
    }
    case "any_of": return h("li", {}, "Give at least one of: ", fieldList(r.fields), ".");
    case "only_when": return h("li", {}, fieldList(r.fields), ` ${many(r.fields)} only allowed when `, whenText(r.when), ".");
    case "required_when": return h("li", {}, fieldList(r.fields), ` ${many(r.fields)} required when `, whenText(r.when), ".");
    default: return h("li", {}, JSON.stringify(r));
  }
}

/** Short per-field notes from the rules, shown as badges next to the field. */
function ruleNotes(schema) {
  const notes = {};
  const add = (f, node) => (notes[f] = notes[f] || []).push(node);
  for (const r of schema["x-rules"] || []) {
    if (r.kind === "one_of")
      r.groups.forEach((g, i) => {
        const others = r.groups.filter((_, j) => j !== i).flat();
        g.forEach((f) => add(f, h("span", { class: "badge rule" }, "not with ", fieldList(others))));
      });
    else if (r.kind === "only_when") r.fields.forEach((f) => add(f, h("span", { class: "badge rule" }, "only when ", whenText(r.when))));
    else if (r.kind === "required_when") r.fields.forEach((f) => add(f, h("span", { class: "badge req" }, "required when ", whenText(r.when))));
    else if (r.kind === "any_of") r.fields.forEach((f) => add(f, h("span", { class: "badge rule" }, "at least one of ", fieldList(r.fields))));
  }
  return notes;
}

// ------------------------------------------------------------------ types
/** Anchors of workflow-structure models referenced by a schema (jobs, stages...). */
function modelRefs(raw) {
  const out = [];
  const visit = (s) => {
    if (!s) return;
    const n = refName(s);
    if (n && D.models[n]) out.push(D.models[n]);
    (s.oneOf || s.anyOf || []).forEach(visit);
    if (s.items) visit(s.items);
  };
  visit(raw);
  return out;
}

function typeLabel(a, raw, key) {
  const models = modelRefs(raw);
  if (models.length) {
    // A job's extract/transform/load sections link to that section's stage types.
    const links = models.map((m) => (m === "stage" && CATS.includes(key) ? link(key, `${key} stages`) : link(m, m === "parallel" ? "parallel step" : m)));
    return h("span", {}, raw.type === "array" || raw.items ? "list of " : "", joinNodes(links, " or "));
  }
  if (a["x-ref"] === "stage") return "name of an earlier stage";
  if (a["x-ref"] === "temp_table") return "temp table name";
  switch (a.kind) {
    case "enum": return a.values.length === 1 ? "fixed value" : "one of the values below";
    case "bool": return "true or false";
    case "scalar": return a.type === "integer" ? "integer" : a.type === "number" ? "number" : "text or number";
    case "string": return a["x-ui"] === "sql" ? "SQL" : a["x-ui"] === "code" ? "code" : a.format ? `text (${a.format})` : "text";
    case "list": return `list of ${typeLabel(a.items, {}, "")}`;
    case "strlist": return "text, or a list of text";
    case "objlist": return "list of objects (fields below)";
    case "object": return "object (fields below)";
    case "map": return ["object", "tagged", "objlist"].includes(a.values.kind) ? "map of names to objects (fields below)" : `map of names to ${typeLabel(a.values, {}, "")}`;
    case "tagged": return `one of ${a.options.length} kinds, chosen by ${a.prop}`;
    case "union": return "one of several shapes";
    default: return "any value";
  }
}

function limits(a) {
  const out = [];
  const range = (lo, hi, unit) => (lo !== undefined && hi !== undefined ? `${lo} to ${hi}${unit}` : lo !== undefined ? `at least ${lo}${unit}` : hi !== undefined ? `at most ${hi}${unit}` : null);
  out.push(range(a.minimum ?? a.exclusiveMinimum, a.maximum ?? a.exclusiveMaximum, ""));
  out.push(range(a.minLength, a.maxLength, " characters"));
  out.push(range(a.minItems, a.maxItems, a.minItems === 1 && a.maxItems === undefined ? " item" : " items"));
  if (a.pattern) out.push(h("span", {}, "pattern ", code(a.pattern)));
  return out.filter(Boolean);
}

// ------------------------------------------------------------------ properties
/** Every property of an object schema, each anchored at `${path}.${key}`. */
function propList(schema, root, path, { exclude = [] } = {}) {
  const required = new Set(schema.required || []);
  const notes = ruleNotes(schema);
  const props = Object.entries(schema.properties || {}).filter(([k]) => !exclude.includes(k));
  const rules = (schema["x-rules"] || []);
  return h("div", { class: "props" },
    rules.length ? h("div", { class: "rules" }, h("strong", {}, "Rules"), h("ul", {}, rules.map(ruleSentence))) : null,
    props.map(([key, raw]) => propRow(key, raw, root, `${path}.${key}`, required.has(key), notes[key])));
}

function propRow(key, raw, root, path, required, notes) {
  const a = analyze(raw, root);
  const hasDefault = a.default !== undefined && a.default !== null && !isEmpty(a.default);
  const head = h("div", { class: "prop-head" },
    h("a", { class: "prop-name", href: `#${path}` }, key),
    h("span", { class: "type" }, typeLabel(a, raw, key)),
    required ? h("span", { class: "badge req" }, "required") : null,
    hasDefault ? h("span", { class: "badge" }, "default ", code(showScalar(a.default))) : null,
    notes || null);
  const extra = [];
  if (a.kind === "enum" && a.values.length > 1)
    extra.push(h("div", { class: "values" }, "Values: ", joinNodes(a.values.map((v) => code(v)), " ")));
  const lim = limits(a);
  if (lim.length) extra.push(h("div", { class: "values" }, "Limits: ", joinNodes(lim, ", ")));
  if (a.examples) extra.push(h("div", { class: "values" }, "Example: ", code(showScalar(a.examples[0]))));
  // Workflow-structure models (jobs, stages) are linked, not repeated inline.
  return h("div", { class: "prop", id: path, "data-search": path },
    head, paras(a.description), extra, modelRefs(raw).length ? null : children(a, root, path));
}

/** Nested fields of objects, lists of objects, maps of objects and tagged unions. */
function children(a, root, path) {
  switch (a.kind) {
    case "object": return propList(a, root, path);
    case "objlist": return children(a.items, root, path);
    case "map": return children(a.values, root, path);
    case "tagged":
      return h("div", { class: "variants" }, a.options.map((o) => {
        const tag = o.properties[a.prop].const ?? (o.properties[a.prop].enum || [])[0];
        return h("div", { class: "variant", id: `${path}.${tag}`, "data-search": `${path}.${tag}` },
          h("div", { class: "prop-head" }, h("a", { class: "prop-name", href: `#${path}.${tag}` }, `${a.prop}: ${tag}`)),
          paras(o.description), propList(o, root, `${path}.${tag}`, { exclude: [a.prop] }));
      }));
    default: return null;
  }
}

// ------------------------------------------------------------------ examples
/** A minimal example: required fields, plus the first choice of each required one_of. */
function exampleObject(schema, root, depth = 0) {
  const want = new Set(schema.required || []);
  for (const r of schema["x-rules"] || []) {
    if (r.kind === "one_of" && r.required && !r.when) r.groups[0].forEach((f) => want.add(f));
    if (r.kind === "any_of") want.add(r.fields[0]);
  }
  const out = {};
  for (const [k, raw] of Object.entries(schema.properties || {})) if (want.has(k)) out[k] = exampleValue(k, raw, root, depth + 1);
  return out;
}

function exampleValue(key, raw, root, depth) {
  const a = analyze(raw, root);
  if (a.examples) return a.examples[0];
  if (depth > 4) return `<${key}>`;
  switch (a.kind) {
    case "enum": return a.values[0];
    case "bool": return true;
    case "scalar": return a.minimum ?? 1;
    case "list": case "strlist": return [`<${key}>`];
    case "object": return exampleObject(a, root, depth);
    case "objlist": return [a.items.kind === "object" ? exampleObject(a.items, root, depth) : `<${key}>`];
    case "map": return { [`<name>`]: a.values.kind === "object" ? exampleObject(a.values, root, depth) : `<value>` };
    case "tagged": {
      const o = a.options[0];
      return { [a.prop]: o.properties[a.prop].const ?? (o.properties[a.prop].enum || [])[0], ...exampleObject(o, root, depth) };
    }
    default: return a["x-ui"] === "sql" ? "SELECT * FROM __THIS__" : `<${key}>`;
  }
}

/** Just enough YAML for the examples. */
function yamlScalar(v) {
  if (typeof v !== "string") return JSON.stringify(v);
  if (v === "" || /^[\s>|!&*%@`'"{}[\],#?-]|: |\s#|^(true|false|null|yes|no|~)$|^-?\d+(\.\d+)?$/i.test(v)) return JSON.stringify(v);
  return v;
}
function toYaml(v, indent = "") {
  if (Array.isArray(v))
    return v.map((x) => {
      if (x && typeof x === "object") return `${indent}- ${toYaml(x, indent + "  ").trimStart()}`;
      return `${indent}- ${yamlScalar(x)}`;
    }).join("\n");
  if (v && typeof v === "object")
    return Object.entries(v).map(([k, x]) => {
      if (Array.isArray(x) && x.every((y) => typeof y !== "object")) return `${indent}${k}: [${x.map(yamlScalar).join(", ")}]`;
      if (x && typeof x === "object") return `${indent}${k}:\n${toYaml(x, indent + "  ")}`;
      return `${indent}${k}: ${yamlScalar(x)}`;
    }).join("\n");
  return indent + yamlScalar(v);
}

function stageExample(cat, e) {
  const st = { ...(cat === "extract" ? { name: `my_${e.type}` } : {}), type: e.type, ...exampleObject(e.schema, e.schema) };
  return h("pre", { class: "example" }, `${cat}:\n${toYaml([st], "  ")}`);
}

// ------------------------------------------------------------------ pages
function section(id, title, ...body) {
  return h("section", { class: "doc", id, "data-search": id }, h("h2", {}, h("a", { href: `#${id}` }, title)), ...body);
}

function structureSections() {
  const st = D.catalog.structure || {};
  const out = [];
  if (st.workflow)
    out.push(section("workflow", "Workflow file", paras(st.workflow.description, "lead"),
      h("pre", { class: "example" }, [
        "name: my_workflow",
        "jobs:",
        "  - name: job_1          # step 1",
        "    extract: [...]",
        "    transform: [...]",
        "    load: [...]",
        "  - parallel:            # step 2: these jobs start together",
        "      - name: job_2",
        "        ...",
        "      - name: job_3",
        "        ...",
      ].join("\n")),
      h("p", { class: "desc" }, "Values can use ", code("${NAME}"), " or ", code("${NAME:-default}"),
        ", filled from --var overrides and then environment variables."),
      propList(st.workflow, st.workflow, "workflow")));
  if (st.parallel)
    out.push(section("parallel", "Parallel step", paras(st.parallel.description, "lead"), propList(st.parallel, st.parallel, "parallel")));
  if (st.job)
    out.push(section("job", "Job", paras(st.job.description, "lead"), propList(st.job, st.job, "job")));
  if (st.stage)
    out.push(section("stage", "Stage settings", paras(st.stage.description, "lead"),
      h("p", { class: "desc" }, "These keys work on every stage type, next to the type's own options listed below."),
      propList(st.stage, st.stage, "stage")));
  return out;
}

function stageSection(cat, e) {
  const id = `${cat}.${e.type}`;
  const common = Object.keys((D.catalog.structure?.stage || D.catalog.stage_fields).properties || {})
    .filter((k) => !["type", "options"].includes(k));
  const props = Object.keys(e.schema.properties || {});
  return h("section", { class: `doc stage ${cat}`, id, "data-search": `${id} ${e.title}` },
    h("h2", {}, h("a", { href: `#${id}` }, h("span", { class: `cat ${cat}` }, `${cat[0].toUpperCase()}${cat.slice(1)}`), " ", e.type), h("small", {}, e.title)),
    paras(e.description, "lead"),
    h("div", { class: "facts" },
      h("span", {}, h("strong", {}, "Inputs: "), e.inputs?.text || "—"),
      e.aliases.length ? h("span", {}, h("strong", {}, "Also written as: "), joinNodes(e.aliases.map((x) => code(`type: ${x}`)), ", ")) : null),
    stageExample(cat, e),
    props.length ? propList(e.schema, e.schema, id) : h("p", { class: "desc" }, "No options of its own."),
    h("p", { class: "common" }, "Every stage also takes: ", joinNodes(common.map((k) => link(`stage.${k}`, k)), ", "), "."));
}

function categorySection(cat) {
  const entries = D.catalog.stages[cat] || [];
  const about = D.catalog.structure?.job?.properties?.[cat]?.description;
  return h("div", {},
    section(cat, `${cat[0].toUpperCase()}${cat.slice(1)} stages`, paras(about, "lead"),
      h("ul", { class: "toc" }, entries.map((e) => h("li", {}, link(`${cat}.${e.type}`, e.type), " ", h("span", { class: "muted" }, e.title))))),
    entries.map((e) => stageSection(cat, e)));
}

function nav() {
  const group = (title, items, cls = "") => h("div", { class: `nav-group ${cls}` }, h("div", { class: "nav-title" }, title),
    items.map(([id, text, sub]) => h("a", { href: `#${id}`, "data-id": id }, text, sub ? h("small", {}, sub) : null)));
  const st = D.catalog.structure || {};
  return [
    group("Workflow file", [["workflow", "Workflow"], ["parallel", "Parallel step"], ["job", "Job"], ["stage", "Stage settings"]]
      .filter(([id]) => st[id]), "structure"),
    ...CATS.map((cat) => group(`${cat[0].toUpperCase()}${cat.slice(1)}`,
      (D.catalog.stages[cat] || []).map((e) => [`${cat}.${e.type}`, e.type]), cat))];
}

// ------------------------------------------------------------------ navigation and search
/** Show an anchor. Unknown paths fall back to their nearest documented parent. */
function go(hash, smooth = false) {
  let id = decodeURIComponent((hash || "").replace(/^#/, ""));
  if (!id) return;
  let el = document.getElementById(id);
  while (!el && id.includes(".")) { id = id.slice(0, id.lastIndexOf(".")); el = document.getElementById(id); }
  if (!el) return;
  for (let p = el.parentElement; p; p = p.parentElement) if (p.tagName === "DETAILS") p.open = true;
  el.scrollIntoView({ behavior: smooth ? "smooth" : "auto", block: "start" });
  document.querySelectorAll(".target").forEach((x) => x.classList.remove("target"));
  el.classList.add("target");
  const top = id.split(".").slice(0, 2).join(".");
  document.querySelectorAll("#nav a").forEach((a) => a.classList.toggle("current", a.dataset.id === top || a.dataset.id === id));
}

function setupSearch() {
  const box = document.getElementById("search");
  const results = document.getElementById("results");
  const navEl = document.getElementById("nav");
  const index = [...document.querySelectorAll("[data-search]")].map((el) => ({
    id: el.id, text: el.dataset.search.toLowerCase(),
    desc: (el.querySelector(":scope > .desc, :scope > .lead")?.textContent || "").toLowerCase(),
  }));
  box.addEventListener("input", () => {
    const q = box.value.trim().toLowerCase();
    navEl.hidden = !!q;
    results.hidden = !q;
    if (!q) return;
    const terms = q.split(/\s+/);
    const score = (e) => terms.every((t) => e.text.includes(t)) ? 2 : terms.every((t) => e.text.includes(t) || e.desc.includes(t)) ? 1 : 0;
    const hits = index.map((e) => [score(e), e]).filter(([s]) => s).sort((x, y) => y[0] - x[0] || x[1].id.length - y[1].id.length).slice(0, 60);
    results.replaceChildren(...(hits.length ? hits.map(([, e]) => h("a", { href: `#${e.id}` }, e.id)) : [h("div", { class: "muted" }, "No matches")]));
  });
  box.addEventListener("keydown", (e) => { if (e.key === "Enter") results.querySelector("a")?.click(); });
  document.addEventListener("keydown", (e) => {
    if (e.key === "/" && document.activeElement !== box) { e.preventDefault(); box.focus(); box.select(); }
  });
}

/**
 * Served by a designer, at /e/<engine>/docs/ (or /docs/): link back to the designer on
 * the same engine version, and offer the designer's other versions. An exported static
 * site has neither.
 */
async function setupVersions() {
  const m = location.pathname.match(/^\/e\/([^/]+)\/docs\/?$/);
  const designer = document.getElementById("designer-link");
  if (!m && !/^\/docs\/?$/.test(location.pathname)) return;
  const label = m ? decodeURIComponent(m[1]) : null;
  designer.href = label ? `/?engine=${encodeURIComponent(label)}` : "/";
  designer.hidden = false;
  let listed;
  try { listed = await (await fetch("/api/engines")).json(); } catch { return; }
  if (!listed?.engines || listed.engines.length < 2) return;
  const current = label || listed.default;
  const pick = h("select", { "aria-label": "Engine version", onchange: (e) => {
      location.href = `/e/${encodeURIComponent(e.target.value)}/docs/${location.hash}`; } },
    listed.engines.map((e) => h("option", { value: e.label, selected: e.label === current }, `engine ${e.label}`)));
  document.getElementById("version").replaceWith(pick);
}

async function main() {
  try {
    // catalog.js (a script, so an exported site also works opened from disk) sets
    // YAMLFLOW_CATALOG; catalog.json is the same document.
    D.catalog = window.YAMLFLOW_CATALOG || (await (await fetch("catalog.json")).json());
  } catch (err) {
    document.getElementById("content").replaceChildren(h("p", { class: "error" }, `Could not load catalog.json: ${err}`));
    return;
  }
  for (const [anchor, schema] of Object.entries(D.catalog.structure || {})) if (schema.title) D.models[schema.title] = anchor;
  document.getElementById("version").textContent = `engine ${D.catalog.version}`;
  document.title = `yamlflow ${D.catalog.version} docs`;
  setupVersions();
  document.getElementById("nav").replaceChildren(...nav());
  document.getElementById("content").replaceChildren(...structureSections(), ...CATS.map(categorySection));
  setupSearch();
  window.addEventListener("hashchange", () => go(location.hash, true));
  go(location.hash);
}
main();
