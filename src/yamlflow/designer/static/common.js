/* Shared by the designer and the docs site: DOM helper and JSON Schema analysis.
 *
 * Both pages are generated from the engine's catalog (/api/catalog, or catalog.json in
 * an exported docs site), so they read the schemas the same way.
 */
"use strict";

// ------------------------------------------------------------------ utilities
function h(tag, attrs = {}, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === undefined || v === null || v === false) continue;
    if (k === "class") el.className = v;
    else if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else if (k === "value") el.value = v;
    else if (v === true) el.setAttribute(k, "");
    else el.setAttribute(k, v);
  }
  for (const c of children.flat(Infinity)) {
    if (c === undefined || c === null || c === false) continue;
    el.append(c instanceof Node ? c : document.createTextNode(String(c)));
  }
  return el;
}
const isEmpty = (v) =>
  v === undefined || v === null || v === "" ||
  (Array.isArray(v) && v.length === 0) ||
  (typeof v === "object" && !Array.isArray(v) && Object.keys(v).length === 0);
const titleCase = (s) => s.replace(/_/g, " ").replace(/^\w/, (c) => c.toUpperCase());

const showScalar = (v) => (v === undefined || v === null ? "" : typeof v === "object" ? JSON.stringify(v) : String(v));

// ------------------------------------------------------------------ JSON Schema analysis
function resolve(s, root) {
  if (!s) return {};
  if (s.$ref) {
    const { $ref, ...rest } = s;
    const target = (root.$defs || {})[$ref.split("/").pop()];
    return { ...resolve(target, root), ...rest };
  }
  if (s.allOf && s.allOf.length === 1) {
    const { allOf, ...rest } = s;
    return { ...resolve(allOf[0], root), ...rest };
  }
  return s;
}

const META = ["description", "default", "title", "x-ref", "x-ui"];
function analyze(raw, root) {
  const s = resolve(raw, root);
  if (s.anyOf) {
    const opts = s.anyOf.map((o) => resolve(o, root)).filter((o) => o.type !== "null");
    const nullable = opts.length < s.anyOf.length;
    const meta = Object.fromEntries(META.filter((k) => k in s).map((k) => [k, s[k]]));
    if (opts.length === 1) return { ...analyze({ ...opts[0], ...meta }, root), nullable };
    if (opts.every((o) => o.enum || "const" in o || o.type === "boolean")) {
      const values = opts.flatMap((o) => (o.enum ? o.enum : "const" in o ? [o.const] : [true, false]));
      return { ...meta, kind: "enum", values, nullable };
    }
    if (opts.some((o) => o.type === "array") && opts.some((o) => o.type === "string"))
      return { ...meta, kind: "strlist", nullable };
    if (opts.every((o) => ["string", "integer", "number"].includes(o.type)))
      return { ...meta, kind: "scalar", nullable };
    return { ...meta, kind: "union", options: opts, nullable };
  }
  if (s.oneOf && s.discriminator)
    return { ...s, kind: "tagged", prop: s.discriminator.propertyName, options: s.oneOf.map((o) => resolve(o, root)) };
  if (s.enum) return { ...s, kind: "enum", values: s.enum };
  if ("const" in s) return { ...s, kind: "enum", values: [s.const] };
  switch (s.type) {
    case "boolean": return { ...s, kind: "bool" };
    case "integer": case "number": return { ...s, kind: "scalar" };
    case "string": return { ...s, kind: "string" };
    case "array": {
      const items = analyze(s.items || {}, root);
      const scalar = ["string", "scalar", "enum", "any"].includes(items.kind);
      return { ...s, kind: scalar ? "list" : "objlist", items };
    }
    case "object":
      if (s.properties) return { ...s, kind: "object" };
      return { ...s, kind: "map", values: analyze(s.additionalProperties === true ? {} : s.additionalProperties || {}, root) };
    default: return { ...s, kind: "any" };
  }
}
