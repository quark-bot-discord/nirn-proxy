#!/usr/bin/env node
/**
 * Every CI job must run on our own runners (`quark-run`, `quark-build`,
 * `quark-deploy`), never on a GitHub-hosted one. Hosted minutes cost money
 * and stop at the budget; a job that lands there fails at once.
 *
 * Checks every `runs-on:` in .github/workflows/*.yml|yaml and
 * .github/actions/**\/action.yml. Allowed values:
 *  - a literal `quark-*` label, or a list of labels that are all `quark-*`
 *  - an expression `${{ ... }}` whose string literals are all `quark-*`
 *    and that reads no job output, input or variable (those can resolve to
 *    anything, e.g. a hosted fallback)
 *  - a mapping form whose `labels:` are all `quark-*`
 * Usage: node scripts/check-runners.mjs [repoRoot]   (exit 1 on violations)
 */
import { existsSync, readdirSync, readFileSync, statSync } from "node:fs";
import { join, relative, resolve } from "node:path";

const root = resolve(process.argv[2] ?? ".");
const ALLOWED = /^quark-[a-z0-9-]+$/;

function walk(dir, out = []) {
  if (!existsSync(dir)) return out;
  for (const name of readdirSync(dir)) {
    const p = join(dir, name);
    if (statSync(p).isDirectory()) walk(p, out);
    else if (/\.ya?ml$/.test(name)) out.push(p);
  }
  return out;
}

export function checkValue(raw) {
  const v = raw.trim().replace(/\s+#.*$/, "");
  if (!v) return "empty runs-on";
  if (v.startsWith("${{")) {
    if (/\b(needs|inputs|vars|matrix|github|env|steps)\s*\./.test(v)) {
      return `expression reads ${v.match(/\b(needs|inputs|vars|matrix|github|env|steps)\b/)[1]}.*, which can resolve to a GitHub-hosted runner`;
    }
    const lits = [...v.matchAll(/'([^']*)'|"([^"]*)"/g)].map((m) => m[1] ?? m[2]);
    if (!lits.length) return "expression has no label";
    const bad = lits.filter((l) => !ALLOWED.test(l));
    return bad.length ? `expression can resolve to ${bad.join(", ")}` : null;
  }
  const labels = v.startsWith("[")
    ? v.slice(1, -1).split(",").map((s) => s.trim().replace(/^['"]|['"]$/g, ""))
    : [v.replace(/^['"]|['"]$/g, "")];
  const bad = labels.filter((l) => !ALLOWED.test(l));
  return bad.length ? `label ${bad.join(", ")} is not one of our runners` : null;
}

/**
 * Artifacts are stored by GitHub and count against the org's storage quota;
 * when it is full every upload fails. Each actions/upload-artifact step must
 * set `retention-days: 1` (they only pass data between jobs of one run).
 */
export function checkArtifacts(lines) {
  const problems = [];
  for (let i = 0; i < lines.length; i++) {
    const m = /^(\s*)(?:-\s+)?uses:\s*actions\/upload-artifact@/.exec(lines[i]);
    if (!m) continue;
    const stepIndent = lines[i].search(/\S/);
    let days = null;
    for (let j = i + 1; j < lines.length; j++) {
      const l = lines[j];
      if (!l.trim() || l.trim().startsWith("#")) continue;
      const ind = l.search(/\S/);
      if (ind < stepIndent || (ind === stepIndent && l.trim().startsWith("-"))) break;
      const d = /^\s*retention-days:\s*['"]?(\d+)/.exec(l);
      if (d) days = Number(d[1]);
    }
    if (days !== 1) {
      problems.push({ line: i + 1, err: `upload-artifact needs retention-days: 1 (has ${days ?? "none"})` });
    }
  }
  return problems;
}

export function checkFile(text) {
  const problems = [];
  const lines = text.split("\n");
  problems.push(...checkArtifacts(lines));
  for (let i = 0; i < lines.length; i++) {
    const m = /^(\s*)runs-on:\s*(.*)$/.exec(lines[i]);
    if (!m) continue;
    const [, indent, rest] = m;
    if (rest.trim() && !rest.trim().startsWith("#")) {
      const err = checkValue(rest);
      if (err) problems.push({ line: i + 1, err });
      continue;
    }
    // Block form: list items or a mapping with group/labels.
    const labels = [];
    let sawGroup = false;
    for (let j = i + 1; j < lines.length; j++) {
      const l = lines[j];
      if (!l.trim() || l.trim().startsWith("#")) continue;
      if (l.search(/\S/) <= indent.length) break;
      const item = /^\s*-\s*(.+)$/.exec(l);
      const lab = /^\s*labels:\s*(.*)$/.exec(l);
      if (/^\s*group:/.test(l)) sawGroup = true;
      if (item) labels.push(item[1]);
      else if (lab && lab[1].trim()) labels.push(lab[1]);
    }
    if (!labels.length) {
      problems.push({ line: i + 1, err: sawGroup ? "runner group without quark-* labels" : "empty runs-on" });
      continue;
    }
    for (const l of labels) {
      const err = checkValue(l);
      if (err) problems.push({ line: i + 1, err });
    }
  }
  return problems;
}

const isMain = import.meta.url === `file://${process.argv[1]}`;
if (isMain) {
  const files = [
    ...walk(join(root, ".github", "workflows")),
    ...walk(join(root, ".github", "actions")),
  ];
  let count = 0;
  for (const f of files) {
    for (const { line, err } of checkFile(readFileSync(f, "utf8"))) {
      console.error(`${relative(root, f)}:${line}: ${err}`);
      count++;
    }
  }
  if (count) {
    console.error(`\n${count} problem(s): every job must run on quark-run, quark-build or quark-deploy, and every upload-artifact step needs retention-days: 1.`);
    process.exit(1);
  }
  console.log(`check-runners: ${files.length} workflow file(s), every job on quark-* runners, artifacts kept 1 day.`);
}
