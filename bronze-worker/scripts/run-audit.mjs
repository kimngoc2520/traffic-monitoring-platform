// Calls the local audit worker for every day (or the days you pass) and writes a report.
//   PowerShell:  $env:AUDIT_TOKEN="..."; node scripts/run-audit.mjs
//   Options:     --date=2026-12-13 --sources=tomtom,weather --manifestReads=144 --sidecarSamples=3 --out=audit-report.json
import { writeFileSync } from "node:fs";

const args = Object.fromEntries(
  process.argv.slice(2).map((a) => {
    const [k, v = "true"] = a.replace(/^--/, "").split("=");
    return [k, v];
  }),
);
const base = process.env.AUDIT_URL ?? "http://localhost:8787";
const token = process.env.AUDIT_TOKEN;
if (!token) {
  console.error("Set AUDIT_TOKEN (same value as in .dev.vars).");
  process.exit(1);
}
const headers = { authorization: `Bearer ${token}` };

async function call(path, params = {}) {
  const url = new URL(path, base);
  for (const [k, v] of Object.entries(params)) if (v !== undefined) url.searchParams.set(k, v);
  const res = await fetch(url, { headers });
  const body = await res.json();
  if (!res.ok) throw new Error(`${url.pathname} -> ${res.status}: ${body.error ?? JSON.stringify(body)}`);
  return body;
}

const dates = args.date ? [args.date] : (await call("/dates")).dates.map((d) => d.date);
if (!args.date) console.log("days in Raw:", dates.join(", "));

const days = [];
for (const date of dates) {
  const day = await call("/audit", {
    date,
    sources: args.sources,
    manifestReads: args.manifestReads,
    sidecarSamples: args.sidecarSamples,
  });
  days.push(day);
  const per = day.sources.map((s) => `${s.source} ${s.foundPayloads}/${s.expectedPayloads}`).join(" | ");
  const m = day.manifests;
  console.log(`${day.ok ? "OK  " : "FAIL"} ${date}  ${per}  manifests ${m.found}/${m.expected} (read ${m.read})  calls ${JSON.stringify(day.storageCalls)}`);
  for (const f of [...day.sources.flatMap((s) => s.findings.map((x) => ({ ...x, scope: s.source }))), ...m.findings.map((x) => ({ ...x, scope: "manifests" }))]) {
    if (f.severity === "info") continue;
    console.log(`   ${f.severity.toUpperCase()} [${f.scope}] ${f.code} x${f.count}: ${f.message}${f.examples.length ? `  e.g. ${f.examples[0]}` : ""}`);
  }
}

const out = args.out ?? "audit-report.json";
writeFileSync(out, JSON.stringify({ generatedAt: new Date().toISOString(), days }, null, 2));
console.log(`\nreport written to ${out}; ${days.filter((d) => !d.ok).length} of ${days.length} days have errors`);
