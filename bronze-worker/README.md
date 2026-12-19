# bronze-worker

Raw -> Bronze pipeline on Cloudflare (R2, Workers, Workflows). Status: M1 (storage layer, read-only audit).

```
npm install
npm test            # unit + contract tests (no Cloudflare needed)
npm run typecheck
```

## Read-only audit of sample-raw (M1.2)

1. `copy .dev.vars.example .dev.vars` and set `AUDIT_TOKEN`.
2. `npm run audit:dev`  (starts the worker locally; it reads the real `sample-raw` through a remote binding)
3. In another terminal (PowerShell):
   `$env:AUDIT_TOKEN="<same token>"; npm run audit:run`
   Options: `-- --date=2026-12-13 --manifestReads=144`

`manifestReads=144` reads all manifests of a day and lets the audit match crawler failures
with missing payloads; it needs more subrequests than the default budget, so raise
`AUDIT_MAX_SUBREQUESTS` only if your plan allows it.

The audit never writes. It only receives a `RawReader` and the config declares one binding (sample-raw).
