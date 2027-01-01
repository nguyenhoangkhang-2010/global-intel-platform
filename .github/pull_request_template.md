## What and why

<!-- One or two sentences. Link the roadmap item in docs/roadmap.md. -->

## How it was verified

<!-- Commands run and what you saw. For pipeline changes: scripts/verify-consistency.ps1 result. -->

## Checklist

- [ ] `docker compose up -d --build` still brings the stack up
- [ ] CI is green
- [ ] Measured numbers changed? `docs/results.md` updated and the commit that produced them is named
- [ ] Alert rule added or changed: boundary rows added to `flink/sql/adhoc/alert_rules_test_*.sql` and `scripts/test-alert-rules.ps1` passes
- [ ] New source or topic: `scripts/create-topics.sh`, `flink/sql`, `db/init` and `docs/runbook.md` updated
