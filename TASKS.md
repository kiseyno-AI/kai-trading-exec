# TASKS

## Immediate backlog

1. Define execution-plan contract from `kai-trading-core` to `kai-trading-exec`
2. Add persistent runtime safety controls (`pause`, `resume`, `kill-switch`)
3. Model execution jobs, broker orders, fills, and reconciliation events
4. Implement KIS adapter abstraction and authentication lifecycle
5. Implement next-open buy execution flow
6. Implement intraday target/stop auto-sell monitoring
7. Implement restart-safe monitoring checkpoints and liveness reporting
8. Add core-facing status/read endpoints
9. Add integration tests for outage/restart/reconciliation cases


## Reviewed ex-rights follow-up

- After the 2026-12-30 operator window, retire the one-case CLI when its audit
  has been reconciled. Keep adjusted exit proof and quote guards for any
  outstanding converted lot. Reconcile the actual credited quantity separately.
