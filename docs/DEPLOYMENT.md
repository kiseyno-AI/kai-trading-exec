# Deployment and schema runbook

This is the production upgrade path for `kai-trading-exec`. It favors preserved
broker truth over availability. Never migrate while an API, dispatcher,
monitor, reconciliation loop, or Alpaca strategy writer can still write the
database.

## Standard upgrade

1. Pause automated submission and drain every process that writes the target
   database. Confirm no coordinator cycle remains in flight.
2. Create a compressed PostgreSQL backup with `pg_dump -Fc`. Verify the file is
   non-empty and readable with `pg_restore --list` before continuing.
3. From the release checkout, let exactly one owner run `alembic upgrade head`.
   Do not start another migration-capable launcher concurrently.
4. Verify the checked-in OpenClaw runtime contract with:
   `.venv/bin/python scripts/sync_openclaw_runtime_contract.py --check --agent exec-agent`.
   Treat any status other than `match` as a deployment block. The check is
   read-only and never prints the contract body. Contract location precedence is
   explicit `--openclaw-home`, `OPENCLAW_STATE_DIR`, then `~/.openclaw`.
5. Start the API with `start-api-no-migrate.sh`. Confirm `/health` reports the
   single Alembic head printed by `.venv/bin/python -m alembic heads` from the
   exact release checkout (`202610070001` at the time of this update), all
   schema invariants, and a ready startup gate. Never copy an older literal
   revision from this runbook into deployment automation.
6. Start dispatchers and monitoring only after health is ready. Keep the runtime
   paused until account scope, open orders, positions, and risk fences have been
   reviewed.

A clean service shutdown closes the process-local broker admission fence before
workers drain, but it does not rewrite durable operator controls. Startup repairs
only a legacy pause whose linked applied event exactly matches the retired
`lifespan_shutdown` transition. Operator pauses and kill switches remain in
force. Review the same evidence above and issue an explicit operator resume only
when existing risk-off, kill-switch, and Core buy-authority fences also permit
it; deployment must never infer that restart means permission to buy.

`start-api.sh` combines migration and startup and is suitable only when the
target database is already drained and that process is the sole migration owner.
`start-api-no-migrate.sh` does not bypass readiness: a missing revision,
constraint, partial-index predicate, or scope invariant keeps automation blocked.

While PostgreSQL starts, Exec checks the schema before serving HTTP. It waits
2, 4, 8 and 16 seconds between probes, then 10 seconds up to six more times
(a 90-second window including probe time). A final probe can finish after
that window. An explicit PostgreSQL authorization error or schema mismatch
blocks automation immediately. If the last probe fails,
the API serves diagnostics with automation blocked. Check the database and
restart Exec once it is ready. A later healthy probe cannot start workers in
that process or clear an operator pause.

If the runtime-contract check reports `missing` or `mismatch`, compare the
reported hashes with
`runtime_contracts/openclaw/v1/exec-agent/AGENTS.md`. Only after review, repair
the single workspace file with the same command plus `--install`, then rerun
`--check`. An unsafe workspace/target exits with status 2 and must be repaired
manually; do not replace symlinks or special files automatically. Contract
installation does not alter `KAI_EXEC_EXEC_AGENT_ENABLED`, the runtime pause or
kill switch, hourly risk-off, Core authority, or account drawdown latches.

At decision time, Exec captures the live contract before and after each OpenClaw
call. It accepts only a server-issued, one-time proof bound to the exact agent,
model, requested and reported session identities, and canonical request digest.
Path or content drift, proof transplantation, and replay all fail closed; a CLI
response cannot mint its own authorization evidence.

## Current scope migrations

PostgreSQL revisions `202609080002`, `202609090001`, `202609090002`,
`202609090003`, `202609090004`, `202609110001`, `202609110002`, and
`202609110003`, plus `202610020001`, `202610020002`, and `202610070001` require
the drain above. They add execution-job uniqueness, shared KIS token
generations, exact FIFO/position route scope, legacy JSON redaction,
monitoring/crypto account scope, scoped Core buy-authority state, and an atomic
Core delta-dispatch batch key. Revision `202610020001` removes the redundant
persisted `automation_enabled` value; the API compatibility field is derived
from pause and kill-switch state. Revision `202610020002` reclassifies unsized
Core signal/short-term watches as sizing-pending so they cannot enter monitoring
before a verified quantity exists. Revision `202610070001` scans existing
execution-plan payloads before adding its unique constraint, so it must not run
beside an API, dispatcher, monitor, reconciliation loop, or strategy writer.
Some revisions take exclusive table locks.

Legacy rows whose owner cannot be proved remain null-scoped and quarantined.
The partial unique indexes intentionally preserve only the legacy key for those
rows; pre-existing duplicate legacy keys stop the migration before DDL.
Attributed account/route-scope revisions are not safely downgradeable because
dropping their columns would erase ownership. Restore the verified pre-upgrade
backup or roll forward; downgrade is supported only while the affected tables
are empty or entirely legacy-unscoped.

## Post-upgrade authority and evidence checks

Keep the runtime paused while validating the Core-to-Exec authority bridge. The
observation endpoint is an internal Core-owned protocol, not an operator resume
API; do not handcraft observation IDs or material fingerprints.

1. Start the upgraded Exec API, then the upgraded Core API with the same exact
   runtime mode and KIS account route.
2. In mock or paper, let Core run one OPEN authority cycle. Core must persist its
   authority state and pending outbox transactionally, then call Exec
   `POST /runtime/core-buy-authority/observations` before any v4 buy dispatch.
   Even a candidate-empty cycle reports both markets. Verify that unavailable
   evidence produces an explicit block for the affected market.
3. Confirm the exact observation and scope appear in
   `core_buy_authority_observations` and `core_buy_authority_states`. An
   interrupted projection must leave `projection_pending=true` and the scoped
   fence active until the same observation ID completes safely.
   Projection locks only matching current-session item rows in ID order.
   Keep parent plans and unrelated writers out of this lock sequence.
   Confirm repeated blocks retain their latest market evidence without new
   per-item writes for already covered entries.
4. Upgrade Exec before enabling the new policy on Core. A legacy receiver
   may reject the policy with HTTP 422. A missing market list in a response to
   the new policy also prevents new entries.
   Check the latest matching ACK for `applied` or `duplicate` and
   `projection_pending=false`. With `observed_only_per_market_v1`, test a
   mixed decision. Confirm `fence_active=true` and only the healthy market in
   `allowed_markets`. Verify that unknown and conflicting listings stay blocked.
   Legacy observations still require `fence_active=false` for dispatch.
   A stale or mismatched ACK and transport failure never grant permission.
5. Confirm the projection affects only eligible Core-v4 KIS/KRX/KRW items for
   the exact runtime/account scope. It must not release or block unrelated KIS
   US, Alpaca, Upbit, crypto, or other-account lanes.

Authority or drawdown recovery releases only its scoped latch. It never resumes
the whole runtime, clears the kill switch, bypasses hourly risk-off, or revives
a rejected, cancelled, or expired order. After the operator-controlled runtime
resume, each fresh candidate must still pass every current account, session,
quote, capital, exposure, sizing, and broker-boundary gate.

Monitoring writes merge only locally changed context keys at the database update,
so a concurrent Core quantity revision keeps its matching server audit binding.
Current-session quarantined Core quantity watches may repair a lost older binding
only from the unique newest accepted server revision audit and intact original
contract. This records a dedicated proof-repair audit and preserves quantities,
manual-review status, jobs and fences; it grants no execution reactivation.
The event is `core_quantity_revision_binding_repaired`. Monitoring cannot delete
or replace that server-owned marker. Repair maintenance uses a fresh transaction,
defers caller-owned work, and skips already-proven bindings before row locking.

Before quarantining a failed contract check, Exec locks the plan items and
reads the current quantity, audit binding and other unchanged item fields
together. A second check must still fail to quarantine the entry. A valid
revision does not reactivate revoked entries or override the market fence.

Legacy BUY quarantine reads a committed position snapshot only to choose between
`contract_quarantined` and `manual_review_required`. Both revoke entry jobs and
preserve protective SELL items. This classification must not request position
row locks while holding item rows: quantity/exposure maintenance reserves the
position table before locking items. Exposure checks that may restore authority
or retire exits retain their default position locks and serialization.

Before enabling US new buys, verify that every non-zero holding has a finite,
non-negative broker valuation or the deterministic average-price, quantity, and
unrealized-P/L proof, and that every open buy has a known positive-price
notional. Missing proof remains blocked. Legacy cumulative fills without
explicit `fill_time_precision` are treated as `observed_upper_bound`; FIFO
chronology and US new buys remain blocked until a later exact-scope
verified-flat boundary. Duplicate fill identities are safe to collapse only
when quantity, base/quote notional, price, settlement currency, transaction
cost, coverage, source, and currency-conflict evidence agree. Any conflict
excludes the full group from realized P/L and keeps the US buy gate closed.

KIS token-lock and cache waits are bounded by the issuance lease's monotonic
deadline, including sync callers. A timeout is a retryable HTTP `503` classified
as `TRANSIENT` / `RETRY_PENDING`: allow contention or the lease to clear and
retry the normal operation. Never bypass the shared cache, issue an
uncoordinated token, or manually replay the failed broker request.

## Legacy position attribution

### Live KIS/KRX legacy flat row

Do not use positive-holding attribution to repair a historical flat row. Drain
all Exec writers and run the dedicated exact-symbol dry-run instead:

```bash
.venv/bin/python scripts/refresh_execution_position_truth.py \
  --runtime-mode live \
  --kis-krx-flat-rebind-symbol 029460
```

Copy the one returned position ID and fingerprint into the apply command:

```bash
.venv/bin/python scripts/refresh_execution_position_truth.py \
  --runtime-mode live \
  --kis-krx-flat-rebind-symbol 029460 \
  --apply \
  --approve-position 'POSITION_ID=64HEX_FROM_DRY_RUN' \
  --actor 'operator-name' \
  --reason 'fresh complete KIS KRX flat proof reviewed'
```

The approval is bound to an opaque HMAC of the exact configured KIS
account/product without changing the deployment's canonical account scope. It
uses the stable account-scope secret when configured, or the existing KIS app
secret; a route label alone is not account proof. Apply adopts the shared token
before reserving the database writer and obtains a second account snapshot after
serialization and row/collision locks are held. Continue only when both broker
collections are fully paginated and parsed, the configured account and KRX
route match, the timestamp is current, `open_orders_error` is present and null,
and the exact symbol is absent from both holdings and open orders. A
`KIER2570` daily-order-query response is incomplete proof and must remain
blocked. The command updates the existing row in place, records a redacted
current-flat proof and immutable audit event, and has no order/fill/P&L mutation
path. Confirm the same position ID remains. A generic position-sync payload is
not the specialized revocation-proof contract; the normal sync only preserves
an already-fresh exact proof under the narrow conditions described below.
An exact apply replay may report idempotent; any row/proof mismatch requires a
new dry-run rather than repair in place.

If the proof expires before Core consumes it, preserve the canonical row and
original audit and create a new proof generation:

```bash
.venv/bin/python scripts/refresh_execution_position_truth.py \
  --runtime-mode live \
  --kis-krx-flat-proof-refresh-symbol 029460

.venv/bin/python scripts/refresh_execution_position_truth.py \
  --runtime-mode live \
  --kis-krx-flat-proof-refresh-symbol 029460 \
  --apply \
  --approve-position 'POSITION_ID=64HEX_FROM_REFRESH_DRY_RUN' \
  --actor 'operator-name' \
  --reason 'refresh exact canonical broker-flat proof generation'
```

The refresh dry-run requires one exact canonical KIS/KRX row, zero quantity and
base quantity, null average price, reconciliation provenance, and a valid
immutable chain through every refresh generation to the original bind. A
generic broker payload is not revocation proof. The command accepts it only as
a narrow recovery source when it has the exact persisted live-sync shape, both
KIS responses have `rt_cd=0`, both `output1` values are well-formed lists with
no duplicate identities, coverage is complete, the configured account matches,
the target symbol is absent even as a zero row, and its reconciliation timestamp
is newer than the prior proof event.

Apply obtains the shared KIS token, takes the same
process/file/PostgreSQL account lock and row boundary, and re-fetches broker
truth after locking. Holdings and open orders must be complete, current, and
absent for the symbol, and the snapshot must be newer than the persisted proof
or generic supersede. Apply changes only `raw_payload` and
`last_reconciled_at` on the same position row and appends a distinct immutable
refresh event linked to the prior proof. It does not edit or delete older audits
and has no broker order, fill, strategy, or P/L mutation path.

Normal position sync preserves the exact specialized row without advancing its
timestamp only while its broker snapshot and event remain within the hard
five-minute authority window and the new snapshot is another complete,
successful target-absent result. A target holding/open order, malformed complete
response, or expired proof intentionally supersedes the specialized payload;
Core then fails closed until this reviewed refresh is run. An incomplete
snapshot never proves absence. If it contains a parsed positive target holding
or open order, reconciliation durably persists that strong positive exposure
before returning the existing incomplete-coverage error. If the target is
absent, reconciliation leaves the row unchanged, infers no zero, and returns the
same error. Replaying an exact approval returns `refreshed_count=0` only while
the latest specialized row/event remain byte-exact and fresh. A generic
supersede, stale proof, or any row/full-lineage drift requires a new dry-run and
fresh broker reads.

### Non-flat positions

Use this only for non-flat `execution_positions` blocked at startup because their
provider/account/exchange attribution is null. Supported paths are KIS exact
exchange attribution and the isolated Alpaca paper `US` equity route. Neither
path submits, amends, or cancels orders.

Keep every writer drained and repeat the following separately for each actual
exchange. Never use `ALL`, guess an exchange, or copy a fingerprint between
runs. Source the service environment first; credential-bearing database URLs
must stay in `KAI_EXEC_DATABASE_URL` and must not be expanded into argv.

```bash
.venv/bin/python scripts/refresh_execution_position_truth.py \
  --runtime-mode live \
  --legacy-attribution-exchange KRX
```

Review the dry-run JSON against the broker account. For each eligible row, copy
the exact position ID and 64-character evidence fingerprint into the apply call:

```bash
.venv/bin/python scripts/refresh_execution_position_truth.py \
  --runtime-mode live \
  --legacy-attribution-exchange KRX \
  --apply \
  --approve-position 'POSITION_ID=64HEX_FROM_DRY_RUN' \
  --actor 'operator-name' \
  --reason 'exact broker holdings reviewed'
```

Repeat `--approve-position` for additional reviewed rows. Partial approval is
allowed, but the runtime remains blocked while even one non-flat unscoped row
remains. Apply re-fetches complete broker holdings, compares the fingerprint in
constant time, locks every target row, rechecks its digest/quantity/average price,
and rolls back all changes if evidence drifted or an identity collision exists.
Apply also shares the order-admission lock namespace. KIS uses its
account/currency scope. Alpaca uses the provider-wide pre-auth `ACCOUNT` scope
for the local and file locks, then the authenticated account's exact `ACCOUNT`
scope for the PostgreSQL transaction lock. File-backed SQLite takes the matching
file lock before reserving the database writer; PostgreSQL also takes a
non-waiting table lock for the final collision boundary.

For an Alpaca paper database, load the same paper environment used by the 8011
service and use the canonical `US` route:

```bash
export KAI_EXEC_RUNTIME_BROKER_PROVIDER=alpaca
.venv/bin/python scripts/refresh_execution_position_truth.py \
  --runtime-mode paper \
  --legacy-attribution-exchange US
```

This path is rejected outside paper mode or when
`KAI_EXEC_RUNTIME_BROKER_PROVIDER` is not `alpaca`. A row receives an approval
fingerprint only when a current, complete, broker-authenticated Alpaca
US-equity snapshot proves the exact account, symbol, positive fractional
`base_quantity`, and average price. For Alpaca only, average price follows the
declared `NUMERIC(18,4)` storage precision: the raw broker value must fall
strictly inside the same round-half-up storage bucket, while both raw broker and
stored values remain bound into the evidence fingerprint. Exact half-quantum
boundaries are rejected. Apply still requires each dry-run position ID and
fingerprint separately, re-fetches broker truth under the same locks, and rolls
back on any drift. `NASD`/`NYSE`/`AMEX` must not be guessed for Alpaca; its
execution and reconciliation route is exactly `US`.

`OTCB` and `OOTC` are attribution-only exceptions, not trading exchanges. In
live mode their dry-run uses the fully paginated KIS all-US balance endpoint
through a holdings-only adapter; it does not query orders, quotes, or buying
power. A row receives a fingerprint only when the broker holding has the exact
requested exchange, symbol, positive quantity, and average price, with no
duplicate or target-route collision. Use the deployment's canonical KIS account
scope: either `KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_SCOPE_SECRET` with at least 32
UTF-8 bytes or the same non-secret
`KAI_EXEC_EXECUTION_POSITION_ACCOUNT_SCOPE` route label used by the active
runtime. The command exits before opening the database if neither is available.
Do not switch scope sources between dry-run, apply, and restart; doing so would
separate the quarantine rows from the US-buy safety fence.
Run each exchange separately, for example:

```bash
.venv/bin/python scripts/refresh_execution_position_truth.py \
  --runtime-mode live \
  --legacy-attribution-exchange OTCB
```

An approved OTCB/OOTC row is stored as `account_attributed_quarantine` with
`trade_eligible=false`, `monitoring_eligible=false`, and manual review required.
This can remove the null-scope startup blocker after every legacy row is handled,
but it does not enable OTC order routing, quotes, monitoring, or reconciliation.
Manage any eventual exit directly with the broker until a separately reviewed
execution route exists.

For OTCB/OOTC dry runs, `quarantined_on_apply_count` is the number of exact,
eligible matches that can be explicitly approved. `manual_review_count` includes
all rows that remain manual-review-required, including those eligible quarantine
matches and any ineligible candidates. After apply, `quarantined_count` is the
number of approved rows actually written.

After every real exchange is processed:

1. Re-run each dry-run and confirm no eligible legacy position remains.
2. Verify the count of non-flat rows with null provider/account/exchange scope is
   zero. Confirm broker-order and fill counts did not change.
3. Restart the API; the startup readiness latch cannot be cleared in-process.
4. Verify `/health` reports `dependencies.runtime_schema.status=ok`, the startup
   gate is ready, and every live position has the expected opaque account and
   exact exchange scope.

The ordinary command without `--legacy-attribution-exchange` remains the
separate stale/missing scoped-position analysis/apply workflow.

## Rollback

If code startup fails before any new scoped write, stop all processes and restore
the verified backup or fix forward. Once a migration or attribution has stored
new ownership data, do not force a destructive Alembic downgrade. Preserve the
paused state, retain the database and backup, and roll forward with a reviewed
repair.

### One unsubmitted KIS protective stop

A legacy Core buy may remain quarantined even after its sole KRX fill has
reconciled. A maintained stop or target can use the intact lot only at its
original Core price, with the preserved-exits audit, linked original entry,
lane, quantity, account, fill and broker evidence. The normal monitoring and
broker checks still run. This proof cannot authorize entries or a time exit.

A historical KIS hashkey failure may still reserve the position after a
replacement stop is active. Use the Exec environment for the intended account
and the local order primary key. Preview one reviewed order with
`python scripts/retire_unsent_protective_stop.py --symbol SYMBOL --order-id ID`.
The preview uses a read-only PostgreSQL transaction. This command applies only
to a single proven EGW00318 signing failure with no broker submission, unknown
outcome, competing sell, fill or sell job, and an equivalent replacement.

Before applying, independently reconcile holdings and outstanding orders,
retain a private before-image, stop dispatch and verify it is stopped.
Repeat the same command with `--apply --dispatch-stopped`. The flag records
the operator's assertion and does not check running processes. The serializable
transaction rechecks the evidence under locks, marks the failed local attempt
terminal, supersedes its previous monitor and appends an order event and item
audit. It never sends an order. Verify the replacement quantity and unchanged
trade history, restart Exec and check both price monitors. Treat any error
as a reason to inspect the latest state before attempting another correction.
A code rollback does not reverse a committed audit or rearm the old stop.
