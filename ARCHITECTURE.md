# ARCHITECTURE

## Mission

Keep real trading execution and monitoring alive, isolated, and auditable even when `kai-trading-core` is restarted, redeployed, or temporarily unhealthy.

## Core design principle

**Execution state belongs to `kai-trading-exec`.**

That includes:
- execution plans accepted for processing
- submitted broker orders
- order state transitions
- fill events
- position-affecting execution outcomes
- runtime pause / kill-switch state
- monitoring loop liveness and checkpoints

`kai-trading-core` may read or summarize this state, but should not be the source of truth for it.

## Proposed topology

- `kai-trading-core` (strategy/read service)
- `kai-trading-exec` (execution runtime service)
- shared Postgres with clearly owned tables/schemas, or a dedicated execution schema
- KIS broker APIs / realtime feeds
- optional message/event bridge later if polling is insufficient

## Responsibility split

### In `kai-trading-core`
- produce candidate actions and execution plans
- calculate deterministic cumulative BUY targets before open and refresh quantities every two hours; keep original decision prices unchanged
- decide whether automation is enabled
- expose dashboard-facing aggregated views
- request runtime status from exec service
- correlate planned vs actual outcomes for analytics

### In `kai-trading-exec`
- validate and accept execution plans
- execute `core_sized` quantity revisions using lifetime fills and open-order reservations, without agent sizing or changes to Core prices; keep `exec_agent_sized` only for compatibility
- schedule next-open and intraday execution jobs
- place, amend, cancel orders
- watch open orders / fills / positions continuously
- enforce operational safety controls
- persist exact broker-facing facts and lifecycle timestamps
- reconcile internal state against broker truth after disconnects or restarts

## Service interfaces

### Northbound API from core/web to exec
- `GET /health`
- `GET /runtime/status`
- `GET /runtime/daily-board`
- `GET /runtime/safety`
- `GET /broker/session`
- `GET /execution-plans`
- `GET /symbols`
- `GET /symbols/{symbol}`
- `POST /broker/session/authenticate`
- `POST /broker/session/revoke`
- `POST /execution-plans`
- `POST /v4/execution-plans`
- `POST /v4/execution-plans/quantities`
- `POST /orders`
- `GET /orders`
- `GET /executions`
- `GET /positions`
- `POST /controls/pause`
- `POST /controls/resume`
- `POST /controls/kill-switch`

### Southbound integrations inside exec
- KIS REST trading endpoints
- KIS realtime order/fill notices
- KIS portfolio/order inquiry endpoints for reconciliation
- Postgres persistence

## Runtime model

`kai-trading-exec` should be split internally into small subsystems:

1. **API process**
   - operator/control endpoints
   - plan intake
   - read endpoints for status/orders/executions

2. **scheduler / dispatcher**
   - turns accepted plans into due execution jobs
   - handles next-open and intraday scheduling

3. **broker adapter**
   - encapsulates KIS-specific request signing, retries, throttling, auth/session, realtime approval, and response normalization

4. **monitoring loop**
   - tracks open orders, fills, target/stop triggers, and stale states
   - multiplexes many symbols through a shared scheduler instead of one OS worker per symbol
   - applies bounded broker-action capacity and explicit backlog reporting
   - drains durable quantity-reduction jobs using the existing job table on the independent dispatch worker: account-bound BUY cancellation followed by broker reconciliation; never sells filled shares to resize a target

5. **reconciliation worker**
   - periodic truth sync against broker APIs
   - repair drift after transient failures or process restarts

## Data ownership rules

### Exec-owned truth
- `broker_sessions`
- `broker_session_events`
- `execution_plan_items`
- `execution_jobs`
- `broker_orders`
- `broker_order_events`
- `execution_fills`
- `fifo_inventory_isolations`
- `runtime_remediation_events`
- `execution_positions`
- `runtime_control_state`
- `runtime_control_events`
- `monitoring_checkpoints`

The baseline migration also creates `execution_plans` as the parent intake
record for `execution_plan_items`. Broker session state is likewise exec-owned so
KIS authentication survives process restarts without leaking into
`kai-trading-core`. These tables are the initial durable boundary
for runtime state and are intentionally separate from strategy/read ownership in
`kai-trading-core`.

Entry ownership is lane- and family-specific. Signal-decider and short-term
entries may coexist for the same broker route and symbol, while another active
entry in the same normalized decision lane is blocked as a duplicate. Cash,
account risk, open-buy reservations, and symbol exposure remain aggregate across
lanes. Target, stop, and max-holding exits are capped to canonical fills
remaining in their exact entry family; missing, ambiguous, or unreconciled
lineage fails closed instead of borrowing another family's position. Signal
entries have no implicit time exit, while short-term entries are capped at three
inclusive holding sessions (the fill session is session one).

Before submission Exec stores the original command and any final price bind.
Broker acknowledgments cannot replace those commands. Reconciliation keeps
local strategy metadata, decision lineage, trusted origin and account scopes
even when missing or malformed. Transport fields cannot supply new ownership.
A Core-sized KRX position with one fully filled buy, no prior flat boundary
and no competing fills can prove quantity for stop and target protection even when only the
observation time is known. The broker order, cumulative amounts, route,
reconciled holding and original family must agree. For older rows missing the
original command, both local submission events must corroborate the family.
A balance refresh may follow the quote, but must be confirmed by evaluation
time. Any intervening fill invalidates this proof. No clock grace is allowed.
This evidence grants no entry authority or exact FIFO chronology. For a
verified signal rebound only, KIS order date and local submission date prove
the same trading session. The signed fifth-session timer may use this intact
lot once the clock is due. Exec verifies the original Core contract, audited
entry and matching timer again at submission. Other time limits remain
deferred until execution time is proven.
Broker holdings, open orders and sell reservations are still checked at dispatch.

The optional `krx_us_rebound` rule lane uses a separate typed v4 origin with
real run/evaluation/input identifiers and null agent provenance. It yields to
potential original-lane entries and owned holdings, preserves session ownership
across rule versions, and uses only cumulative Core sizing. Filled rule families
receive an explicit aware close-relative exit, checked consistently in the
cache and durable monitor. The independent entry flag defaults off; protective
exits remain available when entries are disabled. See
[the rule contract](docs/RULE_ORIGIN_CONTRACT.md).

### Core-owned truth
- signal-decider decisions
- factor/screening data
- historical evaluation artifacts
- planning policies and strategy configuration

### Linked analytics views
Core may join or ingest exec outputs for:
- planned vs actual execution outcome review
- dashboard summaries
- post-trade analysis
- agent-assisted review

## Failure isolation goals

A restart of `kai-trading-core` must **not**:
- stop open-order monitoring
- clear runtime pause state
- lose kill-switch state
- interrupt realtime notice ingestion
- orphan in-flight execution jobs

A restart of `kai-trading-exec` should recover from persisted state and reconciliation without requiring core re-dispatch.

## Safety design requirements

- default-safe automation gates
- explicit live-trading mode separation from mock/sim modes
- idempotent order submission keys
- operator kill-switch with durable persisted state
- full audit trail for all outbound broker actions
- rate limiting / retry budget controls
- stale-monitor alarms and heartbeat timestamps

### Four-model funding and recovery

Setting `KAI_EXEC_FOUR_FUNDING_MANIFEST` in the service process immediately
sets legacy automatic domestic KIS buys to zero. Even a missing or malformed
policy keeps the restriction active. Existing sales retain their own risk
checks. Enrollment can precede `effective_session` for pre-open verification.
It never grants permission to send an order.

Use an absolute private file owned by the service user in an owner-only
directory. Its exact fields are `schema_version=four_funding.v1`, `mode=live`,
the keyed `account_scope`, ISO `effective_session` and integer `legacy_krw=0`.
Set up opening capital in two independent steps.

1. Reconcile the original disposable stock cash, net of outstanding obligations
   and excluding new ETF money, against source records. Retain its immutable
   amount and digest. Split evenly and keep an odd won unspent. ETF funding
   starts at zero unless a separate settled KRW 10M transfer is verified.
2. The operator pins the independently checked opening facts in protected
   deployment configuration as `KAI_EXEC_FOUR_FUNDING_EVIDENCE_SHA256`.
   Use the lower-case SHA-256 hex of `FundingEvidence` JSON excluding only
   `verified_at` and `signature`, serialized with Python
   `json.dumps(facts, sort_keys=True, separators=(",", ":")).encode()`.
   Never derive this pin from an unchecked runtime sidecar. A verifier writes
   `<policy>.evidence.json` using the path-bound HMAC in `four_funding.py`.
   Exec holds this same key, so the HMAC detects corruption and binds the path
   but cannot prove independent authorization. Keep control of deployment
   configuration separate from write access to the sidecar. Treat compromise
   of Exec or its configuration as a reason to suspend new purchases.

`FourLedger.initialize_live` accepts a freshly reverified original snapshot.
The deposit can be older. Refreshing its verification timestamp requires no
pin change. If ETF funds settle later, approve the augmented pin once and
reuse the original stock amount and digest unchanged. A repeated deposit
never adds capital. Preserve the ledger, its marker and audit evidence.

**Interrupted enrollment.** Stop new enrollments and retain a consistent
backup of `<policy>.sqlite`, its journal files and `.sqlite.enrolled` marker.
An empty file left before marker creation can retry the same verified seed.
A marker with no committed ledger blocks automatic initialization. Restore
the matching backup at the original path and reconcile all broker orders,
fills and balances before resuming. If no backup exists, require independent
review of the enrollment attempt and order history. Only after confirming
that no ledger ever committed and no orders exist may an operator archive
that failed attempt and retry the original approved seed. Never clear the
marker to bypass a missing or uncertain ledger. An older live ledger without
`live_funding` remains untouched and unusable until separately reconciled and
migrated. Mock and paper ledgers keep their original schema.

## Delivery phases

### Phase 1
- repo bootstrap
- runtime skeleton
- health/status endpoints
- execution plan schema draft
- persistent safety state

### Phase 2
- real execution plan intake
- KIS adapter abstraction
- next-open execution flow
- order persistence lifecycle

### Phase 3
- intraday target/stop monitoring
- reconciliation loop
- runtime safety controls
- core integration endpoints

### Phase 4
- dashboard/operator read models
- alerting/observability
- post-trade analytics hooks

### Execution quote evidence v1

Live KRX submit outcome events may carry an optional execution_quote_evidence
object. Its allowlist includes version, route, symbol, side, order type, time
in force, decision and adapter timestamps, bid and ask with displayed sizes,
exchange orderbook timestamp, local receipt, source and, for buys when
verified, final liquidity fields. Treat absent or null data as unknown.
An acknowledgement timestamp is never a fill timestamp. The weekly slippage
export consumes only local events and broker records.

The legacy fill repair changes stored execution price, exact consideration
and mirrored price only after checking the original order. A flat inventory
check protects open lots. It does not establish that past reports are valid.
Audit reports, downstream copies and outcome links separately for each
incident. FIFO is computed when read. Broker positions follow the balance
source. Do not regenerate immutable evidence or model responses on startup.

## KRX watch rebound

When `KAI_EXEC_KRX_WATCH_REBOUND_ENABLED=true`, an unfilled Core v4
`at_or_below` KIS stock watch whose best ask reaches or falls below its stop
waits for a new entry. The autonomous loop keeps session, plan and lane specific
observations in the entry risk context. The public evaluation route cannot
supply rebound evidence. There is no new agent, scheduled job or KIS request.

The floor is one third of the original trigger-to-stop distance above the
observed low, rounded up to the next valid tick. The protective stop is a tick
below that low. The recovery target is the original trigger. Require two fresh,
nondecreasing asks at or above the floor 10–180 seconds apart with increasing
turnover, then a later, lower ask within 30 minutes. A lower low or loss of the
floor invalidates confirmation. The entry cap uses live spread and configured
round-trip costs with the existing intraday minimum net reward/risk of at least
1.80. Core's quantity, risk budget and entry ceiling stay binding. A partial
fill, open order, uncertain submission or exit prevents any new repricing.

The original payload, decision prices and Core reservation stay immutable.
A qualifying observation binds the runtime stop and target together with an
entry audit in one transaction. Intake cannot supply those runtime keys.
The order carries the audit ID. At the broker boundary, validate the latest
touch, quote, low, quantity revision and exposure again alongside the existing
risk gates. The paired exits survive restarts and later sessions.

To stop new rebound entries, set the flag to false and restart. This keeps
previously tracked entries on hold and existing exit protection active.
Do not downgrade to a build without audited exit support while any active
plan uses a rebound band.

### Core signal watches before the original stop

The signed Core sizing_inputs.signal_rebound policy selects signal_rebound_v1.
The existing KRX watch rebound switch must be enabled. This opt-in rule
applies only to unfilled signal-decider KIS stock watches for the plan date.
It cannot be added, removed or changed by a quantity refresh. Manual quotes
cannot advance the state machine. Other watches retain the existing behavior.

A fresh executable ask at or below the trigger establishes the first level.
A distinct lower ask and then a rising ask at least one tick above the low
and no higher than that first level are required. A verified best bid at or
below the original stop invalidates the session. Each step requires a new
exchange time after the previous receipt, positive level-one sizes and an
uncrossed book. The existing quote supplies depth without extra requests.

The target stays fixed. The protective stop can widen toward 0.75 ATR14
within the net reward/risk floor of 1.8 or any stricter configured floor.
Round shares down to retain the original cost-inclusive downside, cap at
the best ask size, and recheck quantity, costs and prices before sending.
Sub-threshold entries also require positive projected net payoff under both
the original and updated geometry. Exit changes use the existing audited
binding and cannot be repriced after exposure.

For these new positions Core supplies a five-session deadline, including
entry day, 11 minutes before the scheduled KRX close. The time exit coexists
with the protective siblings. A live order still requires valid market and
account evidence. Retain this exit-aware runtime while positions remain open.

### Preserving existing account identity for the four books

A live KIS installation using an existing position alias can opt into
`KAI_EXEC_FOUR_ACCOUNT_KEY_PATH` for the four books only. Use an absolute path
to a private regular file containing 32 random bytes, with owner-only permissions
on the file and parent directory. Provision it once outside the repository.
The binding covers the account, product, original alias scope and runtime mode.
Store the resulting opaque binding in the manifest and the verified funding
facts. Keep the deployment pin independent of the attestation.

Do not rotate the recovery secret or change position identity to enroll a book.
A site already using a stable recovery key must keep the existing binding and
omit the separate file setting. A missing, ambiguous or changed key cannot
approve the prior book. Preserve the original file securely for recovery.
