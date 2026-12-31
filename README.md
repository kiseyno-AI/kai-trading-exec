# kai-trading-exec

Always-on execution runtime for the KAI trading stack.

Exec accepts plans from `kai-trading-core`, applies account and market safety
gates, submits broker orders, monitors targets/stops, reconciles against broker
truth, and persists the complete lifecycle for orders submitted through Exec.
Core's legacy/direct-KIS rows and their reconciliation remain Core-owned.
Strategy research, broad market-data collection, factor scoring, and portfolio
prioritization also belong in Core.

## Quickstart

Python 3.12 or newer is required.

```bash
python3.12 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev]'
mkdir -p var
PYTHONPATH=apps/api python -m alembic upgrade head
./start-api.sh
```

The primary API listens on `http://127.0.0.1:8010` by default.

For the operator UI on iPhone Safari, connect the phone to the same Tailnet and
open the [KAI Trading Web UI](https://gangseunghyeon-uiui-macmini-1.tail1d831c.ts.net/trading-web).
The production Web service runs locally on port `8383` behind that HTTPS entry
point. Do not enter `127.0.0.1:8010` or `127.0.0.1:8000` on the phone: loopback
resolves to the phone itself. Do not expose Exec directly merely to enable
mobile UI access.

```bash
curl http://127.0.0.1:8010/health
curl http://127.0.0.1:8010/runtime/status
curl http://127.0.0.1:8010/runtime/safety
curl http://127.0.0.1:8010/runtime/daily-board
curl http://127.0.0.1:8010/runtime/monitored-symbol-membership
curl http://127.0.0.1:8010/runtime/portfolio-risk
```

`start-api.sh` applies Alembic migrations before Uvicorn. Use `start-api-no-migrate.sh` only when migration ownership is deliberately handled by a separate deploy step.

Production upgrades use a strict five-step sequence: drain every writer, verify
a restorable backup, run one migration owner, validate `/health`, then start the
workers. Do not run `start-api.sh` against a database that is still being written;
use `start-api-no-migrate.sh` only after the separately owned migration succeeds.
The current revision matrix, non-reversible scope rules, legacy-position
attribution procedure, and rollback limits are in
[docs/DEPLOYMENT.md](docs/DEPLOYMENT.md).

## Safety

- The default bind is loopback-only. Every launcher exits before migration or startup when `KAI_EXEC_API_HOST`/`HOST` is non-loopback and `KAI_EXEC_API_BEARER_TOKEN` is empty. The application also rejects non-loopback requests at runtime when no token is configured, covering direct Uvicorn CLI binds that bypass launcher checks.
- For a non-loopback bind, use a strong bearer token and send `Authorization: Bearer <token>` on every request except `GET /health` and `OPTIONS`. Do not expose Exec directly to the public internet.
- The default runtime mode is `mock`; automation and autonomous runtime are disabled by default.
- `paper` and `live` state must use separate processes and databases. Each supplied launcher forces its runtime broker provider after loading environment files, and the paper launchers keep every live-trading gate closed.
- Live KIS US and Alpaca strategies require separate enable flags in addition to `KAI_EXEC_RUNTIME_MODE=live`. Upbit live submission is not implemented.
- Pause, kill switch, account drawdown gates, buying-power checks, exposure caps, session routing, idempotency keys, and reconciliation remain mandatory regardless of the caller.
- Account-loss recovery is conservative and durable: a blocked KIS buy latches its account/currency scope, recovery needs multiple fresh observations after a cooldown, and release never rewrites the rejected source order.
- The idempotency intent is committed before the broker call. An unexpected pre-call failure is persisted as `failed`; if submission has started and no acknowledgement is available, the order becomes `manual_review_required` with a `submit_outcome_unknown` event. Its cash or sell quantity remains reserved across sessions, and no replacement order should be created until an operator records terminal broker truth. Raw exception details are not returned.
- Rejected-order retries remain bound to the persisted provider, opaque account scope, venue, asset class, exchange, plan item, failure/attempt, and idempotency lineage. A later session route change creates no replacement order and moves the source to manual review. Only a conclusive pre-submit replay may exclude its own reservation; unrelated pending, unknown-outcome, and open orders still reserve funds or holdings. Alpaca `buying_power` is already net of broker-visible open orders, so those orders are not subtracted twice, while local intents the broker has not seen remain reserved.
- `/runtime/portfolio-risk` is an advisory read model. It does not place, amend, cancel, or reconcile orders.
- `/runtime/monitored-symbol-membership` is a read-only KRX membership snapshot for Core. Consumers may remove a previously observed symbol only when `membership_complete` is `true`; partial or unavailable snapshots are additive evidence only.
- Never commit `.env`, `.env.paper`, broker credentials, account identifiers, database files, or runtime logs.

Example authenticated non-loopback configuration:

```bash
KAI_EXEC_API_HOST=0.0.0.0 \
KAI_EXEC_API_BEARER_TOKEN='replace-with-a-long-random-secret' \
./start-api.sh
```

```bash
curl http://server:8010/runtime/status \
  -H 'Authorization: Bearer replace-with-a-long-random-secret'
```

### Expired protective stop evidence

If a live KIS KRX stock balance expires between the scheduled reconciliation and
a stop check, a verified family exit stays in `stop_sell_monitoring`. Its stale
authorization is deferred. The normal coordinator refreshes the balance at the
next due cycle. A new quote, position, family, and order checks are required
before dispatch. Missing or future-dated evidence still requires review.
Every crossed stop waiting on that balance immediately reports degraded
actionability and coverage. Repeated evaluations of the same snapshot preserve
the original waiting event. A failed scheduled reconciliation reports a worker
error. Investigate the refresh failure without disabling the monitor.

One historical replacement can be reviewed offline if its predecessor has a
proven, retired pre-broker hashkey failure. Use the production Exec environment
and exact internal identifiers. Preview is a serializable read-only transaction.

```bash
python scripts/retire_unsent_protective_stop.py --symbol "$SYMBOL" \
  --order-id "$RETIRED_ORDER_PK" --restore-item-id "$STOP_ITEM_ID" \
  --authorization-id "$STALE_AUTHORIZATION_ID"
```

After operator review, stop dispatch and all writers before repeating the
same command with `--apply --dispatch-stopped`. Both restoration IDs are
required together. Omitting both selects the separate unsent-order retirement
operation. Restoration requires fresh reconciled holdings, full sellable
quantity, an empty broker open-order snapshot, and a provable preserved exit.
The command audits the transition to monitoring only. It never replays a
trigger, calls the broker, changes a buy authorization, or creates a job.
If the balance expires again before evaluation, dispatch waits for another
fresh reconciliation and quote, even after successful operator restoration.

## Runtime matrix

| Runtime | Launcher | Default port | Database | Forced isolation |
| --- | --- | ---: | --- | --- |
| Primary Exec | `start-api.sh` | 8010 | `var/kai_trading_exec.db` | KIS provider; runs migrations |
| Primary, migration skipped | `start-api-no-migrate.sh` | 8010 | configured database | KIS provider; no Alembic upgrade |
| Alpaca paper | `start-alpaca-paper.sh` | 8011 | `var/alpaca_paper_exec.db` | Alpaca provider; KIS coordinator off; Alpaca crypto/US paper strategies on by default; Alpaca live gates off |
| KIS US paper | `start-kis-us-paper.sh` | 8012 | `var/kis_us_paper_exec.db` | KIS provider; KIS US paper path on; degraded realized-PnL coverage explicitly allowed for paper; every live gate remains off; Alpaca workers off |

All launchers use `python3.12` by default and allow an explicit `PYTHON_BIN` override. Service definitions should pin `PYTHON_BIN` to this repository's `.venv/bin/python`; keep that virtual environment present and rebuild it after Python upgrades. They source `.env` first and paper launchers then source `.env.paper`; forced isolation settings are applied after both files.

Each process owns its database pool and monitoring state. Keep the total configured pool capacity across processes below the PostgreSQL connection budget. Never point independently scheduled provider runtimes at the same SQLite file.

## Architecture and execution flow

Exec is a FastAPI application backed by SQLAlchemy and Alembic. Core supplies decisions and plan material; Exec owns accepted execution state, broker-facing lifecycle, runtime controls, and scoped fill/position truth. HTTP routes and enabled background workers use the same execution services.

The [English architecture catalog](https://github.com/kiseyno-AI/kai-trading-exec/blob/4cf71ccf3043a23882346656c92ee5e771310047/docs/architecture/README.md) traces the source at [`f314d657ac451`](https://github.com/kiseyno-AI/kai-trading-exec/tree/f314d657ac451cdca68246bd2b64c45afa71c7bb). Diagrams describe implemented boundaries and conditional work, not deployed configuration or proof that all interleavings are correct.

```mermaid
flowchart TD
    C["Core contracts"] --> A["Exec API"]
    U["Operator controls"] --> A
    A --> D["Plans, controls and execution journals"]
    D --> W["Dispatch and monitoring workers"]
    W --> G["Current evidence and final gates"]
    G --> B["Broker adapters"]
    B --> R["Order, fill and position reconciliation"]
    R --> D
    B -->|quotes and account evidence| W
    D --> V["Core and Web read models"]
```

### Daily runtime flow

The runtime uses separate dispatch, monitoring, sizing, and provider-specific loops. Its [daily flow](https://github.com/kiseyno-AI/kai-trading-exec/blob/4cf71ccf3043a23882346656c92ee5e771310047/docs/architecture/README.md#daily-runtime-flow) explains their market windows, persisted gates, recovery, and holding-period maintenance.

```mermaid
flowchart TD
    P["Persisted plan"] --> A["Applicable activation and BUY authority"]
    A --> S["Required sizing"]
    S --> E["Due jobs and price watches"]
    E --> M{"Session and evidence usable?"}
    M -->|no| W["Wait, refresh or retain block"]
    W --> M
    M -->|yes| X["Dispatch or trigger evaluation"]
    X --> O["Persist intent and submit"]
    O --> R["Reconcile and maintain protective exits"]
    R --> E
```

| Phase | Runtime behavior |
| --- | --- |
| Startup | Inspect requested-worker schema/readiness, initialize durable controls, and start only enabled coordinators. |
| Sizing window | Default **08:00–20:00 local time**; this is a worker window, not permission to trade outside an exchange session. |
| KRX target date | Next-open jobs start no earlier than the expected open. Late arrivals may still be evaluated on their target date, subject to current calendar, session, quote, authority, and account gates. |
| Active monitoring | Fetch bounded quotes, prioritize held-position work, evaluate deterministic BUY triggers and eligible protective SELL actions, then recheck final broker boundaries. |
| Closed/session transition | Use route-aware idling; optional NXT/off-hours, US, and crypto paths retain their independent enablement and evidence requirements. |
| After submission | ACK, fills, broker positions, family inventory, and feedback remain distinct persisted facts. |

### Feature diagrams

#### Contract registration and conditional activation

```mermaid
flowchart TD
    C["Core v4 contract"] --> V["Mode, material and family checks"]
    V -->|invalid| R["Reject intake"]
    V -->|valid| P["Persist contract and ACK"]
    P --> B{"Core-confirmed binding?"}
    B -->|yes| H["BUY activation pending"]
    B -->|no| E["Eligible plan state"]
    H --> A["Exact activation checks"]
    A -->|matching identity and generation| E
    A -->|mismatch| H
```

Registration proves intake, not a broker fill. A scoped Core BUY fence is committed before item projection; an unfinished projection stays blocked. Revocation preserves protective exits when broker exposure is possible. [Contract, authority, and revocation diagrams](https://github.com/kiseyno-AI/kai-trading-exec/blob/4cf71ccf3043a23882346656c92ee5e771310047/docs/architecture/README.md#core-intake-activation-and-authority).

#### Protective exits follow exact entry ownership

```mermaid
flowchart TD
    F["Scoped fills and broker positions"] --> I["Canonical family inventory"]
    I --> Q{"Ownership and chronology usable?"}
    Q -->|no| B["Coverage issue or manual review"]
    Q -->|yes| M["Stop, target and time-exit monitors"]
    M --> T["Current trigger and family quantity cap"]
    T --> G["Current SELL and broker gates"]
    G --> O["Order and reconciliation evidence"]
    O --> F
```

The same symbol can belong to separate decision lanes. Protective quantities remain bound to the exact entry family, and ambiguous history cannot authorize borrowing another family's inventory. Short-term holding age includes the entry session; signal entries have no implicit time exit without policy. [Lineage and protection](https://github.com/kiseyno-AI/kai-trading-exec/blob/4cf71ccf3043a23882346656c92ee5e771310047/docs/architecture/README.md#protective-exits-and-decision-lineage).

| Feature | Detailed structure and source evidence |
| --- | --- |
| Startup, shutdown, worker readiness | [Startup and lifecycle](https://github.com/kiseyno-AI/kai-trading-exec/blob/4cf71ccf3043a23882346656c92ee5e771310047/docs/architecture/README.md#startup-readiness-and-shutdown) |
| Dispatch, monitoring, watch sizing, provider loops | [Worker catalog and defaults](https://github.com/kiseyno-AI/kai-trading-exec/blob/4cf71ccf3043a23882346656c92ee5e771310047/docs/architecture/README.md#worker-catalog-and-code-defaults) |
| Core intake, activation, scoped authority, revocation | [Contract boundaries](https://github.com/kiseyno-AI/kai-trading-exec/blob/4cf71ccf3043a23882346656c92ee5e771310047/docs/architecture/README.md#core-intake-activation-and-authority) |
| Sizing, price triggers, scheduled entries, optional exit-agent decisions | [Sizing and trigger execution](https://github.com/kiseyno-AI/kai-trading-exec/blob/4cf71ccf3043a23882346656c92ee5e771310047/docs/architecture/README.md#sizing-and-trigger-execution) |
| Pause, kill switch, hourly risk, account recovery | [Control scopes](https://github.com/kiseyno-AI/kai-trading-exec/blob/4cf71ccf3043a23882346656c92ee5e771310047/docs/architecture/README.md#runtime-controls-and-recovery-scopes) |
| Idempotent intent, broker ACK, uncertain outcome, reconciliation | [Broker lifecycle sequence](https://github.com/kiseyno-AI/kai-trading-exec/blob/4cf71ccf3043a23882346656c92ee5e771310047/docs/architecture/README.md#broker-submission-acknowledgement-and-reconciliation) |
| KIS, Alpaca, Upbit and provider isolation | [Provider and feature map](https://github.com/kiseyno-AI/kai-trading-exec/blob/4cf71ccf3043a23882346656c92ee5e771310047/docs/architecture/README.md#provider-isolation-and-feature-map) |
| FIFO, exact family outcomes, advisory learning, weekly exports | [Feedback flow](https://github.com/kiseyno-AI/kai-trading-exec/blob/4cf71ccf3043a23882346656c92ee5e771310047/docs/architecture/README.md#feedback-and-review-artifacts) |

The [2026-11-08 audit checkpoint](https://github.com/kiseyno-AI/kai-trading-exec/blob/4cf71ccf3043a23882346656c92ee5e771310047/docs/audit/2026-11-08-checkpoint.md) records baseline results, reproduced defects, local patch status, and unfinished manual coverage. No application-code changes are included in this README update. The earlier uncommitted patches were not found after workspace reconnection and require recovery or recreation and validation before publication.

### Decision and data-integrity contract

| Boundary | Exec requires | Failure behavior |
| --- | --- | --- |
| Plan intake | Versioned Core v4 identity, exact entry-to-target/stop links, one account route, and a material fingerprint | Reject or quarantine; never infer another strategy's exit or accept an ACK for stale material |
| Core revocation | Exact v4 item bindings and an allowed reason, including current live-market risk-off or unavailable market evidence | Revoke every pre-submission family member; if exposure may exist, fence the buy and preserve protective exits for manual review |
| Core OPEN authority | Current `current_live_market_buy_authority_v1` evidence for KOSPI and KOSDAQ, bound to the exact KIS/KRX/KRW runtime/account scope | Wait for durable projection and a matching ACK allowing the item's listing market. Legacy observations retain a route-wide fence. |
| Agent decision | Exact plan/item/symbol binding, finite values, current durable input, and valid target/stop geometry | Discard the stale response and request a fresh decision |
| Trigger | Same-route provider timestamp, executable side price, session proof, turnover/liquidity, and full-cost reward/risk | Keep monitoring or reject; never trade on cached provenance |
| Broker submission | Fresh quote, runtime controls, account latch, cash/exposure, and idempotent execution scope rechecked | Fail closed before the broker call |
| Read models | Provider, opaque account scope, venue, exchange, asset class, and symbol all match | Report unavailable instead of combining accounts or markets |
| Fill chronology | Broker-origin fill time plus an authoritative sequence when opposite sides share one timestamp | Mark FIFO, P/L, and risk evidence indeterminate; never let a database UUID choose economic order |
| Recovery | Cooldown plus distinct fresh healthy observations in the same account/currency scope | Release only the buy fence; a fresh candidate must pass every gate again |

These rules prioritize attributable execution truth over trade frequency. Agent
scores can rank or reduce candidates, but cannot manufacture market evidence or
relax deterministic capital, freshness, cost, and routing gates.

Same-symbol signal and short-term entries are independent ownership lanes. Exec
allows one active entry per normalized decision lane while sharing aggregate
cash, open-buy reservations, account risk, and symbol-exposure limits across all
lanes. Every target, stop, or max-holding sell is capped to canonical remaining
fills in its exact entry family; unknown or ambiguous lineage fails closed and
cannot consume another lane's shares. Signal entries do not inherit a forced
max-holding exit when their policy is absent. Short-term entries retain early
target/stop invalidation exits and use a maximum of three inclusive holding
sessions, with the entry session counted as session one.

Core delegation uses `GET/POST /v4/execution-plans` and
`POST /v4/execution-plans/revocations`. Every v4 plan requires
`metadata.dispatch_material_fingerprint`, a 64-character lowercase SHA-256 of
the recursively canonicalized complete dispatch material. Only top-level
`requested_at`, `metadata.requested_at`, `metadata.trigger`, and the fingerprint
field itself are excluded; numerically equal integer, float, and decimal values
share one representation, while booleans remain distinct. Exec recomputes it
before persistence and echoes the exact value from create and list
`contract_ack`; Core must reject any ACK that differs from the submitted
material. This is a breaking v4 wire migration: pause delegated dispatch,
upgrade Exec, upgrade Core, verify a mock or paper create-and-readback ACK, and
then resume.

Both v4 `requested_at` values must include a timezone and must identify the
same instant. A delegated buy must remain genuinely unfulfilled:
`quantity_policy.type` is exactly `exec_agent_sized`, and `kind`, `quantity`,
`planned_quantity`, or `computed_quantity` are rejected instead of being
reinterpreted as executable authority. A future-dated plan may be stored for
traceability, but it is excluded from monitoring, duplicate supersession, and
runtime candidate caches until its market date; the final broker boundary also
rejects a buy whose plan date is still in the future.

### Scoped Core OPEN buy authority

Core sends the strict observation contract to
`POST /runtime/core-buy-authority/observations` before any OPEN v4 buy. The
source must be the deterministic `current_live_market_buy_authority_v1` read
model. Even with no candidates, Core reports both KOSPI and KOSDAQ and marks
unavailable or stale market evidence `block_new_buy`. The material fingerprint
and `observation_id` bind the exact KIS/KRX/KRW runtime, account scope and
optional `market_policy`.

When a block or recovery changes eligible Core-v4 KRX items, Exec first commits
the scoped observation ledger and fence state, then projects that state onto
those items. This durable two-phase order keeps the fence active across an
interrupted projection and lets the same observation ID finish safely on retry.
An exact duplicate never advances the healthy streak. Stale observations,
regressed source watermarks, and an observation ID reused for conflicting
material fail closed. The fence does not touch unrelated US or crypto accounts.

An OPEN ACK must match the latest observation, material and scope, report
`applied` or `duplicate`, and have `projection_pending=false`. With
`observed_only_per_market_v1`, the item's unambiguous listing market must be
in `allowed_markets`. The other market can keep `fence_active=true`.
Legacy packets without `market_policy` still require `fence_active=false`.
See the [authority contract](docs/API.md#post-runtimecore-buy-authorityobservations).
A healthy Core observation clears only its scoped market-authority fence.
Account-drawdown latches use the separate account-recovery observer contract.
Neither recovery resumes a paused or kill-switched runtime, bypasses hourly
risk-off, or reactivates an old rejected order. A fresh candidate must pass
every current runtime, account, session, quote, sizing, exposure, and
broker-boundary gate.

Implemented capabilities include:

- execution-plan intake, preview, durable jobs, dispatch, and monitoring materialization
- KIS Korean-equity and KIS US-equity order routing
- Alpaca crypto and US-equity paper strategies with separately gated live paths
- Upbit crypto paper order/fill simulation; live Upbit orders intentionally fail closed
- broker session lifecycle, order/fill reconciliation, failure classification, and bounded rejected-order retries
- target, stop, partial-profit, breakeven rearm, peak-giveback, and aged-position monitoring
- pre-monitor exec-agent sizing, deterministic trigger-time BUY checks, protective-exit decisions, and Core market-context caching
- pause/resume/kill-switch controls, account drawdown gates with hysteretic recovery, exposure limits, and auditable risk decisions
- symbol, daily-board, execution, position, failure, and portfolio-risk read models
- FIFO-aware trade outcome feedback, weekly review exports, and repair tooling

Alpaca worker liveness is stored only under the opaque scope derived from the
broker-authenticated account ID. Crypto position sync uses the `ALPACA` route
and US-equity sync uses `US`; a missing authenticated identity degrades the
cycle and cannot create an unscoped healthy checkpoint or inherit another
account's heartbeat.

### Broker support

| Provider/path | Paper | Live | Notes |
| --- | --- | --- | --- |
| KIS Korean equities | supported | guarded | runtime controls, account/session routing, reconciliation |
| KIS US equities | supported when enabled | separately gated | approved-plan, whole-share, regular-session day-limit orders |
| Alpaca crypto | isolated paper runtime | separately gated | closed-bar trend decisions plus continuous protective exits |
| Alpaca US equities | isolated paper runtime | separately gated | SPY/QQQ by default, IEX data, market-clock enforcement |
| Upbit crypto | simulated lifecycle | not implemented | paper plans only; live requests fail closed |

Live automated new-buy support is intentionally narrower than manual routing. KIS KRX requires the authoritative trading-day check plus a timestamped executable ask; KIS US uses the authenticated overseas best-bid/ask endpoint with exchange date/time provenance. The generic live Alpaca US-equity BUY paths whose source is `monitoring:`, `execution-job:`, or `short-term-watcher:` fail closed because their trusted executable quote lane is unsupported. The dedicated Alpaca US-equity strategy worker is a separate path behind its global and strategy-specific live gates. NXT/SOR automated new buys remain blocked until their venue-correct executable quote lane is implemented. [Provider boundaries](https://github.com/kiseyno-AI/kai-trading-exec/blob/4cf71ccf3043a23882346656c92ee5e771310047/docs/architecture/README.md#provider-isolation-and-feature-map). Automated protective sells are not exempt from quote integrity checks: KIS KRX and KIS US target/stop submissions reacquire a same-route, timestamped executable bid at the final broker boundary.

KIS account reads consume the broker's complete bounded cursor graph before
declaring holdings or open orders complete. `F`/`M` responses continue with the
returned cursor and `D`/`E` terminate; a missing or unknown continuation state,
missing cursor, repeated cursor, page-limit breach, malformed row, or
conflicting duplicate identity marks the evidence unusable for new-buy sizing
and recovery. Normal zero-quantity holdings and fully filled order rows remain
valid known-zero evidence. Domestic inventory is account-wide and is stored
under one canonical KRX position identity even when the originating order used
NXT or SOR; live open-order reservations are queried account-wide (`ALL`), while
paper uses the broker-supported KRX scope. Requested order venue remains on the
order/fill audit trail and is not converted into duplicate position inventory.
For the live overseas balance endpoint only, canonical Nasdaq route `NASD` is
queried with KIS code `NAS`, because that endpoint defines live `NASD` as an
all-US-market aggregate. Every returned US holding must also carry broker
exchange proof; known cross-route rows are attributed only on their matching
route, while missing or unsupported exchange evidence blocks position mutation.

US new-buy exposure proof is complete only when every non-zero holding has a
finite, non-negative explicit `ovrs_stck_evlu_amt`, `market_value`, or
`evaluation_amount`, or a deterministic value derived from average price,
quantity, and unrealized P/L. A zero-quantity row is known zero. Every open buy
also needs a known positive limit price so its reserved notional is calculable;
otherwise `us_holding_market_value_unknown` or
`us_open_buy_notional_unknown` keeps the gate closed. A cumulative legacy fill
without explicit `fill_time_precision` is treated as `observed_upper_bound`,
makes FIFO chronology indeterminate, and blocks with
`us_realized_pnl_chronology_unconfirmed` until a later exact-scope verified-flat
boundary. Duplicate fill identities collapse only when quantity, base/quote
notional, price, settlement currency, transaction cost, coverage, source, and
currency-conflict evidence agree. Any conflict excludes the full group from
realized P/L and blocks US buys with `us_realized_pnl_fill_conflict`.

Core v4 delegated `exec_agent_sized` intake is currently KIS/KRX/KRW-only. A
USD/US-equity v4 family is rejected with 422 before plan or job persistence,
because the current sizing worker uses domestic KRW account budgets. Existing
explicitly sized KIS-US broker routes remain separately guarded, but they do not
constitute USD delegated-sizing capability.

## Configuration

All application settings use the `KAI_EXEC_` prefix. `apps/api/app/core/config.py` is authoritative for names, defaults, validation, and compatibility aliases.

No environment template is currently tracked. Create local, git-ignored `.env` and optional `.env.paper` files for the target runtime, using `apps/api/app/core/config.py` as the source of truth for accepted settings.

```bash
KAI_EXEC_RUNTIME_MODE=paper
KAI_EXEC_RUNTIME_BROKER_PROVIDER=kis
KAI_EXEC_DATABASE_URL=sqlite:///./var/kai_trading_exec.db
KAI_EXEC_KIS_APP_KEY=replace_me
KAI_EXEC_KIS_APP_SECRET=replace_me
KAI_EXEC_KIS_ACCOUNT_NUMBER=12345678
```

### Service, authentication, and database

| Setting | Default / purpose |
| --- | --- |
| `KAI_EXEC_API_HOST` | `127.0.0.1`; non-loopback requires an API bearer token |
| `KAI_EXEC_API_PORT` | `8010` in application settings; launcher-specific `PORT` defaults are shown above |
| `KAI_EXEC_API_BEARER_TOKEN` | optional on loopback, required by launchers on non-loopback binds |
| `KAI_EXEC_RUNTIME_MODE` | `mock`, `paper`, or `live`; default `mock` |
| `KAI_EXEC_RUNTIME_BROKER_PROVIDER` | primary adapter used by runtime status, daily board, and unqualified broker routes: `kis` (default), `alpaca`, or `upbit`; invalid values fail startup |
| `KAI_EXEC_DATABASE_URL` | default `sqlite:///./var/kai_trading_exec.db` |
| `KAI_EXEC_AUTOMATION_ENABLED` | process-level automation feature gate; default `false`; it never overrides durable pause, kill-switch, or risk fences |
| `KAI_EXEC_AUTONOMOUS_RUNTIME_ENABLED` | dispatch/monitoring worker gate; default `false` |
| `KAI_EXEC_DISPATCH_LOOP_INTERVAL_SECONDS` | active-session dispatch cadence; default `1` second |
| `KAI_EXEC_MONITORING_LOOP_INTERVAL_SECONDS` | active-session monitoring cadence; default `1` second |
| `KAI_EXEC_DOMESTIC_CLOSED_MARKET_IDLE_INTERVAL_SECONDS` | KIS domestic-only cadence when every enabled domestic route is closed; default `60` seconds |

Pool controls are `KAI_EXEC_DB_POOL_SIZE` (`10`), `KAI_EXEC_DB_MAX_OVERFLOW` (`10`), `KAI_EXEC_DB_POOL_TIMEOUT_SECONDS` (`5`), `KAI_EXEC_DB_POOL_RECYCLE_SECONDS` (`900`), `KAI_EXEC_DB_POOL_USE_LIFO` (`true`), `KAI_EXEC_DB_CONNECT_TIMEOUT_SECONDS` (`5`), `KAI_EXEC_DB_LONG_CHECKOUT_WARNING_SECONDS` (`10`), and `KAI_EXEC_SQLITE_BUSY_TIMEOUT_SECONDS` (`30`). Database health checks are single-flight per process.

### Runtime database access model

Exec loads the complete local monitoring workset into compact process memory and
round-robins quote batches from that snapshot. The normal no-trigger quote cycle
does not reopen the database. The workset, filled-today set, KIS route context,
and token lease refresh together at the broker-truth age limit
(`KAI_EXEC_EXEC_AGENT_MAX_ACCOUNT_SNAPSHOT_AGE_SECONDS`, default `300`), and a
committed plan, order, fill, sizing, authority, or broker-session change
invalidates the affected cache immediately. Core supplies only cached symbol
priority; Exec does not force Core to rebuild that read model on every refresh.

Each domestic KIS reconciliation uses one paginated account snapshot for both
KRX holdings discovery and tracked positions. Only a complete holdings response
can establish absence for the routed symbols. A later reconciliation reads
fresh broker data. The balance GET can retry a bare HTTP 500/502/503/504 once
within the configured GET budget and shared rate limit. A provider error body
prevents that retry. The only separate exception is an explicit, unambiguous
`EGW00215` on HTTP 500 for a domestic balance or open-orders GET
(`CCLD_DVSN=02`). The first failure can use one configured GET retry with a
fresh shared ledger admission. Waiting and the retry timeout are capped by
the remaining original admission budget. A Retry-After header prevents both
exceptions. The log distinguishes balance and open-orders requests and records
HTTP status, attempt and a format-checked provider code. Unverified account
evidence still blocks buys. Order submissions are never retried by this path.

The workset generation is sampled after reconciliation. If a change supersedes
a load, Exec discards its price context and rebuilds the workset up to twice
without replaying the broker reconciliation. Three superseded loads leave the
cache empty and stop that evaluation. Daily discovery remains scheduled.
Only successful broker reconciliation advances position freshness. A workset
conflict leaves that timestamp intact, so the next cycle must reload the
workset but need not repeat an in-date account read.

Exec reads `GET /execution/runtime/monitoring-priority` with the existing
Core bearer configuration. It reads only the current KST day's published
cache. Deploy the Core reader first. HTTP 204 clears previous ranks while
local watches continue. A failed or truncated read may reuse recent ordering
hints within the configured TTL, never passive observation evidence.
Failure logs include error type, HTTP status, duration and fallback count.

Core may additionally request passive KRX quote observation through the explicit
`realtime_subscription.observation_only_symbols` handoff. Exec accepts that list
only from a complete, same-market-date read model within the configured evidence
age bound and only when each item is marked
`signal_wait_observation_only` with no execution intent, trigger, chase limit, or
agent approval. These symbols enter the rotating quote workset only: they are
kept out of persisted item/position hydration, order reconciliation, broker-action
evaluation, submission, and cancellation. `KAI_EXEC_MONITORING_SYMBOL_PRIORITY`
and ordinary Core `desired_symbols` remain ordering hints and cannot grant this
observation-only membership.

An empty dispatch queue is rescanned at most once per 60 seconds unless a local
write makes it dirty or a known scheduled job becomes due. Repeated no-price
monitoring cycles likewise write one checkpoint and then suppress redundant DB
work for 60 seconds; pending-dispatch exits still bypass that suppression so
restart recovery is not delayed.

This optimization applies only to read-mostly scheduling and evaluation. Broker
intent is still committed before submission, and acknowledgements, unknown
outcomes, fills, positions, protective exits, risk fences, and reconciliation
results remain immediate durable writes. Do not replace those transitions with
an end-of-day memory flush: a restart could otherwise duplicate an order or lose
protection for an open position.

### KIS

Common authentication/session settings:

- `KAI_EXEC_KIS_APP_KEY`, `KAI_EXEC_KIS_APP_SECRET`
- `KAI_EXEC_KIS_ACCOUNT_NUMBER`, `KAI_EXEC_KIS_ACCOUNT_PRODUCT_CODE`
- `KAI_EXEC_KIS_HTS_ID`, `KAI_EXEC_KIS_CUSTOMER_TYPE`
- `KAI_EXEC_KIS_BASE_URL`, `KAI_EXEC_KIS_MOCK_BASE_URL`
- `KAI_EXEC_KIS_USE_HASHKEY`, `KAI_EXEC_KIS_REQUEST_TIMEOUT_SECONDS`

Core and Exec coordinate KIS OAuth issuance through one credential- and
environment-scoped cache. `live` maps to the `real` namespace, `paper` maps to
`demo`, and `mock` cannot open the cache. Configure both processes with the
same absolute dedicated directory and timing policy. Exec uses the
`KAI_EXEC_KIS_TOKEN_*` names below; Core must set the corresponding
`KIS_TOKEN_*` variables (`KIS_TOKEN_CACHE_DIRECTORY`, refresh margin, request
timeout, failure cooldown, minimum issue interval, and issuance lease) to the
same values:

- `KAI_EXEC_KIS_TOKEN_CACHE_DIRECTORY` — default
  `~/.cache/kai-trading/kis-oauth-tokens`; the leaf directory must be owned by
  the service user with mode `0700`
- `KAI_EXEC_KIS_TOKEN_REFRESH_MARGIN_SECONDS` — default `300`
- `KAI_EXEC_KIS_TOKEN_REQUEST_TIMEOUT_SECONDS` — default `15`
- `KAI_EXEC_KIS_TOKEN_FAILURE_COOLDOWN_SECONDS` — default `60`
- `KAI_EXEC_KIS_TOKEN_MIN_ISSUE_INTERVAL_SECONDS` — default `60`
- `KAI_EXEC_KIS_TOKEN_ISSUANCE_LEASE_SECONDS` — default `90`, and at least the
  request timeout plus minimum issuance interval

The shared file is authoritative; `broker_sessions` is only a local mirror.
An unsafe/corrupt record, active issuance attempt, failure cooldown, or
revocation tombstone never falls back to a database token. Forced refreshes
adopt a peer's newer generation instead of issuing twice. A raw HTTP `401` or
an exact HTTP-200 KIS `EGW00123` response CAS-invalidates the token used by the
failed request and does not replay that request. Explicit revocation writes the
local tombstone before contacting KIS. Keep this directory private and shared
only by the intended Core/Exec service account.

The issuance lease is also the hard monotonic deadline for async and sync lock
waiters, including the synchronous coroutine bridge. A lock or cache-operation
timeout closes its file descriptor and surfaces a retryable HTTP `503`
classified as `TRANSIENT` / `RETRY_PENDING`. Exec never falls through to an
uncoordinated token issue and never replays the failed broker request.

KIS US-equity execution is disabled by default and adds these controls:

- `KAI_EXEC_KIS_US_TRADING_ENABLED`
- `KAI_EXEC_KIS_US_LIVE_TRADING_ENABLED`
- `KAI_EXEC_KIS_US_LIVE_CONFIRMATION_TOKEN` — live requires `ENABLE_KIS_US_LIVE`
- `KAI_EXEC_KIS_US_ACCOUNT_ALLOWLIST`
- `KAI_EXEC_KIS_US_MAX_ORDER_NOTIONAL_USD` — default `100`
- `KAI_EXEC_KIS_US_MAX_TOTAL_EXPOSURE_USD` — default `1000`
- `KAI_EXEC_KIS_US_DAILY_REALIZED_LOSS_LIMIT_USD` — default `25`
- `KAI_EXEC_KIS_US_WEEKLY_REALIZED_LOSS_LIMIT_USD` — default `50`
- `KAI_EXEC_KIS_US_UNREALIZED_LOSS_LIMIT_USD` — default `50`
- `KAI_EXEC_KIS_US_UNREALIZED_LOSS_PCT` — default `5`
- `KAI_EXEC_KIS_US_SEVERE_HOLDING_LOSS_PCT` — default `10`
- `KAI_EXEC_KIS_US_ALLOW_DEGRADED_REALIZED_PNL_COVERAGE` — default `false`
- `KAI_EXEC_KIS_US_PREFLIGHT_BUYING_POWER_ENABLED` — default `true`

`NASD`, `NYSE`, and `AMEX` execution exchanges map to KIS quote codes `NAS`, `NYS`, and `AMS`. Before every buy, the adapter checks USD buying power, whole-share quantity, open buys, aggregate exposure, and account loss gates.

Exec sends KIS orders only through its single configured account. An explicit
plan-level or item-level `account_reference` must match that route; conflicting
or mismatched references are rejected before persistence and checked again
before submission. Missing references and the exact upstream synthetic
reference map to the configured route for compatibility. New writes remove raw
references and credentials from the entire plan payload. They retain only a
versioned, domain-separated route binding: keyed HMAC when
`KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_SCOPE_SECRET` is configured, or a digest of
the explicit opaque `KAI_EXEC_EXECUTION_POSITION_ACCOUNT_SCOPE` fallback. Prefer
the dedicated secret for KIS and keep it stable across broker credential
rotation. Never put an account number or credential in the fallback label.
Paper/mock mode may derive a local-only binding from mock credentials.

Migration `202609090004` scrubs the same sensitive fields from legacy rows.
Legacy KIS items that still lack a matching explicit route or opaque binding,
including protective sells, must be replanned or deliberately backfilled; Exec
never guesses their account. API readbacks also sanitize legacy payloads as a
defense in depth.

The dedicated `start-kis-us-paper.sh` launcher defaults `KAI_EXEC_KIS_US_ALLOW_DEGRADED_REALIZED_PNL_COVERAGE=true` because KIS paper snapshots do not supply broker-confirmed historical realized PnL. This is a paper-only, explicit risk tradeoff: the general setting and every live launcher remain fail-closed by default. Set it to `false` in `.env.paper` to test the coverage block.

### Alpaca and Upbit

Alpaca credentials and endpoints use `KAI_EXEC_ALPACA_API_KEY`, `KAI_EXEC_ALPACA_API_SECRET`, `KAI_EXEC_ALPACA_LIVE_BASE_URL`, `KAI_EXEC_ALPACA_PAPER_BASE_URL`, `KAI_EXEC_ALPACA_DATA_BASE_URL`, and `KAI_EXEC_ALPACA_REQUEST_TIMEOUT_SECONDS`.

Execution positions keep one row per `(runtime mode, provider, opaque account
scope, exchange, symbol)`, so two broker routes may hold the same symbol without
overwriting each other. Alpaca supplies its stable broker account ID transiently
for scope derivation; live derivation from that ID or a configured KIS account
requires `KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_SCOPE_SECRET` and uses keyed
HMAC-SHA256. Keep that secret stable across broker credential rotation. The raw
ID, account number, HMAC key, and API credentials are never persisted.
Providers such as Upbit that do not expose a stable account ID must set the
non-secret `KAI_EXEC_EXECUTION_POSITION_ACCOUNT_SCOPE` to a durable deployment
label (for example `primary-upbit`), not an account number or credential, before
live position reconciliation. The label is also an allowed fail-closed fallback
when raw account material cannot be keyed. Paper/mock without a safe input uses
a provider/runtime simulation scope. Live mode fails closed when neither proof
is available. Legacy rows retain nullable route columns after migration and are
bound only when their broker truth is unambiguous; otherwise readers exclude
them from route-specific decisions.

Live `/health` requires scope proof only for an active live route: KIS when its
account credentials are configured, and Alpaca or Upbit only when that
provider's live-trading flag is enabled. Dormant secondary
credentials do not degrade a KIS-only process, while enabling the provider
immediately activates its stricter scope requirement.

Core's plan-scoped position readback must send both `external_plan_id` and the
Exec-owned `execution_plan_id`. Exec resolves that exact pair, derives only the
routes authorized by its persisted plan items, and returns a
`position_scope_proof` for each result. Supplying just one identifier, a stale
internal ID, or an item with incomplete route evidence fails closed with `409`;
Core must not fall back to an unscoped symbol lookup.

Every order that reaches the broker boundary also stores a canonical
`request_metadata.execution_scope` with the provider, opaque account scope,
broker venue, asset class, and market exchange. Exec commits that scope before
`place_order`; retries and
broker success/error metadata cannot replace it. Alpaca resolves the transient
account ID with only `/v2/account` rather than loading positions or orders. KIS
derives it from the configured account/product route, and paper/mock providers
without a broker ID use a credential-independent provider/runtime scope. A live
route without stable account proof fails before placement. Broker request,
response, raw payload, and order-event JSON are recursively stripped of account
identifier fields before database persistence; the opaque 24-character scope is
retained.

The final normalized broker command and its boundary event are committed before
the external call. Exec then starts a fresh transaction, reacquires the
account-scoped advisory lock and order-row lock, and revalidates runtime
controls, plan or intent authority, route and account identity, protective-stop
state, and market freshness. A process failure at this boundary therefore leaves
durable replay evidence instead of an unrecorded command, while a replay must
still pass the same duplicate and safety checks.

Crypto runtime and strategy controls include:

- `KAI_EXEC_ALPACA_CRYPTO_MONITORING_ENABLED`
- `KAI_EXEC_ALPACA_CRYPTO_MONITORING_INTERVAL_SECONDS`, `KAI_EXEC_ALPACA_CRYPTO_RECONCILE_INTERVAL_SECONDS`
- `KAI_EXEC_ALPACA_CRYPTO_ALLOWED_SYMBOLS`, `KAI_EXEC_ALPACA_CRYPTO_MAX_ORDER_NOTIONAL_USD`
- `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_ENABLED`, `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_LIVE_ENABLED`
- `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_SLEEVE_USD`
- `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_MAX_INVESTED_FRACTION`
- `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_TARGET_VOLATILITY`
- `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_MAX_POSITION_RISK_FRACTION`
- `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_MIN_ORDER_NOTIONAL_USD`
- `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_MIN_REBALANCE_FRACTION`
- `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_QUOTE_MAX_AGE_SECONDS`
- `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_MAX_SPREAD_BPS`
- `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_ANNUALIZATION_DAYS` (default `365`)
- `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_MAX_CLOSED_BAR_AGE_DAYS` (default `1`)
- `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_STOP_ATR_MULTIPLE`
- `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_MAX_STOP_DISTANCE_FRACTION`
- `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_DAILY_DRAWDOWN_FRACTION`
- `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_WEEKLY_DRAWDOWN_FRACTION`
- `KAI_EXEC_ALPACA_CRYPTO_STRATEGY_PEAK_DRAWDOWN_FRACTION`

The US-equity lane uses the corresponding `KAI_EXEC_ALPACA_US_EQUITY_*`
monitoring, allowed-symbol, order-notional, strategy, live-gate, and sleeve
settings. Its volatility annualization defaults to `252` trading days, while
crypto defaults to `365` calendar days. `KAI_EXEC_ALPACA_LIVE_TRADING_ENABLED`
is an additional provider-level live gate.

After `202609110002`, each Alpaca account and strategy family builds its own
risk history. On the first scoped cycle, the daily baseline comes only from the
fresh, broker-authenticated `last_equity` value; current equity is never used to
erase an already-realized daily loss. A new risk row started after Monday has no
provable start-of-week equity, so new buys remain fail-closed with
`weekly_baseline_warmup` until the next UTC week begins and a fresh authenticated
previous-equity value can establish the baseline. Missing daily baseline
evidence similarly reports `daily_baseline_warmup`. Protective and other
risk-reducing sells continue during warmup. Do not bind quarantined legacy rows
or copy baselines across account scopes to bypass this rollout guard.

US-equity market-closed cycles still fetch and compare the current authenticated
Alpaca account identity. A credential rotation invalidates the cached execution
scope and degrades the cycle rather than recording a healthy heartbeat for the
previous account.

Upbit paper settings are `KAI_EXEC_UPBIT_ACCESS_KEY`, `KAI_EXEC_UPBIT_SECRET_KEY`, `KAI_EXEC_UPBIT_BASE_URL`, `KAI_EXEC_UPBIT_LIVE_TRADING_ENABLED`, and `KAI_EXEC_UPBIT_REQUEST_TIMEOUT_SECONDS`. Keys are not required for paper simulation.

See [the Alpaca setup and activation runbook](docs/ALPACA_CRYPTO_SETUP.md) before configuring credentials or funding an account.

### Monitoring, sizing, and risk

Core-sized BUY watches leave price selection, cached monitoring snapshots, and
Core's monitored-symbol membership when their verified, timezone-aware
`valid_until` has elapsed. A confirmed zero target also suspends BUY quote
work while preserving the watch for a later positive Core revision. A future
calculation time alone does not expire a watch. Broker orders, held positions, and protective SELL
monitors retain their independent monitoring paths. Historical watch/audit rows
remain stored, and Core's separate hypothetical WAIT ledger continues to own
virtual performance analysis.

Important monitoring controls include `KAI_EXEC_DISPATCH_LOOP_INTERVAL_SECONDS`, `KAI_EXEC_MONITORING_LOOP_INTERVAL_SECONDS`, cycle timeout, maximum symbols/actions per cycle, quote age, allowed future clock skew, retry cooldown, late-entry mode/cutoff, live market-quality veto, turnover threshold, profit-protection thresholds, and breakeven buffer. KIS REST starts share a same-host application-key/environment budget with Core (10/s real, 1/s demo internal defaults), in addition to `KAI_EXEC_KIS_MIN_REQUEST_INTERVAL_SECONDS` (default `0.12`) caller pacing. Both services must use the same private token-cache directory; see [shared request budget](docs/KIS_REST_RATE_LIMIT.md). Idempotent KIS GET requests retry transient network failures once by default, with `KAI_EXEC_KIS_GET_NETWORK_RETRY_ATTEMPTS` and `KAI_EXEC_KIS_GET_NETWORK_RETRY_BACKOFF_SECONDS` controlling the bounded retry; broker-mutating POST requests are never retried by this transport guard. Live price-triggered buys and sells reject quotes whose `observed_at` is missing, timezone-naive, too old, or more than `KAI_EXEC_MONITORING_MAX_QUOTE_FUTURE_SKEW_SECONDS` (default 5 seconds) in the future. Paper and mock modes retain timestamp-optional compatibility; when a timestamp is present, age and future-skew checks still apply.

A live BUY price-line touch does not call another agent or decider. The persisted Core WAIT geometry is already the strategy decision; Exec proceeds through deterministic sizing and reacquires the quote/orderbook before the final broker boundary. It recomputes freshness using the new observation time, rechecks the trigger and chase limit, and clamps the buy limit to the latest executable ask and deterministic ceiling. The effective persisted target must remain above that executable entry reference, while the effective stop must remain below both entry and target. If that refresh is unavailable, stale, no longer triggered, geometrically invalid, or not orderable for the actual side, the candidate stays retryable and no order is submitted. Protective-exit agents remain separate: a partial target-sell agent may keep or tighten the current protective stop but cannot lower it. Immediately before a live KIS target/stop submission, Exec verifies the persisted trigger direction, the agent `valid_until`, quote identity/provenance, and the fresh executable bid: a target that fell below its trigger waits, and a stop that recovered above its stop waits instead of selling stale intent. KIS-US stop/target exits are rebound to a finite day limit at the fresh best bid. Domestic automated exits retain their configured market/day-limit behavior; IOC is deliberately not enabled until canceled or partially filled IOC generations can be durably re-armed without losing protective coverage.

For an actually triggered live KIS KRX buy, Exec makes one bounded request to KIS `FHKST03010200` (`/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice`) after the trigger claim. The first `output2` row supplies the exchange business date/time and turnover; that verified response timestamp also binds `output1` cumulative volume and intraday high/low from the same response. A missing row, wrong date, stale or future timestamp, identity mismatch, malformed/non-finite value, negative cumulative value, or invalid high/low range fails closed. Orderbook time never authenticates turnover or the intraday range, and the untimestamped current-price endpoint is never treated as exchange-time evidence. See the [official KIS intraday-price sample](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/inquire_time_itemchartprice/inquire_time_itemchartprice.py).

Short-term sizing is bounded by:

- base/aggressive risk and confidence thresholds
- per-symbol and total budgets
- position allocation and symbol exposure
- daily new-buy notional
- stop distance and minimum reward/risk
- available cash and broker buyable quantity
- optional volatility/correlation caps
- market breadth, sector weakness, and same-sector crowding
- recent trade-outcome feedback and monthly capital-preservation settings

Before sizing, duplicate active watches for the same provider/asset/symbol broker route and normalized decision lane are superseded in favor of the newest durable item. A Core-authorized `intraday_watch_buy` WAIT is already the strategy decision: the bounded agent queue recommends quantity and may downsize it, but it cannot veto monitoring for subjective reward/risk, liquidity, continuation-quality, or model-preference reasons. If a verified response still returns such a reject while the server envelope permits a buy, Exec records the raw reject in the audit and applies a conservative server quantity. Structural target/stop geometry, same-lane holdings or orders, account and route identity, broker-order truth, cash/risk caps, no-buyable-quantity, and market-regime safety remain hard gates. The queue prioritizes already-triggered candidates followed by expected return, conviction, confidence, liquidity, and data quality. A candidate can enter monitoring-active state only when it has a positive target strictly above the conservative executable entry reference and a positive stop strictly below that reference. Every approved candidate immediately reserves its final normalized notional from the response-local cash snapshot, and the approved batch total is reserved again in the cycle snapshot before the next request. This prevents candidates in either the same response or later batches from spending the same account cash. Agent responses must match the supported version, plan, item, and symbol contract. Immediately before applying one, Exec locks and rebuilds the durable candidate plus its server-owned action envelope; any concurrent target, stop, route, status, or risk-context change invalidates the old response and leaves the candidate unsized for a fresh decision. The audit record stores both the raw agent choice and the final safety-normalized decision. OpenClaw receives the bounded payload through a one-shot CLI message file rather than agent file access, and the audit separates the configured model hint from provider/model metadata reported by the actual run.

`KAI_EXEC_EXEC_AGENT_MODEL` is both the explicit OpenClaw CLI model-routing
override and the expected runtime identity. Its default is
`openai/gpt-5.6-sol`, matching the shipped `exec-agent` configuration.
OpenClaw's reported winning `provider/model` must match this setting exactly or
the approval fails closed as `unverified_exec_agent_runtime`. If OpenClaw
reports an agent ID, it must also match and is never overwritten. Current
OpenClaw JSON metadata may omit the agent ID; in that case Exec accepts the
identity only from its non-forgeable, process-local signed runtime-contract
proof bound to the exact agent, model, session, and request. The configured
agent string by itself is never sufficient.
When changing the agent model, update OpenClaw and this setting together and
verify a paper decision audit before enabling automated buys.

For a Core-only deployment set `KAI_EXEC_OPENCLAW_TRANSPORT_ENABLED=false`
and restart Exec. It defaults to true for existing installations. Keep the
existing agent and trigger-time gates configured. Ordinary legacy sells,
including target-price exits, stay on hold while the transport is off.
They record `delay` with reason `openclaw_transport_disabled` even if
the global, trigger-time or sell-specific agent flag is also off.
Legacy watch sizing stays idle and a supplied legacy decision cannot authorize
a new short-term buy. Core-sized families, protective stops and due holding
period exits retain their deterministic checks. No OpenClaw workspace or CLI
is required in this mode. `GET /runtime/status` reports both configuration
flags and the effective state of each path.

The safe defaults keep both `KAI_EXEC_EXEC_AGENT_ENABLED` and
`KAI_EXEC_EXEC_AGENT_WATCH_SIZING_ENABLED` off. Trigger-time agent support is
retained for legacy exits. Core BUY authority comes from the persisted
strategy geometry and deterministic live checks.

When using OpenClaw, the checked-in `exec-agent` instructions are the deployable
runtime contract. Verify the OpenClaw workspace before every restart.
The default command is read-only and reports the contract version plus
expected and actual SHA-256 values without printing workspace content.

```bash
.venv/bin/python scripts/sync_openclaw_runtime_contract.py \
  --check \
  --agent exec-agent
```

A missing, mismatched, symlinked, or non-regular workspace target must block the
deploy. Use `--install` only as an explicit operator repair after reviewing the
versioned template under `runtime_contracts/openclaw/v1/exec-agent/`. Installation
atomically replaces only `AGENTS.md`; it never enables the agent, resumes the
runtime, or changes an existing risk fence.

The protective-exit trigger-time and pre-monitor watch-sizing paths also verify
the live contract immediately before and after every OpenClaw call. The
server-issued proof is bound to the exact
agent ID, expected model, requested and reported session identities, and canonical
request digest, then consumed once. A contract changed during the call, an
agent-authored proof, a proof copied to another request, or a replayed proof fails
closed and cannot authorize a decision. A missing agent ID may be recovered only
from that signed proof; a present malformed or mismatched value is never treated
as omission. The contract path resolves in this order:
explicit `--openclaw-home`, `OPENCLAW_STATE_DIR`, then `~/.openclaw`.

Profitability approval is deterministic at the order boundary. Every live short-term watch buy must show at least KRW 3 billion of timestamp-bound turnover and a cost-adjusted reward/risk ratio of at least 1.80 at trigger time and at the final broker fence, whether or not Core attached a delegated-gate token. `KAI_EXEC_KIS_KRX_ROUND_TRIP_NON_SPREAD_COST_BPS` defaults to a conservative server-owned 50 bps round-trip floor, then Exec adds the fresh executable bid/ask spread. Persisted Core values and agent output cannot reduce or relabel that estimate. Increase the setting when the account's calibrated schedule is higher; invalid or negative configuration is rejected. The default is based on the published [KIS fee and transaction-tax schedule](https://securities.koreainvestment.com/main/customer/guide/_static/TF04ae010000.jsp). Agent confidence, risk flags, tactical labels, or agent-authored market context may reduce pre-monitor sizing, but cannot cancel a Core WAIT, invent confirmation/liquidity/cost evidence, or relax the trigger-time and final-order floors.

A next-open `exec_agent_sized` policy is never converted to shares by arithmetic fallback. Signal-decider next-open entries remain unsized until the asynchronous worker records an exact, verified agent approval. For an intraday Core WAIT only, a verified subjective agent reject may be normalized to a conservative server quantity inside the same deterministic envelope; unverified runtime output and every hard envelope failure remain fail-closed. A next-open approval becomes one idempotent limit-only job capped at its conservative sizing reference. For KIS/KRX, next-open authority remains eligible for evaluation throughout its target trading date: the first submission must match that date, occur no earlier than the expected open, and pass the authoritative calendar, current executable quote, and all final broker gates. It expires after the target date rather than automatically at 09:00; remaining eligible does not authorize submission in a closed or unsupported session. The separately supported US-equity job path retains the opening deadline and `KAI_EXEC_NEXT_OPEN_BUY_INITIAL_SUBMISSION_GRACE_SECONDS` check, including a monotonic recheck before submission. Core v4 delegated US sizing remains unsupported. [Source-backed daily flow](https://github.com/kiseyno-AI/kai-trading-exec/blob/4cf71ccf3043a23882346656c92ee5e771310047/docs/architecture/README.md#daily-runtime-flow). Missing or invalid target/stop geometry rejects the approval, and legacy scheduled rows produced by the old unverified normalizer are quarantined. Agent output is accepted only as a single raw JSON object with exact identities, unique keys, and finite numbers. A persisted `verified_exec_agent_watch_sizing` label is not execution authority by itself: the reloaded runtime-contract proof, mirrored decision identity, and final quantity, price, notional, and sizing adjustment must agree exactly. For Core v4, that fully proven `exec_agent_watch_sizing` record is the only persisted source allowed to grant positive sizing; historical `exec_agent` and `short_term_exec_agent_v1` shapes are fenced at their entry family without changing generic non-Core plans. Bounded attempt metadata remains part of the proven transition into either approval or rejection, and either final outcome clears the prior defer latch so stale retry state cannot override current execution truth. On upgrade, narrowly proven pre-fix terminal rejects and reported-unverified approvals are canonicalized item by item only when there is no linked order, same-route order that is not provably local and unsubmitted, fill, or nonzero position evidence. Possible exposure keeps the family in manual review with protective exits preserved. Exact immutable item mapping keeps unrelated verified or retryable families unchanged; globally ambiguous intake identity falls back to fencing every buy. If the migrated item was the final entry, the account route must still be proven and all linked or same-route order, fill, and quantity/base-quantity position truth must prove no exposure before the parent closes as `completed_no_trade` and linked exits become `not_applicable`.

The shared market-regime guardrail **downsizes** risk-off and caution buys using configured multipliers/caps. The live watch-buy path vetoes downsizing by default. The broad legacy `KAI_EXEC_WATCH_BUY_LIVE_MARKET_REGIME_DOWNSIZE_ALLOWED` setting remains unchanged.

When Core accepts revised breadth for the same exchange timestamp as a cached observation, Exec keeps the conflicting evidence and marks one refresh for the next unlocked market read. A watch trigger can consume this refresh before its initial veto. A failed, incomplete or older refresh cannot remove current proof. Newer unacknowledged observations and conflicting values still block submission. Neither authority delivery nor locked checks call the market endpoint.

A sector projection can finish in Core after Exec's HTTP timeout. After a timeout, the candidate's pre-submission check can recheck Core once the cached attempt is five seconds old. Ordinary reads wait ten seconds. Both share a single early retry, and a shorter normal TTL still applies. A second timeout during that early recheck restores the full configured cache interval. No polling loop is added. A successful response still needs current-session identity, coverage and freshness proof. Other failures retain their normal cache lifetime. Final locked checks read the cache only and fail closed without valid evidence.

`KAI_EXEC_WATCH_BUY_LIVE_BREADTH_CAUTION_DOWNSIZE_ALLOWED=true` opts only live KIS Core-sized watches into fresh breadth caution/below-normal reductions. The existing caution multiplier (default `0.33`) and notional ceiling cap the cumulative Core target; lifetime fills and open BUY reservations consume that reduced allowance. Core's target, revision, prices and stops remain unchanged. Risk-off, missing/stale/untrusted breadth, explicit sector rejection and all final broker/account/liquidity checks remain blocking. This setting defaults off and does not enable automation. See [the caution policy and comparison protocol](docs/MARKET_BREADTH_CAUTION_POLICY.md).

`KAI_EXEC_WATCH_BUY_KRX_MARKET_RECOVERY_ENABLED=true` additionally permits that scoped policy to restore the market fraction to `1.0` when three verified index observations over ten minutes show an improving, nonnegative return on the stock's own index and an increase of at least one percentage point in its observed advancing share, while the stock's day return exceeds its own index. It defaults off and applies only while the stock-strength rule below is disabled. Actual bid/ask midpoints use a certified previous-KRX-session close from the accepted Core snapshot. Core builds market history independently. Exec derives stock strength at the first trigger using the existing market/sector read once. Untouched watches add no Core requests. Missing history or baseline retains the original caution fraction. Sector/account caps still apply and both final broker checks recompute the evidence without provider calls under locks. The [exact recovery rule and limits](docs/MARKET_BREADTH_CAUTION_POLICY.md#optional-krx-market-recovery) define eligibility.

`KAI_EXEC_WATCH_BUY_KRX_STOCK_STRENGTH_ENABLED=true` optionally replaces that full-restoration rule for live KIS Core-sized KRX intraday caution/below-normal BUY watches. It defaults off and requires the scoped breadth-caution setting. The market weight defaults to `0.50`, the minimum normalized stock strength to `0.50`, and the daily volatility floor to `0.01`. Qualified market and stock evidence blend on a common allowance scale; missing, invalid or weak stock evidence keeps the base caution fraction, with no fallback to old full restoration. Signal entries use five-session relative strength and a 20-session trend; short-term entries require day-relative strength, at least 30 elapsed session minutes and a verified stock trend near ten minutes. Core optionally collects bounded historical evidence before open without an LLM. Exec reuses existing quote arrivals in a bounded memory cache, adds no HTTP requests for untouched watches, and warms short-term evidence again after restart. Whole-share rounding, cumulative fills/open reservations and every existing cap still apply: with base `0.33`, weak market and maximum stock strength allow `0.665`, so a Core target of two permits at most one share and a target of one permits zero by default. This is an uncalibrated heuristic. See [the rule, configuration and audit contract](docs/MARKET_BREADTH_CAUTION_POLICY.md#optional-krx-stock-strength-allowance).

`KAI_EXEC_WATCH_BUY_KRX_ONE_SHARE_ENABLED=true` allows a first share on an acknowledged Core v4 KRX intraday watch when the strength policy above leaves at least half a share but less than one. The feature defaults off. It requires verified strength, a verified sector without crowding, a positive target, no prior BUY fills or open buys on the plan, and sufficient reserved risk and uncommitted cash including costs. Both broker checks repeat the calculation. [One-share policy](docs/MARKET_BREADTH_CAUTION_POLICY.md#optional-first-share).

`KAI_EXEC_WATCH_BUY_KRX_WEIGHTED_STRENGTH_ENABLED=true` opts live Core v4 KRX intraday watches into the [weighted sector and stock policy](docs/MARKET_BREADTH_CAUTION_POLICY.md#weighted-sector-and-stock-strength). It defaults off. For qualified stocks during market or sector reductions, the allocation uses 40% market, 20% sector, 20% medium-term strength and 20% same-day strength. Ordinary sector weakness contributes once and can qualify for the separately enabled first share. When weighting is off, weak sectors keep their original reduction and cannot round up. Sector exposure, capital, price and risk controls still apply.

High-volatility chase vetoes are enabled by default. Fresh ATR and five-day return context can reject extended buys; confirmed pullbacks continue through pullback and live-market-quality checks.

Core market context is advisory ordering context. If Core is temporarily unavailable, Exec retains the last successful priority list for its configured TTL, while the Exec-local plan remains the durable monitoring source of truth. Within the domestic queue, triggered work is considered first and fresh, provider-bound trigger-time turnover plus full-cost reward/risk evidence outranks missing or failing evidence; Core's desired order remains the final advisory tie-breaker. US symbols keep their existing relative order. In live mode, an untouched KRX WAIT is not discarded solely because a trading day or configured watch age elapsed: it remains monitored until Core revokes or supersedes it, exposure makes it ineligible, or a structural terminal outcome occurs. Every current-session market, quote, account, and risk input is still recomputed before submission, so preserving the price watch does not preserve yesterday's dynamic permission. The monitoring scheduler also supersedes older duplicate routes before allocating its rotating symbol budget. This prevents stale, low-quality, or duplicate watches from permanently starving newer actionable symbols.

### NXT eligibility requests

The background catalogue worker is disabled unless a configured NXT route
can use the list. A domestic quote or order checks its session, enabled
routes, side and routing preference before resolving eligibility. Regular
KRX-only evaluation therefore requires no NXT HTTP calls. If the source
denies access with HTTP 403, automatic attempts wait the catalogue TTL
(default one hour). Transient failures retain their 60-second backoff.
Neither the worker nor a failed request grants order permission.

### Account drawdown stop and automatic recovery

This recovery path applies to KIS buys. When a loss gate rejects a buy, Exec keeps a durable latch for the configured KIS account and settlement-currency lane. The stored scope is `kis:<opaque-account-fingerprint>:krw` for Korean equities or `kis:<opaque-account-fingerprint>:usd` for US equities; the account number is not written to recovery metadata. Another symbol, legacy row, or different account cannot bypass or advance the latch, even when an operator disables loss-threshold enforcement. The KRW and USD lanes recover independently, and sells or explicitly tagged risk-reducing orders remain available.

Recovery is deliberately stricter than the initial stop:

1. The cooldown runs from the original block or the latest unhealthy recovery observation.
2. An eligible automated new-buy candidate in the exact provider, opaque-account, and settlement-currency scope may observe the latch even when the blocked source was direct, cancelled, or expired. The observer only reads authoritative account truth and records progress; it never becomes a recovery order. An eligible replay of the original source may also advance recovery. Other scopes and ineligible or non-automated requests cannot donate observations.
3. The broker account snapshot must be fresh and contain every field required by the enabled loss gates. An unavailable, stale, future-dated, incomplete, or still-unhealthy snapshot fails closed, clears healthy progress, and restarts the cooldown.
4. Each healthy snapshot must be distinct and at least the configured observation interval after the preceding one. Healthy progress is stored in append-only plan-item audit events for linked intents and source broker-order events for unlinked direct orders, so a process restart does not clear or manufacture progress.
5. After the cooldown and required healthy observations, an observer releases only the account latch and returns `account_drawdown_recovery_fresh_candidate_required` with no order. The original rejected, cancelled, or expired item remains immutable and can never be resurrected. On its next cycle, a fresh candidate must repeat every trigger, sizing, capital, runtime, calendar/session, quote, geometry, and broker fence. An eligible original source that is still live uses deterministic recovery lineage, but the rejected broker-order row is never altered.

During cooldown, monitoring keeps the watch blocked without requesting another account snapshot. A blocked next-open job stays scheduled and moves to the returned `retry_after_at` when one is available. Both paths converge on the same serialized order-service recovery check.

A release event by itself is not authority to reopen buying. Both runtime status
and order admission require the exact source primary key, canonical recovery
key, current recovery generation, current policy fingerprint, and durable
released state. Stale or mismatched release evidence keeps the lane gated; only
the exact order-recovery key or deterministic observer-only scope-release key
can satisfy the shared predicate.

This latch release is not a global runtime auto-resume and is not an exemption
from existing risk-off policy. Runtime pause, kill switch, hourly risk-off,
market authority, capital, quote, and session gates remain independent and are
all evaluated again for the fresh candidate.

The hysteresis ratio multiplies each enabled loss-stop threshold. With the default `0.80`, a metric that stopped buys at a loss magnitude of `100` must improve below the recovery magnitude of `80`. It does not relax buying-power, cash-reservation, or exposure limits.

| Setting | Default | Meaning |
| --- | ---: | --- |
| `KAI_EXEC_ACCOUNT_DRAWDOWN_GATE_ENABLED` | `true` | Enforce KIS account loss gates on new buys |
| `KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_ENABLED` | `true` | Allow policy-marked loss blocks to recover automatically |
| `KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_THRESHOLD_RATIO` | `0.80` | Hysteresis multiplier applied to enabled loss thresholds; range `(0, 1]` |
| `KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_REQUIRED_HEALTHY_OBSERVATIONS` | `2` | Distinct healthy snapshots required before release; range `2-24` |
| `KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_COOLDOWN_SECONDS` | `300` | Quiet period after the block or latest unhealthy observation; range `0-86400` |
| `KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_MIN_OBSERVATION_INTERVAL_SECONDS` | `60` | Minimum broker-snapshot time separation; range `1-3600` |
| `KAI_EXEC_EXEC_AGENT_MAX_ACCOUNT_SNAPSHOT_AGE_SECONDS` | `300` | Maximum snapshot age accepted during recovery |
| `KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_MAX_SNAPSHOT_FUTURE_SKEW_SECONDS` | `30` | Maximum future clock skew accepted for a recovery account snapshot; range `0-300` |
| `KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_SCOPE_SECRET` | unset | Stable HMAC secret (at least 32 UTF-8 bytes) used only for opaque account scoping; keep constant across KIS credential rotation |
| `KAI_EXEC_EXECUTION_POSITION_ACCOUNT_SCOPE` | unset | Stable non-secret broker-account route label used when the broker has no stable ID or raw-ID HMAC derivation is unavailable; never put an account number or credential here |

Example non-secret `.env` policy:

```bash
KAI_EXEC_ACCOUNT_DRAWDOWN_GATE_ENABLED=true
KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_ENABLED=true
KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_THRESHOLD_RATIO=0.80
KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_REQUIRED_HEALTHY_OBSERVATIONS=2
KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_COOLDOWN_SECONDS=300
KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_MIN_OBSERVATION_INTERVAL_SECONDS=60
KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_MAX_SNAPSHOT_FUTURE_SKEW_SECONDS=30
```

Set `KAI_EXEC_ACCOUNT_DRAWDOWN_RECOVERY_SCOPE_SECRET` through the deployment's
secret store before live use, require at least 32 UTF-8 bytes, and preserve it
across broker-key rotation. A blank or shorter value is invalid for live raw
broker-account identity and keeps `/health` degraded. The legacy drawdown
recovery fingerprint still falls back to the configured KIS app secret (then app
key) for backward compatibility when the dedicated secret is unset; the live
execution-position/order scope never uses that fallback. Rotating the legacy
fallback changes the opaque recovery scope. An
existing same-provider/currency latch whose old account fingerprint can no
longer be reproduced then fails closed with `account_drawdown_recovery_scope_mismatch`
instead of being silently bypassed. `GET /health` also remains degraded until a
stable live execution scope is available. The health response reports only the
affected provider and required setting names; it never returns the configured
account or secret. Restore the stable secret or deliberately
restore the original fallback secret before retrying. Disabling the loss gate
does not waive account-scope proof. If the original secret is unavailable, the
latch remains fail closed and requires reviewed operator remediation. Deployments
that share a database across KIS accounts should always configure one stable
dedicated secret. Never commit it.

The ratio applies to the enabled KRW loss thresholds
`KAI_EXEC_ACCOUNT_DAILY_TOTAL_ASSET_DRAWDOWN_PCT`,
`KAI_EXEC_ACCOUNT_DAILY_TOTAL_ASSET_DRAWDOWN_KRW`,
`KAI_EXEC_ACCOUNT_WEEKLY_TOTAL_ASSET_DRAWDOWN_PCT`,
`KAI_EXEC_ACCOUNT_UNREALIZED_LOSS_ABS_KRW`,
`KAI_EXEC_ACCOUNT_UNREALIZED_LOSS_PCT`,
`KAI_EXEC_ACCOUNT_SEVERE_HOLDING_LOSS_PCT`, and
`KAI_EXEC_ACCOUNT_SEVERE_HOLDING_LOSS_ABS_KRW`; the weekly reference is supplied
by `KAI_EXEC_ACCOUNT_WEEKLY_TOTAL_ASSET_BASELINE_KRW` and
`KAI_EXEC_ACCOUNT_WEEKLY_TOTAL_ASSET_BASELINE_AT`. The USD loss thresholds are
`KAI_EXEC_KIS_US_DAILY_REALIZED_LOSS_LIMIT_USD`,
`KAI_EXEC_KIS_US_WEEKLY_REALIZED_LOSS_LIMIT_USD`,
`KAI_EXEC_KIS_US_UNREALIZED_LOSS_LIMIT_USD`,
`KAI_EXEC_KIS_US_UNREALIZED_LOSS_PCT`, and
`KAI_EXEC_KIS_US_SEVERE_HOLDING_LOSS_PCT`. Only blocks written with the current
recovery-policy marker and exact current account scope are eligible, regardless
of whether the drawdown gate is enabled; older rejected rows remain frozen.
Explicitly disabling the gate may bypass only the health-threshold wait for that
same proven scope. Every release is audited. A terminal or operator-cancelled
source is never resurrected; a different same-scope automated candidate may
release only the latch after healthy observations, then must wait for its next
full evaluation before any order. Credential or opaque-scope mismatch still
requires reviewed operator remediation.

Every KIS submission intent also stores this opaque account scope. A pre-broker
runtime-safety rejection can be retried only when the current KIS account scope
matches; legacy intents without scope evidence remain frozen.

### Hourly risk-off buy fence and recovery

The hourly plan-judgment path owns a durable, KRX-live, buy-only fence. A severe judgment (`risk_flags >= 3`) activates the fence and increments its epoch, but does not expire, delete, or rewrite an `intraday_watch_buy` or `next_open_buy` candidate. Quote monitoring and trigger geometry remain intact while every KRX BUY boundary is blocked. KIS US-equity, Alpaca, crypto, paper-mode simulations, sells, and explicitly tagged risk-reduction or protective-hedge orders do not inherit this KRX-live fence.

Every accepted judgment records the current KST `market_date`, timezone-qualified `source_observed_at`, source watermark, and observation ID. Live KRX BUY submission fails closed when that current-session observation is missing, stale, future-dated, wrong-day, or regressed; a prior-session value can never authorize the next open. The production observer evaluates the market every 60 seconds during its KRX window and posts a new observation, including a fresh pre-open assessment before live KRX BUY submission can be authorized. The API may receive observations every minute, while recovery deliberately counts only distinct healthy observations separated by the configured minimum interval.

While the fence is active, any later risky observation (`risk_flags >= 1`) resets global healthy progress and restarts the cooldown. A risk-free observation (`risk_flags == 0`) must carry `observation_id`, KRX `market_date`, and timezone-qualified `source_observed_at`. Exec counts it only when the source belongs to the current KST market date, is fresh, postdates the latest risk, advances the durable source watermark, has a new ID, and satisfies both source-time and receipt-time spacing. Accepted IDs are retained in a durable history bounded by the configured required count (maximum 24), so a non-consecutive A/B/A replay in the same recovery epoch is rejected. A risky reset starts a new empty recovery history; pre-upgrade context with only the legacy last ID is promoted into the history on read. Duplicate, stale, future, wrong-day, pre-risk, and regressed healthy evidence is rejected without changing the fence. Clearing the fence changes only submission eligibility; the preserved candidate must still pass every normal gate on its next cycle.

| Setting | Default | Meaning |
| --- | ---: | --- |
| `KAI_EXEC_HOURLY_PLAN_JUDGMENT_RECOVERY_REQUIRED_HEALTHY_OBSERVATIONS` | `2` | Later risk-free observations required to release the fence; range `2-24` |
| `KAI_EXEC_HOURLY_PLAN_JUDGMENT_RECOVERY_COOLDOWN_SECONDS` | `900` | Quiet period from the latest risky observation; range `0-86400` |
| `KAI_EXEC_HOURLY_PLAN_JUDGMENT_RECOVERY_MIN_OBSERVATION_INTERVAL_SECONDS` | `300` | Minimum spacing between counted risk-free observations; range `1-3600` |
| `KAI_EXEC_HOURLY_PLAN_JUDGMENT_MAX_OBSERVATION_AGE_SECONDS` | `420` | Maximum age of healthy source evidence; range `60-3600` |
| `KAI_EXEC_HOURLY_PLAN_JUDGMENT_MAX_FUTURE_SKEW_SECONDS` | `5` | Maximum future clock skew for healthy source evidence; range `0-300` |

The authoritative fence and latest current-session observation live in `runtime_control_state`; activation, reset, observation, and recovery are appended to `runtime_control_events`. Because hourly risk-off no longer converts candidates to terminal states, recovery does not resurrect an item. A subsequent monitoring or next-open attempt revalidates its trigger or job, quote freshness, current-session breadth and sector posture, runtime controls, account latch and exposure, sizing, and buying power before any order can be submitted.

## API surface

Interactive OpenAPI is available at `/docs` and `/redoc`.

| Area | Endpoints |
| --- | --- |
| Health/runtime | `GET /health`, `/runtime/status`, `/runtime/safety`, `/runtime/daily-board`, `/runtime/monitored-symbol-membership`, `/runtime/portfolio-risk` (`market=all|krx|us`), `/runtime/alpaca-crypto`, `/runtime/alpaca-us-equity`; `POST /runtime/plan-judgment/action` |
| Broker session | `GET /broker/session`, `POST /broker/session/authenticate`, `POST /broker/session/revoke` |
| Controls | `POST /controls/pause`, `/controls/resume`, `/controls/kill-switch`, `/controls/kill-switch/reset` |
| Core v4 delegation | `GET/POST /v4/execution-plans`, `POST /v4/execution-plans/revocations` |
| Core OPEN authority | `POST /runtime/core-buy-authority/observations` |
| Legacy/operator plans and jobs | `GET/POST /execution-plans`, `POST /execution-plans/preview`, `GET /execution-jobs`, `POST /execution-jobs/dispatch` |
| Decisions/monitoring | `POST /short-term-watcher/decisions`, `POST /monitoring/evaluate` |
| Orders | `POST/GET /orders`, `POST /orders/reconcile-stale` |
| Failures and truth | `GET/PATCH /execution-failures`, `GET /executions`, `GET /positions` |
| Symbol readback | `GET /symbols`, `GET /symbols/{symbol}` |

Write endpoints can submit or schedule orders. Use `mock`/`paper`, inspect `/runtime/safety`, and verify the target database before calling them.

## Operations

### Health, controls, and manual cycles

```bash
curl http://127.0.0.1:8010/runtime/status
curl http://127.0.0.1:8010/broker/session
curl http://127.0.0.1:8010/execution-jobs
curl http://127.0.0.1:8010/orders
curl http://127.0.0.1:8010/symbols/005930
```

Manual dispatch and monitoring remain operator overrides:

```bash
curl -X POST http://127.0.0.1:8010/execution-jobs/dispatch
curl -X POST http://127.0.0.1:8010/monitoring/evaluate \
  -H 'content-type: application/json' \
  -d '{"prices":[{"symbol":"005930","price":"125100.00"}]}'
```

The autonomous loops persist dispatch backlog, retry eligible failures, cap work per cycle, and update liveness checkpoints. A live KIS runtime with US trading disabled uses the configured active cadence while any enabled KRX/NXT route can act, then reduces dispatch and monitoring to the closed-market idle cadence for low-frequency reconciliation. The scheduler shortens its sleep at the next enabled domestic-session boundary, so it resumes without a restart. It checks the KIS trading calendar once per market date (with a bounded retry on calendar errors), and explicit `KAI_EXEC_KRX_MARKET_HOLIDAY_DATES` entries remain closed overrides. KIS US and non-KIS runtimes are not throttled by the Korean-market schedule. Short-term buys fail closed when account state, buying power, exposure, target/stop context, or reward/risk requirements are unresolved.

### Korean after-hours routing

After-hours routing is disabled unless the relevant controls are enabled before process start:

```bash
export KAI_EXEC_DOMESTIC_ORDER_SESSION_ROUTING_ENABLED=true
export KAI_EXEC_ALLOW_KRX_AFTER_HOURS_CLOSING_ORDERS=true
export KAI_EXEC_ALLOW_KRX_AFTER_HOURS_SINGLE_PRICE_ORDERS=true
export KAI_EXEC_ALLOW_NXT_AFTER_ORDERS=true
export KAI_EXEC_ALLOW_AFTER_HOURS_BUY_ORDERS=true
export KAI_EXEC_ALLOW_AFTER_HOURS_SELL_ORDERS=true
```

The `16:00-18:00` KST single-price session can route through KRX. The `18:00-20:00` session uses NXT for eligible symbols. Eligibility resolves from explicit order/plan metadata, then `KAI_EXEC_NXT_ELIGIBLE_SYMBOLS`, then the cached official NXT trading-target list. Automated NXT/SOR new buys remain fail closed because the current KIS evidence adapter cannot prove a same-venue executable ask; direct operator routing and protective sells retain the configured behavior. Restart Exec and verify `/runtime/status` after changing routing settings.

The [KRX year-end notice](https://kind.krx.co.kr/external/2026/12/17/000119/20261216003059/99303.htm) closes December 31, 2026 and January 1, 2027. On January 4 in Seoul the pre-open close-price window runs 09:30–09:40, the existing final-ten-minute auction policy runs 09:50–10:00, and the regular market runs 10:00–15:30. [NXT skips its pre-market and starts at 10:00:30](https://www.yna.co.kr/view/AKR20261217068000008). Existing route opt-ins still apply. Jobs saved against an earlier opening wait until 10:00 and repeat the usual broker calendar and order checks. No holding deadline, closing auction, or US trading hours move with the later open.

### Trade feedback and weekly review

The autonomous watch-sizing worker now refreshes a missing, corrupt, wrong-version, wrong-mode, or stale feedback artifact before requesting agent sizing. Artifact replacement is atomic, so readers either see the prior complete report or the new complete report. A generation failure stops that sizing cycle instead of silently treating broken feedback as current.

Generate the same broad trade-outcome feedback manually when an operator needs an immediate review:

```bash
PYTHONPATH=apps/api python3.12 -m app.services.trade_outcome_feedback --lookback-days 20
```

Artifacts are written under `var/analytics/trade_outcome_feedback/` by default and `latest.json` is updated. When enabled, compact recent lessons are included in pre-monitor watch-buy sizing and protective-exit agent requests. Only the exact supported report version for the active runtime mode is consumed.

Feedback is accepted only while the artifact is within `KAI_EXEC_TRADE_OUTCOME_FEEDBACK_MAX_AGE_SECONDS`; missing, future-dated, or stale evidence is ignored. Fill economics are deliberately conservative: settlement currencies are reported separately, only explicit broker transaction costs count as complete coverage, and unknown or partial cost coverage is never treated as zero. Net-P/L gates and strategy lessons therefore use only complete, currency-consistent evidence. Providers that do not report trusted fees remain `unknown`/degraded until that evidence is supplied.

FIFO matching, repaired inventory boundaries, weekly review, realized-loss
gates, and sizing lessons are isolated by provider, opaque account scope, broker
venue, asset class, market exchange, and symbol. `venue` identifies the broker
execution lane while `exchange` identifies the market (for example `NASD` versus
`NYSE`); neither is inferred from the other. A legacy fill or position without
that complete route is reported as unavailable and never paired with another
provider, account, or exchange.
Weekly JSON exports also recursively remove raw account aliases before writing
artifacts.

Use the bounded weekly exporter for review evidence:

```bash
python3.12 scripts/export_weekly_trade_review.py \
  --runtime-mode paper \
  --start-at 2026-07-25T00:00:00Z \
  --end-at 2026-08-01T00:00:00Z
```

For live cron, source the service environment and keep the fail-closed mode guard:

```bash
cd /Users/shawn/kai-trading-exec
set -a
source .env
set +a
python3.12 scripts/export_weekly_trade_review.py \
  --require-runtime-mode live \
  --start-at 2026-08-03T00:00:00+09:00 \
  --end-at 2026-08-08T00:00:00+09:00
```

Weekly artifacts default to `var/analytics/weekly_trade_review/`. They include FIFO-based realized P/L, gross and eligible net results, transaction-cost coverage, currency-separated summaries, lot-level evidence, and explicit fill-to-plan/decision attribution coverage. Missing local plan or decision identity is reported as incomplete coverage instead of silently disappearing through an inner join; Core-linked fills additionally require the item decision run to match the plan strategy run. Use explicit timezone offsets for trading-date boundaries and load stored JSON payloads only for deliberate deep dives.

The `weekly-trade-review-v2` JSON contract is checksummed with canonical SHA-256 and is consumed only after strict JSON and integrity validation. Performance feedback is eligible only with complete net-P/L, cost, currency, execution-scope, and decision-lineage evidence. Failure and rejection feedback is a separate negative-only channel: it requires complete normalized `ExecutionFailure` lineage, may support only delay/downsize/reject behavior, and cannot approve or increase an order.

For `weekly-trade-review-v2`, complete immutable lineage is an exact fail-closed
predicate. Every identity below must be a string whose `strip()` result is
non-empty, every date must be a valid ISO calendar date, status must be exactly
`complete`, and `decision_lineage_source` must be exactly `order_snapshot`,
`fill_snapshot`, or `order_and_fill_snapshot`. Conflict markers, mutable-plan
fallbacks, unknown sources, and partial or invalid snapshots are never complete.

- Fill rows require `execution_plan_item_id`, `decision_execution_plan_id`,
  `decision_external_plan_id`, `source_plan_item_id`, `decision_agent_name`,
  `decision_snapshot_id`, `decision_run_id`, `execution_plan_source`, and
  `strategy_run_id`; `source_market_date` and `target_market_date` must be valid;
  normalized `decision_run_id` must equal normalized `strategy_run_id`.
- Closed-trade rows require `source_execution_plan_item_id`,
  `decision_execution_plan_id`, `decision_external_plan_id`,
  `source_plan_item_id`, `decision_agent_name`, `decision_snapshot_id`,
  `decision_run_id`, `decision_plan_source`, and `decision_strategy_run_id`;
  `decision_source_market_date` and `decision_target_market_date` must be valid;
  normalized `decision_run_id` must equal normalized
  `decision_strategy_run_id`.
- An execution failure is lineage-linked only when
  `execution_plan_item_id`, `strategy_run_id`, and `decision_actor` are all
  normalized non-empty strings. Empty or whitespace-only values count as
  missing and block failure-feedback eligibility.

### Fill evidence repair

New orders snapshot the Core decision lineage in `broker_orders.request_metadata`
at submission time, and reconciliation copies that snapshot into each fill payload.
Weekly review and outcome feedback prefer this immutable snapshot over a plan item
that may later be updated by replanning. The repair tooling does not synthesize or
backfill historical decision snapshots. A genuinely absent snapshot may still be
shown as `legacy_degraded` diagnostic context, but it is not learning-eligible.
Present-but-invalid, `partial`, or conflicting order/fill snapshots never fall
back to mutable plan rows. Learning eligibility requires `status=complete`, the
full plan/item/source/actor/snapshot/run/date identity, and matching decision and
strategy run IDs.

Inspect deterministic settlement-currency candidates without modifying data:

```bash
python3.12 scripts/repair_execution_fill_evidence.py \
  --runtime-mode live \
  --scope fill-metadata
```

`fill-metadata` proposes KRW only from a valid canonical KIS KRX/NXT/SOR execution
scope or a persisted reconciliation row whose broker order ID, symbol, submission
date, and exchange all match. Apply additionally requires `--actor` and `--reason`
and writes a remediation audit event. It never changes transaction costs. Rows
without exact market-scope evidence remain unresolved.

The KIS `inquire-daily-ccld` order readback does not provide an exact per-fill
fee/tax breakdown. Its estimated-expense aggregate is not ingested or allocated,
and the separate period-profit fee/tax totals are likewise too aggregated to map
to a fill. Those costs therefore remain `unknown`, never zero or estimated.

An operator can validate a separately obtained exact broker ledger in dry-run mode:

```bash
python3.12 scripts/import_execution_fill_economics.py exact-fill-economics.json \
  --runtime-mode live
```

The versioned `execution-fill-economics-import-v1` document contains `records`.
Each record must have exactly `source_reference`, `broker_record_id`, `broker_name`,
`broker_order_id`, `broker_fill_id`, `symbol`, `side`, `scope`,
`settlement_currency`, `fee`, and `tax`. Only `broker_name=kis`, `scope=per_fill`,
and `settlement_currency=KRW` are accepted, and the combined broker order/fill
identity must resolve to exactly one local fill with verified KRX scope. Aggregate,
duplicate, missing, ambiguous, or conflicting evidence is rejected. `--apply`
requires `--actor` and `--reason`, is idempotent, records provenance, and never
calls a broker or allocates an order-level total across fills. The canonical
`broker_name` + `source_reference` + `broker_record_id` provenance is durably
bound to one fill and one normalized fee/tax/currency tuple: an exact replay is
idempotent, while retargeting or changing the economics is a conflict.

Inspect broker-flat symbols with residual local FIFO inventory in dry-run mode first:

```bash
python3.12 scripts/repair_execution_fill_evidence.py \
  --runtime-mode live \
  --scope fifo-residuals
```

The apply form requires `--actor` and `--reason`. It records a durable FIFO
isolation boundary only when the broker-flat reconciliation is newer than the
last local fill. Original fills remain unchanged, and repurchases after the
flat boundary remain available to FIFO cost-basis calculations. Ineligible
recency candidates remain unchanged and receive a durable manual-review event.

Fill-evidence apply is also non-destructive. Missing fills are inserted only
when persisted broker-origin evidence exactly matches the order symbol, side,
filled quantity, and timezone-qualified execution time. A reconciliation poll
time or operator repair time is not accepted as fill chronology. A cumulative
reconciliation observation is stored as an upper-bound timestamp, not silently
promoted to execution time; its entire FIFO generation remains unavailable to
P/L, risk, feedback, and weekly-review calculations until a later verified-flat
isolation boundary. Otherwise a durable `runtime_remediation_events`
manual-review record is written. Duplicate rows are never deleted; the same
table records their deterministic dedupe identity and retained/duplicate row
IDs while application FIFO readers continue to ignore repeated identities.
Live mode requires an explicit database source. Load `KAI_EXEC_DATABASE_URL`
from the service environment; never expand a credential-bearing URL into
`--database-url`, because command-line arguments can be visible to other local
processes.

Stale or missing scoped position truth can be reviewed and refreshed through
account inquiry only:

```bash
python3 scripts/refresh_execution_position_truth.py \
  --runtime-mode live
```

An already-attributed KIS US holding that has completed dissolution review uses
a separate fail-closed quarantine. Put the exact reviewed SEC evidence in a
local JSON file (the v1 schema accepts dissolution only):

```json
{
  "source": "operator_reviewed_sec_filings",
  "issuer_name": "Example Issuer, Inc.",
  "corporate_action": "dissolution",
  "effective_date": "2024-02-23",
  "security_status": "no_longer_publicly_traded_or_outstanding",
  "evidence_refs": [
    "https://www.sec.gov/Archives/edgar/data/ISSUER/FILING-1.htm",
    "https://www.sec.gov/Archives/edgar/data/ISSUER/FILING-2.htm"
  ],
  "reviewed_at": "2026-11-01T02:00:00+00:00"
}
```

Generate and review the exact account-position fingerprint, then apply only
that pair:

```bash
.venv/bin/python scripts/refresh_execution_position_truth.py \
  --runtime-mode live \
  --reviewed-corporate-action-position POSITION_ID \
  --corporate-action-review-file /secure/path/review.json

.venv/bin/python scripts/refresh_execution_position_truth.py \
  --runtime-mode live \
  --reviewed-corporate-action-position POSITION_ID \
  --corporate-action-review-file /secure/path/review.json \
  --apply \
  --approve-position 'POSITION_ID=64HEX_FROM_DRY_RUN' \
  --actor 'operator-name' \
  --reason 'SEC dissolution evidence reviewed against exact KIS holding'
```

The dry-run requires fresh complete KIS holdings and open-order evidence, exact
account/route/symbol/quantity/average-price agreement, zero current price, zero
reported valuation when present, and no matching open order. Apply takes the
same account and position locks and rejects any fingerprint, row, review, or
cross-exchange symbol drift. It preserves account identity, quantity, and
average price, writes one audit event, performs no broker API call, and marks
the holding non-trading/non-monitoring. Normal broker reconciliation continues,
while quote and strategy worksets exclude the holding and runtime status emits
a distinct reviewed-corporate-action warning instead of an unresolved critical
manual-review alert.

A historical flat KRX row with null provider/account/exchange fields needs the
separate, single-symbol current-flat workflow. Drain every writer first. The
dry-run accepts only a canonical six-digit symbol and emits one position ID and
fingerprint:

```bash
.venv/bin/python scripts/refresh_execution_position_truth.py \
  --runtime-mode live \
  --kis-krx-flat-rebind-symbol 029460
```

Apply only that exact reviewed pair:

```bash
.venv/bin/python scripts/refresh_execution_position_truth.py \
  --runtime-mode live \
  --kis-krx-flat-rebind-symbol 029460 \
  --apply \
  --approve-position 'POSITION_ID=64HEX_FROM_DRY_RUN' \
  --actor 'operator-name' \
  --reason 'fresh complete KIS KRX flat proof reviewed'
```

The workflow preserves the deployment's existing canonical account scope while
binding the approval to an opaque HMAC of the exact configured KIS
account/product. That proof uses the stable account-scope secret when present,
or the existing KIS app secret; a non-secret route label alone is not account
proof. The apply pass adopts the shared KIS token before reserving the database
writer, then holds the existing account/order-intent and position locks while it
re-fetches a fresh account-wide KRX snapshot. Holdings and open-order pagination
and parsing must both be complete, the configured account proof must match,
`open_orders_error` must be present and null, and the symbol must be absent from
both collections. `KIER2570`, stale or future
timestamps, row drift, a scoped-symbol collision, or any broker activity for
the symbol blocks the operation. A successful apply updates the same row ID to
canonical zero truth, clears its stale average price, and writes only a
redacted proof plus a `runtime_remediation_events` audit. It never creates,
amends, or cancels an order and never mutates fills or P/L. Re-running the exact
approved command is idempotent only while the canonical row and proof event
still match byte-for-byte; otherwise it fails closed.

If that proof ages out before the quarantined Core authority is revoked, do
not unbind the row, rewrite the original audit, or use the generic position
refresh. Roll the proof forward with a new reviewed generation:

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

This path validates the exact canonical route, zero quantity and base quantity,
null average price, reconciliation source, and every immutable proof generation
back to the original bind. It also recognizes one narrow recovery source: the
exact live KIS generic-sync payload may have superseded the specialized row only
when both broker responses succeeded, both collections are complete and
well-formed, the configured account matches, the target symbol is absent even
as a zero row, and that reconciliation is newer than the last proof. The generic
payload is never consumer authority by itself. Apply still takes the same
account/order-intent and row locks and re-fetches broker truth after locking; the
new complete snapshot must be newer than the superseding reconciliation and the
symbol must remain absent.

Only the row's redacted proof and `last_reconciled_at` are updated. Older events
are not edited or deleted, and a distinct generation-bound refresh event is
appended. Normal generic reconciliation preserves an intact specialized proof
without advancing its timestamp only during its hard five-minute authority
window and only for another complete, successful target-absent snapshot. A
target holding/open order, malformed complete response, or expired proof causes
normal reconciliation to supersede the specialized payload so consumers fail
closed until a new reviewed refresh. An incomplete snapshot never infers target
absence: when it contains a parsed positive target holding or open order, that
strong positive evidence is durably persisted before the sync reports its
incomplete-coverage error; when the target is absent, the row is left unchanged
and the same error is reported. Exact apply replay is idempotent only while the
latest specialized row/event remain byte-exact and inside that same five-minute
window. Any row, full-lineage, broker exposure, freshness, or approval drift
requires a new dry-run.

Legacy non-flat rows with no account/route attribution require a separate,
explicit two-pass workflow. Drain all writers first, then run one exchange at a
time:

```bash
.venv/bin/python scripts/refresh_execution_position_truth.py \
  --runtime-mode live \
  --legacy-attribution-exchange KRX

.venv/bin/python scripts/refresh_execution_position_truth.py \
  --runtime-mode live \
  --legacy-attribution-exchange KRX \
  --apply \
  --approve-position 'POSITION_ID=64HEX_FROM_DRY_RUN' \
  --actor 'operator-name' \
  --reason 'exact broker holdings reviewed'
```

Review every position ID and fingerprint from the dry-run before applying; there
is no approve-all mode and no inferred exchange or account. Partial approval is
allowed, but startup remains blocked while any non-flat unscoped row remains.
The apply pass re-reads broker truth and rolls back on drift. Restart is required
after the final attribution because startup readiness is latched per process.
See [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md) for the complete backup,
verification, rollback, and exchange-by-exchange runbook.

The isolated Alpaca paper runtime uses the same two-pass workflow. Export
`KAI_EXEC_RUNTIME_BROKER_PROVIDER=alpaca`, then pass `--runtime-mode paper
--legacy-attribution-exchange US`; the paper launcher normally forces the
provider only for its own process. A current complete
broker-authenticated US-equity snapshot must exactly match each row's symbol,
fractional `base_quantity`, and average price. Alpaca live attribution and
inferred `NASD`/`NYSE`/`AMEX` routes remain fail-closed.

Legacy `OTCB` and `OOTC` rows may use the same explicit two-pass command only in
live mode. Their evidence comes from a complete KIS all-US holdings-only read;
orders, quotes, and buying power are not queried. Exact matches are attributed to
the account but remain permanently marked `account_attributed_quarantine`,
non-trading, non-monitoring, and manual-review-required. This attribution does
not add OTCB/OOTC to any order, quote, monitoring, or reconciliation allowlist.
The command rejects OTCB/OOTC before opening the database unless the live
deployment has a canonical account scope: either a stable account-scope HMAC
secret of at least 32 UTF-8 bytes or the same non-secret
`KAI_EXEC_EXECUTION_POSITION_ACCOUNT_SCOPE` route label used by the active KIS
runtime. The dry-run records which source was used. Keep that setting unchanged
through dry-run, apply, restart, and later remediation so quarantined rows remain
in the same account scope as the US-buy safety fence.
In dry-run output, `quarantined_on_apply_count` counts only exact matches that can
be approved into quarantine, while `manual_review_count` counts every row that
still requires operator review. Apply output reports the approved rows actually
written as `quarantined_count`.

Both remediation modes require `--actor` and `--reason` when applying. Supported
KIS KRX/NASD/NYSE/AMEX routes and the Alpaca paper `US` route use broker
account-snapshot reads and update `execution_positions`; OTCB/OOTC use the
isolated attribution-only quarantine path; all other routes remain unsupported.
This command invokes no order placement path and never places, amends, or
cancels orders.

## Tests and quality gates

```bash
python3.12 -m pip install -e '.[dev]'
python3.12 -m pytest -q
PYTHONPATH=apps/api python3.12 -c 'from app.main import app'
bash -n start-api.sh start-api-no-migrate.sh start-alpaca-paper.sh start-kis-us-paper.sh
git diff --check
```

CI validates the complete Alembic chain and schema contract on both SQLite and PostgreSQL, then runs the launcher syntax check, FastAPI import smoke test, and complete pytest suite on Python 3.12. The repository does not currently configure a lint or static typecheck tool; do not claim those gates until configuration is added.

## Documentation and related repositories

- `ARCHITECTURE.md` — ownership and failure boundaries
- `RULES.md` and `AGENTS.md` — repository operating rules
- `docs/API.md` — API contract details
- `docs/TRADING_RUNTIME_STATE_SPEC.md` — control, monitoring, entry/exit, and recovery state contract
- `docs/LIVE_VALIDATION.md` — guarded single-cycle live validation
- `docs/ALPACA_CRYPTO_SETUP.md` — Alpaca account, funding, paper test, and activation
- `kai-trading-core` — market data, strategy context, decisions, and execution plans
- `kai-trading-web` — dashboards and operator console

Keep Core/Exec execution-plan schemas and fixtures synchronized. Read the live validation runbook before any production-mode change.

### Auditing domestic fills and research costs

Domestic KIS reconciliation uses matching cumulative quantity and consideration
to calculate the unrounded average. A submitted limit is never price proof.
Missing or conflicting proof remains unresolved. Keep the raw broker response,
the original limit, quantity, order identifiers and chronology intact.

For the May 15 through June 8, 2026 legacy incident only, use
`scripts/repair_legacy_kis_fill_prices.py --plan PRIVATE_JSON --sha256 DIGEST`.
Supply the PostgreSQL connection through KAI_EXEC_DATABASE_URL. Keep a 0600
before-image outside Git. Each row of its `rows` array identifies one fill,
its broker order, original payload and update timestamp, KST fill instant and
trade day, quantity, old price, verified price (4 decimals) and exact amount.
Inspect the dry run before adding `--apply`. Every selected row must match a
single completed legacy order, all KIS fields and the original payload. A
changed row, open inventory, split fill or ambiguous identity aborts the
transaction. The tool writes an audit event per change and verifies replay
before commit. Preserve the original manifest for any controlled reversal.

KRX live submit outcome events include optional `execution_quote_evidence`
from the existing final check. Submit means the local adapter boundary, receipt
means local quote receipt, and the exchange book timestamp is separate.
Submission, acknowledgement and fill times are distinct. A process loss before
the outcome event persists can leave missing evidence. No extra market request
or wait is added. Only allowlisted fields are retained for this measurement.

Run `scripts/export_weekly_slippage.py --week-start YYYY-MM-DD --output-dir DIR`
after Friday 18:00 KST with Monday's date and a private output directory. It
reads 12 weeks from the local ledger in a read-only transaction. The aggregate
records order status, coverage, clock quality, spread and depth. Only verified
regular-session pairs within three seconds contribute to cost estimates.
Report signed costs against both midpoint and executable touch. The adverse
estimate clips price improvement at zero and adds two day-clustered standard
errors for the upper scenario. Require 30 matches over 10 days, at least 80%
coverage of filled orders and limited uncertainty. A missing decision-time
price remains unknown. No result grants trading authority or modifies orders.

### Rehearse four domestic strategy books

Start a dedicated loopback Core kis_mock with the ETF universe and lab clock.
Set KIS_LAB_PORT to its local port, FOUR_CORE_PYTHON to a Core Python executable,
FOUR_ETF_ROOT and FOUR_STOCK_ROOT to the reviewed Core apps/api directories
containing tests/four_etf_lab.py and tests/test_event_intents.py. Use clean
checkouts without active secrets. Run serially with pytest tests/test_four_kis_roundtrip.py.
The lab is reset before each test. Evidence and fills are synthetic and the
lab account has zero brokerage charges. No live order permission is created.

The entry, exit and ETF reservations in four_execution require separate books.
Each ETF uses five rotating lots. Use the Core half-cap planner for execution.
A leveraged ETF purchase or ordinary ETF reduction must leave the 2x fund
at no more than half the equity allocation, both per lot and across the book.
Count pending 2x buys and ordinary sales immediately. Count opposite legs only
on fills. Use the ordinary bid, leveraged ask and the older quote's expiry.
The 75% research variant is excluded from execution. Reducing the 2x holding
does not require ordinary ETF backing.

Each stock lane has half the independently
verified disposable stock capital, excluding legacy commitments. Per-share
entry risk includes the Core cost buffer. Reconcile using cumulative gross
KRW and evidenced cumulative charges. Never substitute a displayed rounded
average. An uncertain broker acknowledgement retains the reservation.

For a confirmed fill without exact cumulative charges, pass `fees=None`.
The book keeps the proven quantity available for protective sales and marks
the lot's cash unavailable for new buys. Pending sales contribute no reusable
cash. Other lots keep their own funds. A later receipt may clear the hold only
with matching order identity, quantities, gross value and terminal state.
Use an explicit zero only when the broker confirms zero charges.

At the submission boundary a caller must atomically claim a new reservation
with claim_submission. A non-winning caller never sends. Read order(key) when
recovering a missing acknowledgement, even if all quotes have since expired.
Outstanding claims survive restart and require broker evidence to resolve.

### Single reviewed KRX ex-rights correction

The offline operator command covers the December 30, 2026 ex-rights event for
448900 only (DART 20261216000206 and 20261229900907). The two new shares per
original share are an entitlement. Only one reconciled, fully sellable share
can be monitored. A changed balance requires separate reconciliation.

```bash
python scripts/recover_unsent_krx_stop.py --symbol 448900 \
  --expected-stop "$ORIGINAL_STOP" --expected-target "$ORIGINAL_TARGET" \
  --convert-reviewed-exits
```

Preview runs in a serializable read-only transaction. The command resolves
the exact pending order, failed pre-send event and both original monitors.
Its digest includes all of their IDs, both prices, the action and the filings.
Review the preview, stop every dispatch writer, and recheck the same digest
and flags before adding `--apply --dispatch-stopped --expected-digest "$DIGEST"`.
Omitting `--convert-reviewed-exits` selects retirement with both exits held for
manual review. Manual protection is then required. The two operations are
mutually exclusive and single-use. The digest pins the reviewed identities
and price inputs, immutable submission event evidence and fill data.
Fresh holdings, event history and other evidence are
rechecked inside the locked transaction because reconciliation can advance.

Conversion supersedes both original monitors and creates two fresh identities
with one third of each original price. Original Core prices, historical orders,
fills, and fenced entry authority are preserved. Operator audit and the original
entry family must corroborate each adjusted price. Both monitors require a
trusted executable bid observed after conversion. The command makes no broker
request, submits no order and does not replay an earlier trigger.

### Separate stock and ETF accounts

Keep the original KIS configuration and legacy sale identity. Pin the verified
original ledger to stock with `FourLedger.pin_live_family("stock")` after
reviewing a backup, the effective session, account scope and opening evidence.
The pin is permanent, rejects outstanding ETF activity and prevents a later
deposit from adding ETF buying power to that ledger. Back up the ledger and
enrollment marker together. Never bootstrap a replacement for a missing book.

Use a distinct private directory, funding manifest, stock-free account scope
and verified deposit for the ETF account. Its only valid split enrollment is
`initialize_live(etf_settings, family="etf")` with zero stock capital and
exact evidence for KRW 10 million. Each ETF model gets five KRW 1 million
lots. The stock models split original usable stock cash equally. No automatic
transfer, deposit inference, registration or order is performed.

Run the following from Exec with its stock environment already loaded.

```bash
python scripts/check_four_etf_account.py --etf-env /absolute/private/etf.env
python scripts/check_four_etf_account.py --etf-env /absolute/private/etf.env --query
```

Use a private (0700) directory and owner-only (0600) regular file outside Git.
It takes five literal, unquoted environment assignments, one per line.
Supply KAI_EXEC_KIS_APP_KEY, KAI_EXEC_KIS_APP_SECRET,
KAI_EXEC_KIS_ACCOUNT_NUMBER, KAI_EXEC_KIS_ACCOUNT_PRODUCT_CODE (01) and
KAI_EXEC_EXECUTION_POSITION_ACCOUNT_SCOPE (an independent opaque alias).
Keep separate app credentials and token cache entries. The first command
checks local configuration and an existing token. The second adds balance,
open orders, fresh quotes and non-margin capacity GETs for 069500, 114260 and
122630. The diagnostic never issues a token. OPSQ2000 stops the checks.
Even a positive result does not establish eligibility for leveraged ETF
trading or confirm the source of the deposit.

### Verify separate model orders

`SplitAccounts.resolve` uses the family, pinned book and effective KRX
session. A missing ETF route never redirects to stock. Only the ETF path
depends on both sets of credentials. Reopen the same books after a restart.

Use `FourLedger.etf_inventory()` on the resolved ETF book to prepare Core's
private inventory input. It reads all ten lots in one transaction using the
enrolled start date and the KST clock. Re-read after reconciliation. Never
relabel an old snapshot. Unknown submissions, prior-session reservations,
unresolved costs and reads longer than five seconds prevent a fresh handoff.
This local ledger read does not prove current KIS holdings or order capacity.

The offline `FourAuthority` publisher is restricted to rehearsal. The reader
checks a separate private 32-byte issuer key, identity, signature, expiry
and permanent revocation on every read. Live readers additionally require
the independent key pin `KAI_EXEC_FOUR_APPROVAL_KEY_SHA256`. Keep the issuer
key and signed records in private account-specific storage. Never accept
them from a plan, API request or model response. Protect the verifier host
because the HMAC key is a shared secret.

`SplitAccounts.prepare` only stages a quarantined plan. The one-shot claim
helper runs exclusively in mock mode. The generic broker and rejected-order
retry paths must not submit these orders. The private issuer authenticates
the decision and checks it again immediately before the KIS cash POST.
Neither the CLI nor staging grants this permission.

Pass a fresh server-side KIS reconciliation result into
`reconcile_four_receipt` with a clean Exec session after the order commit.
A matching account, plan, order, session, limit, side and cumulative fill
are required. Do not log or persist unsanitized responses. Unverified charges
hold lot cash while confirmed shares remain available for protection.

Use the loopback lab procedure above with
`pytest tests/test_four_split_roundtrip.py` to exercise two distinct mock
accounts with the Core planners, signed test decisions, independent ledgers
and the KIS receipt checks. Only the synthetic lab confirms zero charges.

Revocation is a permanent denial for that account, mode and intent, even
when the positive record has not arrived. The verifier logs bounded denial
codes only. Settlement assumes Exec's committed records are trusted. It
rechecks account and economic evidence against KIS, without renewing an
expired approval or authenticating historical database writes from scratch.


### Run the four KRX strategies in Exec

The existing FastAPI lifespan starts one local worker per enrolled account
when automation and live KIS are both enabled. `KAI_EXEC_FOUR_WORKER_ROOT`
must be the private parent of `KAI_EXEC_FOUR_FUNDING_MANIFEST`. Keep these
directories owner-only, all files mode 0600, outside all Git worktrees.
Missing ETF enrollment leaves stock processing available. There is no HTTP
order or approval endpoint for these models.

* Keep `approval.key` in the root. Pin its SHA-256 in
  `KAI_EXEC_FOUR_APPROVAL_KEY_SHA256`. Use distinct random 32-byte keys
  for it, the account identity, stock reviews, and both model signatures.
* Each of `stock` and `etf` contains `model.key`, `records/`, `inbox/` and
  `policy.json`. Pin the exact policy bytes with
  `KAI_EXEC_FOUR_STOCK_ISSUER_SHA256` or `KAI_EXEC_FOUR_ETF_ISSUER_SHA256`.
  The stock book remains in the root. ETF needs its own verified
  `etf/funding.json.sqlite`, ETF-only enrollment and `etf/etf.env`.
* A policy uses `four_issuer.v1`, mode, account_scope, capital_krw, session,
  strategies, inbox, model_key_sha256, core_revision and core_api_tree.
  Set `auto_publish` to boolean true for the feed. Recheck policy and
  reload its pins before each new entry session. Owned stock exits continue
  under a prior pinned policy. The issuer rechecks the actual Core source.
* Stock requires stock_root, review_key_sha256 and `stock/review.key`.
  Configure `KAI_EXEC_FOUR_CORE_READONLY_DATABASE_URL` and
  `KAI_EXEC_FOUR_DART_API_KEY` in the private service environment.
  For manual review, `stock/reviews.json` must contain same-session approvals
  authenticated by a separate reviewer. See `tests/test_four_stock_feed.py`
  for the signed format. The preserved advisory watch alone confers no
  authority. Check the latest disclosure, approved caps and executable
  book between opening plus six and fifteen minutes. Stops, targets and
  expiries belong to the filled parent. No inference of an amendment is
  allowed from a missing or malformed disclosure.
* To opt into independent stock review for a single session, pin
  `auto_review` to `independent_v1` and `auto_review_key_sha256` to the digest
  of a separate owner-only 32-byte `stock/auto-review.key`. A manual review
  file vetoes automatic review. Only the pinned Core inspection with
  `--verify-tape` can nominate a watch whose opening trades and book match
  the source tape. The interactive handoff must agree on both digests.
  Exec verifies restrictions, account inventory, outstanding orders, each
  strategy's cash and remaining account and symbol limits. The aggregate
  risk ceiling is the lower of 1.5% and the configured trade limit.
  The per-request signature expires with the 15-second balance, three-second
  disclosure or quote, or review window, whichever ends first. A sibling
  `.json.revoked` marker vetoes the signature. Both submission transactions
  recheck the limits under lock. The final send also checks the signature,
  policy and inventory. Exec verifies quantity times price plus the full cost
  buffer against the approved cash and symbol caps, and quantity times risk
  against the approved risk budget. A narrower cap invalidates the proposal.
  Preserve the signed files as private audit evidence after expiry.
  Failed inspections grant no authority. Until a reservation exists, the
  worker may reconsider a symbol with fresh evidence on a later poll. It
  checks at most one new candidate per 15-second cycle in the nine-minute
  review window. Each strategy has its own single-use entry key per symbol.
* ETF policy adds targets_root, frozen_path, frozen_sha256 and etf_fee_bps.
  The Core freeze must use the half-cap contract. Leveraged buys also require
  an independently pinned leverage_digest in `KAI_EXEC_FOUR_LEVERAGE_SHA256`.
  Use the [KIS ETF price endpoint](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/etfetn/inquire_price/inquire_price.py)
  to verify each fund's benchmark and tracking against NAV. KOSPI breadth,
  benchmark overlap and the fresh KRX order book are checked separately.
  Missing buy evidence does not cancel protection for owned positions.

The worker polls stock triggers every 15 seconds and ETF windows every
three seconds. Unchanged ETF inventory has a 15-second poll cooldown.
An authenticated message is claimed once. The broker journal and ledger
claim precede the broker request. An aborted pre-send gets its own audit
event. Unknown outcomes stay reserved for reconciliation. Never replay a
claimed file. KIS daily totals cannot prove final costs. Reserve unverified
proceeds and verify exact charges before the next ETF freeze.

Run the loopback lab with the ETF price endpoint and synthetic clock.
Use the environment above and run `pytest tests/test_four_*.py` serially
with `KIS_LAB_PORT`, `FOUR_STOCK_ROOT`, `FOUR_ETF_ROOT` and
`FOUR_CORE_PYTHON` set. Injected time and simulated charges are test-only.
The round trip does not certify live permissions, latency or order fills.

#### Preview and check stock reviews offline

In the private Exec environment, run these foreground checks between six
minutes after the KRX open (inclusive) and fifteen minutes after (exclusive).
Use the current session's pinned stock policy and Core release. The first
command asks Core to inspect the sealed watch. Give the independent reviewer
the session, strategy, symbol, `watch_digest` and `review_digest` from each
`review_required` item. Leave every `held` row out.

```bash
python scripts/check_four_stock_reviews.py
python scripts/check_four_stock_reviews.py --reviews "$STAGED_REVIEWS"
```

For the second command, use an absolute path to the reviewer's signed
`four_stock_reviews.v1` file in a private staging directory. Use mode 0600
and keep it separate from `stock/reviews.json`. The file must match the
policy's mode, account scope and session, with an unexpired same-day
`expires_at`. Follow the exact fields in `tests/test_four_stock_feed.py`.
The reviewer can select a subset. Every supplied row must be approved,
unheld and unique by strategy and symbol, with positive integer risk and
symbol caps. The command reruns inspection and checks both digests for
each row. Only the matching subset appears under `items` on `reviews_match`.

A hold exits with code 1. `closed` and `outside_slot` indicate the session
or time is ineligible. `invalid_stock_review` includes expired or unsigned
evidence. `changed_stock_review` requires a fresh comparison with the watch.
Unrecognized failures report `preflight_failed` without private details.
Both successful checks exit zero and always report
`executable=false` and `order_authorized=false`. Neither signs or installs
a file, opens the ledger, queries DART or KIS, or starts a worker. Treat
installation as a separate controlled action. The worker still revalidates
the review, funding, disclosures, limits and market evidence at runtime.

#### Missing broker acknowledgments

Keep a `manual_review_required` order and the associated unknown reservation
locked. The generic polling and retry workers must ignore it. An operator
must check the original account's daily KIS order and fill history, open
orders and holdings against the journal's KRX date, symbol, side, quantity,
limit, request time and prior fills. Preserve the raw evidence privately.
A similar trade, an empty response or a timeout is insufficient to assign
an order number. Require broker-confirmed attribution and a reviewed,
audited binding before using the native receipt reconciler. If absence of
transmission cannot be proved, retain the hold and contact the broker.
Never resubmit the old envelope or edit the ledger directly.
