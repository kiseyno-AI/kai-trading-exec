# Order-relative execution liquidity policy

The optional `order_relative_v1` policy compares the proposed BUY and existing
commitments with verified traded value. It replaces unconditional runtime
turnover floors for canonical Core-sized KRX watch buys. The default remains
`legacy`; deploying the code alone does not change trading authority.

## Scope and ownership

- Applies to automatic KIS KRX watch BUY items whose quantity policy is
  `core_sized`, when `KAI_EXEC_WATCH_BUY_LIQUIDITY_POLICY=order_relative_v1`.
- Core continues to own cumulative quantity targets and all decision prices.
  Exec evaluates the executable remainder; this policy does not resize a Core
  target or create a new agent decision.
- The runtime 100-million-KRW turnover floor, 3-billion-KRW turnover floor and
  static `very_weak` veto use the same order-relative result in this scope.
  Outside this scope, their existing behavior is retained.
- An explicit accepted legacy delegated-liquidity condition requiring
  3 billion KRW remains a contract requirement. A runtime policy change does
  not silently rewrite that condition. The reviewed 2026-12-09 14-item cohort
  had no such liquidity delegation; all 14 cost delegations remain intact.
- Existing quote provenance and freshness, trigger/chase/IOC price bounds,
  fees and reward-risk checks, market risk, account limits, reservations,
  pause and kill switch still apply.

## Calculation

All amounts are KRW. Fractions are dimensionless.

| Symbol | Meaning |
|---|---|
| `N` | Proposed remaining order quantity times its approved executable price cap |
| `C` | Verified cumulative traded value for the current KRX regular session |
| `W` | Increase in the same response's cumulative traded value over the observed recent window |
| `Fday` | Persisted actual BUY fills in the same route and symbol on this KRX session date |
| `Frecent` | Actual BUY fills since the observed recent-window start through evaluation time |
| `P` | Remaining notional reserved by other open, pending or outcome-unknown BUY orders in that route and symbol |
| `b` | Configured cumulative-traded-value fraction, initially `0.01` |
| `a` | Configured recent-traded-value fraction, initially `0.05` |

```text
day_capacity    = max(0, b * C - Fday    - P)
recent_capacity = max(0, a * W - Frecent - P)
capacity        = min(day_capacity, recent_capacity)

allow only when N > 0 and N <= capacity
```

The route scope is the verified provider/account route and symbol. Commitments
from both independent decider lanes share capacity. Their decisions remain
independent; the shared calculation accounts for their use of the same market
liquidity. Repeated IOC attempts do not receive a fresh capacity budget.

The current order's own reservation is excluded only through its exact validated
identity. Other reservations, including unknown submission outcomes, remain
counted until broker truth releases them. Final usage is reloaded under existing
account serialization before submission. Fills after the provider observation
still consume capacity; an older denominator must not create a fresh allowance.
Broker-reported partial progress and completed orders must reconcile with
persisted actual fills. This includes canceled/expired IOC orders with executed
shares. Missing or future-dated fills, including a partially filled broker-only
order, leave usage unavailable until reconciliation supplies the missing proof.
An absent submission date is not evidence of zero use; complete actual fills
prove whether an older order consumed this session's capacity. Canceled/expired
orders require verified execution progress, including explicit zero when no
shares filled. A later synchronization time does not turn an old trade into
today's execution, and a later zero cannot erase prior known positive progress.

If a denominator or usage cannot be proved, the result is `unavailable`, not an
assumed zero or permission to submit. A proven zero-flow window has zero capacity.
An early preparation check may be `pending_final`; it cannot authorize a broker
call without the recent evidence and scoped usage check.

These fractions are initial calibration candidates. This historical-window
budget is not a realized participation-of-volume execution algorithm, a market
impact model, or a demonstrated profit optimum.

## Market evidence

The KIS adapter uses the existing domestic minute-price request
`FHKST03010200` (`inquire-time-itemchartprice`). In its `output2` rows:

- `stck_bsop_date` and `stck_cntg_hour` supply provider date and observation time;
- `acml_tr_pbmn` supplies cumulative traded value.

The adapter derives `recent_turnover` from verified cumulative endpoints and
records the actual interval in `recent_window_start_at` and
`recent_window_seconds`. These are Core/Exec snapshot fields, not raw KIS fields.

The recent lookback is fixed at 600 seconds in policy v1. At the open, use only
the actually observed same-session span, with at least 60 seconds of evidence.
Do not extrapolate it to a future ten-minute amount or manufacture an opening
zero anchor. Missing or invalid anchors, duplicate/gapped timestamps, regressing
totals, non-finite values and mixed sessions leave the recent value unknown.
Preserve original provider timestamps; receipt time is not a replacement.

Live and paper evaluation clocks restart from current UTC after entering the
serialized order stage, then include subsequent monotonic elapsed time. Time
spent waiting before that stage cannot make a newly collected account snapshot
look future-dated. Logical trigger/audit times, provider timestamps and all
existing freshness limits remain unchanged; mock runs retain their supplied clock.

Use one response's `output2` sequence. `output1` summary totals can refer to a
later time than a requested historical sequence and must not be mixed into its
window. This parsing reuses the existing request and adds no per-tick REST call.

`BrokerIntradayLiquiditySnapshot` carries the optional recent fields. Its payload
also records `recent_turnover_window` status, reason, start/end, duration and
endpoint/TR provenance. Legacy callers retain their original fields and return
behavior when recent evidence is unavailable.
The persisted `liquidity_policy.window_status` and `window_reason` distinguish
missing anchors and minute-sequence gaps from genuine zero trading, allowing
operators to measure these rejections without another provider request.

## Configuration

| Environment variable | Default | Validation |
|---|---|---|
| `KAI_EXEC_WATCH_BUY_LIQUIDITY_POLICY` | `legacy` | `legacy` or `order_relative_v1` |
| `KAI_EXEC_WATCH_BUY_LIQUIDITY_DAY_FRACTION` | `0.01` | Finite, greater than zero, at most one |
| `KAI_EXEC_WATCH_BUY_LIQUIDITY_RECENT_FRACTION` | `0.05` | Finite, greater than zero, at most one |
| `KAI_EXEC_WATCH_BUY_LIQUIDITY_MAX_AGE_SECONDS` | `90` | Integer from 60 through 180 |

The last setting applies to minute liquidity evidence only. It does not change
`KAI_EXEC_MONITORING_MAX_QUOTE_AGE_SECONDS`, whose default is still 30 seconds.
Executable bid/ask fields keep their existing exchange-time checks. Selecting
the new policy does not enable live mode, automation or the autonomous runtime.

Before changing the operating mode, compare legacy and new decisions on stored
evidence, complete public monitoring/order and retry-reservation regressions,
and review the exact deployment revision. Changing the two fractions requires
new calibration evidence; a lower rejection count alone is not proof of quality.

## When it is checked

Cached prices continue to drive cheap trigger evaluation. Each eligible BUY
attempt recalculates the current executable remainder and liquidity capacity.
A blocked item can retry while its executable ask remains within its price
condition; it does not need to cross above and below the trigger again. The
existing retry cooldown defaults to five seconds.

The final broker boundary checks current evidence and scoped usage again. A
previous pass does not authorize later submission after evidence expires,
another order consumes capacity, or the remaining Core target changes. Existing
single-flight/caching and provider-request bounds apply.

For the first cash reservation in a monitoring cycle, Exec can reuse the
account snapshot just read for that same Core BUY sizing decision. It checks
the original timezone-aware observation against current UTC. Only a snapshot
up to ten seconds old can be reused. The maximum validated account
age is `KAI_EXEC_EXEC_AGENT_MAX_ACCOUNT_SNAPSHOT_AGE_SECONDS` (300 seconds
by default) and the maximum future skew is
`KAI_EXEC_MONITORING_MAX_QUOTE_FUTURE_SKEW_SECONDS` (5 seconds by default).
Missing, naive, stale or future-skewed observation times require a fresh read.
If the replacement still fails validation, or open-order coverage is incomplete
or degraded, cash reservation is blocked. The snapshot is never shared across
touches or used to skip the broker checks after each durable commit.

A retryable `live_buy_liquidity_usage_unavailable` block records the specific
cause in `final_evidence.liquidity_policy.usage_reason`. A KIS `EGW00215`
ledger rejection records `liquidity_usage_ledger_rate_limited`. Other
rate-limit errors record `liquidity_usage_account_snapshot_rate_limited`.
Unavailable snapshots, invalid observation times, incomplete order coverage,
and uncertain fills or reservations have distinct causes. Usage remains
unknown until proven. Verified capacity exhaustion continues to use
`live_buy_order_liquidity_capacity_exceeded`.

The existing final-command commit also records the allowed preparation evidence
with `validation_stage=prepared_before_final_rechecks`. Locks and all final
checks are reacquired afterward. Normal submission stores the later recheck as
`final_pre_submit`; if the process dies during the broker call, the durable
preparation record survives, clearly marked as preparation rather than proof
that the last checks or broker submission succeeded.

## Worked captured-data example and limits

The stored SIMPAC response for 2026-12-09 has:

```text
C at 10:00 = 31,339,855
C at 09:50 = 28,225,465
W          = 3,114,390
N          = 135,600
Fday = Frecent = P = 0   (illustrative zero-usage scenario)

day_capacity    = 313,398.55
recent_capacity = 155,719.50
N <= both capacities
```

This example proves the calculation on a captured window. It does not prove
that the later 10:22 touch should have executed, that every other gate passed,
or that buying would have made a profit. A five-minute window in that same
response contains only 153,520 KRW, illustrating sensitivity to lookback choice.

Direction-specific orderbook capacity is not a hard cap in this version. The
existing generic `orderbook_depth` is combined bid/ask share quantity, not KRW
and not the amount available inside an approved BUY price. Treating it as such
would overstate executable capacity. Existing spread, fresh executable quotes
and price-bound checks remain mandatory.

## Research basis

- [NYSE research on spreads, quoted-size coverage and quote volatility](https://www.nyse.com/data-insights/stock-price-trading-dynamics-and-splits)
  supports considering order size and available liquidity together rather than
  inferring execution quality from an absolute turnover threshold alone.
- [FINRA Rule 5310](https://www.finra.org/rules-guidance/rulebooks/finra-rules/5310)
  identifies relative liquidity and transaction size among execution factors.
  It is a research reference here, not a KRX regulatory requirement or a source
  for these numeric fractions.
