# Fresh breadth caution sizing

## Execution contract

The optional `KAI_EXEC_WATCH_BUY_LIVE_BREADTH_CAUTION_DOWNSIZE_ALLOWED=true`
setting permits live KIS `core_sized` intraday watches to use the existing market guard's
reduced allowance for `market_breadth_caution` and `market_breadth_below_normal`.
It defaults off. Keep the broader legacy downsize flag off for this policy.
It does not grant BUY authority, change score eligibility, resume trading,
run an agent, alter prices/stops, or raise a Core target.

Breadth must have the exact Core market-snapshot source, identified KOSPI/KOSDAQ
market, same-session aware provider time, no more than 360 seconds of age, and
no more than 30 seconds of future skew. Existing stricter configured freshness
and trigger-time authority checks still apply. Risk-off, missing, stale,
incomplete or untrusted breadth receives no exception. Explicit sector
rejection, Core revision/expiry checks, quote provenance, buying power,
liquidity, account risk and final cached evidence checks remain active.

The unchanged caution multiplier defaults to `0.33`; its existing notional cap
also applies. Calculate the cumulative market allowance from the current Core
target and subtract lifetime BUY fills and open BUY quantities before approving
an additional order. For target 7, the allowance is 2 whole shares; one prior
fill leaves at most one additional share. Sold shares do not replenish it.
Never round up to one share or rewrite Core's stored target.

Persist `watch_buy_core_market_regime_capped` in both the monitoring history and
`execution_plan_item_audits`, including the Core revision, committed and remaining
quantities, market source/time, multiplier and original/reduced cumulative
target. The final broker boundary reloads the current Core target and commitments,
excluding only its own unsubmitted pending intent, instead of trusting an old
audit/revision or reducing the submitted order a second time. Deterioration between monitoring
and either final boundary blocks submission. No provider request is added under
the serialized broker locks.

An absent or malformed reduced quantity blocks the order without raising a
worker error. Repeated identical cap decisions retain monitoring history but
reuse the last decision fingerprint to suppress duplicate durable audit rows.

## Optional KRX market recovery

`KAI_EXEC_WATCH_BUY_KRX_MARKET_RECOVERY_ENABLED` defaults to `false` and requires
the scoped caution flag above. Only existing live KIS `core_sized` intraday watch
BUY allowances use it. Other orders keep their current behavior. The feature
replaces only the market caution multiplier with `1.0`; it retains sector
rejection/downsize, notional caps, lifetime fills/open reservations and all
operational, authority, account, liquidity and broker gates. It cannot increase
Core's cumulative target or grant a new BUY.

Core's optional `krx_market_intraday_v1` history is validated independently:
same KOSPI/KOSDAQ index, session, source and completed-master membership hash;
finite values; strictly increasing provider timestamps; current value/change
and breadth bounds matching the selected live snapshot. Retain at most 12
observations from 1,200 seconds. Unknown, stale, missing or required-leg partial
evidence cannot prove recovery. Partial snapshots caused only by optional
FX/investor-flow omissions remain usable when index and breadth are verified.

Stock evidence uses actual bid/ask midpoints with `kis_exchange_orderbook_time`.
Both monitoring fields must have matching field timestamps/provenance. The
current quote pairs with its own market's exact index observation within 60 seconds.
At both final broker checks, the optional restoration also requires both typed
book prices to match actual bid/ask fields in the KIS domestic orderbook payload,
with the known endpoint and TR ID on the payload and each field source. Missing
proof retains the existing caution fraction; a common timestamp alone does not
establish the stock midpoint's provenance.
The final BUY evidence loader obtains that payload through the existing KIS
REST `get_live_market_context` path; validating its stored proof adds no fetch.
Monitoring quotes continue to use their explicit field timestamps/provenance.
Quotes must be no older than 60 seconds, index evidence no older than 360 seconds,
with no future timestamps for this optional restoration. Last trades and sector
returns never stand in for stock or executable-quote evidence.

The stock day return uses `quantity_policy.sizing_inputs.stock_relative_baseline`
with schema `krx_stock_relative_baseline_v1` and source
`core_frozen_decision_snapshot`. Core certifies the immediately previous KRX
calendar session and freezes its actual close, symbol, market, target date,
source date, snapshot ID and capture timestamp. Exec requires the exact accepted
`decision_snapshot_id` and `source_market_date`, current KOSPI/KOSDAQ/date,
positive close and an aware capture at/after that source session's close and
before the target open. A stale source date, missing baseline, or identity
mismatch retains the caution fraction. Old accepted policies therefore remain
usable at their existing fraction until Core supplies a certified revision.

Restore the market fraction only when all conditions hold:

- At least three distinct index observations spanning 600–1,200 seconds.
- Current index day change is nonnegative and its value exceeds the anchor.
- Current breadth lower bound exceeds anchor upper bound by at least `0.01`
  (one percentage point). Lower is `advancers/master`; upper is
  `(advancers+unobserved)/master`. This interval dominance permits bounded
  observations while preventing missing names from manufacturing improvement.
- The stock's day return `(current midpoint / certified previous close - 1) * 100`
  is positive and exceeds the current index `change_percent`, which uses the
  same previous-session-close/day-return window. The separate ten-minute trend
  confirms the index/breadth recovery. A first pullback can qualify even when
  its current price is lower than every earlier nontrigger observation.

This fixed evidence rule is a conservative heuristic, not a calibrated return
probability or a demonstrated profitability result. It chooses only the existing
caution fraction (default `0.33`) or `1.0`; it does not introduce an intermediate
tier. Risk-off is never restored. The unchanged caution notional ceiling may
still reduce quantity below Core's target.

Core's independent background snapshot refresh builds the index/breadth history.
At the actual entry trigger Exec loads its existing market/sector context once,
derives stock day return from the accepted certified close and current real book,
then reuses that context for the veto and cumulative quantity guard. Untouched
watches add no Core/provider requests or per-quote persisted state. A Core
outage therefore cannot add per-symbol HTTP timeouts ahead of protective SELL
processing through this feature. There is no stock midpoint-history cache or
stock warmup requirement; the first pullback touch can qualify immediately when
Core's history and certified baseline are already available.
Both serialized final broker checks use the current cached Core snapshot and
their existing real orderbook to recompute the allowance. Loss of recovery
evidence between monitoring and either check blocks an oversized request.

`market_regime_guardrail.krx_market_recovery` preserves the rule outcome, reason,
source, market, current quote/index times and prices, certified close/snapshot
identity, index/breadth trend anchor, observation count/window, exact stock/index
day returns and conservative breadth change.
The existing monitoring and durable cap audits retain it with the Core revision
and quantities.

## Profitability comparison

Freeze comparisons before evaluating outcomes: existing veto, and caution
multipliers `0.33`, `0.50`, `0.75`. Hold every other gate, price plan, quantity
authority, risk-off/missing-data behavior and capital constraint constant.
The larger multipliers are research candidates, not validated live defaults.

Join decision-time veto audits to the exact Core decision, effective entry
score, quantity revision and timestamped executable ask. Repeated veto events
are not independent opportunities. A paper entry before the veto cannot be
reused as the counterfactual entry; trade-touch simulations do not prove
executable asks. Use complete bid exits, actual costs/spread assumptions and
the correct strategy holding period. Preserve unfilled reservations, overlapping
holdings, cash and unidentified paths in same-capital portfolios.

Report net portfolio return, maximum drawdown, exposure, turnover, coverage,
avoided losses and missed winners, separately by strategy and market. Model
selection belongs in older dates; newly observed sessions provide forward
validation. Record all trials and sensitivity to costs and nearby thresholds.

The December 9 evidence review found 106 caution/below-normal veto events
linked to two decision snapshots. Their effective entry scores pass six even
though raw model confidence is 4.6. Available paper/first-ask entries predate
the vetoes; post-veto executable paths are missing. Those records cannot rank
the three multipliers or establish a net-profit improvement. Private replay
inputs and artifacts remain outside Git.
