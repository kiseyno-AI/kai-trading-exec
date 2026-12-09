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
