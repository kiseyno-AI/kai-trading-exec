# Fresh breadth caution sizing

## Execution contract

Proven Core-v4 live KIS/KRX BUY admission follows the accepted exact-scope Core
observation. Under `observed_only_per_market_v1`, the latest completed ACK
must allow the item's listing market. Its own index and observed breadth
drive sizing. Stock strength cannot override a market block.
For those entries, Exec's breadth classes are sizing advice.
`risk_off` retains its existing `0.15` factor and notional cap, while caution
retains `0.33`. Every reduced allowance still floors to whole shares and
subtracts lifetime fills and open commitments; zero quantity blocks. The
legacy hourly latch and Exec's numeric `risk_off` classification cannot
independently veto a current Core allow. Fresh index/breadth proof, per-market
Core supersession checks, sector rejection, account risk and final broker
validation remain required. No stock-strength promotion applies to risk-off.

The optional `KAI_EXEC_WATCH_BUY_LIVE_BREADTH_CAUTION_DOWNSIZE_ALLOWED=true`
setting permits live KIS `core_sized` intraday watches to use the existing market guard's
reduced allowance for `market_breadth_caution` and `market_breadth_below_normal`.
It defaults off and governs legacy entries; proven Core-v4 entries use their
applicable market sizing allowance regardless of that legacy opt-in. Keep the
broader legacy downsize flag off for this policy.
It does not grant BUY authority, change score eligibility, resume trading,
run an agent, alter prices/stops, or raise a Core target.

Breadth must have the exact Core market-snapshot source, identified KOSPI/KOSDAQ
market, same-session aware provider time, no more than 360 seconds of age, and
no more than 30 seconds of future skew. Existing stricter configured freshness
and trigger-time authority checks still apply. Missing, stale, incomplete or
untrusted breadth receives no exception. Legacy risk-off keeps its existing
veto; Core-managed risk-off uses the reduced allowance above. Explicit sector
rejection, Core revision/expiry checks, quote provenance, buying power,
liquidity, account risk and final cached evidence checks remain active.

The unchanged caution multiplier defaults to `0.33`; its existing notional cap
also applies. Calculate the cumulative market allowance from the current Core
target and subtract lifetime BUY fills and open BUY quantities before approving
an additional order. For target 7, the allowance is 2 whole shares; one prior
fill leaves at most one additional share. Sold shares do not replenish it.
Only the optional first-share policy below may round up. Core's stored target stays unchanged.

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

This section applies only while `KAI_EXEC_WATCH_BUY_KRX_STOCK_STRENGTH_ENABLED`
is `false`. Enabling the [stock-strength allowance](#optional-krx-stock-strength-allowance)
supersedes this full-restoration branch in its scope, including when both flags
are enabled. Unavailable stock-strength evidence never falls back to this rule.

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
and breadth matching the selected live snapshot. History requires
`risk_count_basis="observed_only"`. Each sample preserves both v1 fields as
`up_ratio_upper=up_ratio=advancers/observed_symbol_count`. Retain at most 12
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
- The observed advancing share rises by at least `0.01` (one percentage point)
  from the anchor to the current observation. Each sample excludes unknown
  members from its numerator and denominator.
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
day returns and observed breadth change.
The existing monitoring and durable cap audits retain it with the Core revision
and quantities.

## Optional KRX stock-strength allowance

`KAI_EXEC_WATCH_BUY_KRX_STOCK_STRENGTH_ENABLED` defaults to `false` and requires
the scoped breadth-caution setting. It affects only existing live KIS
`core_sized` KRX intraday BUY watches in `market_breadth_caution` or
`market_breadth_below_normal`. It supersedes the optional full market-recovery
branch above when enabled. Normal, risk-off and unavailable-market paths retain
their existing behavior. It cannot grant BUY authority, change entry scores or
prices, or raise Core's target. All authority, sector, account, liquidity,
notional, pause/kill and final broker checks remain active.

| Setting | Default | Meaning |
| --- | --- | --- |
| `KAI_EXEC_WATCH_BUY_KRX_STOCK_STRENGTH_ENABLED` | `false` | Enable this scoped allowance rule. |
| `KAI_EXEC_WATCH_BUY_KRX_STOCK_STRENGTH_MARKET_WEIGHT` | `0.50` | Market share of the allowance blend; stock receives the remainder. |
| `KAI_EXEC_WATCH_BUY_KRX_STOCK_STRENGTH_MINIMUM_Z` | `0.50` | Minimum required value of every normalized stock measure. |
| `KAI_EXEC_WATCH_BUY_KRX_STOCK_STRENGTH_VOLATILITY_FLOOR` | `0.01` | Minimum daily stock and active-return standard deviation, in decimal-return units. |

### Evidence and independent horizons

Core optionally attaches `quantity_policy.sizing_inputs.krx_stock_strength`,
schema `krx_stock_strength_history_v1`, with 21 aligned completed KRX-session
stock/index closes. These are original-price KIS histories bound to the exact
symbol, KOSPI/KOSDAQ market, target/source sessions, accepted decision snapshot
and decision role. Core also certifies target open/close and previous-session
close timestamps. Capture must be aware, at or after that previous close and
before the actual target open. Late-open sessions never infer a 09:00 start.
Invalid identities, hashes, nonfinite values,
ambiguous corporate actions or mismatched price bases cannot promote allowance.
Existing global market/session freshness gates remain authoritative. This rule
does not extend their normal 15:30 cutoff on a special late-close session;
local extended-session calculation tests do not establish that full runtime path.
The [API metadata contract](API.md#optional-krx-stock-strength-metadata) defines
the packet; the hash binds the history and is not independent trading authority.

The 21 aligned closes produce 20 simple daily returns. Compute sample standard
deviations for stock returns and active returns (stock minus same-market index),
each floored at `0.01` by default. Current price is a verified bid/ask midpoint;
current index evidence must match the market/session, freshness and provenance
checks above. Breadth percentages and stock price returns have different meanings
and are never averaged raw.

- `signal-decider`: absolute and stock-minus-index returns run from the `T-5`
  close to the current midpoint/index. Divide them by the corresponding daily
  standard deviation times `sqrt(5)`. The stock trend is current midpoint divided
  by the preceding 20-session stock-close average, minus one, normalized by stock
  standard deviation times `sqrt(20)`. A negative current day does not by itself
  defeat qualified historical strength.
- `short-term-decider`: absolute and stock-minus-index day returns use the
  immediately previous session's closes. Require at least 30 elapsed regular
  session minutes and normalize by the corresponding daily standard deviation
  times `sqrt(elapsed_minutes / session_minutes)`. Session minutes come from
  Core's certified open/close (normally 390). The stock trend compares the current
  midpoint with a verified stock observation 600–900 seconds earlier, normalized
  by stock standard deviation times `sqrt(10 / session_minutes)`. At least three
  same-session observations, including the current verified book once, must
  support the window, with no gap above 300 seconds. Index improvement cannot substitute
  for this stock trend.

### Allowance and whole-share limits

Let `c` be the existing caution allowance (default `0.33`). Market allowance
`M=c`, becoming `1` only for the existing verified market-only recovery:
at least three index observations spanning 600–1,200 seconds, nonnegative index
day return, index improvement and observed breadth improvement of at
least `0.01`. This component does not require enabling the older recovery flag.

Stock qualifies only when all three normalized measures meet `minimum_z`.
Then `S=min(1, z_absolute, z_relative, z_trend)`. By default, with market weight `w`, compute
`A=max(c, min(1, w*M + (1-w)*S))`. The default weights are 50:50. These values
describe strength and exposure allowance; they are not calibrated probabilities.
Missing, stale, invalid, warming or unqualified stock evidence keeps `A=c`,
even if the older full-restoration flag is also enabled. A strong market cannot
compensate for an unqualified stock.

For weak market `M=0.33` and maximum qualified stock `S=1`, `A=0.665`.
The cumulative allowance is `floor(current_Core_target * A)`, further limited
by existing sector/notional caps. A target of two permits at most one share;
a target of one permits zero by default. Subtract lifetime BUY fills and open BUY
reservations before approving an additional order. Sold shares never replenish
this quota. Do not apply the multiplier again to
an already reduced order quantity. Both final broker checks recompute from the
latest policy, commitments, fresh market context and actual verified book;
deteriorating evidence blocks an oversized request.

### Weighted sector and stock strength

`KAI_EXEC_WATCH_BUY_KRX_WEIGHTED_STRENGTH_ENABLED` defaults to `false`.
Enable it together with live breadth caution and stock strength for accepted
Core v4 live KIS intraday KRX watches. It replaces the two-way blend during
fresh caution or below-normal breadth, and can reduce the penalty for an
otherwise weak sector in a normal market. A normal market with a clear
sector keeps the original quantity. Risk-off, stale or missing breadth and
explicit sector rejection retain their existing rules.

A stock must still qualify under its own strategy. Short-term qualification
requires its existing intraday trend. For a qualified stock, use
`A = 0.40 M + 0.20 B + 0.20 H + 0.20 D`. These fixed weights supersede the
legacy market-weight setting only in this policy. The market allowance is
one component. The final fraction can be smaller than the base caution
multiplier. Incomplete evidence never triggers the older recovery fallback.

| Component | Value |
| --- | --- |
| Market M | Existing caution or recovery allowance. Normal markets use 1. |
| Sector B | 1 for a clear sector or the configured weak-sector fraction (default 0.33) for ordinary weakness. |
| Medium horizon H | Minimum of the normalized five-session absolute and relative returns and twenty-session trend, clipped to [0, 1] for both strategies. |
| Today D | 1 when the verified midpoint has gained since the prior close and outperformed its own index today. Otherwise 0. |

A weak sector contributes once. The sector notional ceiling still applies.
If the projection is stale, incomplete, mismatched or untrusted, if exposure is
unknown or crowded, or if the stock fails to qualify, retain the ordinary
market and sector restrictions without a weighted promotion. A zero sector
multiplier remains zero. Only the existing verified quote and history inputs
are used. Each broker check recomputes the weights and current allowance.

For example, `M=B=0.33` and `H=1` give 0.598 when the stock leads today and
0.398 otherwise. With `M=1`, `B=0.33`, `H=1`, `D=0`, the allowance is 0.666.
A negative day has zero contribution and can still leave a positive allowance.
These are sizing heuristics. Audit details in `krx_stock_strength` include
the four weights, allowances, combined value, applied fraction and source
observations. Disable the switch to revert to the previous blend and sector cap.

### Optional first share

`KAI_EXEC_WATCH_BUY_KRX_ONE_SHARE_ENABLED` defaults to `false`. For a live KIS
Core v4 intraday watch with stock strength enabled, a qualified stock in
fresh caution, below-normal breadth or an eligible weighted sector reduction
can receive one cumulative share when
the unrounded allowance is at least 0.5 and below 1. This rounding threshold
is an operating choice. It has no demonstrated return advantage. The market
notional cap must cover a full share. A missing, stale or crowded sector,
incomplete authority, prior fills or outstanding orders on that entry disable
rounding. A weak sector permits rounding only under the verified weighted
policy above. The positive Core target, other live gates and price rules still apply.

Core sizing v2 includes this plan in the batch reservation. Deduct other
plans' additional risk from the smaller of the verified account and allocation
headroom. Check the plan reservation against its entire target. Require the
larger of Core risk distance and price minus the applicable stop, plus costs,
to fit both the per-share reservation and strategy risk limit. Use the
validated revised stop for rebound entries. Monitoring compares the gross
orderable balance to the cost of one share. This provisional allowance cannot
authorize submission. Both final checks use current commitments and verify
net cash after broker and unmatched local reservations,
excluding only the candidate. The guardrail records the decision, pre-round
amount and verified risk in `krx_one_share`. Disable the switch to restore
rounding down. No earlier trigger is replayed.

When the stock policy is active, normal reads can refresh Core's cached
snapshot after 15 seconds if an index is missing or the exchange observation
is over 60 seconds old. A timeout can retain only the identified, current
market within the original cache expiry and 60-second observation window.
Final checks read the cache without fetching. An unknown market cannot inherit
the surviving market on a timeout.

### Collection, restart and audit behavior

Core's optional pre-open collection is bounded and reuses shared index history.
It does not rerun a daily pipeline or an agent. Missing evidence does not block
the original policy's dispatch. Existing bounded quantity refresh can publish
an evidence revision while preserving immutable prices and target authority.
No history fetch or LLM call runs at the entry trigger or final broker fences.

Exec records existing verified quote/trade arrivals in a bounded in-memory cache
(up to 256 symbol/day keys, 64 samples per key, a 20-minute window and roughly
30-second sampling). Untouched BUY watches add no HTTP request or per-tick disk
write. After restart, short-term evidence must warm again and keeps the base
caution fraction until qualified; the signal horizon needs no intraday stock
warmup. The stock cache supplies observations, never authority.

`market_regime_guardrail.krx_stock_strength` records normalized measures,
volatilities, component/combined allowances, outcome/reason, source identities,
timestamps and the history hash. Monitoring history and durable cap audits
retain this compact evidence with the Core revision and quantities; they do not
copy all 21 historical series values into every audit. The policy packet remains
the historical input. See [the research note](KRX_STOCK_STRENGTH_SIZING_RESEARCH.md)
for primary sources and comparison hypotheses. This rule remains a heuristic
with no demonstrated net-profit improvement.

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
