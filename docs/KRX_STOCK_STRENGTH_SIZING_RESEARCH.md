# KRX market and stock strength sizing research

Reviewed 2026-12-10. This note motivates a testable sizing rule; the
[caution policy](MARKET_BREADTH_CAUTION_POLICY.md) and its implementation own the
execution contract. No cited study validates this KRX intraday rule, its
thresholds, or a 50:50 blend. A weight of `0.5` is an explicit heuristic comparison
candidate, not a win probability or profit guarantee.

## Primary-source findings and limits

- Boyd et al. frame trading as a constrained tradeoff among expected returns,
  risk, transaction costs and holding costs. They explicitly leave forecast
  generation outside their contribution. This supports separating sizing from
  signal validity; an allocation framework cannot establish predictive quality.
  [Multi-Period Trading via Convex Optimization](https://web.stanford.edu/~boyd/papers/cvx_portfolio.html).
- MOSEK models fixed and variable transaction costs and a buy-in threshold:
  trading either stays at zero or satisfies lower and upper bounds. This motivates
  assessing minimum useful trade size together with costs and available capacity.
  It does not justify rounding an infeasible allocation upward.
  [Portfolio Optimization Cookbook, transaction costs and buy-in threshold](https://docs.mosek.com/portfolio-cookbook/transaction.html#buy-in-threshold).
- Moreira and Muir report gains from reducing factor-portfolio risk when
  volatility is high. Volatility-managed factor results motivate testing
  state-dependent exposure; they do not show that breadth or an individual
  stock's intraday strength predicts the same benefit.
  [Volatility Managed Portfolios, NBER 22208](https://www.nber.org/papers/w22208).
- Daniel and Moskowitz document momentum crashes associated with prior market
  declines, high volatility and market rebounds. Their momentum-portfolio
  findings caution against assuming apparent strength is safe across regimes.
  Monthly momentum evidence does not validate a KRX intraday entry or equal
  market/stock weighting.
  [Momentum Crashes, NBER 20439](https://www.nber.org/papers/w20439).

## Interpretation and execution boundaries

Breadth measures the share of eligible securities advancing; stock day return
measures a price change from a previous close. Both may be expressed as
percentages, but their denominators and meanings differ. Do not average their raw
values. The optional rule maps each into an explicitly defined, bounded risk
allowance on a common `0..1` scale before applying equal weights. This is a sizing
scale, not a calibrated confidence scale. The
[policy contract](MARKET_BREADTH_CAUTION_POLICY.md#optional-krx-stock-strength-allowance)
defines the default-off implementation's separate signal/short-term windows,
volatility normalization, threshold and capped blend; these choices still
require evaluation. Correlated breadth, index
returns and relative stock strength can count the same market move repeatedly;
measure their dependence and test each leg separately.

Retain existing authority, risk-off, sector, freshness, provenance, account,
liquidity, notional and Core cumulative-target constraints. Missing or invalid
evidence cannot create additional allowance. Compare stock and index returns
over matching windows using certified baseline identity and current executable
quote evidence. Subtract lifetime BUY fills and open reservations; sold shares
do not replenish allowance. Quantity is zero or a whole-share amount meeting the
minimum within every cap. An infeasible minimum means zero, never a forced share.

## Testable hypotheses

Compare the existing policy, a market-only candidate, a stock-only candidate and
the proposed 50:50 blend on the same dates and eligible opportunities. Freeze
mappings before held-out evaluation; record every trial and threshold/cost
sensitivity. Test whether stock evidence adds net return or reduces missed
winners without unacceptable drawdown, turnover or exposure.

Use decision-time inputs only, timestamped executable entry/exit evidence,
spreads, fees, slippage and shared-capital reservations. Report coverage and
unidentified paths instead of dropping missing outcomes. Preserve each strategy's
independent holding horizon and exit rules. Hypothetical counterfactual outcomes
are research results, never evidence of actual execution. No private account
data, candidate symbols or account amounts belong in this note.

## KIS daily index history reference

KIS's [official request sample](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/inquire_daily_indexchartprice/inquire_daily_indexchartprice.py)
uses `/uapi/domestic-stock/v1/quotations/inquire-daily-indexchartprice` with
`FHKUP03500100` and five query parameters: `FID_COND_MRKT_DIV_CODE=U`,
`FID_INPUT_ISCD`, `FID_INPUT_DATE_1`, `FID_INPUT_DATE_2` and
`FID_PERIOD_DIV_CODE=D`; dates use `YYYYMMDD`. Its
[official backtester implementation](https://github.com/koreainvestment/open-trading-api/blob/main/backtester/kis_backtest/providers/kis/data.py#L438-L528)
performs a GET, identifies KOSPI as `0001` and KOSDAQ as `1001`, and reads
`output2[].stck_bsop_date` as the business date and `bstp_nmix_prpr` as that
daily bar's close. It parses the index value directly as a float in index points,
without a `100` scaling adjustment. This is sample-code evidence, not a live
payload verification. A bounded pre-open request should retain completed rows
only through the certified source session and require the exact evaluation
horizon; insufficient or malformed history cannot authorize extra sizing.
