# Trading Runtime Control and Monitoring State Specification

This document is the normative operating contract for automated entry,
monitoring, protective exit, and Core-to-Exec handoff recovery. A status name is
an execution state, not an independent permission flag. Permission is evaluated
again at the final broker boundary.

## Safety-control precedence

The effective order-admission decision is evaluated in this order:

1. The process-local shutdown fence rejects new broker calls while a process is
   draining. It is not persisted.
2. The kill switch rejects every automated broker submission.
3. For a new or increasing buy, operator pause, account drawdown, session,
   quote, sizing, exposure and capital gates apply. Proven Core-v4 live KRX
   buys use accepted exact-scope Core market authority; other live KRX buys
   retain hourly risk-off and hourly freshness gates.
4. A sell must still prove an owned position and a risk-reducing quantity. Entry
   pause, hourly buy risk-off, and account drawdown do not block that exit.

`automation_enabled` is a derived compatibility field:

```text
not paused and not kill_switch_enabled
```

It is not persisted and it is not itself an admission authority.

| Control | New/increasing buy | Monitoring | Risk-reducing sell | Release rule |
| --- | --- | --- | --- | --- |
| Bootstrap pause | Blocked | Active | Active | Explicit operator resume after readiness review |
| Operator pause | Blocked | Active | Active | Explicit operator resume |
| Kill switch | Blocked | Active | Blocked | Compare-and-swap reset using the current kill-switch event ID; runtime remains paused until explicit resume |
| Hourly KRX risk-off | Blocked for legacy live KRX new/increasing buys; does not apply to proven Core-v4 buys | Active; candidates and trigger geometry are preserved | Active | Configured distinct healthy observations, observation interval, and cooldown within one KRX session; a risk-off whose latest risk is from an earlier KRX session is released by the first validated healthy observation of the current session |
| Core buy-authority fence | Per listing market within the bound live KIS/KRX scope, route-wide for legacy observations | Active | Active | A fresh allow requires advancing provider time or changed bound breadth with a later trusted evaluation after a trusted block. Projection must complete before ACK release. |
| Account-drawdown latch | Blocked for the exact account/currency lane | Active | Active | Cooldown plus distinct healthy account snapshots; release requires a fresh candidate and never revives the rejected order |
| Process shutdown fence | Blocked in the draining process | Draining | No new submission | New process generation after startup; no durable pause is written |

A due live-KRX buy job is checked against pause and its applicable current
market authority (Core-v4 scoped authority or the legacy hourly fence) before claim, calendar lookup,
authentication, quote lookup, account lookup, or broker-order creation. Its
attempt counter and durable job/item state remain unchanged. A due sell retry
in the same batch is still claimable. Pause release is an explicit resume;
hourly risk-off schedules its next check at the calculated recovery deadline
instead of spinning on a past-due buy job.

For proven Core-v4 buys, Exec's numeric market `risk_off` posture is a sizing
advisory; the accepted Core observation owns market admission. Size/notional,
whole-share, zero-quantity, stock-strength, sector, account, quote and order
guards remain active. With `observed_only_per_market_v1`, the latest completed
ACK must include the item's unambiguous listing in `allowed_markets`, even
when the aggregate fence is active. Only that market's newer cached timestamp
or changed bound counts at the same timestamp can supersede its evidence.
Legacy observations still compare both markets.
Next-open jobs and final checks size against the cumulative
Core target minus fills/open commitments, preserving the chosen subset without
reducing it twice. An exhausted market allowance remains retryable.
The final serialized broker boundary rechecks authority with fresh wall-clock
time before and after acquiring its lock. A legacy hourly latch stays factual
in `/runtime/safety` with `applies_to_core_v4=false`; its generic compatibility
BUY boolean is not Core admission or runtime readiness.

A startup recovery may clear only the exact historical pause written by the
retired `lifespan_shutdown` path and only when its linked applied event, actor,
source, reason, and state all match. It never clears an operator pause or kill
switch.

## Buy lifecycle

| Situation | Required state | Eligible worker | Next state or outcome |
| --- | --- | --- | --- |
| Core delegates pre-monitor sizing with `exec_agent_sized` | `watch_sizing_pending` | Watch-sizing worker only | Verified approval becomes a fixed-share policy and active monitoring (or one scheduled next-open job); transient failure stays sizing-pending; terminal rejection stays terminal |
| Legacy Core delegates trigger-time BUY sizing with `trigger_time_exec_agent_sized` | Legacy active or agent-terminal watch state | Quote monitor recovery | Remove retired BUY-agent authority, preserve deterministic budget caps, and return the candidate to price-line monitoring; no new BUY trigger calls an agent |
| Fixed quantity and valid trigger geometry | `watch_monitoring_pending` or `watch_monitoring_active` | Quote monitor | Trigger state, final safety checks, then broker submission |
| Quote/trigger reached while a dynamic buy gate is active | `watch_buy_triggered_blocked` or a retry-pending job state | Monitor/recovery worker | Preserve the candidate and retry only after the owning gate's release rule; final broker boundary rechecks every gate |
| Hourly KRX risk-off starts during pre-monitor sizing or monitoring | Existing sizing/monitoring/job state is preserved | Existing owner | Keep observing; block only BUY submission until confirmed recovery, then re-evaluate every current gate |
| Watch is submitted, rejected, expired, cancelled, or superseded | Terminal state | None | Excluded from monitored liveness and duplicate-watch preservation |

The pre-monitor policy wins if legacy `type` and `kind` aliases conflict. A
payload containing `exec_agent_sized` anywhere cannot be interpreted as fixed
shares merely because another alias says `shares` or contains a quantity.

`watch_sizing_pending` is intentionally excluded from quote monitoring. It is
still a live entry intent for duplicate suppression and for preserving future
target/stop templates while the entry has not yet been sized.

## Sell lifecycle

The runtime reports a sell as actively monitored only in an explicit live
target, stop, or max-holding status:

- `<intent>_monitoring`
- `<intent>_triggered_blocked`
- `<intent>_triggered_pending_dispatch`
- `triggered_pending_agent`, `agent_delay`, or
  `agent_approved_pending_submit`

Filled, expired, superseded, cancelled, and other terminal target/stop rows are
not monitored. A sell order still requires fresh position truth, a positive
sellable quantity, the correct account/route, session and quote validity, and a
final broker-boundary check. The kill switch blocks it; an entry pause or
buy-only risk fence does not.

The three agent-active states (`triggered_pending_agent`, `agent_delay`, and
`agent_approved_pending_submit`) are protective-exit states only. They follow
the same expiry rules for target and max-holding sells. A deterministic
emergency stop bypasses the agent. Fresh
agent-active rows count as protective coverage and are never cloned or rearmed;
expired rows return to monitoring for a fresh decision. Older-plan live sell
rows remain in held-position reconciliation, including triggered-blocked,
pending-dispatch, and agent-active states. `revoked`, `contract_quarantined`,
`core_activation_pending`, and `cancelled` rows cannot be selected as active
siblings or mutated back into service.

`unpriced_overseas_holding` remains a critical manual-review latch: the runtime
does not manufacture a stop, route, or price for it. Runtime status groups the
manual-review reason by symbol and states specifically that a usable positive
broker price is unavailable. A separately reported fresh broker-account
snapshot does not clear the latch; only the reconciliation recovery evidence
defined by the API contract can make the position monitoring-eligible again.
This latch is symbol-scoped. Its actionable alert reports
`runtime_impact.scope=listed_symbols_only`, does not block global runtime resume,
and does not itself block unrelated KRX new buys. Separate route, account,
quote, session, and risk gates remain authoritative. A deployment must use the
durable `safety.paused` and `safety.kill_switch_enabled` controls for global
admission; it must not promote this position alert into a route-wide pause.

## Core-to-Exec handoff and recovery

| Case | Durable interpretation | Recovery action |
| --- | --- | --- |
| Plan POST succeeds | Exec acceptance is stored by exact plan/revision/item identity | Send Core activation contract |
| Plan POST times out or returns an ambiguous 5xx | Outcome is unknown, not rejected | Read back and/or replay the exact fingerprint; do not manufacture a new revision |
| Exec accepted the plan but activation times out or returns an ambiguous 5xx | Accepted authority remains `core_activation_pending` | Rebuild and replay the exact persisted activation contract; do not revoke merely because activation transport is uncertain |
| A newer Core revision wins | Older unsubmitted authority is superseded | Reconcile to the newer generation; do not map the conflict to market-evidence revocation |
| Market authority explicitly requires revocation | Revocation remains row-bound and pending until exact ACK | Replay the exact request; known fail-closed manual-review reasons terminate as manual review only when the response preserves the exact execution-plan and item identity, while arbitrary reason or identity mismatches remain pending |
| Broker commit or exposure may already exist | Revocation cannot prove a safe rollback | Preserve exposure evidence and require manual review; never silently reactivate or delete authority |

Wire and persistence budgets are enforced before transmission:

| Payload | Maximum serialized size |
| --- | ---: |
| Complete execution-plan dispatch | 2 MiB |
| Entry item risk context | 32 KiB |
| Exit item risk context | 8 KiB |
| Decider handoff context | 12 KiB |
| Stored signal-decider submission lifecycle record | 24 KiB |

Compaction must preserve active dispatch identity, destination binding,
activation replay material, dispatch reconciliation, pending revocation
identity, and delegated-gate evidence. Optional narrative/debug context is
discarded before any recovery-critical field.

## Operator case matrix

| Observed case | Expected new buy | Expected sell | Expected recovery evidence |
| --- | --- | --- | --- |
| Normal session, fresh evidence, resumed runtime | Eligible after all final checks | Eligible when risk-reducing | Accepted plan, active monitor/job, broker ACK |
| Service restart after a normal stop | Preserve prior operator state | Preserve prior operator state | No new durable shutdown pause |
| Legacy shutdown pause from the retired implementation | Initially paused, then exact auto-repair only | Active after startup | Linked legacy event plus `legacy_shutdown_pause_recovery` event |
| Operator pause | Blocked | Eligible when risk-reducing | Pause event remains current until explicit resume |
| Kill switch | Blocked | Blocked | Current kill event ID; reset event leaves pause in force |
| Due BUY and SELL retry coexist during pause/risk-off | BUY remains unclaimed with no provider I/O | SELL remains dispatchable | Per-side result plus unchanged BUY attempts/lock/state |
| Missing sizing quantity | Blocked before quote monitoring | Unaffected | `watch_sizing_pending` and retry/audit evidence |
| Fresh protective-exit agent pending/delay/approved state | BUY does not use this state | No duplicate agent call or order for a non-emergency exit | Original state and decision/claim timestamp retained |
| Expired protective-exit agent pending/delay/approved state | BUY does not use this state | Fresh exit-agent decision, except deterministic stop bypass | Recovery event records prior state and exact expiry reason |
| Stale/unavailable market authority | Blocked | Eligible when risk-reducing | Active buy fence and observation/recovery counters |
| Ambiguous activation response | Blocked from activation, not revoked | Existing exits unaffected | Exact pending activation proof and replay summaries |
| Terminal watch row | Not monitored or revived | Existing independent position exits only | Terminal status retained |
| Flat position with no live entry intent | No entry effect | Stale sell monitors expire | Fresh flat-position truth and sell-monitor audit |

Any release clears only its own fence. Every other independent gate is evaluated
again, and no release event by itself authorizes a broker order.
