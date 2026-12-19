# Weekly KRX monitoring audit export

Run this offline companion to the [weekly trade review](../README.md#trade-feedback-and-weekly-review)
from the Exec root with the live KIS service environment loaded. Use an existing
private output directory and a new file for each snapshot.

```sh
.venv/bin/python scripts/export_weekly_monitor_audits.py \
  --week-start 2026-12-07 --output "$PRIVATE_WEEK_DIR/audits.json"
```

The command needs an explicit PostgreSQL `KAI_EXEC_DATABASE_URL`. It uses a
read-only transaction with 15-second statement and 1-second lock limits. It
does not contact the broker. More than 100,000 selected events fail the export.
Publication uses an owner-only file and an atomic hard link without replacement.

`weekly-monitor-audits-v1` contains `runtime_mode`, `week_start`, `rows` and
`content_sha256`. Check the SHA-256 of the remaining fields encoded as compact
sorted-key UTF-8 JSON. Select a completed Monday through Friday in Seoul.
Each row groups by plan target date (`market_date`), decision snapshot ID,
agent name, symbol, event type and allowlisted reason code. It includes a
count and the first and last observed timestamps. Join to Core using **all**
four identity fields. Require a live Core KIS stock buy with matching decision
and strategy runs, KRX exchange and market, and KRW currency. The stored venue
can be `kis` or `KRX`. Exclude events outside the plan's target day, including
later authority updates to old plans.

Each group also includes `event_times`, the sorted KST timestamps of all
selected events in that group, including retries with identical timestamps.
The list participates in the content hash. Its length equals `count` and
its endpoints equal `first_at` and `last_at`. Compare timestamps across
groups for the same decision to locate intervening blocks and recoveries.
Equal timestamps do not establish which event happened first. Older v1
exports without this list cannot prove the timing of intermediate events.
Core's existing weekly report continues to use the aggregate fields.

Only selected audit types are exported. Unknown reasons are null. A
`live_watch_buy_submission_veto` records a veto, while
`shadow_late_entry_cutoff` records observation only. Authority projections,
quantity revisions, caps and account controls can recur without a new touch.
Counts include retries. Timestamps bound the events and do not establish
continuous blocking. Missing evidence leaves the outcome unknown. Use the
separate trade review to establish orders and fills.
