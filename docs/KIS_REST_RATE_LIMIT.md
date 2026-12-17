# Shared KIS REST request budget

Core and Exec use one same-host request budget per KIS application key and
environment. Separate clients, event loops, processes, order requests, hash-key
requests, authentication requests and GET retries enter the same budget at the
actual HTTP transport. Existing caller pacing remains in addition to this gate.

All domestic trading GETs under `/uapi/domestic-stock/v1/trading/` also share a
1.1-second minimum between ledger admissions across Core and Exec. This
adds a 100ms transport margin to the original one-second floor. The
broker can reject a balance request with `EGW00215` even when the generic
REST budget has capacity. This floor is an internal precaution. The ledger
timestamp and the general grant are checked and written under the same lock.
Only a domestic balance or open-orders GET with an unambiguous HTTP 500
`EGW00215`, no Retry-After header, a configured GET retry and the shared
limiter can retry that rejection. The single recheck uses the remaining
original budget. Without a shared limiter this retry is disabled.
If the rejection itself took at least 1.1 seconds on the wire, Exec uses
spare time within that budget for backoff while preserving the normal HTTP
timeout when possible. The retry must reacquire the shared lease. Metrics
separate admission wait, HTTP latency and the result of the single retry.

New domestic stock buys omit the optional KIS hashkey and its separate
HTTP request. The [official KIS client](https://github.com/koreainvestment/open-trading-api/blob/main/examples_user/kis_auth.py#L268-L269)
documents the option and [sends POST requests directly](https://github.com/koreainvestment/open-trading-api/blob/main/examples_user/kis_auth.py#L427-L429).
Domestic sells, cancellation and overseas orders still honor `KIS_USE_HASHKEY`.

Live KRX Core quantity watches skip buy account and liquidity reads while
the current ask is at or below the linked stop. A temporary account read
failure before submission also retains the watch. Exec records a
`submission_blocked` event with `broker_call_started=false` for a fenced
local order intent. This attempt reserves no capital.
A later qualifying quote must be newer than the recorded cutoff. It must
pass the current price, account, quantity, market and execution checks again.
The same plan, account scope, quantity revision and monitoring key apply.
Existing loss latches, actual rejections and uncertain cash order submissions
retain their original handling. There is no automatic POST replay.

Quotes, token calls and order POSTs preserve the ledger timestamp without
waiting on it. Pagination and read retries must obtain fresh grants.

The optional checksummed `ledger_valid_until_ns` field uses the same boot
clock as the other timestamps. During a coordinated upgrade a legacy record
counts as a possible recent ledger read. Upgrade both writers together, as
older writers cannot preserve or enforce the extra interval. A rollback to
either older writer removes the ledger protection. Keep the file in place
through upgrade and rollback.

The internal default ceilings are **10 admissions/second for real** and
**1 admission/second for demo**. These conservative limits are our policy,
not a claim about the provider's maximum allowance. The official
[KIS sample](https://github.com/koreainvestment/open-trading-api/blob/main/examples_user/kis_auth.py)
uses 0.05/0.5-second sleeps, while independent reports cite revised 18/1 limits
in the [provider's 2026-04-20 notice](https://apiportal.koreainvestment.com/community/10000000-0000-0011-0000-000000000001/post/d0d1a83f-6f8d-4437-9700-6d26702fd989).
That notice could not be retrieved directly during implementation (HTTP 403);
the implementation does not rely on the larger sample allowance. Accounts with
a lower provider-specific allowance need correspondingly stricter settings.

Use the same private directory and matching policy in both services:

| Core setting | Exec setting | Default |
| --- | --- | --- |
| `KIS_TOKEN_CACHE_DIRECTORY` | `KAI_EXEC_KIS_TOKEN_CACHE_DIRECTORY` | `~/.cache/kai-trading/kis-oauth-tokens` |
| `KIS_SHARED_REST_REAL_INTERVAL_SECONDS` | `KAI_EXEC_KIS_SHARED_REST_REAL_INTERVAL_SECONDS` | `0.1` |
| `KIS_SHARED_REST_DEMO_INTERVAL_SECONDS` | `KAI_EXEC_KIS_SHARED_REST_DEMO_INTERVAL_SECONDS` | `1.0` |

Values can make the budget stricter. Zero caller pacing cannot disable the
shared floor. The limiter's filename hashes the environment and application
key; secret rotation does not create a second budget. Its lock/state file is
separate from the token-issuance lock. No key, secret, token or account identifier
is written into its state. The module is intentionally identical to Core's
`app/brokers/kis/request_rate_limit.py`; update both copies together.

The directory must be owned by the service user with mode `0700`, its state file
must be a private regular file with mode `0600`, and symlink components and
hard-linked state are rejected like the existing token cache. A failed read,
write, lock or validation sends no request. An occupied lock is rechecked
without reserving future capacity. Each waiter rechecks actual monotonic time,
so cancelled or late wakeups do not accumulate a burst. Admission carries a
10ms immutable send window; followers wait the full configured interval after
that window. Slow durable writes or delayed async delivery must obtain a fresh
window instead of sending against an old timestamp. After three expired durable writes the
waiter releases both locks and may re-enter admission once, using the same
deadline and the last persisted interval. A second batch of expired grants,
a failed write, invalid state or an exhausted deadline sends nothing.
This check occurs before any HTTP dispatch. An existing empty/truncated state cannot reset
the budget; directory locking serializes first initialization. A failed first
initializer may discard only its own never-written empty inode while holding
both initialization and file locks; pre-existing or written state is preserved.
A changed operating-system
boot identity starts one quiet interval instead of trusting persisted monotonic
timestamps from the previous boot.

The guarantee is cooperative HTTP admission at the clients' final pre-send
checks. Operating-system suspension after that check can delay the actual
HTTP syscall or network arrival; there is no hard real-time arrival SLA.
The conservative internal ceilings leave provider headroom and do not justify
bypassing the deadline or admission checks.

Exec normally supplies each HTTP request's timeout to the shared gate.
Domestic ledger GETs allow at least five seconds for admission so Core's
balance, asset, and buying-power reads can complete alongside reconciliation.
The HTTP timeout is unchanged. Core allows ten seconds for admission by
default. Waiters compete for available grants without FIFO guarantees.
Contention, a future eligible slot, expired grants and storage work all consume
that same admission deadline. Sleeps stop at the remaining budget. Deadline
exhaustion sends no HTTP request and is a retryable rate-limit failure (Exec
`503`, `rate_limit`). Core cancellation continues to drain an already-running
cache operation before releasing its resources. An operating-system storage
call cannot be forcibly preempted, but a result returned after the deadline is
never usable for sending. Admission waiting and the subsequent network timeout
are distinct budgets.

## Corrupted-state policy and recovery

Corruption, unsafe permissions or an unreadable budget block **all KIS REST
calls**, including cancellation, modification, reconciliation and token refresh.
There is no exception for protective orders. The limiter itself changes no order
state and never declares an existing order cancelled or filled; the normal
runtime may record a retryable failure. Orders already accepted by the broker
remain live and may fill while REST access is unavailable. REST uncertainty must
not be treated as confirmation of an order outcome.

Recovery is a coordinated maintenance operation, never an automatic reset:

1. Pause automation and quiesce **both Core and Exec**, plus every other process
   sharing the application key. Drain in-flight HTTP and cache work. Do not
   rename a lock file while a writer can still hold its original inode.
2. Preserve a private forensic copy of the affected `.rest-rate.lock` file and
   quarantine only that rate-state file. Verify the configured cache location,
   ownership and `0700`/`0600` permissions without following symlinks. Preserve
   OAuth token and issuance-lock files. If all participating writers cannot be
   accounted for, leave admission closed.
3. After the last writer/request has drained, keep a quiet interval of at least
   **one second and the longest configured shared admission interval plus 10ms**,
   whichever is longer. Use the known service configuration, not corrupted state,
   to determine that interval.
4. Restart both services with the same directory and rate policy while automation
   remains paused. Verify healthy admission and reconcile existing orders with
   broker truth before restoring the previously authorized automation state.

Do not delete/reset rate state during normal operation, bypass the limiter for
cancel/reconciliation, or introduce an alternative order path to recover it.

This protects cooperating processes on one machine using the same directory.
Separate machines or unrelated programs using the same application key need a
shared deployment-level budget; they cannot be counted by a local file lock.

Tests marked `shared_kis_rest_rate_limit` exercise the actual budget in temporary
directories, including multi-process admission and fake HTTP sends. Other
provider-mock tests explicitly suppress only this new shared throttle to avoid
writing the user's cache or paying real-time delays; existing caller-pacing
tests remain active.
