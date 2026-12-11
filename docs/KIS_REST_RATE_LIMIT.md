# Shared KIS REST request budget

Core and Exec use one same-host request budget per KIS application key and
environment. Separate clients, event loops, processes, order requests, hash-key
requests, authentication requests and GET retries enter the same budget at the
actual HTTP transport. Existing caller pacing remains in addition to this gate.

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
window instead of sending against an old timestamp. Persistently slow storage
fails closed after three writes. An existing empty/truncated state cannot reset
the budget; directory locking serializes first initialization. A changed operating-system
boot identity starts one quiet interval instead of trusting persisted monotonic
timestamps from the previous boot.

This protects cooperating processes on one machine using the same directory.
Separate machines or unrelated programs using the same application key need a
shared deployment-level budget; they cannot be counted by a local file lock.

Tests marked `shared_kis_rest_rate_limit` exercise the actual budget in temporary
directories, including multi-process admission and fake HTTP sends. Other
provider-mock tests explicitly suppress only this new shared throttle to avoid
writing the user's cache or paying real-time delays; existing caller-pacing
tests remain active.
