from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from pathlib import Path
import time
from urllib.error import HTTPError, URLError

import pytest

from app.broker import kis as kis_module
from app.broker.kis import KisBrokerAdapter
from app.core.config import Settings


from app.broker import kis_request_rate_limit as rate_module

pytestmark = pytest.mark.shared_kis_rest_rate_limit


def test_real_http_sends_share_one_budget_across_exec_adapter_instances(monkeypatch, tmp_path: Path):
    cache = tmp_path / 'kis'
    cache.mkdir(mode=0o700)
    starts: list[float] = []

    class Response:
        status = 200
        headers = {}

        def __enter__(self):
            starts.append(time.monotonic())
            return self

        def __exit__(self, *_args):
            return None

        def read(self):
            return b'{"rt_cd":"0"}'

    monkeypatch.setattr(kis_module, 'urlopen', lambda *_args, **_kwargs: Response())
    settings = Settings(
        runtime_mode='live', kis_app_key='same-test-application', kis_app_secret='test-secret',
        kis_token_cache_directory=str(cache), kis_min_request_interval_seconds=0,
    )
    adapters = [KisBrokerAdapter(settings=settings) for _ in range(4)]

    def send(adapter):
        return adapter.http_client.get_json(
            url='https://broker.invalid/quote', headers={'appkey': settings.kis_app_key},
            params={}, timeout_seconds=1,
        )

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(send, adapters))
    starts.sort()
    assert len(results) == 4
    assert min(b - a for a, b in zip(starts, starts[1:])) >= 0.09


def test_shared_budget_aggregates_real_processes(tmp_path: Path):
    import json
    import os
    import subprocess
    import sys
    cache = tmp_path / 'process-budget'
    cache.mkdir(mode=0o700)
    worker = """
import json,runpy,sys,time
module=runpy.run_path(sys.argv[1])
limiter=module['KISRequestRateLimiter'](directory=sys.argv[2],environment='real',app_key='shared-process-key',interval_seconds=.1)
print('ready',flush=True)
sys.stdin.readline()
starts=[]
for _ in range(6):
    limiter.wait()
    starts.append(time.monotonic())
print(json.dumps(starts),flush=True)
"""
    processes = [subprocess.Popen(
        [sys.executable, '-c', worker, rate_module.__file__, str(cache)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    ) for _ in range(2)]
    try:
        for process in processes:
            assert process.stdout.readline().strip() == 'ready'
        for process in processes:
            process.stdin.write('go\n')
            process.stdin.flush()
        starts = []
        for process in processes:
            stdout, stderr = process.communicate(timeout=10)
            assert process.returncode == 0, stderr
            starts.extend(json.loads(stdout))
        starts.sort()
        assert len(starts) == 12
        assert min(b - a for a, b in zip(starts, starts[1:])) >= .08
        assert max(sum(start <= t < start + .99 for t in starts) for start in starts) <= 10
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=3)


def _limiter(cache: Path, *, key='test-app', environment='real', interval=.1):
    return rate_module.KISRequestRateLimiter(
        directory=str(cache), app_key=key, environment=environment, interval_seconds=interval,
    )


def test_ledger_window_accepts_legacy_state_and_rejects_invalid_clock(monkeypatch, tmp_path):
    import hashlib
    import json

    now = [10_000_000_000]
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'boot')
    limiter = _limiter(tmp_path)
    assert limiter.try_acquire() == 0
    path = tmp_path / limiter.filename
    record = json.loads(path.read_text())
    record.pop('ledger_valid_until_ns')

    def write_record():
        record.pop('checksum')
        encoded = json.dumps(record, sort_keys=True, separators=(',', ':')).encode()
        record['checksum'] = hashlib.sha256(encoded).hexdigest()
        path.write_text(json.dumps(record))

    write_record()
    now[0] += 120_000_000
    assert limiter.try_acquire_lease(ledger_read=True).delay_seconds == pytest.approx(.99)
    record['ledger_valid_until_ns'] = record['valid_until_ns'] + 1
    write_record()
    with pytest.raises(rate_module.KISRequestRateLimitError):
        limiter.try_acquire()


def test_ledger_window_survives_other_traffic_without_reserving_quote_slots(monkeypatch, tmp_path):
    now = [10_000_000_000]
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'boot')
    core, execution = _limiter(tmp_path), _limiter(tmp_path)
    assert core.try_acquire_lease(ledger_read=True).delay_seconds == 0
    now[0] += 110_000_000
    assert execution.try_acquire_lease(ledger_read=True).delay_seconds == pytest.approx(1.00)
    assert execution.try_acquire() == 0
    now[0] += 110_000_000
    assert core.try_acquire() == 0
    assert execution.try_acquire_lease(ledger_read=True).delay_seconds == pytest.approx(.89)
    now[0] += 890_000_000
    assert execution.try_acquire_lease(ledger_read=True).delay_seconds == 0
    assert core.try_acquire() == pytest.approx(.11)
    assert _limiter(tmp_path, key='independent').try_acquire_lease(ledger_read=True).delay_seconds == 0


@pytest.mark.parametrize("blocked_seconds", [4.04, 6.0])
def test_ledger_admission_wait_is_bounded_separately_from_network_timeout(monkeypatch, tmp_path, blocked_seconds):
    from app.broker.base import BrokerAdapterError, BrokerErrorClassification

    elapsed = [0.0]
    sent = []
    limiter = _limiter(tmp_path)
    client = kis_module.UrllibJsonHttpClient(shared_rate_limiter=limiter)

    def grant(*, ledger_read, deadline_ns):
        assert ledger_read
        return rate_module.KISRequestAdmission(max(0, blocked_seconds - elapsed[0]), deadline_ns)

    class Response:
        status = 200
        headers = {}
        def __enter__(self): return self
        def __exit__(self, *_args): return None
        def read(self): return b'{"rt_cd":"0"}'

    def send(request, *, timeout, context):
        sent.append((elapsed[0], timeout))
        return Response()

    monkeypatch.setattr(limiter, "try_acquire_lease", grant)
    monkeypatch.setattr(rate_module.time, "monotonic_ns", lambda: int(elapsed[0] * 1e9))
    monkeypatch.setattr(rate_module.time, "sleep", lambda delay: elapsed.__setitem__(0, elapsed[0] + delay))
    monkeypatch.setattr(kis_module, "urlopen", send)
    args = dict(url="https://broker.invalid" + kis_module.KIS_BALANCE_PATH, headers={}, params={}, timeout_seconds=3)
    if blocked_seconds < 5:
        client.get_json(**args)
        assert sent == [(4.04, 3)]
    else:
        with pytest.raises(BrokerAdapterError) as exc:
            client.get_json(**args)
        assert exc.value.classification == BrokerErrorClassification.RATE_LIMIT
        assert elapsed == [5.0] and not sent


def test_ledger_window_spans_exec_adapters_and_covers_open_orders(monkeypatch, tmp_path):
    starts = []

    class Response:
        status = 200
        headers = {}
        def __enter__(self):
            starts.append(time.monotonic())
            return self
        def __exit__(self, *_args): return None
        def read(self): return b'{"rt_cd":"0"}'

    monkeypatch.setattr(kis_module, 'urlopen', lambda *_args, **_kwargs: Response())
    settings = Settings(runtime_mode='live', kis_app_key='shared-test', kis_app_secret='test',
                        kis_token_cache_directory=str(tmp_path), kis_min_request_interval_seconds=0)
    for path in (kis_module.KIS_BALANCE_PATH, kis_module.KIS_CURRENT_PRICE_PATH, kis_module.KIS_OPEN_ORDERS_PATH):
        KisBrokerAdapter(settings=settings).http_client.get_json(
            url='https://broker.invalid' + path, headers={}, params={}, timeout_seconds=2,
        )
    assert starts[2] - starts[0] >= 1


def test_real_demo_keys_and_stricter_limits_have_explicit_scopes(monkeypatch, tmp_path: Path):
    now = [10_000_000_000]
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'test-boot')
    real = _limiter(tmp_path, key='private-app-key', interval=0)
    demo = _limiter(tmp_path, key='private-app-key', environment='demo', interval=0)
    other = _limiter(tmp_path, key='another-app-key')
    assert real.try_acquire() == 0
    assert real.try_acquire() == pytest.approx(.11)
    assert demo.try_acquire() == 0
    assert demo.try_acquire() == pytest.approx(1.01)
    assert other.try_acquire() == 0
    assert all('private-app-key' not in path.name for path in tmp_path.iterdir())
    assert all(path.stat().st_mode & 0o777 == 0o600 for path in tmp_path.iterdir())
    now[0] += 200_000_000
    stricter = _limiter(tmp_path, key='private-app-key', interval=.4)
    assert stricter.try_acquire() == pytest.approx(.21)
    now[0] += 210_000_000
    assert stricter.try_acquire() == 0
    assert real.try_acquire() == pytest.approx(.41)


def test_waiters_do_not_reserve_future_slots_or_burst_after_late_wakeup(monkeypatch, tmp_path: Path):
    now = [10_000_000_000]
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'test-boot')
    first, second = _limiter(tmp_path), _limiter(tmp_path)
    assert first.try_acquire() == 0
    before = (tmp_path / first.filename).read_bytes()
    for _ in range(4):
        assert second.try_acquire() == pytest.approx(.11)
    assert (tmp_path / first.filename).read_bytes() == before
    now[0] += 5_000_000_000
    assert first.try_acquire() == 0
    assert second.try_acquire() == pytest.approx(.11)


def test_reboot_cools_down_once_without_trusting_old_monotonic_time(monkeypatch, tmp_path: Path):
    now, boot = [90_000_000_000], ['old-boot']
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: boot[0])
    limiter = _limiter(tmp_path)
    assert limiter.try_acquire() == 0
    now[0], boot[0] = 1_000_000_000, 'new-boot'
    assert limiter.try_acquire() == pytest.approx(.11)
    now[0] += 110_000_000
    assert limiter.try_acquire() == 0
    now[0] -= 1
    with pytest.raises(rate_module.KISRequestRateLimitError):
        limiter.try_acquire()


@pytest.mark.parametrize('unsafe', ['directory_mode', 'symlink', 'file_mode', 'hardlink', 'corrupt'])
def test_unsafe_or_unreadable_budget_state_fails_closed(tmp_path: Path, unsafe):
    import os
    cache = tmp_path / 'cache'
    cache.mkdir(mode=0o700)
    limiter = _limiter(cache)
    path = cache / limiter.filename
    if unsafe == 'directory_mode':
        cache.chmod(0o755)
    elif unsafe == 'symlink':
        target = tmp_path / 'outside'
        target.write_text('preserve')
        path.symlink_to(target)
    elif unsafe == 'file_mode':
        path.write_text('')
        path.chmod(0o644)
    elif unsafe == 'hardlink':
        target = tmp_path / 'outside'
        target.write_text('preserve')
        target.chmod(0o600)
        os.link(target, path)
    else:
        path.write_text('{broken')
        path.chmod(0o600)
    with pytest.raises(rate_module.KISRequestRateLimitError):
        limiter.try_acquire()
    if unsafe in {'symlink', 'hardlink'}:
        assert target.read_text() == 'preserve'


def test_another_process_lock_is_retried_without_claiming_capacity(tmp_path: Path):
    import fcntl
    limiter = _limiter(tmp_path)
    assert limiter.try_acquire() == 0
    with (tmp_path / limiter.filename).open('r+b') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            assert limiter.try_acquire() == pytest.approx(.01)
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


@pytest.mark.parametrize('method', ['GET', 'POST'])
def test_exec_sends_nothing_when_shared_budget_is_unsafe(monkeypatch, tmp_path: Path, method):
    from app.broker.base import BrokerAdapterError, BrokerErrorClassification
    cache = tmp_path / 'unsafe-budget'
    cache.mkdir(mode=0o755)
    sent = []
    monkeypatch.setattr(kis_module, 'urlopen', lambda *_args, **_kwargs: sent.append(True))
    adapter = KisBrokerAdapter(settings=Settings(
        runtime_mode='live', kis_app_key='guard-test', kis_app_secret='test-secret',
        kis_token_cache_directory=str(cache), kis_min_request_interval_seconds=0,
    ))
    with pytest.raises(BrokerAdapterError, match='request budget') as exc:
        if method == 'GET':
            adapter.http_client.get_json(url='https://broker.invalid/quote', headers={}, params={}, timeout_seconds=1)
        else:
            adapter.http_client.post_json(url='https://broker.invalid/order', headers={}, payload={}, timeout_seconds=1)
    assert exc.value.classification == BrokerErrorClassification.RATE_LIMIT
    assert exc.value.retryable
    assert sent == []


@pytest.mark.parametrize("failure", ["network", "balance_500"])
def test_get_retries_enter_the_shared_budget_again(monkeypatch, tmp_path: Path, failure):
    starts = []

    class Response:
        status = 200
        headers = {}
        def __enter__(self): return self
        def __exit__(self, *_args): return None
        def read(self): return b'{"rt_cd":"0"}'

    def fake_open(*_args, **_kwargs):
        starts.append(time.monotonic())
        if len(starts) == 1:
            if failure == "balance_500":
                raise HTTPError("test", 500, "server error", {}, BytesIO(b""))
            raise URLError('temporary fake network failure')
        return Response()

    monkeypatch.setattr(kis_module, 'urlopen', fake_open)
    adapter = KisBrokerAdapter(settings=Settings(
        runtime_mode='live', kis_app_key='retry-test', kis_app_secret='test-secret',
        kis_token_cache_directory=str(tmp_path), kis_min_request_interval_seconds=0,
        kis_get_network_retry_attempts=1, kis_get_network_retry_backoff_seconds=0,
    ))
    path = kis_module.KIS_BALANCE_PATH if failure == "balance_500" else "/quote"
    assert adapter.http_client.get_json(
        url=f'https://broker.invalid{path}', headers={}, params={"page": "2"}, timeout_seconds=2,
    ).status_code == 200
    assert len(starts) == 2
    assert starts[1] - starts[0] >= (1 if failure == "balance_500" else .09)


@pytest.mark.parametrize(("path", "status", "body", "headers", "budget", "expected"), [
    (kis_module.KIS_BALANCE_PATH, 500, b"", {}, 0, 1),
    (kis_module.KIS_BALANCE_PATH, 503, b"", {}, 3, 2),
    (kis_module.KIS_BALANCE_PATH, 500, b"", None, 1, 2),
    (kis_module.KIS_BALANCE_PATH, 503, b"", {"Retry-After": "10"}, 1, 1),
    (kis_module.KIS_BALANCE_PATH, 429, b"", {}, 1, 1),
    (kis_module.KIS_BALANCE_PATH, 401, b"", {}, 1, 1),
    (kis_module.KIS_BALANCE_PATH, 500, b'{"msg_cd":"EGW02007"}', {}, 1, 1),
    (kis_module.KIS_BALANCE_PATH, 500, b'{"msg_cd":"EGW00201"}', {}, 1, 1),
    (kis_module.KIS_BALANCE_PATH, 500, b'{"msg_cd":"EGW00123"}', {}, 1, 1),
    (kis_module.KIS_BALANCE_PATH, 500, b'{"code":"EGW00201"}', {}, 1, 1),
    (kis_module.KIS_BALANCE_PATH, 500, b'{"error_code":"EGW00201"}', {}, 1, 1),
    (kis_module.KIS_BALANCE_PATH, 500, b'{"msg1":"Rate limit exceeded"}', {}, 1, 1),
    (kis_module.KIS_BALANCE_PATH, 500, b'{"error":"auth"}', {}, 1, 1),
    (kis_module.KIS_BALANCE_PATH, 500, b'{"code":"private-value"}', {}, 1, 1),
    (kis_module.KIS_CURRENT_PRICE_PATH, 500, b"", {}, 1, 1),
])
def test_balance_retry_is_bounded_and_does_not_retry_business_errors(
    monkeypatch, caplog, path, status, body, headers, budget, expected,
):
    calls = []

    def fail(request, **kwargs):
        calls.append(request.get_method())
        raise HTTPError("test", status, "sensitive text", headers, BytesIO(body))

    monkeypatch.setattr(kis_module, "urlopen", fail)
    client = kis_module.UrllibJsonHttpClient(get_network_retry_attempts=budget)
    with pytest.raises(kis_module.BrokerAdapterError):
        client.get_json(
            url=f"https://broker.invalid{path}", headers={}, params={"account": "private-value"},
            timeout_seconds=1,
        )
    assert calls == ["GET"] * expected
    if b"EGW00201" in body:
        assert "EGW00201" in caplog.text and "500" in caplog.text
    assert "private-value" not in caplog.text and "sensitive text" not in caplog.text


@pytest.mark.parametrize('previous_admission', [False, True])
def test_existing_empty_budget_never_resets_admission(tmp_path: Path, previous_admission):
    limiter = _limiter(tmp_path, environment='demo', interval=1)
    path = tmp_path / limiter.filename
    if previous_admission:
        assert limiter.try_acquire() == 0
    path.write_bytes(b'')
    path.chmod(0o600)
    with pytest.raises(rate_module.KISRequestRateLimitError):
        limiter.try_acquire()


def test_slow_storage_does_not_compress_actual_exec_http_starts(monkeypatch, tmp_path: Path):
    import threading
    fsync, first, lock = rate_module.os.fsync, [True], threading.Lock()
    starts = []

    def slow_fsync(fd):
        with lock:
            delay = first[0]
            first[0] = False
        if delay:
            time.sleep(.3)
        return fsync(fd)

    class Response:
        status = 200
        headers = {}
        def __enter__(self):
            starts.append(time.monotonic())
            return self
        def __exit__(self, *_args): return None
        def read(self): return b'{"rt_cd":"0"}'

    monkeypatch.setattr(rate_module.os, 'fsync', slow_fsync)
    monkeypatch.setattr(kis_module, 'urlopen', lambda *_args, **_kwargs: Response())
    adapters = [KisBrokerAdapter(settings=Settings(
        runtime_mode='live', kis_app_key='slow-storage-test', kis_app_secret='test-secret',
        kis_token_cache_directory=str(tmp_path), kis_min_request_interval_seconds=0,
    )) for _ in range(2)]
    with ThreadPoolExecutor(2) as pool:
        list(pool.map(lambda adapter: adapter.http_client.get_json(
            url='https://broker.invalid/quote', headers={}, params={}, timeout_seconds=1,
        ), adapters))
    starts.sort()
    assert len(starts) == 2
    assert starts[1] - starts[0] >= .09


def test_later_admission_cannot_revive_an_older_callers_lease(monkeypatch, tmp_path: Path):
    now = [10_000_000_000]
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'test-boot')
    limiter = _limiter(tmp_path)
    old = limiter.try_acquire_lease()
    assert old.delay_seconds == 0 and old.is_current()
    now[0] += 110_000_000
    new = limiter.try_acquire_lease()
    assert new.delay_seconds == 0 and new.is_current()
    assert not old.is_current()


def test_persistently_slow_storage_never_authorizes_a_request(monkeypatch, tmp_path: Path):
    now, writes = [10_000_000_000], []
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'test-boot')

    def slow_fsync(fd):
        writes.append(fd)
        now[0] += 20_000_000

    monkeypatch.setattr(rate_module.os, 'fsync', slow_fsync)
    with pytest.raises(rate_module.KISRequestRateLimitError):
        _limiter(tmp_path).try_acquire_lease()
    assert len(writes) == 3


def test_future_admission_wait_has_an_overall_deadline_and_capped_sleep(monkeypatch, tmp_path: Path):
    now, sleeps = [10_000_000_000], []
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'test-boot')

    def sleep(seconds):
        sleeps.append(seconds)
        now[0] += round(seconds * 1_000_000_000)

    monkeypatch.setattr(rate_module.time, 'sleep', sleep)
    limiter = _limiter(tmp_path, environment='demo', interval=1)
    assert limiter.try_acquire() == 0
    before = (tmp_path / limiter.filename).read_bytes()
    with pytest.raises(rate_module.KISRequestRateLimitError):
        limiter.wait(timeout_seconds=.03)
    assert sleeps == [pytest.approx(.03)]
    assert now[0] == 10_030_000_000
    assert (tmp_path / limiter.filename).read_bytes() == before


def test_held_cross_process_lock_cannot_wait_forever(tmp_path: Path):
    import subprocess
    import sys
    limiter = _limiter(tmp_path)
    assert limiter.try_acquire() == 0
    worker = """
import fcntl,sys
with open(sys.argv[1],'r+b') as lock:
    fcntl.flock(lock,fcntl.LOCK_EX)
    print('ready',flush=True)
    sys.stdin.readline()
"""
    process = subprocess.Popen(
        [sys.executable, '-c', worker, str(tmp_path / limiter.filename)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        assert process.stdout.readline().strip() == 'ready'
        started = time.monotonic()
        with pytest.raises(rate_module.KISRequestRateLimitError):
            limiter.wait(timeout_seconds=.03)
        assert time.monotonic() - started < .5
    finally:
        process.communicate('release\n', timeout=3)
    # Exhaustion did not break or reset the held file's budget.
    assert (tmp_path / limiter.filename).stat().st_size > 0


def test_slow_storage_past_admission_deadline_returns_no_grant(monkeypatch, tmp_path: Path):
    now, writes = [10_000_000_000], []
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'test-boot')

    def slow_fsync(fd):
        writes.append(fd)
        now[0] += 100_000_000

    monkeypatch.setattr(rate_module.os, 'fsync', slow_fsync)
    with pytest.raises(rate_module.KISRequestRateLimitError):
        _limiter(tmp_path).wait(timeout_seconds=.03)
    assert len(writes) == 1


def test_expired_grants_cannot_spin_beyond_overall_deadline(monkeypatch, tmp_path: Path):
    now, attempts = [10_000_000_000], []

    def clock():
        now[0] += 1_000_000
        return now[0]

    def expired(_self, **_kwargs):
        attempts.append(True)
        return rate_module.KISRequestAdmission(0, now[0] - 1)

    monkeypatch.setattr(rate_module.time, 'monotonic_ns', clock)
    monkeypatch.setattr(rate_module.KISRequestRateLimiter, 'try_acquire_lease', expired)
    with pytest.raises(rate_module.KISRequestRateLimitError):
        _limiter(tmp_path).wait(timeout_seconds=.03)
    assert 1 <= len(attempts) <= 10


@pytest.mark.parametrize('method', ['GET', 'POST'])
def test_exec_admission_timeout_maps_to_retryable_rate_limit_without_http(monkeypatch, tmp_path: Path, method):
    import fcntl
    from app.broker.base import BrokerAdapterError, BrokerErrorClassification
    limiter = _limiter(tmp_path, key='timeout-test')
    assert limiter.try_acquire() == 0
    sent = []
    monkeypatch.setattr(kis_module, 'urlopen', lambda *_args, **_kwargs: sent.append(True))
    adapter = KisBrokerAdapter(settings=Settings(
        runtime_mode='live', kis_app_key='timeout-test', kis_app_secret='test-secret',
        kis_token_cache_directory=str(tmp_path), kis_min_request_interval_seconds=0,
    ))
    with (tmp_path / limiter.filename).open('r+b') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            started = time.monotonic()
            with pytest.raises(BrokerAdapterError) as exc:
                if method == 'GET':
                    adapter.http_client.get_json(url='https://broker.invalid/quote', headers={}, params={}, timeout_seconds=.03)
                else:
                    adapter.http_client.post_json(url='https://broker.invalid/order', headers={}, payload={}, timeout_seconds=.03)
            assert time.monotonic() - started < .5
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)
    assert exc.value.classification == BrokerErrorClassification.RATE_LIMIT
    assert exc.value.status_code == 503
    assert exc.value.retryable
    assert sent == []


@pytest.mark.parametrize('payload', [b'null', b'false', b'true', b'0', b'1', b'"text"', b'[]'])
def test_existing_nonobject_json_never_initializes_a_fresh_budget(tmp_path: Path, payload):
    limiter = _limiter(tmp_path, environment='demo', interval=1)
    assert limiter.try_acquire() == 0
    path = tmp_path / limiter.filename
    path.write_bytes(payload)
    with pytest.raises(rate_module.KISRequestRateLimitError):
        limiter.try_acquire()
    assert path.read_bytes() == payload


@pytest.mark.parametrize('phase', ['boot', 'directory', 'create', 'read', 'write'])
def test_first_initialization_timeout_allows_a_healthy_retry_without_resetting_written_state(monkeypatch, tmp_path: Path, phase):
    import os
    now, delayed = [10_000_000_000], [False]
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'test-boot')
    limiter = _limiter(tmp_path)
    path = tmp_path / limiter.filename

    def delay_once():
        if not delayed[0]:
            delayed[0] = True
            now[0] += 60_000_000

    if phase == 'boot':
        def boot():
            delay_once()
            return 'test-boot'
        monkeypatch.setattr(rate_module, '_boot_identity', boot)
    elif phase == 'directory':
        original = rate_module._open_private_directory
        def directory(value):
            result = original(value)
            delay_once()
            return result
        monkeypatch.setattr(rate_module, '_open_private_directory', directory)
    elif phase == 'create':
        original = rate_module.os.open
        def create(name, flags, *args, **kwargs):
            result = original(name, flags, *args, **kwargs)
            if str(name) == limiter.filename and flags & os.O_CREAT:
                delay_once()
            return result
        monkeypatch.setattr(rate_module.os, 'open', create)
    elif phase == 'read':
        original = rate_module.os.pread
        def read(*args):
            result = original(*args)
            delay_once()
            return result
        monkeypatch.setattr(rate_module.os, 'pread', read)
    else:
        original = rate_module.os.pwrite
        def write(*args):
            delay_once()
            return original(*args)
        monkeypatch.setattr(rate_module.os, 'pwrite', write)
    with pytest.raises(rate_module.KISRequestRateLimitError):
        limiter.wait(timeout_seconds=.03)
    if phase == 'write':
        assert path.exists() and path.stat().st_size > 0
    else:
        assert not path.exists()
    now[0] += 2_000_000_000
    limiter.wait(timeout_seconds=.03)
    assert path.stat().st_size > 0


@pytest.mark.parametrize('payload', [b'', b'null', b'{broken', None])
def test_initialization_deadline_never_deletes_or_resets_preexisting_state(monkeypatch, tmp_path: Path, payload):
    now, delayed = [10_000_000_000], [False]
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'test-boot')
    limiter = _limiter(tmp_path)
    assert limiter.try_acquire() == 0
    path = tmp_path / limiter.filename
    if payload is not None:
        path.write_bytes(payload)
    before = path.read_bytes()
    inode = path.stat().st_ino

    def boot():
        if not delayed[0]:
            now[0] += 60_000_000
            delayed[0] = True
        return 'test-boot'

    monkeypatch.setattr(rate_module, '_boot_identity', boot)
    with pytest.raises(rate_module.KISRequestRateLimitError):
        limiter.wait(timeout_seconds=.03)
    assert path.read_bytes() == before and path.stat().st_ino == inode
    now[0] += 2_000_000_000
    if payload is None:
        limiter.wait(timeout_seconds=.03)
    else:
        with pytest.raises(rate_module.KISRequestRateLimitError):
            limiter.wait(timeout_seconds=.03)
        assert path.read_bytes() == before and path.stat().st_ino == inode


@pytest.mark.parametrize("slow_writes", [3, 6])
def test_wait_rechecks_one_expired_write_batch_with_original_deadline(monkeypatch, tmp_path, slow_writes):
    now, writes = [10_000_000_000], []
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'boot')

    def sleep(seconds):
        now[0] += round(seconds * 1_000_000_000)

    def fsync(fd):
        writes.append(now[0])
        if len(writes) <= slow_writes:
            sleep(.02)

    monkeypatch.setattr(rate_module.os, 'fsync', fsync)
    monkeypatch.setattr(rate_module.time, 'sleep', sleep)
    limiter = _limiter(tmp_path)
    if slow_writes == 3:
        limiter.wait(timeout_seconds=2, ledger_read=True)
        assert len(writes) == 4
    else:
        with pytest.raises(rate_module.KISRequestRateLimitError):
            limiter.wait(timeout_seconds=2, ledger_read=True)
        assert len(writes) == 6
    assert writes[3] - writes[2] >= 1_110_000_000
    assert limiter.try_acquire() > 0
