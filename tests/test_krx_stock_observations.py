from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest

from app.api.schemas.execution import MonitoringPriceRequest
from app.services.krx_stock_observations import StockObservationCache, record_stock_observation_prices


NOW = datetime(2026, 12, 10, 1, 0, tzinfo=UTC)
DAY = '2026-12-10'


def observe(cache, *, at=NOW, received_at=None, symbol='005930', price='100',
            source='kis_exchange_orderbook_midpoint', market_date=DAY):
    cache.observe(
        symbol=symbol, market_date=market_date, midpoint=price,
        observed_at=at, received_at=received_at or at, source=source,
    )


def test_frequent_quotes_preserve_ten_minute_coverage_in_bounded_samples():
    cache = StockObservationCache()
    for seconds in range(1201):
        at = NOW - timedelta(seconds=1200 - seconds)
        observe(cache, at=at, price=str(100 + seconds))
    samples = cache.read(symbol='005930', market_date=DAY, as_of=NOW)
    assert 3 <= len(samples) <= 64
    assert samples[0]['observed_at'] == '2026-12-10T00:40:29+00:00'
    assert samples[-1]['observed_at'] == NOW.isoformat()
    assert samples[-1]['midpoint'] == '1300'


def test_same_bucket_keeps_newest_fact_without_reordering_or_duplicate_replay():
    cache = StockObservationCache()
    observe(cache, at=NOW + timedelta(seconds=20), price='120')
    observe(cache, at=NOW + timedelta(seconds=10), price='110')
    observe(cache, at=NOW + timedelta(seconds=20), price='999')
    observe(cache, at=NOW + timedelta(seconds=29), price='129', source='kis_exchange_trade_price')
    assert cache.read(symbol='005930', market_date=DAY, as_of=NOW + timedelta(seconds=29)) == [
        {'observed_at': '2026-12-10T01:00:29+00:00', 'midpoint': '129', 'source': 'kis_exchange_trade_price'},
    ]


def test_read_only_returns_price_facts_no_later_than_as_of():
    cache = StockObservationCache()
    observe(cache)
    observe(cache, at=NOW + timedelta(seconds=30), price='130')
    samples = cache.read(symbol='005930', market_date=DAY, as_of=NOW)
    assert [sample['midpoint'] for sample in samples] == ['100']
    assert len(cache.read(symbol='005930', market_date=DAY, as_of=NOW + timedelta(seconds=30))) == 2


def test_read_returns_copies_and_clear_discards_only_this_cache():
    cache = StockObservationCache()
    observe(cache)
    samples = cache.read(symbol='005930', market_date=DAY, as_of=NOW)
    samples[0]['midpoint'] = '999'
    samples.append({'unexpected': 'mutated'})
    assert len(cache.read(symbol='005930', market_date=DAY, as_of=NOW)) == 1
    assert cache.read(symbol='005930', market_date=DAY, as_of=NOW)[0]['midpoint'] == '100'
    cache.clear()
    assert cache.read(symbol='005930', market_date=DAY, as_of=NOW) == []


def test_price_facts_expire_after_twenty_minutes():
    cache = StockObservationCache()
    observe(cache)
    assert len(cache.read(symbol='005930', market_date=DAY, as_of=NOW + timedelta(minutes=20))) == 1
    assert cache.read(symbol='005930', market_date=DAY, as_of=NOW + timedelta(minutes=20, seconds=1)) == []


def test_new_observation_prunes_old_samples_even_without_a_reader():
    cache = StockObservationCache()
    observe(cache)
    observe(cache, at=NOW + timedelta(minutes=21), price='121')
    samples = cache.read(symbol='005930', market_date=DAY, as_of=NOW + timedelta(minutes=21))
    assert [sample['midpoint'] for sample in samples] == ['121']


def test_session_keys_prevent_previous_day_facts_becoming_today_evidence():
    cache = StockObservationCache()
    observe(cache, market_date=date(2026, 12, 10))
    tomorrow = NOW + timedelta(days=1)
    observe(cache, at=tomorrow, market_date='2026-12-11', price='101')
    assert cache.read(symbol='005930', market_date=DAY, as_of=tomorrow) == []
    assert cache.read(symbol='005930', market_date='2026-12-11', as_of=tomorrow)[0]['midpoint'] == '101'


def test_key_limit_evicts_oldest_observed_symbol_and_keeps_refreshed_symbol():
    cache = StockObservationCache()
    observe(cache, symbol='000001')
    observe(cache, symbol='000002')
    observe(cache, symbol='000001', at=NOW + timedelta(seconds=1))
    for number in range(3, 258):
        observe(cache, symbol=f'{number:06}')
    assert cache.read(symbol='000002', market_date=DAY, as_of=NOW) == []
    # Symbol one was refreshed before the 255 new keys: it is the next oldest and remains.
    assert len(cache.read(symbol='000001', market_date=DAY, as_of=NOW + timedelta(seconds=1))) == 1
    assert len(cache.read(symbol='000257', market_date=DAY, as_of=NOW)) == 1


@pytest.mark.parametrize('field,value', [
    ('symbol', 'A005930'), ('symbol', ' 005930'), ('symbol', 5930), ('symbol', True),
    ('symbol', []), ('market_date', '20261210'), ('market_date', '2026-12-09'),
    ('market_date', True), ('midpoint', None), ('midpoint', True), ('midpoint', False),
    ('midpoint', '0'), ('midpoint', '-1'), ('midpoint', 'NaN'), ('midpoint', 'Infinity'),
    ('midpoint', []), ('observed_at', NOW.replace(tzinfo=None)),
    ('received_at', NOW.replace(tzinfo=None)), ('observed_at', NOW + timedelta(seconds=1)),
    ('received_at', NOW + timedelta(seconds=61)), ('observed_at', 'not-a-time'),
    ('received_at', None), ('source', 'receipt_time'), ('source', None), ('source', {}),
])
def test_invalid_or_untrusted_observations_do_not_enter_the_cache(field, value):
    cache = StockObservationCache()
    arguments = dict(
        symbol='005930', market_date=DAY, midpoint='100', observed_at=NOW,
        received_at=NOW, source='kis_exchange_orderbook_midpoint',
    )
    arguments[field] = value
    cache.observe(**arguments)
    assert cache.read(symbol='005930', market_date=DAY, as_of=NOW) == []


@pytest.mark.parametrize('at', [
    NOW - timedelta(hours=2), NOW + timedelta(hours=7), NOW + timedelta(days=2),
])
def test_outside_regular_session_or_wrong_day_observations_are_ignored(at):
    cache = StockObservationCache()
    observe(cache, at=at)
    assert cache.read(symbol='005930', market_date=DAY, as_of=NOW) == []


@pytest.mark.parametrize('field,value', [('symbol', []), ('market_date', {}), ('as_of', None), ('as_of', NOW.replace(tzinfo=None))])
def test_invalid_read_requests_are_empty(field, value):
    cache = StockObservationCache()
    observe(cache)
    arguments = dict(symbol='005930', market_date=DAY, as_of=NOW)
    arguments[field] = value
    assert cache.read(**arguments) == []


def test_aware_iso_timestamps_are_canonicalized_without_losing_the_korean_session():
    cache = StockObservationCache()
    observe(cache, at='2026-12-10T10:00:00+09:00')
    assert cache.read(symbol='005930', market_date=DAY, as_of=NOW)[0]['observed_at'] == NOW.isoformat()


@pytest.mark.parametrize('at', [NOW - timedelta(hours=1), NOW + timedelta(hours=5, minutes=30)])
def test_regular_session_endpoints_and_sixty_second_transport_delay_are_valid(at):
    cache = StockObservationCache()
    observe(cache, at=at, received_at=at + timedelta(seconds=60))
    assert len(cache.read(symbol='005930', market_date=DAY, as_of=at + timedelta(seconds=60))) == 1


def test_raw_cache_keeps_delayed_close_facts_for_the_certified_session_evaluator():
    cache = StockObservationCache()
    at = NOW + timedelta(hours=6)
    observe(cache, at=at)
    assert len(cache.read(symbol='005930', market_date=DAY, as_of=at)) == 1


def test_concurrent_observe_and_read_preserve_order_and_newest_fact():
    cache = StockObservationCache()

    def work(second):
        observe(cache, at=NOW + timedelta(seconds=second), price=str(100 + second))
        return cache.read(symbol='005930', market_date=DAY, as_of=NOW + timedelta(seconds=second))

    with ThreadPoolExecutor(max_workers=8) as executor:
        list(executor.map(work, range(91)))
    samples = cache.read(symbol='005930', market_date=DAY, as_of=NOW + timedelta(seconds=90))
    assert samples[-1]['midpoint'] == '190'
    assert [sample['observed_at'] for sample in samples] == sorted({sample['observed_at'] for sample in samples})
    assert len(samples) <= 4


@pytest.fixture
def price_cache(monkeypatch):
    cache = StockObservationCache()
    monkeypatch.setattr('app.services.krx_stock_observations.stock_observation_cache', cache)
    return cache


def verified_price(*, at=NOW, midpoint='105'):
    return MonitoringPriceRequest(
        symbol='005930', price=Decimal('999'),
        bid=Decimal(midpoint) - Decimal('0.05'), ask=Decimal(midpoint) + Decimal('0.05'),
        observed_at=at, freshness_source='kis_exchange_orderbook_time',
        provenance={'field_sources': {
            side: {'freshness_source': 'kis_exchange_orderbook_time', 'observed_at': at.isoformat()}
            for side in ('bid', 'ask')
        }},
    )


def test_public_collector_records_the_verified_book_midpoint_from_existing_arrivals(price_cache):
    record_stock_observation_prices(
        settings=SimpleNamespace(runtime_mode='live', watch_buy_krx_stock_strength_enabled=True),
        prices=iter([verified_price()]), received_at=NOW,
    )
    assert price_cache.read(symbol='005930', market_date=DAY, as_of=NOW) == [
        {'observed_at': NOW.isoformat(), 'midpoint': '105.00', 'source': 'kis_exchange_orderbook_midpoint'},
    ]


@pytest.mark.parametrize('case', [
    'disabled', 'paper', 'mock', 'stale', 'future', 'receipt_time', 'trade_time',
    'missing_fields', 'aggregate_only', 'mixed_bid', 'mixed_ask', 'bid_time',
    'ask_time', 'naive_field_time', 'one_sided', 'crossed', 'foreign', 'nonfinite',
])
def test_collector_ignores_disabled_stale_or_unverified_book_arrivals(price_cache, case):
    settings = SimpleNamespace(runtime_mode='live', watch_buy_krx_stock_strength_enabled=True)
    price = verified_price()
    received_at = NOW
    if case == 'disabled':
        settings.watch_buy_krx_stock_strength_enabled = False
    elif case in ('paper', 'mock'):
        settings.runtime_mode = case
    elif case == 'stale':
        received_at = NOW + timedelta(seconds=61)
    elif case == 'future':
        received_at = NOW - timedelta(seconds=1)
    elif case in ('receipt_time', 'trade_time'):
        price = price.model_copy(update={'freshness_source': {
            'receipt_time': 'transport_received_at_untrusted', 'trade_time': 'kis_exchange_intraday_minute_time',
        }[case]})
    elif case == 'missing_fields':
        price = price.model_copy(update={'provenance': None})
    elif case == 'aggregate_only':
        price = price.model_copy(update={'provenance': {'orderbook': {
            'freshness_source': 'kis_exchange_orderbook_time', 'observed_at': NOW.isoformat(),
        }}})
    elif case in ('mixed_bid', 'mixed_ask'):
        price.provenance['field_sources'][case.removeprefix('mixed_')]['freshness_source'] = 'kis_exchange_intraday_minute_time'
    elif case in ('bid_time', 'ask_time'):
        price.provenance['field_sources'][case.removesuffix('_time')]['observed_at'] = (NOW - timedelta(seconds=1)).isoformat()
    elif case == 'naive_field_time':
        price.provenance['field_sources']['bid']['observed_at'] = NOW.replace(tzinfo=None).isoformat()
    elif case == 'one_sided':
        price = price.model_copy(update={'ask': None})
    elif case == 'crossed':
        price = price.model_copy(update={'bid': Decimal('106')})
    elif case == 'foreign':
        price = price.model_copy(update={'symbol': 'AAPL'})
    elif case == 'nonfinite':
        price = price.model_copy(update={'bid': Decimal('NaN')})
    record_stock_observation_prices(settings=settings, prices=[price], received_at=received_at)
    assert price_cache.read(symbol='005930', market_date=DAY, as_of=NOW) == []


def test_collector_ignores_unrepresentable_midpoint_without_interrupting_monitoring(price_cache):
    price = verified_price().model_copy(update={'bid': Decimal('1e999999999'), 'ask': Decimal('1e999999999')})
    record_stock_observation_prices(
        settings=SimpleNamespace(runtime_mode='live', watch_buy_krx_stock_strength_enabled=True),
        prices=[price], received_at=NOW,
    )
    assert price_cache.read(symbol='005930', market_date=DAY, as_of=NOW) == []


@pytest.mark.parametrize('case', ['verified', 'disabled', 'stale', 'receipt_time', 'mixed_fields'])
def test_cached_cycle_warms_only_verified_untouched_prices_without_provider_or_core_calls(price_cache, monkeypatch, case):
    from app.core.config import Settings
    from app.services.autonomous_runtime import (
        AutonomousRuntimeCoordinator, CachedMonitoringItem, MonitoringRuntimeSnapshot,
    )
    from app.services.krx_stock_strength_sizing import evaluate_stock_strength
    from app.services import autonomous_runtime
    from test_krx_stock_strength_sizing import inputs as strength_inputs

    calls = []
    clock = {'now': NOW}

    class ReceiptClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock['now']

    monkeypatch.setattr(autonomous_runtime, 'datetime', ReceiptClock)

    def no_io(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError('cached observation collection must reuse existing arrivals')

    monkeypatch.setattr('httpx.Client.request', no_io)
    coordinator = AutonomousRuntimeCoordinator(
        settings=Settings(runtime_mode='live', watch_buy_krx_stock_strength_enabled=case != 'disabled'),
        session_factory=no_io, broker_adapter_factory=no_io, monitoring_price_source=no_io,
    )
    snapshot = MonitoringRuntimeSnapshot(
        loaded_at=NOW, symbols=['005930'], positions_by_symbol={}, filled_today_symbols=[],
        items=[CachedMonitoringItem(
            id='untouched', symbol='005930', intent='intraday_watch_buy',
            status='watch_monitoring_active', trigger_price=Decimal('200'),
            trigger_direction='at_or_above', provider='kis', exchange='KRX',
        )],
    )
    for minutes, midpoint in ((10, '103'), (5, '104'), (0, '105')):
        at = NOW - timedelta(minutes=minutes)
        clock['now'] = at + timedelta(seconds=61 if case == 'stale' else 1)
        price = verified_price(at=at, midpoint=midpoint)
        if case == 'receipt_time':
            price = price.model_copy(update={'freshness_source': 'transport_received_at_untrusted'})
        elif case == 'mixed_fields':
            price.provenance['field_sources']['bid']['freshness_source'] = 'kis_exchange_intraday_minute_time'
        result = coordinator._evaluate_cached_monitoring_cycle(
            runtime_snapshot=snapshot,
            prices=[price, price.model_copy(update={'symbol': '000660'})],
            started_at=at - timedelta(seconds=2),
        )
        assert result['triggered_item_count'] == 0
        assert result['submitted_order_count'] == 0
    samples = price_cache.read(symbol='005930', market_date=DAY, as_of=NOW)
    strength = evaluate_stock_strength(
        **strength_inputs(role='short-term-decider'), stock_observations=samples,
    )
    assert strength['status'] == ('qualified' if case == 'verified' else 'unavailable')
    assert len(price_cache.read(symbol='000660', market_date=DAY, as_of=NOW)) == (3 if case == 'verified' else 0)
    assert calls == []
