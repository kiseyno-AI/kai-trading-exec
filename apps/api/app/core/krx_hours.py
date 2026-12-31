"""KST execution hours. These exceptions supplement the broker day calendar."""

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

KST = ZoneInfo("Asia/Seoul")
# KRX 2026-12-17 annual market notice (20261216003059). NXT has no pre-market
# on Jan 4 and its main market opens 30 seconds after KRX.
YEAR_END_CLOSURES = frozenset({date(2026, 12, 31), date(2027, 1, 1)})


@dataclass(frozen=True)
class OpeningHours:
    preopen_close: time
    preopen_end: time
    auction: time
    regular: time
    nxt_pre: bool = True
    nxt_main: time = time(9)


_STANDARD = OpeningHours(time(8, 30), time(8, 40), time(8, 50), time(9))
_SPECIAL = {
    date(2027, 1, 4): OpeningHours(
        time(9, 30), time(9, 40), time(9, 50), time(10), nxt_pre=False, nxt_main=time(10, 0, 30),
    ),
}


def opening_hours(day: date) -> OpeningHours:
    return _SPECIAL.get(day, _STANDARD)


def closed_day(day: date) -> bool:
    return day.weekday() >= 5 or day in YEAR_END_CLOSURES


def delayed_open(day: date) -> bool:
    return day in _SPECIAL


def is_regular(local: datetime, *, include_close: bool = False) -> bool:
    """Check a local KRX clock. Closing prints count as evidence, never as new order time."""
    clock = local.time()
    return (
        not closed_day(local.date())
        and clock >= opening_hours(local.date()).regular
        and (clock < time(15, 30) or (include_close and clock == time(15, 30)))
    )


def valid_signal_exit(local: datetime) -> bool:
    """Allow the established late-close variant unless a normal close is confirmed."""
    return not closed_day(local.date()) and (
        local.time() == time(15, 19)
        or (not delayed_open(local.date()) and local.time() == time(16, 19))
    )


def regular_open(day: date) -> datetime:
    return datetime.combine(day, opening_hours(day).regular, tzinfo=KST)


def in_stock_review_window(local: datetime) -> bool:
    return timedelta(minutes=6) <= local - regular_open(local.date()) < timedelta(minutes=15)


def next_regular_open(local_now: datetime) -> datetime:
    day = local_now.date()
    if local_now >= regular_open(day):
        day += timedelta(days=1)
    while closed_day(day):
        day += timedelta(days=1)
    return regular_open(day)
