"""Same-host KIS REST admission shared with kai-trading-exec.

Keep this module identical to Exec's broker/kis_request_rate_limit.py. The
10/s real and 1/s demo ceilings are our conservative policy, not a provider SLA.
"""
from __future__ import annotations

from functools import lru_cache
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import stat
import subprocess
import sys
import time
from typing import NamedTuple


# A separate domestic ledger limit (EGW00215) applies within the REST budget.
# Allow 100 ms for variation between local send time and broker arrival.
LEDGER_INTERVAL_NS = 1_100_000_000


class KISRequestRateLimitError(RuntimeError):
    """The shared request budget cannot be proved safe; send nothing."""


class KISRequestWindowExpired(KISRequestRateLimitError):
    """All durable grants expired before dispatch. No HTTP request was sent."""


class KISRequestAdmissionTimeout(KISRequestRateLimitError):
    """The original admission deadline was exhausted."""


class KISRequestAdmission(NamedTuple):
    delay_seconds: float
    valid_until_ns: int | None = None

    def is_current(self) -> bool:
        return self.valid_until_ns is not None and time.monotonic_ns() <= self.valid_until_ns


@lru_cache(maxsize=1)
def _boot_identity() -> str:
    if sys.platform == 'darwin':
        result = subprocess.run(
            ['/usr/sbin/sysctl', '-n', 'kern.bootsessionuuid'],
            capture_output=True, text=True, check=True, timeout=2,
        )
        value = result.stdout.strip()
    else:
        value = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    if not value or len(value) > 128:
        raise ValueError('invalid boot identity')
    return value


def _open_private_directory(directory: Path) -> int:
    flags = os.O_RDONLY | getattr(os, 'O_DIRECTORY', 0) | getattr(os, 'O_NOFOLLOW', 0)
    descriptor = os.open(os.path.sep, flags)
    try:
        for index, component in enumerate(directory.parts[1:]):
            try:
                child = os.open(component, flags, dir_fd=descriptor)
            except FileNotFoundError:
                try:
                    os.mkdir(component, mode=0o700, dir_fd=descriptor)
                except FileExistsError:
                    pass
                child = os.open(component, flags, dir_fd=descriptor)
            info = os.fstat(child)
            final = index == len(directory.parts) - 2
            if (
                not stat.S_ISDIR(info.st_mode)
                or (final and (info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700))
                or (not final and info.st_mode & 0o022 and not info.st_mode & stat.S_ISVTX)
            ):
                os.close(child)
                raise ValueError('unsafe cache directory')
            os.close(descriptor)
            descriptor = child
        return descriptor
    except BaseException:
        os.close(descriptor)
        raise


def _discard_empty_initialization(descriptor: int, directory_descriptor: int, filename: str) -> None:
    try:
        info = os.fstat(descriptor)
        entry = os.stat(filename, dir_fd=directory_descriptor, follow_symlinks=False)
        if (
            info.st_size == 0 and info.st_nlink == 1
            and (entry.st_dev, entry.st_ino) == (info.st_dev, info.st_ino)
        ):
            os.unlink(filename, dir_fd=directory_descriptor)
    except OSError:
        # If cleanup itself fails, retain the file and keep later calls closed.
        pass


class KISRequestRateLimiter:
    """Admit at current monotonic time, never reserve future HTTP capacity."""

    def __init__(
        self, *, directory: str, environment: str, app_key: str,
        interval_seconds: float,
    ) -> None:
        self.directory = Path(directory).expanduser()
        if (
            environment not in {'real', 'demo'} or not isinstance(app_key, str) or not app_key
            or not self.directory.is_absolute() or self.directory == Path(os.path.sep)
            or isinstance(interval_seconds, bool) or not math.isfinite(interval_seconds)
            or interval_seconds < 0
        ):
            raise KISRequestRateLimitError('Shared KIS REST budget configuration is invalid')
        floor = 0.1 if environment == 'real' else 1.0
        self.interval_ns = math.ceil(max(floor, interval_seconds) * 1_000_000_000)
        self.scope = hashlib.sha256(
            f'kis-rest-rate-v1\0{environment}\0{app_key}'.encode('utf-8')
        ).hexdigest()
        self.filename = f'{environment}-{self.scope}.rest-rate.lock'

    @staticmethod
    def deadline_after(timeout_seconds: float) -> int:
        if isinstance(timeout_seconds, bool) or not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            raise KISRequestRateLimitError('Shared KIS REST admission timeout is invalid')
        return time.monotonic_ns() + math.ceil(timeout_seconds * 1_000_000_000)

    @staticmethod
    def remaining_seconds(deadline_ns: int | None) -> float:
        if deadline_ns is None:
            return math.inf
        remaining = (deadline_ns - time.monotonic_ns()) / 1_000_000_000
        if remaining <= 0:
            raise KISRequestAdmissionTimeout('Shared KIS REST admission timed out')
        return remaining

    def wait(self, *, timeout_seconds: float = 10.0, ledger_read: bool = False) -> KISRequestAdmission:
        deadline = self.deadline_after(timeout_seconds)
        retried_expired_window = False
        while True:
            self.remaining_seconds(deadline)
            try:
                admission = self.try_acquire_lease(deadline_ns=deadline, ledger_read=ledger_read)
            except KISRequestWindowExpired:
                # Re-enter through the persisted interval after releasing both locks.
                if retried_expired_window:
                    raise
                retried_expired_window = True
                continue
            remaining = self.remaining_seconds(deadline)
            if admission.delay_seconds == 0 and admission.is_current():
                self.remaining_seconds(deadline)
                return admission
            if admission.delay_seconds > 0:
                time.sleep(min(remaining, admission.delay_seconds))

    def try_acquire(self) -> float:
        """Return zero on admission, or a delay to recheck without holding a lock."""
        return self.try_acquire_lease().delay_seconds

    def try_acquire_lease(
        self, *, deadline_ns: int | None = None, ledger_read: bool = False,
    ) -> KISRequestAdmission:
        """A caller must recheck this immutable lease immediately before sending."""
        self.remaining_seconds(deadline_ns)
        directory_descriptor: int | None = None
        descriptor: int | None = None
        locked = False
        directory_locked = False
        created = False
        write_started = False
        try:
            boot = _boot_identity()
            self.remaining_seconds(deadline_ns)
            directory_descriptor = _open_private_directory(self.directory)
            try:
                # Serialize file initialization so another creator cannot mistake
                # a not-yet-written new file for a durable empty budget.
                fcntl.flock(directory_descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return KISRequestAdmission(0.01)
            directory_locked = True
            self.remaining_seconds(deadline_ns)
            flags = os.O_RDWR | getattr(os, 'O_NOFOLLOW', 0)
            try:
                descriptor = os.open(
                    self.filename, flags | os.O_CREAT | os.O_EXCL,
                    0o600, dir_fd=directory_descriptor,
                )
                created = True
            except FileExistsError:
                descriptor = os.open(self.filename, flags, dir_fd=directory_descriptor)
            info = os.fstat(descriptor)
            if (
                not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
                or stat.S_IMODE(info.st_mode) != 0o600 or info.st_nlink != 1
                or info.st_size > 4096
            ):
                raise ValueError('unsafe request budget file')
            try:
                fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return KISRequestAdmission(0.01)
            locked = True
            raw = os.pread(descriptor, 4097, 0)
            if not raw and not created:
                raise ValueError('existing request budget is empty')
            state = json.loads(raw) if raw else None
            if raw and not isinstance(state, dict):
                raise ValueError('request budget state must be an object')
            now = time.monotonic_ns()
            self.remaining_seconds(deadline_ns)
            ledger_until = 0
            if state is not None:
                checksum = state.pop('checksum', None)
                encoded = json.dumps(state, sort_keys=True, separators=(',', ':')).encode()
                if (
                    checksum != hashlib.sha256(encoded).hexdigest()
                    or state.get('schema_version') != 1 or state.get('scope') != self.scope
                    or not isinstance(state.get('boot_id'), str)
                    or type(state.get('last_started_ns')) is not int or state['last_started_ns'] < 0
                    or type(state.get('valid_until_ns')) is not int
                    or not 0 < state['valid_until_ns'] - state['last_started_ns'] <= 10_000_000
                    or type(state.get('interval_ns')) is not int or state['interval_ns'] <= 0
                ):
                    raise ValueError('invalid request budget state')
                if state['boot_id'] == boot:
                    if state['last_started_ns'] > now:
                        raise ValueError('request budget monotonic clock regressed')
                    # Older writers cannot identify their last request. Treat
                    # it as a possible ledger read through a rolling upgrade.
                    ledger_until = state.get('ledger_valid_until_ns', state['valid_until_ns'])
                    if type(ledger_until) is not int or not 0 <= ledger_until <= state['valid_until_ns']:
                        raise ValueError('invalid ledger admission timestamp')
                    remaining = state['valid_until_ns'] + max(self.interval_ns, state['interval_ns']) - now
                    if ledger_read and ledger_until:
                        remaining = max(remaining, ledger_until + LEDGER_INTERVAL_NS - now)
                    if remaining > 0:
                        return KISRequestAdmission(remaining / 1_000_000_000)
            restarted = state is not None and state['boot_id'] != boot
            for _ in range(3):
                self.remaining_seconds(deadline_ns)
                now = time.monotonic_ns()
                valid_until = now + 10_000_000
                record = {
                    'schema_version': 1, 'scope': self.scope, 'boot_id': boot,
                    'last_started_ns': now, 'valid_until_ns': valid_until,
                    'interval_ns': self.interval_ns,
                    'ledger_valid_until_ns': valid_until if ledger_read or restarted else ledger_until,
                }
                encoded = json.dumps(record, sort_keys=True, separators=(',', ':')).encode()
                record['checksum'] = hashlib.sha256(encoded).hexdigest()
                encoded = json.dumps(record, sort_keys=True, separators=(',', ':')).encode()
                write_started = True
                if os.pwrite(descriptor, encoded, 0) != len(encoded):
                    raise OSError('incomplete request budget write')
                os.ftruncate(descriptor, len(encoded))
                os.fsync(descriptor)
                self.remaining_seconds(deadline_ns)
                # Followers wait a full interval after the latest permitted send,
                # not a timestamp sampled before a possibly slow durable write.
                if time.monotonic_ns() <= valid_until:
                    if restarted:
                        return KISRequestAdmission((self.interval_ns + 10_000_000) / 1_000_000_000)
                    return KISRequestAdmission(0.0, valid_until)
            raise KISRequestWindowExpired('storage is too slow to prove current admission')
        except (OSError, ValueError, TypeError, AttributeError, subprocess.SubprocessError) as exc:
            raise KISRequestRateLimitError('Shared KIS REST request budget is unavailable') from exc
        finally:
            if descriptor is not None:
                try:
                    if created and locked and directory_locked and not write_started:
                        # Only this call's never-written inode may be removed;
                        # pre-existing empty/corrupt or written state is preserved.
                        _discard_empty_initialization(descriptor, directory_descriptor, self.filename)
                    if locked:
                        fcntl.flock(descriptor, fcntl.LOCK_UN)
                finally:
                    os.close(descriptor)
            if directory_descriptor is not None:
                try:
                    if directory_locked:
                        fcntl.flock(directory_descriptor, fcntl.LOCK_UN)
                finally:
                    os.close(directory_descriptor)
