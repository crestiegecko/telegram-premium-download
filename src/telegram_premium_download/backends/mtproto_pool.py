"""Dynamic healthy-socket pool, burst-deduplicated AIMD, and hedged tail executor.

Replaces static ``conn_idx`` pinning and fixed concurrency in ``MediaPoolDownloader``:
  1. ``HealthySocketPool`` + ``SocketSlot``: picks the lowest-cost healthy socket
     ``(in_flight + 1) * ewma_latency * health_penalty``, immediately quarantines
     broken/reset sockets, and spawns deduplicated background replacements via
     ``opener`` (reusing the cached DC ``auth_key``).
  2. ``AdaptiveWindowController`` (AIMD): ``asyncio.Condition`` concurrency gate
     with brisk initial start, additive ramp after clean streaks, burst-deduplicated
     ``0.7x`` backoff on socket resets, and a pool-wide ``FloodWait`` pause gate.
  3. ``HedgedChunkExecutor``: tracks median chunk latency (``p50``); races a
     duplicate request on a distinct healthy socket when tail or mid-file chunks
     stall, cancels the loser cleanly, and guarantees zero double-writes.
"""

from __future__ import annotations

import asyncio
import logging
import math
import random
import statistics
import time
from collections import deque
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Any, TypeVar

from pyrogram import errors
from pyrogram.session.session import (
    Session,
    SessionState,
    TransportError,
    TransportFlood,
)

log = logging.getLogger(__name__)

T = TypeVar("T")


class SocketHealth(Enum):
    """Lifecycle and health state of a single MTProto socket slot."""

    HEALTHY = "healthy"
    DEGRADED = "degraded"  # 1 recent soft timeout/5xx; avoided when HEALTHY exists
    QUARANTINED = "quarantined"  # Reset/broken; never selected for dispatch
    REPLACING = "replacing"  # Background replacement session is starting
    RETIRED = "retired"  # Permanently retired


@dataclass(slots=True)
class SocketSlot:
    """Mutable health, latency, and load state for one socket slot in a pool."""

    slot_id: int
    session: Any
    health: SocketHealth = SocketHealth.HEALTHY
    in_flight: int = 0
    ewma_latency_s: float = 0.15
    consecutive_errors: int = 0
    total_resets: int = 0
    total_completed: int = 0
    last_error_at: float = 0.0
    quarantined_until: float = 0.0
    generation: int = 1


def is_session_ready(session: Any) -> bool:
    """Return True if ``session`` can accept an immediate RPC without blocking."""
    state = getattr(session, "state", None)
    if state is not None and isinstance(state, SessionState):
        if state != SessionState.STARTED:
            return False
    is_started = getattr(session, "is_started", None)
    if is_started is not None and hasattr(is_started, "is_set"):
        if not is_started.is_set():
            return False
    return True


def is_socket_fatal_error(exc: BaseException) -> bool:
    """Return True when ``exc`` indicates a broken/reset TCP socket or session."""
    if isinstance(
        exc,
        (
            ConnectionResetError,
            BrokenPipeError,
            ConnectionAbortedError,
            ConnectionRefusedError,
            TransportError,
        ),
    ):
        return True
    if isinstance(exc, (TimeoutError, asyncio.TimeoutError)):
        msg = str(exc).lower()
        if "session stopped" in msg or "not started" in msg or "connection lost" in msg:
            return True
    return False


def is_non_socket_rpc_error(exc: BaseException) -> bool:
    """Return True for logical Telegram RPC errors that do NOT mean a bad socket."""
    if isinstance(
        exc,
        (
            errors.FloodWait,
            errors.FloodPremiumWait,
            errors.FileMigrate,
            errors.FileReferenceExpired,
            errors.OffsetInvalid,
        ),
    ):
        return True
    if isinstance(exc, errors.RPCError) and not isinstance(
        exc, (errors.InternalServerError, errors.ServiceUnavailable)
    ):
        return True
    return False


async def invoke_session_once(session: Any, query: Any, *, timeout: float) -> Any:
    """Invoke ``query`` once on ``session`` without ``Session.invoke()``'s 15 s freeze.

    Uses ``DownloadSession.send_once()`` when available, direct ``Session.send()``
    for stock Kurigram ``Session``s (after checking ``is_started``), and
    ``session.invoke(..., retries=1)`` for lightweight test doubles.
    """
    send_once = getattr(session, "send_once", None)
    if callable(send_once):
        return await send_once(query, timeout=timeout)

    if isinstance(session, Session):
        if not is_session_ready(session):
            raise ConnectionResetError("MTProto session is not started")
        return await session.send(query, wait_response=True, timeout=timeout)

    return await session.invoke(
        query,
        retries=1,
        timeout=timeout,
        sleep_threshold=0,
        retry_delay=0.0,
    )


class HealthySocketPool:
    """Dynamic least-loaded scheduler over a pool of MTProto sessions for one DC."""

    def __init__(
        self,
        sessions: Sequence[Any],
        *,
        opener: Callable[[], Awaitable[Any]] | None = None,
        clock: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], Awaitable[Any]] = asyncio.sleep,
        max_consecutive_errors: int = 2,
        replace_backoff_base: float = 0.35,
        replace_backoff_max: float = 6.0,
        ewma_alpha: float = 0.25,
    ) -> None:
        if not sessions:
            raise ValueError("HealthySocketPool requires at least one session.")
        self._slots: list[SocketSlot] = [
            SocketSlot(slot_id=idx, session=sess) for idx, sess in enumerate(sessions)
        ]
        self._opener = opener
        self._clock = clock
        self._sleep = sleep_fn
        self._max_consecutive_errors = max(1, max_consecutive_errors)
        self._replace_backoff_base = replace_backoff_base
        self._replace_backoff_max = replace_backoff_max
        self._ewma_alpha = ewma_alpha

        self._slot_event = asyncio.Event()
        self._replacing_tasks: dict[int, asyncio.Task[None]] = {}
        self._owned_sessions: list[Any] = []
        self._retired_sessions: list[Any] = []
        self._closed = False
        self._total_resets = 0

    @property
    def slots(self) -> tuple[SocketSlot, ...]:
        return tuple(self._slots)

    @property
    def total_count(self) -> int:
        return len(self._slots)

    @property
    def healthy_count(self) -> int:
        return sum(
            1
            for s in self._slots
            if s.health in (SocketHealth.HEALTHY, SocketHealth.DEGRADED)
            and is_session_ready(s.session)
        )

    @property
    def strict_healthy_count(self) -> int:
        return sum(
            1
            for s in self._slots
            if s.health == SocketHealth.HEALTHY and is_session_ready(s.session)
        )

    @property
    def total_resets(self) -> int:
        return self._total_resets

    def _pool_median_latency(self) -> float:
        samples = [
            s.ewma_latency_s
            for s in self._slots
            if s.health == SocketHealth.HEALTHY and s.total_completed > 0
        ]
        return float(statistics.median(samples)) if samples else 0.15

    def _slot_score(self, slot: SocketSlot) -> float:
        health_penalty = 1.0 if slot.health == SocketHealth.HEALTHY else 4.0
        base = (slot.in_flight + 1) * max(slot.ewma_latency_s, 0.02) * health_penalty
        return base + random.uniform(0.0, 1e-6)

    def _notify_waiters(self) -> None:
        self._slot_event.set()

    def _refresh_readiness(self) -> None:
        now = self._clock()
        for slot in self._slots:
            if slot.health in (SocketHealth.HEALTHY, SocketHealth.DEGRADED):
                if not is_session_ready(slot.session):
                    self._quarantine_slot(
                        slot,
                        cooldown_s=self._replace_backoff_base,
                        count_reset=True,
                    )
            elif (
                slot.health == SocketHealth.QUARANTINED
                and slot.slot_id not in self._replacing_tasks
            ):
                if now >= slot.quarantined_until:
                    if self._opener is not None and not self._closed:
                        self._spawn_replacer(slot)
                    elif is_session_ready(slot.session):
                        # Fallback when no opener was provided (e.g. unit-test mocks).
                        slot.health = SocketHealth.DEGRADED
                        slot.consecutive_errors = 0

    def _quarantine_slot(
        self,
        slot: SocketSlot,
        *,
        cooldown_s: float,
        count_reset: bool,
    ) -> None:
        if slot.health in (SocketHealth.QUARANTINED, SocketHealth.REPLACING, SocketHealth.RETIRED):
            return
        slot.health = SocketHealth.QUARANTINED
        slot.quarantined_until = self._clock() + max(0.0, cooldown_s)
        if count_reset:
            slot.total_resets += 1
            self._total_resets += 1
        if self._opener is not None and not self._closed:
            self._spawn_replacer(
                slot, initial_delay=cooldown_s if cooldown_s > self._replace_backoff_base else 0.0
            )

    def _spawn_replacer(self, slot: SocketSlot, *, initial_delay: float = 0.0) -> None:
        if self._closed or self._opener is None:
            return
        existing = self._replacing_tasks.get(slot.slot_id)
        if existing is not None and not existing.done():
            return
        slot.health = SocketHealth.REPLACING
        task = asyncio.create_task(self._replace_slot_loop(slot, initial_delay=initial_delay))
        self._replacing_tasks[slot.slot_id] = task
        task.add_done_callback(lambda _t, sid=slot.slot_id: self._replacing_tasks.pop(sid, None))

    async def _stop_session_quietly(self, session: Any) -> None:
        try:
            await session.stop()
        except Exception:
            pass

    async def _replace_slot_loop(self, slot: SocketSlot, *, initial_delay: float = 0.0) -> None:
        assert self._opener is not None
        delay = initial_delay
        attempt = 0
        old_session = slot.session
        self._retired_sessions.append(old_session)
        asyncio.create_task(self._stop_session_quietly(old_session))

        while not self._closed:
            if delay > 0.0:
                await self._sleep(delay)
            if self._closed:
                return
            attempt += 1
            try:
                new_session = await self._opener()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.debug(
                    "Background replacement for slot %s failed (attempt %s): %s",
                    slot.slot_id,
                    attempt,
                    exc,
                )
                delay = min(
                    self._replace_backoff_base * (2 ** min(attempt - 1, 5)),
                    self._replace_backoff_max,
                )
                continue

            if self._closed:
                await self._stop_session_quietly(new_session)
                return

            self._owned_sessions.append(new_session)
            slot.session = new_session
            slot.generation += 1
            slot.in_flight = 0
            slot.consecutive_errors = 0
            slot.ewma_latency_s = self._pool_median_latency()
            slot.health = SocketHealth.HEALTHY
            slot.quarantined_until = 0.0
            self._slot_event.set()
            return

    def _pick_candidate(
        self, *, exclude: frozenset[int], strict_healthy: bool
    ) -> SocketSlot | None:
        self._refresh_readiness()
        allowed_states = (
            (SocketHealth.HEALTHY,)
            if strict_healthy
            else (SocketHealth.HEALTHY, SocketHealth.DEGRADED)
        )
        candidates = [
            s
            for s in self._slots
            if s.health in allowed_states
            and s.slot_id not in exclude
            and is_session_ready(s.session)
        ]
        if not candidates and not strict_healthy and exclude:
            candidates = [
                s for s in self._slots if s.health in allowed_states and is_session_ready(s.session)
            ]
        if not candidates:
            return None
        return min(candidates, key=self._slot_score)

    def try_acquire_distinct_healthy(self, exclude: frozenset[int]) -> SocketSlot | None:
        """Non-blocking acquisition of a distinct ``HEALTHY`` slot for hedging."""
        slot = self._pick_candidate(exclude=exclude, strict_healthy=True)
        if slot is None:
            return None
        slot.in_flight += 1
        return slot

    async def acquire_slot(
        self,
        *,
        exclude: frozenset[int] = frozenset(),
        wait_timeout: float = 10.0,
    ) -> SocketSlot:
        """Select the lowest-cost healthy socket and increment its ``in_flight`` count."""
        deadline = self._clock() + max(0.05, wait_timeout)
        while True:
            slot = self._pick_candidate(exclude=exclude, strict_healthy=False)
            if slot is not None:
                slot.in_flight += 1
                return slot

            remaining = deadline - self._clock()
            if remaining <= 0.0:
                raise ConnectionResetError(
                    "No healthy MTProto sockets available before acquire timeout"
                )

            # Wake either on replacement notification or when the earliest cooldown expires.
            next_wake = remaining
            now = self._clock()
            for s in self._slots:
                if s.health == SocketHealth.QUARANTINED and s.quarantined_until > now:
                    next_wake = min(next_wake, max(0.01, s.quarantined_until - now))

            self._slot_event.clear()
            slot = self._pick_candidate(exclude=exclude, strict_healthy=False)
            if slot is not None:
                slot.in_flight += 1
                return slot
            try:
                await asyncio.wait_for(self._slot_event.wait(), timeout=min(next_wake, 0.25))
            except TimeoutError:
                continue

    def record_success(
        self,
        slot: SocketSlot,
        latency_s: float,
        *,
        session: Any | None = None,
    ) -> None:
        """Decrement ``in_flight``, update EWMA latency, and promote DEGRADED -> HEALTHY."""
        if session is not None and slot.session is not session:
            return
        slot.in_flight = max(0, slot.in_flight - 1)
        slot.total_completed += 1
        slot.consecutive_errors = 0
        sample = max(latency_s, 0.001)
        if slot.total_completed == 1:
            slot.ewma_latency_s = sample
        else:
            alpha = self._ewma_alpha
            slot.ewma_latency_s = alpha * sample + (1.0 - alpha) * slot.ewma_latency_s
        if slot.health == SocketHealth.DEGRADED:
            slot.health = SocketHealth.HEALTHY
            self._notify_waiters()

    def release_cancelled(self, slot: SocketSlot, *, session: Any | None = None) -> None:
        """Release a cancelled in-flight slot (e.g. losing hedge) with zero error penalty."""
        if session is not None and slot.session is not session:
            return
        slot.in_flight = max(0, slot.in_flight - 1)

    def record_failure(
        self,
        slot: SocketSlot,
        exc: BaseException,
        *,
        fatal_socket: bool = False,
        session: Any | None = None,
    ) -> bool:
        """Decrement ``in_flight``, classify failure, and quarantine/replace if unhealthy.

        Returns ``True`` when the failure triggered a socket quarantine/reset.
        """
        if session is not None and slot.session is not session:
            return False

        slot.in_flight = max(0, slot.in_flight - 1)

        if not fatal_socket and is_non_socket_rpc_error(exc):
            return False

        slot.consecutive_errors += 1
        slot.last_error_at = self._clock()

        is_fatal = (
            fatal_socket
            or is_socket_fatal_error(exc)
            or slot.consecutive_errors >= self._max_consecutive_errors
        )

        if is_fatal:
            already_quarantined = slot.health in (
                SocketHealth.QUARANTINED,
                SocketHealth.REPLACING,
                SocketHealth.RETIRED,
            )
            cooldown = (
                max(2.0, self._replace_backoff_base)
                if isinstance(exc, TransportFlood)
                else self._replace_backoff_base
            )
            self._quarantine_slot(slot, cooldown_s=cooldown, count_reset=not already_quarantined)
            return not already_quarantined

        if slot.health == SocketHealth.HEALTHY:
            slot.health = SocketHealth.DEGRADED
        return False

    async def close(self) -> None:
        """Cancel background replacers and stop all replacement/retired sessions."""
        self._closed = True
        tasks = list(self._replacing_tasks.values())
        self._replacing_tasks.clear()
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

        to_stop = list(self._owned_sessions) + list(self._retired_sessions)
        self._owned_sessions.clear()
        self._retired_sessions.clear()
        if to_stop:
            await asyncio.gather(
                *(self._stop_session_quietly(s) for s in to_stop),
                return_exceptions=True,
            )


@dataclass(slots=True)
class AimdConfig:
    """Configuration for ``AdaptiveWindowController``."""

    min_window: int = 2
    initial_window: int = 8
    max_window: int = 16
    adaptive: bool = True
    fast_latency_floor_s: float = 0.8
    fast_latency_p50_mult: float = 2.0
    reset_backoff_factor: float = 0.70
    flood_backoff_factor: float = 0.50
    backoff_dedup_window_s: float = 0.35
    increase_cooldown_s: float = 1.50

    @classmethod
    def for_pool(
        cls,
        *,
        connections: int,
        pipeline: int,
        adaptive: bool = True,
        unknown_size: bool = False,
    ) -> AimdConfig:
        max_w = max(1, connections * pipeline)
        if not adaptive:
            return cls(
                min_window=max_w,
                initial_window=max_w,
                max_window=max_w,
                adaptive=False,
            )
        min_w = min(max_w, max(2, connections))
        init_w = min(max_w, max(min_w, max(8, connections * 4)))
        if unknown_size:
            init_w = min(init_w, max(min_w, 4))
        return cls(
            min_window=min_w,
            initial_window=init_w,
            max_window=max_w,
            adaptive=True,
        )


class AdaptiveWindowController:
    """Burst-deduplicated AIMD concurrency gate + pool-wide ``FloodWait`` pause."""

    def __init__(
        self,
        config: AimdConfig,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    ) -> None:
        self.config = config
        self._clock = clock
        self._sleep = sleep_fn

        self._max_window = max(1, config.max_window)
        self._min_window = max(1, min(self._max_window, config.min_window))
        start_w = config.initial_window if config.adaptive else self._max_window
        self._target_window = max(self._min_window, min(self._max_window, start_w))

        self._in_flight = 0
        self._clean_streak = 0
        self._last_backoff_at = -1e9
        self._latencies: deque[float] = deque(maxlen=32)

        self._slot_available = asyncio.Event()
        self._slot_available.set()
        self._flood_clear = asyncio.Event()
        self._flood_clear.set()
        self._flood_lock = asyncio.Lock()
        self._flood_wait_active = False
        self._active_flood_pauses = 0
        self._flood_until = 0.0

    @property
    def target_window(self) -> int:
        return self._target_window

    @property
    def in_flight(self) -> int:
        return self._in_flight

    @property
    def p50_latency_s(self) -> float:
        if len(self._latencies) < 3:
            return 0.25
        return float(statistics.median(self._latencies))

    @property
    def flood_remaining_s(self) -> float:
        if self._flood_until <= 0.0:
            return 0.0
        return max(0.0, self._flood_until - self._clock())

    @property
    def is_flood_paused(self) -> bool:
        return not self._flood_clear.is_set() or self.flood_remaining_s > 0.0

    def _notify_window(self) -> None:
        if self._in_flight < self._target_window:
            self._slot_available.set()

    async def acquire(self) -> None:
        """Wait for any pool-wide flood pause, then wait until ``in_flight < target_window``."""
        while True:
            if not self._flood_clear.is_set():
                await self._flood_clear.wait()

            if not self._flood_wait_active:
                rem = self.flood_remaining_s
                if rem > 0.0:
                    await self._sleep(rem)
                    if self._clock() < self._flood_until:
                        # Guard against mock sleep_fn that doesn't advance monotonic clock.
                        self._flood_until = 0.0

            if not self._flood_clear.is_set():
                continue

            if self._in_flight < self._target_window:
                self._in_flight += 1
                if self._in_flight >= self._target_window:
                    self._slot_available.clear()
                return

            self._slot_available.clear()
            await self._slot_available.wait()

    def release(self) -> None:
        """Decrement ``in_flight`` and wake waiting workers."""
        self._in_flight = max(0, self._in_flight - 1)
        self._notify_window()

    def on_chunk_success(self, latency_s: float) -> None:
        """Record a clean chunk latency and ramp window +1 after a clean streak."""
        sample = max(latency_s, 0.001)
        self._latencies.append(sample)

        if not self.config.adaptive or self._target_window >= self._max_window:
            return

        now = self._clock()
        if now - self._last_backoff_at < self.config.increase_cooldown_s:
            return

        threshold = max(
            self.config.fast_latency_floor_s,
            self.config.fast_latency_p50_mult * self.p50_latency_s,
        )
        if sample > threshold:
            self._clean_streak = 0
            return

        self._clean_streak += 1
        if self._clean_streak >= self._target_window:
            self._target_window = min(self._max_window, self._target_window + 1)
            self._clean_streak = 0
            self._notify_window()

    def on_socket_error(self) -> bool:
        """Burst-deduplicated ``0.7x`` backoff on socket reset/drop.

        Returns ``True`` if a backoff was applied (``False`` if deduplicated).
        """
        now = self._clock()
        if now - self._last_backoff_at < self.config.backoff_dedup_window_s:
            return False

        self._last_backoff_at = now
        self._clean_streak = 0
        if not self.config.adaptive:
            return False

        reduced = int(math.floor(self._target_window * self.config.reset_backoff_factor))
        self._target_window = max(self._min_window, reduced)
        return True

    def on_flood_wait(self, wait_seconds: float) -> None:
        """Halve window (when adaptive) and set pool-wide ``flood_until``."""
        now = self._clock()
        wait_s = max(0.0, float(wait_seconds))
        self._flood_until = max(self._flood_until, now + wait_s)
        self._clean_streak = 0

        if (
            self.config.adaptive
            and now - self._last_backoff_at >= self.config.backoff_dedup_window_s
        ):
            self._last_backoff_at = now
            reduced = int(math.floor(self._target_window * self.config.flood_backoff_factor))
            self._target_window = max(self._min_window, reduced)

    async def pause_for_flood(self, wait_seconds: float) -> None:
        """Apply flood backoff and pause ALL workers in the pool for ``wait_seconds``."""
        wait_s = max(0.0, float(wait_seconds))
        self._active_flood_pauses += 1
        self._flood_wait_active = True
        self._flood_clear.clear()
        self.on_flood_wait(wait_s)

        try:
            async with self._flood_lock:
                self._flood_until = self._clock() + wait_s
                await self._sleep(wait_s)
        finally:
            self._active_flood_pauses = max(0, self._active_flood_pauses - 1)
            if self._active_flood_pauses == 0:
                self._flood_until = 0.0
                self._flood_wait_active = False
                self._flood_clear.set()
                self._notify_window()


@dataclass(slots=True)
class HedgeConfig:
    """Configuration for tail and mid-file straggler request hedging."""

    enabled: bool = True
    min_delay_s: float = 1.5
    p50_multiplier: float = 3.0
    max_delay_s: float = 5.0
    midfile_min_delay_s: float = 3.5
    midfile_straggler_mult: float = 6.0


class HedgedChunkExecutor:
    """Executes a chunk fetch with optional speculative hedging across distinct sockets.

    Guarantees at most one winning result is returned to the caller (cancelling the
    losing task cleanly), preventing double disk writes and double byte counting.
    """

    def __init__(
        self,
        pool: HealthySocketPool,
        controller: AdaptiveWindowController,
        config: HedgeConfig | None = None,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._pool = pool
        self._controller = controller
        self.config = config or HedgeConfig()
        self._clock = clock
        self.hedged_requests = 0
        self.hedged_wins = 0

    def compute_delay(self, *, is_tail: bool) -> float:
        p50 = self._controller.p50_latency_s
        if is_tail:
            return min(
                self.config.max_delay_s,
                max(self.config.min_delay_s, self.config.p50_multiplier * p50),
            )
        return max(
            self.config.midfile_min_delay_s,
            self.config.midfile_straggler_mult * p50,
        )

    async def fetch_chunk(
        self,
        *,
        is_tail: bool,
        fetch_on_slot: Callable[[SocketSlot], Awaitable[T]],
        exclude: frozenset[int] = frozenset(),
        wait_timeout: float = 10.0,
    ) -> tuple[T, bool]:
        """Fetch one chunk, hedging onto a distinct healthy socket on stall.

        Returns ``(result, hedge_won)``.
        """
        primary_slot = await self._pool.acquire_slot(exclude=exclude, wait_timeout=wait_timeout)
        primary_session = primary_slot.session

        async def _run_on_slot(slot: SocketSlot, orig_session: Any) -> T:
            t0 = self._clock()
            try:
                value = await fetch_on_slot(slot)
            except asyncio.CancelledError:
                self._pool.release_cancelled(slot, session=orig_session)
                raise
            except BaseException as exc:
                was_reset = self._pool.record_failure(slot, exc, session=orig_session)
                if was_reset:
                    self._controller.on_socket_error()
                raise
            else:
                dt = max(self._clock() - t0, 1e-6)
                self._pool.record_success(slot, dt, session=orig_session)
                self._controller.on_chunk_success(dt)
                return value

        primary_task: asyncio.Task[T] = asyncio.create_task(
            _run_on_slot(primary_slot, primary_session)
        )
        hedge_task: asyncio.Task[T] | None = None

        try:
            if (
                not self.config.enabled
                or self._pool.strict_healthy_count < 2
                or self._controller.is_flood_paused
            ):
                return await primary_task, False

            hedge_delay = self.compute_delay(is_tail=is_tail)
            done, _ = await asyncio.wait({primary_task}, timeout=hedge_delay)
            if primary_task in done:
                return primary_task.result(), False

            if self._controller.is_flood_paused:
                return await primary_task, False

            hedge_slot = self._pool.try_acquire_distinct_healthy(
                exclude | frozenset({primary_slot.slot_id})
            )
            if hedge_slot is None:
                return await primary_task, False

            self.hedged_requests += 1
            hedge_task = asyncio.create_task(_run_on_slot(hedge_slot, hedge_slot.session))

            done, pending = await asyncio.wait(
                {primary_task, hedge_task},
                return_when=asyncio.FIRST_COMPLETED,
            )

            # Check whether any completed task succeeded first.
            winner: asyncio.Task[T] | None = None
            first_exc: BaseException | None = None
            for task in done:
                exc = task.exception()
                if exc is None:
                    winner = task
                    break
                if first_exc is None:
                    first_exc = exc

            if winner is not None:
                for other in pending:
                    other.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
                hedge_won = winner is hedge_task
                if hedge_won:
                    self.hedged_wins += 1
                return winner.result(), hedge_won

            # First finisher failed: abort immediately on logical/control RPC errors,
            # otherwise let the surviving racer finish.
            assert first_exc is not None
            if (
                not pending
                or is_non_socket_rpc_error(first_exc)
                or not isinstance(
                    first_exc,
                    (OSError, TimeoutError, asyncio.TimeoutError, TransportError, errors.RPCError),
                )
            ):
                for other in pending:
                    other.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
                raise first_exc

            survivor = next(iter(pending))
            value = await survivor
            hedge_won = survivor is hedge_task
            if hedge_won:
                self.hedged_wins += 1
            return value, hedge_won
        except BaseException:
            for task in (primary_task, hedge_task):
                if task is not None and not task.done():
                    task.cancel()
            unfinished = [t for t in (primary_task, hedge_task) if t is not None]
            if unfinished:
                await asyncio.gather(*unfinished, return_exceptions=True)
            raise
