"""Circuit breaker with closed/open/half-open states. Phase 0.

.. deprecated::
    This is an in-process, single-instance circuit breaker. State is NOT shared
    across Celery workers. Use ``shared.connectors.circuit_breaker.RedisCircuitBreaker``
    for all production code. Importing this module in a service will silently break
    cross-worker state sharing.
"""
import warnings

warnings.warn(
    "shared.core.circuit_breaker is deprecated. "
    "Use shared.connectors.circuit_breaker.RedisCircuitBreaker instead. "
    "This in-process breaker does not share state across workers.",
    DeprecationWarning,
    stacklevel=2,
)

import time
from dataclasses import dataclass, field
from enum import StrEnum

from shared.core.logging import get_logger

logger = get_logger(__name__)


class CircuitState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass
class CircuitBreaker:
    """
    Per-connector circuit breaker.
    Opens after `failure_threshold` consecutive failures.
    Transitions to HALF_OPEN after `recovery_timeout` seconds.
    """

    name: str
    failure_threshold: int = 5
    recovery_timeout: float = 60.0

    _state: CircuitState = field(default=CircuitState.CLOSED, init=False)
    _failure_count: int = field(default=0, init=False)
    _opened_at: float = field(default=0.0, init=False)

    @property
    def state(self) -> CircuitState:
        if self._state == CircuitState.OPEN:
            if time.monotonic() - self._opened_at >= self.recovery_timeout:
                self._state = CircuitState.HALF_OPEN
        return self._state

    def record_success(self) -> None:
        self._failure_count = 0
        self._state = CircuitState.CLOSED

    def record_failure(self) -> None:
        self._failure_count += 1
        if self._failure_count >= self.failure_threshold:
            self._state = CircuitState.OPEN
            self._opened_at = time.monotonic()
            logger.warning(
                "Circuit breaker [%s] OPENED after %d failures",
                self.name, self._failure_count,
            )

    def is_open(self) -> bool:
        return self.state == CircuitState.OPEN
