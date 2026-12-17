"""Performance test helpers — CI-aware timing thresholds.

Usage in test files::

    from _perf_helpers import perf_threshold

    assert elapsed < perf_threshold(0.5), f"took {elapsed:.2f}s"
"""

from __future__ import annotations

import os
import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable

_CI_PERF_MULTIPLIER = float(os.environ.get("PYCYPHER_PERF_MULTIPLIER", "3.0"))
_IN_CI = os.environ.get("CI", "").lower() in ("true", "1", "yes")
# pytest-xdist sets PYTEST_XDIST_WORKER on worker processes
_IN_XDIST = "PYTEST_XDIST_WORKER" in os.environ
_XDIST_PERF_MULTIPLIER = float(
    os.environ.get("PYCYPHER_XDIST_PERF_MULTIPLIER", "2.0")
)


def perf_threshold(seconds: float) -> float:
    """Return *seconds* scaled up when running in CI or under heavy load.

    On a local machine this returns ``seconds`` unchanged.  In CI it returns
    ``seconds * _CI_PERF_MULTIPLIER`` (default 3x) to absorb variance from
    shared runners, parallel test sessions, and Python version differences.

    When running under pytest-xdist (parallel workers), applies a 2x
    multiplier to account for CPU contention between workers.

    Override the multiplier via ``PYCYPHER_PERF_MULTIPLIER=5.0`` if needed.
    """
    if _IN_CI:
        return seconds * _CI_PERF_MULTIPLIER
    if _IN_XDIST:
        return seconds * _XDIST_PERF_MULTIPLIER
    return seconds


def measure_speedup(
    baseline: Callable[[], object],
    candidate: Callable[[], object],
    *,
    rounds: int = 5,
) -> tuple[float, float, float]:
    """Time *baseline* against *candidate*, returning ``(base, cand, ratio)``.

    A speedup assertion taken from one sample of each side is not reliable
    under ``-n auto``. It is not a question of margin: the wall-clock ratio
    can invert outright if a worker is descheduled during one of the two
    measurements, which is why ``test_kleene_not_faster_than_apply`` failed a
    full parallel run while measuring 2.36x on an idle machine against a
    threshold of 1.05.

    Lowering the threshold is the wrong remedy -- it was tried on that test,
    taking it to 1.05x, and the test both kept flaking and stopped meaning
    anything. Measure better instead:

    * **Minimum, not mean.** Contention only ever adds time, so the smallest
      sample is the one least contaminated by it. An unlucky round cannot
      drag the result down, only fail to improve it.
    * **Interleaved.** Alternating the two keeps a slow patch of machine from
      landing on one side alone, which is precisely how a ratio inverts.

    Each callable is invoked ``rounds`` times and should perform enough work
    per call to be measurable -- loop internally rather than passing a single
    operation.

    Args:
        baseline: Zero-argument callable for the reference implementation.
        candidate: Zero-argument callable for the implementation under test.
        rounds: Interleaved timing rounds. Five is enough to stabilise the
            ratio to within a few percent in practice.

    Returns:
        ``(baseline_seconds, candidate_seconds, speedup)``, each time the
        fastest observed, and ``speedup`` their ratio. ``speedup`` is
        ``inf`` if the candidate was too fast to time.

    """
    best_baseline = best_candidate = float("inf")
    for _ in range(rounds):
        start = time.perf_counter()
        baseline()
        best_baseline = min(best_baseline, time.perf_counter() - start)

        start = time.perf_counter()
        candidate()
        best_candidate = min(best_candidate, time.perf_counter() - start)

    speedup = (
        best_baseline / best_candidate if best_candidate > 0 else float("inf")
    )
    return best_baseline, best_candidate, speedup


def measure_fastest(call: Callable[[], object], *, rounds: int = 5) -> float:
    """Seconds for the fastest of *rounds* invocations of *call*.

    The absolute-threshold counterpart to :func:`measure_speedup`, and the
    same reasoning: one sample of an absolute bound can be ruined by a single
    GC pause or scheduling stall, while the minimum cannot be made *better*
    by contention. Use with :func:`perf_threshold`, which widens the bound
    for CI and xdist; this narrows the noise the bound has to absorb.
    """
    best = float("inf")
    for _ in range(rounds):
        start = time.perf_counter()
        call()
        best = min(best, time.perf_counter() - start)
    return best
