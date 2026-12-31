#!/usr/bin/env python3
"""Concurrency sweep for GET /api/fs/stat.

Reproduces the measurement in docs/fs-stat-diagnosis.md §10. The endpoint's
latency is flat in concurrency up to a point and then steps up; the step is the
signal, because it means results are crossing a replay round rather than that
the probe itself got slower.

The pass criterion is the `slow` column, not p50. A request is slow when it
exceeds --slow-ms (default 1400ms: one 1s replay round above the ~1s baseline).
Before the fix in §3 the slow count was exactly n-32 at every concurrency above
32; after it, zero.

The default concurrency list stops at 48 on purpose. Above that the sweep
measures a *different*, still-unfixed defect (§4, serial result persistence),
so a failure there is not a regression in the replay batching.

Exit status is 0 only when no request was slow, so this can gate CI.

    # local stack, no auth
    scripts/perf/fs_stat_sweep.py --base http://localhost:8080

    # remote, authenticated, against a path that does not exist
    scripts/perf/fs_stat_sweep.py --base https://dataflux.example.com \\
        --session "$DM_SESSION" --fs '深圳万国:' --remote /mnt/public-data \\
        --region idc --unique
"""

import argparse
import collections
import math
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

# Concurrency levels from the diagnosis. 32 is where the old replay batch
# boundary sat, 40/48 are where the n-32 slow count used to be visible.
DEFAULT_CONCURRENCY = "1,4,8,12,16,20,24,28,32,40,48"

# A level with fewer requests than this cannot produce a meaningful p90, so
# low concurrency levels are padded rather than run at their own width.
MIN_REQUESTS = 16


def probe(base, session, fs, remote, region, timeout):
    """Issue one stat request. Returns (status, latency_ms, detail).

    A transport failure is a data point, not a crash: it is reported with
    status -1 so one dead connection does not abort the whole level.
    """
    query = urllib.parse.urlencode({"fs": fs, "remote": remote, "region": region})
    headers = {"Cookie": f"dm_session={session}"} if session else {}
    request = urllib.request.Request(f"{base}/api/fs/stat?{query}", headers=headers)
    started = time.perf_counter()
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            response.read()
            return response.status, (time.perf_counter() - started) * 1000, ""
    except urllib.error.HTTPError as err:
        return err.code, (time.perf_counter() - started) * 1000, err.read().decode()[:120]
    except Exception as err:  # noqa: BLE001 - see docstring
        return -1, (time.perf_counter() - started) * 1000, repr(err)[:120]


def percentile(sorted_values, p):
    """Nearest-rank percentile over an already-sorted list.

    Nearest rank is ceil(p/100 * n) - 1, not round(p/100 * (n-1)). The two
    differ by a whole sample at the sizes this sweep runs: at n=48 the p90
    is index 43, while the round() form lands on 42; at n=16 the p50 is
    index 7, while round() lands on 8 (and round() is also banker's
    rounding, so it picks the upper median on even n).
    """
    index = math.ceil(p / 100 * len(sorted_values)) - 1
    return sorted_values[max(0, min(len(sorted_values) - 1, index))]


def parse_concurrency(text):
    """Parse --concurrency, reporting bad input as a usage error.

    Used as the argument's type, so every failure has to be an
    ArgumentTypeError: a bare ValueError from int() is caught by argparse but
    reported as "invalid parse_concurrency value", naming this function
    instead of the offending string.
    """
    try:
        levels = [int(part) for part in text.split(",") if part.strip()]
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"not a comma separated list of integers: {text!r}"
        ) from None
    if not levels:
        raise argparse.ArgumentTypeError("at least one concurrency level is required")
    if any(level < 1 for level in levels):
        raise argparse.ArgumentTypeError("concurrency levels must be >= 1")
    return levels


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--base", default="http://localhost:8080", help="API origin (default: %(default)s)")
    parser.add_argument("--session", default="", help="dm_session cookie value; omit for an unauthenticated stack")
    parser.add_argument("--fs", default="test:", help="fs parameter (default: %(default)s)")
    parser.add_argument("--remote", default="/tmp", help="remote parameter (default: %(default)s)")
    parser.add_argument("--region", default="idc", help="region parameter (default: %(default)s)")
    parser.add_argument(
        "--concurrency",
        type=parse_concurrency,
        default=DEFAULT_CONCURRENCY,
        help="comma separated levels (default: %(default)s)",
    )
    parser.add_argument("--requests", type=int, default=0, help="requests per level; 0 means max(concurrency, %d)" % MIN_REQUESTS)
    parser.add_argument("--slow-ms", type=float, default=1400.0, help="slow-request threshold (default: %(default)s)")
    parser.add_argument("--settle", type=float, default=1.0, help="seconds to idle between levels (default: %(default)s)")
    parser.add_argument("--timeout", type=float, default=90.0, help="per-request timeout in seconds (default: %(default)s)")
    parser.add_argument(
        "--unique",
        action="store_true",
        help="append a per-request nonce to --remote, so every probe targets a path that does not exist",
    )
    args = parser.parse_args()

    levels = args.concurrency
    print(
        f"base={args.base} fs={args.fs!r} remote={args.remote!r} region={args.region!r} "
        f"slow>{args.slow_ms:.0f}ms unique={args.unique}",
        flush=True,
    )
    print(f"{'conc':>5} {'n':>4} {'wall':>7} {'p50':>7} {'p90':>7} {'max':>7} {'slow':>5}  status", flush=True)

    total_slow = 0
    total_failed = 0
    for concurrency in levels:
        requests = args.requests or max(concurrency, MIN_REQUESTS)
        # Every probe in a --unique level needs its own path, so the nonce is
        # derived from the request index rather than the clock.
        def run(index, level=concurrency):
            remote = args.remote
            if args.unique:
                remote = f"{args.remote.rstrip('/')}/sweep-{level}-{index}-{time.time_ns()}"
            return probe(args.base, args.session, args.fs, remote, args.region, args.timeout)

        started = time.time()
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            rows = list(pool.map(run, range(requests)))
        wall = time.time() - started

        latencies = sorted(row[1] for row in rows)
        statuses = collections.Counter(row[0] for row in rows)
        slow = [row for row in rows if row[1] > args.slow_ms]
        total_slow += len(slow)
        # A non-200 is a failure even when it was fast: the endpoint answers
        # 504 for a probe that timed out and 5xx for a broken stack, and both
        # would otherwise pass a latency-only gate.
        failed = [row for row in rows if row[0] != 200]
        total_failed += len(failed)
        print(
            f"{concurrency:>5} {requests:>4} {wall:>6.1f}s {percentile(latencies, 50):>7.0f} "
            f"{percentile(latencies, 90):>7.0f} {latencies[-1]:>7.0f} {len(slow):>5}  {dict(statuses)}",
            flush=True,
        )
        # The bodies are the only way to tell a real answer from an error page
        # that still returned 200, so surface them when anything went wrong.
        for row in (failed + slow)[:5]:
            print(f"        slow {row[1]:.0f}ms status={row[0]} {row[2]}", flush=True)
        time.sleep(args.settle)

    print(f"\ntotal slow requests: {total_slow}, total failures: {total_failed}", flush=True)
    return 1 if total_slow or total_failed else 0


if __name__ == "__main__":
    sys.exit(main())
