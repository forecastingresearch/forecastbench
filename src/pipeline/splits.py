"""The splits: the keys of the tasks a benchmark's step runs as, one task per key."""

from core.benchmark import Benchmark
from core.protocols import Deps


def models(benchmark: Benchmark, deps: Deps) -> list[str]:
    """Return the benchmark's model runs, one task each, in its order.

    Args:
      benchmark (Benchmark): The benchmark
      deps (Deps): Not read
    """
    return list(benchmark.models)


def rounds(benchmark: Benchmark, deps: Deps) -> list[str]:
    """Return the benchmark's rounds, one task each: the folders of its forecast sets, sorted.

    Every round is listed, however young: the step decides what a round needs before it resolves.

    Args:
      benchmark (Benchmark): The benchmark
      deps (Deps): The storage its forecast sets are read from
    """
    return deps.benchmark_storage.read_forecast_rounds(benchmark.name)


def leaderboards(benchmark: Benchmark, deps: Deps) -> list[str]:
    """Return the names of the benchmark's leaderboards, one task each, in its order.

    Args:
      benchmark (Benchmark): The benchmark
      deps (Deps): Not read
    """
    return [spec.name for spec in benchmark.leaderboards]
