"""Shared fixtures: seeded small datasets, their logs and oracles."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field, replace
from pathlib import Path

import polars as pl
import pytest

from killpoint.config import RunConfig, SynthConfig
from killpoint.log import PartitionedLog
from killpoint.oracle import OracleResult, oracle_for_log, read_log_frame
from killpoint.synth import Dataset, generate, produce_to_log

REBALANCE_EVERY = 12


@dataclass
class Env:
    seed: int
    dataset: Dataset
    log_path: Path
    oracle: OracleResult
    records: pl.DataFrame
    _oracles: dict[RunConfig, OracleResult] = field(default_factory=dict)

    def oracle_for(self, cfg: RunConfig) -> OracleResult:
        """The oracle that replays the group exactly as `cfg` runs it."""
        key = replace(cfg, mode=RunConfig().mode)
        if key not in self._oracles:
            self._oracles[key] = oracle_for_log(self.log_path, self.rated, key)
        return self._oracles[key]

    @property
    def rated(self) -> dict[str, int]:
        return self.dataset.rated_w

    @property
    def truth(self) -> dict:
        return self.dataset.truth


@pytest.fixture(scope="session")
def make_env(tmp_path_factory: pytest.TempPathFactory) -> Callable[[int], Env]:
    cache: dict[int, Env] = {}

    def build(seed: int = 1) -> Env:
        if seed not in cache:
            ds = generate(SynthConfig.small(seed))
            path = tmp_path_factory.mktemp(f"log{seed}") / "log.db"
            log = PartitionedLog(path, partitions=ds.truth["partitions"])
            produce_to_log(ds, log)
            log.close()
            cache[seed] = Env(
                seed, ds, path, oracle_for_log(path, ds.rated_w), read_log_frame(path)
            )
        return cache[seed]

    return build


@pytest.fixture
def env(make_env: Callable[[int], Env]) -> Env:
    return make_env(1)
