"""nirs4all-recipes consumer bridge."""

from __future__ import annotations

import importlib
import types
from pathlib import Path

import pytest

from nirs4all_benchmarks.ingestion.recipes import list_recipes, register_recipe
from nirs4all_benchmarks.store import ArenaStore


class FakePipeline:
    descriptor = types.SimpleNamespace(name="Repo PLS")

    def recipe(self):
        return {
            "steps": [
                {"class": "n4m.roles.SNV"},
                {"model": "sklearn.cross_decomposition.PLSRegression", "params": {"n_components": 6}},
            ],
        }


def _install(monkeypatch: pytest.MonkeyPatch, **functions: object) -> None:
    fake = types.SimpleNamespace(**functions)
    monkeypatch.setattr(importlib, "import_module", lambda name: fake if name == "nirs4all_recipes" else None)


def test_register_recipe_registers_recipe_only(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    calls: list[dict[str, object]] = []

    def get_pipeline(name: str, **kwargs: object) -> FakePipeline:
        calls.append({"name": name, **kwargs})
        return FakePipeline()

    _install(monkeypatch, get_pipeline=get_pipeline)

    with ArenaStore(tmp_path / "arena") as store:
        result = register_recipe(
            store,
            "baseline-pls",
            collection_id="repo",
            target_datasets=["corn"],
            recipes_root=tmp_path / "recipes",
            cache_dir=tmp_path / "cache",
            verify=False,
        )

        planned = store.query_one("SELECT * FROM planned_runs")
        pipeline = store.query_one("SELECT * FROM pipeline_dags")

        assert result.kind == "pipeline"
        assert result.status == "registered"
        assert result.datasets[0]["status"] == "planned"
        assert store.count("executions") == 0
        assert planned is not None
        assert planned["source"] == "nirs4all-recipes:baseline-pls"
        assert pipeline is not None
        assert pipeline["human_label"] == "Repo PLS"

    assert calls == [
        {
            "name": "baseline-pls",
            "root": tmp_path / "recipes",
            "cache_dir": tmp_path / "cache",
            "verify": False,
            "with_artifacts": False,
        }
    ]


def test_list_recipes_is_lazy(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    calls: list[dict[str, object]] = []

    def get_pipeline_list(**kwargs: object) -> list[dict[str, str]]:
        calls.append(kwargs)
        return [{"id": "baseline-pls"}]

    _install(monkeypatch, get_pipeline_list=get_pipeline_list)

    assert list_recipes(recipes_root=tmp_path / "recipes", framework="nirs4all") == [{"id": "baseline-pls"}]
    assert calls == [
        {"framework": "nirs4all", "task": None, "tag": None, "kind": None, "trust": None, "root": tmp_path / "recipes"}
    ]


def test_register_recipe_errors_when_optional_dependency_missing(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    def fake_import_module(name: str):
        raise ModuleNotFoundError(name=name)

    monkeypatch.setattr(importlib, "import_module", fake_import_module)

    with ArenaStore(tmp_path / "arena") as store, pytest.raises(ImportError, match=r"nirs4all-benchmarks\[recipes\]"):
        register_recipe(store, "baseline-pls")
