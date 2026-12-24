"""Workspaces of nirs4all 1.11: Core projects, read by the SDK."""

from __future__ import annotations

import importlib
import types
from pathlib import Path

import numpy as np
import pytest

from nirs4all_benchmarks.adapters import WorkspaceAdapterError, workspace_to_exports

RUN_SHA256 = "a" * 64
RECIPE = '["sklearn.preprocessing.StandardScaler", {"model": {"class": "sklearn.cross_decomposition.PLSRegression"}}]'


def _row(fold_id: str, partition: str, indices: list[int], rmse: float, targets: int = 1) -> dict[str, object]:
    truth = np.asarray(indices, dtype=float)
    if targets > 1:
        truth = np.stack([truth] * targets, axis=1)
    return {
        "pipeline_id": "p", "chain_id": "c", "prediction_id": f"{fold_id}-{partition}", "dataset_name": "corn",
        "model_name": "PLSRegression", "branch_id": None, "task_type": "regression", "metric": "rmse",
        "fold_id": fold_id, "partition": partition, "n_samples": len(indices), "n_features": 5,
        "scores": {partition: {"rmse": rmse, "rmse:y": rmse}},
        "sample_indices": np.asarray(indices), "y_true": truth, "y_pred": truth + 0.5, "y_proba": None,
        "result_metadata": {"workspace_run": {"workspace_id": "w", "run_id": "r", "sha256": RUN_SHA256}},
    }


def _project(monkeypatch: pytest.MonkeyPatch, root: Path, rows: list[dict[str, object]]) -> Path:
    """Stand in for the SDK reader, with the fields that ``WorkspaceStore`` returns."""
    pipeline = {
        "pipeline_id": "p", "run_id": "r", "name": "config_1", "dataset_name": "corn", "dataset_hash": "b" * 64,
        "status": "completed", "expanded_config": RECIPE, "original_template": RECIPE,
    }

    class Store:
        @classmethod
        def open_readonly(cls, path: Path) -> Store:
            assert path == root
            return cls()

        def __enter__(self) -> Store:
            return self

        def __exit__(self, *_: object) -> None:
            pass

        def list_pipelines(self) -> object:
            return types.SimpleNamespace(to_dicts=lambda: [pipeline])

        def iter_prediction_records(self, *, load_arrays: bool) -> object:
            assert load_arrays
            return iter(rows)

    root.mkdir()
    (root / "catalog.sqlite").touch()
    module = types.SimpleNamespace(WorkspaceStore=Store)
    monkeypatch.setattr(importlib, "import_module", lambda name: module)
    return root


def test_project_gives_scores_and_residuals(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    rows = [_row("0", "val", [0, 1], 0.5), _row("1", "val", [2, 3], 0.7), _row("final", "test", [0, 1], 0.6)]
    [export] = workspace_to_exports(_project(monkeypatch, tmp_path / "workspace", rows))
    manifest = export.to_manifest()
    assert [(o["metric_name"], o["metric_value"], o["scope"], o["partition"]) for o in manifest["scores"]["observations"]] == [
        ("rmse", 0.5, "cv", "validation"), ("rmse", 0.7, "cv", "validation"), ("rmse", 0.6, "refit", "test"),
    ]
    assert [row["residual"] for row in manifest["residuals"]["inline"]] == [-0.5] * 6
    assert manifest["dataset"]["dataset_fingerprint"] == "b" * 64
    assert manifest["provenance"]["workspace_source"]["sha256"] == RUN_SHA256


def test_project_with_several_targets_is_refused(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    root = _project(monkeypatch, tmp_path / "workspace", [_row("0", "val", [0, 1], 0.5, targets=2)])
    with pytest.raises(WorkspaceAdapterError, match="workspace_multiple_targets_unsupported"):
        workspace_to_exports(root)


def test_project_needs_the_sdk(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    root = _project(monkeypatch, tmp_path / "workspace", [])

    def missing(name: str) -> None:
        raise ModuleNotFoundError(name=name)

    monkeypatch.setattr(importlib, "import_module", missing)
    with pytest.raises(WorkspaceAdapterError, match="workspace_project_requires_nirs4all"):
        workspace_to_exports(root)


def test_project_of_the_installed_sdk(tmp_path: Path) -> None:
    nirs4all = pytest.importorskip("nirs4all")
    from sklearn.cross_decomposition import PLSRegression
    from sklearn.model_selection import KFold

    rng = np.random.default_rng(0)
    spectra = rng.normal(size=(24, 6))
    result = nirs4all.run(
        [KFold(n_splits=3), {"model": PLSRegression(n_components=2)}], (spectra, spectra[:, 0]),
        workspace_path=str(tmp_path / "workspace"), verbose=0,
    )
    expected = result.cv_best_score
    result.close()
    [export] = workspace_to_exports(tmp_path / "workspace")
    residuals = [row for row in export.to_manifest()["residuals"]["inline"]
                 if row["scope"] == "cv" and row["partition"] == "validation"]
    assert sorted(int(row["sample_id"].removeprefix("pos_")) for row in residuals) == list(range(24))
    assert np.sqrt(np.mean([row["residual"] ** 2 for row in residuals])) == pytest.approx(expected, rel=1e-9)
