"""Workspaces of nirs4all 1.11, read by the SDK."""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pytest

from nirs4all_benchmarks.adapters import WorkspaceAdapterError, workspace_to_exports


def test_scores_and_residuals_of_a_run(tmp_path: Path) -> None:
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


def test_run_with_several_targets_is_refused(tmp_path: Path) -> None:
    nirs4all = pytest.importorskip("nirs4all")
    from sklearn.cross_decomposition import PLSRegression

    spectra = np.random.default_rng(0).normal(size=(24, 6))
    nirs4all.run([{"model": PLSRegression(n_components=2)}], (spectra, spectra[:, :2]), workspace_path=str(tmp_path / "workspace"), verbose=0).close()
    with pytest.raises(WorkspaceAdapterError, match="workspace_multiple_targets_unsupported"):
        workspace_to_exports(tmp_path / "workspace")
