"""Dual-compatibility adapters: nirs4all workspace, dag-ml bundle, .n4a."""

from __future__ import annotations

from pathlib import Path

from nirs4all_benchmarks.adapters import (
    bundle_to_export,
    extract_n4a_recipe,
    n4a_pipeline_identity,
    workspace_to_exports,
)
from nirs4all_benchmarks.ingestion import IngestionPolicy, ingest_export
from nirs4all_benchmarks.store import ArenaStore


def _make_workspace(workspace_runs, root: Path) -> Path:
    ws = root / "workspace"
    ws.mkdir()
    steps = [{"class": "sklearn.preprocessing.StandardScaler"},
             {"model": {"class": "sklearn.cross_decomposition.PLSRegression", "params": {"n_components": 10}}}]
    workspace_runs[ws] = [{
        "pipeline_id": "p1", "name": "PLS", "steps": steps, "dataset_name": "corn",
        "dataset_hash": "a" * 64, "source_sha256": "b" * 64,
        "predictions": [
            {"model_id": "pls", "model_name": "PLS", "fold_id": f"fold{f}", "partition": "val",
             "metric": "rmse", "task_type": "regression", "n_samples": 3, "n_features": 700,
             "scores": {"val": {"rmse": 0.7, "r2": 0.8}}, "arrays_present": True,
             "y_true": [10.0, 11.0, 12.0], "y_pred": [10.1, 10.8, 12.3],
             "sample_indices": [f * 3, f * 3 + 1, f * 3 + 2]}
            for f in range(3)
        ],
    }]
    return ws


def test_adapter_a_workspace(tmp_path, workspace_runs):
    ws = _make_workspace(workspace_runs, tmp_path)
    exps = workspace_to_exports(ws)
    assert len(exps) == 1
    exp = exps[0]
    assert exp.residuals.key == "positional"  # degraded keying (no stable sample id)
    assert all(value is None for value in exp.leakage_attestation.model_dump().values())  # no factual attestation
    assert exp.cv.n_folds is None  # Observed folds do not define the expected total.
    assert exp.task.target_name is None
    assert exp.refit.strategy == "unreported"
    with ArenaStore(tmp_path / "arena") as store:
        res = ingest_export(store, exp, policy=IngestionPolicy(collection_id="ws"))
        assert res.status == "committed"
        assert store.count("metric_observations") > 0
        import pytest

        from nirs4all_benchmarks.store import Queries
        with pytest.raises(ValueError, match="positional"):
            Queries(store).residual_compare(res.execution_hash, res.execution_hash)


def test_workspace_missing_identity_and_failed_run_refusal(tmp_path, workspace_runs):
    import pytest

    workspace = _make_workspace(workspace_runs, tmp_path)
    run, = workspace_runs[workspace]
    run["dataset_hash"] = None
    with pytest.raises(ValueError, match="dataset_identity_required"):
        workspace_to_exports(workspace)
    run.update(dataset_hash="a" * 64, predictions=[])
    with pytest.raises(ValueError, match="failed_run_identity_required"):
        workspace_to_exports(workspace)
    run.update(task_hash="b" * 64, dataset_variant_hash="c" * 64, status="failed",
               terminal_status="incomplete", task_type="regression")
    export = workspace_to_exports(workspace)[0]
    with ArenaStore(tmp_path / "arena") as store:
        result = ingest_export(store, export)
        assert result.status == "committed" and result.terminal_status == "incomplete"
        assert not export.scores.observations


def test_adapter_b_bundle(tmp_path: Path):
    bundle = {
        "selected_variant_id":"selected", "bundle_id": "b1", "schema_version": 1, "graph_fingerprint": "a" * 64,
        "campaign_fingerprint": "c" * 64, "controller_fingerprint": "d" * 64, "unsafe_flags": [],
        "refit_artifacts": [{"id": "r1"}],
        "prediction_caches": [{"variant_label":"selected", "partition": "validation", "fold_id": "fold0",
                               "sample_ids": ["s1", "s2", "s3"], "values": [10.1, 10.9, 12.2],
                               "y_true": [10.0, 11.0, 12.0]}],
        "metadata": {"label": "dagml-pls"},
    }
    reports = [{"variant_label":"selected", "partition": "validation", "level": "macro", "metrics": {"rmse": 0.31, "r2": 0.86}}]
    exp = bundle_to_export(bundle, metric_reports=reports, n_samples=3, n_features=700,
                           dataset_envelope={"dataset_fingerprint": "e" * 64},
                           task={"task_hash": "f" * 64, "task_type": "regression"},
                           dataset_variant={"dataset_variant_hash": "1" * 64},
                           graph={"nodes":[{"node_id":"m","role":"model","operator":"synthetic.DAG"}]},
                           identity_basis={key:{"kind":"owner_reported","owner":"synthetic-adapter"} for key in
                                           ("dataset_fingerprint","task_hash","dataset_variant_hash")})
    assert exp.residuals.key == "sample_id"  # native sample keying
    assert all(value is None for value in exp.leakage_attestation.model_dump().values())  # bundle presence is no attestation
    assert exp.execution.terminal_status is None
    assert exp.dataset.visibility == "unreported"
    assert exp.pipeline.engine_graph_fingerprint == "a" * 64
    with ArenaStore(tmp_path / "arena") as store:
        res = ingest_export(store, exp, policy=IngestionPolicy(collection_id="dagml", collection_kind="benchmark_release"))
        assert res.status == "quarantined"


def test_n4a_recipe_strips_weights(archive_graph):
    recipe = extract_n4a_recipe(archive_graph)
    assert len(recipe["nodes"]) == 2
    assert recipe["pipeline"]["edges"][0]["src"] == "a"
    assert recipe["stripped_artifacts"] == ["model"]
    assert len(n4a_pipeline_identity(archive_graph).pipeline_dag_hash) == 64


def test_inspect_archive_command(archive_graph):
    from typer.testing import CliRunner

    from nirs4all_benchmarks.cli import app

    result = CliRunner().invoke(app, ["inspect-n4a", str(archive_graph)])
    assert result.exit_code == 0, result.exception
    assert "nodes: 2" in result.output
    assert n4a_pipeline_identity(archive_graph).pipeline_dag_hash in result.output.replace("\n", "")
