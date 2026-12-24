"""Dual-compatibility adapters: nirs4all workspace, dag-ml bundle, .n4a."""

from __future__ import annotations

import json
import sqlite3
import zipfile
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from nirs4all_benchmarks.adapters import (
    bundle_to_export,
    extract_n4a_recipe,
    n4a_pipeline_identity,
    workspace_to_exports,
)
from nirs4all_benchmarks.ingestion import IngestionPolicy, ingest_export
from nirs4all_benchmarks.store import ArenaStore


def _make_workspace(root: Path) -> Path:
    ws = root / "workspace"
    (ws / "arrays").mkdir(parents=True)
    conn = sqlite3.connect(str(ws / "store.sqlite"))
    conn.executescript(
        """
        CREATE TABLE pipelines(pipeline_id TEXT, name TEXT, expanded_config TEXT, dataset_name TEXT,
                               dataset_hash TEXT, metric TEXT);
        CREATE TABLE predictions(prediction_id TEXT, pipeline_id TEXT, dataset_name TEXT, model_name TEXT,
                                 fold_id TEXT, partition TEXT, val_score REAL, metric TEXT, task_type TEXT,
                                 n_samples INT, n_features INT, scores TEXT);
        """
    )
    steps = json.dumps([{"class": "sklearn.preprocessing.StandardScaler"},
                        {"model": {"class": "sklearn.cross_decomposition.PLSRegression"}, "params": {"n_components": 10}}])
    conn.execute("INSERT INTO pipelines VALUES (?,?,?,?,?,?)", ("p1", "PLS", steps, "corn", "a" * 64, "rmse"))
    rows = []
    for f in range(3):
        pid = f"pred_{f}"
        conn.execute("INSERT INTO predictions VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                     (pid, "p1", "corn", "PLS", f"fold{f}", "validation", 0.7, "rmse", "regression", 30, 700,
                      json.dumps({"rmse": 0.7, "r2": 0.8})))
        rows.append({"prediction_id": pid, "y_true": [10.0, 11.0, 12.0], "y_pred": [10.1, 10.8, 12.3],
                     "sample_indices": [f * 3, f * 3 + 1, f * 3 + 2]})
    conn.commit()
    conn.close()
    schema = pa.schema([("prediction_id", pa.utf8()), ("y_true", pa.list_(pa.float64())),
                        ("y_pred", pa.list_(pa.float64())), ("sample_indices", pa.list_(pa.int32()))])
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), ws / "arrays" / "corn.parquet")
    return ws


def test_adapter_a_workspace(tmp_path: Path):
    ws = _make_workspace(tmp_path)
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


def test_workspace_missing_identity_and_failed_run_refusal(tmp_path: Path):
    import pytest

    workspace = _make_workspace(tmp_path)
    with sqlite3.connect(workspace / "store.sqlite") as conn:
        conn.execute("UPDATE pipelines SET dataset_hash = NULL")
    with pytest.raises(ValueError, match="dataset_identity_required"):
        workspace_to_exports(workspace)
    with sqlite3.connect(workspace / "store.sqlite") as conn:
        conn.execute("UPDATE pipelines SET dataset_hash = ?", ("a" * 64,))
        conn.execute("DELETE FROM predictions")
    with pytest.raises(ValueError, match="failed_run_identity_required"):
        workspace_to_exports(workspace)
    with sqlite3.connect(workspace / "store.sqlite") as conn:
        for column in ("task_hash", "dataset_variant_hash", "status", "terminal_status", "task_type"):
            conn.execute(f"ALTER TABLE pipelines ADD COLUMN {column} TEXT")
        conn.execute("UPDATE pipelines SET task_hash = ?, dataset_variant_hash = ?, status = 'failed', terminal_status = 'incomplete', task_type = 'regression'",
                     ("b" * 64, "c" * 64))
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


def test_n4a_recipe_strips_weights(tmp_path: Path):
    n4a = tmp_path / "model.n4a"
    with zipfile.ZipFile(n4a, "w") as zf:
        zf.writestr("manifest.json", json.dumps({"bundle_format_version": "1.0"}))
        zf.writestr("pipeline.json", json.dumps([{"class": "nirs4all.SNV"},
                                                 {"model": "PLS", "params": {"n_components": 7}}]))
        zf.writestr("artifacts/step_0.joblib", b"FAKE_WEIGHTS")
    recipe = extract_n4a_recipe(n4a)
    assert len(recipe["steps"]) == 2
    assert recipe["stripped_artifacts"] == ["artifacts/step_0.joblib"]
    pid = n4a_pipeline_identity(n4a)
    assert len(pid.pipeline_dag_hash) == 64
    assert pid.nirs4all_identity_hash is not None


def test_n4a_identity_uses_the_training_recipe(tmp_path: Path):
    hashes = set()
    for n_components in (3, 7):
        n4a = tmp_path / f"model_{n_components}.n4a"
        with zipfile.ZipFile(n4a, "w") as zf:
            zf.writestr("manifest.json", "{}")
            zf.writestr("pipeline.json", json.dumps({"steps": [{"model": {"class": "PLSRegression"}}]}))
            zf.writestr("train_pipeline.json", json.dumps({"steps": [
                "n4m.roles.SNV",
                {"model": {"class": "n4m.roles.PLSRegression", "params": {"n_components": n_components}}}]}))
        assert len(extract_n4a_recipe(n4a)["steps"]) == 2
        hashes.add(n4a_pipeline_identity(n4a).pipeline_dag_hash)
    assert len(hashes) == 2
