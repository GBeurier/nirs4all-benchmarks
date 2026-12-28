"""Partition and score tests with synthetic prediction rows."""

from __future__ import annotations

import pytest
from typer.testing import CliRunner

from conftest import declare_synthetic_safety
from nirs4all_benchmarks.adapters import workspace_to_exports
from nirs4all_benchmarks.cli import app
from nirs4all_benchmarks.ingestion import ingest_export, validate_metadata
from nirs4all_benchmarks.site_build import _build_bundle
from nirs4all_benchmarks.store import ArenaStore, Queries


def owner_workspace(workspace_runs, root, *, folds=5, status="completed", final_id="final", arrays=True):
    root.mkdir()
    rows = []
    workspace_runs[root] = [{
        "pipeline_id": "p", "name": "Synthetic owner fixture", "dataset_name": "owner-fixture",
        "dataset_hash": "a" * 64, "source_sha256": "b" * 64, "status": status, "predictions": rows,
        "steps": [{"model": {"class": "sklearn.cross_decomposition.PLSRegression", "params": {"n_components": 3}}}],
    }]
    for fold in [*(str(i) for i in range(folds)), final_id]:
        parts = ["train", "test"] if fold == final_id else ["val", "train"]
        scores = {"val": {} if fold == final_id else {"rmse": 1.0},
                  "train": {"rmse": 0.05 if fold == final_id else 0.1}, "test": {"rmse": 0.5}}
        for partition in parts:
            row = {"model_name": "PLSRegression", "model_id": "pls", "branch_name": "0",
                   "fold_id": fold, "partition": partition, "task_type": "regression", "metric": "rmse",
                   "scores": scores, "n_samples": 2, "n_features": 700, "arrays_present": arrays,
                   "val_score": 999.0 if fold == final_id else 1.0, "test_score": 0.5,
                   "train_score": 0.05 if fold == final_id else 0.1}
            if arrays:
                row.update(sample_indices=[0, 1], y_true=[10.0, 11.0], y_pred=[9.5, 10.5])
            rows.append(row)
    return root


# Each extractor exercises a distinct production aggregation path.
AGGREGATIONS = [
    ("leaderboard", {}, lambda r: [x["mean"] for x in r["rows"]]),
    ("matrix", {}, lambda r: [x["value"] for x in r["cells"]]),
    ("run_explorer", {}, lambda r: [x["metric_value"] for x in r]),
    ("operator_effect", {}, lambda r: [x["mean"] for x in r["series"]]),
    ("parameter_effect", {"param_name": "n_components"}, lambda r: [x["metric_value"] for x in r["points"]]),
    ("robustness", {}, lambda r: [x["mean"] for x in r]),
    ("pivot", {"group_by": "model_family"}, lambda r: [x["value"] for x in r["rows"]]),
    ("parallel", {"dimensions": ["model_family"]}, lambda r: [x["metric"] for x in r["rows"]]),
    ("stats", {}, lambda r: r["values"]),
    ("pipeline_graph", {}, lambda r: [x["score"] for x in r["nodes"]]),
    ("operator_graph", {}, lambda r: [x["score"] for x in r["nodes"]]),
    ("composition", {}, lambda r: [x["score"] for x in r["rows"]]),
]


@pytest.mark.parametrize("method,kwargs,values", AGGREGATIONS)
def test_every_aggregation_selects_one_partition(tmp_path, workspace_runs, method, kwargs, values):
    export, = workspace_to_exports(owner_workspace(workspace_runs, tmp_path / "workspace"))
    with ArenaStore(tmp_path / "store") as store:
        result = ingest_export(store, declare_synthetic_safety(export))
        assert result.status == "committed"
        aggregate = getattr(Queries(store), method)
        assert set(values(aggregate(**kwargs))) == {1.0}
        assert set(values(aggregate(**kwargs, scope="cv", partition="train"))) == {0.1}
        with pytest.raises(ValueError, match="score_partition_required_for_refit"):
            aggregate(**kwargs, scope="refit")
        for partition, expected in (("train", 0.05), ("test", 0.5)):
            assert set(values(aggregate(**kwargs, scope="refit", partition=partition))) == {expected}
        with pytest.raises(ValueError, match="invalid_score_partition"):
            aggregate(**kwargs, partition="not-a-partition")


@pytest.mark.parametrize("final_id", ["final", "final_agg"])
def test_owner_nested_scores_partitions_and_unknown_expectations_are_preserved(tmp_path, workspace_runs, final_id):
    workspace = owner_workspace(workspace_runs, tmp_path / "workspace", final_id=final_id)
    export, = workspace_to_exports(workspace)
    assert export.cv.n_folds is None and export.scores.expected_fold_count is None
    assert export.scores.completed_fold_count is None
    assert export.dataset.n_samples is None  # Prediction n_samples=2 is not dataset cardinality.
    assert export.execution.terminal_status == "completed"  # Explicit stored owner status, not fold inference.
    assert len(export.scores.observations) == 12
    assert all(o.n_samples == 2 for o in export.scores.observations)
    assert {(o.partition, o.metric_value) for o in export.scores.observations if o.scope == "refit"} == {
        ("train", 0.05), ("test", 0.5)}
    assert validate_metadata(export).status == "metadata_valid"
    with ArenaStore(tmp_path / "store") as store:
        result = ingest_export(store, declare_synthetic_safety(export))
        assert result.status == "committed"
        q = Queries(store)
        scores = q.run_detail(result.execution_hash)["scores"]
        assert len(scores) == 12 and not any(s["partition"] == "final" for s in scores)
        ranked, = q.leaderboard()["rows"]
        assert ranked["mean"] == 1.0 and ranked["n_obs"] == 5
        if final_id == "final":
            rows = q.residuals(result.execution_hash)
            keys = [(r["scope"], r["fold_id"], r["partition"], r["sample_id"]) for r in rows]
            assert len(rows) == len(set(keys)) == 24
            train = q.residuals(result.execution_hash, partition="train", scope="refit")
            test = q.residuals(result.execution_hash, partition="test", scope="refit")
            assert len(train) == len(test) == 2
            assert {r["sample_id"] for r in train} == {r["sample_id"] for r in test}
        assert ingest_export(store, declare_synthetic_safety(export)).status == "already_ingested"


def test_owner_expected_count_is_never_invented_from_observed_rows(tmp_path, workspace_runs):
    export, = workspace_to_exports(owner_workspace(workspace_runs, tmp_path / "workspace", folds=4, arrays=False))
    assert export.cv.n_folds is None and export.scores.expected_fold_count is None
    assert export.scores.completed_fold_count is None
    result = validate_metadata(export)
    assert result.status == "metadata_valid"  # No asserted five-fold expectation exists in this owner shape.
    assert result.scientific_verification == "not_performed"


def test_owner_branch_zero_and_absent_branch_do_not_merge(tmp_path, workspace_runs):
    workspace = owner_workspace(workspace_runs, tmp_path / "workspace", arrays=True)
    for row in workspace_runs[workspace][0]["predictions"]:
        if row["partition"] == "train" and row["fold_id"] != "final":
            row["branch_name"] = None
    exports = workspace_to_exports(workspace)
    assert len(exports) == 2 and sum(len(e.scores.observations) for e in exports) == 12
    assert {tuple(e.pipeline.nodes[-1].branch_path) for e in exports} == {(), ("0",)}
    with ArenaStore(tmp_path / "store") as store:
        assert all(ingest_export(store, declare_synthetic_safety(e)).status == "committed" for e in exports)
        rows = Queries(store).leaderboard()["rows"]
        assert len(rows) == 1 and rows[0]["mean"] == 1.0 and rows[0]["n_obs"] == 5


@pytest.mark.parametrize("status,terminal", [(None, "unreported"), ("ok", "unreported"), ("failed", "failed")])
def test_owner_status_is_not_inferred_from_rows(tmp_path, workspace_runs, status, terminal):
    export, = workspace_to_exports(owner_workspace(workspace_runs, tmp_path / "workspace", status=status))
    with ArenaStore(tmp_path / "store") as store:
        result = ingest_export(store, declare_synthetic_safety(export))
        assert result.status == "committed" and result.terminal_status == terminal
        assert Queries(store).leaderboard()["rows"] == []


def test_owner_partition_scalar_fallback_uses_own_column(tmp_path, workspace_runs):
    workspace = owner_workspace(workspace_runs, tmp_path / "workspace", arrays=False)
    for row in workspace_runs[workspace][0]["predictions"]:
        row["scores"] = {}
    export, = workspace_to_exports(workspace)
    assert {(o.partition, o.metric_value) for o in export.scores.observations if o.scope == "refit"} == {
        ("train", 0.05), ("test", 0.5)}
    assert {(o.partition, o.metric_value) for o in export.scores.observations if o.scope == "cv"} == {
        ("train", 0.1), ("validation", 1.0)}


@pytest.mark.parametrize("mutation,code", [
    ({"partition": "mystery"}, "workspace_partition_missing_or_unsupported"),
    ({"scores": "malformed"}, "workspace_scores_unsupported"),
    ({"scores": {"test": {"rmse": 0.5}}}, "workspace_score_partition_missing_or_ambiguous"),
    ({"scores": {"val": {"rmse": True}}}, "workspace_score_value_unsupported"),
    ({"sample_indices": None}, "workspace_residual_positions_unsupported"),
])
def test_unsupported_owner_shapes_refuse_explicitly(tmp_path, workspace_runs, mutation, code):
    workspace = owner_workspace(workspace_runs, tmp_path / "workspace")
    workspace_runs[workspace][0]["predictions"][0].update(mutation)
    with pytest.raises(ValueError, match=code):
        workspace_to_exports(workspace)


def test_running_workspace_refuses(tmp_path, workspace_runs):
    workspace = owner_workspace(workspace_runs, tmp_path / "workspace", status="running")
    with pytest.raises(ValueError, match="workspace_nonterminal_or_unsupported_status"):
        workspace_to_exports(workspace)


def test_cli_requires_refit_partition_and_prints_selected_context(tmp_path, workspace_runs):
    export, = workspace_to_exports(owner_workspace(workspace_runs, tmp_path / "workspace"))
    root = tmp_path / "store"
    with ArenaStore(root) as store:
        assert ingest_export(store, declare_synthetic_safety(export)).status == "committed"
    runner = CliRunner()
    refused = runner.invoke(app, ["leaderboard", "--store", str(root), "--scope", "refit"])
    assert refused.exit_code == 2 and "score_partition_required_for_refit" in refused.output
    accepted = runner.invoke(app, ["leaderboard", "--store", str(root), "--scope", "refit", "--partition", "train"])
    assert accepted.exit_code == 0 and "0.0500" in accepted.output and "train" in accepted.output


def test_static_pack_refuses_contexts_its_consumer_cannot_select(tmp_path, workspace_runs):
    export, = workspace_to_exports(owner_workspace(workspace_runs, tmp_path / "workspace"))
    export.dataset.visibility = "public"
    export.dataset.visibility_source = "producer_reported"
    export.arena_export_hash = None
    with ArenaStore(tmp_path / "store") as store:
        assert ingest_export(store, declare_synthetic_safety(export)).status == "committed"
        with pytest.raises(ValueError, match="static_score_partition_selection_unsupported"):
            _build_bundle(store, Queries(store))  # Pure metadata packing; never build_site.
