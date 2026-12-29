"""Convert verified SDK experiments and prediction rows into Arena exports.

Residuals keep positional keys. They are queryable within a run and excluded
from cross-run comparisons. Missing safety declarations remain unreported.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

from nirs4all_benchmarks import ARENA_EXPORT_SCHEMA_VERSION
from nirs4all_benchmarks.contract import ArenaRunExport
from nirs4all_benchmarks.contract.folds import is_pseudo_fold
from nirs4all_benchmarks.identity import canonical_json, fingerprint
from nirs4all_benchmarks.identity.hashing import is_hash
from nirs4all_benchmarks.scoring import METRIC_DIRECTION


class WorkspaceAdapterError(ValueError):
    """A workspace refusal with a stable, input-independent public code."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _unresolved_generator(value: Any) -> bool:
    if isinstance(value, dict):
        return bool(
            {"_or_", "_range_", "_log_range_", "_grid_", "_zip_", "_chain_", "_sample_", "_cartesian_"}.intersection(
                value
            )
        ) or any(_unresolved_generator(child) for child in value.values())
    return isinstance(value, list) and any(_unresolved_generator(child) for child in value)


def _workspace_partition(value: Any) -> str:
    if not isinstance(value, str):
        raise ValueError("workspace_partition_missing_or_unsupported")
    partition = value.strip().lower()
    partition = "validation" if partition == "val" else partition
    if partition not in {"train", "validation", "test", "final"}:
        raise ValueError("workspace_partition_missing_or_unsupported")
    return partition


def _workspace_execution(pipe: dict[str, Any], execution_id: str) -> dict[str, Any]:
    execution = {"execution_id": execution_id,
                 **{k: pipe[k] for k in ("status", "terminal_status") if pipe.get(k) is not None}}
    if execution.get("status") == "completed":
        if execution.get("terminal_status") not in {None, "completed"}:
            raise ValueError("workspace_status_contradiction")
        execution.update(status="ok", terminal_status="completed")
    elif execution.get("status") not in {None, "ok", "failed", "cancelled"}:
        raise ValueError("workspace_nonterminal_or_unsupported_status")
    return execution


class WorkspaceAdapter:
    """Read one revision through the SDK. No fitted operators are loaded."""

    def __init__(self, workspace_dir: str | Path) -> None:
        self.root = Path(workspace_dir)

    def _runs(self) -> Iterator[dict[str, Any]]:
        import nirs4all

        with nirs4all.open_workspace(self.root) as workspace:
            for entry in workspace.find_runs():
                if entry["status"] != "finished":
                    raise WorkspaceAdapterError("workspace_failed_run_identity_required")
                run_id = entry["run_id"]
                experiment = workspace.experiment(run_id)
                run = experiment.view["manifest"]["run"]
                if experiment.model_archive is None:
                    raise WorkspaceAdapterError("workspace_dataset_identity_required")
                view = nirs4all.inspect_n4a(experiment.model_archive)
                identities = view["training"]["outcome"]["data_identities"]
                hashes = {item["data_content_fingerprint"] for item in identities}
                if len(hashes) != 1:
                    raise WorkspaceAdapterError("workspace_dataset_identity_required")
                variants = {v["variant_id"]: v["choices"] for v in run["variants"]}
                rows: dict[str, list[dict[str, Any]]] = {}
                for row in workspace.predictions(run_id).to_dicts():
                    for field in ("sample_indices", "y_true", "y_pred", "y_proba"):
                        if (values := row[field]) is None:
                            continue
                        if field in ("y_true", "y_pred") and values.ndim == 2:
                            if values.shape[1] != 1:
                                raise WorkspaceAdapterError("workspace_multiple_targets_unsupported")
                            values = values[:, 0]
                        row[field] = values.tolist()
                    rows.setdefault(row["variant_id"], []).append(row)
                if not rows:
                    raise WorkspaceAdapterError("workspace_failed_run_identity_required")
                for variant_id, predictions in rows.items():
                    yield {
                        "pipeline_id": f"{run_id}:{variant_id}",
                        "name": entry["name"],
                        "dataset_name": run["dataset"],
                        "dataset_hash": next(iter(hashes)),
                        "steps": variants.get(variant_id) or run["recipe"]["dsl"]["pipeline"],
                        "status": "completed",
                        "source_sha256": view["receipt"]["container_sha256"],
                        "predictions": predictions,
                    }

    def iter_exports(self) -> Iterator[ArenaRunExport]:
        """Validate all identities before a caller can ingest a prefix."""
        from nirs4all_benchmarks.ingestion.resolve import resolve_identities

        exports = []
        seen: dict[str, str] = {}
        for row in self._runs():
            if _unresolved_generator(row["steps"]):
                raise WorkspaceAdapterError("workspace_unresolved_generator")
            for export in self._export_for_pipeline(row):
                identity = resolve_identities(export).run_condition_hash
                if seen.setdefault(identity, row["name"]) != row["name"]:
                    raise WorkspaceAdapterError("workspace_identity_collision")
                exports.append(export)
        yield from exports

    def _export_for_pipeline(self, pipe: dict[str, Any]) -> Iterator[ArenaRunExport]:
        pipeline_id = pipe.get("pipeline_id")
        dataset_name = pipe.get("dataset_name")
        if not isinstance(dataset_name, str) or not dataset_name:
            raise WorkspaceAdapterError("workspace_dataset_label_required")
        dataset_hash = pipe.get("dataset_hash")
        steps = pipe["steps"]
        if not isinstance(steps, list) or not steps:
            raise WorkspaceAdapterError("workspace_pipeline_structure_required")
        preds = pipe["predictions"]
        if not preds and not (is_hash(pipe.get("task_hash")) and is_hash(pipe.get("dataset_variant_hash"))):
            raise ValueError("workspace_failed_run_identity_required")
        if not is_hash(dataset_hash):
            raise ValueError("workspace_dataset_identity_required")
        dataset_fingerprint = dataset_hash

        groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
        for prediction in preds:
            branch = prediction.get("branch_name")
            key = (prediction["model_id"], str(branch) if branch is not None else "")
            groups.setdefault(key, []).append(prediction)
        if not groups:
            groups[("", "")] = []
        multi = len(groups) > 1

        for (model_id, branch_id), gpreds in sorted(groups.items()):
            first = gpreds[0] if gpreds else {}
            model_name = first.get("model_name", "")
            source_task = first.get("task_type") or pipe.get("task_type")
            if source_task is None:
                raise WorkspaceAdapterError("workspace_task_type_unreported")
            task_type = {"binary_classification": "binary", "multiclass_classification": "multiclass"}.get(
                source_task, source_task
            )
            if task_type == "classification":
                raise WorkspaceAdapterError("workspace_classification_task_unsupported")
            if task_type not in {"regression", "binary", "multiclass", "multilabel"}:
                raise WorkspaceAdapterError("workspace_task_type_unsupported")
            if any(p.get("task_type") not in {None, source_task} for p in gpreds):
                raise WorkspaceAdapterError("workspace_task_type_conflict")
            residual_rows, observations = self._collect_results(gpreds, task_type)

            target_rows = []
            identity_predictions = [p for p in gpreds if not is_pseudo_fold(p.get("fold_id"))
                                    or str(p.get("fold_id")).strip() == "final"]
            target_context_complete = bool(identity_predictions)
            for prediction in sorted(
                identity_predictions, key=lambda p: (str(p.get("fold_id")), str(p.get("partition")))
            ):
                if not prediction.get("sample_indices") or prediction.get("y_true") is None:
                    target_context_complete = False
                    continue
                if len(prediction["sample_indices"]) != len(prediction["y_true"]):
                    raise WorkspaceAdapterError("workspace_target_context_malformed")
                if any(target is None for target in prediction["y_true"]):
                    target_context_complete = False
                for index, target in zip(prediction["sample_indices"], prediction["y_true"], strict=True):
                    target_rows.append([_workspace_partition(prediction.get("partition")),
                                        {"type":type(index).__name__, "value":index},
                                        {"type":type(target).__name__, "value":target}])
            task_inputs = {
                "namespace": "arena.task/2",
                "dataset_name": dataset_name,
                "dataset_fingerprint": dataset_fingerprint,
                "task_type": task_type,
                "target_context_sha256": fingerprint(target_rows) if target_context_complete and target_rows else None,
            }
            if not target_context_complete or not target_rows:
                task_inputs["opaque_record"] = fingerprint({"workspace_sha256":pipe["source_sha256"],
                                                            "pipeline_id":pipeline_id, "model":model_name,
                                                            "branch":branch_id})
            task_hash = pipe.get("task_hash") or fingerprint(task_inputs)
            variant_inputs = {"namespace":"arena.variant/2", "dataset_fingerprint":dataset_fingerprint,
                              "task_hash":task_hash}
            variant_hash = pipe.get("dataset_variant_hash") or fingerprint(variant_inputs)
            basis = {
                "dataset_fingerprint": {
                    "kind": "owner_reported",
                    "owner": "nirs4all",
                    "inputs": {"source": "training.outcome.data_identities.data_content_fingerprint"},
                },
                "task_hash": (
                    {"kind": "owner_reported", "owner": "nirs4all"}
                    if pipe.get("task_hash")
                    else {"kind": "arena_derived", "inputs": task_inputs}
                ),
                "dataset_variant_hash": (
                    {"kind": "owner_reported", "owner": "nirs4all"}
                    if pipe.get("dataset_variant_hash")
                    else {"kind": "arena_derived", "inputs": variant_inputs}
                ),
            }
            # Append the run's model as a terminal node so each (model, branch) has a
            # distinct, topology-aware pipeline_dag_hash.
            nodes = _steps_to_nodes(steps)
            if model_name or branch_id:
                nodes.append({
                    "node_id": "model_terminal", "role": "model", "operator": model_name or None,
                    "branch_path": [branch_id] if branch_id else [],
                })
            label = pipe.get("name") or str(pipeline_id)
            if multi:
                label = f"{label} [{model_name}{'/' + branch_id if branch_id else ''}]"
            is_classification = task_type != "regression"

            manifest: dict[str, Any] = {
                "arena_export_schema_version": ARENA_EXPORT_SCHEMA_VERSION,
                "identity_basis": basis,
                "producer": {"capsule": "nirs4all-workspace", "nirs4all_version": None},
                "dataset": {
                    "dataset_fingerprint": dataset_fingerprint,
                    "dataset_card": {"name": dataset_name, "task_type": task_type},
                    "visibility": pipe.get("visibility") or "unreported",
                    "visibility_source": pipe.get("visibility_source") or "unreported",
                    # Prediction n_samples is a partition size, not dataset cardinality.
                    "n_samples": pipe.get("n_samples"),
                    "n_features": first.get("n_features"),
                },
                "task": {
                    "task_hash": task_hash,
                    "task_type": task_type,
                    "target_name": pipe.get("target_name"),
                    "target_hash": pipe.get("target_hash"),
                },
                "dataset_variant": {
                    "dataset_variant_hash": variant_hash,
                    "variant_spec": {"namespace": "arena.owner-record/2"},
                },
                "pipeline": {
                    "graph": {"nodes": nodes},
                    "nodes": nodes,
                    "nirs4all_identity_hash": (
                        pipe.get("nirs4all_identity_hash")
                    ),
                    "human_label": label,
                },
                "split": {"method": "unreported", "params": {}},
                "cv": {"method": "unreported", "n_folds": pipe.get("expected_fold_count")},
                "rng": {"root_seed": None, "derivation": "unknown"},
                "refit": {"strategy": pipe.get("refit_strategy") or "unreported"},
                "execution": {**_workspace_execution(pipe, f"{pipeline_id}:{model_id}:{branch_id}"),
                              "owner_pipeline_name":pipe.get("name")},
                "provenance": {"workspace_source":{"sha256":pipe["source_sha256"], "pipeline_id":pipeline_id}},
                # Honest: the workspace store carries no OOF attestation.
                "leakage_attestation": {},
                "scores": {"score_version": pipe.get("score_version") or "unreported",
                           "observations": observations, "origin": "producer_reported"},
                "residuals": {
                    "key": "positional",
                    "pseudonymized": False,
                    "publishable": {"y_true": True, "y_pred": True, "residual": True,
                                    "y_proba": is_classification},
                    "inline": residual_rows,
                },
            }
            from nirs4all_benchmarks.ingestion.offline import validate_metadata
            try:
                model = ArenaRunExport.model_validate(manifest)
            except ValueError:
                raise WorkspaceAdapterError("workspace_metadata_unsupported") from None
            validation = validate_metadata(model)
            if validation.status != "metadata_valid":
                raise WorkspaceAdapterError("workspace_metadata_refused:" + validation.issues[0]["code"])
            model.arena_export_hash = validation.arena_export_hash
            yield model

    def _collect_results(
        self,
        preds: list[dict[str, Any]],
        task_type: str,
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        residual_rows: list[dict[str, Any]] = []
        observations: list[dict[str, Any]] = []
        residual_keys: set[tuple[str, str, str | None, str]] = set()
        is_regression = task_type == "regression"
        for p in preds:
            raw_fold_id = p.get("fold_id")
            fold_id = str(raw_fold_id).strip() if raw_fold_id is not None else None
            pseudo = is_pseudo_fold(fold_id)
            refit = fold_id in {"final", "final_agg"}
            partition = _workspace_partition(p.get("partition"))
            # Aggregate scores stay inspectable without entering the CV mean.
            scope = "refit" if refit else "view" if pseudo else "test" if partition == "test" else "cv"
            # Scores: from multi-metric JSON or val/test/train columns.
            for name, value in _iter_pred_scores(p).items():
                observations.append(
                    {
                        "metric_name": name,
                        "metric_value": value,
                        "direction": METRIC_DIRECTION.get(name.lower()),
                        "direction_source": "registry" if name.lower() in METRIC_DIRECTION else "unreported",
                        "scope": scope,
                        "fold_id": None if pseudo else fold_id,
                        "source_fold_id": str(raw_fold_id) if pseudo else None,
                        "partition": partition,
                        "aggregation_level": "group" if fold_id is not None and fold_id.endswith("_agg") else "sample",
                        "n_samples": p.get("n_samples"),
                    }
                )
            if not p.get("arrays_present") or (pseudo and fold_id != "final"):
                continue
            y_true = p.get("y_true") or []
            y_pred = p.get("y_pred") or []
            indices = p.get("sample_indices")
            if (not isinstance(indices, list) or len(indices) != len(y_pred)
                    or (y_true and len(y_true) != len(indices))
                    or any(isinstance(idx, bool) or not isinstance(idx, int) or idx < 0 for idx in indices)):
                raise ValueError("workspace_residual_positions_unsupported")
            proba_vectors = _reshape_proba(p.get("y_proba"), p.get("y_proba_shape"), len(indices)) \
                if not is_regression else None
            for j, idx in enumerate(indices):
                yt = y_true[j] if j < len(y_true) else None
                yp = y_pred[j] if j < len(y_pred) else None
                residual = (yt - yp) if (is_regression and yt is not None and yp is not None) else None
                row: dict[str, Any] = {
                    "sample_id": f"pos_{idx}",
                    "scope": scope,
                    "fold_id": None if pseudo else fold_id,
                    "partition": partition,
                    "y_true": yt,
                    "y_pred": yp,
                    "residual": residual,
                }
                key = (row["sample_id"], scope, row["fold_id"], partition)
                if key in residual_keys:
                    raise ValueError("workspace_residual_key_ambiguous")
                residual_keys.add(key)
                if proba_vectors is not None and j < len(proba_vectors):
                    row["y_proba"] = proba_vectors[j]
                residual_rows.append(row)
        return residual_rows, observations


def _reshape_proba(flat: Any, shape: Any, n_rows: int) -> list[list[float]] | None:
    """Reshape a flat ``y_proba`` list into per-sample vectors using ``y_proba_shape``.

    The owner stores a flat list and explicit [n, k] shape. Absent probabilities
    stay absent; malformed or unsupported nonempty values refuse without loss.
    """
    if flat is None or flat == []:
        return None
    if (not isinstance(flat, (list, tuple))
            or any(isinstance(x, bool) or not isinstance(x, (int, float)) for x in flat)
            or not isinstance(shape, (list, tuple)) or len(shape) != 2
            or any(type(x) is not int for x in shape) or shape[0] != n_rows or shape[1] < 1
            or len(flat) != shape[0]*shape[1]):
        raise WorkspaceAdapterError("workspace_probability_shape_unsupported")
    values = [float(x) for x in flat]
    k = shape[1]
    return [values[i*k:(i+1)*k] for i in range(n_rows)]


def _iter_pred_scores(pred: dict[str, Any]) -> dict[str, float | None]:
    """Use only the scores of this row's partition."""
    out: dict[str, float | None] = {}
    partition = _workspace_partition(pred.get("partition"))
    scores = pred.get("scores")
    if scores:
        if not isinstance(scores, dict):
            raise ValueError("workspace_scores_unsupported")
        matching = [v for k, v in scores.items() if _workspace_partition(k) == partition]
        if len(matching) != 1 or not isinstance(matching[0], dict):
            raise ValueError("workspace_score_partition_missing_or_ambiguous")
        parsed = matching[0]
        for k, v in parsed.items():
            if not isinstance(k, str) or isinstance(v, bool) or (v is not None and not isinstance(v, (int, float))):
                raise ValueError("workspace_score_value_unsupported")
            name = k.lower()
            if name in out:
                raise ValueError("workspace_score_metric_ambiguous")
            out[name] = float(v) if v is not None else None
    if not out:
        metric = pred.get("metric")
        if not isinstance(metric, str) or not metric:
            raise WorkspaceAdapterError("workspace_metric_unreported")
        metric = metric.lower()
        column = {"validation": "val_score", "test": "test_score", "train": "train_score"}.get(partition)
        value = pred.get(column) if column else None
        if value is not None:
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError("workspace_score_value_unsupported")
            out[metric] = float(value)
    return out


def _steps_to_nodes(steps: list[Any]) -> list[dict[str, Any]]:
    nodes = []
    for i, step in enumerate(steps):
        node: dict[str, Any] = {"node_id": f"n{i}"}
        if isinstance(step, dict):
            if "operator" in step:
                node.update(step)
            elif "model" in step:
                model = step["model"]
                params = model.get("params", {}) if isinstance(model, dict) else {}
                node.update({"role": "model", "operator": _op_name(model), "params": step.get("params", params)})
            elif "class" in step:
                node.update({"role": "transform", "operator": step["class"], "params": step.get("params", {})})
            else:
                node.update({"role": "transform", "operator": _op_name(step)})
        else:
            node.update({"role": "transform", "operator": str(step)})
        nodes.append(node)
    return nodes


def _op_name(value: Any) -> str:
    if isinstance(value, dict):
        return str(value.get("class") or value.get("operator") or value.get("name") or canonical_json(value))
    return str(value)


def workspace_to_exports(workspace_dir: str | Path) -> list[ArenaRunExport]:
    """Convenience: materialize all exports from a workspace into a list."""
    return list(WorkspaceAdapter(workspace_dir).iter_exports())
