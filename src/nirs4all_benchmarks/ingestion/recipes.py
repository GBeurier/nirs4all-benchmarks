"""Bridge nirs4all-recipes pipelines into the Arena planner.

This module is intentionally a consumer-only integration: it reads a pipeline of
nirs4all-recipes, strips artifacts by requesting recipe-only data, and delegates
registration/planning to the existing upload machinery. It does not change the
catalogue and it never executes the pipeline.
"""

from __future__ import annotations

import importlib
from pathlib import Path
from typing import Any

from nirs4all_benchmarks.ingestion.upload import UploadResult, register_pipeline
from nirs4all_benchmarks.store import ArenaStore


def _load_recipes_module() -> Any:
    try:
        return importlib.import_module("nirs4all_recipes")
    except ModuleNotFoundError as exc:
        if exc.name != "nirs4all_recipes":
            raise
        raise ImportError(
            "Recipes need the optional 'nirs4all_recipes' package. Install 'nirs4all-benchmarks[recipes]'."
        ) from exc


def register_recipe(
    store: ArenaStore,
    name: str,
    *,
    collection_id: str = "recipes",
    target_datasets: list[str] | None = None,
    recipes_root: str | Path | None = None,
    cache_dir: str | Path | None = None,
    verify: bool = True,
) -> UploadResult:
    """Register and plan a pipeline of ``nirs4all-recipes``.

    The package is imported lazily. The pipeline is asked for its recipe only
    (``with_artifacts=False``), then the existing ``register_pipeline`` path
    handles Arena identity rows and planned runs.
    """
    pipeline = _load_recipes_module().get_pipeline(
        name, root=recipes_root, cache_dir=cache_dir, verify=verify, with_artifacts=False
    )
    return register_pipeline(
        store,
        pipeline.recipe(),
        collection_id=collection_id,
        target_datasets=target_datasets,
        source=f"nirs4all-recipes:{name}",
        human_label=pipeline.descriptor.name,
    )


def list_recipes(
    *,
    framework: str | None = None,
    task: str | None = None,
    tag: str | None = None,
    kind: str | None = None,
    trust: str | None = None,
    recipes_root: str | Path | None = None,
) -> list[dict[str, Any]]:
    """Return the pipelines listed by ``nirs4all-recipes``, through its lazy import."""
    rows: list[dict[str, Any]] = _load_recipes_module().get_pipeline_list(
        framework=framework, task=task, tag=tag, kind=kind, trust=trust, root=recipes_root
    )
    return rows
