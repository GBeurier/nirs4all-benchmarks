"""Bridge nirs4all-recipes pipeline recipes into the Arena planner.

This module is intentionally a consumer-only integration: it reads a repository
pipeline recipe, strips artifacts by requesting recipe-only data, and delegates
registration/planning to the existing upload machinery. It does not mutate the
repository and it never executes the pipeline.
"""

from __future__ import annotations

import importlib
from pathlib import Path
from typing import Any

from nirs4all_benchmarks.ingestion.upload import UploadResult, register_pipeline
from nirs4all_benchmarks.store import ArenaStore


def _load_repository_module() -> Any:
    try:
        return importlib.import_module("nirs4all_recipes")
    except ModuleNotFoundError as exc:
        if exc.name != "nirs4all_recipes":
            raise
        raise ImportError(
            "nirs4all-recipes support requires the optional 'nirs4all_recipes' package. "
            "Install 'nirs4all-benchmarks[repository]' on Python 3.11+ to register repository pipeline recipes."
        ) from exc


def register_repository_pipeline(
    store: ArenaStore,
    name: str,
    *,
    collection_id: str = "repository",
    target_datasets: list[str] | None = None,
    repository_root: str | Path | None = None,
    cache_dir: str | Path | None = None,
    verify: bool = True,
) -> UploadResult:
    """Register and plan a pipeline recipe from ``nirs4all-recipes``.

    The repository dependency is imported lazily. The fetched pipeline is asked
    for its recipe only (``with_artifacts=False``), then the existing
    ``register_pipeline`` path handles Arena identity rows and planned runs.
    """
    repository = _load_repository_module()
    pipeline = repository.get(name, root=repository_root, cache_dir=cache_dir, verify=verify, with_artifacts=False)
    return register_pipeline(
        store,
        pipeline.recipe(),
        collection_id=collection_id,
        target_datasets=target_datasets,
        source=f"nirs4all-recipes:{name}",
        human_label=pipeline.descriptor.name,
    )


def list_repository_pipelines(
    *,
    framework: str | None = None,
    task: str | None = None,
    tag: str | None = None,
    kind: str | None = None,
    trust: str | None = None,
    repository_root: str | Path | None = None,
) -> Any:
    """Return ``nirs4all-recipes`` pipeline listings."""
    repository = _load_repository_module()
    return repository.list(framework=framework, task=task, tag=tag, kind=kind, trust=trust, root=repository_root)
