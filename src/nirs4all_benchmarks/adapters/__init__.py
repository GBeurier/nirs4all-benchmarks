"""Read SDK workspaces, DAG-ML bundles and Core archive recipes on demand."""

from __future__ import annotations

from nirs4all_benchmarks.adapters.dagml_bundle import bundle_to_export
from nirs4all_benchmarks.adapters.n4a_bundle import extract_n4a_recipe, n4a_pipeline_identity
from nirs4all_benchmarks.adapters.nirs4all_workspace import (
    WorkspaceAdapter,
    WorkspaceAdapterError,
    workspace_to_exports,
)

__all__ = [
    "WorkspaceAdapter",
    "WorkspaceAdapterError",
    "bundle_to_export",
    "extract_n4a_recipe",
    "n4a_pipeline_identity",
    "workspace_to_exports",
]
