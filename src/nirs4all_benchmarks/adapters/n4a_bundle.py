"""Read the DAG recipe of a Core container without loading its fitted model."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from nirs4all_benchmarks.adapters.dagml_bundle import _dag_graph
from nirs4all_benchmarks.identity import compute_pipeline_dag_hash
from nirs4all_benchmarks.identity.pipeline_dag import PipelineDagIdentity


def extract_n4a_recipe(path: str | Path) -> dict[str, Any]:
    """Read the recipe graph and list the artifacts excluded from the upload."""
    from nirs4all_core import open_n4a_file

    with open_n4a_file(path) as archive:
        manifest = json.loads(archive.manifest_bytes())
        artifacts = manifest["artifacts"]
        (recipe,) = [a for a in artifacts if a["kind"] == "recipe"]
        if recipe["content_type"]["id"] != "dagml.graph_spec":
            raise ValueError("expected an embedded DAG-ML graph")
        graph = _dag_graph(json.loads(archive.member(recipe["storage"]["root_member"])))
    return {
        "manifest": manifest,
        "pipeline": graph,
        "nodes": graph["nodes"],
        "stripped_artifacts": [a["id"] for a in artifacts if a["kind"] != "recipe"],
    }


def n4a_pipeline_identity(path: str | Path) -> PipelineDagIdentity:
    """Compute the canonical pipeline DAG hash, preserving branch edges."""
    return compute_pipeline_dag_hash(extract_n4a_recipe(path)["pipeline"])
