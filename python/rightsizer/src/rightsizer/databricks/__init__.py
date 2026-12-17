"""Databricks integration for rightsizer (managed-ml.md §4)."""

from __future__ import annotations

from ._catalog import ACCEL_TO_CANONICAL, databricks_catalog, shape_from_node_type_row
from ._importer import (
    NODE_TIMELINE_RESOLUTION_S,
    classify_databricks_status,
    import_databricks_runs,
    record_from_databricks_run,
    spark_advisories,
)
from ._policy import ClusterPolicy, PolicyViolation
from ._sdk import (
    SizedWorkspaceClient,
    apply_bundle_text,
    is_single_node_cluster,
    size_job_payload,
    sized,
)

__all__ = [
    "ACCEL_TO_CANONICAL",
    "ClusterPolicy",
    "NODE_TIMELINE_RESOLUTION_S",
    "PolicyViolation",
    "SizedWorkspaceClient",
    "apply_bundle_text",
    "classify_databricks_status",
    "databricks_catalog",
    "import_databricks_runs",
    "is_single_node_cluster",
    "record_from_databricks_run",
    "shape_from_node_type_row",
    "size_job_payload",
    "sized",
    "spark_advisories",
]
