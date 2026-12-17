"""Google Vertex AI integration for rightsizer (managed-ml.md §1).

Also reachable as ``rightsizer.gcp.vertex`` (``rs.gcp.vertex.sized(job)``).
"""

from __future__ import annotations

from ._catalog import (
    ACCEL_TO_CANONICAL,
    CANONICAL_TO_ACCEL,
    canonical_accelerator,
    resolve_machine_spec,
    vertex_catalog,
)
from ._importer import (
    CLOUD_MONITORING_RESOLUTION_S,
    classify_vertex_status,
    import_vertex_jobs,
    record_from_vertex_job,
)
from ._sdk import SizedCustomJob, size_job_spec, sized

__all__ = [
    "ACCEL_TO_CANONICAL",
    "CANONICAL_TO_ACCEL",
    "CLOUD_MONITORING_RESOLUTION_S",
    "SizedCustomJob",
    "canonical_accelerator",
    "classify_vertex_status",
    "import_vertex_jobs",
    "record_from_vertex_job",
    "resolve_machine_spec",
    "size_job_spec",
    "sized",
    "vertex_catalog",
]
