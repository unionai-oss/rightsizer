"""Azure Machine Learning integration for rightsizer (managed-ml.md §3)."""

from __future__ import annotations

from ._catalog import (
    ACCEL_TO_CANONICAL,
    azureml_catalog,
    refresh_prices_from_retail_api,
    shape_from_k8s_instance_type,
)
from ._importer import (
    AZURE_MONITOR_RESOLUTION_S,
    classify_azureml_status,
    import_azureml_jobs,
    record_from_azureml_job,
)
from ._sdk import SizedMLClient, size_job, sized

__all__ = [
    "ACCEL_TO_CANONICAL",
    "AZURE_MONITOR_RESOLUTION_S",
    "SizedMLClient",
    "azureml_catalog",
    "classify_azureml_status",
    "import_azureml_jobs",
    "record_from_azureml_job",
    "refresh_prices_from_retail_api",
    "shape_from_k8s_instance_type",
    "size_job",
    "sized",
]
