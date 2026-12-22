"""Built-in Databricks node-type catalogs (AWS, Azure, GCP, Serverless GPU) (managed-ml.md §4)."""

from __future__ import annotations

from typing import Any, Dict, List, Mapping, Optional

from rightsizer._managed import make_shape
from rightsizer.azureml._catalog import azureml_catalog
from rightsizer.vertex._catalog import vertex_catalog

ACCEL_TO_CANONICAL: Dict[str, str] = {
    "T4": "T4-16G",
    "A10G": "A10G-24G",
    "GPU_1xA10G": "A10G-24G",
    "GPU_4xA10G": "A10G-24G",
    "A100": "A100-40G",
    "A100_80GB": "A100-80G",
    "H100": "H100-80G",
    "GPU_1xH100": "H100-80G",
    "GPU_8xH100": "H100-80G",
}


def _aws_shapes() -> List[Dict[str, Any]]:
    return [
        # m5
        make_shape("m5.large", 2, 8.0, "m5", 0.096, 0.038),
        make_shape("m5.xlarge", 4, 16.0, "m5", 0.192, 0.077),
        make_shape("m5.2xlarge", 8, 32.0, "m5", 0.384, 0.154),
        make_shape("m5.4xlarge", 16, 64.0, "m5", 0.768, 0.307),
        make_shape("m5.8xlarge", 32, 128.0, "m5", 1.536, 0.614),
        make_shape("m5.12xlarge", 48, 192.0, "m5", 2.304, 0.922),
        make_shape("m5.16xlarge", 64, 256.0, "m5", 3.072, 1.229),
        make_shape("m5.24xlarge", 96, 384.0, "m5", 4.608, 1.843),
        # r5
        make_shape("r5.large", 2, 16.0, "r5", 0.126, 0.050),
        make_shape("r5.xlarge", 4, 32.0, "r5", 0.252, 0.101),
        make_shape("r5.2xlarge", 8, 64.0, "r5", 0.504, 0.202),
        make_shape("r5.4xlarge", 16, 128.0, "r5", 1.008, 0.403),
        make_shape("r5.8xlarge", 32, 256.0, "r5", 2.016, 0.806),
        make_shape("r5.12xlarge", 48, 384.0, "r5", 3.024, 1.210),
        make_shape("r5.16xlarge", 64, 512.0, "r5", 4.032, 1.613),
        # i3
        make_shape("i3.xlarge", 4, 30.5, "i3", 0.312, 0.125),
        make_shape("i3.2xlarge", 8, 61.0, "i3", 0.624, 0.250),
        make_shape("i3.4xlarge", 16, 122.0, "i3", 1.248, 0.499),
        make_shape("i3.8xlarge", 32, 244.0, "i3", 2.496, 0.998),
        # g4dn (T4)
        make_shape("g4dn.xlarge", 4, 16.0, "g4dn", 0.526, 0.210, gpu=("T4-16G", 1)),
        make_shape("g4dn.2xlarge", 8, 32.0, "g4dn", 0.752, 0.301, gpu=("T4-16G", 1)),
        make_shape("g4dn.4xlarge", 16, 64.0, "g4dn", 1.204, 0.482, gpu=("T4-16G", 1)),
        make_shape("g4dn.12xlarge", 48, 192.0, "g4dn", 3.912, 1.565, gpu=("T4-16G", 4)),
        # g5 (A10G)
        make_shape("g5.xlarge", 4, 16.0, "g5", 1.006, 0.402, gpu=("A10G-24G", 1)),
        make_shape("g5.2xlarge", 8, 32.0, "g5", 1.212, 0.485, gpu=("A10G-24G", 1)),
        make_shape("g5.4xlarge", 16, 64.0, "g5", 1.624, 0.650, gpu=("A10G-24G", 1)),
        make_shape("g5.8xlarge", 32, 128.0, "g5", 2.448, 0.979, gpu=("A10G-24G", 1)),
        make_shape("g5.12xlarge", 48, 192.0, "g5", 5.672, 2.269, gpu=("A10G-24G", 4)),
        make_shape("g5.48xlarge", 192, 768.0, "g5", 16.288, 6.515, gpu=("A10G-24G", 8)),
        # p4d / p4de / p5
        make_shape("p4d.24xlarge", 96, 1152.0, "p4d", 32.773, 13.109, gpu=("A100-40G", 8)),
        make_shape("p4de.24xlarge", 96, 1152.0, "p4de", 40.966, 16.386, gpu=("A100-80G", 8)),
        make_shape("p5.48xlarge", 192, 2048.0, "p5", 98.320, 39.328, gpu=("H100-80G", 8)),
    ]


def _serverless_gpu_shapes() -> List[Dict[str, Any]]:
    return [
        make_shape("GPU_1xA10G", 8, 32.0, "serverless-gpu", 1.800, 1.800, gpu=("A10G-24G", 1)),
        make_shape("GPU_4xA10G", 32, 128.0, "serverless-gpu", 7.200, 7.200, gpu=("A10G-24G", 4)),
        make_shape("GPU_1xH100", 24, 240.0, "serverless-gpu", 12.000, 12.000, gpu=("H100-80G", 1)),
        make_shape("GPU_8xH100", 192, 1920.0, "serverless-gpu", 96.000, 96.000, gpu=("H100-80G", 8)),
    ]


def databricks_catalog(cloud: Optional[str] = None) -> List[Dict[str, Any]]:
    """Built-in Databricks node-type catalog for ``aws``, ``azure``, ``gcp``, or all clouds."""
    c = (cloud or "").lower()
    if c == "aws":
        return _aws_shapes() + _serverless_gpu_shapes()
    if c == "azure":
        return azureml_catalog() + _serverless_gpu_shapes()
    if c == "gcp":
        return vertex_catalog() + _serverless_gpu_shapes()
    return _aws_shapes() + azureml_catalog() + vertex_catalog() + _serverless_gpu_shapes()


def _infer_gpu_accel(row: Mapping[str, Any], name: str) -> str:
    raw = str(row.get("gpu_type") or row.get("accelerator_type") or "").upper()
    hay = f"{raw} {name.upper()}"
    if "H200" in hay:
        return "H200-141G"
    if "H100" in hay or "P5." in hay:
        return "H100-80G"
    if "A100_80" in hay or "A100-80" in hay or "P4DE." in hay or "NC24ADS_A100" in hay or "NC48ADS_A100" in hay or "NC96ADS_A100" in hay:
        return "A100-80G"
    if "A100" in hay or "P4D." in hay:
        return "A100-40G"
    if "L4" in hay or "G6." in hay or "G2-" in hay:
        return "L4-24G"
    if "T4" in hay or "G4DN." in hay:
        return "T4-16G"
    if "A10G" in hay or "G5." in hay:
        return "A10G-24G"
    return "unknown-gpu"


def shape_from_node_type_row(row: Mapping[str, Any], *, price_per_hr: float = 1.0) -> Dict[str, Any]:
    """Convert a ``system.compute.node_types`` / ``clusters/list-node-types`` row into a Shape."""
    name = str(row.get("node_type") or row.get("node_type_id") or "")
    if not name:
        raise KeyError("node_type or node_type_id is required")
    cores = max(1, int(round(float(row.get("core_count") or row.get("num_cores") or 2))))
    mem_mb = float(row.get("memory_mb") or 8192.0)
    gpu_cnt = int(row.get("gpu_count") or row.get("num_gpus") or 0)
    if "." in name:
        family = name.split(".", 1)[0]
    elif name.startswith("Standard_"):
        family = name.split("_", 2)[1]
    else:
        parts = name.split("-")
        family = "-".join(parts[:2]) if len(parts) >= 3 else parts[0]
    gpu = (_infer_gpu_accel(row, name), gpu_cnt) if gpu_cnt > 0 else None
    return make_shape(name, cores, mem_mb / 1024.0, family, price_per_hr, price_per_hr * 0.4, gpu=gpu)
