"""AWS SageMaker AI & AWS Batch catalogs and Fargate legal combinations (aws.md §3.2, §4.2)."""

from __future__ import annotations

from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from rightsizer._managed import GIB, MIB, filter_catalog, find_shape, make_shape, merge_catalog

# SageMaker AI `ml.*` catalog with per-usage pricing (training, processing, transform, spot).
def _sm_shape(
    name: str,
    vcpus: int,
    mem_gib: float,
    family: str,
    training: float,
    *,
    processing: Optional[float] = None,
    transform: Optional[float] = None,
    spot: Optional[float] = None,
    gpu: Optional[Tuple[str, int]] = None,
) -> Dict[str, Any]:
    sh = make_shape(name, vcpus, mem_gib, family, training, spot if spot is not None else round(training * 0.35, 4), gpu=gpu)
    sh["price"]["training"] = float(training)
    sh["price"]["processing"] = float(processing if processing is not None else training)
    sh["price"]["transform"] = float(transform if transform is not None else training)
    return sh


def sagemaker_catalog(extra: Sequence[Mapping[str, Any]] = ()) -> List[Dict[str, Any]]:
    """Built-in AWS SageMaker AI `ml.*` shape catalog (us-east-1 reference pricing)."""
    base = [
        _sm_shape("ml.m5.large", 2, 8, "ml.m5", 0.115),
        _sm_shape("ml.m5.xlarge", 4, 16, "ml.m5", 0.230),
        _sm_shape("ml.m5.2xlarge", 8, 32, "ml.m5", 0.461),
        _sm_shape("ml.m5.4xlarge", 16, 64, "ml.m5", 0.922),
        _sm_shape("ml.m5.12xlarge", 48, 192, "ml.m5", 2.765),
        _sm_shape("ml.m5.24xlarge", 96, 384, "ml.m5", 5.530),
        _sm_shape("ml.c5.xlarge", 4, 8, "ml.c5", 0.204),
        _sm_shape("ml.c5.2xlarge", 8, 16, "ml.c5", 0.408),
        _sm_shape("ml.c5.4xlarge", 16, 32, "ml.c5", 0.816),
        _sm_shape("ml.c5.9xlarge", 36, 72, "ml.c5", 1.836),
        _sm_shape("ml.c5.18xlarge", 72, 144, "ml.c5", 3.672),
        _sm_shape("ml.r5.large", 2, 16, "ml.r5", 0.151),
        _sm_shape("ml.r5.xlarge", 4, 32, "ml.r5", 0.302),
        _sm_shape("ml.r5.2xlarge", 8, 64, "ml.r5", 0.605),
        _sm_shape("ml.r5.4xlarge", 16, 128, "ml.r5", 1.210),
        _sm_shape("ml.r5.12xlarge", 48, 384, "ml.r5", 3.629),
        _sm_shape("ml.g4dn.xlarge", 4, 16, "ml.g4dn", 0.736, gpu=("T4-16G", 1)),
        _sm_shape("ml.g4dn.2xlarge", 8, 32, "ml.g4dn", 0.940, gpu=("T4-16G", 1)),
        _sm_shape("ml.g4dn.4xlarge", 16, 64, "ml.g4dn", 1.505, gpu=("T4-16G", 1)),
        _sm_shape("ml.g4dn.12xlarge", 48, 192, "ml.g4dn", 4.890, gpu=("T4-16G", 4)),
        _sm_shape("ml.g5.xlarge", 4, 16, "ml.g5", 1.408, gpu=("A10G-24G", 1)),
        _sm_shape("ml.g5.2xlarge", 8, 32, "ml.g5", 1.515, gpu=("A10G-24G", 1)),
        _sm_shape("ml.g5.4xlarge", 16, 64, "ml.g5", 2.030, gpu=("A10G-24G", 1)),
        _sm_shape("ml.g5.8xlarge", 32, 128, "ml.g5", 3.060, gpu=("A10G-24G", 1)),
        _sm_shape("ml.g5.12xlarge", 48, 192, "ml.g5", 7.090, gpu=("A10G-24G", 4)),
        _sm_shape("ml.g5.48xlarge", 192, 768, "ml.g5", 20.360, gpu=("A10G-24G", 8)),
        _sm_shape("ml.g6.xlarge", 4, 16, "ml.g6", 1.127, gpu=("L4-24G", 1)),
        _sm_shape("ml.g6.2xlarge", 8, 32, "ml.g6", 1.372, gpu=("L4-24G", 1)),
        _sm_shape("ml.g6.4xlarge", 16, 64, "ml.g6", 1.861, gpu=("L4-24G", 1)),
        _sm_shape("ml.g6.12xlarge", 48, 192, "ml.g6", 6.443, gpu=("L4-24G", 4)),
        _sm_shape("ml.p4d.24xlarge", 96, 1152, "ml.p4d", 37.688, gpu=("A100-40G", 8)),
        _sm_shape("ml.p4de.24xlarge", 96, 1152, "ml.p4de", 47.110, gpu=("A100-80G", 8)),
        _sm_shape("ml.p5.48xlarge", 192, 2048, "ml.p5", 113.064, gpu=("H100-80G", 8)),
    ]
    return merge_catalog(base, extra)


def filter_sagemaker_catalog(
    catalog: Sequence[Mapping[str, Any]],
    prior_type: Optional[str],
    *,
    families: Optional[Sequence[str]] = None,
    allowed: Optional[Sequence[str]] = None,
) -> List[Dict[str, Any]]:
    """Filter SageMaker catalog preserving GPU count invariant (aws.md §3.2)."""
    filtered = filter_catalog(catalog, prior_type, families=families, allowed=allowed)
    prior_shape = find_shape(catalog, prior_type) if prior_type else None
    prior_gpu = prior_shape.get("gpu") if prior_shape is not None else None
    if prior_gpu is not None:
        pgc = int(prior_gpu["count"])
        filtered = [s for s in filtered if s["name"] == prior_type or (s.get("gpu") is not None and int(s["gpu"]["count"]) == pgc)]
    elif prior_shape is not None:
        filtered = [s for s in filtered if s["name"] == prior_type or s.get("gpu") is None]
    return filtered


def aws_batch_ec2_catalog(extra: Sequence[Mapping[str, Any]] = ()) -> List[Dict[str, Any]]:
    """Built-in EC2 instance catalog for AWS Batch on EC2 (packed model)."""
    base = [
        make_shape("m5.large", 2, 8, "m5", 0.096, 0.035),
        make_shape("m5.xlarge", 4, 16, "m5", 0.192, 0.070),
        make_shape("m5.2xlarge", 8, 32, "m5", 0.384, 0.140),
        make_shape("m5.4xlarge", 16, 64, "m5", 0.768, 0.280),
        make_shape("m5.8xlarge", 32, 128, "m5", 1.536, 0.560),
        make_shape("c5.xlarge", 4, 8, "c5", 0.170, 0.060),
        make_shape("c5.2xlarge", 8, 16, "c5", 0.340, 0.120),
        make_shape("c5.4xlarge", 16, 32, "c5", 0.680, 0.240),
        make_shape("r5.xlarge", 4, 32, "r5", 0.252, 0.090),
        make_shape("r5.2xlarge", 8, 64, "r5", 0.504, 0.180),
        make_shape("r5.4xlarge", 16, 128, "r5", 1.008, 0.360),
        make_shape("g5.xlarge", 4, 16, "g5", 1.006, 0.350, gpu=("A10G-24G", 1)),
        make_shape("g5.2xlarge", 8, 32, "g5", 1.212, 0.420, gpu=("A10G-24G", 1)),
        make_shape("g5.4xlarge", 16, 64, "g5", 1.624, 0.560, gpu=("A10G-24G", 1)),
        make_shape("g5.12xlarge", 48, 192, "g5", 5.672, 1.980, gpu=("A10G-24G", 4)),
    ]
    return merge_catalog(base, extra)


# Exact legal AWS Batch Fargate vCPU -> memory (MiB) table (aws.md §4.2).
_FARGATE_TABLE: List[Tuple[int, List[int]]] = [
    (250, [512, 1024, 2048]),
    (500, [1024, 2048, 3072, 4096]),
    (1000, [2048, 3072, 4096, 5120, 6144, 7168, 8192]),
    (2000, [g * 1024 for g in range(4, 17)]),
    (4000, [g * 1024 for g in range(8, 31)]),
    (8000, [g * 1024 for g in range(16, 61, 4)]),
    (16000, [g * 1024 for g in range(32, 121, 8)]),
    # AWS Batch on Fargate 32 vCPU supports only 60 GiB, 120 GiB, and 244 GiB.
    (32000, [61440, 122880, 249856]),
]


def aws_fargate_combos() -> List[Dict[str, Any]]:
    """Wire-format ``RequestModel::Combos`` list for AWS Batch on Fargate."""
    return [{"cpu": cpu_m, "memory": [m * MIB for m in mems]} for cpu_m, mems in _FARGATE_TABLE]


def is_legal_fargate_combo(vcpu: float, mem_mib: int) -> bool:
    """True if ``(vcpu, mem_mib)`` is a legal AWS Batch Fargate pair."""
    cpu_m = int(round(vcpu * 1000))
    for c, mems in _FARGATE_TABLE:
        if c == cpu_m:
            return int(mem_mib) in mems
    return False


def format_vcpu(milli_cpu: int) -> str:
    """Format millicores as an AWS Batch VCPU string (e.g. ``'0.25'``, ``'2'``)."""
    v = milli_cpu / 1000.0
    if abs(v - round(v)) < 1e-6:
        return str(int(round(v)))
    return f"{v:.2f}".rstrip("0").rstrip(".")


def bytes_to_mib_ceil(mem_bytes: int) -> int:
    return max(1, (int(mem_bytes) + MIB - 1) // MIB)
