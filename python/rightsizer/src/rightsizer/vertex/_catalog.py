"""Built-in Google Vertex AI machine-type catalog and accelerator map (managed-ml.md §1)."""

from __future__ import annotations

from typing import Any, Dict, List, Mapping, Optional, Sequence

from rightsizer._managed import find_shape, make_shape

ACCEL_TO_CANONICAL: Dict[str, str] = {
    "NVIDIA_TESLA_T4": "T4-16G",
    "NVIDIA_L4": "L4-24G",
    "NVIDIA_TESLA_A100": "A100-40G",
    "NVIDIA_A100_80GB": "A100-80G",
    "NVIDIA_H100_80GB": "H100-80G",
    "NVIDIA_H100_MEGA_80GB": "H100-80G",
    "NVIDIA_H200_141GB": "H200-141G",
    "NVIDIA_B200": "B200-180G",
    "TPU_V5_LITEPOD": "TPU-V5E",
    "TPU_V5P": "TPU-V5P",
    "TPU_V6E": "TPU-V6E",
}

CANONICAL_TO_ACCEL: Dict[str, str] = {
    "T4-16G": "NVIDIA_TESLA_T4",
    "L4-24G": "NVIDIA_L4",
    "A100-40G": "NVIDIA_TESLA_A100",
    "A100-80G": "NVIDIA_A100_80GB",
    "H100-80G": "NVIDIA_H100_80GB",
    "H200-141G": "NVIDIA_H200_141GB",
    "B200-180G": "NVIDIA_B200",
    "TPU-V5E": "TPU_V5_LITEPOD",
    "TPU-V5P": "TPU_V5P",
    "TPU-V6E": "TPU_V6E",
}

_ATTACHABLE_GPU_HR: Dict[str, float] = {
    "T4-16G": 0.42,
    "L4-24G": 0.72,
    "A100-40G": 3.52,
    "A100-80G": 4.75,
    "H100-80G": 11.0,
}


def vertex_catalog() -> List[Dict[str, Any]]:
    """Built-in GCP / Vertex AI training machine catalog (us-central1 indicative)."""
    return [
        # e2-standard
        make_shape("e2-standard-2", 2, 8.0, "e2-standard", 0.080, 0.024, flex_price=0.052),
        make_shape("e2-standard-4", 4, 16.0, "e2-standard", 0.161, 0.048, flex_price=0.105),
        make_shape("e2-standard-8", 8, 32.0, "e2-standard", 0.322, 0.097, flex_price=0.209),
        make_shape("e2-standard-16", 16, 64.0, "e2-standard", 0.644, 0.193, flex_price=0.419),
        make_shape("e2-standard-32", 32, 128.0, "e2-standard", 1.288, 0.386, flex_price=0.837),
        # n1-standard
        make_shape("n1-standard-4", 4, 15.0, "n1-standard", 0.228, 0.050, flex_price=0.148),
        make_shape("n1-standard-8", 8, 30.0, "n1-standard", 0.456, 0.100, flex_price=0.296),
        make_shape("n1-standard-16", 16, 60.0, "n1-standard", 0.912, 0.200, flex_price=0.593),
        make_shape("n1-standard-32", 32, 120.0, "n1-standard", 1.824, 0.400, flex_price=1.186),
        make_shape("n1-standard-64", 64, 240.0, "n1-standard", 3.648, 0.800, flex_price=2.371),
        make_shape("n1-standard-96", 96, 360.0, "n1-standard", 5.472, 1.200, flex_price=3.557),
        # n1-highmem
        make_shape("n1-highmem-4", 4, 26.0, "n1-highmem", 0.284, 0.062, flex_price=0.185),
        make_shape("n1-highmem-8", 8, 52.0, "n1-highmem", 0.568, 0.125, flex_price=0.369),
        make_shape("n1-highmem-16", 16, 104.0, "n1-highmem", 1.136, 0.250, flex_price=0.738),
        make_shape("n1-highmem-32", 32, 208.0, "n1-highmem", 2.272, 0.500, flex_price=1.477),
        make_shape("n1-highmem-64", 64, 416.0, "n1-highmem", 4.544, 1.000, flex_price=2.954),
        make_shape("n1-highmem-96", 96, 624.0, "n1-highmem", 6.816, 1.500, flex_price=4.430),
        # n2-standard
        make_shape("n2-standard-4", 4, 16.0, "n2-standard", 0.233, 0.056, flex_price=0.151),
        make_shape("n2-standard-8", 8, 32.0, "n2-standard", 0.466, 0.112, flex_price=0.303),
        make_shape("n2-standard-16", 16, 64.0, "n2-standard", 0.932, 0.224, flex_price=0.606),
        make_shape("n2-standard-32", 32, 128.0, "n2-standard", 1.864, 0.447, flex_price=1.212),
        make_shape("n2-standard-64", 64, 256.0, "n2-standard", 3.728, 0.895, flex_price=2.423),
        make_shape("n2-standard-96", 96, 384.0, "n2-standard", 5.592, 1.342, flex_price=3.635),
        # n2-highmem
        make_shape("n2-highmem-4", 4, 32.0, "n2-highmem", 0.314, 0.075, flex_price=0.204),
        make_shape("n2-highmem-8", 8, 64.0, "n2-highmem", 0.629, 0.151, flex_price=0.409),
        make_shape("n2-highmem-16", 16, 128.0, "n2-highmem", 1.257, 0.302, flex_price=0.817),
        make_shape("n2-highmem-32", 32, 256.0, "n2-highmem", 2.514, 0.603, flex_price=1.634),
        make_shape("n2-highmem-64", 64, 512.0, "n2-highmem", 5.028, 1.207, flex_price=3.268),
        # c2-standard
        make_shape("c2-standard-4", 4, 16.0, "c2-standard", 0.250, 0.060, flex_price=0.163),
        make_shape("c2-standard-8", 8, 32.0, "c2-standard", 0.501, 0.120, flex_price=0.326),
        make_shape("c2-standard-16", 16, 64.0, "c2-standard", 1.002, 0.240, flex_price=0.651),
        make_shape("c2-standard-30", 30, 120.0, "c2-standard", 1.878, 0.451, flex_price=1.221),
        make_shape("c2-standard-60", 60, 240.0, "c2-standard", 3.756, 0.901, flex_price=2.441),
        # g2-standard (L4)
        make_shape("g2-standard-4", 4, 16.0, "g2-standard", 0.848, 0.339, gpu=("L4-24G", 1), flex_price=0.551),
        make_shape("g2-standard-8", 8, 32.0, "g2-standard", 1.040, 0.416, gpu=("L4-24G", 1), flex_price=0.676),
        make_shape("g2-standard-12", 12, 48.0, "g2-standard", 1.232, 0.493, gpu=("L4-24G", 1), flex_price=0.801),
        make_shape("g2-standard-16", 16, 64.0, "g2-standard", 1.424, 0.570, gpu=("L4-24G", 1), flex_price=0.926),
        make_shape("g2-standard-24", 24, 96.0, "g2-standard", 2.464, 0.986, gpu=("L4-24G", 2), flex_price=1.602),
        make_shape("g2-standard-48", 48, 192.0, "g2-standard", 4.928, 1.971, gpu=("L4-24G", 4), flex_price=3.203),
        make_shape("g2-standard-96", 96, 384.0, "g2-standard", 9.856, 3.942, gpu=("L4-24G", 8), flex_price=6.406),
        # a2-highgpu (A100 40G)
        make_shape("a2-highgpu-1g", 12, 85.0, "a2-highgpu", 4.408, 1.543, gpu=("A100-40G", 1), flex_price=2.424),
        make_shape("a2-highgpu-2g", 24, 170.0, "a2-highgpu", 8.816, 3.086, gpu=("A100-40G", 2), flex_price=4.849),
        make_shape("a2-highgpu-4g", 48, 340.0, "a2-highgpu", 17.632, 6.171, gpu=("A100-40G", 4), flex_price=9.698),
        make_shape("a2-highgpu-8g", 96, 680.0, "a2-highgpu", 35.264, 12.342, gpu=("A100-40G", 8), flex_price=19.395),
        # a2-ultragpu (A100 80G)
        make_shape("a2-ultragpu-1g", 12, 170.0, "a2-ultragpu", 6.088, 2.131, gpu=("A100-80G", 1), flex_price=3.348),
        make_shape("a2-ultragpu-2g", 24, 340.0, "a2-ultragpu", 12.176, 4.262, gpu=("A100-80G", 2), flex_price=6.697),
        make_shape("a2-ultragpu-4g", 48, 680.0, "a2-ultragpu", 24.352, 8.523, gpu=("A100-80G", 4), flex_price=13.394),
        make_shape("a2-ultragpu-8g", 96, 1360.0, "a2-ultragpu", 48.704, 17.046, gpu=("A100-80G", 8), flex_price=26.787),
        # a3-highgpu / a3-megagpu (H100 80G)
        make_shape("a3-highgpu-1g", 26, 234.0, "a3-highgpu", 13.250, 4.638, gpu=("H100-80G", 1), flex_price=7.288),
        make_shape("a3-highgpu-2g", 52, 468.0, "a3-highgpu", 26.500, 9.275, gpu=("H100-80G", 2), flex_price=14.575),
        make_shape("a3-highgpu-4g", 104, 936.0, "a3-highgpu", 53.000, 18.550, gpu=("H100-80G", 4), flex_price=29.150),
        make_shape("a3-highgpu-8g", 208, 1872.0, "a3-highgpu", 106.000, 37.100, gpu=("H100-80G", 8), flex_price=58.300),
        make_shape("a3-megagpu-8g", 208, 1872.0, "a3-megagpu", 118.000, 41.300, gpu=("H100-80G", 8), flex_price=64.900),
        # a3-ultragpu (H200 141G)
        make_shape("a3-ultragpu-8g", 224, 2952.0, "a3-ultragpu", 142.000, 49.700, gpu=("H200-141G", 8), flex_price=78.100),
    ]


def canonical_accelerator(native_accel: str) -> str:
    return ACCEL_TO_CANONICAL.get(native_accel, native_accel)


def resolve_machine_spec(
    catalog: Sequence[Mapping[str, Any]],
    machine_type: str,
    accelerator_type: Optional[str] = None,
    accelerator_count: Optional[int] = None,
) -> Optional[Dict[str, Any]]:
    """Resolve ``machine_spec`` (including N1 + attached GPU) to a Shape dict."""
    base = find_shape(catalog, machine_type)
    if base is None:
        return None
    shape = dict(base)
    shape["price"] = dict(base.get("price", {}))
    cnt = int(accelerator_count or 0)
    if accelerator_type and accelerator_type != "ACCELERATOR_TYPE_UNSPECIFIED" and cnt > 0 and not shape.get("gpu"):
        canon = canonical_accelerator(accelerator_type)
        addon = _ATTACHABLE_GPU_HR.get(canon, 1.0) * cnt
        for k, v in list(shape["price"].items()):
            mult = 0.35 if k == "spot" else (0.55 if k == "flex_start" else 1.0)
            shape["price"][k] = float(v) + addon * mult
        shape["gpu"] = {"accel": canon, "count": cnt}
    return shape
