"""Built-in Azure Machine Learning VM catalog, K8s InstanceType converter, and Azure Retail Prices refresher (managed-ml.md §3)."""

from __future__ import annotations

import json
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Mapping, Optional, Sequence

from rightsizer._managed import GIB, make_shape

ACCEL_TO_CANONICAL: Dict[str, str] = {
    "NVIDIA-Tesla-T4": "T4-16G",
    "NVIDIA-A10": "A10-24G",
    "NVIDIA-A100-40GB": "A100-40G",
    "NVIDIA-A100-80GB": "A100-80G",
    "NVIDIA-H100-80GB": "H100-80G",
    "NVIDIA-H200-141GB": "H200-141G",
}


def azureml_catalog() -> List[Dict[str, Any]]:
    """Built-in Azure ML VM catalog (eastus indicative hourly prices)."""
    return [
        # Dv5
        make_shape("Standard_D2s_v5", 2, 8.0, "Dv5", 0.096, 0.024),
        make_shape("Standard_D4s_v5", 4, 16.0, "Dv5", 0.192, 0.048),
        make_shape("Standard_D8s_v5", 8, 32.0, "Dv5", 0.384, 0.096),
        make_shape("Standard_D16s_v5", 16, 64.0, "Dv5", 0.768, 0.192),
        make_shape("Standard_D32s_v5", 32, 128.0, "Dv5", 1.536, 0.384),
        make_shape("Standard_D64s_v5", 64, 256.0, "Dv5", 3.072, 0.768),
        make_shape("Standard_D96s_v5", 96, 384.0, "Dv5", 4.608, 1.152),
        # Ev5
        make_shape("Standard_E4s_v5", 4, 32.0, "Ev5", 0.252, 0.063),
        make_shape("Standard_E8s_v5", 8, 64.0, "Ev5", 0.504, 0.126),
        make_shape("Standard_E16s_v5", 16, 128.0, "Ev5", 1.008, 0.252),
        make_shape("Standard_E32s_v5", 32, 256.0, "Ev5", 2.016, 0.504),
        make_shape("Standard_E64s_v5", 64, 512.0, "Ev5", 4.032, 1.008),
        # NCasT4_v3 (T4 16G)
        make_shape("Standard_NC4as_T4_v3", 4, 28.0, "NCasT4_v3", 0.526, 0.158, gpu=("T4-16G", 1)),
        make_shape("Standard_NC8as_T4_v3", 8, 56.0, "NCasT4_v3", 0.752, 0.226, gpu=("T4-16G", 1)),
        make_shape("Standard_NC16as_T4_v3", 16, 110.0, "NCasT4_v3", 1.204, 0.361, gpu=("T4-16G", 1)),
        make_shape("Standard_NC64as_T4_v3", 64, 440.0, "NCasT4_v3", 4.352, 1.306, gpu=("T4-16G", 4)),
        # NVadsA10_v5 (A10 24G)
        make_shape("Standard_NV36ads_A10_v5", 36, 440.0, "NVadsA10_v5", 3.600, 1.080, gpu=("A10-24G", 1)),
        make_shape("Standard_NV72ads_A10_v5", 72, 880.0, "NVadsA10_v5", 7.200, 2.160, gpu=("A10-24G", 2)),
        # NC_A100_v4 (A100 80G)
        make_shape("Standard_NC24ads_A100_v4", 24, 220.0, "NC_A100_v4", 3.673, 1.102, gpu=("A100-80G", 1)),
        make_shape("Standard_NC48ads_A100_v4", 48, 440.0, "NC_A100_v4", 7.346, 2.204, gpu=("A100-80G", 2)),
        make_shape("Standard_NC96ads_A100_v4", 96, 880.0, "NC_A100_v4", 14.692, 4.408, gpu=("A100-80G", 4)),
        # ND_A100_v4 (A100 40G / 80G)
        make_shape("Standard_ND96asr_v4", 96, 900.0, "ND_A100_v4", 27.200, 8.160, gpu=("A100-40G", 8)),
        make_shape("Standard_ND96amsr_A100_v4", 96, 1900.0, "ND_A100_v4", 32.770, 9.831, gpu=("A100-80G", 8)),
        # ND_H100_v5 (H100 80G)
        make_shape("Standard_ND96isr_H100_v5", 96, 1900.0, "ND_H100_v5", 98.320, 29.496, gpu=("H100-80G", 8)),
    ]


def _parse_k8s_mem_gib(raw: str) -> float:
    s = str(raw).strip()
    mults = {"Ki": 1 / (1024 * 1024), "Mi": 1 / 1024, "Gi": 1.0, "Ti": 1024.0, "K": 1e3 / GIB, "M": 1e6 / GIB, "G": 1e9 / GIB}
    for suf, mult in mults.items():
        if s.endswith(suf):
            return float(s[: -len(suf)]) * mult
    return float(s) / GIB


def shape_from_k8s_instance_type(
    cr: Mapping[str, Any],
    *,
    family: str = "k8s-instancetype",
    price_per_hr: float = 1.0,
    gpu_accel: Optional[str] = None,
) -> Dict[str, Any]:
    """Convert an Azure ML Kubernetes compute ``InstanceType`` CR into a Shape (managed-ml.md §3.2)."""
    name = str(cr.get("metadata", {}).get("name") or cr.get("name") or "defaultinstancetype")
    spec = cr.get("spec") or cr
    res = spec.get("resources") or {}
    req = res.get("requests") or res.get("limits") or {}
    cpu_raw = str(req.get("cpu", "2"))
    vcpus = max(1, int(round(float(cpu_raw[:-1]) / 1000.0 if cpu_raw.endswith("m") else float(cpu_raw))))
    mem_gib = _parse_k8s_mem_gib(str(req.get("memory", "8Gi")))
    gpu_cnt = int(req.get("nvidia.com/gpu") or 0)
    gpu = (gpu_accel or "A100-80G", gpu_cnt) if gpu_cnt > 0 else None
    return make_shape(name, vcpus, mem_gib, family, price_per_hr, price_per_hr, gpu=gpu)


def refresh_prices_from_retail_api(
    region: str = "eastus",
    catalog: Optional[Sequence[Mapping[str, Any]]] = None,
    *,
    timeout_s: float = 15.0,
) -> List[Dict[str, Any]]:
    """Refresh VM prices via the unauthenticated Azure Retail Prices API (managed-ml.md §3.3)."""
    shapes = [dict(s) for s in (catalog if catalog is not None else azureml_catalog())]
    by_sku = {s["name"]: s for s in shapes}
    flt = f"serviceName eq 'Virtual Machines' and armRegionName eq '{region}' and priceType eq 'Consumption'"
    url = f"https://prices.azure.com/api/retail/prices?$filter={urllib.parse.quote(flt)}"

    pages = 0
    while url and pages < 20:
        pages += 1
        with urllib.request.urlopen(url, timeout=timeout_s) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        for item in payload.get("Items") or ():
            sku = item.get("armSkuName")
            if sku not in by_sku:
                continue
            prod = str(item.get("productName") or "")
            if "Windows" in prod:
                continue
            price = float(item.get("retailPrice") or 0.0)
            if price <= 0.0:
                continue
            sh = by_sku[sku]
            prices = dict(sh.get("price") or {})
            meter = str(item.get("meterName") or "")
            if "Spot" in meter or "Low Priority" in meter:
                prices["spot"] = price
            else:
                prices["standard"] = price
            sh["price"] = prices
        url = payload.get("NextPageLink") or ""
    return shapes
