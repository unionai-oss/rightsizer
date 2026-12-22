"""Shared helpers for managed ML platform integrations (Vertex AI, Azure ML, Databricks).

Stdlib-only: cloud SDKs are imported lazily only inside live API helpers so
offline sizing, spec rewriting, and catalog inspection work with zero extra
dependencies.
"""

from __future__ import annotations

import datetime as _dt
import json
import re
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple

GIB = 1 << 30
MIB = 1 << 20
DEFAULT_RESERVED_FRAC = 0.05
CONTROL_FLOW = (KeyboardInterrupt, SystemExit, GeneratorExit)


def parse_bool(val: Any, default: bool = False) -> bool:
    """Parse booleans safely, including string forms like ``'False'`` / ``'0'``."""
    if val is None:
        return default
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)):
        return bool(val)
    s = str(val).strip().lower()
    if s in ("1", "true", "yes", "on"):
        return True
    if s in ("0", "false", "no", "off", ""):
        return False
    return default


def platform_config(engine: Any, section: str) -> Dict[str, Any]:
    """Read ``[<section>]`` from an Engine's loaded TOML config without raising."""
    try:
        if engine is None:
            from rightsizer import default_engine

            engine = default_engine()
        cfg = getattr(engine, "config", None)
        if isinstance(cfg, Mapping):
            sec = cfg.get(section)
            if isinstance(sec, Mapping):
                return dict(sec)
    except CONTROL_FLOW:
        raise
    except BaseException:
        pass
    return {}


def decision_env_payload(
    decision: Mapping[str, Any],
    *,
    fallback_key: str = "",
    measured: bool = False,
) -> Optional[str]:
    """Encode ``RIGHTSIZER_DECISION`` as canonical ``DecisionEnv`` JSON (skipping ``mode == 'off'``)."""
    mode_s = str(decision.get("mode") or "recommend").lower()
    if mode_s == "off":
        return None
    d_id = str(decision.get("decision_id") or decision.get("id") or "").strip()
    if not d_id:
        return None
    key = str(decision.get("key") or fallback_key or "").strip()
    try:
        from rightsizer_runtime.env import DecisionEnv
        from rightsizer_runtime.wire import Mode, ResourceSpec

        applied = decision.get("applied")
        req_spec = ResourceSpec.from_dict(applied, allow_unknown=True) if isinstance(applied, Mapping) else None
        return DecisionEnv(
            decision_id=d_id,
            key=key,
            mode=Mode.parse(mode_s),
            requested=req_spec,
            measured=bool(measured),
        ).to_json()
    except Exception:
        # Synthetic non-ULID mock decision IDs in tests pass through as bare string.
        return d_id


def extract_decision_id(raw: Any) -> Optional[str]:
    """Extract a ``decision_id`` from either canonical ``DecisionEnv`` JSON or a bare ID string."""
    if not isinstance(raw, str):
        return None
    s = raw.strip()
    if not s:
        return None
    if s.startswith("{"):
        try:
            obj = json.loads(s)
            if isinstance(obj, Mapping) and obj.get("decision_id"):
                return str(obj["decision_id"])
        except Exception:
            return None
    return s


def default_reserved(mem_bytes: int) -> int:
    return min(int(round(mem_bytes * DEFAULT_RESERVED_FRAC)), 4 * GIB)


def make_shape(
    name: str,
    vcpus: int,
    mem_gib: float,
    family: str,
    standard_price: float,
    spot_price: float,
    *,
    gpu: Optional[Tuple[str, int]] = None,
    flex_price: Optional[float] = None,
) -> Dict[str, Any]:
    """Build a wire-format ``Shape`` dictionary matching ``rightsizer_core::Shape``."""
    mem_bytes = int(round(mem_gib * GIB))
    price: Dict[str, float] = {"standard": float(standard_price), "spot": float(spot_price)}
    if flex_price is not None:
        price["flex_start"] = float(flex_price)
    d: Dict[str, Any] = {
        "name": name,
        "cpu": int(vcpus * 1000),
        "memory": mem_bytes,
        "reserved": default_reserved(mem_bytes),
        "family": family,
        "price": price,
    }
    if gpu is not None:
        d["gpu"] = {"accel": gpu[0], "count": int(gpu[1])}
    return d


def shape_usable(shape: Mapping[str, Any]) -> int:
    return max(0, int(shape["memory"]) - int(shape.get("reserved", 0)))


def shape_to_prior_dict(shape: Mapping[str, Any]) -> Dict[str, Any]:
    req: Dict[str, Any] = {"cpu": int(shape["cpu"]), "memory": shape_usable(shape)}
    if shape.get("gpu") is not None:
        req["gpu"] = dict(shape["gpu"])
    return {"requests": req, "limits": {}}


def merge_catalog(base: Sequence[Dict[str, Any]], extra: Sequence[Mapping[str, Any]]) -> List[Dict[str, Any]]:
    out = [dict(s) for s in base]
    if not extra:
        return out
    idx = {s["name"]: i for i, s in enumerate(out)}
    for raw in extra:
        sh = dict(raw)
        name = sh["name"]
        if name in idx:
            out[idx[name]] = sh
        else:
            idx[name] = len(out)
            out.append(sh)
    return out


def find_shape(catalog: Sequence[Mapping[str, Any]], name: str) -> Optional[Mapping[str, Any]]:
    for s in catalog:
        if s.get("name") == name:
            return s
    return None


def filter_catalog(
    catalog: Sequence[Mapping[str, Any]],
    prior_name: Optional[str] = None,
    families: Optional[Sequence[str]] = None,
    allowed: Optional[Sequence[str]] = None,
) -> List[Dict[str, Any]]:
    """Filter shapes by family / explicit allow-list (SPEC §5.8, aws.md §3.2)."""
    prior = find_shape(catalog, prior_name) if prior_name else None
    prior_family = prior.get("family") if prior is not None else None
    fam_set = set(families or ())
    allow_set = set(allowed) if allowed is not None else None
    out: List[Dict[str, Any]] = []
    for s in catalog:
        name = s["name"]
        if name == prior_name:
            out.append(dict(s))
            continue
        if allow_set is not None and name not in allow_set:
            continue
        if fam_set:
            if s.get("family") not in fam_set and s.get("family") != prior_family:
                continue
        elif prior_family is not None and s.get("family") != prior_family:
            continue
        out.append(dict(s))
    return out


def is_reduction(prior_requests: Mapping[str, Any], applied_requests: Mapping[str, Any]) -> bool:
    """True if ``applied_requests`` reduces memory or CPU relative to ``prior_requests``."""
    p_mem = prior_requests.get("memory")
    a_mem = applied_requests.get("memory")
    if p_mem is not None and a_mem is not None and int(a_mem) < int(p_mem):
        return True
    p_cpu = prior_requests.get("cpu")
    a_cpu = applied_requests.get("cpu")
    if p_cpu is not None and a_cpu is not None and int(a_cpu) < int(p_cpu):
        return True
    p_gpu = prior_requests.get("gpu")
    a_gpu = applied_requests.get("gpu")
    if isinstance(p_gpu, Mapping) and int(p_gpu.get("count") or 0) > 0:
        if not isinstance(a_gpu, Mapping) or int(a_gpu.get("count") or 0) < int(p_gpu.get("count") or 0):
            return True
    return False


def sanitize_segment(raw: str, fallback: str = "default") -> str:
    cleaned = "".join(c if (c.isalnum() or c in "._@+=,-") else "-" for c in raw.strip())[:120]
    return fallback if cleaned in ("", ".", "..") else cleaned


def sanitize_suffix(raw: str, fallback: str = "job") -> str:
    parts = []
    for seg in raw.split("/"):
        clean = "".join(c for c in seg if not c.isspace() and ord(c) >= 32)
        if clean and clean not in (".", ".."):
            parts.append(clean)
    return "/".join(parts)[:500] if parts else fallback


_DURATION_RE = re.compile(r"^\s*(\d+)\s*([smhdw])\s*$", re.IGNORECASE)
_K8S_QTY_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)\s*([a-zA-Z]*)\s*$")


def parse_k8s_cpu(raw: Any) -> Optional[int]:
    """Parse Kubernetes CPU quantity (e.g. ``'500m'``, ``'2'``, ``'250000000n'``, ``1.5``) -> millicores."""
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        v = float(raw)
        return int(round(v * 1000)) if v >= 0 else None
    m = _K8S_QTY_RE.match(str(raw))
    if not m:
        return None
    val, unit = float(m.group(1)), m.group(2)
    if unit == "m":
        return int(round(val))
    if unit == "":
        return int(round(val * 1000))
    if unit == "n":
        return int(round(val / 1_000_000.0))
    if unit == "u":
        return int(round(val / 1_000.0))
    return None


def parse_k8s_memory(raw: Any) -> Optional[int]:
    """Parse Kubernetes memory quantity (e.g. ``'4Gi'``, ``'512Mi'``, ``'4G'``, ``'1e9'``) -> bytes."""
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        return int(raw) if raw >= 0 else None
    m = _K8S_QTY_RE.match(str(raw))
    if not m:
        return None
    val, unit = float(m.group(1)), m.group(2)
    mult = {
        "": 1,
        "Ki": 1024,
        "Mi": MIB,
        "Gi": GIB,
        "Ti": 1 << 40,
        "Pi": 1 << 50,
        "Ei": 1 << 60,
        "K": 1000,
        "k": 1000,
        "M": 1000**2,
        "G": 1000**3,
        "T": 1000**4,
        "P": 1000**5,
        "E": 1000**6,
    }.get(unit)
    return int(round(val * mult)) if mult is not None else None


def format_k8s_cpu(milli: int) -> str:
    if milli % 1000 == 0:
        return str(milli // 1000)
    return f"{milli}m"


def format_k8s_memory(mem_bytes: int) -> str:
    mib = max(1, (int(mem_bytes) + MIB - 1) // MIB)
    return f"{mib}Mi"


def parse_since(since: str) -> _dt.timedelta:
    """Parse durations like ``30d``, ``24h``, ``15m``, ``2w``."""
    m = _DURATION_RE.match(since)
    if not m:
        raise ValueError(f"invalid --since duration {since!r} (expected e.g. 30d, 24h, 2w)")
    n = int(m.group(1))
    unit = m.group(2).lower()
    mult = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}[unit]
    return _dt.timedelta(seconds=n * mult)


def parse_doc(text: str) -> Any:
    """Parse JSON or YAML (falling back to PyYAML if installed)."""
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        pass
    from rightsizer._deps import require_extra

    yaml = require_extra("yaml", "yaml", package="pyyaml", feature="YAML input parsing", error_cls=RuntimeError)
    return yaml.safe_load(text)


def replace_scalar(text: str, keys: Sequence[str], old_val: str, new_val: str, start: int = 0) -> Tuple[str, int, bool]:
    """Minimal-diff scalar replacement preserving YAML/JSON comments and formatting."""
    if old_val == new_val:
        return text, start, False
    pos = start
    while pos < len(text):
        best: Optional[Tuple[int, str]] = None
        for k in keys:
            for pat in (f'"{k}"', f"'{k}'", k):
                idx = text.find(pat, pos)
                if idx != -1 and (best is None or idx < best[0]):
                    best = (idx, pat)
        if best is None:
            return text, start, False
        key_idx, pat = best
        after_key = key_idx + len(pat)
        colon = text.find(":", after_key)
        if colon == -1:
            return text, start, False
        if not text[after_key:colon].strip() == "":
            pos = after_key
            continue
        # Search for old_val on the same line after ':'
        nl = text.find("\n", colon)
        line_end = len(text) if nl == -1 else nl
        val_slice = text[colon + 1 : line_end]
        vpos = val_slice.find(old_val)
        if vpos != -1:
            abs_start = colon + 1 + vpos
            abs_end = abs_start + len(old_val)
            after_ch = text[abs_end : abs_end + 1]
            if after_ch in ("", " ", "\t", "\r", "\n", '"', "'", ",", "}", "]", "#"):
                new_text = text[:abs_start] + new_val + text[abs_end:]
                return new_text, abs_start + len(new_val), True
        pos = after_key
    return text, start, False


def ingest_records(
    records: Iterable[Any],
    *,
    engine: Any = None,
    store_uri: Optional[str] = None,
) -> Dict[str, int]:
    """Write imported ``RunRecord`` items through an Engine or directly to a store."""
    recs = list(records)
    if engine is not None:
        if hasattr(engine, "import_runs"):
            return dict(engine.import_runs(recs))
        inserted = 0
        for r in recs:
            engine.outcome(r)
            inserted += 1
        engine.flush()
        return {"read": len(recs), "inserted": inserted}
    if store_uri:
        try:
            from rightsizer import Engine

            eng = Engine({"history": {"uri": store_uri, "durable": True, "shared": True}})
            return dict(eng.import_runs(recs))
        except Exception:
            from rightsizer_runtime.record import RunRecordWriter
            from rightsizer_runtime.wire import RunRecord

            w = RunRecordWriter(store_uri)
            inserted = 0
            for r in recs:
                rec_obj = r if isinstance(r, RunRecord) else RunRecord.from_dict(r, allow_unknown=True)
                if w.write(rec_obj):
                    inserted += 1
            w.flush()
            return {"read": len(recs), "inserted": inserted}
    from rightsizer import default_engine

    eng = default_engine()
    if hasattr(eng, "import_runs"):
        return dict(eng.import_runs(recs))
    inserted = 0
    for r in recs:
        eng.outcome(r)
        inserted += 1
    eng.flush()
    return {"read": len(recs), "inserted": inserted}
