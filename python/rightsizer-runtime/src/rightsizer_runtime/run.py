"""Self-report wrapper for managed ML and standalone jobs (managed-ml.md §0.4).

Usage::

    python -m rightsizer.run -- python train.py --epochs 10
    python -m rightsizer_runtime.run --key gcp://proj/sa/custom-job/train \\
        --store gs://bucket/rsz -- python train.py

Runs ``CMD`` as a subprocess while sampling cgroup/process memory, CPU and NVML
GPU memory at sub-second resolution (default 0.5 s), then writes a ``RunRecord``
to the history store and exits with the child's exact exit code.

S1: no failure in rightsizer (missing store, bad key, probe error, unwritable
store) ever prevents ``CMD`` from running or alters its exit code.
"""

from __future__ import annotations

import logging
import os
import signal
import subprocess
import sys
from typing import Any, List, Mapping, Optional, Sequence, Tuple

from .env import DecisionEnv, read_decision
from .measure import MeasurementScope
from .record import RunRecordWriter
from .wire import (
    Confidence,
    Mode,
    OutcomeSource,
    RunRecord,
    RunStatus,
    Trust,
    new_ulid,
    utcnow,
)

log = logging.getLogger("rightsizer.runtime.run")

DEFAULT_INTERVAL_S = 0.5


def _sanitize_seg(raw: str, fallback: str = "default") -> str:
    cleaned = "".join(c if (c.isalnum() or c in "._@+=,-") else "-" for c in raw.strip())[:120]
    return fallback if cleaned in ("", ".", "..") else cleaned


def infer_key_from_env(environ: Mapping[str, str]) -> Optional[str]:
    """Best-effort workload key from Vertex AI / Azure ML / Databricks runtime env."""
    explicit = environ.get("RIGHTSIZER_KEY")
    if explicit:
        return explicit

    # Vertex AI CustomJob / Pipeline container environment.
    if environ.get("CLOUD_ML_JOB_ID") or environ.get("AIP_MODEL_DIR"):
        proj = _sanitize_seg(environ.get("GOOGLE_CLOUD_PROJECT") or environ.get("CLOUD_ML_PROJECT_ID") or "default")
        principal = _sanitize_seg(environ.get("RIGHTSIZER_PRINCIPAL") or "default")
        name = _sanitize_seg(environ.get("CLOUD_ML_JOB_NAME") or environ.get("CLOUD_ML_JOB_ID") or "custom-job")
        return f"gcp://{proj}/{principal}/custom-job/{name}"

    # Azure ML job environment.
    if environ.get("AZUREML_RUN_ID"):
        sub = _sanitize_seg(environ.get("AZUREML_ARM_SUBSCRIPTION") or "default")
        ws = _sanitize_seg(environ.get("AZUREML_ARM_WORKSPACE_NAME") or "default")
        principal = _sanitize_seg(environ.get("RIGHTSIZER_PRINCIPAL") or "default")
        exp = _sanitize_seg(environ.get("AZUREML_EXPERIMENT_NAME") or environ.get("AZUREML_RUN_ID") or "job")
        return f"azure://{sub}/{ws}/{principal}/command/{exp}"

    # Databricks job/cluster environment.
    if environ.get("DATABRICKS_RUNTIME_VERSION") or environ.get("DB_CLUSTER_ID"):
        ws = _sanitize_seg(environ.get("DATABRICKS_WORKSPACE_ID") or environ.get("DB_INSTANCE_TYPE") or "default")
        run_as = _sanitize_seg(environ.get("RIGHTSIZER_PRINCIPAL") or "default")
        job = _sanitize_seg(environ.get("DATABRICKS_JOB_NAME") or environ.get("DATABRICKS_JOB_ID") or "job")
        return f"databricks://{ws}/{run_as}/job/{job}"

    return None


def infer_store_from_env(environ: Mapping[str, str]) -> Optional[str]:
    for var in ("RIGHTSIZER__HISTORY__URI", "RIGHTSIZER_HISTORY_URI", "RIGHTSIZER_STORE"):
        val = environ.get(var)
        if val:
            return val
    return None


def classify_exit_code(returncode: int) -> Tuple[RunStatus, Confidence]:
    """Map a subprocess return code to ``(RunStatus, Confidence)``."""
    if returncode == 0:
        return RunStatus.SUCCEEDED, Confidence.OBSERVED
    if returncode in (137, -9):
        return RunStatus.OOM_KILLED, Confidence.INFERRED
    if returncode in (143, -15):
        return RunStatus.PREEMPTED, Confidence.INFERRED
    if returncode == 124:
        return RunStatus.TIMEOUT, Confidence.INFERRED
    return RunStatus.FAILED, Confidence.OBSERVED


def _parse_args(argv: Sequence[str]) -> Tuple[dict[str, Any], List[str]]:
    opts: dict[str, Any] = {
        "key": None,
        "store": None,
        "interval_s": DEFAULT_INTERVAL_S,
        "invocation": None,
        "attempt": 1,
        "attribution": "container",
    }
    args = list(argv)
    if "--" in args:
        sep = args.index("--")
        head, cmd = args[:sep], args[sep + 1 :]
    else:
        head, cmd = [], []
        i = 0
        while i < len(args):
            a = args[i]
            if a in ("--key", "--store", "--interval", "--invocation", "--attempt", "--attribution"):
                head.extend(args[i : i + 2])
                i += 2
            elif a.startswith(("--key=", "--store=", "--interval=", "--invocation=", "--attempt=", "--attribution=")):
                head.append(a)
                i += 1
            elif a in ("-h", "--help"):
                head.append(a)
                i += 1
            else:
                cmd = args[i:]
                break

    i = 0
    while i < len(head):
        a = head[i]
        if a in ("-h", "--help"):
            opts["help"] = True
            i += 1
            continue
        if "=" in a:
            flag, val = a.split("=", 1)
            i += 1
        else:
            flag = a
            val = head[i + 1] if i + 1 < len(head) else ""
            i += 2
        if flag == "--key":
            opts["key"] = val or None
        elif flag == "--store":
            opts["store"] = val or None
        elif flag == "--interval":
            try:
                opts["interval_s"] = max(0.05, float(val))
            except ValueError:
                pass
        elif flag == "--invocation":
            opts["invocation"] = val or None
        elif flag == "--attempt":
            try:
                opts["attempt"] = max(1, int(val))
            except ValueError:
                pass
        elif flag == "--attribution":
            if val in ("container", "process"):
                opts["attribution"] = val
    return opts, cmd


def run_command(
    cmd: Sequence[str],
    *,
    key: Optional[str] = None,
    store: Optional[str] = None,
    interval_s: float = DEFAULT_INTERVAL_S,
    invocation_id: Optional[str] = None,
    attempt: int = 1,
    attribution: str = "container",
    environ: Optional[Mapping[str, str]] = None,
    writer: Optional[RunRecordWriter] = None,
) -> Tuple[int, Optional[RunRecord]]:
    """Run ``cmd`` under a :class:`MeasurementScope` and record one :class:`RunRecord`.

    Returns ``(exit_code, record_or_none)``. S1-guarded: measurement or storage
    errors never prevent ``cmd`` from executing or alter its exit code.
    """
    env = dict(os.environ if environ is None else environ)
    decision: Optional[DecisionEnv] = None
    try:
        decision = read_decision(env)
    except Exception as e:
        log.warning("rightsizer.run: ignoring decision env: %s", e)

    resolved_key = key or (decision.key if decision is not None else None) or infer_key_from_env(env)
    resolved_store = store or infer_store_from_env(env)
    disabled = decision is not None and decision.mode is Mode.OFF

    scope: Optional[MeasurementScope] = None
    if not disabled and resolved_key and (writer is not None or resolved_store):
        try:
            scope = MeasurementScope(interval_s=interval_s, attribution=attribution)
            scope.start()
        except Exception as e:
            log.warning("rightsizer.run: measurement not started: %s", e)
            scope = None

    started_at = utcnow()
    proc = subprocess.Popen(list(cmd), env=env if environ is not None else None)

    # Forward termination signals to the child process cleanly.
    prev_handlers: dict[int, Any] = {}
    for sig_name in ("SIGTERM", "SIGINT"):
        sig = getattr(signal, sig_name, None)
        if sig is None:
            continue
        try:
            def _fwd(signum: int, _frame: Any, _p: subprocess.Popen[Any] = proc) -> None:
                try:
                    _p.send_signal(signum)
                except OSError:
                    pass

            prev_handlers[int(sig)] = signal.signal(sig, _fwd)
        except (ValueError, OSError):
            pass

    try:
        rc = proc.wait()
    finally:
        for sig_num, handler in prev_handlers.items():
            try:
                signal.signal(sig_num, handler)
            except (ValueError, OSError):
                pass

    exit_code = rc if rc >= 0 else 128 + abs(rc)
    status, conf = classify_exit_code(rc)

    rec: Optional[RunRecord] = None
    if scope is not None and resolved_key:
        try:
            result = scope.stop(status)
            inv = invocation_id or (
                env.get("CLOUD_ML_JOB_ID")
                or env.get("AZUREML_RUN_ID")
                or env.get("DATABRICKS_RUN_ID")
                or new_ulid()
            )
            rec = RunRecord(
                key=resolved_key,
                invocation_id=inv,
                attempt=attempt,
                decision_id=decision.decision_id if decision is not None else None,
                started_at=result.started_at if result is not None else started_at,
                requested=decision.requested if decision is not None else None,
                status=status,
                status_confidence=conf,
                memory_peak=result.memory_peak if result is not None else None,
                cpu_mean=result.cpu_mean if result is not None else None,
                cpu_peak_window=result.cpu_peak_window if result is not None else None,
                cpu_throttled_frac=result.cpu_throttled_frac if result is not None else None,
                gpu_memory_peak=result.gpu_memory_peak if result is not None else None,
                gpu_util_mean=result.gpu_util_mean if result is not None else None,
                t_peak_frac=result.t_peak_frac if (result is not None and result.memory_peak is not None) else None,
                duration_s=result.duration_s if result is not None else None,
                source=OutcomeSource.cgroup() if (result is not None and result.from_cgroup) else OutcomeSource.self_report(),
                trust=Trust.UNVERIFIED,
            )
            w = writer or (RunRecordWriter(resolved_store) if resolved_store else None)
            if w is not None:
                w.write(rec)
                w.flush()
        except Exception as e:
            log.warning("rightsizer.run: failed to record outcome: %s", e)

    return exit_code, rec


def main(argv: Optional[Sequence[str]] = None) -> int:
    opts, cmd = _parse_args(sys.argv[1:] if argv is None else argv)
    if opts.get("help") or not cmd:
        sys.stderr.write(
            "usage: python -m rightsizer.run [--key KEY] [--store URI] "
            "[--interval S] [--invocation ID] [--attempt N] -- CMD [ARGS...]\n"
        )
        return 0 if opts.get("help") else 2
    code, _ = run_command(
        cmd,
        key=opts["key"],
        store=opts["store"],
        interval_s=opts["interval_s"],
        invocation_id=opts["invocation"],
        attempt=opts["attempt"],
        attribution=opts["attribution"],
    )
    return code


if __name__ == "__main__":
    raise SystemExit(main())
