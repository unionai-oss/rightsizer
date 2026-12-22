"""Databricks SDK wrapper and bundle/job sizer: ``rs.databricks.sized(...)`` (managed-ml.md §4).

Scope in v1: single-node and GPU job clusters. Multi-node Spark clusters are
held (advisories only); serverless jobs without ``hardware_accelerator`` are
skipped cleanly. Deploy-time bundle edits apply increases only unless
``reconcile=True``.

S1: any rightsizer error is logged and the job/submission runs untouched.
"""

from __future__ import annotations

import copy
import json
import logging
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple, Union

from rightsizer._managed import (
    decision_env_payload,
    filter_catalog,
    find_shape,
    is_reduction,
    merge_catalog,
    parse_doc,
    platform_config,
    replace_scalar,
    sanitize_segment,
    sanitize_suffix,
    shape_to_prior_dict,
)
from rightsizer.databricks._catalog import databricks_catalog
from rightsizer.databricks._policy import ClusterPolicy
from rightsizer_runtime.wire import Mode

log = logging.getLogger("rightsizer.databricks")


def is_single_node_cluster(cluster: Mapping[str, Any]) -> bool:
    """True if ``cluster`` is a single-node Databricks job cluster (managed-ml.md §4)."""
    if cluster.get("autoscale") is not None:
        return False
    if "num_workers" in cluster and cluster["num_workers"] is not None:
        return int(cluster["num_workers"]) == 0
    spark_conf = cluster.get("spark_conf")
    if isinstance(spark_conf, Mapping) and str(spark_conf.get("spark.master") or "").startswith("local"):
        return True
    tags = cluster.get("custom_tags")
    if isinstance(tags, Mapping) and tags.get("ResourceClass") == "SingleNode":
        return True
    return False


def _policy_obj(policy: Optional[Union[ClusterPolicy, Mapping[str, Any]]]) -> Optional[ClusterPolicy]:
    if policy is None:
        return None
    return policy if isinstance(policy, ClusterPolicy) else ClusterPolicy(policy)


def _size_one_cluster(
    cluster: Dict[str, Any],
    *,
    unit_id: str,
    key: str,
    max_retries: int,
    catalog: Sequence[Mapping[str, Any]],
    engine: Any,
    mode: Optional[Any],
    families: Optional[Sequence[str]],
    allowed_node_types: Optional[Sequence[str]],
    policy: Optional[ClusterPolicy],
    reconcile: bool,
    deploy_time: bool,
    store_uri: Optional[str],
) -> Optional[Any]:
    from rightsizer import Context

    env_vars = cluster.get("spark_env_vars")
    if isinstance(env_vars, Mapping) and "RIGHTSIZER_DECISION" in env_vars:
        return None

    node_type = cluster.get("node_type_id") or cluster.get("driver_node_type_id")
    if not node_type:
        return None
    node_type = str(node_type)

    single = is_single_node_cluster(cluster)
    held: List[Dict[str, Any]] = []
    if not single:
        for ax in ("memory", "cpu", "gpu_type"):
            held.append(
                {
                    "axis": ax,
                    "reason": "platform",
                    "detail": "multi-node Spark cluster: advisories only in v1 (single-node and GPU clusters only)",
                }
            )

    sh = find_shape(catalog, node_type)
    if sh is not None:
        prior_dict = shape_to_prior_dict(sh)
    else:
        prior_dict = {"requests": {}, "limits": {}}
        for ax in ("memory", "cpu"):
            held.append({"axis": ax, "reason": "platform", "detail": f"node_type_id {node_type!r} not in catalog"})

    filtered = filter_catalog(catalog, node_type, families=families, allowed=allowed_node_types)
    if policy is not None:
        filtered = policy.filter_shapes(filtered, prior=node_type)

    platform_ref = {
        "kind": "databricks",
        "cpu_window_s": 60,
        "memory_enforced": True,
        "retry": {"same_size": max_retries},
    }
    ctx = Context(
        key=key,
        unit=unit_id,
        prior=prior_dict,
        platform=platform_ref,
        manifest={"distributed": not single},
    )
    state = {
        "request_model": {"kind": "catalog", "shapes": filtered},
        "price": {"kind": "instance", "usage": "standard"},
        "cpu_granularity": 1000,
    }
    constraints: Dict[str, Any] = {"held": held} if held else {}
    decision = engine.decide(ctx, mode=mode, state=state, constraints=constraints)

    if decision.mode is Mode.ENFORCE and decision.shape and decision.shape != node_type:
        allow_apply = True
        if deploy_time and not reconcile:
            prior_req = prior_dict.get("requests") or {}
            applied_req = decision.applied.requests.to_dict()
            if is_reduction(prior_req, applied_req):
                allow_apply = False
        if allow_apply and policy is not None:
            ok, err = policy.check("node_type_id", decision.shape)
            if not ok:
                log.warning("rightsizer.databricks: cluster policy rejected %s (%s); keeping prior", decision.shape, err)
                allow_apply = False
        if allow_apply:
            if "node_type_id" in cluster or "driver_node_type_id" not in cluster:
                cluster["node_type_id"] = decision.shape
            if "driver_node_type_id" in cluster and single:
                cluster["driver_node_type_id"] = decision.shape

    marker = decision_env_payload(decision.to_dict(), fallback_key=key)
    if marker or store_uri:
        new_env = dict(env_vars) if isinstance(env_vars, Mapping) else {}
        if marker:
            new_env["RIGHTSIZER_DECISION"] = marker
        if store_uri:
            new_env["RIGHTSIZER__HISTORY__URI"] = store_uri
        cluster["spark_env_vars"] = new_env
    return decision


def size_job_payload(
    payload: Mapping[str, Any],
    *,
    workspace: str = "default",
    run_as: str = "default",
    cloud: Optional[str] = None,
    engine: Any = None,
    mode: Optional[Any] = None,
    families: Optional[Sequence[str]] = None,
    allowed_node_types: Optional[Sequence[str]] = None,
    cluster_policy: Optional[Union[ClusterPolicy, Mapping[str, Any]]] = None,
    extra_shapes: Optional[Sequence[Mapping[str, Any]]] = None,
    reconcile: bool = True,
    deploy_time: bool = False,
    store_uri: Optional[str] = None,
) -> Tuple[Dict[str, Any], List[Any]]:
    """Size a Databricks Jobs API JSON payload (``jobs/create`` or ``jobs/runs/submit``).

    Returns ``(updated_payload, decisions)``. Serverless jobs without
    ``hardware_accelerator`` are returned unchanged with ``decisions=[]``.
    """
    from rightsizer import default_engine

    eng = engine if engine is not None else default_engine()
    doc = copy.deepcopy(dict(payload))
    catalog = merge_catalog(databricks_catalog(cloud), extra_shapes or ())
    pol = _policy_obj(cluster_policy)
    tenant = f"{sanitize_segment(workspace)}/{sanitize_segment(run_as)}"
    job_name = str(doc.get("name") or doc.get("run_name") or "job")

    decisions: List[Any] = []
    for jc in doc.get("job_clusters") or ():
        if isinstance(jc, dict) and isinstance(jc.get("new_cluster"), dict):
            ckey = str(jc.get("job_cluster_key") or "cluster")
            suffix = sanitize_suffix(f"job/{job_name}/cluster/{ckey}", "job")
            d = _size_one_cluster(
                jc["new_cluster"],
                unit_id=f"job_clusters[{ckey}].new_cluster",
                key=f"databricks://{tenant}/{suffix}",
                max_retries=0,
                catalog=catalog,
                engine=eng,
                mode=mode,
                families=families,
                allowed_node_types=allowed_node_types,
                policy=pol,
                reconcile=reconcile,
                deploy_time=deploy_time,
                store_uri=store_uri,
            )
            if d is not None:
                decisions.append(d)

    for idx, task in enumerate(doc.get("tasks") or ()):
        if not isinstance(task, dict):
            continue
        tkey = str(task.get("task_key") or f"task-{idx}")
        retries = int(task.get("max_retries") or 0)
        if isinstance(task.get("new_cluster"), dict):
            suffix = sanitize_suffix(f"job/{job_name}/{tkey}", "job")
            d = _size_one_cluster(
                task["new_cluster"],
                unit_id=f"tasks[{tkey}].new_cluster",
                key=f"databricks://{tenant}/{suffix}",
                max_retries=retries,
                catalog=catalog,
                engine=eng,
                mode=mode,
                families=families,
                allowed_node_types=allowed_node_types,
                policy=pol,
                reconcile=reconcile,
                deploy_time=deploy_time,
                store_uri=store_uri,
            )
            if d is not None:
                decisions.append(d)

    if isinstance(doc.get("new_cluster"), dict):
        suffix = sanitize_suffix(f"job/{job_name}", "job")
        d = _size_one_cluster(
            doc["new_cluster"],
            unit_id="new_cluster",
            key=f"databricks://{tenant}/{suffix}",
            max_retries=0,
            catalog=catalog,
            engine=eng,
            mode=mode,
            families=families,
            allowed_node_types=allowed_node_types,
            policy=pol,
            reconcile=reconcile,
            deploy_time=deploy_time,
            store_uri=store_uri,
        )
        if d is not None:
            decisions.append(d)

    return doc, decisions


def apply_bundle_text(
    text: str,
    *,
    workspace: str = "default",
    run_as: str = "default",
    cloud: Optional[str] = None,
    engine: Any = None,
    mode: Optional[Any] = Mode.ENFORCE,
    families: Optional[Sequence[str]] = None,
    allowed_node_types: Optional[Sequence[str]] = None,
    cluster_policy: Optional[Union[ClusterPolicy, Mapping[str, Any]]] = None,
    extra_shapes: Optional[Sequence[Mapping[str, Any]]] = None,
    reconcile: bool = False,
) -> Tuple[str, List[Any]]:
    """Rewrite a Databricks Asset Bundle YAML/JSON file with minimal-diff scalar edits.

    Deploy-time safety (managed-ml.md §4): applies increases only unless
    ``reconcile=True``.
    """
    parsed = parse_doc(text)
    if not isinstance(parsed, Mapping):
        raise ValueError("Databricks bundle must be a mapping")
    jobs = (parsed.get("resources") or {}).get("jobs") if isinstance(parsed.get("resources"), Mapping) else None
    if not isinstance(jobs, Mapping):
        # Also allow bare Jobs API JSON documents.
        jobs = {"job": parsed}

    out_text = text
    cursor = 0
    all_decisions: List[Any] = []
    for job_key, job_val in jobs.items():
        if not isinstance(job_val, Mapping):
            continue
        old_pairs: List[Tuple[str, str]] = []
        for jc in job_val.get("job_clusters") or ():
            nc = jc.get("new_cluster") if isinstance(jc, Mapping) else None
            if isinstance(nc, Mapping):
                for fk in ("node_type_id", "driver_node_type_id"):
                    if nc.get(fk):
                        old_pairs.append((fk, str(nc[fk])))
        for task in job_val.get("tasks") or ():
            nc = task.get("new_cluster") if isinstance(task, Mapping) else None
            if isinstance(nc, Mapping):
                for fk in ("node_type_id", "driver_node_type_id"):
                    if nc.get(fk):
                        old_pairs.append((fk, str(nc[fk])))
        if isinstance(job_val.get("new_cluster"), Mapping):
            nc = job_val["new_cluster"]
            for fk in ("node_type_id", "driver_node_type_id"):
                if nc.get(fk):
                    old_pairs.append((fk, str(nc[fk])))

        updated, decisions = size_job_payload(
            job_val,
            workspace=workspace,
            run_as=run_as,
            cloud=cloud,
            engine=engine,
            mode=mode,
            families=families,
            allowed_node_types=allowed_node_types,
            cluster_policy=cluster_policy,
            extra_shapes=extra_shapes,
            reconcile=reconcile,
            deploy_time=True,
        )
        all_decisions.extend(decisions)

        new_pairs: List[Tuple[str, str]] = []
        for jc in updated.get("job_clusters") or ():
            nc = jc.get("new_cluster") if isinstance(jc, Mapping) else None
            if isinstance(nc, Mapping):
                for fk in ("node_type_id", "driver_node_type_id"):
                    if nc.get(fk):
                        new_pairs.append((fk, str(nc[fk])))
        for task in updated.get("tasks") or ():
            nc = task.get("new_cluster") if isinstance(task, Mapping) else None
            if isinstance(nc, Mapping):
                for fk in ("node_type_id", "driver_node_type_id"):
                    if nc.get(fk):
                        new_pairs.append((fk, str(nc[fk])))
        if isinstance(updated.get("new_cluster"), Mapping):
            nc = updated["new_cluster"]
            for fk in ("node_type_id", "driver_node_type_id"):
                if nc.get(fk):
                    new_pairs.append((fk, str(nc[fk])))

        for (fk, old_nt), (_, new_nt) in zip(old_pairs, new_pairs):
            if new_nt != old_nt:
                new_text, next_cursor, changed = replace_scalar(out_text, (fk,), old_nt, new_nt, cursor)
                if not changed and cursor > 0:
                    # Retry from start if YAML section order differs from job_clusters -> tasks -> new_cluster.
                    new_text, next_cursor, changed = replace_scalar(out_text, (fk,), old_nt, new_nt, 0)
                if changed:
                    out_text, cursor = new_text, next_cursor

    return out_text, all_decisions


def _restore_sdk_value(orig: Any, updated: Any) -> Any:
    """Reconstruct Databricks SDK dataclass objects (which expose ``from_dict``) after sizing."""
    if isinstance(orig, list) and isinstance(updated, list) and len(orig) == len(updated):
        return [_restore_sdk_value(o, u) for o, u in zip(orig, updated)]
    from_dict = getattr(type(orig), "from_dict", None)
    if callable(from_dict) and isinstance(updated, Mapping) and not isinstance(orig, Mapping):
        return from_dict(dict(updated))
    return updated


class _SizedJobsAPI:
    def __init__(self, jobs_api: Any, parent: "SizedWorkspaceClient") -> None:
        self._jobs = jobs_api
        self._parent = parent

    def _size_kwargs(self, kwargs: Dict[str, Any]) -> Dict[str, Any]:
        try:
            payload: Dict[str, Any] = {}
            for k in ("name", "run_name", "tasks", "job_clusters", "new_cluster"):
                if k in kwargs and kwargs[k] is not None:
                    v = kwargs[k]
                    if isinstance(v, list):
                        payload[k] = [x.as_dict() if hasattr(x, "as_dict") else copy.deepcopy(x) for x in v]
                    elif hasattr(v, "as_dict"):
                        payload[k] = v.as_dict()
                    else:
                        payload[k] = copy.deepcopy(v)
            if not payload:
                return kwargs
            updated, decisions = size_job_payload(
                payload,
                workspace=self._parent._workspace,
                run_as=self._parent._run_as,
                cloud=self._parent._cloud,
                engine=self._parent._engine,
                mode=self._parent._mode,
                families=self._parent._families,
                allowed_node_types=self._parent._allowed_node_types,
                cluster_policy=self._parent._cluster_policy,
                extra_shapes=self._parent._extra_shapes,
                reconcile=True,
                deploy_time=False,
                store_uri=self._parent._store_uri,
            )
            self._parent.last_decisions = decisions
            out = dict(kwargs)
            for k in ("tasks", "job_clusters", "new_cluster"):
                if k in updated and k in out:
                    out[k] = _restore_sdk_value(kwargs[k], updated[k])
            return out
        except Exception as e:
            # S1: never fail a user submission.
            log.warning("rightsizer.databricks: sizing failed; submitting with prior (%s)", e)
            return kwargs

    def submit(self, *args: Any, **kwargs: Any) -> Any:
        return self._jobs.submit(*args, **self._size_kwargs(kwargs))

    def create(self, *args: Any, **kwargs: Any) -> Any:
        return self._jobs.create(*args, **self._size_kwargs(kwargs))

    def __getattr__(self, name: str) -> Any:
        return getattr(self._jobs, name)


class SizedWorkspaceClient:
    """Transparent wrapper around ``databricks.sdk.WorkspaceClient`` (managed-ml.md §4)."""

    def __init__(
        self,
        client: Any,
        *,
        engine: Any = None,
        workspace: Optional[str] = None,
        run_as: Optional[str] = None,
        cloud: Optional[str] = None,
        mode: Optional[Any] = None,
        families: Optional[Sequence[str]] = None,
        allowed_node_types: Optional[Sequence[str]] = None,
        cluster_policy: Optional[Union[ClusterPolicy, Mapping[str, Any]]] = None,
        extra_shapes: Optional[Sequence[Mapping[str, Any]]] = None,
        store_uri: Optional[str] = None,
    ) -> None:
        self._client = client
        self._engine = engine
        dcfg = platform_config(engine, "databricks")
        cfg = getattr(client, "config", None)
        host = getattr(cfg, "host", None) or ""
        self._workspace = workspace or host.replace("https://", "").replace("http://", "").strip("/") or dcfg.get("workspace") or "default"
        self._run_as = run_as or dcfg.get("run_as") or "default"
        self._cloud = cloud if cloud is not None else dcfg.get("cloud")
        self._mode = mode
        self._families = families if families is not None else dcfg.get("families")
        self._allowed_node_types = allowed_node_types if allowed_node_types is not None else dcfg.get("allowed_node_types")
        self._cluster_policy = cluster_policy
        self._extra_shapes = extra_shapes
        self._store_uri = store_uri
        self.last_decisions: List[Any] = []
        self.jobs = _SizedJobsAPI(client.jobs, self)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._client, name)


def sized(client: Any, **kwargs: Any) -> SizedWorkspaceClient:
    """Wrap a Databricks ``WorkspaceClient`` so ``client.jobs.submit``/``create`` sizes clusters."""
    return SizedWorkspaceClient(client, **kwargs)
