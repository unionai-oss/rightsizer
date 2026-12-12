
# Kubernetes

rightsizer reads manifests (Job, CronJob, Pod, JobSet, PyTorchJob, TrainJob,
RayJob / RayCluster, Volcano Job), decides per container, and can run as an
admission webhook. Details: [the Kubernetes spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/kubernetes.md).

## CLI

```console
$ rsz recommend -p k8s train.yaml       # what it would request; changes nothing
$ rsz explain -p k8s train.yaml         # distributions, cost table, bounds, holds
$ rsz apply --diff train.yaml           # preview; without --diff it rewrites in place (-f OUT elsewhere)
```

`[k8s] cluster = "dev"` in `rightsizer.toml` sets the tenant prefix
(`k8s://dev/{namespace}`).

`apply` signs the original requests into the `rightsizer.io/prior` annotation
so `rsz k8s restore` can undo the mutation, and needs a signing key:

```bash
rsz webhook rotate-key --key-file ./signing.key
RIGHTSIZER__K8S__SIGNING_KEY_FILE=$PWD/signing.key rsz apply --diff train.yaml
```

## Webhook and watcher

```bash
rsz webhook serve            # admission webhook + leader-elected watcher
rsz webhook manifests        # print the MutatingWebhookConfiguration
rsz webhook certs            # self-signed CA + serving certificate
```

Design: `failurePolicy: Ignore`, a 1 s internal deadline under the 2 s webhook
timeout, fail-open alerts. The watcher imports measured peaks (cAdvisor /
kube-state-metrics / your Prometheus) as **verified** history — the evidence
S3 needs. `rsz apply --watch` runs the OOM ladder on a live submission.

## Helm

```bash
helm install rightsizer deploy/helm/rightsizer -n rightsizer --create-namespace \
  --set cluster=prod-us-east-1 \
  --set history.postgres.url="$PG_URL" \
  --set watcher.prometheusUrl=http://prometheus-server.monitoring.svc
kubectl label ns ml rightsizer.io/enabled=true               # recommend (annotations only)
kubectl label ns ml rightsizer.io/mode=enforce --overwrite   # after shadowing: rsz shadow
```

`--set nodeAgent.enabled=true` adds the cgroup v2 node agent (bearer-token
auth, NetworkPolicy). The chart ships alerts and a dashboard.

## History

```bash
rsz history import k8s ...    # Prometheus importer backfill
rsz history show k8s://dev/ml/job/train/main
```

## Tested on

Unit + golden tests; a k3d (K3s v1.34) suite, 32/32. No real-cluster shadow
yet (M2 exit criterion open).