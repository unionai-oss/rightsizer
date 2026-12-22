
# How it works

A submission arrives on some platform. rightsizer turns it into a
**workload key**, gathers what a scheduler can actually see, runs an
**estimator chain**, and returns a **decision**: recommended and applied
requests, the cost model's numbers, and why each axis moved or was held.

```mermaid
flowchart LR
  S[submission<br/>manifest / sbatch / task / context] --> K[workload key<br/>k8s://dev/ml/job/train/main]
  K --> C[context<br/>code · input metadata · platform · history]
  C --> E[estimator chain<br/>gbt → decision → rules-sized → history-peak → prior]
  E --> D[decision<br/>recommended · applied · held · expected cost · p_fail]
  D --> O[outcome<br/>peaks · status · duration]
  O -->|verified records| H[(history store)]
  H --> C
```

## Workload keys and contexts

Every unit of work gets a stable key — `k8s://dev/ml/job/train/main`,
`slurm://hpc/none/train`, `python://alice/train`,
`flyte://{org}/{project}/{domain}/{suffix}`, `ray://{tenant}/{key}`,
`gcp://…`, `azure://…`, `databricks://…`, `aws://…`, `modal://…`, `sky://…`,
`dstack://…`, `metaflow://…`, `airflow://…`. History,
decisions and breakers attach to keys, not to submissions.

The **context** is the information boundary (SPEC §5.2): the task's source
text, each input's format metadata (bytes always; rows + schema for parquet;
shape + dtype for npy; only a header for CSV/JSONL), the platform, and the
workload's own run history. Nothing measured *on the run being decided* is
ever visible — that is what makes a prediction a prediction.

## Decisions

A decision carries:

- `recommended` — what rightsizer would request;
- `applied` — what actually runs (the prior unless the mode is `enforce` and
  the safety contract allows a change);
- `held` — axes not reduced, and why (`s3_not_met`, `no_ladder`, …);
- `expected_cost`, `p_fail` — the cost model's numbers for the recommendation
  versus the prior;
- `advisories` and `explanation` — machine-readable advisories
  (`prior_oversized`, …) and the human-readable reasoning.

Resources live on a fixed grid (`rs-grid-v1`: memory cells from 256Mi, CPU
cells in cores, GPU-memory cells); model probabilities map onto grid cells,
foreign cells are rebinned conservatively. Needs get headroom (×1.05 by
default), and the cost model prices every cell (reserved resources × price +
OOM/delay/neighbour risk) to pick the recommendation that minimises expected
cost subject to the contract.

## The estimator chain

First non-declining answer wins (SPEC §6); every member may decline, and any
error moves to the next (S1):

| member | decides by |
|---|---|
| `gbt` | quantile trees over scheduler-visible features, from a converted `rightsizer-trees/1` file — in-process Rust, ~1 ms |
| remote members (`url`) | a served model behind the Estimator Protocol (e.g. a RightSize Bench decision model) |
| `rules-sized` | the power-law size rule: input bytes per format, rescaled by history |
| `history-peak` | max peak this key has been seen to use × margin |
| `prior` | the submission's own request (the floor; always available) |

Pools (weighted log-linear blends) and gates (novelty signal → familiar/novel
member) compose members; see [configuration](configuration.md).

## History and trust

One store for every surface (local dir, sqlite, postgres, S3/GCS/Azure).
Records carry a **source** and a **trust** level:

- `self_report` / `unverified` — manual `rs.outcome` / `rsz outcome`; they
  inform `history-peak` but never unlock reductions;
- measured and authenticated — the k8s watcher, the Prometheus importer,
  `sacct`, cloud/platform importers (Cloud Monitoring, Azure Monitor,
  Databricks `node_timeline`, CloudWatch/Batch, dstack), and child-side
  Flyte/Ray/Modal/Metaflow/`python -m rightsizer.run` measurement: the evidence
  S3(b) counts.

Decisions are memoized per context digest (10 min TTL; outcomes for a key
invalidate sooner) and every decision is recorded, so `rsz shadow` can report
what enforce *would* have saved and whether it would have failed anything.

## Modes

`recommend` (default) changes nothing and records what would happen; `shadow`
adds the savings/would-fail report; `enforce` applies decisions subject to
[S2–S5](safety.md). Roll out: shadow → read `rsz shadow` → enforce.