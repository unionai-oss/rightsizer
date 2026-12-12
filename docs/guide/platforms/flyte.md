
# Flyte v2

`rightsizer.flyte` sizes Flyte v2 tasks at four levels — task, environment,
action and run — and measures children on the cluster. Details:
[the Flyte spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/flyte.md).

## Environments and tasks

```python
import flyte
import rightsizer as rs
import rightsizer.flyte as rf

env = rf.RightsizedEnvironment(name="etl", resources=flyte.Resources(cpu=2, memory="4Gi"))

@env.task
async def etl_chunk(rows: int) -> int:
    return sum(range(rows))

@env.task
async def main(n: int = 1000) -> int:
    return await etl_chunk(n) + await etl_chunk(n // 2)

if __name__ == "__main__":
    flyte.init()                        # local run
    flyte.run(main, n=1000)
```

On a cluster each child call is **sized by its parent action** and measured
**in the child** (a verified record per invocation). The store defaults to
`{scheme}://{bucket}/rightsizer` from the run's raw-data path, or
`RIGHTSIZER__HISTORY__URI`.

## Local runs

Local runs (`flyte.init()`) do nothing by default. With
`RIGHTSIZER__FLYTE__OBSERVE_LOCAL=1` they record observe-only child
measurements under `flyte-local://` keys — useful for a dry run, never joined
to decisions (the org `local` is the empty org).

## Cluster tools

```bash
rsz flyte run --mode enforce -- …        # run-level policy
rsz flyte deploy FILE ENV                # deploy-time sizing
rsz flyte reconcile …                    # reconcile stored sizes with the cluster
rsz history import flyte --project P --domain D --since 30d --flyte-config FILE
```

`rsz flyte …` delegates to the Python package (`pip install
'rightsizer[flyte]'`); `--flyte-config` is the Flyte SDK config (`--config` is
rsz's own). Re-imports are idempotent: records already stored are reported as
duplicates.

## Tested on

Unit tests with a fake controller; local runs; Flyte v2 devbox end to end (all
scenarios, 2026-12-01).