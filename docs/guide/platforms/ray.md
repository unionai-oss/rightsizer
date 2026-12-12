
# Ray

`rightsizer.ray` sizes and measures Ray work: remote functions, actors and Ray
Data. Details: [the Ray spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/ray.md).

## Remote functions

```python
import ray
import rightsizer as rs

ray.init()

@rs.ray.remote(num_cpus=1, memory=2 * 2**30, key="etl-chunk")   # sizing + in-task measurement
def etl_chunk(n_mb: int) -> int:
    return len(bytearray(n_mb << 20))

ray.get([etl_chunk.remote(32) for _ in range(3)])
```

Every call gets one decision and one run record (key
`ray://{tenant}/{key}`). `rs.ray.rightsize` decorates existing `@ray.remote`
functions; sized actors and `data.map_batches` are supported. In-task
measurement captures Ray's OOM path (the container test suite covers it).

## Jobs

```bash
export RIGHTSIZER__HISTORY__URI=file:///tmp/rsz   # so Ray workers reach the store
rsz ray submit -- python job.py
```

`rsz ray …` delegates to the Python package (`pip install 'rightsizer[ray]'`).

## Memory enforcement caveat

Ray's logical memory resources are not enforced by the platform: an under-ask
can get the *neighbour* killed (Ray's memory monitor or the kernel OOM killer),
so S3 applies only via measured evidence and the cost model adds a
neighbour-risk premium; the axis is held otherwise.

## Tested on

Unit tests; a local Ray 2.60 head with a 10k-task fan-out (0.6 ms/task added);
a Linux container for Ray's OOM path.