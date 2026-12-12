
# Slurm

rightsizer reads `#SBATCH` directives, decides through a daemon on the
login/controller host, and enforces through Lua plugins with HMAC-signed
tokens. Details: [the Slurm spec](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/slurm.md).

## CLI

```console
$ rsz recommend -p slurm train.sbatch
slurm://hpc/none/train [job]  mode recommend  estimator prior@1
                prior    recommended    applied
  memory         64Gi           64Gi       64Gi
  cpu               8              8          8
```

`[slurm] cluster = "hpc"` in `rightsizer.toml` sets the tenant prefix. There
is no platform model (node shapes) outside the daemon.

## On a cluster

```bash
rsz slurm keygen --out /etc/slurm/rightsizer.key   # token signing key
rsz serve --socket /run/rightsizer.sock            # daemon on the login/controller host
rsz slurm install --cluster hpc \
    --cli-filter /etc/slurm/cli_filter.lua \
    --job-submit /etc/slurm/job_submit.lua         # HMAC-verified Lua plugins
rsz slurm sbatch --job-name train python train.py  # sized sbatch wrapper
rsz history import slurm --since 30d               # sacct backfill (verified records)
```

Key rotation: `rsz slurm rotate-key stage|promote|retire|status --key FILE`.
Removal: `rsz slurm install --disable`.

## What the plugins do

`cli_filter.lua` asks rightsizer for the job's requests before `sbatch` runs;
`job_submit.lua` re-verifies the HMAC-signed decision at submit time (a tampered
or stale token is rejected — the job submits at the user's requests, never
fails). Tested in Docker with Slurm 26.05: verification, tampering, key
rotation, and 1,000-job throughput.

## Memory enforcement caveat

Without `ConstrainRAMSpace`, Slurm does not enforce memory, so an
under-ask harms neighbours rather than the job: S3 applies only via measured
evidence, with a neighbour-risk premium in the cost model (the axis is held
otherwise).