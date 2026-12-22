
# The safety contract

rightsizer's behaviour is defined by five invariants (SPEC §2.3). They exist
because a resource tuner that can fail a submission is worse than no tuner:
the full text is in [SPEC.md §2.3](https://github.com/unionai-oss/rightsizer/blob/main/docs/spec/SPEC.md), summarised here.

## S1 — Inertness

Any rightsizer error leaves the submission **byte-identical** to what the user
submitted. Errors include estimator failures, protocol errors, config errors,
panics, a history store unreachable past its cache TTL, a breaker state that
cannot be read (treated as *open* for reductions), and an expired decision
budget. Errors are logged and counted, never raised into user code. The one
exception is `strict = true` (for CI), which fails on configuration errors.

Hook points that would fail the user's submission when the hook raises or
times out (botocore event handlers, Airflow `pod_mutation_hook`, …) enforce
their own deadline, shorter than the host's, and never rely on the host
failing open.

## S2 — No new failure modes

rightsizer never:

- adds a limit that did not exist;
- lowers an existing limit except under S3;
- changes GPU count (never, in v1), GPU type or QoS class unless that axis is
  opted in;
- emits a patch a platform validator would reject.

## S3 — Recoverable reductions only

A request **below the prior** on an incompressible axis (memory, GPU memory)
is enforced only if one of these holds:

=== "Ladder"

    The integration resubmits on failure, and the ladder's final step reaches
    at least `max(prior, largest observed successful request)` within the
    ceiling.

=== "Evidence"

    At least `min_history` (default 3) measured successes (trust ≥
    `Authenticated`) exist whose peak × scale × headroom fits under the
    proposed request. Headroom is 1.05, raised to 1.25 for coarsely sampled
    peaks or another code digest, and 1.5 for both; coarse peaks (sampled every
    ≥ 10 s) need 1.75 and `2 × min_history` of them. Vetoes: among the key's
    newest runs, no measured success may need more than the proposal, and no
    OOM-class run may prove more.

Where memory is **not enforced** by the platform (Ray's logical resources,
Slurm without `ConstrainRAMSpace`, a container with a request and no limit),
an under-ask can harm co-located work, so only evidence applies and the cost
model adds a neighbour-risk premium. Otherwise the axis is **held at the
prior** and the reduction stays a recommendation — the `held: s3_not_met`
line you see in decisions.

## S4 — Schedulability

An increase is enforced only if a node shape and the quota can admit it.
Otherwise it is clamped, counted (`rightsizer_clamped_total{reason}`) and
explained. It never causes a silent `Pending`.

## S5 — Attribution and breakers

A failure is **rightsizer-caused** if it is an OOM-class failure or a timeout
on an axis where the enforced request was below the prior. Breakers trip on
caused failures and freeze reductions; an unreadable breaker state counts as
open.

## What this means in practice

| you want | do |
|---|---|
| see what rightsizer would do | `rsz recommend` / `rs.recommend` (default `recommend` mode) |
| measure the risk before enforcing | run `recommend` for two weeks, read `rsz shadow` |
| enforce | `policy.mode = "enforce"` **and** a durable shared store — reductions still need S3 evidence, increases still need S4 headroom |
| unlock reductions | wire a verified writer: the k8s watcher, platform history importers (`k8s`, `slurm`, `vertex`, `azureml`, `databricks`, `sagemaker`, `aws-batch`, `dstack`), or in-task measurement (Flyte, Ray, `@rs.modal.measure`, Metaflow `@rightsize`, `python -m rightsizer.run`) |
| never let rightsizer touch production | `max_mode = "recommend"` caps every surface |