# Safety contract (SPEC §2.3)

rightsizer's behaviour is defined by five invariants. When advising a user,
respect them: rightsizer never breaks a submission, and it never reduces a
request without evidence.

- **S1 Inertness.** Any rightsizer error — estimator failure, protocol error,
  config error, panic, unreachable store past its cache TTL, unreadable breaker
  state, expired decision budget — leaves the submission **byte-identical** and
  the prior in place. Errors are logged and counted, never raised into user
  code. (`strict = true`, for CI, fails on configuration errors.) Hook points
  that would fail a submission when the hook raises (botocore handlers, Airflow
  `pod_mutation_hook`, …) enforce their own shorter deadline and never rely on
  the host failing open.
- **S2 No new failure modes.** Never adds a limit that did not exist; never
  lowers a limit except under S3; never changes GPU count (v1), GPU type or QoS
  class unless that axis is opted in; never emits a patch a platform validator
  would reject.
- **S3 Recoverable reductions only.** A request below the prior on an
  incompressible axis (memory, GPU memory) is **enforced** only with
  (a) a retry **ladder** whose final step reaches at least
  max(prior, largest observed successful request), or (b) **evidence**: ≥
  `min_history` (default 3) measured successes at trust ≥ `Authenticated` whose
  peak × scale × headroom fits under the proposal. Headroom is 1.05, raised to
  1.25/1.5 for coarse-sampled or other-digest peaks, 1.75 for coarse +
  other-digest; vetoes from the newest `history_limit` runs (no measured
  success may need more than the proposal; no OOM-class run may prove less).
  Where the platform does not enforce memory (Ray logical resources, Slurm
  without `ConstrainRAMSpace`, a k8s container with a request and no limit),
  only (b) applies and a neighbour-risk premium is added. Otherwise the axis is
  **held at the prior** and the reduction stays a recommendation — this is the
  `held: s3_not_met` line in decisions.
- **S4 Schedulability.** An increase is enforced only if a node shape and the
  quota can admit it; otherwise it is clamped, counted and explained — never a
  silent `Pending`.
- **S5 Attribution and breakers.** A failure is *rightsizer-caused* when it is
  OOM-class or a timeout on an axis where the enforced request was below the
  prior; breakers trip on caused failures and freeze reductions (an
  unreadable breaker counts as open).

## Modes

`policy.mode` (and `max_mode`): `recommend` (default — decisions change
nothing; `applied` is what enforce *would* apply), `shadow` (report savings /
would-fail), `enforce` (apply decisions subject to S2–S5). A sqlite store is
never considered shared, so `enforce` always demotes to `recommend` on it.
Enforce needs a durable store shared by every writer (object store or postgres).

## Trust

Records carry a source and a trust level: `unverified` (manual `rs.outcome`,
self-report) informs history but never unlocks S3 reductions; `Authenticated` /
measured sources (watcher, Prometheus importer, `sacct`, child-side Flyte/Ray
measurement) are the evidence S3(b) counts.