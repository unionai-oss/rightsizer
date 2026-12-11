//! Object-store specifics: layout, watermark reads after compaction,
//! snapshots, the compaction lease, the local `Update` emulation, N/N-1
//! reading, and the Python writer (`rightsizer_runtime.record`).

mod common;

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use chrono::{Duration, Utc};
use common::*;
use rightsizer_core::{Mode, RunStatus};
use rightsizer_history::object::LatestPointer;
use rightsizer_history::snapshot::{COLUMNS, SnapshotRow, column_names, read_snapshot};
use rightsizer_history::{CompactOptions, HistoryStore, ObjectHistoryStore, ObjectStoreOptions, PutOutcome, Role, StoreError};
use ulid::Ulid;

fn files(root: &Path) -> Vec<String> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else {
                out.push(p.strip_prefix(root).unwrap().to_string_lossy().replace('\\', "/"));
            }
        }
    }
    out.sort();
    out
}

fn op() -> ObjectStoreOptions {
    ObjectStoreOptions { role: Role::Operator, ..Default::default() }
}

#[tokio::test]
async fn layout_matches_spec() {
    let d = tempfile::tempdir().unwrap();
    let s = ObjectHistoryStore::local(d.path(), op()).unwrap();
    let k = k2();
    s.put_run(&rec(&k, "a", 1, t(0))).await.unwrap();
    let dec = decision(&k, t(0), Mode::Enforce, "gbt");
    s.put_decision(&dec).await.unwrap();
    s.attempt_put_if_absent(&attempt(&k, "inv", Utc::now())).await.unwrap();
    s.breaker_trip(&trip(rightsizer_core::breaker::BreakerScope::Fleet, t(1))).await.unwrap();
    s.control_set(&control(Mode::Recommend)).await.unwrap();
    let f = files(d.path());
    let hash = "eef92d58436c80afb2670dc464a4b4f2"; // pinned in IMPLEMENTATION-NOTES (runtime section)
    assert!(f.iter().any(|p| p.starts_with(&format!("v1/runs/flyte/acme/proj/dev/{hash}/")) && p.ends_with(".json")), "{f:?}");
    assert!(f.contains(&format!("v1/decisions/flyte/acme/proj/dev/2023-11-14/{}.json", dec.id)), "{f:?}");
    assert!(f.iter().any(|p| p.starts_with(&format!("v1/attempts/flyte/acme/proj/dev/{hash}/"))));
    assert!(f.iter().any(|p| p.starts_with("v1/breakers-trips/fleet/")), "trips under their own top-level prefix");
    assert!(f.contains(&"v1/control/mode.json".to_string()));
    assert!(!f.iter().any(|p| p.ends_with(".lock")), "no lock files left behind");
}

#[tokio::test]
async fn watermark_pointer_snapshots_and_deletion() {
    let d = tempfile::tempdir().unwrap();
    let s = ObjectHistoryStore::local(d.path(), op()).unwrap();
    let k = k1();
    let now = Utc::now();
    for i in 0..70 {
        s.put_run(&rec(&k, &format!("r{i:02}"), 1, now - Duration::minutes(100 - i))).await.unwrap();
    }
    let dec = decision(&k, now - Duration::hours(30), Mode::Enforce, "gbt");
    s.put_decision(&dec).await.unwrap();

    // Compaction "now": nothing is past grace; pointer written, nothing deleted.
    let r = s.compact(&CompactOptions::at(now + Duration::minutes(10))).await.unwrap();
    assert_eq!((r.pointers, r.deleted), (1, 0), "{r:?}");
    let ptr_path = d.path().join(format!("v1/latest/k8s/c1/ns/{}.json", k.hash()));
    let ptr: LatestPointer = serde_json::from_slice(&std::fs::read(&ptr_path).unwrap()).unwrap();
    assert_eq!(ptr.records.len(), 64, "keep_last");
    let wm = ptr.watermark.expect("watermark");
    // Readers see the pointer's keep_last plus shards after the watermark;
    // older shards are only kept (until the grace period) for snapshots.
    assert_eq!(s.runs(&k, 100).await.unwrap().len(), 64);
    assert!(s.runs(&k, 64).await.unwrap().iter().all(|r| r.invocation_id.as_str() >= "r06"));

    // A shard written after compaction is listed after the watermark.
    s.put_run(&rec(&k, "new", 1, now)).await.unwrap();
    assert_eq!(s.runs(&k, 1).await.unwrap()[0].invocation_id, "new");
    let shards: Vec<String> = files(d.path()).into_iter().filter(|p| p.starts_with("v1/runs/")).collect();
    assert!(shards.iter().any(|p| p.ends_with(".json") && Ulid::from_string(&p[p.len() - 31..p.len() - 5]).unwrap() > wm));

    // Two days on: shards past both the watermark and the grace period are
    // deleted, after landing in the daily snapshot; the pointer keeps 64.
    let r = s.compact(&CompactOptions::at(now + Duration::days(2))).await.unwrap();
    assert_eq!(r.deleted, 71, "{r:?}");
    assert!(r.snapshots >= 1);
    let f = files(d.path());
    assert!(!f.iter().any(|p| p.starts_with("v1/runs/")), "{f:?}");
    let v = s.runs(&k, 100).await.unwrap();
    assert_eq!(v.len(), 64, "only the pointer's keep_last remain readable");
    assert_eq!(v[0].invocation_id, "new");
    let snaps: Vec<&String> = f.iter().filter(|p| p.starts_with("v1/snapshots/k8s/c1/ns/") && p.ends_with(".parquet")).collect();
    assert!(!snaps.is_empty(), "{f:?}");
    let mut rows = Vec::new();
    for p in &snaps {
        let b = std::fs::read(d.path().join(p)).unwrap();
        assert_eq!(column_names(&b).unwrap(), COLUMNS);
        rows.extend(read_snapshot(&b).unwrap());
    }
    let runs = rows.iter().filter(|r| matches!(r, SnapshotRow::Run(_))).count();
    let decs = rows.iter().filter(|r| matches!(r, SnapshotRow::Decision(_))).count();
    assert_eq!((runs, decs), (71, 1), "every deleted shard and the past-grace decision are in snapshots");
    // The decision shard stays (30 d retention); compaction status is recorded.
    assert!(s.decision(dec.id).await.unwrap().is_some());
    let st = s.stats().await.unwrap();
    let last = st.last_compaction.unwrap();
    assert_eq!(last.run_shards_deleted, 71);
    assert_eq!(st.shards, Some(0));
    assert!(st.compaction_lag_seconds.is_some());

    // A late shard for an already-snapshotted day merges into the same file.
    s.put_run(&rec(&k, "late", 1, now - Duration::minutes(100))).await.unwrap();
    s.compact(&CompactOptions::at(now + Duration::days(4))).await.unwrap();
    let mut rows = Vec::new();
    for p in files(d.path()).iter().filter(|p| p.starts_with("v1/snapshots/")) {
        rows.extend(read_snapshot(&std::fs::read(d.path().join(p)).unwrap()).unwrap());
    }
    assert_eq!(rows.iter().filter(|r| matches!(r, SnapshotRow::Run(_))).count(), 72, "merged, not replaced; decision not duplicated");
    assert_eq!(rows.iter().filter(|r| matches!(r, SnapshotRow::Decision(_))).count(), 1);

    // Retention: snapshots older than max_age are deleted.
    s.compact(&CompactOptions::at(now + Duration::days(200))).await.unwrap();
    assert!(!files(d.path()).iter().any(|p| p.starts_with("v1/snapshots/")));
    assert!(s.runs(&k, 100).await.unwrap().is_empty(), "pointer records past max_age dropped");
    assert!(s.decision(dec.id).await.unwrap().is_none(), "decision shards past 30 d deleted");
}

#[tokio::test]
async fn compaction_lease_is_a_singleton_with_takeover() {
    for local in [true, false] {
        let d = tempfile::tempdir().unwrap();
        let s = Arc::new(if local { ObjectHistoryStore::local(d.path(), op()).unwrap() } else { ObjectHistoryStore::in_memory(op()) });
        let now = Utc::now();
        let ttl = std::time::Duration::from_secs(3600);
        s.acquire_compaction_lease("A", now, ttl).await.unwrap();
        assert!(matches!(s.acquire_compaction_lease("B", now + Duration::minutes(5), ttl).await, Err(StoreError::Conflict(_))));
        assert!(matches!(s.compact(&CompactOptions::at(now)).await, Err(StoreError::Conflict(m)) if m.contains("lease")), "compact refuses while held");
        s.acquire_compaction_lease("A", now + Duration::minutes(5), ttl).await.unwrap(); // renew
        // Expired: N takers race for it, exactly one wins (conditional PUT on the ETag).
        let later = now + Duration::hours(3);
        let tasks: Vec<_> = (0..12)
            .map(|i| {
                let s = s.clone();
                tokio::spawn(async move { s.acquire_compaction_lease(&format!("T{i}"), later, ttl).await })
            })
            .collect();
        let mut wins = 0;
        for t in tasks {
            match t.await.unwrap() {
                Ok(_) => wins += 1,
                Err(StoreError::Conflict(_)) => {}
                Err(e) => panic!("{e}"),
            }
        }
        assert_eq!(wins, 1, "local={local}");
        // Released leases can be created again.
        for i in 0..12 {
            s.release_compaction_lease(&format!("T{i}")).await.unwrap();
        }
        s.acquire_compaction_lease("C", later, ttl).await.unwrap();
    }
}

#[tokio::test]
async fn stale_lock_objects_are_broken() {
    let d = tempfile::tempdir().unwrap();
    let opts = ObjectStoreOptions { lock_stale_after: std::time::Duration::from_millis(50), ..op() };
    let s = ObjectHistoryStore::local(d.path(), opts).unwrap();
    let k = k1();
    s.attempt_put_if_absent(&attempt(&k, "i", Utc::now())).await.unwrap();
    // A crashed writer left its lock behind.
    let rel = files(d.path()).into_iter().find(|p| p.starts_with("v1/attempts/")).unwrap();
    std::fs::write(d.path().join(format!("{rel}.lock")), b"{}").unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    s.attempt_close_lease(&k, "i", Utc::now(), RunStatus::Succeeded).await.unwrap();
    assert_eq!(s.attempt_get(&k, "i").await.unwrap().unwrap().lease.unwrap().outcome, Some(RunStatus::Succeeded));
}

#[tokio::test]
async fn reads_n_and_n_minus_1_versions() {
    let d = tempfile::tempdir().unwrap();
    let s = ObjectHistoryStore::local(d.path(), op()).unwrap();
    let k = k1();
    let dir = d.path().join(format!("v1/runs/k8s/c1/ns/{}", k.hash()));
    std::fs::create_dir_all(&dir).unwrap();
    // v1 with an unknown field and without optional fields (`v`, `inputs`,
    // `status_confidence`, measurements are all defaulted).
    let old = serde_json::json!({
        "key": k.to_string(), "invocation_id": "old", "attempt": 1, "started_at": "2026-11-18T12:00:00.000000Z",
        "status": "succeeded", "source": {"kind": "self_report"}, "trust": "unverified",
        "from_the_future": {"nested": true}
    });
    std::fs::write(dir.join(format!("{}.json", Ulid::generate())), serde_json::to_vec(&old).unwrap()).unwrap();
    // A version this build does not read is skipped, not fatal.
    let mut future = old.clone();
    future["v"] = 99.into();
    future["invocation_id"] = "future".into();
    std::fs::write(dir.join(format!("{}.json", Ulid::generate())), serde_json::to_vec(&future).unwrap()).unwrap();
    // A corrupt shard and a writer's temp file are skipped too.
    std::fs::write(dir.join(format!("{}.json", Ulid::generate())), b"{not json").unwrap();
    std::fs::write(dir.join(".rs-abc.tmp"), b"partial").unwrap();
    let v = s.runs(&k, 10).await.unwrap();
    assert_eq!(invs(&v), ["old#1"]);
    assert_eq!(v[0].v, 1);
    assert!(v[0].inputs.is_empty() && v[0].memory_peak.is_none());
    assert!(s.stats().await.unwrap().skipped_on_read >= 2);
    // Written records carry `write_version`.
    s.put_run(&rec(&k, "new", 1, t(0))).await.unwrap();
    let newest = files(d.path()).into_iter().filter(|p| p.starts_with("v1/runs/")).max().unwrap();
    let j: serde_json::Value = serde_json::from_slice(&std::fs::read(d.path().join(newest)).unwrap()).unwrap();
    assert_eq!(j["v"], 1);
    assert!(matches!(rightsizer_history::check_write_version(2), Err(StoreError::Config(_))));
}

#[tokio::test]
async fn duplicates_across_writers_are_merged_on_read() {
    // Two writers that do not check before writing (the Python writer
    // never does): both shards land; reads and compaction dedupe.
    let d = tempfile::tempdir().unwrap();
    let opts = ObjectStoreOptions { check_duplicates_on_write: false, ..op() };
    let s = ObjectHistoryStore::local(d.path(), opts).unwrap();
    let k = k1();
    let at = Utc::now();
    assert_eq!(s.put_run(&rec(&k, "a", 1, at)).await.unwrap(), PutOutcome::Inserted);
    assert_eq!(s.put_run(&rec(&k, "a", 1, at)).await.unwrap(), PutOutcome::Inserted);
    assert_eq!(files(d.path()).iter().filter(|p| p.starts_with("v1/runs/")).count(), 2);
    assert_eq!(s.runs(&k, 10).await.unwrap().len(), 1);
    s.compact(&CompactOptions::at(Utc::now() + Duration::days(2))).await.unwrap();
    assert_eq!(s.runs(&k, 10).await.unwrap().len(), 1);
}

// ── Python writer ───────────────────────────────────────────────────────

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().nth(2).unwrap().to_path_buf()
}

fn python() -> Option<PathBuf> {
    let p = repo_root().join(".venv/bin/python");
    p.exists().then_some(p)
}

const PY_WRITE: &str = r#"
import datetime as dt, sys
from rightsizer_runtime.record import RunRecordWriter
from rightsizer_runtime.wire import Measurement, Censor, OutcomeSource, RunRecord, RunStatus, Trust

root = sys.argv[1]
T0 = dt.datetime(2026, 11, 18, 12, tzinfo=dt.timezone.utc)
w = RunRecordWriter(root)
def rec(key, inv, attempt, minutes, **kw):
    return RunRecord(key=key, invocation_id=inv, attempt=attempt, started_at=T0 + dt.timedelta(minutes=minutes),
                     status=kw.pop("status", RunStatus.SUCCEEDED), source=kw.pop("source", OutcomeSource.cgroup()), **kw)
k = "flyte://acme/proj/dev/env.train"
ok = all([
    w.write(rec(k, "inv-1", 1, 0, memory_peak=Measurement(2.5e9, Censor.EXACT, 1.0), trust=Trust.AUTHENTICATED,
                cluster="c1", code_digest="sha256:x", duration_s=3.5)),
    w.write(rec(k, "inv-1", 2, 5, status=RunStatus.OOM_KILLED, memory_peak=Measurement(4e9, Censor.AT_LEAST))),
    w.write(rec(k, "inv-1", 2, 5, status=RunStatus.OOM_KILLED, memory_peak=Measurement(4e9, Censor.AT_LEAST))),  # retried duplicate
    w.write(rec(k, "inv-2", 1, 10, source=OutcomeSource.importer("flyte"))),
    w.write(rec("ray://team-a//mod.fn", "r-1", 1, 0)),
    w.write(rec("k8s://c1/ns/pod/x/main", "p-1", 1, 0)),
])
print("ok" if ok else "fail", w.stats.written)
"#;

const PY_READ: &str = r#"
import pathlib, sys
from rightsizer_runtime.wire import RunRecord
n = 0
for p in sorted(pathlib.Path(sys.argv[1]).rglob("*.json")):
    if "/v1/runs/" in p.as_posix():
        RunRecord.from_json(p.read_text())  # strict: unknown keys rejected
        n += 1
print(n)
"#;

fn run_py(script: &str, arg: &Path) -> Option<String> {
    let py = python()?;
    let out = Command::new(py).env("PYTHONPATH", repo_root().join("python/rightsizer-runtime/src")).arg("-c").arg(script).arg(arg).output().unwrap();
    assert!(out.status.success(), "python failed: {}", String::from_utf8_lossy(&out.stderr));
    Some(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

#[tokio::test]
async fn reads_what_the_python_writer_writes() {
    let d = tempfile::tempdir().unwrap();
    let Some(out) = run_py(PY_WRITE, d.path()) else {
        eprintln!("skipped: no .venv/bin/python");
        return;
    };
    assert_eq!(out, "ok 6");
    // A temp file from an interrupted Python write must be ignored.
    let flyte = k2();
    let dir = d.path().join(format!("v1/runs/flyte/acme/proj/dev/{}", flyte.hash()));
    assert!(dir.is_dir(), "Python's tenant path and key hash match Rust's: {:?}", files(d.path()));
    std::fs::write(dir.join(".rs-zzzz.tmp"), b"{").unwrap();

    let s = ObjectHistoryStore::local(d.path(), op()).unwrap();
    let v = s.runs(&flyte, 10).await.unwrap();
    assert_eq!(invs(&v), ["inv-2#1", "inv-1#2", "inv-1#1"], "deduplicated, newest first");
    let first = v.iter().find(|r| r.attempt == 1 && r.invocation_id == "inv-1").unwrap();
    assert_eq!(first.memory_peak.unwrap().value, 2.5e9);
    assert_eq!(first.memory_peak.unwrap().resolution_s, Some(1.0));
    assert_eq!(first.trust, rightsizer_core::Trust::Authenticated);
    assert_eq!(first.cluster.as_deref(), Some("c1"));
    assert_eq!(v[1].status, RunStatus::OomKilled);
    assert_eq!(v[0].source, rightsizer_core::OutcomeSource::Importer { platform: "flyte".into() });
    assert_eq!(s.runs(&key("ray://team-a//mod.fn"), 10).await.unwrap().len(), 1);
    assert_eq!(s.runs(&key("k8s://c1/ns/pod/x/main"), 10).await.unwrap().len(), 1);
    assert_eq!(s.put_run(&v[1]).await.unwrap(), PutOutcome::Duplicate, "Rust dedupes against Python shards");
    let mut keys: Vec<String> = s.keys().await.unwrap().into_iter().map(|k| k.to_string()).collect();
    keys.sort();
    assert_eq!(keys.len(), 3, "{keys:?}");

    // Compaction folds Python shards into the pointer; Python keeps writing; reads see both.
    s.compact(&CompactOptions::at(Utc::now() + Duration::days(2))).await.unwrap();
    assert_eq!(s.runs(&flyte, 10).await.unwrap().len(), 3);
    run_py(PY_WRITE, d.path()).unwrap();
    assert_eq!(s.runs(&flyte, 10).await.unwrap().len(), 3, "a second Python pass is all duplicates");

    // And Python (strict) reads what Rust writes.
    s.put_run(&rec(&flyte, "from-rust", 1, Utc::now())).await.unwrap();
    let n: usize = run_py(PY_READ, d.path()).unwrap().parse().unwrap();
    assert!(n >= 1);
}

#[tokio::test]
async fn breaker_paths_carry_the_platform_and_read_the_legacy_layout() {
    use rightsizer_core::breaker::BreakerScope;
    let d = tempfile::tempdir().unwrap();
    let s = ObjectHistoryStore::local(d.path(), op()).unwrap();
    let k = k2();
    let scope = BreakerScope::Workload { key: k.clone() };
    // A trip written by an N-1 build: no platform segment.
    let old = trip(scope.clone(), t(1));
    let legacy = d.path().join(format!("v1/breakers/{}/trips/{}.json", scope.legacy_path().unwrap(), old.id));
    std::fs::create_dir_all(legacy.parent().unwrap()).unwrap();
    std::fs::write(&legacy, serde_json::to_vec(&old).unwrap()).unwrap();
    // A new trip lands under `{platform}/{tenant}`, like runs.
    let new = trip(scope.clone(), t(2));
    s.breaker_trip(&new).await.unwrap();
    let f = files(d.path());
    let hash = k.hash();
    assert!(f.contains(&format!("v1/breakers-trips/workload/flyte/acme/proj/dev/{hash}/{}.json", new.id)), "{f:?}");
    let o = s.breaker_get(&scope).await.unwrap();
    assert_eq!(o.trips.iter().map(|t| t.id).collect::<Vec<_>>(), vec![old.id, new.id], "both layouts read");
    // A reset at the new path closes both.
    s.breaker_reset(&reset(scope.clone(), t(3))).await.unwrap();
    assert!(!s.breaker_get(&scope).await.unwrap().is_open());
    assert_eq!(s.breaker_list().await.unwrap().len(), 1);
}

// ── adversarial review: compaction safety ──────────────────────────────

/// A shard planted in another key's directory (create-only credentials
/// suffice) under the oldest ULID must not make compaction fold the
/// directory into the planted key's pointer and delete the real records.
#[tokio::test]
async fn compaction_derives_the_key_from_the_directory_not_a_planted_shard() {
    let d = tempfile::tempdir().unwrap();
    let s = ObjectHistoryStore::local(d.path(), op()).unwrap();
    let victim = k1();
    let now = Utc::now();
    for i in 0..3 {
        s.put_run(&rec(&victim, &format!("v{i}"), 1, now - Duration::minutes(10 - i))).await.unwrap();
    }
    // The attacker's record, in the victim's directory, older than every real shard.
    let attacker = k2();
    let planted = rec(&attacker, "evil", 1, now - Duration::days(1));
    let id = Ulid::from_parts((now - Duration::days(1)).timestamp_millis() as u64, 1);
    let dir = d.path().join(format!("v1/runs/k8s/c1/ns/{}", victim.hash()));
    std::fs::write(dir.join(format!("{id}.json")), serde_json::to_vec(&planted).unwrap()).unwrap();

    s.compact(&CompactOptions::at(now + Duration::days(2))).await.unwrap();
    let v = s.runs(&victim, 10).await.unwrap();
    assert_eq!(v.len(), 3, "the victim's history survives compaction: {:?}", invs(&v));
    assert!(s.runs(&attacker, 10).await.unwrap().is_empty(), "the planted record is not the attacker's history either");
}

/// Shards of a wire version this build cannot read (a newer build wrote
/// them, or this build is a revert) are neither deleted nor folded under
/// the watermark: the newer build still reads them (SPEC §13.2).
#[tokio::test]
async fn compaction_keeps_shards_it_cannot_read() {
    let d = tempfile::tempdir().unwrap();
    let s = ObjectHistoryStore::local(d.path(), op()).unwrap();
    let k = k1();
    let now = Utc::now();
    s.put_run(&rec(&k, "old", 1, now - Duration::hours(3))).await.unwrap();
    let mut future = serde_json::to_value(rec(&k, "future", 1, now - Duration::hours(2))).unwrap();
    future["v"] = 99.into();
    let fid = Ulid::from_parts((now - Duration::hours(2)).timestamp_millis() as u64, 1);
    let dir = d.path().join(format!("v1/runs/k8s/c1/ns/{}", k.hash()));
    let fpath = dir.join(format!("{fid}.json"));
    std::fs::write(&fpath, serde_json::to_vec(&future).unwrap()).unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    s.put_run(&rec(&k, "new", 1, now)).await.unwrap();

    s.compact(&CompactOptions::at(now + Duration::days(2))).await.unwrap();
    assert!(fpath.exists(), "an unreadable-version shard is not deleted");
    let ptr: LatestPointer = serde_json::from_slice(&std::fs::read(d.path().join(format!("v1/latest/k8s/c1/ns/{}.json", k.hash()))).unwrap()).unwrap();
    assert!(ptr.watermark.is_none_or(|w| w < fid), "the watermark stays below it: {:?} vs {fid}", ptr.watermark);
    // This build still reads its own records.
    let v = s.runs(&k, 10).await.unwrap();
    assert_eq!(invs(&v), ["new#1", "old#1"]);
}

/// A pointer naming another key is ignored (records and watermark).
#[tokio::test]
async fn pointers_of_another_key_are_ignored() {
    let d = tempfile::tempdir().unwrap();
    let s = ObjectHistoryStore::local(d.path(), op()).unwrap();
    let (k, other) = (k1(), k2());
    s.put_run(&rec(&k, "mine", 1, Utc::now())).await.unwrap();
    let p = LatestPointer {
        v: 1,
        key: other.clone(),
        watermark: Some(Ulid::from_parts((Utc::now() + Duration::days(1)).timestamp_millis() as u64, 0)),
        records: vec![serde_json::to_value(rec(&other, "foreign", 1, Utc::now())).unwrap()],
        updated_at: Utc::now(),
    };
    let path = d.path().join(format!("v1/latest/k8s/c1/ns/{}.json", k.hash()));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, serde_json::to_vec(&p).unwrap()).unwrap();
    assert_eq!(invs(&s.runs(&k, 10).await.unwrap()), ["mine#1"]);
}

/// An object store that runs a hook on the first LIST under a prefix.
struct Hooked {
    inner: Arc<object_store::memory::InMemory>,
    prefix: String,
    #[allow(clippy::type_complexity)]
    hook: std::sync::Mutex<Option<Box<dyn FnOnce(&object_store::memory::InMemory) + Send>>>,
}

impl std::fmt::Debug for Hooked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hooked")
    }
}

impl std::fmt::Display for Hooked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hooked")
    }
}

#[async_trait::async_trait]
impl object_store::ObjectStore for Hooked {
    async fn put_opts(
        &self,
        l: &object_store::path::Path,
        p: object_store::PutPayload,
        o: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(
        &self,
        l: &object_store::path::Path,
        o: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        self.inner.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &object_store::path::Path, o: object_store::GetOptions) -> object_store::Result<object_store::GetResult> {
        self.inner.get_opts(l, o).await
    }
    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        self.inner.delete_stream(locations)
    }
    fn list(&self, prefix: Option<&object_store::path::Path>) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        if prefix.is_some_and(|p| p.as_ref().starts_with(&self.prefix))
            && let Some(h) = self.hook.lock().unwrap().take()
        {
            h(&self.inner);
        }
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&object_store::path::Path>) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &object_store::path::Path, to: &object_store::path::Path, o: object_store::CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, o).await
    }
}

/// A compaction whose lease is taken over while it runs (it outlived its
/// TTL) stops before rewriting snapshots or deleting anything, instead of
/// racing the new holder.
#[tokio::test]
async fn compaction_stops_when_its_lease_is_taken_over() {
    use object_store::{ObjectStore as _, ObjectStoreExt as _};
    let inner = Arc::new(object_store::memory::InMemory::new());
    let now = Utc::now();
    let hooked = Arc::new(Hooked { inner: inner.clone(), prefix: "v1/runs".into(), hook: std::sync::Mutex::new(None) });
    let s = ObjectHistoryStore::with_options(hooked.clone(), "", "memory://", ObjectStoreOptions { holder: "me".into(), ..op() });
    let k = k1();
    for i in 0..5 {
        s.put_run(&rec(&k, &format!("r{i}"), 1, now - Duration::minutes(10 - i))).await.unwrap();
    }
    // Armed now: the compaction's own LIST of the run shards fires it,
    // i.e. the lease is taken over after this compaction acquired it.
    *hooked.hook.lock().unwrap() = Some(Box::new(move |m: &object_store::memory::InMemory| {
        let lease = serde_json::json!({
            "v": 1, "holder": "intruder", "acquired_at": now + Duration::days(2), "expires_at": now + Duration::days(30)
        });
        futures::executor::block_on(m.put(&object_store::path::Path::from("v1/compaction/lease.json"), serde_json::to_vec(&lease).unwrap().into())).unwrap();
    }));
    let r = s.compact(&CompactOptions::at(now + Duration::days(2))).await;
    assert!(matches!(&r, Err(StoreError::Conflict(m)) if m.contains("lease")), "{r:?}");
    let left: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(inner.list(Some(&object_store::path::Path::from("v1/runs")))).await.unwrap();
    assert_eq!(left.len(), 5, "nothing deleted by a compaction that lost its lease");
    let snaps: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(inner.list(Some(&object_store::path::Path::from("v1/snapshots")))).await.unwrap();
    assert!(snaps.is_empty(), "no snapshot written");
}

/// Two waiters that both find the same stale lock must not both take it:
/// N concurrent takeovers of an expired compaction lease behind a stale
/// lock object still have exactly one winner.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn breaking_a_stale_lock_admits_one_writer() {
    for round in 0..40 {
        let d = tempfile::tempdir().unwrap();
        let opts = ObjectStoreOptions { lock_stale_after: std::time::Duration::from_secs(30), ..op() };
        let s = Arc::new(ObjectHistoryStore::local(d.path(), opts).unwrap());
        let now = Utc::now();
        let ttl = std::time::Duration::from_secs(60);
        s.acquire_compaction_lease("A", now, ttl).await.unwrap();
        // A crashed writer's lock on the lease, a minute old.
        let lock = d.path().join("v1/compaction/lease.json.lock");
        std::fs::write(&lock, b"{\"holder\":\"dead\"}").unwrap();
        std::fs::File::options().write(true).open(&lock).unwrap().set_modified(std::time::SystemTime::now() - std::time::Duration::from_secs(60)).unwrap();
        let later = now + Duration::hours(3);
        let barrier = Arc::new(tokio::sync::Barrier::new(24));
        let tasks: Vec<_> = (0..24)
            .map(|i| {
                let (s, b) = (s.clone(), barrier.clone());
                tokio::spawn(async move {
                    b.wait().await;
                    s.acquire_compaction_lease(&format!("T{i}"), later, ttl).await
                })
            })
            .collect();
        let mut wins = Vec::new();
        for (i, t) in tasks.into_iter().enumerate() {
            match t.await.unwrap() {
                Ok(_) => wins.push(i),
                Err(StoreError::Conflict(_)) => {}
                Err(e) => panic!("{e}"),
            }
        }
        assert_eq!(wins.len(), 1, "round {round}: winners {wins:?}");
    }
}

/// Refinement round (item 4): trips are written under `breakers-trips/`,
/// resets under `breakers/`; trips in the N-1 layout
/// (`breakers/{scope}/trips/{ulid}.json`) are still read, and a reset whose
/// path has a `trips` tenant segment is not mistaken for a trip.
#[tokio::test]
async fn breaker_trips_layout_and_n_minus_1() {
    use rightsizer_core::breaker::{BreakerScope, Trip, TripReason};
    let d = tempfile::tempdir().unwrap();
    let s = ObjectHistoryStore::local(d.path(), op()).unwrap();
    let k = rightsizer_core::WorkloadKey::parse("k8s://c1/trips/job/x").unwrap();
    let w = BreakerScope::Workload { key: k.clone() };
    let mk = |secs: i64| Trip {
        v: 1,
        id: Ulid::from_parts((1_700_000_000_000 + secs * 1000) as u64, secs as u128),
        scope: w.clone(),
        at: chrono::DateTime::from_timestamp(1_700_000_000 + secs, 0).unwrap(),
        reason: TripReason::Manual,
        detail: None,
    };
    let t1 = mk(10);
    s.breaker_trip(&t1).await.unwrap();
    let new_path = d.path().join(format!("v1/{}", w.trip_object(t1.id)));
    assert!(new_path.exists(), "{}", new_path.display());
    assert!(new_path.to_string_lossy().contains("/v1/breakers-trips/"));
    // An N-1 trip written by an older build.
    let t0 = mk(5);
    let old = d.path().join(format!("v1/breakers/{}/trips/{}.json", w.path(), t0.id));
    std::fs::create_dir_all(old.parent().unwrap()).unwrap();
    std::fs::write(&old, serde_json::to_vec(&t0).unwrap()).unwrap();
    let objs = s.breaker_get(&w).await.unwrap();
    assert_eq!(objs.trips.iter().map(|t| t.id).collect::<Vec<_>>(), vec![t0.id, t1.id]);
    // Reset (operator) closes both; the listing sees one scope with both trips and the reset.
    s.breaker_reset(&rightsizer_core::breaker::Reset { v: 1, scope: w.clone(), at: chrono::DateTime::from_timestamp(1_700_000_100, 0).unwrap(), by: None })
        .await
        .unwrap();
    assert!(!s.breaker_get(&w).await.unwrap().is_open());
    let list = s.breaker_list().await.unwrap();
    let (_, o) = list.iter().find(|(sc, _)| sc == &w).unwrap();
    assert_eq!(o.trips.len(), 2);
    assert_eq!(o.resets.len(), 1, "the reset under a `trips` tenant segment is read as a reset");
}

/// 2026-12-01: a read of the newest N shards may take them from a probe LIST
/// that starts `PROBE_SPAN` ago (hot keys keep minutes of shards above the
/// watermark). It must return exactly what a full listing would: the newest
/// records, the newest shard as the marker, and the old shards when the probe
/// has too few.
#[tokio::test]
async fn newest_reads_match_a_full_listing_with_old_and_fresh_shards() {
    let d = tempfile::tempdir().unwrap();
    let s = ObjectHistoryStore::local(d.path(), op()).unwrap();
    let (hot, cold) = (k1(), k2());
    let now = Utc::now();
    // Shards whose ULIDs are 10 minutes old (before the probe), planted as an
    // earlier writer would have left them.
    let plant = |k: &rightsizer_core::WorkloadKey, i: u32| {
        let at = now - Duration::minutes(10) + Duration::seconds(i as i64);
        let id = Ulid::from_parts(at.timestamp_millis() as u64, i as u128 + 1);
        let r = rec(k, &format!("old-{i}"), 1, at);
        let p = d.path().join(rightsizer_history::layout::run_shard("", k, id));
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, serde_json::to_vec(&r).unwrap()).unwrap();
        id
    };
    for i in 0..5 {
        plant(&hot, i);
    }
    let cold_ids: Vec<Ulid> = (0..5).map(|i| plant(&cold, i)).collect();
    for i in 0..20 {
        s.put_run(&rec(&hot, &format!("new-{i:02}"), 1, now + Duration::seconds(i))).await.unwrap();
    }
    let full = s.runs(&hot, 1_000_000).await.unwrap();
    assert_eq!(full.len(), 25, "{:?}", invs(&full));
    for limit in [1, 4, 8, 16, 19, 20, 22, 25] {
        let got = s.runs(&hot, limit).await.unwrap();
        assert_eq!(invs(&got), invs(&full.iter().take(limit).cloned().collect::<Vec<_>>()), "limit {limit}");
    }
    // The marker is the newest shard, from the probe or not.
    let (_, m) = s.runs_marked(&hot, 8).await.unwrap();
    let newest = files(d.path())
        .iter()
        .filter(|p| p.starts_with("v1/runs/"))
        .filter_map(|p| p.rsplit('/').next()?.strip_suffix(".json")?.parse::<Ulid>().ok())
        .max()
        .unwrap();
    assert_eq!(m.as_deref(), Some(newest.to_string().as_str()));
    assert_eq!(s.run_marker(&hot).await.unwrap().as_deref(), Some(newest.to_string().as_str()));
    // Only old shards: the probe finds none, the full listing answers.
    assert_eq!(s.runs(&cold, 8).await.unwrap().len(), 5);
    assert_eq!(s.run_marker(&cold).await.unwrap(), Some(cold_ids.iter().max().unwrap().to_string()));
}
