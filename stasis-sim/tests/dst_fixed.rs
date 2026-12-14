use stasis_sim::{
    fixed_seeds, fixed_steps, interleave_seeds, interleave_steps, run_charge_seed,
    run_interleave_seed, run_seed, shrink_overlap_plant,
};

/// PR seed set. `DST_SEED=N` replays one failure. `DST_SEEDS` / `DST_STEPS`
/// widen the same test for the nightly job. Each step also has to land in the
/// spec model's allowed set. `STASIS_SIM_PLANT=1` forces a divergence.
#[tokio::test(flavor = "current_thread")]
async fn fixed_seeds_replay_and_match_sqlite_and_executor() {
    let _ = std::fs::remove_file("dst-failure.txt");
    let steps = fixed_steps();
    for seed in fixed_seeds() {
        let report = run_seed(seed, steps)
            .await
            .unwrap_or_else(|err| panic!("{err}"));
        assert_eq!(report.seed, seed);
        assert!(!report.trace_hash.is_empty());
    }
}

/// Concurrent workers, recover, and cancel. The same seed run twice on memory
/// must match, and that trace must match SQLite (one file, several connections)
/// and the Durable Object executor.
#[tokio::test(flavor = "current_thread")]
async fn fixed_seeds_interleave_and_match_every_store() {
    let steps = interleave_steps();
    for seed in interleave_seeds() {
        let report = run_interleave_seed(seed, steps)
            .await
            .unwrap_or_else(|err| panic!("{err}"));
        assert_eq!(report.seed, seed);
        assert!(!report.trace_hash.is_empty());
    }
}

/// The overlap plant fails only after a preemption. The shrinker deletes
/// schedule choices until the failure disappears without them.
#[tokio::test(flavor = "current_thread")]
async fn overlap_plant_shrinks_to_a_shorter_schedule() {
    let (original, shrunk, trace_lines) = shrink_overlap_plant()
        .await
        .unwrap_or_else(|err| panic!("{err}"));
    eprintln!("overlap plant schedule {original} -> {shrunk} ({trace_lines} trace lines)");
    assert!(shrunk < original, "original {original} shrunk {shrunk}");
    assert!(shrunk <= 8, "shrunk schedule still long: {shrunk}");
}

/// Crash between the charge and its result commit, then resume after the
/// stored step. The same seeds run on the in-memory, SQLite, and Durable Object stores.
#[tokio::test(flavor = "current_thread")]
async fn fixed_seeds_crash_mid_step_on_every_store() {
    for seed in fixed_seeds() {
        run_charge_seed(seed)
            .await
            .unwrap_or_else(|err| panic!("{err}"));
    }
}
