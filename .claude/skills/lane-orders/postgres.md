## PostgreSQL rig

1. Use a current runtime zip at `<PG_RUNTIME_ZIP>`. Never search the disk for it. If it is missing or stale, run `Darling/tools/fetch-pg-runtime.ps1`.
2. Start the rig with the start helper, never by hand. Use your own `<RIG_PORT>` and a `<RIG_DIR>` under your scratchpad folder or a worktree. `-Owner` is your worktree path:

       pwsh -NoProfile -File C:\GitHub\PerformanceMonitor\.claude\skills\lane-orders\rig-start.ps1 -Port <RIG_PORT> -RigDir <RIG_DIR> -Owner <your worktree path>

   It sets up the cluster with the same `postgresql.conf` settings as CI's `darling-pg` job (UTC time zones, `pg_stat_statements`), starts it, and registers it in `C:\GitHub\worktrees\.rig-registry.tsv` (outside every repo, never committed). A green rig run does not excuse a CI failure: CI decides whose it is.
3. Never edit `postgresql.conf` and restart during a suite.
4. Create `darlingtest` for the suite, `probe` for hand-run SQL, and `darling` (the role-provisioning live tests fail with `3D000` without it). Drop and recreate `darlingtest` before the last run.
5. Set `DARLING_TEST_PG` to `Host=127.0.0.1;Port=<RIG_PORT>;Username=darling;Database=darlingtest`. Set `DARLING_TEST_PGRUNTIME=<RIG_DIR>` only when you touch the managed runtime or role provisioning.
6. Stop the rig when you finish, and before your wall clock runs out:

       pwsh -NoProfile -File C:\GitHub\PerformanceMonitor\.claude\skills\lane-orders\rig-stop.ps1 -DataDir <RIG_DIR>/data

   It stops only the postmaster that owns that data directory, deletes the rig folder (including any log or output files left in it, so copy out anything you want to keep first) and drops the registry line.
