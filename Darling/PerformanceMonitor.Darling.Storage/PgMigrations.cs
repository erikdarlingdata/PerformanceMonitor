/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Darling's versioned schema migrations: plain SQL scripts applied on startup, each once inside its own
/// transaction (tracked in darling_schema_version). V1 comes from <see cref="PgSchemaGenerator.GenerateFullSchema"/>,
/// later versions are append-only. Migrations stay engine-plain: TimescaleDB hypertable conversion is runtime setup
/// (<see cref="TimescaleSupport"/>) so the same store works on plain PostgreSQL.
/// </summary>
public static partial class PgMigrations
{
    public sealed class Migration
    {
        public Migration(int version, string name, string sql)
        {
            Version = version;
            Name = name;
            Sql = sql;
        }

        public int Version { get; }

        public string Name { get; }

        public string Sql { get; }
    }

    private const string VersionTableSql = @"
CREATE TABLE IF NOT EXISTS darling_schema_version (
    version integer NOT NULL PRIMARY KEY,
    name text NOT NULL,
    applied_at timestamp NOT NULL
);";

    /// <summary>
    /// Session-scoped advisory lock key serializing concurrent migrators, which would otherwise read the same
    /// current version and collide on the darling_schema_version primary key.
    /// </summary>
    private const long MigrationLockKey = 0x4441524C_494E47; /* "DARLING" */

    /// <summary>
    /// Command timeout (seconds) for applying one migration, above Npgsql's 30s default so a data-moving rung
    /// (V23's <c>migrate_data =&gt; true</c> rewrite) is not abandoned half-done. Mirrors
    /// <see cref="TimescaleSupport"/>'s runtime-conversion budget.
    ///
    /// <para>The budget is per RUNG: <see cref="MigrateLockedAsync"/> sends one <c>NpgsqlCommand</c> with the
    /// rung's whole SQL, which is the unit the floor in <see cref="MigrationLockWaitTimeoutSeconds"/> counts.
    /// The cancel is honoured on every rung (measured for #2894: each aborts promptly with a whole-rung
    /// rollback, and a rung parked behind a peer's table lock ends at the budget with nothing stamped).</para>
    ///
    /// <para>It bounds backend SILENCE, not wall clock. Npgsql implements it as a socket READ timeout that
    /// every backend message restarts, so a rung that emits <c>RAISE NOTICE</c> progress is never cancelled.
    /// No rung does today: V23's only <c>RAISE</c> is in its failure handler, and the two messages
    /// <c>create_hypertable</c> emits arrive within 3 s, which puts V23's ceiling at about 303 s.</para>
    ///
    /// <para>A rung named in <see cref="DeclaredRungCommandTimeoutSeconds"/> runs under its declared bound.
    /// Every other rung and every bookkeeping statement runs under this one.</para>
    /// </summary>
    internal const int MigrationCommandTimeoutSeconds = 300;

    /// <summary>
    /// V281's command timeout (seconds), #9089: six times the default bound (see
    /// <see cref="MigrationCommandTimeoutSeconds"/>). V281 is silent, so the default caps its total time, and
    /// its three passes (backfill from the <c>collect.query_store_text</c> heap, primary key sort, foreign key
    /// validation joining both tables) scale with that heap. A rung cancelled on a large cold heap fails the
    /// upgrade on every retry while holding SHARE ROW EXCLUSIVE on the text table. The bound stays finite, and
    /// the rung's own <c>lock_timeout</c> still ends a lock wait inside the default bound.
    /// </summary>
    internal const int V281CommandTimeoutSeconds = 6 * MigrationCommandTimeoutSeconds;

    /// <summary>
    /// V293's command timeout (seconds), #9277: six times the default bound, equal to
    /// <see cref="V281CommandTimeoutSeconds"/> so <see cref="MigrationLockWaitTimeoutSeconds"/> stays as it is.
    /// Without TimescaleDB, or while the start-path swap to a hypertable keeps losing its lock,
    /// <c>collect.attention_events</c> is one plain table and the partial index build reads the whole heap in
    /// one statement. The statement's lock wait comes out of the same bound (the rung's own <c>lock_timeout</c>,
    /// the default less 20 s, is kept), and a rung that runs out of time rolls back and fails every start.
    /// </summary>
    internal const int V293CommandTimeoutSeconds = 6 * MigrationCommandTimeoutSeconds;

    /// <summary>
    /// V298's command timeout (seconds), #9304: six times the default bound, equal to
    /// <see cref="V281CommandTimeoutSeconds"/> so <see cref="MigrationLockWaitTimeoutSeconds"/> stays as it is.
    /// V298 is silent and has V281's shape for both dimension tables (backfill reads each heap, foreign key
    /// validation reads both sides, the primary key sorts the digests), so the default bound would fail every start.
    /// </summary>
    internal const int V298CommandTimeoutSeconds = 6 * MigrationCommandTimeoutSeconds;

    /// <summary>
    /// V348's command timeout (seconds), #11050: six times the default bound, equal to
    /// <see cref="V293CommandTimeoutSeconds"/> so the longest declared bound does not move. The rung is
    /// floor-setting, so <see cref="MigrationLockWaitTimeoutSeconds"/> gains one default bound. V293's case on
    /// <c>collect.query_stats</c>: without TimescaleDB the partial index build reads the whole plain heap in
    /// one statement, and its lock wait comes out of the same bound.
    /// </summary>
    internal const int V348CommandTimeoutSeconds = 6 * MigrationCommandTimeoutSeconds;

    /// <summary>
    /// The rungs that run under a longer command timeout than <see cref="MigrationCommandTimeoutSeconds"/>, by
    /// version, in seconds, read by <see cref="RungCommandTimeoutSeconds"/>. A rung belongs here when it is
    /// silent, moves data an earlier rung stored, and its time follows an unbounded table.
    /// <see cref="MigrationLockWaitTimeoutSeconds"/> derives from the longest entry, and
    /// <c>MigrationDataMovingRungCensusPins</c> requires every floor-setting rung to state whether it is here.
    /// </summary>
    internal static IReadOnlyDictionary<int, int> DeclaredRungCommandTimeoutSeconds { get; } = new Dictionary<int, int>
    {
        [281] = V281CommandTimeoutSeconds,
        [293] = V293CommandTimeoutSeconds,
        [298] = V298CommandTimeoutSeconds,
        [348] = V348CommandTimeoutSeconds,
    };

    /// <summary>
    /// The command timeout (seconds) for rung <paramref name="version"/>: its entry in
    /// <see cref="DeclaredRungCommandTimeoutSeconds"/>, else <paramref name="defaultCommandTimeoutSeconds"/>.
    /// </summary>
    internal static int RungCommandTimeoutSeconds(int version, int defaultCommandTimeoutSeconds) =>
        DeclaredRungCommandTimeoutSeconds.TryGetValue(version, out var declared) ? declared : defaultCommandTimeoutSeconds;

    /// <summary>
    /// Lock-wait budget (seconds) for acquiring <see cref="MigrationLockKey"/>. Separate from
    /// <see cref="MigrationCommandTimeoutSeconds"/>: the lock is held while <see cref="MigrateLockedAsync"/>
    /// applies EVERY pending rung, so a sibling waits for a whole multi-rung session, not one statement.
    ///
    /// <para>Spent by polling <c>pg_try_advisory_lock</c> (<see cref="TryAcquireMigrationLockAsync"/>, every
    /// <see cref="MigrationLockPollIntervalSeconds"/>), not by blocking in <c>pg_advisory_lock</c>. The blocking
    /// form expires on time but surfaces as <c>NpgsqlException("Exception while reading from stream")</c>, which
    /// the caller logs by <c>ex.Message</c> alone, the #2874 misdiagnosis shape. Polling also logs the wait as it happens.</para>
    ///
    /// <para><b>Floor:</b> the total the lock can legitimately be held. A rung is floor-setting when it touches
    /// data an earlier rung created and is big enough to spend this budget (V22, V23, V39, V104, V281, V293,
    /// V298, V348). V62 and V77 are costed at zero (a single-row table, a few state rows). The budget is the
    /// larger of every floor-setting rung at the default bound plus one bound of margin, and the longest
    /// <see cref="DeclaredRungCommandTimeoutSeconds"/> bound plus that margin. The sums are not added, because
    /// V281 reads rows only on a store that had the text table (V74), while V22, V23 and V39 apply on every
    /// such store. <c>MigrationDataMovingRungCensusPins</c> resolves each statement's TARGET (an index on a table
    /// the same rung creates is free) and fails the build when the floor-setting set stops matching.</para>
    ///
    /// <para><b>No upper bound in code.</b> <c>MigrateAsync</c>'s one caller, <c>DarlingWorker.RunCollectionLoopAsync</c>,
    /// passes the plain stopping token: no <c>CancelAfter</c>, no <c>HostOptions.StartupTimeout</c>, no health
    /// check. Too short and the waiter throws into <c>DarlingWorker</c>'s <c>LogCritical</c>-and-return, which ends
    /// that instance's collection loop until restart. #2936's retry does not rescue it, because
    /// <c>StartupFailureTriage</c> retries the bare <see cref="TimeoutException"/> only within a 120 s wall-clock
    /// budget, so one expiry is terminal by design. Too long only delays its own first cycle (MCP and web start
    /// independently). So it errs long but stays FINITE, so a wedged holder gives a readable deadline (#2874).</para>
    ///
    /// <para><b>On expiry</b> <see cref="TryAcquireMigrationLockAsync"/> reads the stamp table once. The applier
    /// commits each rung with its stamp, so a stamp of N proves rung N and below committed. A store already at
    /// <see cref="StorageVersion.SchemaVersion"/> has nothing to apply: it returns 0 applied with a warning naming
    /// the holder-hunting query. A store BELOW it throws a <see cref="TimeoutException"/> carrying both versions and
    /// that query. It never proceeds without a positive version match. The split matters because a dead peer's
    /// session advisory lock can outlive it, and a current store must not die at this budget.</para>
    ///
    /// <para><b>A rung that overruns</b> is cancelled by <see cref="MigrationCommandTimeoutSeconds"/> (#2894),
    /// but a rung that keeps TALKING restarts the Npgsql read timeout on every backend message. A <c>RAISE</c>
    /// inside a <c>LOOP</c> is never cancelled. <c>EXCEPTION WHEN query_canceled</c> is the silent one: the
    /// applier sees SUCCESS and stamps the version although the rung's work never ran, breaking "a stamp of N
    /// proves rung N committed". <c>MigrationDataMovingRungCensusPins</c> fails the build on that shape.</para>
    ///
    /// <para>Out-of-band watchdogs (<c>pg_cancel_backend</c> and <c>pg_terminate_backend</c> arrive through the
    /// same <c>CHECK_FOR_INTERRUPTS</c>, and terminate's <c>57P01</c> is retryable in <c>StartupFailureTriage</c>)
    /// and server-side timeouts (<c>statement_timeout</c> is per statement, <c>transaction_timeout</c> needs
    /// PostgreSQL 17 and ends the session with FATAL) were considered for #2894 and not built.</para>
    /// </summary>
    private const int MigrationLockWaitTimeoutSeconds = V281CommandTimeoutSeconds + (3 * MigrationCommandTimeoutSeconds);

    /// <summary>
    /// Gap (seconds) between <c>pg_try_advisory_lock</c> attempts while a sibling migrator holds the lock.
    /// Short against the work waited for, since the ordinary contended case is over by the first retry. One
    /// second keeps poll traffic negligible beside a hypertable rewrite, and the answer cannot change faster
    /// than the holder commits a rung.
    /// </summary>
    private const int MigrationLockPollIntervalSeconds = 1;

    /// <summary>
    /// Elapsed wait between "still waiting" log lines, separate from <see cref="MigrationLockPollIntervalSeconds"/>:
    /// how often to ASK is notice latency, how often to SAY is what a human can read. At 30 s a wait that runs the
    /// full budget emits tens of lines, and ordinary contention stays silent.
    /// </summary>
    private const int MigrationLockWaitLogIntervalSeconds = 30;

    /// <summary>
    /// Applies every migration newer than the store's current version, each in its own transaction, stamping
    /// darling_schema_version as it goes. Idempotent and safe under concurrent callers (advisory-locked).
    /// The connection must be open.
    ///
    /// <para>Returns the number applied. A rung is NEVER applied without the lock, but 0 can also mean a sibling
    /// held the lock for the whole <see cref="MigrationLockWaitTimeoutSeconds"/> while the store already carried
    /// this build's version. A store below it throws <see cref="TimeoutException"/> instead.</para>
    /// </summary>
    public static Task<int> MigrateAsync(NpgsqlConnection connection, CancellationToken cancellationToken = default)
        => MigrateAsync(connection, logger: null, observer: null, cancellationToken);

    /// <summary>The logger-aware overload without a rung observer.</summary>
    public static Task<int> MigrateAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
        => MigrateAsync(connection, logger, observer: null, cancellationToken);

    /// <summary>
    /// The logger-aware overload. After applying migrations it best-effort sets the database-default
    /// <c>search_path = collect, config, public</c> (V8) so every future connection resolves bare table names.
    /// Best-effort because <c>ALTER DATABASE</c> needs the owner privilege a least-privilege BYO login may lack,
    /// so a failure is warned via <paramref name="logger"/> and never fails the migration
    /// (see <see cref="TrySetDatabaseSearchPathAsync"/>).
    ///
    /// <para>On every call it also drops <c>idx_query_stats_host_hourly_hash</c> if the store holds it again
    /// (<see cref="HostHourlyHashIndexDrop.ReassertAsync"/>), because V322 runs once and the viewer reads the
    /// index's absence as V322's mark, and the stamp tables' foreign keys V326 drops
    /// (<see cref="PayloadDimensionSeenForeignKeyDrop.ReassertAsync"/>). Both are failure-isolated like the search path.</para>
    /// </summary>
    public static async Task<int> MigrateAsync(
        NpgsqlConnection connection, ILogger? logger, IMigrationRungObserver? observer, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        if (!await TryAcquireMigrationLockAsync(connection, logger, MigrationLockWaitTimeoutSeconds, cancellationToken))
        {
            /* The budget went and the lock is still someone else's, but the store already carries the
               version this build knows — so this call has no rung to apply and wanted the lock only to
               establish that. Nothing is applied, nothing is stamped, and the store-establishing half
               below never needed the lock in the first place. */
            await TrySetDatabaseSearchPathAsync(connection, logger, cancellationToken);
            await HostHourlyHashIndexDrop.ReassertAsync(connection, logger, cancellationToken);
            await PayloadDimensionSeenForeignKeyDrop.ReassertAsync(connection, logger, cancellationToken);
            return 0;
        }

        int applied;
        try
        {
            applied = await MigrateLockedAsync(connection, logger, Scripts, MigrationCommandTimeoutSeconds, observer, cancellationToken);
        }
        finally
        {
            try
            {
                using var releaseLock = new NpgsqlCommand("SELECT pg_advisory_unlock($1)", connection) { CommandTimeout = MigrationCommandTimeoutSeconds };
                releaseLock.Parameters.AddWithValue(MigrationLockKey);
                await releaseLock.ExecuteNonQueryAsync(CancellationToken.None);
            }
            catch
            {
                /* Connection close releases session advisory locks anyway. */
            }
        }

        /* Outside the advisory lock and the per-migration transactions: establish the durable
           database-default search_path for all future connections. Idempotent, best-effort. */
        await TrySetDatabaseSearchPathAsync(connection, logger, cancellationToken);

        /* The store is at this build's top rung here, V322 or later, so the hash index V322 drops is gone unless something put it back after the rung ran. The rung does
           not run twice, and the viewer reads the index's absence as the V322 mark, so the drop is asserted again on every start (#9863). */
        await HostHourlyHashIndexDrop.ReassertAsync(connection, logger, cancellationToken);

        /* The same for the stamp tables' foreign keys V326 drops: a key put back after the rung ran costs the dimension GC a key lookup per deleted row, and the viewer
           reads the keys' absence as the V326 mark (#10025). */
        await PayloadDimensionSeenForeignKeyDrop.ReassertAsync(connection, logger, cancellationToken);
        return applied;
    }

    /// <summary>
    /// Takes <see cref="MigrationLockKey"/> by polling <c>pg_try_advisory_lock</c> for at most
    /// <see cref="MigrationLockWaitTimeoutSeconds"/>, logging every <see cref="MigrationLockWaitLogIntervalSeconds"/>.
    ///
    /// <para>TRUE means the lock is held. FALSE means the budget expired AND the store already reports
    /// <see cref="StorageVersion.SchemaVersion"/>, so the caller applies nothing. Expiry against a store BELOW
    /// this build's version throws, because those rungs cannot be applied without the lock.</para>
    /// </summary>
    private static async Task<bool> TryAcquireMigrationLockAsync(
        NpgsqlConnection connection, ILogger? logger, int waitBudgetSeconds, CancellationToken cancellationToken)
    {
        var waited = System.Diagnostics.Stopwatch.StartNew();
        var attempts = 0;
        var lastReportedSecond = 0L;

        while (true)
        {
            bool acquired;
            using (var attempt = new NpgsqlCommand("SELECT pg_try_advisory_lock($1)", connection) { CommandTimeout = MigrationCommandTimeoutSeconds })
            {
                attempt.Parameters.AddWithValue(MigrationLockKey);
                acquired = await attempt.ExecuteScalarAsync(cancellationToken) is true;
            }

            attempts++;

            if (acquired)
            {
                if (attempts > 1)
                {
                    logger?.LogInformation(
                        "Migration advisory lock acquired after waiting {Seconds}s ({Attempts} attempts) — " +
                        "another migrator was holding it and has finished.",
                        (long)waited.Elapsed.TotalSeconds, attempts);
                }

                return true;
            }

            if (waited.Elapsed.TotalSeconds >= waitBudgetSeconds)
            {
                break;
            }

            var elapsedSeconds = (long)waited.Elapsed.TotalSeconds;
            if (elapsedSeconds - lastReportedSecond >= MigrationLockWaitLogIntervalSeconds)
            {
                lastReportedSecond = elapsedSeconds;
                logger?.LogWarning(
                    "Still waiting for the migration advisory lock: {Elapsed}s elapsed of {Budget}s, " +
                    "{Attempts} attempts. Another connection is migrating this store, or holds the lock " +
                    "without releasing it. Find it with: SELECT a.pid, a.state, a.query_start, a.query " +
                    "FROM pg_locks l JOIN pg_stat_activity a USING (pid) WHERE l.locktype = 'advisory';",
                    elapsedSeconds, waitBudgetSeconds, attempts);
            }

            await Task.Delay(TimeSpan.FromSeconds(MigrationLockPollIntervalSeconds), cancellationToken);
        }

        /* Budget spent. Whether that is fatal depends entirely on whether this call had anything to do,
           which the stamp table answers — see MigrationLockWaitTimeoutSeconds for why a stamp of N proves
           every rung up to N committed, and so why reading it here is not a guess. */
        var stampedVersions = await ReadStampedVersionsAsync(connection, cancellationToken);
        var storeVersion = stampedVersions.Count == 0 ? 0 : stampedVersions.Max();
        var totalWaited = (long)waited.Elapsed.TotalSeconds;

        /* #12180: "nothing to apply" is the set check the applier itself makes, so the two cannot disagree. A store at this build's top id that lacks a
           lower rung a later merge added is behind, whatever its maximum says. */
        if (PendingRungs(Scripts, stampedVersions).Count == 0)
        {
            logger?.LogWarning(
                "Gave up on the migration advisory lock after {Elapsed}s ({Attempts} attempts), but this " +
                "store is already at schema v{StoreVersion} and this build needs v{BuildVersion}, so there " +
                "was nothing to apply — continuing without migrating. Something is holding the lock and not " +
                "releasing it, commonly an orphaned backend from an instance that died without closing its " +
                "connection; find it with: SELECT a.pid, a.state, a.query_start, a.query FROM pg_locks l " +
                "JOIN pg_stat_activity a USING (pid) WHERE l.locktype = 'advisory';",
                totalWaited, attempts, storeVersion, StorageVersion.SchemaVersion);
            /* #5773: this path skips MigrateLockedAsync, so it makes the newer-store check itself. */
            WarnIfStoreNewerThanBuild(logger, stampedVersions, Scripts);
            return false;
        }

        throw new TimeoutException(
            "Timed out after " + totalWaited.ToString(System.Globalization.CultureInfo.InvariantCulture)
            + "s (" + attempts.ToString(System.Globalization.CultureInfo.InvariantCulture)
            + " attempts) waiting for the migration advisory lock. This store is at schema v"
            + storeVersion.ToString(System.Globalization.CultureInfo.InvariantCulture)
            + " and this build needs v"
            + StorageVersion.SchemaVersion.ToString(System.Globalization.CultureInfo.InvariantCulture)
            + ", so there are migrations to apply and they cannot be applied while another connection holds "
            + "the lock. Either a second service instance is migrating the same store, or a connection is "
            + "holding the lock without releasing it. Find the holder with: SELECT a.pid, a.state, "
            + "a.query_start, a.query FROM pg_locks l JOIN pg_stat_activity a USING (pid) WHERE "
            + "l.locktype = 'advisory';");
    }

    /// <summary>
    /// Test seam: <see cref="TryAcquireMigrationLockAsync"/> with the wait budget supplied, so real
    /// advisory-lock contention runs in seconds. The budget is the only thing a test shortens.
    /// </summary>
    internal static Task<bool> TryAcquireMigrationLockForTestsAsync(
        NpgsqlConnection connection, ILogger? logger, int waitBudgetSeconds, CancellationToken cancellationToken)
        => TryAcquireMigrationLockAsync(connection, logger, waitBudgetSeconds, cancellationToken);

    /// <summary>
    /// Test seam: the advisory lock key, so a contention test contends on the REAL one rather than a
    /// restated literal that could drift away from it.
    /// </summary>
    internal static long MigrationLockKeyForTests => MigrationLockKey;

    /// <summary>
    /// The rung ids the store has stamped, empty when the stamp table does not exist yet. Read on the
    /// lock-wait expiry path only.
    ///
    /// <para>The <c>SET search_path</c> lets the bare name resolve either spelling, since the stamp table lives
    /// in <c>public</c> before V8 and in <c>collect</c> after it. <c>to_regclass</c> answers NULL for a missing
    /// table, so a fresh store whose holder has not committed V1 is an empty set, not a failed statement.</para>
    /// </summary>
    private static async Task<HashSet<int>> ReadStampedVersionsAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        using (var setPath = new NpgsqlCommand("SET search_path = " + PgSchemaGenerator.SearchPath, connection) { CommandTimeout = MigrationCommandTimeoutSeconds })
        {
            await setPath.ExecuteNonQueryAsync(cancellationToken);
        }

        var stamped = new HashSet<int>();
        using (var probe = new NpgsqlCommand("SELECT to_regclass('darling_schema_version') IS NOT NULL", connection) { CommandTimeout = MigrationCommandTimeoutSeconds })
        {
            if (await probe.ExecuteScalarAsync(cancellationToken) is not true)
            {
                return stamped;
            }
        }

        using var read = new NpgsqlCommand("SELECT version FROM darling_schema_version", connection) { CommandTimeout = MigrationCommandTimeoutSeconds };
        using var reader = await read.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            stamped.Add(reader.GetInt32(0));
        }

        return stamped;
    }

    /// <summary>
    /// #12180: the highest rung id that keeps the dense, in-order rule. V1 to this id apply and are checked by
    /// <c>MAX(version)</c>, because every store holding a higher id ran all of them first. A rung above it is a
    /// unique id that can land in any order, so the applier, the newer-store and behind-build checks, the role
    /// checks, the diagnostics bundle and the Viewer gate work from the SET of stamped ids. A check against a
    /// fixed version at or below this id may keep <c>MAX(version) >= N</c>. A check above it must test that the
    /// id is stamped.
    /// </summary>
    public const int DenseLadderTop = 375;

    /// <summary>
    /// #12180: whether the applier runs the rung. At or below <see cref="DenseLadderTop"/> a rung runs when it is above the store's highest stamp, as it always did,
    /// so a legacy store with a hole below its highest stamp never re-runs an old rung. Above it a rung runs when the store has no stamp for its id.
    /// </summary>
    internal static bool IsPending(int version, int highestStamped, IReadOnlySet<int> stamped)
        => version <= DenseLadderTop ? version > highestStamped : !stamped.Contains(version);

    /// <summary>
    /// #12180: the highest version the store has reached with every rung below it applied, for checks against a
    /// fixed version (the Viewer's connect gate and its <c>version &gt;= N</c> reads). With nothing pending it is
    /// the highest stamped id. With a rung of this build's ladder missing it is the id just below the lowest
    /// missing one, so a store behind this build never passes a gate that wants the build's top.
    /// </summary>
    public static int EffectiveStoreVersion(IReadOnlyCollection<int> stamped) => EffectiveStoreVersion(Scripts, stamped);

    internal static int EffectiveStoreVersion(IReadOnlyList<Migration> ladder, IReadOnlyCollection<int> stamped)
    {
        var set = stamped as IReadOnlySet<int> ?? new HashSet<int>(stamped);
        var pending = PendingRungs(ladder, set);
        if (pending.Count > 0)
        {
            return pending.Min(migration => migration.Version) - 1;
        }

        return set.Count == 0 ? 0 : set.Max();
    }

    /// <summary>#12180: the ids of this build's rungs the store lacks, in ladder order. The "store behind this build" set, for the diagnostics bundle and the Viewer.</summary>
    public static IReadOnlyList<int> MissingRungIds(IReadOnlyCollection<int> stamped)
        => PendingRungs(Scripts, stamped as IReadOnlySet<int> ?? new HashSet<int>(stamped)).Select(migration => migration.Version).ToList();

    /// <summary>#12180: the stamped ids this build's ladder lacks, ascending. The "store newer than this build" set.</summary>
    public static IReadOnlyList<int> UnknownRungIds(IReadOnlyCollection<int> stamped, IReadOnlyList<Migration>? buildLadder = null)
    {
        var known = new HashSet<int>((buildLadder ?? Scripts).Select(migration => migration.Version));
        return stamped.Where(version => !known.Contains(version)).Distinct().OrderBy(version => version).ToList();
    }

    /// <summary>#12180: the rungs of <paramref name="ladder"/> the store lacks, in ladder order. What the applier runs, and what "behind this build" means.</summary>
    internal static IReadOnlyList<Migration> PendingRungs(IReadOnlyList<Migration> ladder, IReadOnlySet<int> stamped)
    {
        var highest = stamped.Count == 0 ? 0 : stamped.Max();
        return ladder.Where(migration => IsPending(migration.Version, highest, stamped)).ToList();
    }

    /// <summary>
    /// #5773: the README section the newer-store warning sends the operator to. It lists, rung by rung, what a
    /// build older than that rung reads differently.
    /// </summary>
    internal const string RollbackReadmeSection = "\"Rolling back to an older build\" in docs/darling/admin.md";

    /// <summary>
    /// #5773, #12180: logs ONE warning when the store has stamped a rung id this build's ladder lacks, and returns
    /// whether it did. A newer build migrated the store (the documented rollback restores install files, not the
    /// store). Rungs are additive, so this build keeps starting, but an older build can read newer data
    /// differently (the README section lists each case). The check is by id, not by maximum, because rungs land
    /// in any order. Tests plant any pair of <paramref name="storeVersions"/> and <paramref name="buildLadder"/> without a store.
    /// </summary>
    internal static bool WarnIfStoreNewerThanBuild(ILogger? logger, IReadOnlyCollection<int> storeVersions, IReadOnlyList<Migration> buildLadder)
    {
        var unknown = UnknownRungIds(storeVersions, buildLadder);
        if (unknown.Count == 0)
        {
            return false;
        }

        var parts = new List<string>();
        for (var i = 0; i < unknown.Count;)
        {
            var j = i;
            while (j + 1 < unknown.Count && unknown[j + 1] == unknown[j] + 1)
            {
                j++;
            }

            var first = "V" + unknown[i].ToString(System.Globalization.CultureInfo.InvariantCulture);
            parts.Add(j == i ? first : first + "-V" + unknown[j].ToString(System.Globalization.CultureInfo.InvariantCulture));
            i = j + 1;
        }

        var unknownRungs = string.Join(", ", parts) + (unknown.Count == 1 ? " is" : " are");

        logger?.LogWarning(
            "The store is at V{StoreVersion}; this build knows up to V{BuildVersion}, so {UnknownRungs} unknown to it. " +
            "A newer build migrated this store. This build keeps running against it, because migrations only add, " +
            "but it can read some of the data those rungs added differently. See {ReadmeSection} for what each rung " +
            "changes for an older build, and what to do before rolling back.",
            storeVersions.Max(), buildLadder.Max(migration => migration.Version), unknownRungs, RollbackReadmeSection);
        return true;
    }

    /// <summary>
    /// Test seam: <see cref="MigrateLockedAsync"/> over a supplied ladder and default rung bound, so a test can
    /// show in seconds what a rung's command timeout does. A rung's entry in
    /// <see cref="DeclaredRungCommandTimeoutSeconds"/> is read as for the shipped ladder. The caller does not hold
    /// the advisory lock, so use it only on a store no other migrator reaches. The observer hears each rung (#9415).
    /// </summary>
    internal static Task<int> ApplyLadderForTestsAsync(
        NpgsqlConnection connection, ILogger? logger, IReadOnlyList<Migration> ladder, int defaultCommandTimeoutSeconds,
        CancellationToken cancellationToken, IMigrationRungObserver? observer = null)
        => MigrateLockedAsync(connection, logger, ladder, defaultCommandTimeoutSeconds, observer, cancellationToken);

    /// <summary>
    /// Applies every rung of <paramref name="ladder"/> the store lacks (<see cref="IsPending"/>), in ladder order,
    /// each in its own transaction with its stamp. A rung's SQL runs as one command under
    /// <see cref="RungCommandTimeoutSeconds"/>, with <paramref name="defaultCommandTimeoutSeconds"/> when it declares none.
    /// </summary>
    private static async Task<int> MigrateLockedAsync(
        NpgsqlConnection connection, ILogger? logger, IReadOnlyList<Migration> ladder, int defaultCommandTimeoutSeconds,
        IMigrationRungObserver? observer, CancellationToken cancellationToken)
    {
        /* Resolve bare names through collect/config for this migrate session. Load-bearing from V8
           on: V8 moves darling_schema_version into collect, and the version stamp below writes it by
           its bare name — without this the post-move stamp would resolve against the default path
           ("$user", public) and fail. Setting a path whose schemas don't exist yet is legal (pre-V8
           they simply resolve to public, exactly as before), so this is safe on every store version
           and independent of any connection-string Search Path. Session-scoped (outside the
           per-migration transactions), so a migration rollback never unsets it. */
        using (var setPath = new NpgsqlCommand("SET search_path = " + PgSchemaGenerator.SearchPath, connection) { CommandTimeout = MigrationCommandTimeoutSeconds })
        {
            await setPath.ExecuteNonQueryAsync(cancellationToken);
        }

        using (var createVersionTable = new NpgsqlCommand(VersionTableSql, connection) { CommandTimeout = MigrationCommandTimeoutSeconds })
        {
            await createVersionTable.ExecuteNonQueryAsync(cancellationToken);
        }

        /* #12180: the set of stamped rung ids, not only its maximum. From V376 on a rung id is a unique id and rungs land in any order, so the
           maximum no longer says which rungs ran. */
        var stamped = new HashSet<int>();
        using (var readVersions = new NpgsqlCommand("SELECT version FROM darling_schema_version", connection) { CommandTimeout = MigrationCommandTimeoutSeconds })
        using (var versionReader = await readVersions.ExecuteReaderAsync(cancellationToken))
        {
            while (await versionReader.ReadAsync(cancellationToken))
            {
                stamped.Add(versionReader.GetInt32(0));
            }
        }

        var currentVersion = stamped.Count == 0 ? 0 : stamped.Max();

        /* #5773, #12180: a store holding a rung id this build's ladder lacks was migrated by a newer build. Warn and carry on: the loop below
           applies only the rungs the store lacks. */
        WarnIfStoreNewerThanBuild(logger, stamped, Scripts);

        observer?.LadderStarted(currentVersion);

        var recordObjects = observer is not null && currentVersion > 0;
        /* The catalog after one rung is the catalog before the next, because the advisory lock keeps every other migrator out, so each rung costs one read, not two. */
        MigrationCatalogSnapshot? carried = null;
        var applied = 0;
        foreach (var migration in ladder)
        {
            if (!IsPending(migration.Version, currentVersion, stamped))
            {
                continue;
            }

            var rungTimeoutSeconds = RungCommandTimeoutSeconds(migration.Version, defaultCommandTimeoutSeconds);
            if (DeclaredRungCommandTimeoutSeconds.ContainsKey(migration.Version))
            {
                /* A declared rung can run for minutes with nothing else logged, and collection waits behind it, so the
                   log says which rung is running and how long it may take. */
                logger?.LogInformation(
                    "Applying migration V{Version} ({Name}). It reads or copies data the store already holds, so on a large " +
                    "store it can run for several minutes, and for at most {Timeout}s. Collection starts when the " +
                    "migrations finish.",
                    migration.Version, migration.Name, rungTimeoutSeconds);
            }

            /* #9415: the rung's own clock, from its transaction to its commit, so the start history says how long each rung took
               (darling_schema_version.applied_at gives only the gap between rungs). A rung that throws is reported as failed. */
            var rungStartedUtc = DateTime.UtcNow;
            var rungClock = System.Diagnostics.Stopwatch.StartNew();
            using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            IReadOnlyList<MigrationObjectChange>? objectChanges = null;
            MigrationCatalogSnapshot? afterObjects = null;

            try
            {
                /* #9438: the catalog before and after the rung, in the rung's own transaction, so the diff is what this rung and nothing else did.
                   Only for a store that already had a version: a ladder from an empty store would list every object as created. Each read is under a
                   savepoint, so a failed read costs the rung's object rows, never the rung. The rung's elapsed time in the start history includes
                   both reads. */
                var before = recordObjects
                    ? carried ?? await MigrationCatalogSnapshot.TryTakeAsync(connection, transaction, logger, MigrationCommandTimeoutSeconds, cancellationToken)
                    : null;
                carried = null;

                try
                {
                    using var apply = new NpgsqlCommand(migration.Sql, connection, transaction) { CommandTimeout = rungTimeoutSeconds };
                    await apply.ExecuteNonQueryAsync(cancellationToken);
                }
                catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.LockNotAvailable)
                {
                    /* #5582: the rung's SET LOCAL lock_timeout fired, so a session holds a lock on a table the rung needs. Roll back first
                       (the aborted transaction cannot run the diagnostic query), say who holds what, then let the failure go on: the
                       store-migrate loop retries the rung, and collection waits behind that loop. */
                    await TryRollbackAsync(transaction);
                    await LogLockHoldersAsync(connection, logger, migration.Version, migration.Name, ex.MessageText, cancellationToken);
                    throw;
                }

                if (before is not null)
                {
                    var after = await MigrationCatalogSnapshot.TryTakeAsync(connection, transaction, logger, MigrationCommandTimeoutSeconds, cancellationToken);
                    objectChanges = after is null ? null : MigrationCatalogSnapshot.Diff(before, after);
                    afterObjects = after;
                }

                using (var stamp = new NpgsqlCommand(
                    "INSERT INTO darling_schema_version (version, name, applied_at) VALUES ($1, $2, $3)", connection, transaction) { CommandTimeout = MigrationCommandTimeoutSeconds })
                {
                    stamp.Parameters.AddWithValue(migration.Version);
                    stamp.Parameters.AddWithValue(migration.Name);
                    /* Naive-UTC storage: Npgsql 6+ rejects Kind=Utc against `timestamp` — see PgCollectorRowWriter. */
                    stamp.Parameters.AddWithValue(DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified));
                    await stamp.ExecuteNonQueryAsync(cancellationToken);
                }

                await transaction.CommitAsync(cancellationToken);
            }
            catch (Exception ex)
            {
                observer?.RungFinished(migration.Version, migration.Name, rungStartedUtc, rungClock.ElapsedMilliseconds,
                    MigrationRungOutcome.Failed, ex.Message);
                throw;
            }

            observer?.RungFinished(migration.Version, migration.Name, rungStartedUtc, rungClock.ElapsedMilliseconds,
                MigrationRungOutcome.Applied, null);
            if (objectChanges is not null)
            {
                observer?.RungObjects(migration.Version, objectChanges);
            }

            carried = afterObjects;

            applied++;
        }

        return applied;
    }

    private static async Task TryRollbackAsync(NpgsqlTransaction transaction)
    {
        try
        {
            await transaction.RollbackAsync(CancellationToken.None);
        }
        catch
        {
            /* The failed statement already aborted the transaction; disposing it ends it either way. */
        }
    }

    /// <summary>The least often the lock-holder list is logged, so a retry loop that fails every minute says it once per this long.</summary>
    internal static readonly TimeSpan LockHolderLogInterval = TimeSpan.FromMinutes(10);

    private static readonly object s_lockHolderLogGate = new();
    private static DateTime s_lastLockHolderLogUtc = DateTime.MinValue;

    /// <summary>True when no lock-holder list was logged in the last <see cref="LockHolderLogInterval"/> as of <paramref name="nowUtc"/>.
    /// Reads the throttle without claiming it.</summary>
    internal static bool IsLockHolderLogDue(DateTime nowUtc)
    {
        lock (s_lockHolderLogGate)
        {
            return s_lastLockHolderLogUtc == DateTime.MinValue || nowUtc - s_lastLockHolderLogUtc >= LockHolderLogInterval;
        }
    }

    /// <summary>Claims the right to log the lock holders at <paramref name="nowUtc"/>: true when none was logged in the last
    /// <see cref="LockHolderLogInterval"/>. Static on purpose, because each retry of the rung is a fresh call.</summary>
    internal static bool TryClaimLockHolderLog(DateTime nowUtc)
    {
        lock (s_lockHolderLogGate)
        {
            if (s_lastLockHolderLogUtc != DateTime.MinValue && nowUtc - s_lastLockHolderLogUtc < LockHolderLogInterval)
            {
                return false;
            }

            s_lastLockHolderLogUtc = nowUtc;
            return true;
        }
    }

    /// <summary>Test seam: forgets the last lock-holder log.</summary>
    internal static void ResetLockHolderLogThrottleForTests()
    {
        lock (s_lockHolderLogGate)
        {
            s_lastLockHolderLogUtc = DateTime.MinValue;
        }
    }

    /// <summary>The most lock-holding sessions one log line names ($1 of <see cref="LockHoldersSql"/>).</summary>
    internal const int LockHolderListCap = 20;

    /// <summary>The server-side limits of the lock-holder lookup, set for its own transaction only (#5582). The rung's
    /// <c>lock_timeout</c> is gone once the rung rolled back, so without these the lookup would wait on whatever it met.</summary>
    internal const string LockHolderLookupLimitsSql = "SET LOCAL statement_timeout = '5s'; SET LOCAL lock_timeout = '2s'";

    /// <summary>The sessions of this database holding a granted lock on a <c>collect</c> table, one row per session
    /// with its tables and modes. Every mode is listed, because a plain SELECT takes <c>AccessShareLock</c>, which
    /// conflicts with the <c>AccessExclusiveLock</c> most schema changes take. The query text comes back only
    /// for an autovacuum worker (first 200 characters).</summary>
    internal const string LockHoldersSql = """
        SELECT a.pid,
               a.backend_type,
               a.application_name,
               a.state,
               a.xact_start,
               concat_ws(': ', a.wait_event_type, a.wait_event) AS wait,
               CASE WHEN a.backend_type = 'autovacuum worker' THEN left(a.query, 200) END AS query,
               string_agg(DISTINCT c.relname || ' (' || l.mode || ')', ', ') AS held
        FROM pg_locks l
        JOIN pg_class c ON c.oid = l.relation
        JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = 'collect'
        JOIN pg_stat_activity a ON a.pid = l.pid
        WHERE l.locktype = 'relation'
          AND l.granted
          AND a.datname = current_database()
          AND a.pid <> pg_backend_pid()
        GROUP BY a.pid, a.backend_type, a.application_name, a.state, a.xact_start, a.wait_event_type, a.wait_event,
                 CASE WHEN a.backend_type = 'autovacuum worker' THEN left(a.query, 200) END
        ORDER BY a.xact_start NULLS LAST, a.pid
        LIMIT $1
        """;

    /// <summary>
    /// #5582: after a rung hit <c>lock_timeout</c>, logs the sessions that hold a lock on a <c>collect</c> table.
    /// At most once per <see cref="LockHolderLogInterval"/>, claimed only after the lookup worked, so a failed
    /// lookup does not mute the next attempt. The lookup runs in its own transaction with server-side limits.
    /// A fault in the diagnostic is swallowed, because the rung's own failure is what the caller reports. A cancel is not.
    /// </summary>
    internal static async Task LogLockHoldersAsync(
        NpgsqlConnection connection, ILogger? logger, int version, string name, string reason, CancellationToken cancellationToken, Func<DateTime>? utcNow = null)
    {
        var nowUtc = (utcNow ?? (() => DateTime.UtcNow))();
        if (logger is null || !IsLockHolderLogDue(nowUtc))
        {
            return;
        }

        List<string> holders;
        try
        {
            holders = new List<string>();
            using var lookup = await connection.BeginTransactionAsync(cancellationToken);
            using (var limits = new NpgsqlCommand(LockHolderLookupLimitsSql, connection, lookup) { CommandTimeout = 30 })
            {
                await limits.ExecuteNonQueryAsync(cancellationToken);
            }

            using var command = new NpgsqlCommand(LockHoldersSql, connection, lookup) { CommandTimeout = 30 };
            command.Parameters.AddWithValue(LockHolderListCap);
            using (var reader = await command.ExecuteReaderAsync(cancellationToken))
            {
                while (await reader.ReadAsync(cancellationToken))
                {
                    var text = reader.IsDBNull(6) ? string.Empty : reader.GetString(6);
                    holders.Add(string.Format(
                        System.Globalization.CultureInfo.InvariantCulture,
                        "pid {0} ({1}), application {2}, state {3}, transaction started {4:u}, waiting on {5}, holding {6}{7}",
                        reader.GetInt32(0),
                        reader.IsDBNull(1) ? "unknown" : reader.GetString(1),
                        reader.IsDBNull(2) || reader.GetString(2).Length == 0 ? "none" : reader.GetString(2),
                        reader.IsDBNull(3) ? "none" : reader.GetString(3),
                        reader.IsDBNull(4) ? (DateTime?)null : reader.GetDateTime(4),
                        reader.IsDBNull(5) || reader.GetString(5).Length == 0 ? "nothing" : reader.GetString(5),
                        reader.GetString(7),
                        text.Length == 0 ? string.Empty : ", query: " + text));
                }
            }

            await lookup.CommitAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException and not OutOfMemoryException)
        {
            logger.LogDebug("The lock-holder lookup for store migration V{Version} failed: {Message}", version, ex.Message);
            return;
        }

        if (!TryClaimLockHolderLog(nowUtc))
        {
            return;
        }

        logger.LogWarning(
            "Store migration V{Version} ({Name}) could not get its table lock in time ({Reason}). Collection waits until it applies. " +
            "Sessions holding a lock on a collect table: {Holders}",
            version, name, reason, holders.Count == 0 ? "none found" : string.Join("; ", holders));
    }

    /// <summary>
    /// Best-effort: make <c>search_path = collect, config, public</c> the database default, so every future
    /// connection (collector writes, MCP host, Viewer, <c>psql</c>/<c>pg_dump</c>, BYO) resolves bare table names
    /// to the V8 schemas. Complements the session <c>SET</c> in <see cref="MigrateAsync"/> and the
    /// <c>Search Path</c> keyword the managed connection strings carry.
    ///
    /// <para>Outside the V8 transaction and swallowing failure: <c>ALTER DATABASE</c> needs the owner
    /// privilege a least-privilege BYO login may lack, and the moves already committed. A failure logs a warning
    /// telling the operator to run the statement as owner. Idempotent. Targets the connection's live database
    /// name, identifier-quoted.</para>
    /// </summary>
    public static async Task TrySetDatabaseSearchPathAsync(
        NpgsqlConnection connection, ILogger? logger = null, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        var databaseName = connection.Database;
        if (string.IsNullOrEmpty(databaseName))
        {
            return;
        }

        var quotedDatabase = "\"" + databaseName.Replace("\"", "\"\"", StringComparison.Ordinal) + "\"";
        try
        {
            using var command = new NpgsqlCommand(
                $"ALTER DATABASE {quotedDatabase} SET search_path = {PgSchemaGenerator.SearchPath}", connection) { CommandTimeout = MigrationCommandTimeoutSeconds };
            await command.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Could not set the database default search_path on {Database} ({Message}). The managed " +
                "connection strings still carry Search Path, but if you point your own tools at this store, " +
                "run this once as the database owner: ALTER DATABASE {Database} SET search_path = {SearchPath};",
                databaseName, ex.Message, databaseName, PgSchemaGenerator.SearchPath);
        }
    }
}
