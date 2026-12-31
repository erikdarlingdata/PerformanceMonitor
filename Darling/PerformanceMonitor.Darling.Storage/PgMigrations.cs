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
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Darling's versioned schema migrations, each applied once in its own transaction and append-only after V1
/// (<see cref="PgSchemaGenerator.GenerateFullSchema"/>). Plain PostgreSQL: <see cref="TimescaleSupport"/> converts at runtime.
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
    /// Command timeout (seconds) per rung and per bookkeeping statement, above Npgsql's default so a data-moving rung is
    /// not cut off (#2894). Rungs in <see cref="DeclaredRungCommandTimeoutSeconds"/> use their own.
    /// <para>It bounds backend SILENCE, not wall clock: Npgsql's socket read timeout restarts on every backend
    /// message, so a rung that emits <c>RAISE NOTICE</c> progress is never cancelled.</para>
    /// </summary>
    internal const int MigrationCommandTimeoutSeconds = 300;

    /// <summary>
    /// V281's command timeout (seconds), #9089. The rung is silent and its time scales with the
    /// <c>collect.query_store_text</c> heap, so the default would fail every retry. Its own <c>lock_timeout</c> still ends
    /// a lock wait inside the default bound.
    /// </summary>
    internal const int V281CommandTimeoutSeconds = 6 * MigrationCommandTimeoutSeconds;

    /// <summary>
    /// V293's command timeout (seconds), #9277, equal to <see cref="V281CommandTimeoutSeconds"/>. Without a hypertable
    /// the index build reads all of <c>collect.attention_events</c> in one statement, lock wait included.
    /// </summary>
    internal const int V293CommandTimeoutSeconds = 6 * MigrationCommandTimeoutSeconds;

    /// <summary>
    /// V298's command timeout (seconds), #9304, equal to <see cref="V281CommandTimeoutSeconds"/>: V281's silent shape
    /// over both dimension tables.
    /// </summary>
    internal const int V298CommandTimeoutSeconds = 6 * MigrationCommandTimeoutSeconds;

    /// <summary>
    /// V348's command timeout (seconds), #11050: V293's case on <c>collect.query_stats</c>.
    /// </summary>
    internal const int V348CommandTimeoutSeconds = 6 * MigrationCommandTimeoutSeconds;

    /// <summary>
    /// Rungs with a longer command timeout, by version: a rung belongs here when it is silent, moves data an earlier rung
    /// stored, and its time follows an unbounded table. <c>MigrationDataMovingRungCensusPins</c> requires every
    /// floor-setting rung to state whether it is here.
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
    /// Wait (seconds) for <see cref="MigrationLockKey"/>, held across EVERY pending rung. Polled, not blocked, because
    /// <c>pg_advisory_lock</c> expiry surfaces as a bare stream read error (#2874).
    /// <para><b>Floor:</b> the larger of every floor-setting rung (a big one over data an earlier rung created) at the
    /// default bound and the longest <see cref="DeclaredRungCommandTimeoutSeconds"/> entry, plus one bound of margin.
    /// <c>MigrationDataMovingRungCensusPins</c> fails the build when the set drifts. Too short ends that instance's
    /// collection loop until restart, so it errs long but finite.</para>
    /// <para><b>On expiry</b> a store already at this build's version applies nothing (a dead peer's lock can outlive it),
    /// and a store below it throws <see cref="TimeoutException"/>.</para>
    /// <para><b>Overruns:</b> a rung that keeps emitting messages is never cancelled (#2894), and one that catches
    /// <c>query_canceled</c> is stamped without its work. The pin test rejects that shape.</para>
    /// </summary>
    private const int MigrationLockWaitTimeoutSeconds = V281CommandTimeoutSeconds + (3 * MigrationCommandTimeoutSeconds);

    /// <summary>Gap (seconds) between <c>pg_try_advisory_lock</c> attempts.</summary>
    private const int MigrationLockPollIntervalSeconds = 1;

    /// <summary>Seconds between "still waiting" log lines, so ordinary contention stays silent.</summary>
    private const int MigrationLockWaitLogIntervalSeconds = 30;

    /// <summary>
    /// Applies every pending migration on an open connection, advisory-locked. Returns the number applied: 0 can also
    /// mean a sibling held the lock the whole wait while the store already carried this version. A store below it throws
    /// <see cref="TimeoutException"/>.
    /// </summary>
    public static Task<int> MigrateAsync(NpgsqlConnection connection, CancellationToken cancellationToken = default)
        => MigrateAsync(connection, logger: null, observer: null, cancellationToken);

    /// <summary>The logger-aware overload without a rung observer.</summary>
    public static Task<int> MigrateAsync(
        NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
        => MigrateAsync(connection, logger, observer: null, cancellationToken);

    /// <summary>
    /// The logger-aware overload. It also best-effort sets the database <c>search_path</c> (V8, needs owner privilege, a
    /// failure is warned via <paramref name="logger"/>, see <see cref="TrySetDatabaseSearchPathAsync"/>).
    /// <para>Each call re-drops an index V322 removed and the foreign keys V326 drops, since those rungs run once and the
    /// viewer reads the index's absence as V322's mark.</para>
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
    /// Polls for <see cref="MigrationLockKey"/>. TRUE: the lock is held. FALSE: the budget expired and the store is
    /// already at <see cref="StorageVersion.SchemaVersion"/>. Expiry below that version throws.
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
    /// The stamped rung ids, empty when the stamp table does not exist. The <c>search_path</c> covers both its schemas
    /// (<c>public</c> before V8, <c>collect</c> after).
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
    /// #12180: the highest rung id under the dense, in-order rule, checkable by <c>MAX(version)</c>. A rung above it can
    /// land in any order, so a check above it must test that the id is stamped.
    /// </summary>
    public const int DenseLadderTop = 375;

    /// <summary>
    /// #12180: whether the applier runs the rung. At or below <see cref="DenseLadderTop"/> a rung runs when it is above the store's highest stamp, as it always did,
    /// so a legacy store with a hole below its highest stamp never re-runs an old rung. Above it a rung runs when the store has no stamp for its id.
    /// </summary>
    internal static bool IsPending(int version, int highestStamped, IReadOnlySet<int> stamped)
        => version <= DenseLadderTop ? version > highestStamped : !stamped.Contains(version);

    /// <summary>
    /// #12180: the highest version reached with every rung below it applied, for fixed-version gates. A missing rung
    /// caps it just below that rung, so a store behind this build never passes a gate wanting the build's top.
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
    /// #5773: the docs section the newer-store warning sends the operator to. It lists, rung by rung, what a
    /// build older than that rung reads differently.
    /// </summary>
    internal const string RollbackReadmeSection = "\"Rolling back to an older build\" in " + DocsSite.DarlingAdmin;

    /// <summary>
    /// #5773, #12180: warns once when the store has a stamped rung this build lacks (a rollback) and returns whether it
    /// did. Rungs are additive, so the build still starts. Checked by id, not maximum, as rungs land in any order.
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
    /// Test seam: <see cref="MigrateLockedAsync"/> over a supplied ladder and bound (#9415). It takes no advisory lock,
    /// so use it only on a store no other migrator reaches.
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
    /// #5582: after a rung hit <c>lock_timeout</c>, logs who holds locks on <c>collect</c> tables, rate limited by
    /// <see cref="LockHolderLogInterval"/> and claimed only after a lookup worked. A fault is swallowed, a cancel is not.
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
    /// Best-effort database-default <c>search_path</c>, so every connection resolves bare table names to the V8 schemas.
    /// Outside the V8 transaction, because <c>ALTER DATABASE</c> needs an owner privilege a BYO login may lack.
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
