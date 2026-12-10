/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// V326 (#10025): drops the foreign key from each payload dimension's stamp table (<see cref="PayloadDimensionSeen"/>) to its
/// dimension table. V298 creates the key and V326 drops it, so a fresh store makes it and removes it in the same ladder, and
/// V298's text stays as it shipped. The stamp table keeps its primary key and its <c>last_seen</c> index.
///
/// <para><b>What the key costs.</b> A foreign key, cascading or not, runs one statement per deleted dimension row that looks
/// the digest up in the stamp table's primary key. Digests are random, and on a large store that index does not stay in
/// memory, so each lookup is a random leaf read, and those reads are most of a dimension GC batch's delete time. The GC
/// already holds the heap position of every stamp it judged, so it deletes the stamps of the rows it deleted by position, in
/// the same statement (<see cref="PayloadDimensions.CursoredDeleteSql"/>), and nothing needs the key.</para>
///
/// <para><b>What holds without it.</b> The dimension GC is the only statement that deletes a dimension row. A stamp can be
/// left with no dimension row by a delete that is not the GC's (an operator's, an older build's after a rollback), and the
/// GC deletes such a stamp once it is behind the cutoff. A dimension row with no stamp is given one by the adopt step, as
/// before.</para>
///
/// <para><b>Short locks, and it gives way.</b> <c>DROP CONSTRAINT</c> takes <c>ACCESS EXCLUSIVE</c> on the stamp table and
/// on the dimension table for an instant, and every reader and writer of either queues behind a drop that waits. So the rung
/// waits at most <see cref="LockTimeoutSeconds"/> for each lock: at that bound it fails with <c>55P03</c>, its transaction
/// rolls back, the sessions it queued go on, and the start's retry runs the rung again. No rows move, and a second run finds
/// no constraint and does nothing.</para>
///
/// <para><b>The service re-asserts the drop on each start.</b> The rung runs once, so a store stamped V326 that holds a key
/// again (an operator who put it back for an older build, then upgraded again) would keep it, the GC would pay for it on
/// every deleted row, and the viewer, which reads the keys' absence as the V326 mark, would read that store as V325.
/// <see cref="PgMigrations.MigrateAsync(NpgsqlConnection, ILogger, CancellationToken)"/> calls <see cref="ReassertAsync"/>
/// after the ladder on every start. It reads the catalog first and takes no lock while the keys are absent.</para>
///
/// <para><b>An older build against this store.</b> A build from V298 to V325 relies on the key to remove the stamp of each
/// dimension row its GC deletes. Without the key those stamps stay, behind the cutoff, and its GC looks each of them up in
/// the dimension again at the start of every pass. <c>docs/darling/admin.md</c> says what to do before rolling back past
/// this rung. A build older than V298 never reads the stamp tables.</para>
/// </summary>
public static class PayloadDimensionSeenForeignKeyDrop
{
    /// <summary>
    /// The store schema version that drops the keys. The one place the number is written: the migration, the schema version
    /// constant and the viewer's version map read it, so renumbering the rung is a change to this line.
    /// </summary>
    public const int Version = 326;

    /// <summary>
    /// How long the rung, and the re-assert, wait for each lock before giving way, in seconds. Every session that wants the
    /// stamp table or the dimension queues behind a waiting drop, so the wait is short and the retry is the start's.
    /// </summary>
    public const int LockTimeoutSeconds = 5;

    /// <summary>The <c>CommandTimeout</c> of the re-assert's catalog read and of its drop. The drop's own waits are bounded by <see cref="LockTimeoutSeconds"/>.</summary>
    private const int ReassertCommandTimeoutSeconds = 30;

    private const string TextSeen = "collect." + PayloadDimensions.QueryTextDimTable + "_seen";
    private const string PlanSeen = "collect." + PayloadDimensions.QueryPlanDimTable + "_seen";
    private const string TextKey = PayloadDimensions.QueryTextDimTable + "_seen_dim_fkey";
    private const string PlanKey = PayloadDimensions.QueryPlanDimTable + "_seen_dim_fkey";

    /// <summary>
    /// The drops alone, one per dimension, the text's first. <c>IF EXISTS</c> twice, so a store with no stamp table or no key does
    /// nothing. The names are <see cref="PayloadDimensionSeen.TableName"/> and <see cref="PayloadDimensionSeen.ForeignKeyName"/>
    /// of each of <see cref="PayloadDimensions.DimTables"/>, written as constants so the viewer's probe can be one.
    /// </summary>
    public const string DropSql =
        "ALTER TABLE IF EXISTS " + TextSeen + " DROP CONSTRAINT IF EXISTS " + TextKey + ";\n"
        + "ALTER TABLE IF EXISTS " + PlanSeen + " DROP CONSTRAINT IF EXISTS " + PlanKey + ";";

    /// <summary>The rung: the lock timeout, then the drops, in the rung's one transaction.</summary>
    public static readonly string MigrationSql = RungSql(LockTimeoutSeconds);

    /// <summary>The rung's text under a given lock timeout.</summary>
    internal static string RungSql(int lockTimeoutSeconds) =>
        "SET LOCAL lock_timeout = '" + lockTimeoutSeconds.ToString(CultureInfo.InvariantCulture) + "s';\n" + DropSql;

    private const string ForeignKeyPresent =
        "EXISTS (SELECT 1 FROM pg_constraint WHERE contype = 'f' AND ("
        + "(conrelid = to_regclass('" + TextSeen + "') AND conname = '" + TextKey + "') OR "
        + "(conrelid = to_regclass('" + PlanSeen + "') AND conname = '" + PlanKey + "')))";

    /// <summary>
    /// Whether a stamp table holds its key. A catalog read that locks neither table, and <c>to_regclass</c> answers NULL for a
    /// table that does not exist, so a store without the stamp tables reads as holding no key.
    /// </summary>
    public const string ForeignKeyPresentSql = "SELECT " + ForeignKeyPresent;

    /// <summary>
    /// The viewer's catalog probe of the rung: both stamp tables exist and neither holds its key. The mark is an absence, so it
    /// needs the stamp tables too: a store older than V298 has neither the tables nor the keys and has not run this rung.
    /// </summary>
    public const string ProbeSentinelSql =
        "to_regclass('" + TextSeen + "') IS NOT NULL AND to_regclass('" + PlanSeen + "') IS NOT NULL AND NOT " + ForeignKeyPresent;

    /// <summary>
    /// Drops the keys when a stamp table holds one, with <see cref="MigrationSql"/>, in its own transaction. Returns true when it
    /// dropped a key and false when none was there or the drop failed. A failure (a lock timeout, an owner-only privilege, a
    /// read-only session) is logged as a warning that carries the statements to run by hand and never fails the start, and the
    /// transaction rolls back, so the connection is clean for the caller.
    /// </summary>
    public static async Task<bool> ReassertAsync(NpgsqlConnection connection, ILogger? logger, CancellationToken cancellationToken = default)
    {
        if (connection is null)
        {
            throw new ArgumentNullException(nameof(connection));
        }

        try
        {
            using (var probe = new NpgsqlCommand(ForeignKeyPresentSql, connection) { CommandTimeout = ReassertCommandTimeoutSeconds })
            {
                if (!(bool)(await probe.ExecuteScalarAsync(cancellationToken))!)
                {
                    return false;
                }
            }

            using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            using (var drop = new NpgsqlCommand(MigrationSql, connection, transaction) { CommandTimeout = ReassertCommandTimeoutSeconds })
            {
                await drop.ExecuteNonQueryAsync(cancellationToken);
            }

            await transaction.CommitAsync(cancellationToken);
            logger?.LogInformation(
                "Dropped the foreign key of a payload dimension stamp table, which this store (V{Version} or later) had again. The service drops it on each start.",
                Version);
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger?.LogWarning(
                "Could not drop the foreign key of a payload dimension stamp table ({Message}). The dimension GC pays for it on every row it deletes and the viewer reads " +
                "a store that holds it as one version behind until it is gone, and the next start tries again. To drop it now, run as the owner of the tables: {Drop}",
                ex.Message, DropSql);
            return false;
        }
    }
}
