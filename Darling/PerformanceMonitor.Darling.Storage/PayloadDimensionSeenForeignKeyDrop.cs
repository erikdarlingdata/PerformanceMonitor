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
/// dimension table. The key costs one random primary-key lookup per deleted dimension row, and the GC already deletes the stamps
/// by heap position in the same statement (<see cref="PayloadDimensions.CursoredDeleteSql"/>).
///
/// <para><c>DROP CONSTRAINT</c> takes <c>ACCESS EXCLUSIVE</c> on both tables, so the rung waits at most <see cref="LockTimeoutSeconds"/>
/// per lock, fails with <c>55P03</c>, rolls back, and the start's retry runs it again.</para>
///
/// <para><see cref="PgMigrations.MigrateAsync(NpgsqlConnection, ILogger, CancellationToken)"/> calls <see cref="ReassertAsync"/> on
/// every start, because the viewer reads the keys' absence as the V326 mark and an operator may have put a key back.</para>
///
/// <para>A build from V298 to V325 relies on the key to remove stamps: see <c>docs/darling/admin.md</c> before rolling back past this rung.</para>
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
    /// The drops alone, one per dimension. <c>IF EXISTS</c> twice, so a store with no stamp table or no key does nothing.
    /// Written as constants so the viewer's probe can be one.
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
    /// Drops the keys when a stamp table holds one, in its own transaction. Returns true when it dropped a key. A failure (lock timeout,
    /// owner-only privilege, read-only session) logs a warning with the statements to run by hand and never fails the start.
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
