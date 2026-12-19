/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The builder of <see cref="PgStatementFingerprintHourly"/> (#12050): a tenant of the hourly store-maintenance tick, built like
/// <see cref="PgIoStatsHourlyBuilder"/>. One transaction per batch of consecutive hours of one server under a per-server advisory lock, a
/// <c>statement_timeout</c> on the build, a per-tick time bound (<see cref="TickBudget"/>: no new build starts after it and the next tick
/// continues from the watermark), and a failed build that is logged and retried by the next tick.
///
/// <para><b>Order and watermark.</b> Hours are built oldest first from <c>first_hour</c>, and <c>built_through</c> (exclusive) moves to the end of
/// the batch in the same transaction as its rows. An hour is closed <see cref="CloseMarginMinutes"/> after its end. The first fill starts at the first
/// whole hour after the server's oldest raw row, no earlier than <see cref="FillDays"/> back.</para>
///
/// <para><b>Why every tick rebuilds the last hours.</b> The fingerprint of a statement comes from the text table, which the hourly text fetch fills after
/// the stats of the same hour (and, for rows older than V367, at the first fetch after the upgrade). The last <see cref="RebuildHours"/> built hours are
/// rebuilt on every tick, in one transaction (commit both or neither), so a text that arrives within that span moves its hour's rows from the NULL
/// fingerprint to the real one. A text that arrives later leaves the hour's rows under NULL, counted as withheld by the read.</para>
/// </summary>
public static class PgStatementFingerprintHourlyBuilder
{
    /// <summary>How far back the first fill reaches: the raw collector's 30 day default retention plus a day.</summary>
    public const int FillDays = 31;

    /// <summary>An hour is closed this long after its end, so the collector's last cycle of the hour has committed.</summary>
    public const int CloseMarginMinutes = 5;

    /// <summary>
    /// The built hours before the watermark that every tick rebuilds. Three, because the text fetch is hourly: a statement first seen at the end of an hour
    /// has its text by the end of the next hour, and the tick after that still has the hour in its span.
    /// </summary>
    public const int RebuildHours = 3;

    /// <summary>No new build starts once a tick has run this long (the next tick continues from the watermark), so the first fill never holds the tick.</summary>
    public static readonly TimeSpan TickBudget = TimeSpan.FromMinutes(2);

    /// <summary>The server-side statement_timeout of each build transaction.</summary>
    public const int BuildStatementTimeoutSeconds = 60;

    private const int CommandTimeoutSeconds = BuildStatementTimeoutSeconds + 30;

    private static readonly string StatementTimeoutSql = $"SET LOCAL statement_timeout = '{BuildStatementTimeoutSeconds}s'";

    /// <summary>The enabled servers: server_id, the oldest raw time, first_hour and built_through of the state row (NULL when none).</summary>
    public const string ServersSql = """
SELECT sv.server_id, (SELECT min(t.collection_time) FROM collect.pg_statement_stats AS t WHERE t.server_id = sv.server_id),
       st.first_hour, st.built_through
FROM collect.servers AS sv
LEFT JOIN collect.pg_statement_fingerprint_hourly_state AS st ON st.server_id = sv.server_id
WHERE sv.is_enabled
ORDER BY sv.server_id;
""";

    /// <summary>One builder per server at a time: `$1` server_id. False means another builder holds the lock.</summary>
    public const string LockSql = "SELECT pg_try_advisory_xact_lock(hashtextextended('pg_statement_fingerprint_hourly:' || $1::integer::text, 0));";

    public const string DeleteHourSql = "DELETE FROM collect.pg_statement_fingerprint_hourly WHERE server_id = $1::integer AND hour_start = $2::timestamp;";

    /// <summary>Moves the watermark: `$1` server_id, `$2` first_hour (kept when the row exists), `$3` built_through.</summary>
    public const string MarkBuiltSql = """
INSERT INTO collect.pg_statement_fingerprint_hourly_state AS s (server_id, first_hour, built_through)
VALUES ($1::integer, $2::timestamp, $3::timestamp)
ON CONFLICT (server_id) DO UPDATE SET built_through = EXCLUDED.built_through;
""";

    /// <summary>Removes the rollup and state rows of servers that are not enabled in one statement (see <see cref="PgIoStatsHourlyBuilder.GcSql"/>).</summary>
    public const string GcSql = """
WITH gone AS (
    DELETE FROM collect.pg_statement_fingerprint_hourly_state WHERE server_id NOT IN (SELECT server_id FROM collect.servers WHERE is_enabled) RETURNING server_id
)
DELETE FROM collect.pg_statement_fingerprint_hourly WHERE server_id IN (SELECT server_id FROM gone);
""";

    /// <summary>The retention prune (`$1` the cutoff, naive UTC): rollup rows older than the raw table's retention.</summary>
    public const string PruneSql = "DELETE FROM collect.pg_statement_fingerprint_hourly WHERE hour_start < date_trunc('hour', $1::timestamp);";

    /// <summary>What one tick did.</summary>
    public readonly record struct TickResult(int Built, int Failed, int Skipped, int Deferred);

    private static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    private static DateTime FloorHour(DateTime value) => new(value.Year, value.Month, value.Day, value.Hour, 0, 0, DateTimeKind.Unspecified);

    /// <summary>
    /// Builds the given consecutive hours of one server, oldest first, in ONE transaction and moves the watermark to the last hour's end (never back
    /// past an hour already built). Returns the rows inserted, or null when the lock was not free.
    /// </summary>
    public static async Task<long?> BuildHoursAsync(
        NpgsqlConnection connection, int serverId, IReadOnlyList<DateTime> hours, DateTime firstHour, DateTime builtThrough, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(hours);
        if (hours.Count == 0)
        {
            return 0;
        }

        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using (var timeout = new NpgsqlCommand(StatementTimeoutSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            await timeout.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var @lock = new NpgsqlCommand(LockSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            @lock.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            if (!(bool)(await @lock.ExecuteScalarAsync(cancellationToken))!)
            {
                await transaction.RollbackAsync(cancellationToken);
                return null;
            }
        }

        long inserted = 0;
        foreach (var hourStart in hours)
        {
            await using (var delete = new NpgsqlCommand(DeleteHourSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
            {
                delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
                delete.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(hourStart) });
                await delete.ExecuteNonQueryAsync(cancellationToken);
            }

            await using var build = new NpgsqlCommand(PgStatementFingerprintHourly.BuildHourSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds };
            build.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            build.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(hourStart) });
            inserted += Convert.ToInt64(await build.ExecuteScalarAsync(cancellationToken));
        }

        var lastEnd = hours[^1].AddHours(1);
        var through = lastEnd > builtThrough ? lastEnd : builtThrough;
        await using (var mark = new NpgsqlCommand(MarkBuiltSql, connection, transaction) { CommandTimeout = CommandTimeoutSeconds })
        {
            mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(firstHour) });
            mark.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(through) });
            await mark.ExecuteNonQueryAsync(cancellationToken);
        }

        await transaction.CommitAsync(cancellationToken);
        return inserted;
    }

    /// <summary>One tick: drop disabled servers' rows, then for each enabled server build the closed hours from the watermark (less <see cref="RebuildHours"/>) in order.</summary>
    public static Task<TickResult> RunTickAsync(NpgsqlDataSource dataSource, DateTime nowUtc, ILogger logger, CancellationToken cancellationToken)
    {
        var clock = Stopwatch.StartNew();
        return RunTickAsync(dataSource, nowUtc, logger, () => clock.Elapsed, cancellationToken);
    }

    /// <summary><see cref="RunTickAsync(NpgsqlDataSource, DateTime, ILogger, CancellationToken)"/> with the elapsed time supplied (a test seam).</summary>
    public static async Task<TickResult> RunTickAsync(
        NpgsqlDataSource dataSource, DateTime nowUtc, ILogger logger, Func<TimeSpan> elapsed, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dataSource);
        ArgumentNullException.ThrowIfNull(logger);
        ArgumentNullException.ThrowIfNull(elapsed);

        int built = 0, failed = 0, skipped = 0, deferred = 0;
        var ceiling = FloorHour(nowUtc.AddMinutes(-CloseMarginMinutes));

        await using var connection = await dataSource.OpenConnectionAsync(StoreSessionNames.PgFingerprintHourly, cancellationToken);
        await using (var gc = new NpgsqlCommand(GcSql, connection) { CommandTimeout = CommandTimeoutSeconds })
        {
            await gc.ExecuteNonQueryAsync(cancellationToken);
        }

        var servers = new List<(int ServerId, DateTime? OldestRaw, DateTime? FirstHour, DateTime? BuiltThrough)>();
        await using (var list = new NpgsqlCommand(ServersSql, connection) { CommandTimeout = CommandTimeoutSeconds })
        await using (var reader = await list.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                servers.Add((reader.GetInt32(0),
                    reader.IsDBNull(1) ? null : reader.GetDateTime(1),
                    reader.IsDBNull(2) ? null : reader.GetDateTime(2),
                    reader.IsDBNull(3) ? null : reader.GetDateTime(3)));
            }
        }

        foreach (var (serverId, oldestRaw, firstHourState, builtThroughState) in servers)
        {
            if (oldestRaw is null)
            {
                continue;
            }

            DateTime firstHour, from, rebuildEnd;
            var through = builtThroughState ?? DateTime.MinValue;
            if (firstHourState is null || builtThroughState is null)
            {
                /* First fill: from the hour of the oldest raw row, no earlier than FillDays back. Unlike the I/O rollup there is no seed, so the first
                   hour needs no earlier row and is built whole. */
                var floor = FloorHour(nowUtc.AddDays(-FillDays));
                var start = FloorHour(oldestRaw.Value);
                firstHour = start > floor ? start : floor;
                from = firstHour;
                rebuildEnd = from;
            }
            else
            {
                firstHour = firstHourState.Value;
                from = builtThroughState.Value.AddHours(-RebuildHours);
                if (from < firstHour)
                {
                    from = firstHour;
                }

                rebuildEnd = builtThroughState.Value < ceiling ? builtThroughState.Value : ceiling;
            }

            for (var hour = from; hour < ceiling;)
            {
                var batchEnd = hour < rebuildEnd ? rebuildEnd : hour.AddHours(1);
                var batch = new List<DateTime>();
                for (var h = hour; h < batchEnd; h = h.AddHours(1))
                {
                    batch.Add(h);
                }

                if (elapsed() >= TickBudget)
                {
                    deferred += batch.Count;
                    hour = batchEnd;
                    continue;
                }

                try
                {
                    if (await BuildHoursAsync(connection, serverId, batch, firstHour, through, cancellationToken) is null)
                    {
                        skipped++;
                        break;
                    }

                    built += batch.Count;
                    through = batchEnd > through ? batchEnd : through;
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    failed++;
                    logger.LogWarning(ex, "PostgreSQL statement fingerprint hourly rollup: building server {ServerId} hour {Hour:yyyy-MM-dd HH:mm} failed and is retried next tick: {Message}",
                        serverId, hour, ex.Message);
                    break;
                }

                hour = batchEnd;
            }
        }

        logger.LogInformation("PostgreSQL statement fingerprint hourly rollup: built {Built} hour(s), failed {Failed}, skipped {Skipped}, deferred {Deferred}", built, failed, skipped, deferred);
        return new TickResult(built, failed, skipped, deferred);
    }
}
