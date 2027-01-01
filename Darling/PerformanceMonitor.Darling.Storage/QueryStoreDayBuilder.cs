/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// Plans, builds and records the days of one daily Query Store table: <see cref="QueryStoreHashDaily"/> and
/// <see cref="QueryStoreComparisonDaily"/> each hold one, made from their own statements, which take the same parameters in the same order.
/// </summary>
public sealed class QueryStoreDayBuilder(
    string planSql, int maxBuildsPerTick, string dayLockSql, string hoursInDaySql, string buildDaySql, string clearFailureSql, string recordFailureSql)
{
    /// <summary>The hours a UTC day has, all of which must be in the hours table before the day is built or read.</summary>
    public const int HoursPerDay = 24;

    /// <summary>One planned day build: <paramref name="Failures"/> its consecutive failed builds, <paramref name="Extended"/> true when the last was a statement timeout.</summary>
    public readonly record struct Build(DateTime Day, int Failures, bool Extended);

    /// <summary>What a day build did: the day rows written, the ledger rows written (one per server whose fingerprint changed), the day rows
    /// removed, the ledger rows removed (a server with a stale pair now) and the servers left alone (rows and ledger row untouched).</summary>
    public readonly record struct DayBuilt(long Rows, long Servers, long RowsRemoved, long ServersRemoved, long ServersUnchanged);

    private static DateTime Unspecified(DateTime value) => DateTime.SpecifyKind(value, DateTimeKind.Unspecified);

    /// <summary>Whole days since 1970-01-01 of <paramref name="day"/>: the day lock's second key.</summary>
    public static int DayNumber(DateTime day) =>
        checked((int)((DateTime.SpecifyKind(day, DateTimeKind.Utc) - DateTime.UnixEpoch).Ticks / TimeSpan.TicksPerDay));

    /// <summary>The days to build, newest first, at most the table's builds per tick.</summary>
    public async Task<IReadOnlyList<Build>> PlanAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken, DateTime? storeNow = null)
    {
        ArgumentNullException.ThrowIfNull(connection);

        var builds = new List<Build>();
        await using var command = new NpgsqlCommand(planSql, connection) { CommandTimeout = QueryStoreComposeStamp.BuildStatementTimeoutSeconds + 30 };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = maxBuildsPerTick });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = storeNow is { } at ? Unspecified(at) : DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = QueryStoreComposeStamp.StatementTimeoutSqlState });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            builds.Add(new Build(reader.GetDateTime(0), reader.GetInt32(1), reader.GetBoolean(2)));
        }

        return builds;
    }

    /// <summary>
    /// Builds one day in one transaction: lock the day, check its 24 hours are in the hours table, replace the rows of servers whose
    /// fingerprint changed with the build statement, clear the failure record, commit. Returns null when an hour is missing.
    /// <paramref name="statementTimeoutSeconds"/> is the transaction's <c>statement_timeout</c>.
    /// </summary>
    public async Task<DayBuilt?> BuildDayAsync(
        NpgsqlConnection connection, DateTime day, DateTime nowUtc, CancellationToken cancellationToken,
        int statementTimeoutSeconds = QueryStoreComposeStamp.BuildStatementTimeoutSeconds, Func<Task>? beforeCommit = null)
    {
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentOutOfRangeException.ThrowIfLessThan(statementTimeoutSeconds, 1);

        var dayValue = Unspecified(day);
        var commandTimeout = Math.Max(QueryStoreComposeStamp.BuildStatementTimeoutSeconds + 30, statementTimeoutSeconds + 30);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        NpgsqlCommand NewCommand(string sql) => new(sql, connection, transaction) { CommandTimeout = commandTimeout };

        await using (var timeout = NewCommand(QueryStoreComposeStamp.StatementTimeoutSql(statementTimeoutSeconds)))
        {
            await timeout.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var advisory = NewCommand(dayLockSql))
        {
            advisory.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = DayNumber(dayValue) });
            await advisory.ExecuteNonQueryAsync(cancellationToken);
        }

        await using (var hours = NewCommand(hoursInDaySql))
        {
            hours.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = dayValue });
            if (Convert.ToInt64(await hours.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture) != HoursPerDay)
            {
                await transaction.RollbackAsync(cancellationToken);
                return null;
            }
        }

        DayBuilt built;
        await using (var build = NewCommand(buildDaySql))
        {
            build.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = dayValue });
            build.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(nowUtc) });
            await using var reader = await build.ExecuteReaderAsync(cancellationToken);
            await reader.ReadAsync(cancellationToken);
            built = new DayBuilt(reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2), reader.GetInt64(3), reader.GetInt64(4));
        }

        await using (var clear = NewCommand(clearFailureSql))
        {
            clear.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = dayValue });
            await clear.ExecuteNonQueryAsync(cancellationToken);
        }

        /* Test seam: runs with the build's rows written and nothing committed. */
        if (beforeCommit is not null)
        {
            await beforeCommit();
        }

        await transaction.CommitAsync(cancellationToken);
        return built;
    }

    /// <summary>Records a failed day build on <paramref name="connection"/>, outside any transaction.</summary>
    public async Task<QueryStoreComposeStamp.FailureOutcome> RecordFailureAsync(
        NpgsqlConnection connection, DateTime day, string? sqlState, string reason, int timeoutSeconds, DateTime? storeNow, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(connection);

        await using var command = new NpgsqlCommand(recordFailureSql, connection) { CommandTimeout = QueryStoreComposeStamp.BuildStatementTimeoutSeconds + 30 };
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = Unspecified(day) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)sqlState ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = reason ?? string.Empty });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = timeoutSeconds });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = storeNow is { } at ? Unspecified(at) : DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = QueryStoreComposeStamp.ComposeFailuresBeforeBackoff });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = QueryStoreComposeStamp.ExtendedBuildStatementTimeoutSeconds });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Interval, Value = QueryStoreComposeStamp.BackoffInterval });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = QueryStoreComposeStamp.StatementTimeoutSqlState });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        await reader.ReadAsync(cancellationToken);
        return new QueryStoreComposeStamp.FailureOutcome(reader.GetInt32(0), reader.GetDateTime(1), reader.GetBoolean(2));
    }
}
