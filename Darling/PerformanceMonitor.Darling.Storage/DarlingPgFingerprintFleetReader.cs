/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Data;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// The PostgreSQL arm of <c>get_query_fleet_summary</c> (#12050): where one statement fingerprint runs across databases and servers, from
/// <see cref="PgStatementFingerprintHourly"/> plus the raw rows of the hours it has not built.
///
/// <para>The fingerprint is a 32 character lowercase hex md5 (<see cref="PgStatementFingerprint"/>). A SQL Server <c>query_hash</c> is <c>0x</c> and 16
/// hex digits, so <see cref="IsFingerprint"/> cannot take one for the other.</para>
///
/// <para>The window starts at the hour that holds <c>start</c>: the rollup keeps whole hours, so the first partial hour is read whole. Statements with
/// no fingerprint (withheld by the sensitive filter, or whose text the hourly fetch has not stored yet) are never rows. They are totalled apart and returned
/// as <see cref="PgFingerprintFleetResult.WithheldCalls"/> and <see cref="PgFingerprintFleetResult.WithheldTotalExecTimeMs"/>.</para>
/// </summary>
public static class DarlingPgFingerprintFleetReader
{
    private static readonly Regex FingerprintShape = new("^[0-9a-f]{32}$", RegexOptions.CultureInvariant | RegexOptions.Compiled);

    /* The two statements this read runs, named here as well so the reader type holds its own SQL: the census over the DarlingPg*Reader types
       (DarlingPgReadSqlParsesLiveTests) PREPAREs every query a reader declares against a real store, and a reader with none fails it. */
    private const string FingerprintRowsSql = PgStatementFingerprintHourly.FingerprintRowsSql;
    private const string WithheldSql = PgStatementFingerprintHourly.WithheldSql;

    /// <summary>True when <paramref name="value"/> has the shape of a statement fingerprint (32 lowercase hex digits).</summary>
    public static bool IsFingerprint(string value) => FingerprintShape.IsMatch(value);

    /// <summary>One server and database that ran the statement in the window.</summary>
    public sealed record PgFingerprintFleetRow(
        string ServerName, string? DisplayName, long? DatabaseId, string? DatabaseName, long Calls, long TotalExecTimeMs, DateTime FirstHour, DateTime LastHour);

    /// <summary>The rows (heaviest first), the window's activity with no fingerprint, and the oldest hour the rollup starts at (NULL when it has built nothing).</summary>
    public sealed record PgFingerprintFleetResult(
        IReadOnlyList<PgFingerprintFleetRow> Rows, long WithheldCalls, long WithheldTotalExecTimeMs, DateTime? RollupFirstHour);

    /// <summary>Reads one fingerprint over [start rounded down to the hour, <paramref name="end"/>] (naive UTC) on one snapshot.</summary>
    public static async Task<PgFingerprintFleetResult> ReadAsync(
        NpgsqlDataSource postgres, string fingerprint, DateTime start, DateTime end, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var from = new DateTime(start.Year, start.Month, start.Day, start.Hour, 0, 0, DateTimeKind.Unspecified);
        var to = DateTime.SpecifyKind(end, DateTimeKind.Unspecified);

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);

        var rows = new List<PgFingerprintFleetRow>();
        await using (var command = new NpgsqlCommand(FingerprintRowsSql, connection, transaction) { CommandTimeout = StorageCommandDeadlines.McpReadSeconds })
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = from });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = to });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = fingerprint });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                rows.Add(new PgFingerprintFleetRow(
                    reader.GetString(0),
                    reader.IsDBNull(1) ? null : reader.GetString(1),
                    reader.IsDBNull(2) ? null : reader.GetInt64(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3),
                    reader.GetInt64(4),
                    reader.GetInt64(5),
                    reader.GetDateTime(6),
                    reader.GetDateTime(7)));
            }
        }

        long withheldCalls = 0, withheldMs = 0;
        await using (var command = new NpgsqlCommand(WithheldSql, connection, transaction) { CommandTimeout = StorageCommandDeadlines.McpReadSeconds })
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = from });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = to });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                withheldCalls = reader.GetInt64(0);
                withheldMs = reader.GetInt64(1);
            }
        }

        DateTime? firstHour;
        await using (var command = new NpgsqlCommand(PgStatementFingerprintHourly.FirstHourSql, connection, transaction) { CommandTimeout = StorageCommandDeadlines.McpReadSeconds })
        {
            var value = await command.ExecuteScalarAsync(cancellationToken);
            firstHour = value is DateTime d ? d : null;
        }

        return new PgFingerprintFleetResult(rows, withheldCalls, withheldMs, firstHour);
    }
}
