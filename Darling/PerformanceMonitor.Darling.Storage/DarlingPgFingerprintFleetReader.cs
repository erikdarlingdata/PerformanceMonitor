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
using System.Linq;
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
    private const string CandidatesSql = PgStatementFingerprintHourly.SlowerDatabaseCandidatesSql;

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

        var rows = await ReadRowsAsync(connection, transaction, fingerprint, from, to, cancellationToken);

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

    /// <summary>One fingerprint's entries, heaviest first. The one read the fleet tool and <see cref="ReadSlowerDatabasesAsync"/> both make, so the signal is the same in both.</summary>
    private static async Task<List<PgFingerprintFleetRow>> ReadRowsAsync(
        NpgsqlConnection connection, NpgsqlTransaction transaction, string fingerprint, DateTime from, DateTime to, CancellationToken cancellationToken)
    {
        var rows = new List<PgFingerprintFleetRow>();
        await using var command = new NpgsqlCommand(FingerprintRowsSql, connection, transaction) { CommandTimeout = StorageCommandDeadlines.McpReadSeconds };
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

        return rows;
    }

    /// <summary>
    /// One database of one server that runs a statement much slower than the other databases of the fleet do (#12050): the entry
    /// <see cref="PgFingerprintSignal"/> flags on <c>get_query_fleet_summary</c>'s PostgreSQL arm.
    /// </summary>
    public sealed record PgSlowerDatabase(
        string Fingerprint, long? DatabaseId, string? DatabaseName, long Calls, double MeanExecTimeMs, double MedianMeanExecTimeMs,
        double SlowerThanMedianX, int ComparedEntries);

    /// <summary>The most fingerprints <see cref="ReadSlowerDatabasesAsync"/> compares for one server. unmeasured: chosen, the heaviest by execution time.</summary>
    public const int MaxSlowerDatabaseFingerprints = 100;

    /// <summary>
    /// The databases of one server that the fleet read flags as slower than the median for a statement, worst ratio first (#12050). For each of the
    /// server's heaviest fingerprints (<see cref="MaxSlowerDatabaseFingerprints"/>, with a database of the server at
    /// <see cref="PgFingerprintSignal.MinCalls"/> calls or more) it takes the same entries <see cref="ReadAsync"/> returns, across every server,
    /// and applies <see cref="PgFingerprintSignal.Evaluate"/> to them, so the answer and the tool's <c>slower_than_median_x</c> agree.
    /// A server with no built rollup hour has no candidates and reads nothing.
    /// </summary>
    public static async Task<IReadOnlyList<PgSlowerDatabase>> ReadSlowerDatabasesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var from = new DateTime(start.Year, start.Month, start.Day, start.Hour, 0, 0, DateTimeKind.Unspecified);
        var to = DateTime.SpecifyKind(end, DateTimeKind.Unspecified);

        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken);

        var candidates = new List<(string Fingerprint, string ServerName)>();
        await using (var command = new NpgsqlCommand(CandidatesSql, connection, transaction) { CommandTimeout = StorageCommandDeadlines.McpReadSeconds })
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = from });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = to });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (long)PgFingerprintSignal.MinCalls });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = MaxSlowerDatabaseFingerprints });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                if (!reader.IsDBNull(1))
                {
                    candidates.Add((reader.GetString(0), reader.GetString(1)));
                }
            }
        }

        var slower = new List<PgSlowerDatabase>();
        foreach (var (fingerprint, serverName) in candidates)
        {
            var rows = await ReadRowsAsync(connection, transaction, fingerprint, from, to, cancellationToken);
            var signal = PgFingerprintSignal.Evaluate(rows.Select(r => (r.Calls, r.TotalExecTimeMs)).ToList());
            for (var i = 0; i < rows.Count; i++)
            {
                if (signal.SlowerThanMedianX[i] is not double ratio || signal.MedianMeanMs is not double median
                    || !string.Equals(rows[i].ServerName, serverName, StringComparison.Ordinal))
                {
                    continue;
                }

                slower.Add(new PgSlowerDatabase(
                    fingerprint, rows[i].DatabaseId, rows[i].DatabaseName, rows[i].Calls, (double)rows[i].TotalExecTimeMs / rows[i].Calls, median, ratio,
                    signal.ComparedEntries));
            }
        }

        return slower
            .OrderByDescending(d => d.SlowerThanMedianX)
            .ThenBy(d => d.Fingerprint, StringComparer.Ordinal)
            .ThenBy(d => d.DatabaseName, StringComparer.Ordinal)
            .ToList();
    }
}
