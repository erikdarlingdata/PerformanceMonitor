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
/// <see cref="PgStatementFingerprintHourly"/> plus the raw rows of the recent hours it has not built. A server whose older hours are not built yet is
/// read for its built hours and its raw tail only, and counted in <see cref="PgFingerprintFleetResult.UnbuiltServers"/> (#12050).
///
/// <para>The fingerprint is a lowercase UUID string (the first 16 bytes of a sha256) (<see cref="PgStatementFingerprint"/>). A SQL Server <c>query_hash</c> is <c>0x</c> and 16
/// hex digits, so <see cref="IsFingerprint"/> cannot take one for the other.</para>
///
/// <para>The window starts at the hour that holds <c>start</c>: the rollup keeps whole hours, so the first partial hour is read whole. Statements with
/// no fingerprint (withheld by the sensitive filter, or whose text the hourly fetch has not stored yet) are never rows. They are totalled apart and returned
/// as <see cref="PgFingerprintFleetResult.WithheldCalls"/> and <see cref="PgFingerprintFleetResult.WithheldTotalExecTimeMs"/>.</para>
/// </summary>
public static class DarlingPgFingerprintFleetReader
{
    private static readonly Regex FingerprintShape = new("^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", RegexOptions.CultureInvariant | RegexOptions.Compiled);

    /* The two statements this read runs, named here as well so the reader type holds its own SQL: the census over the DarlingPg*Reader types
       (DarlingPgReadSqlParsesLiveTests) PREPAREs every query a reader declares against a real store, and a reader with none fails it. */
    private const string FingerprintRowsSql = PgStatementFingerprintHourly.FingerprintRowsSql;
    private const string WithheldSql = PgStatementFingerprintHourly.WithheldSql;
    private static readonly string SlowerDatabaseFleetRowsSql = PgStatementFingerprintHourly.SlowerDatabaseFleetRowsSql;
    private static readonly string UnbuiltServersSql = PgStatementFingerprintHourly.UnbuiltServersSql;

    /// <summary>True when <paramref name="value"/> has the shape of a statement fingerprint (a lowercase UUID string).</summary>
    public static bool IsFingerprint(string value) => FingerprintShape.IsMatch(value);

    /// <summary>One server and database that ran the statement in the window.</summary>
    public sealed record PgFingerprintFleetRow(
        string ServerName, string? DisplayName, long? DatabaseId, string? DatabaseName, long Calls, long TotalExecTimeMs, DateTime FirstHour, DateTime LastHour);

    /// <summary>
    /// The rows (heaviest first), the window's activity with no fingerprint, the oldest hour the rollup starts at (NULL when it has built nothing),
    /// and how many servers the rollup does not cover for the window yet (#12050): the hours of theirs that are not built and are older than the raw tail
    /// are left out of the rows, so the count is what the answer left out.
    /// </summary>
    public sealed record PgFingerprintFleetResult(
        IReadOnlyList<PgFingerprintFleetRow> Rows, long WithheldCalls, long WithheldTotalExecTimeMs, DateTime? RollupFirstHour, int UnbuiltServers = 0);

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

        long unbuilt;
        await using (var command = new NpgsqlCommand(UnbuiltServersSql, connection, transaction) { CommandTimeout = StorageCommandDeadlines.McpReadSeconds })
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = from });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = to });
            unbuilt = Convert.ToInt64(await command.ExecuteScalarAsync(cancellationToken), System.Globalization.CultureInfo.InvariantCulture);
        }

        return new PgFingerprintFleetResult(rows, withheldCalls, withheldMs, firstHour, (int)unbuilt);
    }

    /// <summary>One fingerprint's entries, heaviest first. The one read the fleet tool makes.</summary>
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
    /// <see cref="PgFingerprintSignal"/> flags on <c>get_query_fleet_summary</c>'s PostgreSQL arm. <c>ServerFirstHour</c> (#12213) is the earliest hour the read
    /// holds a row of the server's compared statements in, the same value on every database returned: the read leaves out the server's unbuilt rollup hours
    /// and a server that began collecting mid-window has no rows before then, so the calls and means cover that hour to the window's end, not the whole window.
    /// </summary>
    public sealed record PgSlowerDatabase(
        string Fingerprint, long? DatabaseId, string? DatabaseName, long Calls, double MeanExecTimeMs, double MedianMeanExecTimeMs,
        double SlowerThanMedianX, int ComparedEntries, DateTime ServerFirstHour);

    /// <summary>The most fingerprints <see cref="ReadSlowerDatabasesAsync"/> compares for one server. unmeasured: chosen, the heaviest by execution time.</summary>
    public const int MaxSlowerDatabaseFingerprints = 100;

    /// <summary>
    /// The databases of one server that the fleet read flags as slower than the median for a statement, worst ratio first (#12050). For each of the
    /// server's heaviest fingerprints (<see cref="MaxSlowerDatabaseFingerprints"/>, with a database of the server at
    /// <see cref="PgFingerprintSignal.MinCalls"/> calls or more, transaction control and session housekeeping left out) it takes the same entries
    /// <see cref="ReadAsync"/> returns, across every server, and applies <see cref="PgFingerprintSignal.Evaluate"/> to them, so the answer and the
    /// tool's <c>slower_than_median_x</c> agree. The candidates and every entry come from ONE statement
    /// (<see cref="PgStatementFingerprintHourly.SlowerDatabaseFleetRowsSql"/>), so a pass over many servers costs one read each, not up to 101.
    /// A server with no built rollup hour is read from its raw tail only, as the fleet tool reads it.
    /// </summary>
    public static async Task<IReadOnlyList<PgSlowerDatabase>> ReadSlowerDatabasesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var from = new DateTime(start.Year, start.Month, start.Day, start.Hour, 0, 0, DateTimeKind.Unspecified);
        var to = DateTime.SpecifyKind(end, DateTimeKind.Unspecified);

        var entries = new Dictionary<string, List<(bool IsTarget, PgFingerprintFleetRow Row)>>(StringComparer.Ordinal);
        DateTime? serverFirstHour = null;
        await using var connection = await postgres.OpenConnectionAsync(cancellationToken);
        await using (var command = new NpgsqlCommand(SlowerDatabaseFleetRowsSql, connection) { CommandTimeout = StorageCommandDeadlines.McpReadSeconds })
        {
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = from });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Timestamp, Value = to });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = serverId });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Bigint, Value = (long)PgFingerprintSignal.MinCalls });
            command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Integer, Value = MaxSlowerDatabaseFingerprints });
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var fingerprint = reader.GetString(0);
                if (!entries.TryGetValue(fingerprint, out var list))
                {
                    entries[fingerprint] = list = [];
                }

                var isTarget = reader.GetBoolean(1);
                var entry = new PgFingerprintFleetRow(
                    reader.GetString(2),
                    reader.IsDBNull(3) ? null : reader.GetString(3),
                    reader.IsDBNull(4) ? null : reader.GetInt64(4),
                    reader.IsDBNull(5) ? null : reader.GetString(5),
                    reader.GetInt64(6),
                    reader.GetInt64(7),
                    reader.GetDateTime(8),
                    reader.GetDateTime(9));
                list.Add((isTarget, entry));

                /* #12213: the earliest hour any of the server's compared statements has a row in, flagged or not. */
                if (isTarget && (serverFirstHour is null || entry.FirstHour < serverFirstHour))
                {
                    serverFirstHour = entry.FirstHour;
                }
            }
        }

        var slower = new List<PgSlowerDatabase>();
        foreach (var (fingerprint, list) in entries)
        {
            var signal = PgFingerprintSignal.Evaluate(list.Select(e => (e.Row.Calls, e.Row.TotalExecTimeMs)).ToList());
            for (var i = 0; i < list.Count; i++)
            {
                var row = list[i].Row;
                if (signal.SlowerThanMedianX[i] is not double ratio || signal.MedianMeanMs is not double median || !list[i].IsTarget)
                {
                    continue;
                }

                slower.Add(new PgSlowerDatabase(
                    fingerprint, row.DatabaseId, row.DatabaseName, row.Calls, (double)row.TotalExecTimeMs / row.Calls, median, ratio, signal.ComparedEntries,
                    serverFirstHour ?? from));
            }
        }

        return slower
            .OrderByDescending(d => d.SlowerThanMedianX)
            .ThenBy(d => d.Fingerprint, StringComparer.Ordinal)
            .ThenBy(d => d.DatabaseName, StringComparer.Ordinal)
            .ToList();
    }
}
