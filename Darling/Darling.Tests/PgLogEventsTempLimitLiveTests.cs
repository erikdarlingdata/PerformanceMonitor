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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10110: the PostgreSQL log events read over a wide window must not hold the window's message, detail and context text. A statement that dedupes the window with
/// <c>DISTINCT ON</c> over the wide rows and counts them with <c>COUNT(*) OVER ()</c> sorts and holds every sighting's text before the newest page can be taken, so
/// a busy server's window passes the store's <c>temp_file_limit</c> and the read fails with 53400. The read dedupes and counts keys only (the hash and the two
/// times), takes the newest page of keys, and reads the wide text for the page's rows alone.
/// <para>The settings the read depends on, each pair covered here: window under the page limit and over it, family filter on and off, minimum severity on and off,
/// and <c>temp_file_limit</c> lowered and unset. The seed is 2,000 events seen twice each, with incompressible message, detail and context text, so the window's
/// rows stay inline in the heap and are several times the session's <c>work_mem</c> while the newest 500 rows fit in it. Skips without <c>DARLING_TEST_PG</c>,
/// like its siblings.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class PgLogEventsTempLimitLiveTests
{
    private const string ServerName = "darling-pg-log-events-temp-limit-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live PostgreSQL log events temp-limit test.";
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private const int Events = 2000;
    private const int EventSpacingSeconds = 2;
    private const int Limit = 500;
    private const int WindowTotalColumn = 12;

    /* The statement as it read before the keys-only dedupe, kept as the oracle: DISTINCT ON over the wide rows, then COUNT(*) OVER () beside the page. */
    private static readonly string DevStatement = $$"""
        WITH distinct_events AS (
            SELECT DISTINCT ON (e.raw_line_hash)
                e.occurred_at, e.family, e.severity, e.sqlstate, e.database_name, e.user_name, e.application_name, e.pid, e.message, e.detail, e.context,
                e.statement_fingerprint, e.raw_line_hash,
                COUNT(*) OVER (PARTITION BY e.raw_line_hash)::int AS times_seen,
                e.relation_name, e.bytes, e.duration_ms, e.pages_removed, e.pages_remaining, e.tuples_removed, e.tuples_remaining,
                e.buffer_hits, e.buffer_misses, e.buffer_dirtied, e.wal_records, e.wal_bytes, e.is_analyze
            FROM pg_log_events AS e
            WHERE e.server_id = $1
            AND   e.occurred_at > $2
            AND   e.occurred_at <= $3
            AND   e.collection_time >= $2
            AND   e.raw_line_hash IS NOT NULL
            AND   ($4::text IS NULL OR e.family = $4)
            AND   {{DarlingPgLogEventReader.SeverityRankSql}} >= $5
            ORDER BY e.raw_line_hash, e.collection_time
        )
        SELECT
            d.occurred_at, d.family, d.severity, d.sqlstate, d.database_name, d.user_name, d.application_name, d.pid, d.message, d.detail, d.context,
            d.times_seen,
            COUNT(*) OVER ()::int AS window_total,
            d.relation_name, d.bytes, d.duration_ms, d.pages_removed, d.pages_remaining, d.tuples_removed, d.tuples_remaining,
            d.buffer_hits, d.buffer_misses, d.buffer_dirtied, d.wal_records, d.wal_bytes, d.is_analyze
        FROM distinct_events AS d
        ORDER BY d.occurred_at DESC
        LIMIT $6
        """;

    /// <summary>One value pair of the settings the read takes.</summary>
    private sealed record Setting(string Label, DateTime Start, DateTime End, string? Family, int MinRank);

    private static IEnumerable<Setting> Settings(DateTime end)
    {
        /* Event e (1..2000) occurred at end - e * 2 s. The narrow window holds events 1..100, the wide one all 2,000. */
        var windows = new (string Name, DateTime Start)[]
        {
            ("under the limit", end.AddSeconds(-(100 * EventSpacingSeconds + 1))),
            ("over the limit", end.AddHours(-2)),
        };
        foreach (var (name, start) in windows)
        {
            foreach (var family in new string?[] { null, "error" })
            {
                foreach (var minRank in new[] { 0, 4 })
                {
                    yield return new Setting(
                        $"window {name}, family {(family is null ? "off" : "on")}, minimum severity {(minRank == 0 ? "off" : "on")}", start, end, family, minRank);
                }
            }
        }
    }

    /* Event e has family 'error' when odd and 'checkpoint' when even, severity WARNING when divisible by 3 and ERROR otherwise, and is seen twice: the first
       sighting one second after it occurred, the second two seconds after. Each sighting carries its own text, so the first sighting's is the row's. */
    private static async Task SeedAsync(NpgsqlConnection connection, DateTime end, CancellationToken ct) =>
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, message, detail, context, raw_line_hash)
SELECT $1::bigint + e * 10 + k,
       $4::timestamp - e * INTERVAL '2 seconds' + k * INTERVAL '1 second',
       $2::int, $3::text,
       $4::timestamp - e * INTERVAL '2 seconds',
       CASE WHEN e % 2 = 1 THEN 'error' ELSE 'checkpoint' END,
       CASE WHEN e % 3 = 0 THEN 'WARNING' ELSE 'ERROR' END,
       'message ' || (SELECT string_agg(md5(random()::text || g::text || e::text || k::text), '') FROM generate_series(1, 12) AS g),
       'detail ' || (SELECT string_agg(md5(random()::text || g::text || e::text || k::text), '') FROM generate_series(1, 12) AS g),
       'context ' || (SELECT string_agg(md5(random()::text || g::text || e::text || k::text), '') FROM generate_series(1, 12) AS g),
       'pg-log-temp-limit-' || e
FROM generate_series(1, $5::int) AS e, generate_series(1, 2) AS k",
            CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(end), Events);

    private static async Task OpenAndSeedAsync(string cs, DateTime end, CancellationToken ct)
    {
        using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
        await SeedAsync(connection, end, ct);
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_log_events WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }

    private static void AddParameters(NpgsqlCommand command, Setting setting)
    {
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = ServerId });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DarlingMcpTestData.Naive(setting.Start) });
        command.Parameters.Add(new NpgsqlParameter<DateTime> { TypedValue = DarlingMcpTestData.Naive(setting.End) });
        command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = (object?)setting.Family ?? DBNull.Value });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = setting.MinRank });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = Limit });

        /* #12817: the current statement takes four exact-match filters; the statement it is compared with takes none. */
        if (command.CommandText.Contains("$10::text", StringComparison.Ordinal))
        {
            for (var i = 0; i < 5; i++) command.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Text, Value = DBNull.Value });
        }
    }

    /// <summary>Every column of every row, in the order the statement returned them.</summary>
    private static async Task<List<object?[]>> RunAsync(string cs, string sql, Setting setting, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand(sql, connection);
        AddParameters(command, setting);
        var rows = new List<object?[]>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            var values = new object?[reader.FieldCount];
            for (var i = 0; i < values.Length; i++)
            {
                values[i] = reader.IsDBNull(i) ? null : reader.GetValue(i);
            }

            rows.Add(values);
        }

        return rows;
    }

    private static string Describe(List<object?[]> rows) =>
        $"{rows.Count} rows, window total {(rows.Count == 0 ? "none" : rows[0][WindowTotalColumn])}";

    private static void AssertSameRows(string label, List<object?[]> dev, List<object?[]> fix)
    {
        Assert.True(dev.Count == fix.Count, $"{label}: dev {Describe(dev)}, fix {Describe(fix)}");
        for (var i = 0; i < dev.Count; i++)
        {
            Assert.True(dev[i].Length == fix[i].Length && dev[i].SequenceEqual(fix[i]), $"{label}: row {i} differs");
        }
    }

    /* The new statement returns the dev statement's rows, order, sighting counts and window total, for every pair of settings. */
    [Fact]
    public async Task TheNewStatement_ReturnsTheDevStatementsRowsOrderAndTotal_ForEveryPairOfSettings()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            await OpenAndSeedAsync(cs!, end, ct);

            var unset = ViewerActiveQueriesTempLimitLiveTests.SessionString(cs!, lowered: false);
            var sawOverLimit = false;
            var sawUnderLimit = false;
            var runs = 0;
            foreach (var setting in Settings(end))
            {
                var dev = await RunAsync(unset, DevStatement, setting, ct);
                var fix = await RunAsync(unset, DarlingPgLogEventReader.EventsSql, setting, ct);
                runs++;

                Assert.True(dev.Count > 0, $"{setting.Label}: the dev statement returned no rows, so the pair proves nothing");
                AssertSameRows(setting.Label, dev, fix);
                Assert.All(fix, row => Assert.Equal(2, (int)row[11]!));

                var total = (int)dev[0][WindowTotalColumn]!;
                if (total > Limit)
                {
                    sawOverLimit = true;
                    Assert.Equal(Limit, dev.Count);
                }
                else
                {
                    sawUnderLimit = true;
                    Assert.Equal(total, dev.Count);
                }
            }

            Assert.True(sawOverLimit && sawUnderLimit, "the pairs must cover a window under the page limit and one over it");
            Assert.Equal(8, runs);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* Under a lowered temp_file_limit the dev statement over the wide window fails with 53400 and the new statement returns the dev statement's rows. The
       production reader returns the page and the window total. Every pair also reads under the limit. */
    [Fact]
    public async Task UnderALoweredTempFileLimit_TheDevStatementFailsWith53400_AndTheNewStatementReturnsRows()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            await OpenAndSeedAsync(cs!, end, ct);

            var unset = ViewerActiveQueriesTempLimitLiveTests.SessionString(cs!, lowered: false);
            var lowered = ViewerActiveQueriesTempLimitLiveTests.SessionString(cs!, lowered: true);
            var wide = Settings(end).First(s => s.Label == "window over the limit, family off, minimum severity off");

            var failure = await Assert.ThrowsAsync<PostgresException>(() => RunAsync(lowered, DevStatement, wide, ct));
            Assert.Equal("53400", failure.SqlState);

            var expected = await RunAsync(unset, DevStatement, wide, ct);
            await using var loweredSource = NpgsqlDataSource.Create(lowered);
            var page = await DarlingPgLogEventReader.GetEventsAsync(loweredSource, ServerId, wide.Start, wide.End, family: null, minSeverityRank: 0, limit: Limit, ct);
            Assert.Equal(Limit, page.Rows.Count);
            Assert.Equal((int)expected[0][WindowTotalColumn]!, page.WindowTotal);
            Assert.Equal(expected.Select(r => (DateTime)r[0]!).ToArray(), page.Rows.Select(r => r.OccurredAtUtc).ToArray());

            foreach (var setting in Settings(end))
            {
                var fix = await RunAsync(lowered, DarlingPgLogEventReader.EventsSql, setting, ct);
                var dev = await RunAsync(unset, DevStatement, setting, ct);
                AssertSameRows(setting.Label + " under the lowered limit", dev, fix);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /* The cause, by plan node: at the dev statement the nodes that hold the wide rows write the temp files, and at the new statement no node writes any. */
    [Fact]
    public async Task TheDevStatementsTempFilesAreWrittenWhereTheWideRowsAreHeld_AndTheNewStatementWritesNone()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            await OpenAndSeedAsync(cs!, end, ct);

            var unset = ViewerActiveQueriesTempLimitLiveTests.SessionString(cs!, lowered: false);
            var wide = Settings(end).First(s => s.Label == "window over the limit, family off, minimum severity off");
            var dev = await TempWritingNodesAsync(unset, DevStatement, wide, ct);
            var fix = await TempWritingNodesAsync(unset, DarlingPgLogEventReader.EventsSql, wide, ct);
            TestContext.Current.TestOutputHelper?.WriteLine("dev temp-writing nodes: " + string.Join(", ", dev));
            TestContext.Current.TestOutputHelper?.WriteLine("fix temp-writing nodes: " + string.Join(", ", fix));

            Assert.NotEmpty(dev);
            Assert.Empty(fix);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>Each plan node that wrote temp blocks, as "Node Type (written blocks written, read blocks read)", from EXPLAIN (ANALYZE, BUFFERS).</summary>
    private static async Task<List<string>> TempWritingNodesAsync(string cs, string sql, Setting setting, CancellationToken ct)
    {
        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await using var command = new NpgsqlCommand("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + sql, connection);
        AddParameters(command, setting);
        var json = (string)(await command.ExecuteScalarAsync(ct))!;
        using var document = JsonDocument.Parse(json);
        var found = new List<string>();
        ViewerActiveQueriesTempLimitLiveTests.Collect(document.RootElement[0].GetProperty("Plan"), found);
        return found;
    }
}
