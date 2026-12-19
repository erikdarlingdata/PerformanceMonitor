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
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12049 against a live store: the slow_statement family's classified events land in <c>pg_log_events</c> through the columns the
/// collector writes, and the slow-statement and cancel reads return them. Skips without <c>DARLING_TEST_PG</c>, like its siblings.
/// </summary>
[Collection("live-postgres")]
public sealed class PgSlowStatementLiveTests
{
    private const string ServerName = "darling-pg-slow-statement-e2e";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Skip = "Set DARLING_TEST_PG to a Postgres connection string to run the live PostgreSQL slow-statement test.";
    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task InsertAsync(NpgsqlConnection connection, PgLogEvent e, CancellationToken ct)
    {
        await DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, database_name, user_name, pid,
                                         message, statement_fingerprint, raw_line_hash, duration_ms)
              VALUES ($1::bigint, $2::timestamp, $3::int, $4::text, $5::timestamp, $6::text, $7::text, $8::text, $9::text, $10::int, $11::text, $12::text, $13::text, $14::bigint)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(e.OccurredAtUtc.AddSeconds(5)), ServerId, ServerName,
            DarlingMcpTestData.Naive(e.OccurredAtUtc), e.Family, e.Severity, (object?)e.DatabaseName ?? DBNull.Value, (object?)e.UserName ?? DBNull.Value,
            e.Pid, e.Message, (object?)e.StatementFingerprint ?? DBNull.Value, e.RawLineHash, (object?)e.Metrics.DurationMs ?? DBNull.Value);
    }

    [Fact]
    public async Task ClassifiedSlowStatementsAndCancels_LandInTheStore_AndTheReadsReturnThem()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            var at = (int minutesAgo) => end.AddMinutes(-minutesAgo).ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture) + " UTC";
            var prefix = (string stamp, int pid, string who) => stamp + ":192.0.2.10(5000):" + who + "@app_db:[" + pid + "]:";
            var log =
                prefix(at(50), 4101, "app_rw") + "LOG:  duration: 1500.000 ms  statement: SELECT * FROM orders WHERE id = 1\n"
                + prefix(at(40), 4102, "app_rw") + "LOG:  duration: 90000.000 ms  statement: SELECT * FROM orders WHERE id = 2\n"
                + prefix(at(30), 4103, "report") + "LOG:  duration: 7000.000 ms  statement: SELECT count(*) FROM big_table\n"
                + prefix(at(20), 4104, "app_rw") + "ERROR:  canceling statement due to statement timeout\n"
                + prefix(at(10), 4105, "app_rw") + "ERROR:  canceling statement due to lock timeout\n"
                + prefix(at(5), 4106, "app_rw") + "FATAL:  terminating connection due to idle-in-transaction timeout\n"
                + prefix(at(3), 4107, "app_rw") + "ERROR:  canceling statement due to user request\n";
            var events = new PgLogEventClassifier(TestLogHashKeys.Fixed).Classify(log);
            Assert.True(events.Count(e => e.Family == PgLogFamilies.SlowStatement) == 3, string.Join(" | ", events.Select(e => e.Family + ":" + e.Message)));

            using var connection = new NpgsqlConnection(cs);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DeleteRowsAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            foreach (var e in events)
            {
                await InsertAsync(connection, e, ct);
            }

            await using var source = NpgsqlDataSource.Create(cs!);
            var start = end.AddHours(-2);

            var page = await DarlingPgLogEventReader.GetEventsAsync(source, ServerId, start, end, PgLogFamilies.SlowStatement, 0, 50, ct);
            Assert.Equal(3, page.WindowTotal);
            Assert.Contains(page.Rows, r => r.Metrics.DurationMs == 90000);

            var summary = await DarlingPgSlowStatementReader.GetSlowStatementsAsync(source, ServerId, start, end, 10, ct);
            Assert.Equal(new long?[] { 90000, 7000, 1500 }, summary.Slowest.Select(s => s.DurationMs).ToArray());
            /* The first two lines are one statement shape with two literals, so the roll-up has two groups, ranked by total time. */
            Assert.Equal(2, summary.ByStatement.Count);
            Assert.Equal(2, summary.ByStatement[0].Executions);
            Assert.Equal(91500, summary.ByStatement[0].TotalMs);
            Assert.Equal(90000, summary.ByStatement[0].MaxMs);
            Assert.Equal(3, summary.HourlyTrend.Sum(t => t.Executions));

            var cancels = await DarlingPgSlowStatementReader.GetCancelReasonsAsync(source, ServerId, start, end, 20, ct);
            /* All four reasons CancelReasonSql names, so a drift between its CASE and ReasonOf fails here (#12049 review). */
            Assert.Equal(new[] { "idle_in_transaction_timeout", "lock_timeout", "statement_timeout", "user_request" }, cancels.Select(c => c.Reason).OrderBy(x => x, StringComparer.Ordinal).ToArray());
            Assert.All(cancels, c => Assert.Equal(1, c.Events));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>One slow_statement row with the columns a read looks at, for the tests that need a shape the classifier would not give.</summary>
    private static Task InsertSlowAsync(
        NpgsqlConnection connection, DateTime occurredAtUtc, string? database, string? user, long? durationMs, string message,
        string? fingerprint, string rawHash, CancellationToken ct)
        => DarlingMcpTestData.ExecAsync(connection, ct,
            @"INSERT INTO pg_log_events (collection_id, collection_time, server_id, server_name, occurred_at, family, severity, database_name, user_name, pid,
                                         message, statement_fingerprint, raw_line_hash, duration_ms)
              VALUES ($1::bigint, $2::timestamp, $3::int, $4::text, $5::timestamp, 'slow_statement', 'LOG', $6::text, $7::text, 4200, $8::text, $9::text, $10::text, $11::bigint)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(occurredAtUtc.AddSeconds(5)), ServerId, ServerName,
            DarlingMcpTestData.Naive(occurredAtUtc), (object?)database ?? DBNull.Value, (object?)user ?? DBNull.Value,
            message, (object?)fingerprint ?? DBNull.Value, rawHash, (object?)durationMs ?? DBNull.Value);

    /// <summary>
    /// #12049 review: the roll-up's sample is the SLOWEST execution of each group, a group with a NULL database and user is one group, and
    /// the slowest list and hourly trend come from the same single statement, so the three lists agree on the same rows.
    /// </summary>
    [Fact]
    public async Task TheRollUp_PicksTheSlowestSample_GroupsNullsTogether_AndTheThreeListsAgree()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            using var connection = new NpgsqlConnection(cs);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DeleteRowsAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            await InsertSlowAsync(connection, end.AddMinutes(-50), null, null, 100, "duration: 100.000 ms  statement: SELECT a FROM t WHERE k = ?", "shape-a", "h1", ct);
            await InsertSlowAsync(connection, end.AddMinutes(-40), null, null, 300, "duration: 300.000 ms  statement: SELECT a FROM t WHERE k = ? -- slowest", "shape-a", "h2", ct);
            await InsertSlowAsync(connection, end.AddMinutes(-30), "app_db", "app_rw", 200, "duration: 200.000 ms  statement: SELECT b FROM u", "shape-b", "h3", ct);
            await InsertSlowAsync(connection, end.AddMinutes(-20), "app_db", "app_rw", null, "duration: ? statement: SELECT b FROM u", "shape-b", "h4", ct);
            /* The same shape under another user is a separate group. */
            await InsertSlowAsync(connection, end.AddMinutes(-10), "app_db", "report", 50, "duration: 50.000 ms  statement: SELECT b FROM u", "shape-b", "h5", ct);

            await using var source = NpgsqlDataSource.Create(cs!);
            var summary = await DarlingPgSlowStatementReader.GetSlowStatementsAsync(source, ServerId, end.AddHours(-2), end, 10, ct);

            Assert.Equal(new long?[] { 300, 200, 100, 50, null }, summary.Slowest.Select(x => x.DurationMs).ToArray());

            Assert.Equal(3, summary.ByStatement.Count);
            var a = summary.ByStatement[0];
            Assert.Equal((null, null, 2, 300L, 400L), (a.DatabaseName, a.UserName, a.Executions, a.MaxMs, a.TotalMs));
            Assert.Contains("-- slowest", a.SampleMessage, StringComparison.Ordinal);
            var b = summary.ByStatement[1];
            Assert.Equal(("app_rw", 2, 200L, 200L), (b.UserName, b.Executions, b.MaxMs, b.TotalMs));
            Assert.Equal("duration: 200.000 ms  statement: SELECT b FROM u", b.SampleMessage);
            Assert.Equal("report", summary.ByStatement[2].UserName);

            Assert.Equal(5, summary.HourlyTrend.Sum(t => t.Executions));
            Assert.Equal(300L, summary.HourlyTrend.Max(t => t.MaxMs));
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12049 review: ORM-size statements at the default limit used to put the slow_statement reply near 100 KB against the 32 KB budget.
    /// The reply now cuts the message width until it fits and says so, and it also reports the rows the collector dropped under its
    /// per-cycle cap (read back from the collection-log row that carries the count).
    /// </summary>
    [Fact]
    public Task WideStatementsAtTheDefaultLimit_FitTheReplyBudget_AndTheReplySaysItCut()
        => WideStatementsReplyAsync("slow_statement");

    /// <summary>
    /// #12049 review: with <c>family</c> omitted, the default call, a page of 50 mostly slow-statement rows of up to 4,000 characters ran to
    /// about 200 KB with no <c>budget_truncated</c>, because the width step-down ran only under the slow_statement filter. It now runs
    /// whenever the page holds a slow_statement row.
    /// </summary>
    [Fact]
    public Task WideStatementsWithNoFamilyFilter_FitTheReplyBudget_AndTheReplySaysItCut()
        => WideStatementsReplyAsync(null);

    private static async Task WideStatementsReplyAsync(string? family)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            /* Now rather than the anchored clock: the collection-log row below must read as a recent run, or the read answers "offline". */
            var end = DateTime.UtcNow.AddSeconds(-1);
            end = new DateTime(end.Ticks - (end.Ticks % TimeSpan.TicksPerSecond), DateTimeKind.Utc);
            using var connection = new NpgsqlConnection(cs);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DeleteRowsAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            /* ORM-size statements through the real classifier, so the stored text is what the collector would store. */
            var columns = string.Join(", ", Enumerable.Range(1, 300).Select(i => "t.column_" + i));
            var log = new StringBuilder();
            for (var i = 0; i < 70; i++)
            {
                log.Append(end.AddMinutes(-60 + i).ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture))
                   .Append(" UTC:192.0.2.10(5000):app_rw@app_db:[").Append(5000 + i).Append("]:LOG:  duration: ").Append(1000 + i)
                   .Append(".000 ms  statement: SELECT ").Append(columns).Append(" FROM orders AS t WHERE t.id = ").Append(i).Append('\n');
            }

            var events = new PgLogEventClassifier(TestLogHashKeys.Fixed).Classify(log.ToString());
            Assert.Equal(70, events.Count(e => e.Family == PgLogFamilies.SlowStatement));
            foreach (var e in events)
            {
                await InsertAsync(connection, e, ct);
            }

            await using var source = NpgsqlDataSource.Create(cs!);
            var stored = await DarlingPgLogEventReader.GetEventsAsync(source, ServerId, end.AddHours(-2), end, PgLogFamilies.SlowStatement, 0, 50, ct);
            Assert.True(stored.Rows.Max(r => r.Message.Length) > 3000, "the seeded statements are not wide, so this test would pass without the cut");

            /* A cycle that stored 500 rows and left 37 out writes the count on its collection-log row. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                @"INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
                  VALUES ($1, $2, $3, 'pg_log_events', $4, 12, 'SUCCESS', 'read 537 rows; slow_statements_dropped=37', 500)",
                CollectionIdGenerator.Next(), ServerId, ServerName, DarlingMcpTestData.Naive(end.AddMinutes(-5)));

            var whole = await DarlingMcpPgLogEventTools.GetPgLogEvents(source, ServerName, 2, family, null, 50, WebDataStartNote.FormatWindowEnd(end));

            Assert.True(Encoding.UTF8.GetByteCount(whole) <= McpResponseBudget.DefaultBytes, "reply was " + Encoding.UTF8.GetByteCount(whole) + " bytes");
            using var doc = JsonDocument.Parse(whole);
            var root = doc.RootElement;
            Assert.True(root.TryGetProperty("events_returned", out var returned), whole[..Math.Min(500, whole.Length)]);
            Assert.Equal(50, returned.GetInt32());
            Assert.True(root.GetProperty("budget_truncated").GetBoolean());
            var cutTo = root.GetProperty("message_cut_to_chars").GetInt32();
            Assert.InRange(cutTo, 1, 999);
            Assert.All(root.GetProperty("events").EnumerateArray(), e => Assert.True(e.GetProperty("message").GetString()!.Length <= cutTo));
            Assert.Contains("response budget", root.GetProperty("budget_note").GetString(), StringComparison.Ordinal);
            if (family is not null)
            {
                Assert.All(root.GetProperty("slowest").EnumerateArray(), e => Assert.True(e.GetProperty("message").GetString()!.Length <= cutTo));
                Assert.Equal(37, root.GetProperty("collector_cap_dropped_rows").GetInt32());
                Assert.Contains("1 collection cycle", root.GetProperty("collector_cap_note").GetString(), StringComparison.Ordinal);
            }

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// #12049 review: an extended-protocol statement logs parse, bind and execute lines under one fingerprint, database and user. The roll-up
    /// counts executions and sums execution time, so the execute line is its own group and parse and bind time never reaches its totals.
    /// </summary>
    [Fact]
    public async Task AnExtendedProtocolExecution_CountsOnceInTheRollUp_AndParseAndBindTimeStaysOutOfItsTotal()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), Skip);
        var ct = TestContext.Current.CancellationToken;
        var bodySucceeded = false;
        try
        {
            var end = LiveClock.AnchoredEnd();
            var at = (int minutesAgo) => end.AddMinutes(-minutesAgo).ToString("yyyy-MM-dd HH:mm:ss", System.Globalization.CultureInfo.InvariantCulture) + " UTC";
            var prefix = (string stamp, int pid) => stamp + ":192.0.2.10(5000):app_rw@app_db:[" + pid + "]:";
            var log =
                prefix(at(30), 4301) + "LOG:  duration: 1.000 ms  parse S_1: SELECT id FROM users WHERE email = $1\n"
                + prefix(at(29), 4301) + "LOG:  duration: 2.000 ms  bind S_1: SELECT id FROM users WHERE email = $1\n"
                + prefix(at(28), 4301) + "LOG:  duration: 400.000 ms  execute S_1: SELECT id FROM users WHERE email = $1\n";
            var events = new PgLogEventClassifier(TestLogHashKeys.Fixed).Classify(log);
            Assert.Equal(3, events.Count(e => e.Family == PgLogFamilies.SlowStatement));

            using var connection = new NpgsqlConnection(cs);
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DeleteRowsAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            foreach (var e in events)
            {
                await InsertAsync(connection, e, ct);
            }

            await using var source = NpgsqlDataSource.Create(cs!);
            var summary = await DarlingPgSlowStatementReader.GetSlowStatementsAsync(source, ServerId, end.AddHours(-2), end, 10, ct);

            var execute = Assert.Single(summary.ByStatement, g => g.SampleMessage.Contains("execute S_1", StringComparison.Ordinal));
            Assert.Equal((1, 400L, 400L), (execute.Executions, execute.MaxMs, execute.TotalMs));
            /* Parse and bind are their own group, not a second and third execution of the statement. */
            var prep = Assert.Single(summary.ByStatement, g => !g.SampleMessage.Contains("execute S_1", StringComparison.Ordinal));
            Assert.Equal(2, prep.Executions);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) => await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        using var cleanup = new NpgsqlCommand(
            $"DELETE FROM pg_log_events WHERE server_id = {ServerId}; DELETE FROM collection_log WHERE server_id = {ServerId}; DELETE FROM servers WHERE server_id = {ServerId};", connection);
        await cleanup.ExecuteNonQueryAsync(ct);
    }
}
