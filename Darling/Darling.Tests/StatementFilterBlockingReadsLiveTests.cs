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
using System.Globalization;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using System.Xml.Linq;
using Microsoft.AspNetCore.TestHost;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4348, rows 16-23 of the read inventory: the blocking, deadlock and Extended Events family. Each case plants
/// <see cref="StatementScrubCanary"/> text in the rows the tool reads, runs the tool RAW (the control: the answer must
/// still HOLD the canary, so a clean filtered answer proves the filter and not an empty plant) and then sends that answer
/// through the host's output filter (<see cref="SensitiveStatementOutputFilter"/>, the instance
/// <c>DarlingMcpHostService</c> registers last), and asserts what a client would receive: no secret needle, the marker
/// where the statement was, and the plain statement beside it unchanged.
///
/// <para>The tools: <c>get_blocking</c>, <c>get_deadlocks</c>, <c>get_deadlock_detail</c>, <c>get_blocked_process_xml</c>,
/// <c>get_long_query_completions</c>, <c>get_default_trace_events</c>, <c>get_health_parser_significant_waits</c> and
/// <c>get_health_parser_severe_errors</c>. Each answer goes through <see cref="StatementFilterCensus.FilterThroughHostAsync"/>, the host's whole registered filter list. That
/// host is built with GCF pinned off (#5320), so <c>DARLING_OUTPUT_FORMAT</c>, which classes in the <c>DarlingOutputFormatEnv</c>
/// collection set while this live class may be running, cannot re-encode an answer. The filter's slot in the list is also pinned by
/// <c>SensitiveStatementHostFilterTests</c>.</para>
///
/// <para>The deadlock graph is the one field with two shapes: at <c>full_graph: true</c> the XML parses and only the named
/// statement text is replaced (precise); at the default the reader judges the whole graph and then cuts it to 2000 characters, so the
/// cut text carries the marker where the statement was and holds no secret (#5320). Five reads (get_blocking, get_deadlocks,
/// get_deadlock_detail, get_long_query_completions, get_default_trace_events) judge in the reader too; the census holds them to the
/// reader's own answer and checks the store still holds the canary.</para>
/// </summary>
[Collection("live-postgres")]
public sealed class StatementFilterBlockingReadsLiveTests
{
    private const string ServerName = "darling-ssf-blocking-reads";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);
    private const string Db = "SsfBlockDb";
    private const string Marker = StatementFilterCensus.Marker;

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    /// <summary>The tool's answer through the host's whole filter list, as a client receives it.</summary>
    private static async Task<string> FilteredAsync(TestServer host, string raw)
    {
        var (text, isError) = await StatementFilterCensus.FilterThroughHostAsync(host, raw);
        Assert.False(isError);
        return text;
    }

    private static void AssertFiltered(string label, string raw, string filtered)
    {
        try
        {
            StatementFilterCensus.AssertRawHoldsTheCanary(raw);
            StatementFilterCensus.AssertFilteredWithholdsTheCanary(raw, filtered);
            using var parsed = JsonDocument.Parse(filtered);
        }
        catch (Exception ex)
        {
            throw new Xunit.Sdk.XunitException(label + ": " + ex.Message);
        }
    }

    /// <summary>
    /// The census check for a read whose READER judges the whole statement before it cuts it (#5320). The reader's own answer
    /// holds the withheld marker and not one secret needle, still parses, and the host filter has nothing left to change (so the
    /// reader did the whole job). The control that the plant is real moves from the raw answer to the STORE: the stored column
    /// still holds the canary (<see cref="StoredCanaryAsync"/>), so an answer without it is the reader's doing and not an empty plant.
    /// </summary>
    private static void AssertReaderJudged(string label, string raw, string filtered)
    {
        try
        {
            foreach (string needle in StatementScrubCanary.SecretNeedles)
            {
                Assert.DoesNotContain(needle, raw);
            }

            Assert.Contains(Marker, raw);
            using var parsed = JsonDocument.Parse(raw);
            Assert.True(string.Equals(raw, filtered, StringComparison.Ordinal), "the host filter changed an answer the reader had already judged");
        }
        catch (Exception ex)
        {
            throw new Xunit.Sdk.XunitException(label + ": " + ex.Message);
        }
    }

    /// <summary>True when <paramref name="column"/> of <paramref name="table"/> holds the canary for this test's server.</summary>
    private static async Task<bool> StoredCanaryAsync(NpgsqlConnection connection, string table, string column, CancellationToken ct)
    {
        await using var cmd = new NpgsqlCommand(
            $"SELECT EXISTS (SELECT 1 FROM {table} WHERE server_id = $1 AND position('S3cret-canary-ssf' IN {column}) > 0)", connection);
        cmd.Parameters.AddWithValue(ServerId);
        return (bool)(await cmd.ExecuteScalarAsync(ct))!;
    }
    /// <summary>Every string value in <paramref name="json"/> that opens with <c>&lt;</c> (an embedded XML document).</summary>
    private static List<string> EmbeddedXml(string json)
    {
        var found = new List<string>();
        using var doc = JsonDocument.Parse(json);
        void Walk(JsonElement e)
        {
            switch (e.ValueKind)
            {
                case JsonValueKind.String:
                    var s = e.GetString();
                    if (s is not null && s.TrimStart().StartsWith('<')) found.Add(s);
                    break;
                case JsonValueKind.Object:
                    foreach (var p in e.EnumerateObject()) Walk(p.Value);
                    break;
                case JsonValueKind.Array:
                    foreach (var i in e.EnumerateArray()) Walk(i);
                    break;
            }
        }

        Walk(doc.RootElement);
        return found;
    }

    private static string DeadlockGraph(int paddingProcesses)
    {
        var sb = new StringBuilder();
        sb.Append("<deadlock><victim-list><victimProcess id=\"process1a\"/></victim-list><process-list>");
        sb.Append("<process id=\"process1a\" spid=\"61\" status=\"suspended\" currentdbname=\"").Append(Db).Append("\" loginname=\"" + StatementFilterCensus.LoginCanary + "\">")
          .Append("<executionStack><frame procname=\"adhoc\" line=\"1\">").Append(StatementScrubCanary.CanaryStatement).Append("</frame></executionStack>")
          .Append("<inputbuf>").Append(StatementScrubCanary.CanaryStatement).Append("</inputbuf></process>");
        sb.Append("<process id=\"process2b\" spid=\"62\" status=\"suspended\" currentdbname=\"").Append(Db).Append("\" loginname=\"" + StatementFilterCensus.LoginCanary + "\">")
          .Append("<executionStack><frame procname=\"adhoc\" line=\"1\">").Append(StatementScrubCanary.PlainStatement).Append("</frame></executionStack>")
          .Append("<inputbuf>").Append(StatementScrubCanary.PlainStatement).Append("</inputbuf></process>");
        for (int i = 0; i < paddingProcesses; i++)
        {
            sb.Append("<process id=\"processpad").Append(i).Append("\" spid=\"").Append(100 + i % 900).Append("\" status=\"suspended\" currentdbname=\"").Append(Db).Append("\" loginname=\"" + StatementFilterCensus.LoginCanary + "\">")
              .Append("<executionStack><frame procname=\"adhoc\" line=\"1\">SELECT canary_pad_ssf FROM dbo.pad WHERE id = @c</frame></executionStack>")
              /* #5632 (R3): the first pad's input buffer holds the census literals, so the keyed census reaches inputbuf. */
              .Append("<inputbuf>").Append(i == 0 ? StatementFilterCensus.MaskStatement : "SELECT canary_pad_ssf FROM dbo.pad WHERE id = @c")
              .Append("</inputbuf></process>");
        }

        sb.Append("</process-list><resource-list><keylock objectname=\"").Append(Db).Append(".dbo.t\"><owner-list><owner id=\"process2b\" mode=\"X\"/></owner-list>")
          .Append("<waiter-list><waiter id=\"process1a\" mode=\"S\"/></waiter-list></keylock></resource-list></deadlock>");
        return sb.ToString();
    }

    private static string BlockedProcessReport() =>
        "<blocked-process-report monitorLoop=\"1\"><blocked-process>"
        + "<process id=\"processB1\" waittime=\"12000\" status=\"suspended\" spid=\"61\" ecid=\"0\" clientapp=\"app\" hostname=\"" + StatementFilterCensus.HostCanary + "\" loginname=\"" + StatementFilterCensus.LoginCanary + "\">"
        + "<executionStack><frame line=\"1\" stmtstart=\"0\" sqlhandle=\"0x01\">" + StatementScrubCanary.CanaryStatement + "</frame></executionStack>"
        + "<inputbuf>" + StatementScrubCanary.CanaryStatement + "</inputbuf></process></blocked-process>"
        + "<blocking-process><process status=\"suspended\" spid=\"62\" ecid=\"0\" clientapp=\"app\" hostname=\"" + StatementFilterCensus.HostCanary + "\" loginname=\"" + StatementFilterCensus.LoginCanary + "\">"
        + "<executionStack/><inputbuf>" + StatementScrubCanary.PlainStatement + "</inputbuf></process></blocking-process></blocked-process-report>";

    [Fact]
    public async Task TheEightBlockingAndEventReads_AnswerWithTheCanaryStatementWithheld()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live blocking-read filter test.");
        var ct = TestContext.Current.CancellationToken;

        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);
        using var host = await StatementFilterCensus.BuildHostAsync();

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var t = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-9));
            string wait = System.IO.File.ReadAllText(System.IO.Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", "wait_info.xml"))
                .Replace("SELECT * FROM dbo.big_table WHERE id = @p1;", StatementScrubCanary.CanaryStatement, StringComparison.Ordinal);
            string error = System.IO.File.ReadAllText(System.IO.Path.Combine(AppContext.BaseDirectory, "Fixtures", "SystemHealth", "error_reported.xml"))
                .Replace("The operating system returned error 21 to SQL Server during a read at offset 0x00000c60000 in file 'D:\\data\\prod.mdf'.",
                    "The statement failed: " + StatementScrubCanary.CanaryStatement, StringComparison.Ordinal);
            Assert.Contains("S3cret-canary-ssf", wait, StringComparison.Ordinal);
            Assert.Contains("S3cret-canary-ssf", error, StringComparison.Ordinal);

            /* row 16 and row 19: one blocked-process report with the canary on the blocked side. */
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO blocked_process_reports
    (blocked_report_id, collection_time, server_id, server_name, event_time, wait_time_ms, blocking_spid, blocked_spid,
     blocked_ecid, blocking_ecid, blocking_status, database_name, blocked_sql_text, blocking_sql_text, blocked_process_report_xml)
VALUES ($1, $2, $3, $4, $5, 12000, 62, 61, 0, 0, 'suspended', $6, $7, $8, $9)",
                CollectionIdGenerator.Next(), t.AddSeconds(5), ServerId, ServerName, t, Db,
                StatementScrubCanary.CanaryStatement, StatementScrubCanary.PlainStatement, BlockedProcessReport());

            /* rows 17 and 18: one deadlock with the canary as the victim's statement and in its graph. */
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, database_name, deadlock_time, victim_process_id, victim_sql_text, deadlock_graph_xml)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                CollectionIdGenerator.Next(), t.AddSeconds(5), ServerId, ServerName, Db, t, "process1a", StatementScrubCanary.CanaryStatement, DeadlockGraph(1));

            /* row 20 */
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO long_query_completions (long_query_completion_id, collection_time, server_id, server_name, event_time, event_type, database_name, duration_microseconds, statement_text)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                CollectionIdGenerator.Next(), t.AddSeconds(5), ServerId, ServerName, t, "rpc_completed", Db, 5_000_000L, StatementScrubCanary.CanaryStatement);
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO long_query_completions (long_query_completion_id, collection_time, server_id, server_name, event_time, event_type, database_name, duration_microseconds, statement_text)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                CollectionIdGenerator.Next(), t.AddSeconds(5), ServerId, ServerName, t, "rpc_completed", Db, 4_000_000L, StatementScrubCanary.PlainStatement);

            /* row 21: a severe ErrorLog entry whose text_data is the canary, and a plain one beside it. */
            foreach (var (text, offset) in new[] { (StatementScrubCanary.CanaryStatement, 0), (StatementScrubCanary.PlainStatement, 1), (StatementFilterCensus.MaskStatement, 2) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO default_trace_events
    (default_trace_event_id, collection_time, server_id, server_name, event_time, event_name, severity, text_data)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                    CollectionIdGenerator.Next(), t.AddSeconds(5), ServerId, ServerName, t.AddSeconds(offset), "ErrorLog", 20, text);
            }

            /* rows 22 and 23 */
            foreach (var (xml, type) in new[] { (wait, SystemHealthParser.WaitInfoEvent), (error, SystemHealthParser.ErrorReportedEvent) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO system_health_events
    (system_health_event_id, collection_time, server_id, server_name, event_time, event_type, event_xml)
VALUES ($1, $2, $3, $4, $5, $6, $7)",
                    CollectionIdGenerator.Next(), t.AddSeconds(5), ServerId, ServerName, t, type, xml);
            }

            /* Every row is checked before the test fails, so one run names each row that leaks. */
            var failures = new List<string>();
            var found = new List<string>();
            /* A row whose reader judges the statement itself (#5320: the cut-and-judge reads) names its stored column in
               `readerJudges`; the store must still hold the canary there, and the reader's own answer is held to the marker. The
               other rows return the stored text raw and the host filter is what withholds it. */
            async Task Check(string label, string raw, Action<string>? more = null, (string Table, string Column)? readerJudges = null)
            {
                try
                {
                    string filtered = await FilteredAsync(host, raw);
                    if (readerJudges is { } stored)
                    {
                        Assert.True(await StoredCanaryAsync(connection, stored.Table, stored.Column, ct), "the stored " + stored.Table + "." + stored.Column + " lost the canary, so the plant never reached the store");
                        AssertReaderJudged(label, raw, filtered);
                    }
                    else
                    {
                        AssertFiltered(label, raw, filtered);
                    }
                    more?.Invoke(filtered);
                    /* #5632 (R3): the keyed mcp.dataDetail census of the same answer. */
                    found.AddRange(await StatementFilterCensus.AssertKeyedMaskingAsync(host, label, raw));
                }
                catch (Exception ex)
                {
                    failures.Add(label + ": " + ex.Message.Split('\n')[0]);
                }
            }

            await Check("16 get_blocking", await DarlingMcpBlockingTools.GetBlocking(postgres, ServerName, cancellationToken: ct), readerJudges: ("blocked_process_reports", "blocked_sql_text"));
            await Check("17 get_deadlocks", await DarlingMcpBlockingTools.GetDeadlocks(postgres, ServerName, cancellationToken: ct), readerJudges: ("deadlocks", "victim_sql_text"));
            await Check("18 get_deadlock_detail", await DarlingMcpBlockingTools.GetDeadlockDetail(postgres, ServerName, cancellationToken: ct), readerJudges: ("deadlocks", "victim_sql_text"));

            /* row 19: the report XML still parses, the canary's inputbuf and frame hold the marker, and the plain side is intact. */
            await Check("19 get_blocked_process_xml", await DarlingMcpBlockingTools.GetBlockedProcessXml(postgres, ServerName, cancellationToken: ct), filtered =>
            {
                var reports = EmbeddedXml(filtered);
                Assert.Single(reports);
                var bprDoc = XDocument.Parse(reports[0]);
                var inputbufs = bprDoc.Descendants("inputbuf").Select(e => e.Value).ToList();
                Assert.Equal(new[] { Marker, StatementScrubCanary.PlainStatement }, inputbufs);
                Assert.DoesNotContain(bprDoc.Descendants("frame"), f => f.Value.Contains("S3cret", StringComparison.Ordinal));
            });

            await Check("20 get_long_query_completions", await DarlingMcpLongQueryTools.GetLongQueryCompletions(postgres, ServerName, cancellationToken: ct), readerJudges: ("long_query_completions", "statement_text"));
            await Check("21 get_default_trace_events", await DarlingMcpDefaultTraceTools.GetDefaultTraceEvents(postgres, ServerName, cancellationToken: ct), readerJudges: ("default_trace_events", "text_data"));
            await Check("22 get_health_parser_significant_waits", await DarlingMcpHealthParserTools.GetSignificantWaits(postgres, ServerName, full_text: true, cancellationToken: ct));
            await Check("23 get_health_parser_severe_errors", await DarlingMcpHealthParserTools.GetSevereErrors(postgres, ServerName, cancellationToken: ct));
            Assert.True(failures.Count == 0, string.Join(" | ", failures));
            StatementFilterCensus.AssertPlanted(found, StatementFilterCensus.LoginCanary, StatementFilterCensus.HostCanary,
                StatementFilterCensus.LiteralCanary, StatementFilterCensus.NumericCanary);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// <c>get_deadlock_detail</c>'s graph, both ways. With <c>full_graph</c> true the answer carries the whole graph: it parses,
    /// the victim's frame and inputbuf hold the marker, and the other process, its statement and the lock resource are the
    /// stored ones (precise). By default the reader judges the whole graph (#5320) and then cuts it to 2000 characters: the cut graph holds the marker where
    /// the victim's statement was, keeps the other process's statement, says it is truncated, and the host filter has nothing left to change.
    /// </summary>
    [Fact]
    public async Task GetDeadlockDetail_FullGraphIsPrecise_AndTheDefaultCutGraphIsJudgedWholeThenCut()
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live blocking-read filter test.");
        var ct = TestContext.Current.CancellationToken;

        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);
        using var host = await StatementFilterCensus.BuildHostAsync();

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var t = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-9));
            /* 20 padding processes put the graph well past the 2000-character preview; the canary processes come first, so it sits inside the cut. */
            string graph = DeadlockGraph(20);
            Assert.True(graph.Length > 2500, "the graph is " + graph.Length + " characters");
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, database_name, deadlock_time, victim_process_id, victim_sql_text, deadlock_graph_xml)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                CollectionIdGenerator.Next(), t.AddSeconds(5), ServerId, ServerName, Db, t, "process1a", StatementScrubCanary.CanaryStatement, graph);

            string full = await DarlingMcpBlockingTools.GetDeadlockDetail(postgres, ServerName, full_graph: true, cancellationToken: ct);
            string fullFiltered = await FilteredAsync(host, full);
            AssertFiltered("full_graph true", full, fullFiltered);
            var fullGraphs = EmbeddedXml(fullFiltered);
            Assert.Single(fullGraphs);
            var doc = XDocument.Parse(fullGraphs[0]);
            var victim = doc.Descendants("process").Single(p => (string?)p.Attribute("id") == "process1a");
            Assert.Equal(Marker, victim.Element("inputbuf")!.Value);
            Assert.Equal(Marker, victim.Descendants("frame").Single().Value);
            var other = doc.Descendants("process").Single(p => (string?)p.Attribute("id") == "process2b");
            Assert.Equal(StatementScrubCanary.PlainStatement, other.Element("inputbuf")!.Value);
            Assert.Equal(StatementScrubCanary.PlainStatement, other.Descendants("frame").Single().Value);
            Assert.Equal(22, doc.Descendants("process").Count());
            Assert.Equal(Db + ".dbo.t", (string?)doc.Descendants("keylock").Single().Attribute("objectname"));

            /* The default form (#5320): the reader judges the WHOLE graph, then cuts it to 2000 characters, so its own answer is
               already safe. The stored graph still holds the canary (the plant is real, and is past the cut length), the answer's
               graph carries the marker where the victim's statement was, keeps the other process's statement, is cut and says so,
               and the host filter finds nothing left to change. */
            Assert.True(await StoredCanaryAsync(connection, "deadlocks", "deadlock_graph_xml", ct), "the stored graph lost the canary, so the plant never reached the store");
            string cut = await DarlingMcpBlockingTools.GetDeadlockDetail(postgres, ServerName, cancellationToken: ct);
            string cutFiltered = await FilteredAsync(host, cut);
            AssertReaderJudged("full_graph false", cut, cutFiltered);
            using var cutDoc = JsonDocument.Parse(cut);
            var cutRow = cutDoc.RootElement.GetProperty("deadlocks")[0];
            string cutGraph = cutRow.GetProperty("deadlock_graph_xml").GetString()!;
            Assert.True(cutRow.GetProperty("deadlock_graph_xml_truncated").GetBoolean());
            Assert.EndsWith("... (truncated)", cutGraph);
            Assert.True(cutGraph.Length > 1500 && cutGraph.Length < graph.Length, "the cut graph is " + cutGraph.Length + " characters of " + graph.Length);
            Assert.Contains("<inputbuf>" + Marker + "</inputbuf>", cutGraph);
            Assert.Contains("<frame procname=\"adhoc\" line=\"1\">" + Marker + "</frame>", cutGraph);
            Assert.Contains("<inputbuf>" + StatementScrubCanary.PlainStatement + "</inputbuf>", cutGraph);
            Assert.Equal("process1a", cutRow.GetProperty("victim_process_id").GetString());
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>
    /// The filter's cost on <c>get_deadlock_detail</c> at <c>full_graph: true</c> over a graph of about 4 MB (the answer carries the
    /// graph and the per-process rows built from it). The answer is judged under <see cref="FrozenClockBudget"/>, so the runner's speed
    /// cannot spend the filter's budget and withhold the graph (#12017), and it must still hold the precise shape. The cost is the
    /// characters the judge was handed, which do not depend on the runner, with a wall-clock backstop that only a runaway filter trips.
    /// Set <c>SSF_L6_TIMINGS=1</c> to fail with the measured milliseconds and characters.
    /// </summary>
    [Fact]
    public async Task GetDeadlockDetail_OnAFourMegabyteGraph_StaysPreciseInsideTheCeiling()
    {
        await StatementFilterWarmUp.EnsureAsync();
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to a Postgres connection string to run the live blocking-read filter test.");
        var ct = TestContext.Current.CancellationToken;

        await using var connection = new NpgsqlConnection(cs);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await DeleteRowsAsync(connection, ct);
        await using var postgres = NpgsqlDataSource.Create(cs!);

        var bodySucceeded = false;
        try
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);
            var t = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow.AddMinutes(-9));
            string graph = DeadlockGraph(14_000);
            Assert.InRange(graph.Length, 4_000_000, 5_500_000);
            await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO deadlocks (deadlock_id, collection_time, server_id, server_name, database_name, deadlock_time, victim_process_id, victim_sql_text, deadlock_graph_xml)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                CollectionIdGenerator.Next(), t.AddSeconds(5), ServerId, ServerName, Db, t, "process1a", StatementScrubCanary.CanaryStatement, graph);

            var read = Stopwatch.StartNew();
            string raw = await DarlingMcpBlockingTools.GetDeadlockDetail(postgres, ServerName, full_graph: true, cancellationToken: ct);
            read.Stop();
            /* #12017: the host's sweep judges a text block with SensitiveStatements.Json under a 1.5 s wall-clock budget it builds
               itself, and a runner that stalls this thread past the budget (the answer adds half a second per megabyte of its own length) gets the
               whole answer withheld, so no graph is left to check. The test calls that same entry point under a budget whose clock
               never moves, so the shape cannot depend on the runner. The cost is read as the characters the judge was handed, which
               the document's size fixes, and not as time. */
            var budget = FrozenClockBudget.Create();
            var filter = Stopwatch.StartNew();
            string filtered = SensitiveStatements.Json(raw, budget);
            filter.Stop();
            string timings = string.Create(CultureInfo.InvariantCulture,
                $"graph {graph.Length} chars, answer {raw.Length} chars: tool {read.ElapsedMilliseconds} ms, filter {filter.ElapsedMilliseconds} ms, handed to the judge {budget.CharsHandedToJudge} chars, passes {budget.DocumentPasses}, named {budget.Named}");

            if (Environment.GetEnvironmentVariable("SSF_L6_TIMINGS") == "1")
                Assert.Fail(timings);

            /* A backstop on the wall clock, nothing like the budget: only a filter that has gone far past any plausible runner trips it. */
            Assert.True(filter.Elapsed < TimeSpan.FromSeconds(10), timings);
            Assert.Equal(0, budget.Unjudged);
            /* The work, not the time: the judge is handed about a third of the answer's characters (the text of the statements, not the markup).
               A filter that judges each value more than once, or the document as well as its values, hands it more, on any runner. */
            Assert.True(budget.CharsHandedToJudge <= raw.Length / 2, timings);
            AssertFiltered("4 MB graph", raw, filtered);
            var graphs = EmbeddedXml(filtered);
            Assert.Single(graphs);
            var doc = XDocument.Parse(graphs[0]);
            Assert.Equal(Marker, doc.Descendants("process").First(p => (string?)p.Attribute("id") == "process1a").Element("inputbuf")!.Value);
            Assert.Equal(StatementScrubCanary.PlainStatement,
                doc.Descendants("process").First(p => (string?)p.Attribute("id") == "process2b").Element("inputbuf")!.Value);
            Assert.True(doc.Descendants("process").Count() >= 14_000, timings);

            if (Environment.GetEnvironmentVariable("SSF_L6_TIMINGS") == "1")
                Assert.Fail(timings);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(cs!, bodySucceeded, async (cleanup, cleanupCt) =>
                await DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, CancellationToken ct)
    {
        foreach (var table in new[]
        {
            "blocked_process_reports", "deadlocks", "long_query_completions", "default_trace_events", "system_health_events", "servers",
        })
        {
            await DarlingMcpTestData.ExecAsync(connection, ct, $"DELETE FROM {table} WHERE server_id = $1", ServerId);
        }
    }
}
