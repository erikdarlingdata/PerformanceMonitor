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
using System.Diagnostics;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using System.Xml.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #4348, lane R4: the blocking and deadlock collectors judge each statement string where it first enters a row. The
/// census cases below plant the canary in the collector's INPUT (a <c>DataTableReader</c>), run the read and
/// <c>WritePayload</c> through <see cref="StatementScrubRecordingWriter"/>, and check what was written. Columns covered:
/// blocked_process_report blocked_sql_text, blocking_sql_text, blocked_process_report_xml, blocked_query_plan_xml,
/// blocking_query_plan_xml; deadlocks victim_sql_text, deadlock_graph_xml, victim_query_plan_xml; dmv_blocking_snapshot
/// blocked_sql_text, blocking_sql_text.
/// </summary>
[Trait("Stage", "Guard")]
public sealed partial class StatementCollectionCensusTests
{
    private static readonly DateTime EventTime = new(2026, 10, 6, 11, 59, 0, DateTimeKind.Utc);
    private const string Frame = "<frame line=\"1\" stmtstart=\"10\" stmtend=\"90\" sqlhandle=\"0x0200AA01\">";

    private static string BlockedReportXml(string blockedText, string blockingText) =>
        "<blocked-process-report monitorLoop=\"7\">"
        + "<blocked-process><process spid=\"55\" ecid=\"0\" waittime=\"9000\" currentdbname=\"db1\">"
        + "<executionStack>" + Frame + System.Security.SecurityElement.Escape(blockedText) + "</frame></executionStack>"
        + "<inputbuf>" + System.Security.SecurityElement.Escape(blockedText) + "</inputbuf></process></blocked-process>"
        + "<blocking-process><process spid=\"66\" ecid=\"0\"><executionStack/>"
        + "<inputbuf>" + System.Security.SecurityElement.Escape(blockingText) + "</inputbuf></process></blocking-process>"
        + "</blocked-process-report>";

    private static string DeadlockGraph(string victimText, string otherText) =>
        "<deadlock><victim-list><victimProcess id=\"process1\"/></victim-list><process-list>"
        + "<process id=\"process1\" currentdbname=\"db1\"><executionStack>" + Frame
        + System.Security.SecurityElement.Escape(victimText) + "</frame></executionStack>"
        + "<inputbuf>" + System.Security.SecurityElement.Escape(victimText) + "</inputbuf></process>"
        + "<process id=\"process2\"><executionStack/><inputbuf>" + System.Security.SecurityElement.Escape(otherText) + "</inputbuf></process>"
        + "</process-list><resource-list>"
        + "<keylock hobtid=\"1\" dbid=\"5\" objectname=\"db1.dbo.t1\" id=\"lock1\" mode=\"X\"><owner-list/><waiter-list/></keylock>"
        + "<keylock hobtid=\"2\" dbid=\"5\" objectname=\"db1.dbo.t2\" id=\"lock2\" mode=\"X\"><owner-list/><waiter-list/></keylock>"
        + "</resource-list></deadlock>";

    private static CollectorContext BlockingContext() => new()
    {
        ServerId = 42,
        ServerName = "test-server",
        CollectionTime = new DateTime(2026, 10, 6, 12, 0, 0, DateTimeKind.Utc),
        Deltas = null!,
        CapturePlanXml = true,
        Target = new CollectorTargetInfo(),
    };

    private static DataTableReader BprReader(params (string Xml, string? BlockedPlan, string? BlockingPlan)[] reports)
    {
        var dataSet = new DataSet();
        var payload = new DataTable("payload");
        payload.Columns.Add("event_time", typeof(DateTime));
        payload.Columns.Add("blocked_process_report_xml", typeof(string));
        payload.Columns.Add("object_id", typeof(int));
        payload.Columns.Add("database_id", typeof(int));
        payload.Columns.Add("contentious_object", typeof(string));
        payload.Columns.Add("blocked_query_plan_xml", typeof(string));
        payload.Columns.Add("blocking_query_plan_xml", typeof(string));
        foreach (var (xml, blocked, blocking) in reports)
        {
            payload.Rows.Add(EventTime, xml, DBNull.Value, 6, DBNull.Value, (object?)blocked ?? DBNull.Value, (object?)blocking ?? DBNull.Value);
        }

        dataSet.Tables.Add(payload);
        var gate = new DataTable("gate");
        gate.Columns.Add("execution_count", typeof(long));
        gate.Columns.Add("gated", typeof(bool));
        gate.Rows.Add(1L, false);
        dataSet.Tables.Add(gate);
        return dataSet.CreateDataReader();
    }

    private static DataTableReader DeadlockReader(params (DateTime Time, string Graph, string? Plan)[] graphs) =>
        DeadlockReaderWithVictims(graphs.Select(g => (g.Time, g.Graph, g.Plan, "process1")).ToArray());

    private static DataTableReader DeadlockReaderWithVictims(params (DateTime Time, string Graph, string? Plan, string Victim)[] graphs)
    {
        var dataSet = new DataSet();
        var payload = new DataTable("payload");
        payload.Columns.Add("deadlock_time", typeof(DateTime));
        payload.Columns.Add("victim_process_id", typeof(string));
        payload.Columns.Add("deadlock_graph_xml", typeof(string));
        payload.Columns.Add("victim_query_plan_xml", typeof(string));
        payload.Columns.Add("source_database_name", typeof(string));
        foreach (var (time, graph, plan, victim) in graphs)
        {
            payload.Rows.Add(time, victim, graph, (object?)plan ?? DBNull.Value, DBNull.Value);
        }

        dataSet.Tables.Add(payload);
        var gate = new DataTable("gate");
        gate.Columns.Add("execution_count", typeof(long));
        gate.Columns.Add("gated", typeof(bool));
        gate.Rows.Add(1L, false);
        dataSet.Tables.Add(gate);
        return dataSet.CreateDataReader();
    }

    private static async Task<(List<BlockedProcessReportCollector.Row> Rows, StatementScrubRecordingWriter Writer)> RunBprAsync(
        CollectorContext context, DataTableReader reader)
    {
        var rows = await BlockedProcessReportCollector.Instance.ReadAsync(reader, context, CancellationToken.None);
        var writer = new StatementScrubRecordingWriter();
        foreach (var row in rows)
        {
            BlockedProcessReportCollector.Instance.WritePayload(row, writer, context);
        }

        return (rows, writer);
    }

    private static async Task<(List<DeadlocksCollector.Row> Rows, StatementScrubRecordingWriter Writer)> RunDeadlocksAsync(
        CollectorContext context, DataTableReader reader)
    {
        var rows = await DeadlocksCollector.Instance.ReadAsync(reader, context, CancellationToken.None);
        var writer = new StatementScrubRecordingWriter();
        foreach (var row in rows)
        {
            DeadlocksCollector.Instance.WritePayload(row, writer, context);
        }

        return (rows, writer);
    }

    private static void AssertNoNeedle(StatementScrubRecordingWriter writer)
    {
        foreach (var needle in StatementScrubCanary.SecretNeedles)
        {
            Assert.False(writer.AnyStringContains(needle), "a written value still holds " + needle);
        }
    }

    private static void AssertPlanScrubbed(string? plan)
    {
        Assert.NotNull(plan);
        XDocument.Parse(plan!);
        Assert.Contains(SensitiveStatements.PlaceholderText, plan, StringComparison.Ordinal);
        Assert.Contains("canary_plain_ssf", plan, StringComparison.Ordinal);
        Assert.Contains("param-canary-ssf", plan, StringComparison.Ordinal);
    }

    // ── blocked_process_report: blocked_sql_text, blocking_sql_text, blocked_process_report_xml,
    //    blocked_query_plan_xml, blocking_query_plan_xml ──

    [Fact]
    public async Task BlockedProcessReport_blocked_sql_text_blocking_sql_text_blocked_process_report_xml_and_both_plans_AreWithheld()
    {
        var xml = BlockedReportXml(StatementScrubCanary.CanaryStatement, StatementScrubCanary.CanaryStatement);
        var context = BlockingContext();

        var (rows, writer) = await RunBprAsync(context, BprReader((xml, StatementScrubCanary.CanaryPlan(), StatementScrubCanary.CanaryPlan())));

        var row = Assert.Single(rows);
        AssertNoNeedle(writer);
        Assert.Equal(SensitiveStatements.PlaceholderText, row.BlockedSqlText);
        Assert.Equal(SensitiveStatements.PlaceholderText, row.BlockingSqlText);
        AssertPlanScrubbed(row.BlockedQueryPlanXml);
        AssertPlanScrubbed(row.BlockingQueryPlanXml);

        // The stored report still parses, holds the marker and keeps the frame attributes a reader uses.
        var stored = XElement.Parse(row.ReportXml!);
        Assert.Contains(SensitiveStatements.PlaceholderText, row.ReportXml, StringComparison.Ordinal);
        var frame = stored.Descendants("frame").Single();
        Assert.Equal("0x0200AA01", (string?)frame.Attribute("sqlhandle"));
        Assert.Equal("10", (string?)frame.Attribute("stmtstart"));
        Assert.Equal("55", (string?)stored.Element("blocked-process")!.Element("process")!.Attribute("spid"));

        // A second run over the same input stores the same text (identity is computed from the filtered value).
        var (_, again) = await RunBprAsync(BlockingContext(), BprReader((xml, StatementScrubCanary.CanaryPlan(), StatementScrubCanary.CanaryPlan())));
        Assert.Equal(writer.Strings.ToList(), again.Strings.ToList());

        // The cycle reports what the filter did.
        Assert.Contains(context.Measurements, m => m.Label == CollectorContext.StatementScrubNamedMeasurement && m.Value > 0);
    }

    [Fact]
    public async Task BlockedProcessReport_AReportWithPlainStatements_IsStoredByteForByte()
    {
        var xml = BlockedReportXml(StatementScrubCanary.PlainStatement, StatementScrubCanary.PlainStatement);

        var (rows, writer) = await RunBprAsync(BlockingContext(), BprReader((xml, null, null)));

        var row = Assert.Single(rows);
        Assert.Same(xml, row.ReportXml);
        Assert.Equal(StatementScrubCanary.PlainStatement, row.BlockedSqlText);
        Assert.Equal(StatementScrubCanary.PlainStatement, row.BlockingSqlText);
        Assert.Contains(StatementScrubCanary.PlainStatement, writer.Strings);
    }

    [Fact]
    public async Task BlockedProcessReport_AResolvedProcedureName_IsJudgedAgain()
    {
        // The resolved "schema.object" replaces a placeholder that was not statement text; it is a new string entering
        // the row, so it is judged again. A name that reads as a statement is withheld.
        var context = BlockingContext();
        var xml = BlockedReportXml("Proc [Database Id = 5 Object Id = 7]", "Proc [Database Id = 5 Object Id = 8]");
        var (rows, _) = await RunBprAsync(context, BprReader((xml, null, null)));
        Assert.Equal("Proc [Database Id = 5 Object Id = 7]", rows[0].BlockedSqlText);

        var supplemental = new DataTable();
        supplemental.Columns.Add("database_id", typeof(int));
        supplemental.Columns.Add("object_id", typeof(int));
        supplemental.Columns.Add("database_name", typeof(string));
        supplemental.Columns.Add("schema_name", typeof(string));
        supplemental.Columns.Add("object_name", typeof(string));
        supplemental.Rows.Add(5, 7, "db1", "dbo", "usp_plain");
        supplemental.Rows.Add(5, 8, "db1", "dbo", "usp_other");
        await BlockedProcessReportCollector.Instance.ApplySupplementalAsync(rows, supplemental.CreateDataReader(), context, CancellationToken.None);

        Assert.Contains("usp_plain", rows[0].BlockedSqlText, StringComparison.Ordinal);
        Assert.DoesNotContain("Proc [", rows[0].BlockedSqlText, StringComparison.Ordinal);
    }

    // ── deadlocks: victim_sql_text, deadlock_graph_xml, victim_query_plan_xml ──

    [Fact]
    public async Task Deadlocks_victim_sql_text_deadlock_graph_xml_and_victim_query_plan_xml_AreWithheld()
    {
        var graph = DeadlockGraph(StatementScrubCanary.CanaryStatement, StatementScrubCanary.PlainStatement);
        var context = BlockingContext();

        var (rows, writer) = await RunDeadlocksAsync(context, DeadlockReader((EventTime, graph, StatementScrubCanary.CanaryPlan())));

        var row = Assert.Single(rows);
        AssertNoNeedle(writer);
        Assert.Equal(SensitiveStatements.PlaceholderText, row.VictimSqlText);
        AssertPlanScrubbed(row.VictimQueryPlanXml);

        // The stored graph parses, holds the marker, keeps the frame handles, keeps the other process's statement,
        // and the object extractor finds the same objects it finds in the raw graph.
        var stored = XElement.Parse(row.GraphXml!);
        Assert.Contains(SensitiveStatements.PlaceholderText, row.GraphXml, StringComparison.Ordinal);
        Assert.Contains(StatementScrubCanary.PlainStatement, row.GraphXml, StringComparison.Ordinal);
        var frame = stored.Descendants("frame").Single();
        Assert.Equal("0x0200AA01", (string?)frame.Attribute("sqlhandle"));
        Assert.Equal("10", (string?)frame.Attribute("stmtstart"));
        var objects = DeadlockObjectExtractor.FromGraphXml(row.GraphXml);
        Assert.NotEmpty(objects);
        Assert.Equal(DeadlockObjectExtractor.FromGraphXml(graph), objects);
    }

    [Fact]
    public async Task Deadlocks_ANamedDeadlockReadTwice_IsDroppedTheSecondTime()
    {
        var graph = DeadlockGraph(StatementScrubCanary.CanaryStatement, StatementScrubCanary.PlainStatement);

        var (first, _) = await RunDeadlocksAsync(BlockingContext(), DeadlockReader((EventTime, graph, null)));
        var stored = new HashSet<(DateTime Time, string Graph)>(
            first.Select(r => DeadlocksCollector.Instance.GetIdentity(r)!.Value));
        var (second, _) = await RunDeadlocksAsync(BlockingContext(), DeadlockReader((EventTime, graph, null)));

        Assert.Empty(DeadlocksCollector.Instance.DropAlreadyStored(second, stored));
    }

    [Fact]
    public async Task Deadlocks_AWholeMarkerGraph_HasAnIdentityFromItsParsedColumns_SoReReadsAreDropped_AndDifferentOnesStay()
    {
        // A graph that does not parse and holds the canary is withheld whole, so the stored graph is only the marker.
        // The identity then comes from the columns read before judging it: the event time, the victim process id and
        // the database. Two different deadlocks at the same time (different victims) keep their own identities.
        var truncatedA = "<deadlock><process-list><process id=\"process1\"><inputbuf>" + StatementScrubCanary.CanaryStatement;
        var truncatedB = "<deadlock><process-list><process id=\"process9\"><inputbuf>" + StatementScrubCanary.CanaryStatement;

        var (rows, writer) = await RunDeadlocksAsync(BlockingContext(),
            DeadlockReaderWithVictims((EventTime, truncatedA, null, "process1"), (EventTime, truncatedB, null, "process9")));

        Assert.Equal(2, rows.Count);
        Assert.All(rows, r => Assert.Equal(SensitiveStatements.PlaceholderText, r.GraphXml));
        Assert.All(rows, r => Assert.NotNull(DeadlocksCollector.Instance.GetIdentity(r)));
        Assert.NotEqual(DeadlocksCollector.Instance.GetIdentity(rows[0]), DeadlocksCollector.Instance.GetIdentity(rows[1]));
        AssertNoNeedle(writer);
        Assert.Equal(2, DeadlocksCollector.Instance.DropAlreadyStored(rows, new HashSet<(DateTime Time, string Graph)>()).Count);

        // Three reads of the same whole-marker deadlock inside the 10-minute overlap leave one row (R4 recorded
        // three before the identity existed).
        var stored = new HashSet<(DateTime Time, string Graph)>();
        var kept = 0;
        for (var cycle = 0; cycle < 3; cycle++)
        {
            var (again, _) = await RunDeadlocksAsync(BlockingContext(), DeadlockReader((EventTime, truncatedA, null)));
            var survivors = DeadlocksCollector.Instance.DropAlreadyStored(again, stored);
            kept += survivors.Count;
            foreach (var survivor in survivors)
                stored.Add(DeadlocksCollector.Instance.GetIdentity(survivor)!.Value);
        }

        Assert.Equal(1, kept);
    }

    [Fact]
    public async Task Deadlocks_TwoWholeMarkerGraphsAtDifferentTimes_AreBothKept_AndOneWithNoVictimIdHasNoIdentity()
    {
        var truncated = "<deadlock><process-list><process id=\"process1\"><inputbuf>" + StatementScrubCanary.CanaryStatement;

        var (rows, _) = await RunDeadlocksAsync(BlockingContext(),
            DeadlockReader((EventTime, truncated, null), (EventTime.AddSeconds(30), truncated, null)));

        Assert.Equal(2, DeadlocksCollector.Instance.DropAlreadyStored(rows,
            new HashSet<(DateTime Time, string Graph)>()).Count);
        var stored = new HashSet<(DateTime Time, string Graph)> { DeadlocksCollector.Instance.GetIdentity(rows[0])!.Value };
        Assert.Single(DeadlocksCollector.Instance.DropAlreadyStored(rows, stored));

        // No victim process id: nothing tells this row apart from another whole-marker row at its time, so it has
        // no identity and is never dropped.
        var (noVictim, _) = await RunDeadlocksAsync(BlockingContext(),
            DeadlockReaderWithVictims((EventTime, truncated, null, "")));
        Assert.Null(DeadlocksCollector.Instance.GetIdentity(noVictim[0]));
    }

    [Fact]
    public async Task Deadlocks_APlainGraph_IsStoredByteForByte_WithTheSameIdentityAcrossRuns()
    {
        var graph = DeadlockGraph(StatementScrubCanary.PlainStatement, StatementScrubCanary.PlainStatement);

        var (rows, _) = await RunDeadlocksAsync(BlockingContext(), DeadlockReader((EventTime, graph, null)));
        var (again, _) = await RunDeadlocksAsync(BlockingContext(), DeadlockReader((EventTime, graph, null)));

        Assert.Same(graph, rows[0].GraphXml);
        Assert.Equal(StatementScrubCanary.PlainStatement, rows[0].VictimSqlText);
        Assert.Equal(DeadlocksCollector.Instance.GetIdentity(rows[0]), DeadlocksCollector.Instance.GetIdentity(again[0]));
    }

    // ── dmv_blocking_snapshot: blocked_sql_text, blocking_sql_text ──

    [Fact]
    public async Task DmvBlockingSnapshot_blocked_sql_text_and_blocking_sql_text_AreWithheld()
    {
        var table = new DataTable();
        foreach (var (name, type) in new (string, Type)[]
        {
            ("database_name", typeof(string)), ("blocked_spid", typeof(int)), ("blocked_ecid", typeof(int)),
            ("blocked_last_tran_started", typeof(DateTime)), ("blocking_spid", typeof(int)), ("blocking_ecid", typeof(int)),
            ("blocking_last_tran_started", typeof(DateTime)), ("wait_time_ms", typeof(long)), ("lock_mode", typeof(string)),
            ("blocking_status", typeof(string)), ("contentious_object", typeof(string)), ("blocked_sql_text", typeof(string)),
            ("blocking_sql_text", typeof(string)), ("blocked_login_name", typeof(string)), ("blocked_host_name", typeof(string)),
            ("blocked_client_app", typeof(string)), ("blocking_login_name", typeof(string)), ("blocking_host_name", typeof(string)),
            ("blocking_client_app", typeof(string)),
            /* #5632: the head blocker's evidence, appended last. */
            ("blocking_login_time", typeof(DateTime)), ("blocking_last_request_end_time", typeof(DateTime)),
            ("blocking_open_transaction_count", typeof(int)), ("blocking_tran_log_bytes_used", typeof(long)),
        })
        {
            table.Columns.Add(name, type);
        }

        table.Rows.Add("db1", 55, 0, EventTime, 66, 0, EventTime, 9000L, "X", "sleeping", "t1",
            StatementScrubCanary.CanaryStatement, StatementScrubCanary.PlainStatement, "l1", "h1", "a1", "l2", "h2", "a2",
            EventTime, EventTime, 1, 0L);

        var context = BlockingContext();
        var rows = await DmvBlockingSnapshotCollector.Instance.ReadAsync(table.CreateDataReader(), context, CancellationToken.None);
        var writer = new StatementScrubRecordingWriter();
        foreach (var row in rows)
        {
            DmvBlockingSnapshotCollector.Instance.WritePayload(row, writer, context);
        }

        AssertNoNeedle(writer);
        Assert.Equal(SensitiveStatements.PlaceholderText, rows[0].BlockedSqlText);
        Assert.Equal(StatementScrubCanary.PlainStatement, rows[0].BlockingSqlText);
        Assert.Contains(StatementScrubCanary.PlainStatement, writer.Strings);
    }

    // ── timing: a 4 MB ring buffer of reports and graphs ──

    /// <summary>The input a timing run judges: about <paramref name="bytes"/> of blocked-process reports, a fifth of
    /// them carrying the canary statement.</summary>
    private static (DataTableReader Reader, int Count, int Bytes) BprInput(int bytes)
    {
        var reports = new List<(string, string?, string?)>();
        var size = 0;
        for (var i = 0; size < bytes; i++)
        {
            var text = i % 5 == 0 ? StatementScrubCanary.CanaryStatement : "SELECT col" + i + " FROM dbo.t" + i + " WHERE c = @c";
            var xml = BlockedReportXml(text, StatementScrubCanary.PlainStatement + new string('x', 1000));
            reports.Add((xml, null, null));
            size += xml.Length;
        }

        return (BprReader(reports.ToArray()), reports.Count, size);
    }

    /// <summary>The input a timing run judges: about <paramref name="bytes"/> of deadlock graphs, a fifth of them
    /// carrying the canary statement.</summary>
    private static (DataTableReader Reader, int Count, int Bytes) GraphInput(int bytes)
    {
        var graphs = new List<(DateTime, string, string?)>();
        var size = 0;
        for (var i = 0; size < bytes; i++)
        {
            var text = i % 5 == 0 ? StatementScrubCanary.CanaryStatement : "SELECT col" + i + " FROM dbo.t" + i + " WHERE c = @c";
            var graph = DeadlockGraph(text, StatementScrubCanary.PlainStatement + new string('x', 1000));
            graphs.Add((EventTime.AddSeconds(i), graph, null));
            size += graph.Length;
        }

        return (DeadlockReader(graphs.ToArray()), graphs.Count, size);
    }

    /// <summary>What one judging run did: its size, the work the statement filter did (characters handed to the judge,
    /// nodes the document walk read), the seconds it took (written to the test output and held to a hang backstop, never
    /// compared between runs), and the writer for the no-leak check.</summary>
    private sealed record JudgingRun(
        double Seconds, double Megabytes, int Count, long JudgedChars, long WalkedNodes, StatementScrubRecordingWriter Writer)
    {
        public double JudgedCharsPerMegabyte => JudgedChars / Megabytes;

        public double WalkedNodesPerMegabyte => WalkedNodes / Megabytes;
    }

    /// <summary>A context whose statement filter sessions are the ones in <paramref name="sessions"/>: each has a budget
    /// that cannot run out on a slow runner and its own timed-out memo, so what a session judges depends on the input
    /// alone, never on the host's speed or on what an earlier test remembered.</summary>
    private static CollectorContext CountedContext(List<SensitiveStatements.Session> sessions)
    {
        var context = BlockingContext();
        context.ScrubSessionFactory = () =>
        {
            var session = new SensitiveStatements.Session(null, null, TimeSpan.FromHours(1), new SensitiveStatements.TimedOutMemo());
            sessions.Add(session);
            return session;
        };
        return context;
    }

    /// <summary>Judges one blocked-process buffer of about <paramref name="bytes"/>. The input is built before the clock starts.</summary>
    private static async Task<JudgingRun> JudgeBprAsync(int bytes)
    {
        var (reader, count, size) = BprInput(bytes);
        var sessions = new List<SensitiveStatements.Session>();
        var watch = Stopwatch.StartNew();
        var (_, writer) = await RunBprAsync(CountedContext(sessions), reader);
        return new JudgingRun(
            watch.Elapsed.TotalSeconds, size / 1_000_000.0, count, sessions.Sum(s => s.JudgedChars), sessions.Sum(s => s.WalkedNodes), writer);
    }

    /// <summary>The deadlock-graph twin of <see cref="JudgeBprAsync"/>.</summary>
    private static async Task<JudgingRun> JudgeDeadlocksAsync(int bytes)
    {
        var (reader, count, size) = GraphInput(bytes);
        var sessions = new List<SensitiveStatements.Session>();
        var watch = Stopwatch.StartNew();
        var (_, writer) = await RunDeadlocksAsync(CountedContext(sessions), reader);
        return new JudgingRun(
            watch.Elapsed.TotalSeconds, size / 1_000_000.0, count, sessions.Sum(s => s.JudgedChars), sessions.Sum(s => s.WalkedNodes), writer);
    }

    /// <summary>
    /// A blocked-process ring buffer and a deadlock set of about 4 MB each are judged in time and with work LINEAR in
    /// their size. The guard's purpose is a judge that goes quadratic on a big buffer, and it judges that two ways.
    /// <para><b>Work.</b> The statement filter's session counts the characters it hands to the judge and the nodes its
    /// document walk reads. Each is a function of the input alone (the budget cannot run out and the timed-out memo is
    /// private to the session), so a linear judge keeps the per-megabyte work of 4 MB equal to that of 1 MB, and one that
    /// re-judges per value, or walks a document more than a fixed number of times, makes the 4 MB figure grow with the
    /// size. A load cannot move it. It does not see work outside the filter.</para>
    /// <para><b>Time.</b> Whatever the collector read and write do is seen only by the clock, and a fixed seconds ceiling
    /// failed on a busy machine, as did a 4 MB rate compared with a 1 MB rate timed in an earlier phase (#10271: a job
    /// that starts on the host between the phases slows only the second, which no ratio can tell from a judge that went
    /// quadratic). So the 1 MB and 4 MB cases alternate in pairs, base then big, and the best pair's seconds-per-megabyte
    /// ratio is judged: a load that starts partway lands on both sides of every later pair, and the earliest pair it has
    /// not reached still judges the code. A quadratic judge makes the 4 MB rate about four times the baseline's and a
    /// linear one keeps the two equal; the 2.5 limit sits between. The absolute ceiling is only a hang backstop, far
    /// above anything a loaded machine produces.</para>
    /// </summary>
    [Fact]
    public async Task ABlockingRingBufferOfAboutFourMegabytes_IsJudgedInTimeAndWorkLinearInItsSize()
    {
        const int Small = 1_000_000;
        const int Big = 4_000_000;
        const int Pairs = 5;
        // A linear judge measures 0.99 to 1.00 on both counts; one that re-judges per value seen, or a walk that revisits
        // nodes, measures about 4.
        const double WorkGrowthLimit = 1.25;
        const double RateGrowthLimit = 2.5;
        const double BaselineFloorSecondsPerMegabyte = 0.02;
        const double HangBackstopSeconds = 60;

        await StatementFilterWarmUp.EnsureAsync();
        await JudgeBprAsync(Small);
        await JudgeDeadlocksAsync(Small);

        var (bprBase, bprBig, bprRate, bprWorst) = await BestPairAsync(JudgeBprAsync, Small, Big, Pairs, BaselineFloorSecondsPerMegabyte);
        var (deadlockBase, deadlockBig, deadlockRate, deadlockWorst) =
            await BestPairAsync(JudgeDeadlocksAsync, Small, Big, Pairs, BaselineFloorSecondsPerMegabyte);

        double Growth(double big, double baseline) => big / baseline;
        var bprChars = Growth(bprBig.JudgedCharsPerMegabyte, bprBase.JudgedCharsPerMegabyte);
        var bprNodes = Growth(bprBig.WalkedNodesPerMegabyte, bprBase.WalkedNodesPerMegabyte);
        var deadlockChars = Growth(deadlockBig.JudgedCharsPerMegabyte, deadlockBase.JudgedCharsPerMegabyte);
        var deadlockNodes = Growth(deadlockBig.WalkedNodesPerMegabyte, deadlockBase.WalkedNodesPerMegabyte);

        TestContext.Current.SendDiagnosticMessage(
            $"R4 work: {bprBig.Count} reports, {bprBig.JudgedChars} chars judged and {bprBig.WalkedNodes} nodes walked in {bprBig.Seconds:F2} s "
            + $"(per megabyte, 4 MB against 1 MB: chars x{bprChars:F2}, nodes x{bprNodes:F2}, best of {Pairs} pairs time x{bprRate:F2}); "
            + $"{deadlockBig.Count} graphs, {deadlockBig.JudgedChars} chars and {deadlockBig.WalkedNodes} nodes in {deadlockBig.Seconds:F2} s "
            + $"(chars x{deadlockChars:F2}, nodes x{deadlockNodes:F2}, best of {Pairs} pairs time x{deadlockRate:F2})");
        Assert.True(bprWorst < HangBackstopSeconds && deadlockWorst < HangBackstopSeconds,
            $"{bprWorst:F2} s for reports, {deadlockWorst:F2} s for graphs: past the hang backstop");

        // A counter that stayed at zero would pass every ratio below as NaN or zero; the judge must have been handed work.
        Assert.All(
            new[] { bprBase, bprBig, deadlockBase, deadlockBig },
            run =>
            {
                Assert.True(run.JudgedChars > 0, "the judge was handed no characters, so its work is not being counted");
                Assert.True(run.WalkedNodes > 0, "the document walk read no nodes, so its work is not being counted");
            });

        // Every check runs and the failures are reported together, so a judge that fails the work counts and the clock
        // names both.
        var failures = new List<string>();
        void Check(bool linear, string message)
        {
            if (!linear)
            {
                failures.Add(message);
            }
        }

        Check(
            bprChars <= WorkGrowthLimit,
            $"reports: {bprBig.JudgedCharsPerMegabyte:F0} chars judged per MB at 4 MB against {bprBase.JudgedCharsPerMegabyte:F0} at 1 MB is not linear");
        Check(
            bprNodes <= WorkGrowthLimit,
            $"reports: {bprBig.WalkedNodesPerMegabyte:F0} nodes walked per MB at 4 MB against {bprBase.WalkedNodesPerMegabyte:F0} at 1 MB is not linear");
        Check(
            deadlockChars <= WorkGrowthLimit,
            $"graphs: {deadlockBig.JudgedCharsPerMegabyte:F0} chars judged per MB at 4 MB against {deadlockBase.JudgedCharsPerMegabyte:F0} at 1 MB is not linear");
        Check(
            deadlockNodes <= WorkGrowthLimit,
            $"graphs: {deadlockBig.WalkedNodesPerMegabyte:F0} nodes walked per MB at 4 MB against {deadlockBase.WalkedNodesPerMegabyte:F0} at 1 MB is not linear");
        Check(
            bprRate <= RateGrowthLimit,
            $"reports: {bprBig.Seconds / bprBig.Megabytes:F3} s/MB at 4 MB against {bprBase.Seconds / bprBase.Megabytes:F3} s/MB at 1 MB in the best of {Pairs} pairs is not linear (x{bprRate:F2})");
        Check(
            deadlockRate <= RateGrowthLimit,
            $"graphs: {deadlockBig.Seconds / deadlockBig.Megabytes:F3} s/MB at 4 MB against {deadlockBase.Seconds / deadlockBase.Megabytes:F3} s/MB at 1 MB in the best of {Pairs} pairs is not linear (x{deadlockRate:F2})");
        Assert.True(failures.Count == 0, string.Join(" | ", failures));
    }

    /// <summary>
    /// Runs the 1 MB and 4 MB cases alternately, <paramref name="pairs"/> times, and returns the pair whose
    /// seconds-per-megabyte ratio (big over the larger of the baseline and <paramref name="floorSecondsPerMegabyte"/>)
    /// is lowest, that ratio, and the slowest 4 MB run. The two runs of a pair are back to back, so a load change hits
    /// both; the best pair is the one the load touched least. Every run's output is checked for the canary.
    /// </summary>
    private static async Task<(JudgingRun Baseline, JudgingRun Big, double BestRatio, double WorstBigSeconds)> BestPairAsync(
        Func<int, Task<JudgingRun>> judge, int small, int big, int pairs, double floorSecondsPerMegabyte)
    {
        JudgingRun? bestBaseline = null;
        JudgingRun? bestBig = null;
        var bestRatio = double.MaxValue;
        var worstBigSeconds = 0.0;
        for (var pair = 0; pair < pairs; pair++)
        {
            var baseline = await judge(small);
            var large = await judge(big);
            AssertNoNeedle(baseline.Writer);
            AssertNoNeedle(large.Writer);
            worstBigSeconds = Math.Max(worstBigSeconds, large.Seconds);
            var ratio = (large.Seconds / large.Megabytes) / Math.Max(baseline.Seconds / baseline.Megabytes, floorSecondsPerMegabyte);
            if (ratio < bestRatio)
            {
                bestRatio = ratio;
                bestBaseline = baseline;
                bestBig = large;
            }
        }

        return (bestBaseline!, bestBig!, bestRatio, worstBigSeconds);
    }
}
