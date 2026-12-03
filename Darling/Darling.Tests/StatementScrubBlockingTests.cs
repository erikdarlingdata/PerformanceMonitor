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

    /// <summary>The context the census cases judge through: every session it hands out is on the held judge and clock
    /// (<see cref="StatementScrubHeldJudge"/>), so host load cannot withhold a value a case expects to be kept.</summary>
    private static CollectorContext HeldJudgeContext()
    {
        var context = BlockingContext();
        context.ScrubSessionFactory = StatementScrubHeldJudge.NewSession;
        return context;
    }

    /// <summary>The context the collectors read under. It sets no session factory, so every read starts the product's own
    /// statement filter session: the 15 second budget and the timed-out memo every session shares.</summary>
    internal static CollectorContext BlockingContext() => new()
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

    /// <summary>Reads the reports and writes each row. <paramref name="afterRow"/> runs after every written row: the
    /// timing guard's self-test plants a collector-level cost there. A cancelled <paramref name="cancellation"/> stops the
    /// read and the write at the next row.</summary>
    internal static async Task<(List<BlockedProcessReportCollector.Row> Rows, StatementScrubRecordingWriter Writer)> RunBprAsync(
        CollectorContext context, DataTableReader reader, Action<StatementScrubRecordingWriter>? afterRow = null,
        CancellationToken cancellation = default)
    {
        var rows = await BlockedProcessReportCollector.Instance.ReadAsync(reader, context, cancellation);
        var writer = new StatementScrubRecordingWriter();
        foreach (var row in rows)
        {
            cancellation.ThrowIfCancellationRequested();
            BlockedProcessReportCollector.Instance.WritePayload(row, writer, context);
            afterRow?.Invoke(writer);
        }

        return (rows, writer);
    }

    /// <summary>The deadlock-graph twin of <see cref="RunBprAsync"/>.</summary>
    internal static async Task<(List<DeadlocksCollector.Row> Rows, StatementScrubRecordingWriter Writer)> RunDeadlocksAsync(
        CollectorContext context, DataTableReader reader, Action<StatementScrubRecordingWriter>? afterRow = null,
        CancellationToken cancellation = default)
    {
        var rows = await DeadlocksCollector.Instance.ReadAsync(reader, context, cancellation);
        var writer = new StatementScrubRecordingWriter();
        foreach (var row in rows)
        {
            cancellation.ThrowIfCancellationRequested();
            DeadlocksCollector.Instance.WritePayload(row, writer, context);
            afterRow?.Invoke(writer);
        }

        return (rows, writer);
    }

    internal static void AssertNoNeedle(StatementScrubRecordingWriter writer)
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
        var context = HeldJudgeContext();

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
        var (_, again) = await RunBprAsync(HeldJudgeContext(), BprReader((xml, StatementScrubCanary.CanaryPlan(), StatementScrubCanary.CanaryPlan())));
        Assert.Equal(writer.Strings.ToList(), again.Strings.ToList());

        // The cycle reports what the filter did.
        Assert.Contains(context.Measurements, m => m.Label == CollectorContext.StatementScrubNamedMeasurement && m.Value > 0);
    }

    [Fact]
    public async Task BlockedProcessReport_AReportWithPlainStatements_IsStoredByteForByte()
    {
        var xml = BlockedReportXml(StatementScrubCanary.PlainStatement, StatementScrubCanary.PlainStatement);

        var (rows, writer) = await RunBprAsync(HeldJudgeContext(), BprReader((xml, null, null)));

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
        // the row, so it is judged again. A name that reads as a statement (object 9, the canary) is withheld.
        var context = HeldJudgeContext();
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
        supplemental.Rows.Add(5, 9, "db1", "dbo", StatementScrubCanary.CanaryStatement);
        await BlockedProcessReportCollector.Instance.ApplySupplementalAsync(rows, supplemental.CreateDataReader(), context, CancellationToken.None);

        Assert.Contains("usp_plain", rows[0].BlockedSqlText, StringComparison.Ordinal);
        Assert.DoesNotContain("Proc [", rows[0].BlockedSqlText, StringComparison.Ordinal);

        var secretXml = BlockedReportXml("Proc [Database Id = 5 Object Id = 9]", "Proc [Database Id = 5 Object Id = 8]");
        var (secretRows, _) = await RunBprAsync(context, BprReader((secretXml, null, null)));
        await BlockedProcessReportCollector.Instance.ApplySupplementalAsync(secretRows, supplemental.CreateDataReader(), context, CancellationToken.None);

        var secret = Assert.Single(secretRows);
        Assert.Equal(SensitiveStatements.PlaceholderText, secret.BlockedSqlText);
        Assert.Contains("usp_other", secret.BlockingSqlText, StringComparison.Ordinal);
        var writer = new StatementScrubRecordingWriter();
        BlockedProcessReportCollector.Instance.WritePayload(secret, writer, context);
        AssertNoNeedle(writer);
    }

    // ── deadlocks: victim_sql_text, deadlock_graph_xml, victim_query_plan_xml ──

    [Fact]
    public async Task Deadlocks_victim_sql_text_deadlock_graph_xml_and_victim_query_plan_xml_AreWithheld()
    {
        var graph = DeadlockGraph(StatementScrubCanary.CanaryStatement, StatementScrubCanary.PlainStatement);
        var context = HeldJudgeContext();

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

        var (first, _) = await RunDeadlocksAsync(HeldJudgeContext(), DeadlockReader((EventTime, graph, null)));
        var stored = new HashSet<(DateTime Time, string Graph)>(
            first.Select(r => DeadlocksCollector.Instance.GetIdentity(r)!.Value));
        var (second, _) = await RunDeadlocksAsync(HeldJudgeContext(), DeadlockReader((EventTime, graph, null)));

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

        var (rows, writer) = await RunDeadlocksAsync(HeldJudgeContext(),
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
            var (again, _) = await RunDeadlocksAsync(HeldJudgeContext(), DeadlockReader((EventTime, truncatedA, null)));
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

        var (rows, _) = await RunDeadlocksAsync(HeldJudgeContext(),
            DeadlockReader((EventTime, truncated, null), (EventTime.AddSeconds(30), truncated, null)));

        Assert.Equal(2, DeadlocksCollector.Instance.DropAlreadyStored(rows,
            new HashSet<(DateTime Time, string Graph)>()).Count);
        var stored = new HashSet<(DateTime Time, string Graph)> { DeadlocksCollector.Instance.GetIdentity(rows[0])!.Value };
        Assert.Single(DeadlocksCollector.Instance.DropAlreadyStored(rows, stored));

        // No victim process id: nothing tells this row apart from another whole-marker row at its time, so it has
        // no identity and is never dropped.
        var (noVictim, _) = await RunDeadlocksAsync(HeldJudgeContext(),
            DeadlockReaderWithVictims((EventTime, truncated, null, "")));
        Assert.Null(DeadlocksCollector.Instance.GetIdentity(noVictim[0]));
    }

    [Fact]
    public async Task Deadlocks_APlainGraph_IsStoredByteForByte_WithTheSameIdentityAcrossRuns()
    {
        var graph = DeadlockGraph(StatementScrubCanary.PlainStatement, StatementScrubCanary.PlainStatement);

        var (rows, _) = await RunDeadlocksAsync(HeldJudgeContext(), DeadlockReader((EventTime, graph, null)));
        var (again, _) = await RunDeadlocksAsync(HeldJudgeContext(), DeadlockReader((EventTime, graph, null)));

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

        var context = HeldJudgeContext();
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

    // ── work: a 4 MB ring buffer of reports and graphs ──

    /// <summary>The size of the baseline run the linearity guards compare against.</summary>
    internal const int SmallBytes = 1_000_000;

    /// <summary>The size of the big run: four times the baseline's. The session memo holds 4,096 verdicts and the 4 MB runs
    /// carry about 2,000 distinct statements, so a BigBytes past about 8 MB fills the memo, values are judged again and the
    /// work arm reads growth that no regression made.</summary>
    internal const int BigBytes = 4_000_000;

    /// <summary>The input a judging run reads: about <paramref name="bytes"/> of blocked-process reports, a fifth of
    /// them carrying the canary statement.</summary>
    internal static (DataTableReader Reader, int Count, int Bytes) BprInput(int bytes)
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

    /// <summary>The input a judging run reads: about <paramref name="bytes"/> of deadlock graphs, a fifth of them
    /// carrying the canary statement.</summary>
    internal static (DataTableReader Reader, int Count, int Bytes) GraphInput(int bytes)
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
    /// budget polls of the document walk, one per node it reads) and the writer for the no-leak check.</summary>
    internal sealed record JudgingRun(
        double Megabytes, int Count, long CharsHandedToJudge, long BudgetPolls, StatementScrubRecordingWriter Writer)
    {
        public double CharsPerMegabyte => CharsHandedToJudge / Megabytes;

        public double PollsPerMegabyte => BudgetPolls / Megabytes;
    }

    /// <summary>A context whose statement filter sessions are the ones <paramref name="newSession"/> builds, each
    /// recorded in <paramref name="sessions"/>. The default session has a budget that cannot run out on a slow runner and
    /// its own timed-out memo, so what it judges depends on the input alone, never on the host's speed or on what an
    /// earlier test remembered.</summary>
    internal static CollectorContext CountedContext(List<SensitiveStatements.Session> sessions, Func<SensitiveStatements.Session>? newSession = null)
    {
        var context = BlockingContext();
        context.ScrubSessionFactory = () =>
        {
            var session = newSession?.Invoke()
                ?? new SensitiveStatements.Session(null, null, TimeSpan.FromHours(1), new SensitiveStatements.TimedOutMemo());
            sessions.Add(session);
            return session;
        };
        return context;
    }

    /// <summary>The kind of session <paramref name="context"/> starts for a read: true when the session
    /// <see cref="CollectorContext.BeginStatementScrub"/> hands out judges against the shared timed-out memo, as the
    /// product's own does, false when a test seam supplies a session with a memo of its own, as <see cref="CountedContext"/>
    /// does. It starts a session the way a collector does and reads the memo that session holds, so it reports what the
    /// product starts and not whether a factory is set.</summary>
    internal static bool StartsTheDefaultSession(CollectorContext context) =>
        ReferenceEquals(context.BeginStatementScrub().TimedOutVerdicts, SensitiveStatements.TimedOutMemo.Shared);

    /// <summary>The work the <paramref name="sessions"/> of one run did, with the run's size and output.</summary>
    internal static JudgingRun CountedRun(
        List<SensitiveStatements.Session> sessions, int count, int bytes, StatementScrubRecordingWriter writer) =>
        new(bytes / 1_000_000.0, count, sessions.Sum(s => s.CharsHandedToJudge), sessions.Sum(s => s.BudgetPolls), writer);

    /// <summary>Judges one blocked-process buffer of about <paramref name="bytes"/>.</summary>
    internal static async Task<JudgingRun> JudgeBprAsync(int bytes, Func<SensitiveStatements.Session>? newSession = null)
    {
        var (reader, count, size) = BprInput(bytes);
        var sessions = new List<SensitiveStatements.Session>();
        var (_, writer) = await RunBprAsync(CountedContext(sessions, newSession), reader);
        return CountedRun(sessions, count, size, writer);
    }

    /// <summary>The deadlock-graph twin of <see cref="JudgeBprAsync"/>.</summary>
    internal static async Task<JudgingRun> JudgeDeadlocksAsync(int bytes, Func<SensitiveStatements.Session>? newSession = null)
    {
        var (reader, count, size) = GraphInput(bytes);
        var sessions = new List<SensitiveStatements.Session>();
        var (_, writer) = await RunDeadlocksAsync(CountedContext(sessions, newSession), reader);
        return CountedRun(sessions, count, size, writer);
    }

    /// <summary>A linear judge measures 0.99 to 1.00 on both counts from a 1 MB run to a 4 MB run; one that re-judges per
    /// value seen, or a walk that revisits nodes, measures about 4.</summary>
    internal const double WorkGrowthLimit = 1.25;

    /// <summary>
    /// The ways the work per megabyte of <paramref name="big"/> is not linear against <paramref name="baseline"/>'s:
    /// characters handed to the judge and budget polls, each compared per megabyte. A counter that stayed at zero is a
    /// failure too, since it would read as a ratio of zero or NaN and pass. Empty when the work is linear.
    /// </summary>
    internal static List<string> WorkGrowthFailures(string label, JudgingRun baseline, JudgingRun big)
    {
        var failures = new List<string>();
        if (baseline.CharsHandedToJudge <= 0 || big.CharsHandedToJudge <= 0)
        {
            failures.Add($"{label}: the judge was handed no characters, so its work is not being counted");
        }

        if (baseline.BudgetPolls <= 0 || big.BudgetPolls <= 0)
        {
            failures.Add($"{label}: the document walk polled its budget never, so its work is not being counted");
        }

        if (failures.Count > 0)
        {
            return failures;
        }

        var chars = big.CharsPerMegabyte / baseline.CharsPerMegabyte;
        if (chars > WorkGrowthLimit)
        {
            failures.Add(
                $"{label}: {big.CharsPerMegabyte:F0} chars handed to the judge per MB at {big.Megabytes:F2} MB against {baseline.CharsPerMegabyte:F0} at {baseline.Megabytes:F2} MB is not linear (x{chars:F2})");
        }

        var polls = big.PollsPerMegabyte / baseline.PollsPerMegabyte;
        if (polls > WorkGrowthLimit)
        {
            failures.Add(
                $"{label}: {big.PollsPerMegabyte:F0} budget polls per MB at {big.Megabytes:F2} MB against {baseline.PollsPerMegabyte:F0} at {baseline.Megabytes:F2} MB is not linear (x{polls:F2})");
        }

        return failures;
    }

    /// <summary>
    /// A blocked-process ring buffer and a deadlock set of about 4 MB each are judged with work LINEAR in their size.
    /// The statement filter's session counts the characters it hands to the judge and the polls its document walk makes
    /// of the budget (one per node it reads). Each is a function of the input alone (the budget cannot run out and the
    /// timed-out memo is private to the session), so a linear judge keeps the per-megabyte work of 4 MB equal to that of
    /// 1 MB, and one that re-judges per value, or walks a document more than a fixed number of times, makes the 4 MB
    /// figure grow with the size. No load can move a count, so this half never flakes. It does not see work outside the
    /// filter, which the clock half does: <see cref="StatementScrubBlockingTimingTests"/> is a pass/fail gate of its own,
    /// unconditional and in the <c>timing</c> collection so no parallel class shares its CPU, and a regression outside the
    /// filter fails there. Both halves gate the guard.
    /// </summary>
    [Fact]
    public async Task ABlockingRingBufferOfAboutFourMegabytes_IsJudgedWithWorkLinearInItsSize()
    {
        await StatementFilterWarmUp.EnsureAsync();

        var reportsBaseline = await JudgeBprAsync(SmallBytes);
        var reportsBig = await JudgeBprAsync(BigBytes);
        var graphsBaseline = await JudgeDeadlocksAsync(SmallBytes);
        var graphsBig = await JudgeDeadlocksAsync(BigBytes);
        foreach (var run in new[] { reportsBaseline, reportsBig, graphsBaseline, graphsBig })
        {
            AssertNoNeedle(run.Writer);
        }

        TestContext.Current.SendDiagnosticMessage(
            $"work: {reportsBig.Count} reports, {reportsBig.CharsHandedToJudge} chars handed to the judge and {reportsBig.BudgetPolls} budget polls "
            + $"(per megabyte, 4 MB against 1 MB: chars x{reportsBig.CharsPerMegabyte / reportsBaseline.CharsPerMegabyte:F2}, polls x{reportsBig.PollsPerMegabyte / reportsBaseline.PollsPerMegabyte:F2}); "
            + $"{graphsBig.Count} graphs, {graphsBig.CharsHandedToJudge} chars and {graphsBig.BudgetPolls} polls "
            + $"(chars x{graphsBig.CharsPerMegabyte / graphsBaseline.CharsPerMegabyte:F2}, polls x{graphsBig.PollsPerMegabyte / graphsBaseline.PollsPerMegabyte:F2})");

        var failures = WorkGrowthFailures("reports", reportsBaseline, reportsBig)
            .Concat(WorkGrowthFailures("graphs", graphsBaseline, graphsBig))
            .ToList();
        Assert.True(failures.Count == 0, string.Join(" | ", failures));
    }

    /// <summary>A session whose judge, for every new value, also judges every value it was handed before (each again
    /// under a name no memo holds), so the work it asks of the budget grows with the square of the values read.</summary>
    internal static SensitiveStatements.Session ReJudgingSession()
    {
        var seen = new List<string>();
        var calls = 0;
        var reJudging = false;
        SensitiveStatements.Session? session = null;

        SensitiveStatements.Verdict Judge(string text)
        {
            if (reJudging)
            {
                return SensitiveStatements.Verdict.Clean;
            }

            calls++;
            reJudging = true;
            try
            {
                foreach (var earlier in seen)
                {
                    session!.Text(earlier + calls.ToString(System.Globalization.CultureInfo.InvariantCulture));
                }
            }
            finally
            {
                reJudging = false;
            }

            seen.Add(text);
            return SensitiveStatements.Verdict.Clean;
        }

        session = new SensitiveStatements.Session(Judge, null, TimeSpan.FromHours(1), new SensitiveStatements.TimedOutMemo());
        return session;
    }

    /// <summary>
    /// The work check is red for a judge that re-judges earlier values. The same check, the same collectors and the same
    /// counters that gate the real filter run against <see cref="ReJudgingSession"/> at a quarter and a full megabyte,
    /// and the characters it hands to its budget grow about four times per megabyte: the check names that growth. It is
    /// a count, so the result does not depend on the host.
    /// </summary>
    [Fact]
    public async Task AJudgeThatReJudgesEarlierValues_FailsTheWorkGrowthCheck()
    {
        const int Quarter = SmallBytes / 4;

        var reportsBaseline = await JudgeBprAsync(Quarter, ReJudgingSession);
        var reportsBig = await JudgeBprAsync(SmallBytes, ReJudgingSession);
        var graphsBaseline = await JudgeDeadlocksAsync(Quarter, ReJudgingSession);
        var graphsBig = await JudgeDeadlocksAsync(SmallBytes, ReJudgingSession);

        var reports = WorkGrowthFailures("reports", reportsBaseline, reportsBig);
        var graphs = WorkGrowthFailures("graphs", graphsBaseline, graphsBig);

        Assert.Contains(reports, f => f.Contains("chars handed to the judge", StringComparison.Ordinal));
        Assert.Contains(graphs, f => f.Contains("chars handed to the judge", StringComparison.Ordinal));
        Assert.True(
            reportsBig.CharsPerMegabyte > 2 * reportsBaseline.CharsPerMegabyte,
            $"{reportsBig.CharsPerMegabyte:F0} chars per MB against {reportsBaseline.CharsPerMegabyte:F0}: the re-judging session did not grow the work");
    }

    /// <summary>The check is not red for work that is linear: a judge that hands each value to its budget once, and the
    /// walk's one poll per node, keep the per-megabyte counts of a quarter megabyte and a full megabyte equal.</summary>
    [Fact]
    public async Task ALinearJudge_PassesTheWorkGrowthCheck_AtTheSizesTheSelfTestUses()
    {
        const int Quarter = SmallBytes / 4;

        var baseline = await JudgeBprAsync(Quarter);
        var big = await JudgeBprAsync(SmallBytes);

        var failures = WorkGrowthFailures("reports", baseline, big);

        Assert.True(failures.Count == 0, string.Join(" | ", failures));
    }

    /// <summary>A session whose judge, for every value it is handed, also has the session walk a one-node document once
    /// for each value it was handed before. The walk is revisited, so the polls it makes of the budget grow with the
    /// square of the values read, while the characters handed to the judge stay linear (the document holds no value).</summary>
    internal static SensitiveStatements.Session RevisitingSession()
    {
        var valuesSeen = 0;
        SensitiveStatements.Session? session = null;

        SensitiveStatements.Verdict Judge(string text)
        {
            for (var earlier = 0; earlier < valuesSeen; earlier++)
            {
                session!.Xml("<v/>");
            }

            valuesSeen++;
            return SensitiveStatements.Verdict.Clean;
        }

        session = new SensitiveStatements.Session(Judge, null, TimeSpan.FromHours(1), new SensitiveStatements.TimedOutMemo());
        return session;
    }

    /// <summary>
    /// The polls arm is red for a walk that revisits nodes. The same check, collectors and counters that gate the real
    /// filter run against <see cref="RevisitingSession"/> at a quarter and a full megabyte, and the check names the budget
    /// polls and only the polls: the characters handed to the judge stay linear. It is a count, so the result does not
    /// depend on the host.
    /// </summary>
    [Fact]
    public async Task AWalkThatRevisitsNodes_FailsTheWorkGrowthCheckOnPollsAlone()
    {
        const int Quarter = SmallBytes / 4;

        var reportsBaseline = await JudgeBprAsync(Quarter, RevisitingSession);
        var reportsBig = await JudgeBprAsync(SmallBytes, RevisitingSession);
        var graphsBaseline = await JudgeDeadlocksAsync(Quarter, RevisitingSession);
        var graphsBig = await JudgeDeadlocksAsync(SmallBytes, RevisitingSession);

        foreach (var failures in new[]
        {
            WorkGrowthFailures("reports", reportsBaseline, reportsBig),
            WorkGrowthFailures("graphs", graphsBaseline, graphsBig),
        })
        {
            var failure = Assert.Single(failures);
            Assert.Contains("budget polls", failure, StringComparison.Ordinal);
        }

        Assert.True(
            reportsBig.PollsPerMegabyte > 2 * reportsBaseline.PollsPerMegabyte,
            $"{reportsBig.PollsPerMegabyte:F0} polls per MB against {reportsBaseline.PollsPerMegabyte:F0}: the revisiting session did not grow the walk");
    }

    // ---- the check itself, on synthetic runs: no collector, no clock ----

    private static JudgingRun SyntheticRun(double megabytes, long chars, long polls) =>
        new(megabytes, 1, chars, polls, new StatementScrubRecordingWriter());

    /// <summary>A 1 MB run of 85,000 characters and 60,000 polls, and a 4 MB run with the same work per megabyte.</summary>
    private static readonly JudgingRun LinearBaseline = SyntheticRun(1.0, 85_000, 60_000);

    private static readonly JudgingRun LinearBig = SyntheticRun(4.0, 340_000, 240_000);

    [Fact]
    public void WorkThatGrowsInStepWithTheSize_PassesTheWorkGrowthCheck()
    {
        Assert.Empty(WorkGrowthFailures("reports", LinearBaseline, LinearBig));
    }

    [Fact]
    public void PollsPerMegabyteThatGrowFourTimes_FailTheWorkGrowthCheckOnPollsAlone()
    {
        var failure = Assert.Single(WorkGrowthFailures("reports", LinearBaseline, SyntheticRun(4.0, 340_000, 960_000)));

        Assert.Contains("budget polls", failure, StringComparison.Ordinal);
    }

    [Fact]
    public void CharsPerMegabyteThatGrowFourTimes_FailTheWorkGrowthCheckOnCharsAlone()
    {
        var failure = Assert.Single(WorkGrowthFailures("reports", LinearBaseline, SyntheticRun(4.0, 1_360_000, 240_000)));

        Assert.Contains("chars handed to the judge", failure, StringComparison.Ordinal);
    }

    [Fact]
    public void BothCountsGrowingFourTimes_FailTheWorkGrowthCheckOnBoth()
    {
        var failures = WorkGrowthFailures("reports", LinearBaseline, SyntheticRun(4.0, 1_360_000, 960_000));

        Assert.Equal(2, failures.Count);
        Assert.Contains(failures, f => f.Contains("chars handed to the judge", StringComparison.Ordinal));
        Assert.Contains(failures, f => f.Contains("budget polls", StringComparison.Ordinal));
    }

    /// <summary>The limit is 1.25 per megabyte: a growth of 1.24 passes and one of 1.26 fails, on either count.</summary>
    [Fact]
    public void AGrowthJustUnderTheLimitPasses_AndJustOverItFails()
    {
        Assert.Empty(WorkGrowthFailures("reports", LinearBaseline, SyntheticRun(4.0, 340_000 * 124 / 100, 240_000 * 124 / 100)));

        var chars = Assert.Single(WorkGrowthFailures("reports", LinearBaseline, SyntheticRun(4.0, 340_000 * 126 / 100, 240_000)));
        Assert.Contains("chars handed to the judge", chars, StringComparison.Ordinal);

        var polls = Assert.Single(WorkGrowthFailures("reports", LinearBaseline, SyntheticRun(4.0, 340_000, 240_000 * 126 / 100)));
        Assert.Contains("budget polls", polls, StringComparison.Ordinal);
    }

    /// <summary>A counter that stayed at zero is a failure of its own, whichever run it stayed at zero in, and it names
    /// the characters and not the polls: a ratio of zero would otherwise read as no growth.</summary>
    [Fact]
    public void ACharsCounterThatStayedAtZero_FailsAsNotCounted_ForEitherRun()
    {
        foreach (var (baseline, big) in new[]
        {
            (SyntheticRun(1.0, 0, 60_000), LinearBig),
            (LinearBaseline, SyntheticRun(4.0, 0, 240_000)),
            (SyntheticRun(1.0, 0, 60_000), SyntheticRun(4.0, 0, 240_000)),
        })
        {
            var failure = Assert.Single(WorkGrowthFailures("reports", baseline, big));
            Assert.Contains("handed no characters", failure, StringComparison.Ordinal);
        }
    }

    /// <summary>The twin for the polls: a walk that never polled its budget is not being counted.</summary>
    [Fact]
    public void APollsCounterThatStayedAtZero_FailsAsNotCounted_ForEitherRun()
    {
        foreach (var (baseline, big) in new[]
        {
            (SyntheticRun(1.0, 85_000, 0), LinearBig),
            (LinearBaseline, SyntheticRun(4.0, 340_000, 0)),
            (SyntheticRun(1.0, 85_000, 0), SyntheticRun(4.0, 340_000, 0)),
        })
        {
            var failure = Assert.Single(WorkGrowthFailures("reports", baseline, big));
            Assert.Contains("polled its budget never", failure, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void BothCountersAtZero_FailOnBothAsNotCounted()
    {
        var failures = WorkGrowthFailures("reports", SyntheticRun(1.0, 0, 0), SyntheticRun(4.0, 0, 0));

        Assert.Equal(2, failures.Count);
        Assert.Contains(failures, f => f.Contains("handed no characters", StringComparison.Ordinal));
        Assert.Contains(failures, f => f.Contains("polled its budget never", StringComparison.Ordinal));
    }
}
