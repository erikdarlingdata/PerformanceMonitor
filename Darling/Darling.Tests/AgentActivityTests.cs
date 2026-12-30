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
using System.Threading;
using System.Threading.Tasks;
using System.Xml.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>#14086: the agent activity session's filter, and the read of its files.</summary>
public sealed class AgentActivityTests
{
    private static readonly string Session =
        AlwaysOnXeSessions.OwnNameFor(LongQueryCompletionsCollector.DarlingProduct, "0123abcd", AlwaysOnXeSessionKind.AgentActivity);

    private static readonly string File = AgentActivityXeSession.TargetFile(Session, isAwsRds: false);

    private static readonly AgentLogin[] Logins = [new(7, "agent_a"), new(8, "O'Agent")];

    [Fact]
    public void TheSession_FiltersOnTheMarkedLogins_WithTheirNamesEscaped()
    {
        var sql = AgentActivityXeSession.BuildCreateSql(Session, ["O'Agent]", "agent_a", "agent_a"], isAwsRds: false);

        Assert.Contains("[PerformanceMonitor_Darling_0123abcd_AgentActivity]", sql, StringComparison.Ordinal);
        Assert.Contains("N'O''Agent]'", sql, StringComparison.Ordinal);
        Assert.Equal(["O'Agent]", "agent_a"], AgentActivityXeSession.LoginNamesIn(AgentActivityXeSession.BuildPredicate(["agent_a", "O'Agent]"])));
        Assert.Throws<ArgumentException>(() => AgentActivityXeSession.BuildCreateSql(Session, [], isAwsRds: false));
        Assert.Throws<ArgumentException>(() => AgentActivityXeSession.BuildStartSql("PerformanceMonitor_AgentActivity"));
    }

    [Fact]
    public void ASession_IsReplaced_WhenEitherEventsLoginsDiffer()
    {
        static string Catalog(params string[] names) => "(" + string.Join(" OR ", names.Select(n =>
            $"[sqlserver].[session_server_principal_name]=N'{n.Replace("'", "''", StringComparison.Ordinal)}'")) + ")";
        static AgentActivitySessionState Both(string? batch, string? rpc, string error = "([severity]>=(14) AND ([sqlserver].[session_server_principal_name]=N'O''Agent' OR [sqlserver].[session_server_principal_name]=N'agent_a'))") =>
            new(new Dictionary<string, string?> { ["sql_batch_completed"] = batch, ["rpc_completed"] = rpc, ["error_reported"] = error }, [File], IsRunning: true);
        string[] wanted = ["agent_a", "O'Agent"];
        var same = Catalog("O'Agent", "agent_a");

        Assert.Equal(AgentActivitySessionStep.Create, AgentActivityXeSession.StepFor(null, File, wanted));
        Assert.Equal(AgentActivitySessionStep.None, AgentActivityXeSession.StepFor(Both(same, same), File, wanted));
        Assert.Equal(AgentActivitySessionStep.Start, AgentActivityXeSession.StepFor(Both(same, same) with { IsRunning = false }, File, wanted));
        Assert.Equal(AgentActivitySessionStep.Recreate, AgentActivityXeSession.StepFor(Both(same, Catalog("agent_a")), File, wanted));
        Assert.Equal(AgentActivitySessionStep.Recreate, AgentActivityXeSession.StepFor(Both(same, null), File, wanted));
        Assert.Equal(AgentActivitySessionStep.Recreate, AgentActivityXeSession.StepFor(new(new Dictionary<string, string?> { ["rpc_completed"] = same }, [File], IsRunning: true), File, wanted));

        /* The names are all there, and another condition narrows what the session captures. */
        Assert.Equal(AgentActivitySessionStep.Recreate, AgentActivityXeSession.StepFor(Both(same, $"({same} AND [duration]>(1000000))"), File, wanted));
        Assert.Equal(AgentActivitySessionStep.Recreate, AgentActivityXeSession.StepFor(Both(same, same, same), File, wanted));
        Assert.Equal(AgentActivitySessionStep.Recreate, AgentActivityXeSession.StepFor(Both(same, same, $"([severity]>=(20) AND {same})"), File, wanted));

        /* The read looks only at the files of the session's own name. */
        Assert.Equal(AgentActivitySessionStep.None, AgentActivityXeSession.StepFor(Both(same, same) with { Targets = [File.ToUpperInvariant()] }, File, wanted));
        foreach (var targets in new string?[][] { [], [null], ["elsewhere.xel"], [File, null] })
        {
            Assert.Equal(AgentActivitySessionStep.Recreate, AgentActivityXeSession.StepFor(Both(same, same) with { Targets = targets }, File, wanted));
        }

        /* A finding compares with the logins of the last run, so a changed set of marks is none. */
        Assert.Null(AgentActivityXeSession.FindingFor(Both(same, same), File, wanted));
        Assert.Null(AgentActivityXeSession.FindingFor(null, File, []));
        Assert.NotNull(AgentActivityXeSession.FindingFor(null, File, wanted));
        Assert.NotNull(AgentActivityXeSession.FindingFor(Both(same, same) with { IsRunning = false }, File, wanted));
        Assert.NotNull(AgentActivityXeSession.FindingFor(Both(same, Catalog("agent_a")), File, wanted));

        /* The session is as another registration of the instance left it. */
        var (mine, theirs) = (AgentActivityXeSession.BuildPredicate(["agent_a"]), AgentActivityXeSession.BuildPredicate(wanted));
        Assert.NotNull(DarlingAgentActivitySession.FindingFor(Both(same, same), File, [mine]));
        Assert.Null(DarlingAgentActivitySession.FindingFor(Both(same, same), File, [mine, theirs]));
        Assert.NotNull(DarlingAgentActivitySession.FindingFor(null, File, [mine, theirs]));
    }

    [Fact]
    public async Task AnEvent_IsMappedByTheLoginsOfItsOwnFile()
    {
        var ct = TestContext.Current.CancellationToken;
        AgentLogin[] before = [new(7, "agent_a"), new(8, "gone")];
        AgentLogin[] after = [new(7, "agent_new"), new(9, "agent_a"), new(10, "theirs", StoredElsewhere: true)];
        var periods = AgentLoginPeriod.With(AgentLoginPeriod.With([], before, null), after, new(200, default));
        Assert.False(AgentLoginPeriod.NeedsPeriod(AgentActivityReplicas.Parse(On(periods).Serialize()).Current.Periods, after));

        var context = Context(after);
        context.AgentActivityReplicas = On(periods);
        (string, long, string) In(string file, long offset, string login) => (file, offset, Event("sql_batch_completed", login, login));
        var rows = await ReadAsync(context, ct,
            In("s_0_100.xel", 1, "agent_a"), In("s_0_100.xel", 2, "gone"),
            /* Another registration put the new name in the filter before this one recorded it. */
            In("s_0_150.xel", 1, "agent_new"), In("s_0_150.xel", 1, "theirs"),
            In("s_0_200.xel", 1, "agent_a"), In("s_0_300.xel", 1, "agent_new"));

        Assert.Equal([7L, 8L, 7L, 9L, 7L], rows.Select(static r => r.IdentityId));
        var left = Assert.Single(Stored(context.StagedItemState).Periods);
        Assert.Equal(200L, left.FromFile);
    }

    [Fact]
    public async Task AChangeOfMark_CountsFromItsTime_WhenTheSessionStays()
    {
        var ct = TestContext.Current.CancellationToken;
        AgentLogin[] before = [new(7, "agent_a"), new(20, "agent_b", StoredElsewhere: true)];
        AgentLogin[] after = [new(9, "agent_a"), new(8, "agent_b")];
        var periods = AgentLoginPeriod.With(AgentLoginPeriod.With([], before, null), after, new(200, new DateTime(2030, 1, 2, 4, 0, 0)));

        var context = Context(after);
        context.AgentActivityReplicas = AgentActivityReplicas.Parse(On(periods).Serialize());
        (string, long, string) At(string file, long offset, string login, int hour) =>
            (file, offset, Event("sql_batch_completed", login, login, time: $"2030-01-02T{hour:00}:30:00.000Z"));
        var rows = await ReadAsync(context, ct,
            At("s_0_200.xel", 1, "agent_a", 3), At("s_0_200.xel", 1, "agent_a", 4),
            /* The other registration can have stopped storing this login before this one recorded its own mark. */
            At("s_0_200.xel", 2, "agent_b", 3),
            /* A buffered event reaches the next file. */
            At("s_0_300.xel", 1, "agent_a", 3), At("s_0_300.xel", 1, "agent_a", 5));

        Assert.Equal([7L, 9L, 8L, 7L, 9L], rows.Select(static r => r.IdentityId));

        /* The cap leaves the second buffer of the next file, with an event from before the change, to the next run. */
        var state = new Dictionary<string, string> { [AgentActivityCollector.ReplicasStateKey] = On(periods).Serialize() };
        async Task<IEnumerable<long>> NextRunAsync(params (string, long, string)[] events)
        {
            var next = Context(after, state);
            var stored = await ReadAsync(next, ct, events);
            foreach (var (key, value) in next.StagedItemState)
            {
                state[key] = value;
            }

            return stored.Select(static r => r.IdentityId).Distinct();
        }

        /* A file from before the period: this registration's event once the login's owner stopped, and the owner's while it still reads. */
        var earlier = Context(after);
        earlier.AgentActivityReplicas = On(periods);
        Assert.Equal([8L], (await ReadAsync(earlier, ct, At("s_0_100.xel", 1, "agent_b", 3))).Select(static r => r.IdentityId));
        earlier.AgentActivityReplicas = On(periods);
        earlier.AgentActivityOtherPeriods = [[new(0, [new(20, "agent_b")]), new(200, [new(8, "agent_b", StoredElsewhere: true)])]];
        Assert.Empty(await ReadAsync(earlier, ct, At("s_0_100.xel", 1, "agent_b", 3)));

        var late = At("s_0_300.xel", 2, "agent_a", 3);
        Assert.Equal([9L], await NextRunAsync([.. Enumerable.Repeat(At("s_0_300.xel", 1, "agent_a", 5), AgentActivityCollector.MaxEventsPerRun - 1), late]));
        Assert.Equal([7L], await NextRunAsync(late));

        /* A file after that one means that it is read to its end, and the earlier marks go. */
        Assert.Equal([9L], await NextRunAsync(At("s_0_400.xel", 1, "agent_a", 5)));
        Assert.Equal(200L, Assert.Single(Stored(state).Periods).FromFile);
    }

    [Fact]
    public void WithNoMarkedLogin_TheRunDropsTheSession_AndReadsNoFile()
    {
        var sql = AgentActivityCollector.Instance.BuildQuery(Context([])).Text;

        Assert.Contains($"DROP EVENT SESSION [{Session}] ON SERVER", sql, StringComparison.Ordinal);
        Assert.DoesNotContain("fn_xe_file_target_read_file", sql, StringComparison.Ordinal);
    }

    [Fact]
    public void AnEvent_IsMappedToItsIdentity_WithItsRequestTag()
    {
        var text = new string('x', AttentionCollector.MaxStatementTextLength + 10);
        var row = AgentActivityCollector.Parse(Event("sql_batch_completed", "O'Agent", text, app: "agent request:42"), static _ => Logins, static t => t)!;

        Assert.Equal((8L, "batch", "42", "app", "host", 5L, 1200L), (row.IdentityId, row.EventType, row.RequestTag, row.DatabaseName, row.ClientHostName, row.RowCount, row.DurationMicroseconds));
        Assert.Equal(new DateTime(2030, 1, 2, 3, 4, 5, 678), row.EventTime);
        Assert.Equal(AttentionCollector.MaxStatementTextLength, row.StatementText!.Length);

        var rpc = AgentActivityCollector.Parse(Event("rpc_completed", "agent_a", "exec dbo.p", objectName: "p"), static _ => Logins, static t => t)!;
        Assert.Equal((7L, "rpc", "p", "exec dbo.p", null), (rpc.IdentityId, rpc.EventType, rpc.ObjectName, rpc.StatementText, rpc.RequestTag));

        Assert.Null(AgentActivityCollector.Parse(Event("rpc_completed", "agent_a", "exec sp_reset_connection", objectName: "sp_reset_connection"), static _ => Logins, static t => t));
        Assert.Null(AgentActivityCollector.Parse(Event("sql_batch_completed", "someone_else", "SELECT 1"), static _ => Logins, static t => t));
    }

    [Fact]
    public void AnError_IsARowOfItsOwnKind_WithItsNumberAndMessage()
    {
        const string xml = @"<event name=""error_reported"" package=""sqlserver"" timestamp=""2030-01-02T03:04:05.678Z""><data name=""error_number""><value>229</value></data><data name=""severity""><value>14</value></data><data name=""state""><value>5</value></data><data name=""message""><value>The SELECT permission was denied on the object 't'.</value></data><action name=""session_server_principal_name""><value>agent_a</value></action></event>";
        var row = AgentActivityCollector.Parse(xml, static _ => Logins, static t => t)!;

        Assert.Equal((7L, "error", "Error 229, severity 14, state 5: The SELECT permission was denied on the object 't'."), (row.IdentityId, row.EventType, row.StatementText));
        Assert.Equal((null, null), (row.RowCount, row.DurationMicroseconds));
    }

    [Fact]
    public void AFaultThatGoesOn_KeepsItsFirstTime_AndIsNewsAgainAfterARepair()
    {
        var start = new DateTime(2030, 1, 2, 3, 4, 5, DateTimeKind.Utc);
        var first = AgentActivityFinding.After(null, "no | session", isStanding: true, start)!;

        Assert.Equal(first, AgentActivityFinding.Parse(first.ToString()));
        Assert.Null(AgentActivityFinding.After(first, "no | session", isStanding: true, start.AddHours(1)));
        var repaired = AgentActivityFinding.After(first, null, isStanding: false, start.AddHours(2))!;
        Assert.Equal((start, false), (repaired.FoundUtc, repaired.IsStanding));
        Assert.Null(AgentActivityFinding.After(repaired, null, isStanding: false, start.AddHours(3)));
        Assert.Equal(start.AddHours(4), AgentActivityFinding.After(repaired, "no | session", isStanding: true, start.AddHours(4))!.FoundUtc);
    }

    [Fact]
    public async Task ARead_ResumesAfterTheLastBufferItFinished()
    {
        var ct = TestContext.Current.CancellationToken;
        var context = Context(Logins);
        var mine = Event("sql_batch_completed", "agent_a", "SELECT 1");
        var rows = await ReadAsync(context, ct, ("f1", 512, mine), ("f1", 1024, Event("sql_batch_completed", "someone_else", "SELECT 2")));

        /* The bookmark passes a buffer that stored nothing. */
        Assert.Single(rows);
        Assert.Equal(new AgentActivityCollector.Bookmark("f1", 1024), AgentActivityCollector.Bookmark.Parse(Stored(context.StagedItemState).Bookmark));

        var next = AgentActivityCollector.Instance.BuildQuery(Context(Logins, state: new(context.StagedItemState)));
        Assert.Equal("f1", next.Parameters.Single(p => p.Name == "@bookmark_file").Value);
        Assert.Equal(1024L, next.Parameters.Single(p => p.Name == "@bookmark_offset").Value);
    }

    [Fact]
    public async Task AReadTheCapCuts_LeavesTheUnfinishedBufferToTheNextRun()
    {
        var ct = TestContext.Current.CancellationToken;
        var context = Context(Logins);
        var mine = Event("sql_batch_completed", "agent_a", "SELECT 1");
        var events = Enumerable.Range(0, AgentActivityCollector.MaxEventsPerRun).Select(i => ("f1", i < 3 ? 512L : 1024L, mine)).ToArray();

        Assert.Equal(3, (await ReadAsync(context, ct, events)).Count);
        Assert.Equal("512|f1", Stored(context.StagedItemState).Bookmark);
    }

    [Fact]
    public async Task AReadThatCouldNotResume_LeavesItToTheStoredRowsWhatIsNew()
    {
        var ct = TestContext.Current.CancellationToken;
        var context = Context(Logins);
        context.AgentActivityReplicas = On([], newestEvent: new DateTime(2030, 1, 2, 3, 4, 5, 678), bookmark: "2048|f1");
        using var refused = Table();
        using var all = Table(("f1", 512, Event("sql_batch_completed", "agent_a", "old"), false),
            ("f1", 512, Event("sql_batch_completed", "agent_a", "new", time: "2030-01-02T03:04:06.000Z"), false));
        using var reader = new DataTableReader([refused, all]);

        Assert.Equal(["old", "new"], (await AgentActivityCollector.Instance.ReadAsync(reader, context, ct)).Select(static r => r.StatementText));
        Assert.Equal("2048|f1", Stored(context.StagedItemState).RereadTo);
    }

    private static CollectorContext Context(AgentLogin[] logins, Dictionary<string, string>? state = null) => new()
    {
        ServerId = 1, ServerName = "s", CollectionTime = new DateTime(2030, 1, 2), Deltas = new CollectorDeltaCalculator(),
        AlwaysOnSessionName = Session, AgentLogins = logins, State = state ?? CollectorContext.NoState,
        AgentActivityReplicas = AgentActivityReplicas.Parse(state?.GetValueOrDefault(AgentActivityCollector.ReplicasStateKey)),
    };

    private static AgentActivityReplicas On(IReadOnlyList<AgentLoginPeriod> periods, DateTime? newestEvent = null, string? bookmark = null) =>
        AgentActivityReplicas.None.Reach("a").WithCurrent(new("a", bookmark, newestEvent, periods));

    private static AgentActivityReplica Stored(IReadOnlyDictionary<string, string> state) =>
        AgentActivityReplicas.Parse(state[AgentActivityCollector.ReplicasStateKey]).Current;

    private static async Task<List<AgentActivityCollector.Row>> ReadAsync(CollectorContext context, CancellationToken ct, params (string File, long Offset, string Xml)[] events)
    {
        using var table = Table(events.Select(static e => (e.File, e.Offset, e.Xml, true)).ToArray());
        using var reader = table.CreateDataReader();
        return await AgentActivityCollector.Instance.ReadAsync(reader, context, ct);
    }

    private static DataTable Table(params (string File, long Offset, string Xml, bool Resumed)[] events)
    {
        var table = new DataTable();
        table.Columns.Add("file_name", typeof(string));
        table.Columns.Add("file_offset", typeof(long));
        table.Columns.Add("event_data", typeof(string));
        table.Columns.Add("is_resumed", typeof(bool));
        foreach (var e in events)
        {
            table.Rows.Add(e.File, e.Offset, e.Xml, e.Resumed);
        }

        return table;
    }

    internal static string Event(
        string name, string login, string text, string app = "agent", string? objectName = null, string time = "2030-01-02T03:04:05.678Z", string? effectiveLogin = null)
    {
        static XElement Value(string kind, string name, object value) => new(kind, new XAttribute("name", name), new XElement("value", value));
        return new XElement("event", new XAttribute("name", name), new XAttribute("package", "sqlserver"), new XAttribute("timestamp", time),
            Value("data", "duration", 1200),
            Value("data", "row_count", 5),
            Value("data", name == "rpc_completed" ? "statement" : "batch_text", text),
            objectName is null ? null : Value("data", "object_name", objectName),
            Value("action", "client_app_name", app),
            Value("action", "client_hostname", "host"),
            Value("action", "database_name", "app"),
            Value("action", "server_principal_name", effectiveLogin ?? login),
            Value("action", "session_id", 60),
            Value("action", "session_server_principal_name", login)).ToString(SaveOptions.DisableFormatting);
    }
}
