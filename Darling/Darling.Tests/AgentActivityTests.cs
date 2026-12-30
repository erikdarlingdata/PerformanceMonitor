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
using Xunit;

namespace Darling.Tests;

/// <summary>#14086: the agent activity session's filter, and the read of its files.</summary>
public sealed class AgentActivityTests
{
    private static readonly string Session =
        AlwaysOnXeSessions.OwnNameFor(LongQueryCompletionsCollector.DarlingProduct, "0123abcd", AlwaysOnXeSessionKind.AgentActivity);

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
        static string Catalog(params string[] names) => string.Join(" OR ", names.Select(n =>
            $"([sqlserver].[equal_i_sql_unicode_string]([sqlserver].[session_server_principal_name],N'{n.Replace("'", "''", StringComparison.Ordinal)}'))"));
        static Dictionary<string, string?> Both(string? batch, string? rpc) => new() { ["sql_batch_completed"] = batch, ["rpc_completed"] = rpc };
        string[] wanted = ["agent_a", "O'Agent"];
        var same = Catalog("O'Agent", "agent_a");

        Assert.Equal(AgentActivitySessionStep.Create, AgentActivityXeSession.StepFor(null, false, wanted));
        Assert.Equal(AgentActivitySessionStep.None, AgentActivityXeSession.StepFor(Both(same, same), true, wanted));
        Assert.Equal(AgentActivitySessionStep.Start, AgentActivityXeSession.StepFor(Both(same, same), false, wanted));
        Assert.Equal(AgentActivitySessionStep.Recreate, AgentActivityXeSession.StepFor(Both(same, Catalog("agent_a")), true, wanted));
        Assert.Equal(AgentActivitySessionStep.Recreate, AgentActivityXeSession.StepFor(Both(same, null), true, wanted));
        Assert.Equal(AgentActivitySessionStep.Recreate, AgentActivityXeSession.StepFor(new Dictionary<string, string?> { ["rpc_completed"] = same }, true, wanted));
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
        var row = AgentActivityCollector.Parse(Event("sql_batch_completed", "O'Agent", text, app: "agent request:42"), Logins, static t => t)!;

        Assert.Equal((8L, "42", "app", "host", 5L, 1200L), (row.IdentityId, row.RequestTag, row.DatabaseName, row.ClientHostName, row.RowCount, row.DurationMicroseconds));
        Assert.Equal(new DateTime(2030, 1, 2, 3, 4, 5, 678), row.EventTime);
        Assert.Equal(AttentionCollector.MaxStatementTextLength, row.StatementText!.Length);

        var rpc = AgentActivityCollector.Parse(Event("rpc_completed", "agent_a", "exec dbo.p", objectName: "p"), Logins, static t => t)!;
        Assert.Equal((7L, "p", "exec dbo.p", null), (rpc.IdentityId, rpc.ObjectName, rpc.StatementText, rpc.RequestTag));

        Assert.Null(AgentActivityCollector.Parse(Event("rpc_completed", "agent_a", "exec sp_reset_connection", objectName: "sp_reset_connection"), Logins, static t => t));
        Assert.Null(AgentActivityCollector.Parse(Event("sql_batch_completed", "someone_else", "SELECT 1"), Logins, static t => t));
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
        Assert.Equal(new AgentActivityCollector.Bookmark("f1", 1024), AgentActivityCollector.Bookmark.Parse(context.StagedItemState[AgentActivityCollector.BookmarkStateKey]));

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
        Assert.Equal("512|f1", context.StagedItemState[AgentActivityCollector.BookmarkStateKey]);
    }

    [Fact]
    public async Task AReadThatCouldNotResume_SkipsEventsAlreadyStored()
    {
        var ct = TestContext.Current.CancellationToken;
        var context = Context(Logins, watermark: new DateTime(2030, 1, 2, 3, 4, 5, 678));
        using var refused = Table();
        using var all = Table(("f1", 512, Event("sql_batch_completed", "agent_a", "old"), false),
            ("f1", 512, Event("sql_batch_completed", "agent_a", "new", time: "2030-01-02T03:04:06.000Z"), false));
        using var reader = new DataTableReader([refused, all]);

        Assert.Equal("new", Assert.Single(await AgentActivityCollector.Instance.ReadAsync(reader, context, ct)).StatementText);
    }

    private static CollectorContext Context(AgentLogin[] logins, Dictionary<string, string>? state = null, DateTime? watermark = null) => new()
    {
        ServerId = 1, ServerName = "s", CollectionTime = new DateTime(2030, 1, 2), Deltas = new CollectorDeltaCalculator(),
        AlwaysOnSessionName = Session, AgentLogins = logins, State = state ?? CollectorContext.NoState, Watermark = watermark,
    };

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

    private static string Event(string name, string login, string text, string app = "agent", string? objectName = null, string time = "2030-01-02T03:04:05.678Z")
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
            Value("action", "server_principal_name", login),
            Value("action", "session_id", 60),
            Value("action", "session_server_principal_name", login)).ToString(SaveOptions.DisableFormatting);
    }
}
