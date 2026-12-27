/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Text.Json;
using System.Threading.Tasks;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#13228: the log of a Google server, put together again from the separate entries that Google Cloud Logging returns.</summary>
public sealed class GoogleLogReaderTests
{
    private const string Token = GoogleCloudClientTests.TokenText;
    private static readonly DateTime Now = new(2026, 12, 24, 10, 0, 0, DateTimeKind.Utc);
    private static readonly DateTime To = Now - GoogleLogReader.Lateness;
    private static readonly DateTime At = To.AddMinutes(-10);

    private static GoogleResourceName Name(bool alloyDb)
        => GoogleResourceSettings.Parse(alloyDb ? GoogleCloudClientTests.AlloyDb : GoogleCloudClientTests.CloudSql)!;

    private static GoogleLogFormat Format(bool alloyDb) => new(
        true, alloyDb ? "%m [%p][%b]: [%l-1] db=%d,user=%u " : "%m [%p]: [%l-1] db=%d,user=%u,host=%h ", PgLogErrorVerbosity.Default);

    private static (DateTime Time, string Text) Line(
        bool alloyDb, DateTime time, int pid, int counter, string labelAndText, string user = "app", string? mark = null, double filedAfter = 0)
    {
        var stamp = time.ToString("yyyy-MM-dd HH:mm:ss.fff", CultureInfo.InvariantCulture) + " UTC";
        if (mark is not null)
        {
            labelAndText = labelAndText.Replace(":  ", ":  [" + mark + "]  ", StringComparison.Ordinal);
        }

        return (time.AddSeconds(filedAfter), alloyDb
            ? $"{stamp} [{pid}][client backend]: [{counter}-1] db=orders,user={user} {labelAndText}"
            : $"{stamp} [{pid}]: [{counter}-1] db=orders,user={user},host=10.0.0.9 {labelAndText}");
    }

    private static (DateTime Time, string Text) Plan(DateTime time, int pid, string json, string user = "app")
    {
        var (filed, text) = Line(false, time, pid, 1, "LOG:  duration: 12.5 ms  plan:", user);
        return (filed, text + "\n" + json);
    }

    private static string Page(IEnumerable<(DateTime Time, string Text)> lines, string? next = null) => JsonSerializer.Serialize(new
    {
        entries = lines.Select(line => new { timestamp = line.Time.ToString("yyyy-MM-dd'T'HH:mm:ss.fffffff'Z'", CultureInfo.InvariantCulture), textPayload = line.Text }),
        nextPageToken = next,
    });

    private static Task<GoogleLogRead> Read(
        GoogleCloudClientTests.FakeHandler handler, GoogleLogPart part, bool alloyDb = false, DateTime? position = null, GoogleLogFormat? format = null)
        => GoogleLogReader.ReadAsync(
            new GoogleCloudClient(new HttpClient(handler), new GoogleCloudClientTests.FakeToken().Get, GoogleCloudClient.RequestTimeout),
            Token, Name(alloyDb), part, position, Now, format ?? Format(alloyDb), TestContext.Current.CancellationToken);

    private static Task<GoogleLogRead> Read(GoogleLogPart part, bool alloyDb, params (DateTime Time, string Text)[] lines)
        => Read(part, alloyDb, Format(alloyDb), lines);

    private static Task<GoogleLogRead> Read(GoogleLogPart part, bool alloyDb, GoogleLogFormat format, (DateTime Time, string Text)[] lines)
        => Read(new GoogleCloudClientTests.FakeHandler(_ => GoogleCloudClientTests.Json(Page(lines.OrderBy(line => line.Time)))), part, alloyDb, format: format);

    private static string FilterIn(GoogleCloudClientTests.FakeHandler handler)
    {
        using var body = JsonDocument.Parse(Assert.Single(handler.Bodies));
        return body.RootElement.GetProperty("filter").GetString()!;
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ADeadlockWhosePartsCameOutOfOrder_IsOneRecordWithItsDetail(bool alloyDb)
    {
        const string graph = "DETAIL:  Process 41 waits for ShareLock on transaction 7; blocked by process 42.\nProcess 42 waits for ShareLock on transaction 8; blocked by process 41.";
        var read = await Read(GoogleLogPart.Records, alloyDb,
            Line(alloyDb, At, 41, 8, "STATEMENT:  UPDATE orders\nSET total = 1", filedAfter: 0.1),
            Line(alloyDb, At, 41, 6, graph, filedAfter: 0.2),
            Line(alloyDb, At, 77, 3, "LOG:  checkpoint starting", filedAfter: 0.3, mark: alloyDb ? "xlog.c:12" : null),
            Line(alloyDb, At, 41, 5, "ERROR:  deadlock detected", filedAfter: 0.4, mark: alloyDb ? "deadlock.c:1149" : null),
            Line(alloyDb, At, 41, 7, "HINT:  See server log for query details.", filedAfter: 0.5));

        Assert.Equal(2, read.Entries.Count);
        var deadlock = Assert.Single(read.Entries, entry => entry.Severity == "ERROR");
        Assert.Equal("deadlock detected", deadlock.Message);
        Assert.Equal(graph["DETAIL:  ".Length..], deadlock.Detail);
        Assert.Equal("UPDATE orders\nSET total = 1", deadlock.Statement);
        Assert.NotNull(deadlock.Hint);
        Assert.Equal(("app", "orders", 41, At), (deadlock.UserName, deadlock.DatabaseName, deadlock.Pid, deadlock.OccurredAtUtc));
        Assert.Equal("checkpoint starting", Assert.Single(read.Entries, entry => entry.Pid == 77).Message);
        Assert.True(read.SawAnyLine);
        Assert.Null(read.Note);
    }

    [Fact]
    public async Task APartWhoseRecordIsNotInTheRead_IsLeftOut()
    {
        var read = await Read(GoogleLogPart.Records, false,
            Line(false, At, 41, 5, "STATEMENT:  SELECT began_before"),
            Line(false, At.AddSeconds(1), 41, 6, "ERROR:  division by zero"),
            Line(false, At.AddSeconds(2), 41, 8, "CONTEXT:  of the plan at counter 7"));

        var entry = Assert.Single(read.Entries);
        Assert.Null(entry.Statement);
        Assert.Null(entry.Context);
    }

    [Fact]
    public async Task APlanInPieces_WithASplitLine_IsOneWholePlan()
    {
        var read = await Read(GoogleLogPart.Plans, false,
            (At.AddSeconds(-1), "  \"a piece\": \"of a plan before the window\"\n}"),
            Plan(At, 41, "{"),
            (At.AddMilliseconds(1), "  \"Query Text\": \"SELECT 1\","),
            (At.AddMilliseconds(2), "(1/2) \"Filter\": \"abc"),
            (At.AddMilliseconds(3), "(2/2) def\","),
            (At.AddMilliseconds(4), "  \"Plan\": {\n    \"Node Type\": \"Result\"\n  }\n}"),
            Plan(At.AddSeconds(1), 42, "{\n  \"Query Text\": \"SELECT 2\"\n}"),
            Plan(At.AddSeconds(2), 43, "{\n  \"Query Text\": \"SELECT 3\"\n}", user: "cloudsqladmin"));

        Assert.Equal(0, read.UnreadablePlans);
        Assert.Equal([41, 42], read.Entries.Select(entry => entry.Pid));
        var plan = read.Entries[0];
        Assert.Equal(("LOG", "app", "orders", At), (plan.Severity, plan.UserName, plan.DatabaseName, plan.OccurredAtUtc));
        Assert.StartsWith("duration: 12.5 ms  plan:\n{", plan.Message, StringComparison.Ordinal);
        using var json = JsonDocument.Parse(plan.Message[plan.Message.IndexOf('{', StringComparison.Ordinal)..]);
        Assert.Equal("abcdef", json.RootElement.GetProperty("Filter").GetString());
        Assert.Equal("Result", json.RootElement.GetProperty("Plan").GetProperty("Node Type").GetString());
    }

    [Fact]
    public async Task PlansWhosePiecesCannotBeToldApart_OrThatNeverEnd_AreCountedAndNotReturned()
    {
        var read = await Read(GoogleLogPart.Plans, false,
            Plan(At, 41, "{"),
            Plan(At.AddMilliseconds(1), 42, "{"),
            (At.AddMilliseconds(2), "  \"a\": 1\n}"),
            (At.AddMilliseconds(3), "  \"b\": 1\n}"),
            Plan(At.AddMinutes(1), 43, "{"),
            Plan(At.AddMinutes(2), 44, "{"),
            (At.AddMinutes(2), "  \"c\": 1\n}"));

        Assert.Equal(3, read.UnreadablePlans);
        Assert.Equal(44, Assert.Single(read.Entries).Pid);
    }

    [Theory]
    [InlineData(false, "Unknown")]
    [InlineData(false, "Default")]
    [InlineData(false, "Verbose")]
    [InlineData(true, "Unknown")]
    [InlineData(true, "Default")]
    [InlineData(true, "Verbose")]
    public async Task UnderVerbose_APlanAndADeadlockAreReadWithoutTheirSqlState(bool alloyDb, string verbosity)
    {
        string? Mark(string mark) => alloyDb ? mark : null;
        var lines = new[]
        {
            Line(alloyDb, At, 41, 1, "LOG:  00000: duration: 3.0 ms  plan:\n{\n  \"Query Text\": \"SELECT 1\"\n}", mark: Mark("auto_explain.c:415")),
            Line(alloyDb, At, 41, 2, "LOCATION:  explain_ExecutorEnd, auto_explain.c:415"),
            Line(alloyDb, At.AddSeconds(1), 42, 1, "ERROR:  40P01: deadlock detected", mark: Mark("deadlock.c:1145")),
            Line(alloyDb, At.AddSeconds(1), 42, 2, "DETAIL:  Process 42 waits for ShareLock on transaction 7; blocked by process 41."),
            Line(alloyDb, At.AddSeconds(1), 42, 3, "LOCATION:  DeadLockReport, deadlock.c:1145"),
            Line(alloyDb, At.AddSeconds(1), 42, 4, "STATEMENT:  SELECT 2"),
        };
        var format = Format(alloyDb) with { Verbosity = Enum.Parse<PgLogErrorVerbosity>(verbosity) };

        var plan = Assert.Single((await Read(GoogleLogPart.Plans, alloyDb, format, lines)).Entries);
        Assert.StartsWith("duration: 3.0 ms  plan:\n{", plan.Message, StringComparison.Ordinal);

        var deadlock = Assert.Single((await Read(GoogleLogPart.Records, alloyDb, format, lines)).Entries, entry => entry.Severity == "ERROR");
        Assert.EndsWith("deadlock detected", deadlock.Message, StringComparison.Ordinal);
        Assert.Equal("SELECT 2", deadlock.Statement);
    }

    [Fact]
    public async Task OnAlloyDb_OnlyAutoExplainWritesAPlan()
    {
        const string plan = "LOG:  duration: 3.0 ms  plan:\n{\n  \"Query Text\": \"SELECT 1\"\n}";
        var read = await Read(GoogleLogPart.Plans, true,
            Line(true, At, 41, 1, plan, mark: "auto_explain.c:415"),
            Line(true, At, 42, 1, plan, mark: "pl_exec.c:3900"));

        var entry = Assert.Single(read.Entries);
        Assert.Equal(41, entry.Pid);
        Assert.DoesNotContain("auto_explain.c", entry.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ARecordBelongsToTheWindowItBeganIn_AndIsCompletedFromPastTheEnd()
    {
        var handler = new GoogleCloudClientTests.FakeHandler(_ => GoogleCloudClientTests.Json(Page(
        [
            Line(false, To, 41, 1, "ERROR:  in time"),
            Line(false, To.AddSeconds(3), 42, 1, "ERROR:  for the next read"),
            Line(false, To, 41, 2, "DETAIL:  late part", filedAfter: 4),
        ])));

        var read = await Read(handler, GoogleLogPart.Records, position: At);

        Assert.Equal("late part", Assert.Single(read.Entries).Detail);
        Assert.Equal(To, read.ReadTo);
        var filter = FilterIn(handler);
        Assert.Contains("timestamp>\"2026-12-24T09:48:00Z\"", filter, StringComparison.Ordinal);
        Assert.Contains("timestamp<=\"2026-12-24T09:58:10Z\"", filter, StringComparison.Ordinal);
        Assert.Contains($"database_id=\"{GoogleCloudClientTests.Project}:orders-db\"", filter, StringComparison.Ordinal);
    }

    [Fact]
    public async Task TheWindow_IsEmptyAtItsEnd_AndGoesBackADayAtMost()
    {
        var handler = new GoogleCloudClientTests.FakeHandler(_ => GoogleCloudClientTests.Json("{}"));

        var none = await Read(handler, GoogleLogPart.Plans, position: To);
        Assert.Empty(handler.Urls);
        Assert.Equal(To, none.ReadTo);
        Assert.False(none.SawAnyLine);

        var old = await Read(handler, GoogleLogPart.Plans, position: To.AddDays(-3));
        Assert.Contains("timestamp>\"2026-12-23T09:58:00Z\"", FilterIn(handler), StringComparison.Ordinal);
        Assert.NotNull(old.Note);
        Assert.Equal(To, old.ReadTo);
    }

    [Theory]
    [InlineData(60)]
    [InlineData(1)]
    [InlineData(0)]
    public async Task AReadThatStopsAtThePageLimit_MovesOn_AndLeavesTheRestForTheNextRun(int lastAfterSeconds)
    {
        var last = At.AddSeconds(lastAfterSeconds).AddTicks(3);
        var handler = new GoogleCloudClientTests.FakeHandler(_ => GoogleCloudClientTests.Json(Page([Line(false, last, 41, 1, "ERROR:  at the end")], "more")));

        var read = await Read(handler, GoogleLogPart.Records, position: At);

        Assert.Equal(GoogleLogReader.MaxPages, handler.Bodies.Count);
        Assert.DoesNotContain("pageToken", handler.Bodies[0], StringComparison.Ordinal);
        Assert.Contains("\"pageToken\":\"more\"", handler.Bodies[1], StringComparison.Ordinal);
        Assert.True(read.ReadTo > At);
        Assert.True(read.ReadTo < To);
        Assert.NotNull(read.Note);
        if (lastAfterSeconds == 60)
        {
            Assert.Equal(At.AddSeconds(50), read.ReadTo);
            Assert.Empty(read.Entries);
        }
    }

    /// <summary>#13383: a fake log that answers a read from its position, and always says there is more after the entries it sends.</summary>
    private static GoogleCloudClientTests.FakeHandler Burst(int entriesOfARead, (DateTime Time, string Text)[] log)
    {
        GoogleCloudClientTests.FakeHandler? handler = null;
        return handler = new GoogleCloudClientTests.FakeHandler(url =>
        {
            using var body = JsonDocument.Parse(handler!.Bodies[^1]);
            if (!body.RootElement.TryGetProperty("pageToken", out _))
            {
                var filter = body.RootElement.GetProperty("filter").GetString()!;
                var start = filter.IndexOf("timestamp>\"", StringComparison.Ordinal) + "timestamp>\"".Length;
                var after = DateTime.Parse(filter[start..filter.IndexOf('"', start)], CultureInfo.InvariantCulture, DateTimeStyles.AdjustToUniversal);
                var left = log.Where(line => line.Time > after).Take(entriesOfARead).ToList();
                return GoogleCloudClientTests.Json(Page(left, "more"));
            }

            return GoogleCloudClientTests.Json(Page([], "more"));
        });
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AShortBurstThatFillsTheRead_LeavesItsLastRecordForTheNextRun(bool plans)
    {
        var second = At.AddSeconds(2);
        (DateTime Time, string Text)[] log = plans
            ?
            [
                Plan(At.AddSeconds(1), 41, "{\n  \"Query Text\": \"SELECT 1\"\n}"),
                Plan(second, 42, "{"),
                (second.AddMilliseconds(1), "  \"Query Text\": \"SELECT 2\""),
                (second.AddMilliseconds(2), "}"),
            ]
            :
            [
                Line(false, At.AddSeconds(1), 41, 1, "ERROR:  first"),
                Line(false, second, 42, 1, "ERROR:  second"),
                Line(false, second, 42, 2, "DETAIL:  its detail", filedAfter: 0.001),
                Line(false, second, 42, 3, "STATEMENT:  SELECT 2", filedAfter: 0.002),
            ];
        var part = plans ? GoogleLogPart.Plans : GoogleLogPart.Records;

        var first = await Read(Burst(3, log), part, position: At);
        var next = await Read(Burst(3, log), part, position: first.ReadTo);

        Assert.Equal((41, 0), (Assert.Single(first.Entries).Pid, first.UnreadablePlans));
        var held = Assert.Single(next.Entries);
        Assert.Equal((42, 0), (held.Pid, next.UnreadablePlans));
        if (plans)
        {
            Assert.EndsWith("}", held.Message, StringComparison.Ordinal);
        }
        else
        {
            Assert.Equal(("its detail", "SELECT 2"), (held.Detail, held.Statement));
        }
    }

    [Fact]
    public async Task ARecordThatFillsEveryRead_IsStoredInPart_AndTheReadsMoveOn()
    {
        var log = new[]
        {
            Line(false, At.AddSeconds(1), 42, 1, "ERROR:  long"),
            Line(false, At.AddSeconds(1), 42, 2, "DETAIL:  its detail", filedAfter: 0.001),
            Line(false, At.AddSeconds(1), 42, 3, "STATEMENT:  SELECT 2", filedAfter: 0.002),
            Line(false, At.AddSeconds(3), 43, 1, "ERROR:  after it"),
        };
        var position = At;
        var stored = new List<PgLogEntry>();
        for (var run = 0; run < 5; run++)
        {
            var read = await Read(Burst(2, log), GoogleLogPart.Records, position: position);
            Assert.True(read.ReadTo >= position);
            Assert.NotNull(read.Note);
            stored.AddRange(read.Entries);
            position = read.ReadTo;
        }

        Assert.Equal(new[] { 42, 43 }, stored.Select(entry => entry.Pid));
        Assert.Equal("its detail", stored[0].Detail);
    }

    [Fact]
    public async Task ARefusal_NamesTheRole_AndNeverTheToken()
    {
        var handler = new GoogleCloudClientTests.FakeHandler(
            _ => new HttpResponseMessage(HttpStatusCode.Forbidden) { Content = new StringContent("answer-marker " + Token) });

        var fault = await Assert.ThrowsAsync<GoogleCloudPreconditionException>(() => Read(handler, GoogleLogPart.Records));

        Assert.Contains(GoogleCloudClient.LoggingRole, fault.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(Token, fault.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("answer-marker", fault.ToString(), StringComparison.Ordinal);
    }
}
