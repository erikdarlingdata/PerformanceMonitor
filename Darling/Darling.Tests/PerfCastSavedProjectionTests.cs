/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Kinds = PerformanceMonitor.Analysis.PerfCast.PerfCastProblemKinds;

namespace Darling.Tests;

/// <summary>
/// #10531: a mark of resolved hides a problem's highlight. When the rule that raised the problem still sees it in the data 7 days after the mark,
/// it comes back once, and a second dismissal with a reason keeps it dismissed. The pure rule, and the write tools' gating.
/// </summary>
public sealed class PerfCastProblemMarkTests
{
    private static readonly DateTime MarkedAt = new(2026, 12, 3, 9, 0, 0, DateTimeKind.Utc);

    private static PerfCastProblemMark Mark(DateTime? seenSince = null, DateTime? lastSeen = null, DateTime? dismissedAgain = null, DateTime? lastChecked = null) =>
        new(1, 7, "cpu:crossed", MarkedAt, "mcp:named token ops, client says: test", "fixed", seenSince, lastSeen,
            dismissedAgain, dismissedAgain is null ? null : "mcp:named token ops, client says: test", dismissedAgain is null ? null : "known batch job", lastChecked);

    [Fact]
    public void AMarkNoRuleChecked_StaysHidden_AndTheDataNeverConfirmsIt_HoweverOld()
    {
        var mark = Mark();
        Assert.Equal(PerfCastMarkState.Hidden, mark.StateAt(MarkedAt.AddDays(3)));
        Assert.False(mark.ConfirmedByDataAt(MarkedAt.AddDays(3)));
        Assert.Equal(PerfCastMarkState.Hidden, mark.StateAt(MarkedAt.AddDays(30)));
        Assert.False(mark.ConfirmedByDataAt(MarkedAt.AddDays(30)));
        Assert.False(mark.ConfirmedByDataAt(MarkedAt.AddDays(360)));
        Assert.Null(mark.CameBackText(MarkedAt.AddDays(30)));
    }

    [Fact]
    public void AMarkCheckedOnlyBeforeDay7_IsNotConfirmedByTheData()
    {
        var mark = Mark(lastChecked: MarkedAt.AddDays(7).AddMinutes(-1));
        Assert.False(mark.ConfirmedByDataAt(MarkedAt.AddDays(7).AddMinutes(-1)));
        Assert.False(mark.ConfirmedByDataAt(MarkedAt.AddDays(30)));
        Assert.Equal(PerfCastMarkState.Hidden, mark.StateAt(MarkedAt.AddDays(30)));
    }

    [Fact]
    public void AMarkCheckedAtOrAfterDay7_WithNoSighting_IsConfirmedByTheData_FromTheCheckOn()
    {
        var mark = Mark(lastChecked: MarkedAt.AddDays(7));
        Assert.False(mark.ConfirmedByDataAt(MarkedAt.AddDays(7).AddMinutes(-1)));
        Assert.True(mark.ConfirmedByDataAt(MarkedAt.AddDays(7)));
        Assert.True(mark.ConfirmedByDataAt(MarkedAt.AddDays(30)));
        Assert.Equal(PerfCastMarkState.Hidden, mark.StateAt(MarkedAt.AddDays(30)));
    }

    [Fact]
    public void AProblemSeenOnlyInsideTheFirst7Days_StaysHidden_AndACheckAfterDay7ConfirmsIt()
    {
        var mark = Mark(MarkedAt.AddDays(1), MarkedAt.AddDays(6));
        Assert.Equal(PerfCastMarkState.Hidden, mark.StateAt(MarkedAt.AddDays(10)));
        Assert.False(mark.ConfirmedByDataAt(MarkedAt.AddDays(10)));

        var checkedLater = Mark(MarkedAt.AddDays(1), MarkedAt.AddDays(6), lastChecked: MarkedAt.AddDays(9));
        Assert.Equal(PerfCastMarkState.Hidden, checkedLater.StateAt(MarkedAt.AddDays(10)));
        Assert.True(checkedLater.ConfirmedByDataAt(MarkedAt.AddDays(10)));
    }

    [Fact]
    public void AProblemStillInTheData7DaysLater_ComesBack_WithTheMarkDateAndTheFirstSightingFromDay7()
    {
        var mark = Mark(MarkedAt.AddDays(8), MarkedAt.AddDays(8), lastChecked: MarkedAt.AddDays(8));
        var asOf = MarkedAt.AddDays(8);
        Assert.Equal(PerfCastMarkState.CameBack, mark.StateAt(asOf));
        Assert.False(mark.ConfirmedByDataAt(asOf));
        Assert.Equal("marked resolved on 12-03, still in the data since 12-11", mark.CameBackText(asOf));

        /* A first sighting inside the 7 days is not the date the mark came back on. */
        Assert.Equal("marked resolved on 12-03, still in the data since 12-11", Mark(MarkedAt.AddDays(1), MarkedAt.AddDays(8)).CameBackText(asOf));
    }

    [Fact]
    public void ASecondDismissalWithAReason_StaysDismissed_EvenWhileTheProblemIsStillInTheData()
    {
        var mark = Mark(MarkedAt.AddDays(1), MarkedAt.AddDays(40), MarkedAt.AddDays(9));
        Assert.Equal(PerfCastMarkState.DismissedAgain, mark.StateAt(MarkedAt.AddDays(40)));
        Assert.Null(mark.CameBackText(MarkedAt.AddDays(40)));
    }

    [Fact]
    public void ALocalTime_IsConvertedToUtc_AndAnUnspecifiedOneIsReadAsUtc()
    {
        var plusFive = TimeZoneInfo.CreateCustomTimeZone("lane-utc-plus-5", TimeSpan.FromHours(5), "UTC+5", "UTC+5");
        var local = new DateTime(2026, 12, 3, 14, 0, 0, DateTimeKind.Local);
        var fromLocal = PerfCastSavedProjectionStore.Utc(local, plusFive);
        Assert.Equal(DateTimeKind.Utc, fromLocal.Kind);
        Assert.Equal(MarkedAt, fromLocal);

        var machineLocal = MarkedAt.ToLocalTime();
        var fromMachineLocal = PerfCastSavedProjectionStore.Utc(machineLocal);
        Assert.Equal(DateTimeKind.Utc, fromMachineLocal.Kind);
        Assert.Equal(MarkedAt, fromMachineLocal);

        var fromNaive = PerfCastSavedProjectionStore.Utc(DateTime.SpecifyKind(MarkedAt, DateTimeKind.Unspecified));
        Assert.Equal(DateTimeKind.Utc, fromNaive.Kind);
        Assert.Equal(MarkedAt, fromNaive);
        Assert.Equal(MarkedAt, PerfCastSavedProjectionStore.Utc(MarkedAt));
    }

    [Theory]
    [InlineData("mark_perfcast_problem_resolved")]
    [InlineData("dismiss_perfcast_problem")]
    [InlineData("remove_perfcast_problem_mark")]
    public void TheMarkWrites_AreServedOnlyWithWritesOn_AndNeverToAnAgent(string tool)
    {
        Assert.True(DarlingMcpWritePolicy.IsWrite(tool));
        Assert.Contains(tool, DarlingMcpWritePolicy.NeverAgentTools);
        Assert.False(DarlingMcpWritePolicy.Effective.Off.Offers(tool, DarlingMcpWritePolicy.AgentActionTools));
        Assert.False(new DarlingMcpWritePolicy.Effective(Writes: false, ServerAdmin: false, Investigations: true).Offers(tool, DarlingMcpWritePolicy.AgentActionTools));
        Assert.True(new DarlingMcpWritePolicy.Effective(Writes: true, ServerAdmin: false).Offers(tool, DarlingMcpWritePolicy.AgentActionTools));
    }

    [Fact]
    public void AKeyOfAKnownKind_IsKnown_AndAnyOtherKindIsNot_AndTheRefusalNamesEveryKind()
    {
        foreach (var key in new[] { "cpu:crossed", "storage:data", "worker_threads:instance", "file_size:db1:log1", "database_size:instance", "edition_cores:needed",
            "edition_sockets:instance", "edition_memory:instance", "databases_per_instance:instance", "identity_column:db1:dbo:t:id", "maintenance:nightly-backup" })
        {
            Assert.True(PerformanceMonitor.Analysis.PerfCast.PerfCastProblemKinds.IsKnown(key), key);
        }

        Assert.Equal(11, PerformanceMonitor.Analysis.PerfCast.PerfCastProblemKinds.All.Count);
        foreach (var key in new[] { "memory:pressure", "CPU:crossed", "cpux:crossed", ":cpu", "cpu.crossed", "crossed" })
        {
            Assert.False(PerformanceMonitor.Analysis.PerfCast.PerfCastProblemKinds.IsKnown(key), key);
        }

        var refusal = PerformanceMonitor.Analysis.PerfCast.PerfCastProblemKinds.RefusalOf("memory:pressure");
        Assert.Contains("'memory'", refusal, StringComparison.Ordinal);
        foreach (var kind in PerformanceMonitor.Analysis.PerfCast.PerfCastProblemKinds.All)
        {
            Assert.Contains(kind, refusal, StringComparison.Ordinal);
        }
    }

    /// <summary>Each name in a key is its UTF-8 bytes, every byte outside <c>A-Za-z0-9._/-</c> as <c>%XX</c> in uppercase hex, and the parts are
    /// joined by <c>:</c>. A name of only safe characters comes out unchanged.</summary>
    [Theory]
    [InlineData("Sales Db", "identity_column:Sales%20Db:dbo:Orders:OrderID")]
    [InlineData("Café", "identity_column:Caf%C3%A9:dbo:Orders:OrderID")]
    [InlineData("a:b%c", "identity_column:a%3Ab%25c:dbo:Orders:OrderID")]
    [InlineData("Sales_2024.v1-a/b", "identity_column:Sales_2024.v1-a/b:dbo:Orders:OrderID")]
    public void ADatabaseName_IsEscapedByteByByte_AndASafeOnlyNameIsUnchanged(string database, string expected)
    {
        var key = Kinds.Key(Kinds.IdentityColumn, database, "dbo", "Orders", "OrderID");
        Assert.Equal(expected, key);
        Assert.True(Kinds.IsWellFormed(key), key);
        Assert.Equal(Kinds.IdentityColumn, Kinds.KindOf(key));
        Assert.True(Kinds.HasDetail(key));
    }

    [Fact]
    public void AnEmptyDetailPart_IsNoKey_ForTheBuilderAndForTheCheck_AndEveryKeyTheBuilderGivesHasItsDetail()
    {
        foreach (var key in new[] { "cpu", "cpu:", "cpu::", "cpu:crossed:", "cpu::crossed", "identity_column:db::t:id" })
        {
            Assert.False(Kinds.HasDetail(key), key);
        }

        Assert.Throws<ArgumentException>(() => Kinds.Key(Kinds.Cpu, "crossed", ""));
        Assert.Throws<ArgumentException>(() => Kinds.Key(Kinds.Cpu));
        foreach (var key in new[] { Kinds.Key(Kinds.Cpu, "crossed"), Kinds.Key(Kinds.IdentityColumn, "a:b", "dbo", "t", "id"),
            Kinds.Key(Kinds.IdentityColumn, new string('x', 300), "dbo", "t", "id") })
        {
            Assert.True(Kinds.HasDetail(key), key);
            Assert.True(Kinds.IsWellFormed(key), key);
        }
    }

    [Fact]
    public void TheKeyShape_AdmitsPercentOnlyWithTwoUppercaseHexDigits_AndTheHashFormOnlyWhole()
    {
        var hash = new string('a', 60) + "09f3";
        foreach (var key in new[] { "cpu:crossed", "cpu:%20", "identity_column:Caf%C3%A9:dbo:t:id", "cpu:" + new string('k', Kinds.MaxKeyLength - 4),
            "identity_column" + Kinds.HashMarker + hash })
        {
            Assert.True(Kinds.IsWellFormed(key), key);
        }

        foreach (var key in new[] { "cpu:%G1", "cpu:%", "cpu:a%", "cpu:%4", "cpu:%c3%a9", "cpu:a~b", "cpu:a+b", "cpu:a b", "cpu:a#b",
            "cpu" + Kinds.HashMarker + hash[1..], "cpu" + Kinds.HashMarker + hash.ToUpperInvariant(), "cpu" + Kinds.HashMarker + hash + "a",
            "cpu:" + new string('k', Kinds.MaxKeyLength - 3), "cpu:crossed\n", "" })
        {
            Assert.False(Kinds.IsWellFormed(key), key);
        }
    }

    [Fact]
    public void TheSavedProjectionsRead_IsServedWithWritesOff()
    {
        Assert.False(DarlingMcpWritePolicy.IsWrite("get_saved_perfcast_projections"));
        Assert.True(DarlingMcpWritePolicy.Effective.Off.Offers("get_saved_perfcast_projections", DarlingMcpWritePolicy.AgentActionTools));
    }
}

/// <summary>
/// #10531 on a migrated store: a saved projection round-trips with its hours, consumers and headroom, a mark never changes it, who marked a
/// problem comes from the caller's token, the come-back-once rule on store rows, and the retention purge.
/// #1776 own-store: each test mints its own scratch database through <see cref="ScratchPostgres"/>.
/// </summary>
public sealed class PerfCastSavedProjectionLiveTests
{
    private const string Server = "darling-perfcast-saved";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(Server);

    /// <summary>A second server whose name holds the first one's, so "perfcast-saved" fits both.</summary>
    private const string OtherServer = "darling-perfcast-saved-b";
    private static readonly int OtherServerId = ServerIdHelper.GetDeterministicHashCode(OtherServer);
    private static readonly DateTime T0 = new(2026, 12, 3, 9, 0, 0, DateTimeKind.Utc);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static async Task WithStoreAsync(Func<NpgsqlDataSource, CancellationToken, Task> body, string? sessionTimeZone = null)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the PerfCast saved projection live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            foreach (var (id, name) in new[] { (ServerId, Server), (OtherServerId, OtherServer) })
            {
                await DarlingMcpTestData.RegisterServerAsync(connection, id, name, ct);
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1')", id, name);
            }
        }

        var bodySucceeded = false;
        try
        {
            /* A session TimeZone is appended, as DarlingStoreConnection.PinSessionTimeZoneUtc appends UTC: the last Timezone wins. */
            await using var postgres = NpgsqlDataSource.Create(
                sessionTimeZone is null ? scratch.ConnectionString : scratch.ConnectionString + ";Timezone=" + sessionTimeZone);
            await body(postgres, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    private static async Task<long> CountMarksAsync(NpgsqlDataSource postgres, CancellationToken ct)
    {
        await using var count = postgres.CreateCommand("SELECT count(*) FROM config.perfcast_problem_marks");
        return (long)(await count.ExecuteScalarAsync(ct))!;
    }

    /// <summary>Every page of a server's list, from offset 0 through each next_offset. Each page is within the response budget, starts where
    /// the page before it said the rest starts, and holds at least one projection or mark.</summary>
    private static async Task<System.Collections.Generic.List<JsonElement>> ReadListPagesAsync(NpgsqlDataSource postgres, string server, DateTime now, CancellationToken ct)
    {
        var pages = new System.Collections.Generic.List<JsonElement>();
        var offset = 0;
        while (true)
        {
            var json = await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, server, null, now, ct, offset);
            Assert.True(System.Text.Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes, $"list page at offset {offset} is over the response budget");
            var page = Parse(json);
            pages.Add(page);
            Assert.Equal(offset, page.GetProperty("offset").GetInt32());
            var held = page.GetProperty("projections").GetArrayLength() + page.GetProperty("marks").GetArrayLength();
            Assert.True(held > 0, $"list page at offset {offset} holds nothing");
            if (!page.GetProperty("truncated").GetBoolean())
            {
                Assert.Equal(JsonValueKind.Null, page.GetProperty("next_offset").ValueKind);
                return pages;
            }

            var next = page.GetProperty("next_offset").GetInt32();
            Assert.Equal(offset + held, next);
            Assert.Contains($"without projection_id and with offset {next}", page.GetProperty("budget_note").GetString(), StringComparison.Ordinal);
            offset = next;
            Assert.True(pages.Count < 200, "the list pages never ended");
        }
    }

    private static Task<long> SaveAsync(NpgsqlDataSource postgres, DateTime savedAt, CancellationToken ct, int? serverId = null) =>
        PerfCastSavedProjectionStore.SaveAsync(
            postgres, serverId ?? ServerId, savedAt, "mcp:named token ops, client says: test",
            new PerfCastProjectionInputs("hour_of_week_median", 28, 28, "keep_both", 1.5, 8, 65536, Detail: "{\"cpu_count_changes\": []}"),
            [
                new PerfCastProjectionHour("cpu_p95", T0.AddHours(1), 62.5, 55, 70, 50, 78),
                new PerfCastProjectionHour("cpu_p95", T0.AddHours(2), 81.0, 74, 88, 70, 93),
            ],
            [
                new PerfCastProjectionConsumer(T0.AddHours(2), "query", 1, "0x1A2B", 120000, 0.42),
                new PerfCastProjectionConsumer(T0.AddHours(2), "other_cpu", 1, "other processes", 9000, null),
            ],
            [
                new PerfCastProjectionHeadroom("cpu", "percent", 62.5, 80, 1.3, null, T0.AddDays(17)),
                new PerfCastProjectionHeadroom("storage:data", "MB", 400000, 500000, null, 1.5, null),
            ],
            30, ct);

    /// <summary>#10690 item 8: a check the rule pass commits after the call starts and before its marks read is judged at a time taken after
    /// that read, so a confirmed mark reads true, never null.</summary>
    [Fact]
    public async Task ACheckCommittedBeforeTheMarksRead_ConfirmsTheMark_AtATimeTakenAfterTheRead()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            const string Key = "storage:CheckedDb:CheckedDb_1";
            Assert.Equal("marked", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, Server, Key, null, T0.AddDays(-8), NullLogger.Instance, ct)).GetProperty("status").GetString());

            var clock = T0.AddMinutes(-1);
            var root = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, () => clock, ct,
                beforeMarksRead: async token =>
                {
                    clock = T0;
                    await PerfCastSavedProjectionStore.RecordCheckedAsync(postgres, ServerId, Key, T0, 30, token);
                }));
            var mark = root.GetProperty("marks").EnumerateArray().Single();
            Assert.Equal(T0, mark.GetProperty("last_checked_at").GetDateTime().ToUniversalTime());
            Assert.Equal(JsonValueKind.True, mark.GetProperty("confirmed_by_data").ValueKind);
            Assert.Equal(1, root.GetProperty("marks_summary").GetProperty("confirmed_by_data").GetInt32());
        });
    }

    /// <summary>#10690 item 8, the write answers: a mark the call reads with a check recorded after the call took its time is judged no earlier
    /// than that check, so the mark and remove answers read it confirmed, never null.</summary>
    [Fact]
    public async Task TheMarkAndRemoveAnswers_JudgeAMarkCheckedAfterTheCallTookItsTime_AsConfirmed()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            const string Key = "storage:CheckedDb:CheckedDb_1";
            Assert.Equal("marked", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, Server, Key, null, T0.AddDays(-8), NullLogger.Instance, ct)).GetProperty("status").GetString());
            await PerfCastSavedProjectionStore.RecordCheckedAsync(postgres, ServerId, Key, T0, 30, ct);

            var again = Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, Server, Key, null, T0.AddMinutes(-1), NullLogger.Instance, ct));
            Assert.Equal("unchanged", again.GetProperty("status").GetString());
            Assert.Equal(JsonValueKind.True, again.GetProperty("mark").GetProperty("confirmed_by_data").ValueKind);

            var removed = Parse(await DarlingMcpPerfCastSavedTools.RemovePerfCastProblemMarkAsync(
                postgres, Server, Key, T0.AddMinutes(-1), NullLogger.Instance, ct));
            Assert.Equal("removed", removed.GetProperty("status").GetString());
            Assert.Equal(JsonValueKind.True, removed.GetProperty("mark").GetProperty("confirmed_by_data").ValueKind);
        });
    }

    /// <summary>#10690 item 8, the summary: with the call's clock behind a check committed on day 8, the row is judged no earlier than that
    /// check, and marks_summary counts each mark at the time its row is judged, so the row and the summary agree.</summary>
    [Fact]
    public async Task AClockBehindACommittedCheck_JudgesTheRowAndTheMarksSummaryAlike()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            const string Key = "storage:CheckedDb:CheckedDb_1";
            Assert.Equal("marked", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, Server, Key, null, T0.AddDays(-8), NullLogger.Instance, ct)).GetProperty("status").GetString());
            await PerfCastSavedProjectionStore.RecordCheckedAsync(postgres, ServerId, Key, T0, 30, ct);

            var root = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, T0.AddMinutes(-1), ct));
            var mark = root.GetProperty("marks").EnumerateArray().Single();
            Assert.Equal(JsonValueKind.True, mark.GetProperty("confirmed_by_data").ValueKind);
            var summary = root.GetProperty("marks_summary");
            Assert.Equal(1, summary.GetProperty("confirmed_by_data").GetInt32());
            Assert.Equal(0, summary.GetProperty("not_confirmed_yet").GetInt32());
        });
    }

    /// <summary>#11073: an empty list on a PostgreSQL target says PerfCast saves no projection there and names the read that answers its
    /// CPU, where a SQL Server target is told a projection appears once save_perfcast_projection saves one.</summary>
    [Fact]
    public async Task AnEmptyListOnAPostgreSqlTarget_SaysNoProjectionIsSavedThere()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            await using (var connection = await postgres.OpenConnectionAsync(ct))
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE servers SET engine_kind = 'postgres' WHERE server_id = $1", OtherServerId);
            }

            var pg = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, OtherServer, null, T0, ct));
            Assert.Equal("empty", pg.GetProperty("status").GetString());
            Assert.Equal(
                $"Server '{OtherServer}' has no saved PerfCast projection and no mark of resolved. It runs PostgreSQL, and PerfCast projects only from the SQL Server CPU collection, which this engine does not collect, so save_perfcast_projection saves no projection for it, and the list holds only the marks made for it. get_pg_cpu_utilization reads its CPU on Amazon Aurora.",
                pg.GetProperty("message").GetString());

            var sql = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, T0, ct));
            Assert.Equal("empty", sql.GetProperty("status").GetString());
            Assert.EndsWith("A projection appears only once save_perfcast_projection saves one, so the list is empty until then.", sql.GetProperty("message").GetString(), StringComparison.Ordinal);
        });
    }

    /// <summary>#10690: a sighting on day 7 that the rule pass recorded after the dismiss call took its time (a minute before day 7) is judged
    /// with the mark, so the mark came back by then, the dismissal is written, and the answer's status, message and mark agree.</summary>
    [Fact]
    public async Task ASightingAfterTheDismissCallTookItsTime_DecidesTheAnswer_AndItsMessageAndMarkAgree()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            const string Key = "storage:SeenDb:SeenDb_1";
            Assert.Equal("marked", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, Server, Key, null, T0.AddDays(-7), NullLogger.Instance, ct)).GetProperty("status").GetString());
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, Key, T0, 30, ct);

            var answer = Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                postgres, Server, Key, "known growth", T0.AddMinutes(-1), NullLogger.Instance, ct));
            Assert.Equal("dismissed", answer.GetProperty("status").GetString());
            Assert.Equal("The problem stays dismissed. The projection keeps its effect.", answer.GetProperty("message").GetString());
            Assert.Equal("dismissed_again", answer.GetProperty("mark").GetProperty("state").GetString());
            Assert.Equal(T0, answer.GetProperty("mark").GetProperty("dismissed_again_at").GetDateTime().ToUniversalTime());
        });
    }

    /// <summary>#10690 item 12: a database label is bounded on save, and a 40 KiB label saved before the bound shows a preview, so every page
    /// of the list and the projection's own page fits the response budget.</summary>
    [Fact]
    public async Task A40KiBDatabaseLabel_IsRefusedOnSave_AndOneAlreadySavedShowsAPreview_OnEveryPageWithinTheBudget()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var label = new string('d', 40 * 1024);
            var refused = Parse(await DarlingMcpPerfCastSaveTools.SavePerfCastProjectionAsync(
                postgres, Server, label, 28, 28, 1.0, null, T0, NullLogger.Instance, ct));
            Assert.Equal("invalid", refused.GetProperty("status").GetString());
            Assert.Contains("at most 128 characters", refused.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Equal(0, (await PerfCastSavedProjectionStore.ListAsync(postgres, ServerId, 50, 30, ct)).Total);

            /* A label saved before the save bounded it. */
            var id = await PerfCastSavedProjectionStore.SaveAsync(
                postgres, ServerId, T0, "mcp:named token ops, client says: test",
                new PerfCastProjectionInputs("hour_of_week_median", 28, 28, null, 1.0, 8, null, DatabaseName: label),
                [new PerfCastProjectionHour("cpu_p95", T0.AddHours(1), 62.5, 55, 70, 50, 78)], [], [], 30, ct);
            Assert.Equal("marked", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, Server, "cpu:crossed", "fixed", T0, NullLogger.Instance, ct)).GetProperty("status").GetString());

            var preview = label[..DarlingMcpPerfCastSavedTools.MaxDatabaseLabelLength] + "...";
            var shown = 0;
            foreach (var page in await ReadListPagesAsync(postgres, Server, T0, ct))
            {
                foreach (var projection in page.GetProperty("projections").EnumerateArray())
                {
                    Assert.Equal(preview, projection.GetProperty("database").GetString());
                    shown++;
                }
            }

            Assert.Equal(1, shown);
            var detail = await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, id, T0, ct);
            Assert.True(System.Text.Encoding.UTF8.GetByteCount(detail) <= McpResponseBudget.DefaultBytes, "the projection's page is over the response budget");
            Assert.Equal(preview, Parse(detail).GetProperty("projection").GetProperty("database").GetString());
            /* The store keeps the label whole. */
            Assert.Equal(label, (await PerfCastSavedProjectionStore.GetAsync(postgres, ServerId, id, 30, ct))!.Header.Inputs.DatabaseName);
        });
    }

    [Fact]
    public async Task ASavedProjection_RoundTripsWithItsHoursConsumersAndHeadroom_AndAMarkLeavesItAsSaved()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var id = await SaveAsync(postgres, T0, ct);
            var before = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, id, T0, ct));
            Assert.Equal(2, before.GetProperty("hours").GetArrayLength());
            Assert.Equal(2, before.GetProperty("consumers").GetArrayLength());
            Assert.Equal(1.3, before.GetProperty("headroom").EnumerateArray().Single(h => h.GetProperty("limit").GetString() == "cpu").GetProperty("reached_at_multiplier").GetDouble());
            Assert.Equal(8, before.GetProperty("projection").GetProperty("cpu_count").GetInt32());
            Assert.Equal(0, before.GetProperty("projection").GetProperty("detail").GetProperty("cpu_count_changes").GetArrayLength());

            Assert.Equal("marked", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, Server, "cpu:crossed", "fixed", T0, NullLogger.Instance, ct)).GetProperty("status").GetString());

            /* The mark hides a highlight only: every hour, consumer and limit the projection saved is still there, unchanged. */
            var after = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, id, T0, ct));
            Assert.Equal(before.GetProperty("hours").GetRawText(), after.GetProperty("hours").GetRawText());
            Assert.Equal(before.GetProperty("consumers").GetRawText(), after.GetProperty("consumers").GetRawText());
            Assert.Equal(before.GetProperty("headroom").GetRawText(), after.GetProperty("headroom").GetRawText());
            Assert.False(after.GetProperty("truncated").GetBoolean());
            Assert.Equal(2, after.GetProperty("hours_total").GetInt32());
            Assert.Equal(2, after.GetProperty("consumers_total").GetInt32());

            var list = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, T0, ct));
            Assert.Equal("hidden", list.GetProperty("marks")[0].GetProperty("state").GetString());
            Assert.Equal(1, list.GetProperty("count").GetInt32());
            Assert.Equal(id, list.GetProperty("projections")[0].GetProperty("projection_id").GetInt64());
        });
    }

    [Fact]
    public async Task WhoMarked_ComesFromTheCallersToken()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            try
            {
                ReadCaller.SetAmbientMcpCaller("claude-desktop 1.2.3");
                ReadCaller.SetAmbientMcpToken("named token ops");
                var marked = Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                    postgres, Server, "cpu:crossed", "accepted risk", T0, NullLogger.Instance, ct));
                Assert.Equal("mcp:named token ops, client says: claude-desktop 1.2.3", marked.GetProperty("mark").GetProperty("marked_by").GetString());

                ReadCaller.SetAmbientMcpToken(ReadCaller.OfMcpToken("a-legacy-bearer-token"));
                await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, "cpu:crossed", T0.AddDays(8), 30, ct);
                var dismissed = Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                    postgres, Server, "cpu:crossed", "known batch job", T0.AddDays(8), NullLogger.Instance, ct));
                Assert.Equal("dismissed", dismissed.GetProperty("status").GetString());
                Assert.Equal("mcp:legacy token, client says: claude-desktop 1.2.3", dismissed.GetProperty("mark").GetProperty("dismissed_again_by").GetString());
            }
            finally
            {
                ReadCaller.SetAmbientMcpToken(null);
                ReadCaller.SetAmbientMcpCaller(null);
            }
        });
    }

    [Fact]
    public async Task AMarkOfAKindPerfCastDoesNotRaise_IsRefused_NamingTheKinds_AndNothingIsWritten()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            foreach (var key in new[] { "memory:pressure", "CPU:crossed", "cpux:crossed", "crossed" })
            {
                var refused = Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(postgres, Server, key, "fixed", T0, NullLogger.Instance, ct));
                Assert.Equal("invalid", refused.GetProperty("status").GetString());
                var message = refused.GetProperty("message").GetString()!;
                foreach (var kind in PerformanceMonitor.Analysis.PerfCast.PerfCastProblemKinds.All)
                {
                    Assert.Contains(kind, message, StringComparison.Ordinal);
                }
            }

            Assert.Equal(0L, await CountMarksAsync(postgres, ct));
            Assert.Equal("marked", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, Server, "worker_threads:instance", "fixed", T0, NullLogger.Instance, ct)).GetProperty("status").GetString());
            Assert.Equal(1L, await CountMarksAsync(postgres, ct));
        });
    }

    [Fact]
    public async Task ABareKindOrAnEmptyDetailPart_IsRefused_NamingTheKindDetailForm_AndNothingIsWritten_AndAWholeKeyStillMarks()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            foreach (var key in new[] { "cpu", "cpu:", "worker_threads", "edition_memory:", "cpu::", "cpu:crossed:", "identity_column:db::t:id" })
            {
                var refused = Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(postgres, Server, key, "fixed", T0, NullLogger.Instance, ct));
                Assert.Equal("invalid", refused.GetProperty("status").GetString());
                Assert.Contains("kind:detail", refused.GetProperty("message").GetString()!, StringComparison.Ordinal);
            }

            Assert.Equal(0L, await CountMarksAsync(postgres, ct));

            Assert.Equal("marked", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, Server, "cpu:crossed", "fixed", T0, NullLogger.Instance, ct)).GetProperty("status").GetString());
            Assert.Equal(1L, await CountMarksAsync(postgres, ct));
        });
    }

    /// <summary>The worst identity column key: four names of 128 UTF-16 units, each unit 3 UTF-8 bytes, so 1,152 characters each once escaped
    /// and 4,627 for the key. That is past the cap and past the btree row limit, so the key is the hash form: it fits the cap, the same names
    /// give the same key, and a name one unit different gives another.</summary>
    [Fact]
    public async Task AKeyOfFourLongestNames_IsHashedWithinTheCap_AndRoundTripsThroughMarkAndTheListRead()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var longest = new string('€', 128);
            var other = new string('€', 127) + "₭";
            Assert.Equal(1152, Kinds.Escape(longest).Length);
            var key = Kinds.Key(Kinds.IdentityColumn, longest, longest, longest, longest);
            var otherKey = Kinds.Key(Kinds.IdentityColumn, longest, longest, longest, other);
            var spaced = Kinds.Key(Kinds.IdentityColumn, "Sales Db", "dbo", "Orders", "OrderID");
            Assert.StartsWith("identity_column" + Kinds.HashMarker, key, StringComparison.Ordinal);
            Assert.Equal(15 + Kinds.HashMarker.Length + 64, key.Length);
            Assert.Equal(key, Kinds.Key(Kinds.IdentityColumn, longest, longest, longest, longest));
            Assert.NotEqual(key, otherKey);

            foreach (var k in new[] { key, otherKey, spaced })
            {
                Assert.Equal("marked", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                    postgres, Server, k, "fixed", T0, NullLogger.Instance, ct)).GetProperty("status").GetString());
            }

            Assert.Equal("unchanged", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, Server, Kinds.Key(Kinds.IdentityColumn, longest, longest, longest, longest), "fixed", T0, NullLogger.Instance, ct)).GetProperty("status").GetString());

            var listed = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, T0, ct))
                .GetProperty("marks").EnumerateArray().Select(m => m.GetProperty("problem_key").GetString()).OrderBy(k => k, StringComparer.Ordinal).ToArray();
            Assert.Equal(new[] { key, otherKey, spaced }.OrderBy(k => k, StringComparer.Ordinal).ToArray(), listed);
            Assert.Equal(3L, await CountMarksAsync(postgres, ct));
        });
    }

    [Fact]
    public async Task AProjectionWithNoConsumersAndNoHeadroom_IsSaved_AndReadsBackWithItsHoursOnly()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var id = await PerfCastSavedProjectionStore.SaveAsync(
                postgres, ServerId, T0, "mcp:named token ops, client says: test",
                new PerfCastProjectionInputs("hour_of_week_median", 28, 28, "keep_both", 1.0, 8, 65536, Detail: "{}"),
                [new PerfCastProjectionHour("cpu_p95", T0.AddHours(1), 40, 35, 45, 30, 50)],
                [],
                [],
                30, ct);

            var detail = await PerfCastSavedProjectionStore.GetAsync(postgres, ServerId, id, 30, ct);
            Assert.NotNull(detail);
            Assert.Single(detail.Hours);
            Assert.Empty(detail.Consumers);
            Assert.Empty(detail.Headroom);
        });
    }

    [Fact]
    public async Task WhoRemovedAMark_ComesFromTheCallersToken()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            try
            {
                ReadCaller.SetAmbientMcpCaller("claude-desktop 1.2.3");
                ReadCaller.SetAmbientMcpToken("named token ops");
                await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, "cpu:crossed", T0, "mcp:someone else", "fixed", 30, ct);
                var removed = Parse(await DarlingMcpPerfCastSavedTools.RemovePerfCastProblemMarkAsync(postgres, Server, "cpu:crossed", T0.AddDays(1), NullLogger.Instance, ct));
                Assert.Equal("removed", removed.GetProperty("status").GetString());
                Assert.Equal("mcp:named token ops, client says: claude-desktop 1.2.3", removed.GetProperty("removed_by").GetString());
                Assert.Equal("mcp:someone else", removed.GetProperty("mark").GetProperty("marked_by").GetString());
                Assert.Equal(0L, await CountMarksAsync(postgres, ct));
            }
            finally
            {
                ReadCaller.SetAmbientMcpToken(null);
                ReadCaller.SetAmbientMcpCaller(null);
            }
        });
    }

    [Fact]
    public async Task ARemoveOnOneServer_LeavesTheOtherServersMarkOfTheSameKey()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, "cpu:crossed", T0, "mcp:test", "fixed", 30, ct);
            await PerfCastSavedProjectionStore.MarkAsync(postgres, OtherServerId, "cpu:crossed", T0, "mcp:test", "on the other server", 30, ct);
            var other = await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, OtherServerId, "cpu:crossed", 30, ct);

            Assert.Equal("removed", Parse(await DarlingMcpPerfCastSavedTools.RemovePerfCastProblemMarkAsync(
                postgres, Server, "cpu:crossed", T0, NullLogger.Instance, ct)).GetProperty("status").GetString());
            Assert.Null(await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, "cpu:crossed", 30, ct));
            Assert.Equal(other, await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, OtherServerId, "cpu:crossed", 30, ct));
            Assert.Equal(1L, await CountMarksAsync(postgres, ct));

            /* A name that fits both servers removes neither. */
            Assert.Equal("invalid", Parse(await DarlingMcpPerfCastSavedTools.RemovePerfCastProblemMarkAsync(
                postgres, "perfcast-saved", "cpu:crossed", T0, NullLogger.Instance, ct)).GetProperty("status").GetString());
            Assert.Equal(1L, await CountMarksAsync(postgres, ct));
        });
    }

    [Fact]
    public async Task ARemoveOfAMissingMark_SaysSo_AndChangesNothing()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, "cpu:crossed", T0, "mcp:test", "fixed", 30, ct);
            await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, "storage:data", T0, "mcp:test", null, 30, ct);
            var before = await PerfCastSavedProjectionStore.ReadMarksAsync(postgres, ServerId, 100, 30, ct);

            foreach (var key in new[] { "cpu:other", "storage:log", "memory:pressure" })
            {
                var answer = Parse(await DarlingMcpPerfCastSavedTools.RemovePerfCastProblemMarkAsync(postgres, Server, key, T0, NullLogger.Instance, ct));
                Assert.Equal("unchanged", answer.GetProperty("status").GetString());
                var message = answer.GetProperty("message").GetString()!;
                Assert.Contains($"'{key}'", message, StringComparison.Ordinal);
                Assert.Contains("has no mark", message, StringComparison.Ordinal);
            }

            Assert.Equal("invalid", Parse(await DarlingMcpPerfCastSavedTools.RemovePerfCastProblemMarkAsync(
                postgres, Server, "cpu:crossed'; DELETE FROM config.perfcast_problem_marks; --", T0, NullLogger.Instance, ct)).GetProperty("status").GetString());

            var after = await PerfCastSavedProjectionStore.ReadMarksAsync(postgres, ServerId, 100, 30, ct);
            Assert.Equal(before.Marks, after.Marks);
            Assert.Equal(2L, await CountMarksAsync(postgres, ct));

            /* A mark removed once is missing the second time. */
            Assert.Equal("removed", Parse(await DarlingMcpPerfCastSavedTools.RemovePerfCastProblemMarkAsync(
                postgres, Server, "cpu:crossed", T0, NullLogger.Instance, ct)).GetProperty("status").GetString());
            Assert.Equal("unchanged", Parse(await DarlingMcpPerfCastSavedTools.RemovePerfCastProblemMarkAsync(
                postgres, Server, "cpu:crossed", T0, NullLogger.Instance, ct)).GetProperty("status").GetString());
            Assert.Equal(1L, await CountMarksAsync(postgres, ct));
        });
    }

    [Fact]
    public async Task AMarkedProblemStillInTheData_ComesBackOnce_AndASecondDismissalWithAReasonStaysDismissed()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            const string Key = "cpu:crossed";
            await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(postgres, Server, Key, null, T0, NullLogger.Instance, ct);

            /* A sighting before the mark changes nothing, and one inside the first 7 days keeps the highlight hidden. */
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, Key, T0.AddDays(-1), 30, ct);
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, Key, T0.AddDays(1), 30, ct);
            JsonElement MarkAt(JsonElement root) => root.GetProperty("marks").EnumerateArray().Single(m => m.GetProperty("problem_key").GetString() == Key);
            var early = MarkAt(Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, T0.AddDays(3), ct)));
            Assert.Equal("hidden", early.GetProperty("state").GetString());

            /* A dismissal while the mark is still hidden changes nothing. */
            Assert.Equal("unchanged", Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                postgres, Server, Key, "known batch job", T0.AddDays(3), NullLogger.Instance, ct)).GetProperty("status").GetString());

            /* Still in the data 8 days on: it comes back once, dated from the mark and the first sighting at or after day 7, not the day 1
               sighting inside the 7 days. */
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, Key, T0.AddDays(8), 30, ct);
            var back = MarkAt(Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, T0.AddDays(8), ct)));
            Assert.Equal("came_back", back.GetProperty("state").GetString());
            Assert.Equal("marked resolved on 12-03, still in the data since 12-11", back.GetProperty("text").GetString());

            /* A second dismissal needs a reason, and with one it stays dismissed while the problem stays in the data. */
            Assert.Equal("invalid", Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                postgres, Server, Key, "  ", T0.AddDays(8), NullLogger.Instance, ct)).GetProperty("status").GetString());
            Assert.Equal("dismissed", Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                postgres, Server, Key, "known batch job", T0.AddDays(8), NullLogger.Instance, ct)).GetProperty("status").GetString());
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, Key, T0.AddDays(30), 30, ct);
            var later = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, T0.AddDays(30), ct));
            Assert.Equal("dismissed_again", MarkAt(later).GetProperty("state").GetString());
            Assert.Equal("known batch job", MarkAt(later).GetProperty("dismissed_again_reason").GetString());

            /* The stored marks keep the data's confirmations apart from marks the data has not confirmed. A mark no rule has checked is not
               confirmed however old it is, a check before day 7 does not confirm it, and a check at or after day 7 with no sighting does.
               The read answers the stored rule and counts the confirmed mark apart (#10531). */
            await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(postgres, Server, "storage:data", "fixed", T0, NullLogger.Instance, ct);
            await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(postgres, Server, "storage:log", "fixed", T0, NullLogger.Instance, ct);
            async Task<(int Confirmed, int NotYet)> StoredAsync()
            {
                var stored = (await PerfCastSavedProjectionStore.ReadMarksAsync(postgres, ServerId, PerfCastSavedProjectionStore.MaxMarksRead, 30, ct)).Marks;
                return (stored.Count(m => m.ConfirmedByDataAt(T0.AddDays(30))), stored.Count(m => !m.ConfirmedByDataAt(T0.AddDays(30))));
            }

            Assert.Equal((0, 3), await StoredAsync());

            /* A check before the mark changes nothing. */
            await PerfCastSavedProjectionStore.RecordCheckedAsync(postgres, ServerId, "storage:data", T0.AddDays(-1), 30, ct);
            Assert.Null((await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, "storage:data", 30, ct))!.LastCheckedAt);

            await PerfCastSavedProjectionStore.RecordCheckedAsync(postgres, ServerId, "storage:log", T0.AddDays(3), 30, ct);
            await PerfCastSavedProjectionStore.RecordCheckedAsync(postgres, ServerId, "storage:data", T0.AddDays(8), 30, ct);
            await PerfCastSavedProjectionStore.RecordCheckedAsync(postgres, ServerId, "storage:data", T0.AddDays(5), 30, ct);
            Assert.Equal<DateTime?>(T0.AddDays(8), (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, "storage:data", 30, ct))!.LastCheckedAt);
            Assert.Equal((1, 2), await StoredAsync());
            var summary = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, T0.AddDays(30), ct)).GetProperty("marks_summary");
            Assert.Equal(1, summary.GetProperty("confirmed_by_data").GetInt32());
            Assert.Equal(2, summary.GetProperty("not_confirmed_yet").GetInt32());
        });
    }

    [Fact]
    public async Task AProblemSeenOnDay1_GoneUntilDay20_ComesBackDatedDay20()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            const string Key = "cpu:crossed";
            await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(postgres, Server, Key, null, T0, NullLogger.Instance, ct);
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, Key, T0.AddDays(1), 30, ct);
            for (var day = 2; day <= 19; day++)
            {
                await PerfCastSavedProjectionStore.RecordCheckedAsync(postgres, ServerId, Key, T0.AddDays(day), 30, ct);
            }

            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, Key, T0.AddDays(20), 30, ct);
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, Key, T0.AddDays(21), 30, ct);

            var stored = await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, Key, 30, ct);
            Assert.NotNull(stored);
            Assert.Equal<DateTime?>(T0.AddDays(20), stored.SeenSince);
            Assert.Equal<DateTime?>(T0.AddDays(21), stored.LastSeenAt);
            var mark = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, T0.AddDays(21), ct))
                .GetProperty("marks").EnumerateArray().Single(m => m.GetProperty("problem_key").GetString() == Key);
            Assert.Equal("came_back", mark.GetProperty("state").GetString());
            Assert.Equal("marked resolved on 12-03, still in the data since 12-23", mark.GetProperty("text").GetString());
        });
    }

    [Fact]
    public async Task ConfirmedByData_AnswersTheStoredRule_TrueAfterACheckOnDay7OrLater_FalseAfterASighting_NullBefore_AndTheSummaryCountsThemApart()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(postgres, Server, "cpu:never-checked", "fixed", T0, NullLogger.Instance, ct);
            await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(postgres, Server, "cpu:checked", "fixed", T0, NullLogger.Instance, ct);
            await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(postgres, Server, "cpu:early", "fixed", T0, NullLogger.Instance, ct);
            await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(postgres, Server, "cpu:seen", "fixed", T0, NullLogger.Instance, ct);

            /* A check on day 3 does not confirm. Read on day 7, before the day-8 checks are recorded, nothing is confirmed yet. A read judges
               each mark no earlier than its latest check (#10690, JudgedAt), so this read comes before those checks exist. */
            await PerfCastSavedProjectionStore.RecordCheckedAsync(postgres, ServerId, "cpu:early", T0.AddDays(3), 30, ct);
            var early = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, T0.AddDays(7), ct));
            Assert.Equal(0, early.GetProperty("marks_summary").GetProperty("confirmed_by_data").GetInt32());
            Assert.Equal(4, early.GetProperty("marks_summary").GetProperty("not_confirmed_yet").GetInt32());

            /* A check on day 8 with no sighting confirms. A sighting on day 9 after a check on day 8 is the data saying the problem is still
               there. */
            await PerfCastSavedProjectionStore.RecordCheckedAsync(postgres, ServerId, "cpu:checked", T0.AddDays(8), 30, ct);
            await PerfCastSavedProjectionStore.RecordCheckedAsync(postgres, ServerId, "cpu:seen", T0.AddDays(8), 30, ct);
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, "cpu:seen", T0.AddDays(9), 30, ct);

            var root = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, T0.AddDays(30), ct));
            Assert.Equal(DarlingMcpPerfCastSavedTools.ConfirmationSentence, root.GetProperty("confirmation").GetString());
            JsonElement Confirmed(string key) => root.GetProperty("marks").EnumerateArray()
                .Single(m => m.GetProperty("problem_key").GetString() == key).GetProperty("confirmed_by_data");
            Assert.True(Confirmed("cpu:checked").GetBoolean());
            Assert.Equal(JsonValueKind.Null, Confirmed("cpu:never-checked").ValueKind);
            Assert.Equal(JsonValueKind.Null, Confirmed("cpu:early").ValueKind);
            Assert.False(Confirmed("cpu:seen").GetBoolean());
            Assert.Equal(1, root.GetProperty("marks_summary").GetProperty("confirmed_by_data").GetInt32());
            Assert.Equal(3, root.GetProperty("marks_summary").GetProperty("not_confirmed_yet").GetInt32());
        });
    }

    [Fact]
    public async Task ATwentyEightDayProjection_IsCutToTheResponseBudget_AndTheNextOffsetReadsTheRestWithNothingLostOrRepeated()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            const int Hours = 28 * 24;
            var hours = new[] { "cpu_p95", "cpu_mean" }
                .SelectMany(metric => Enumerable.Range(0, Hours).Select(h => new PerfCastProjectionHour(metric, T0.AddHours(h), 50 + (h % 7), 45, 60, 40, 70)))
                .ToList();
            var consumers = Enumerable.Range(0, Hours)
                .SelectMany(h => new[]
                {
                    new PerfCastProjectionConsumer(T0.AddHours(h), "query", 1, "0x1A2B", 120000 + h, 0.42),
                    new PerfCastProjectionConsumer(T0.AddHours(h), "wait", 1, "CXPACKET", 9000 + h, null),
                })
                .ToList();
            var id = await PerfCastSavedProjectionStore.SaveAsync(
                postgres, ServerId, T0, "mcp:test", new PerfCastProjectionInputs("hour_of_week_median", 28, 28, "keep_both", 1, 8, 65536),
                hours, consumers, [new PerfCastProjectionHeadroom("cpu", "percent", 62.5, 80, 1.3, null, T0.AddDays(17))], 30, ct);
            Assert.Equal(Hours * 2, (await PerfCastSavedProjectionStore.GetAsync(postgres, ServerId, id, 30, ct))!.Hours.Count);

            var seenHours = new System.Collections.Generic.List<string>();
            var seenConsumers = new System.Collections.Generic.List<string>();
            var offset = 0;
            var pages = 0;
            while (true)
            {
                var json = await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, id, T0, ct, offset);
                Assert.True(System.Text.Encoding.UTF8.GetByteCount(json) <= McpResponseBudget.DefaultBytes, $"page at offset {offset} is over the response budget");
                var page = Parse(json);
                pages++;
                Assert.Equal(offset, page.GetProperty("offset").GetInt32());
                Assert.Equal(Hours * 2, page.GetProperty("hours_total").GetInt32());
                Assert.Equal(Hours * 2, page.GetProperty("consumers_total").GetInt32());
                Assert.Equal(1, page.GetProperty("headroom").GetArrayLength());
                var pageHours = page.GetProperty("hours").EnumerateArray()
                    .Select(h => h.GetProperty("metric").GetString() + "@" + h.GetProperty("hour_start").GetString()).ToList();
                var pageConsumers = page.GetProperty("consumers").EnumerateArray()
                    .Select(c => c.GetProperty("kind").GetString() + "@" + c.GetProperty("hour_start").GetString()).ToList();
                Assert.True(pageHours.Count + pageConsumers.Count > 0, $"page at offset {offset} holds nothing");
                seenHours.AddRange(pageHours);
                seenConsumers.AddRange(pageConsumers);
                if (!page.GetProperty("truncated").GetBoolean())
                {
                    Assert.Equal(JsonValueKind.Null, page.GetProperty("next_offset").ValueKind);
                    break;
                }

                var next = page.GetProperty("next_offset").GetInt32();
                Assert.Equal(offset + pageHours.Count + pageConsumers.Count, next);
                Assert.Contains($"projection_id {id} and offset {next}", page.GetProperty("budget_note").GetString(), StringComparison.Ordinal);
                offset = next;
                Assert.True(pages < 200, "the pages never ended");
            }

            Assert.True(pages > 1, "a 28-day projection fit one page, so the budget was not tested");
            Assert.Equal(Hours * 2, seenHours.Count);
            Assert.Equal(Hours * 2, seenHours.Distinct(StringComparer.Ordinal).Count());
            Assert.Equal(Hours * 2, seenConsumers.Count);
            Assert.Equal(Hours * 2, seenConsumers.Distinct(StringComparer.Ordinal).Count());

            Assert.Equal("invalid", Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, id, T0, ct, -1)).GetProperty("status").GetString());
        });
    }

    [Fact]
    public async Task AServersMarks_AreReadAtMost500NewestActivityFirst_WithTheTotalAndATruncatedFlag_AndAWriteStillFindsAMarkPastTheCap()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            await using (var fill = postgres.CreateCommand(
                "INSERT INTO config.perfcast_problem_marks (server_id, problem_key, marked_at, marked_by) " +
                "SELECT $1, 'cpu:fill' || g, $2 + g * interval '1 minute', 'mcp:test' FROM generate_series(1, 501) AS g"))
            {
                fill.Parameters.AddWithValue(ServerId);
                fill.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = T0 });
                await fill.ExecuteNonQueryAsync(ct);
            }

            /* The oldest mark, seen two days on, has the newest activity. */
            await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, "cpu:oldest", T0.AddDays(-1), "mcp:test", null, 30, ct);
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, "cpu:oldest", T0.AddDays(2), 30, ct);

            /* 500 marks are past the response budget, so they come in pages, and every page carries the totals of the whole read. */
            var pages = await ReadListPagesAsync(postgres, Server, T0.AddDays(3), ct);
            Assert.True(pages.Count > 1, "500 marks fit one page, so the budget was not tested");
            Assert.All(pages, page =>
            {
                Assert.Equal(502, page.GetProperty("marks_total").GetInt32());
                Assert.True(page.GetProperty("marks_truncated").GetBoolean());
                Assert.Equal(500, page.GetProperty("marks_summary").GetProperty("not_confirmed_yet").GetInt32());
            });
            var keys = pages.SelectMany(p => p.GetProperty("marks").EnumerateArray()).Select(m => m.GetProperty("problem_key").GetString()).ToList();
            Assert.Equal(500, keys.Count);
            Assert.Equal(500, keys.Distinct(StringComparer.Ordinal).Count());
            Assert.Equal("cpu:oldest", keys[0]);
            Assert.Equal("cpu:fill501", keys[1]);
            Assert.DoesNotContain("cpu:fill1", keys);
            Assert.DoesNotContain("cpu:fill2", keys);

            /* A write reads its own mark by key, so a mark past the cap is still found. */
            var again = Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(postgres, Server, "cpu:fill1", null, T0.AddDays(3), NullLogger.Instance, ct));
            Assert.Equal("unchanged", again.GetProperty("status").GetString());
            Assert.Equal("cpu:fill1", again.GetProperty("mark").GetProperty("problem_key").GetString());

            /* The other server has no marks: nothing is truncated there. */
            await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(postgres, OtherServer, "cpu:crossed", null, T0, NullLogger.Instance, ct);
            var other = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, OtherServer, null, T0.AddDays(3), ct));
            Assert.Equal(1, other.GetProperty("marks_total").GetInt32());
            Assert.False(other.GetProperty("marks_truncated").GetBoolean());
        });
    }

    [Fact]
    public async Task AHostileProblemKeyOrReason_IsRefusedWithNothingWritten_OrStoredAsData()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            string[] hostileKeys =
            [
                "cpu'crossed", "cpu;crossed", "cpu:crossed'; DROP TABLE config.perfcast_problem_marks; --", "cpu crossed", "cpu:\ncrossed",
                "cpu:\u0001crossed", "cpu:\u0000crossed", "cpu:\"crossed\"", new string('k', PerfCastSavedProjectionStore.MaxProblemKeyLength + 1), "", "   ",
                "cpu:%G1", "cpu:%", "cpu:a~b", "cpu:a+b", "cpu:a#b",
            ];
            foreach (var key in hostileKeys)
            {
                Assert.Equal("invalid", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                    postgres, Server, key, "fixed", T0, NullLogger.Instance, ct)).GetProperty("status").GetString());
                Assert.Equal("invalid", Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                    postgres, Server, key, "known batch job", T0, NullLogger.Instance, ct)).GetProperty("status").GetString());
            }

            string[] refusedReasons = [new string('r', PerfCastSavedProjectionStore.MaxReasonLength + 1), "fixed\nby an index", "fixed\u0007", "a\u0000b", "tab\there"];
            foreach (var reason in refusedReasons)
            {
                Assert.Equal("invalid", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                    postgres, Server, "cpu:crossed", reason, T0, NullLogger.Instance, ct)).GetProperty("status").GetString());
            }

            Assert.Equal(0L, await CountMarksAsync(postgres, ct));

            /* Quotes, a semicolon and SQL text in a reason are stored as data, read back exactly, and run nothing. */
            const string SqlText = "it's \"fixed\"; DROP TABLE config.perfcast_problem_marks; SELECT 1 -- done";
            Assert.Equal("marked", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, Server, "cpu:crossed", SqlText, T0, NullLogger.Instance, ct)).GetProperty("status").GetString());
            Assert.Equal(SqlText, (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, "cpu:crossed", 30, ct))!.Reason);
            var longest = new string('r', PerfCastSavedProjectionStore.MaxReasonLength);
            Assert.Equal("marked", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, Server, "cpu:" + new string('k', PerfCastSavedProjectionStore.MaxProblemKeyLength - 4), longest, T0, NullLogger.Instance, ct)).GetProperty("status").GetString());

            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, "cpu:crossed", T0.AddDays(8), 30, ct);
            Assert.Equal("invalid", Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                postgres, Server, "cpu:crossed", "known\u0000batch", T0.AddDays(8), NullLogger.Instance, ct)).GetProperty("status").GetString());
            Assert.Equal("invalid", Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                postgres, Server, "cpu:crossed", new string('r', PerfCastSavedProjectionStore.MaxReasonLength + 1), T0.AddDays(8), NullLogger.Instance, ct)).GetProperty("status").GetString());
            Assert.Null((await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, "cpu:crossed", 30, ct))!.DismissedAgainAt);
            Assert.Equal("dismissed", Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                postgres, Server, "cpu:crossed", SqlText, T0.AddDays(8), NullLogger.Instance, ct)).GetProperty("status").GetString());
            Assert.Equal(SqlText, (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, "cpu:crossed", 30, ct))!.DismissedAgainReason);
            Assert.Equal(2L, await CountMarksAsync(postgres, ct));
        });
    }

    [Fact]
    public async Task AServerNameThatFitsTwoServers_IsRefusedByBothWrites_AndNothingIsWritten()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            const string Both = "perfcast-saved";
            Assert.Equal("invalid", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, Both, "cpu:crossed", "fixed", T0, NullLogger.Instance, ct)).GetProperty("status").GetString());
            Assert.Equal(0L, await CountMarksAsync(postgres, ct));

            /* A mark that came back on the first server is not dismissed through a name that fits both. */
            await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, "cpu:crossed", T0, "mcp:test", null, 30, ct);
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, "cpu:crossed", T0.AddDays(8), 30, ct);
            Assert.Equal("invalid", Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                postgres, Both, "cpu:crossed", "known batch job", T0.AddDays(8), NullLogger.Instance, ct)).GetProperty("status").GetString());
            var mark = await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, "cpu:crossed", 30, ct);
            Assert.NotNull(mark);
            Assert.Null(mark.DismissedAgainAt);
            Assert.Equal(PerfCastMarkState.CameBack, mark.StateAt(T0.AddDays(8)));
            Assert.Equal(1L, await CountMarksAsync(postgres, ct));
        });
    }

    [Fact]
    public async Task AListPastTheResponseBudget_IsCutUnderIt_WithTheTotalsRight_AndTheNextOffsetReadsTheRestWithNothingLostOrRepeated()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            /* 52 saved projections, one a minute apart back from T0: the newest 50 are listed, the two oldest are not. */
            await using (var fill = postgres.CreateCommand(
                "INSERT INTO config.perfcast_saved_projections (server_id, saved_at, saved_by, model, lookback_days, lookahead_days, queries_multiplier) " +
                "SELECT $1, $2 - g * interval '1 minute', 'mcp:test', 'hour_of_week_median', 28, 28, 1 FROM generate_series(1, 52) AS g"))
            {
                fill.Parameters.AddWithValue(ServerId);
                fill.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = T0 });
                await fill.ExecuteNonQueryAsync(ct);
            }

            /* 120 marks with a 400-character reason each, well past the 32 KB budget with the projections. The newest mark is cpu:m120. */
            await using (var fill = postgres.CreateCommand(
                "INSERT INTO config.perfcast_problem_marks (server_id, problem_key, marked_at, marked_by, reason) " +
                "SELECT $1, 'cpu:m' || g, $2 + g * interval '1 minute', 'mcp:test', repeat('r', 400) FROM generate_series(1, 120) AS g"))
            {
                fill.Parameters.AddWithValue(ServerId);
                fill.Parameters.Add(new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.TimestampTz, Value = T0 });
                await fill.ExecuteNonQueryAsync(ct);
            }

            var pages = await ReadListPagesAsync(postgres, Server, T0.AddDays(1), ct);
            Assert.True(pages.Count > 1, "the list fit one page, so the budget was not tested");
            Assert.True(pages[0].GetProperty("truncated").GetBoolean());
            Assert.All(pages, page =>
            {
                Assert.Equal(50, page.GetProperty("count").GetInt32());
                Assert.Equal(52, page.GetProperty("projections_total").GetInt32());
                Assert.True(page.GetProperty("projections_truncated").GetBoolean());
                Assert.Equal(120, page.GetProperty("marks_total").GetInt32());
                Assert.False(page.GetProperty("marks_truncated").GetBoolean());
                Assert.Equal(120, page.GetProperty("marks_summary").GetProperty("not_confirmed_yet").GetInt32());
            });

            /* Every listed projection once, newest first, then every mark once, newest activity first. */
            var projections = pages.SelectMany(p => p.GetProperty("projections").EnumerateArray()).ToList();
            Assert.Equal(50, projections.Select(p => p.GetProperty("projection_id").GetInt64()).Distinct().Count());
            var savedAt = projections.Select(p => p.GetProperty("saved_at").GetDateTime()).ToList();
            Assert.Equal(50, savedAt.Count);
            Assert.Equal(T0.AddMinutes(-1), savedAt[0]);
            Assert.Equal(T0.AddMinutes(-50), savedAt[^1]);
            Assert.Equal(savedAt.OrderByDescending(t => t).ToList(), savedAt);
            var keys = pages.SelectMany(p => p.GetProperty("marks").EnumerateArray()).Select(m => m.GetProperty("problem_key").GetString()).ToList();
            Assert.Equal(120, keys.Count);
            Assert.Equal(120, keys.Distinct(StringComparer.Ordinal).Count());
            Assert.Equal("cpu:m120", keys[0]);
            Assert.Equal("cpu:m1", keys[^1]);

            /* An offset past the end answers the totals and nothing more to read. */
            var past = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, T0.AddDays(1), ct, 10_000));
            Assert.False(past.GetProperty("truncated").GetBoolean());
            Assert.Equal(0, past.GetProperty("projections").GetArrayLength());
            Assert.Equal(0, past.GetProperty("marks").GetArrayLength());
            Assert.Equal(52, past.GetProperty("projections_total").GetInt32());
            Assert.Equal(120, past.GetProperty("marks_total").GetInt32());
        });
    }

    [Fact]
    public async Task ADismissalOfAMarkRemovedAndMarkedAgainAfterItWasRead_DismissesNothing_AndSaysTheMarkChanged_AndAPlainDismissalStillWorks()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            const string Key = "cpu:crossed";
            var now = T0.AddDays(20);
            await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, Key, T0, "mcp:test", null, 30, ct);
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, Key, T0.AddDays(8), 30, ct);
            var first = (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, Key, 30, ct))!;
            Assert.Equal(PerfCastMarkState.CameBack, first.StateAt(now));

            /* Between the call's read and its dismissal the mark is removed and the problem marked again, and the new mark came back too, so
               only its mark_id tells it apart from the mark the call read. */
            long secondId = 0;
            var raced = Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                postgres, Server, Key, "known batch job", now, NullLogger.Instance, ct,
                afterRead: async c =>
                {
                    Assert.NotNull(await PerfCastSavedProjectionStore.RemoveMarkAsync(postgres, ServerId, Key, 30, c));
                    await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, Key, T0.AddDays(1), "mcp:test", "fixed again", 30, c);
                    await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, Key, T0.AddDays(10), 30, c);
                    secondId = (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, Key, 30, c))!.MarkId;
                }));
            Assert.NotEqual(first.MarkId, secondId);
            Assert.Equal("unchanged", raced.GetProperty("status").GetString());
            Assert.Contains($"mark {first.MarkId} was removed, marked again or dismissed by another call", raced.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Equal(secondId, raced.GetProperty("mark").GetProperty("mark_id").GetInt64());
            Assert.Equal("came_back", raced.GetProperty("mark").GetProperty("state").GetString());
            var second = (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, Key, 30, ct))!;
            Assert.Null(second.DismissedAgainAt);
            Assert.Equal("fixed again", second.Reason);

            /* The same call with nothing in between dismisses the mark it reads. */
            var plain = Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(postgres, Server, Key, "known batch job", now, NullLogger.Instance, ct));
            Assert.Equal("dismissed", plain.GetProperty("status").GetString());
            Assert.Equal(secondId, plain.GetProperty("mark").GetProperty("mark_id").GetInt64());
            Assert.Equal("dismissed_again", plain.GetProperty("mark").GetProperty("state").GetString());

            /* The list carries the mark_id the dismissal is fenced on. */
            var listed = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, now, ct))
                .GetProperty("marks").EnumerateArray().Single();
            Assert.Equal(secondId, listed.GetProperty("mark_id").GetInt64());
        });
    }

    /// <summary>#10631: a new mark answers the row the call wrote. Between the write and the answer another call removes the mark and marks the
    /// problem again as another operator, and the answer still names this call's mark. A problem already marked whose mark is removed before the
    /// read answers unchanged with no mark and says so, and with nothing in between the answers are the stored mark.</summary>
    [Fact]
    public async Task AMarkRemovedAndMarkedAgainByAnotherCallAfterItWasWritten_AnswersTheCallsOwnMark()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            const string Key = "cpu:crossed";
            long otherId = 0;
            var raced = Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, Server, Key, "fixed", T0, NullLogger.Instance, ct,
                afterWrite: async c =>
                {
                    Assert.NotNull(await PerfCastSavedProjectionStore.RemoveMarkAsync(postgres, ServerId, Key, 30, c));
                    otherId = (await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, Key, T0.AddHours(1), "mcp:someone else", "known batch job", 30, c))!.MarkId;
                }));
            Assert.Equal("marked", raced.GetProperty("status").GetString());
            var own = raced.GetProperty("mark");
            Assert.NotEqual(0, otherId);
            Assert.NotEqual(otherId, own.GetProperty("mark_id").GetInt64());
            Assert.Equal("fixed", own.GetProperty("reason").GetString());
            Assert.NotEqual("mcp:someone else", own.GetProperty("marked_by").GetString());
            var stored = (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, Key, 30, ct))!;
            Assert.Equal(otherId, stored.MarkId);
            Assert.Equal("known batch job", stored.Reason);

            /* Already marked, and the mark removed by another call before the read: nothing changed and there is no mark to show. */
            var gone = Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, Server, Key, "fixed", T0.AddDays(1), NullLogger.Instance, ct,
                afterWrite: async c => Assert.NotNull(await PerfCastSavedProjectionStore.RemoveMarkAsync(postgres, ServerId, Key, 30, c))));
            Assert.Equal("unchanged", gone.GetProperty("status").GetString());
            Assert.Equal(JsonValueKind.Null, gone.GetProperty("mark").ValueKind);
            Assert.Contains("removed by another call before it was read", gone.GetProperty("message").GetString(), StringComparison.Ordinal);
            Assert.Equal(0L, await CountMarksAsync(postgres, ct));

            /* With nothing in between, a new mark answers the stored row and marking it again answers the same mark unchanged. */
            var plain = Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(postgres, Server, Key, "accepted risk", T0.AddDays(2), NullLogger.Instance, ct));
            Assert.Equal("marked", plain.GetProperty("status").GetString());
            var plainStored = (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, Key, 30, ct))!;
            Assert.Equal(plainStored.MarkId, plain.GetProperty("mark").GetProperty("mark_id").GetInt64());
            Assert.Equal(plainStored.MarkedBy, plain.GetProperty("mark").GetProperty("marked_by").GetString());
            var again = Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(postgres, Server, Key, "other", T0.AddDays(3), NullLogger.Instance, ct));
            Assert.Equal("unchanged", again.GetProperty("status").GetString());
            Assert.Equal(plainStored.MarkId, again.GetProperty("mark").GetProperty("mark_id").GetInt64());
            Assert.Equal("accepted risk", again.GetProperty("mark").GetProperty("reason").GetString());
        });
    }

    [Fact]
    public async Task ASecondDismissalThroughTheStore_IsWrittenOnlyForAMarkThatCameBack_AndOnlyOnce()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            /* Never seen, and seen only inside the first 7 days: both still hidden at day 20, so a direct store call writes nothing. */
            await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, "cpu:quiet", T0, "mcp:test", null, 30, ct);
            await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, "storage:data", T0, "mcp:test", null, 30, ct);
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, "storage:data", T0.AddDays(3), 30, ct);
            foreach (var key in new[] { "cpu:quiet", "storage:data" })
            {
                var mark = (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, key, 30, ct))!;
                Assert.False(await PerfCastSavedProjectionStore.DismissAgainAsync(postgres, ServerId, key, mark.MarkId, T0.AddDays(20), "mcp:test", "known batch job", 30, ct));
                Assert.Null((await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, key, 30, ct))!.DismissedAgainAt);
            }

            /* Seen at day 8: a dismissal dated day 6, before the mark can come back, writes nothing. Day 9 writes it, and a later one keeps it. */
            await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, "storage:log", T0, "mcp:test", null, 30, ct);
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, "storage:log", T0.AddDays(8), 30, ct);
            var log = (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, "storage:log", 30, ct))!;
            Assert.False(await PerfCastSavedProjectionStore.DismissAgainAsync(postgres, ServerId, "storage:log", log.MarkId, T0.AddDays(6), "mcp:test", "too early", 30, ct));
            Assert.True(await PerfCastSavedProjectionStore.DismissAgainAsync(postgres, ServerId, "storage:log", log.MarkId, T0.AddDays(9), "mcp:test", "known batch job", 30, ct));
            Assert.False(await PerfCastSavedProjectionStore.DismissAgainAsync(postgres, ServerId, "storage:log", log.MarkId, T0.AddDays(10), "mcp:other", "second try", 30, ct));
            var dismissed = (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, "storage:log", 30, ct))!;
            Assert.Equal("known batch job", dismissed.DismissedAgainReason);
            Assert.Equal("mcp:test", dismissed.DismissedAgainBy);
            Assert.Equal(T0.AddDays(9), dismissed.DismissedAgainAt);
        });
    }

    [Fact]
    public async Task MarksAndProjections_StayOnTheirServer_OnReadAndWrite()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            Assert.Equal("marked", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, OtherServer, "cpu:crossed", "on the other server", T0, NullLogger.Instance, ct)).GetProperty("status").GetString());
            Assert.Equal("marked", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, Server, "cpu:other", "fixed", T0, NullLogger.Instance, ct)).GetProperty("status").GetString());

            async Task<string[]> KeysAsync(string server) =>
                Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, server, null, T0.AddDays(1), ct))
                    .GetProperty("marks").EnumerateArray().Select(m => m.GetProperty("problem_key").GetString()!).ToArray();
            Assert.Equal(new[] { "cpu:other" }, await KeysAsync(Server));
            Assert.Equal(new[] { "cpu:crossed" }, await KeysAsync(OtherServer));

            /* A sighting or a check on the first server for the other server's key changes nothing there. */
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, "cpu:crossed", T0.AddDays(8), 30, ct);
            await PerfCastSavedProjectionStore.RecordCheckedAsync(postgres, ServerId, "cpu:crossed", T0.AddDays(8), 30, ct);
            var untouched = await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, OtherServerId, "cpu:crossed", 30, ct);
            Assert.NotNull(untouched);
            Assert.Null(untouched.LastSeenAt);
            Assert.Null(untouched.LastCheckedAt);
            Assert.Null(await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, "cpu:crossed", 30, ct));

            /* The other server's mark came back. A dismissal through the first server's name finds no mark and leaves it as it is. */
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, OtherServerId, "cpu:crossed", T0.AddDays(8), 30, ct);
            Assert.Equal("unchanged", Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                postgres, Server, "cpu:crossed", "known batch job", T0.AddDays(8), NullLogger.Instance, ct)).GetProperty("status").GetString());
            var stillBack = await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, OtherServerId, "cpu:crossed", 30, ct);
            Assert.NotNull(stillBack);
            Assert.Null(stillBack.DismissedAgainAt);
            Assert.Equal(PerfCastMarkState.CameBack, stillBack.StateAt(T0.AddDays(8)));
            Assert.Equal("unchanged", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(
                postgres, OtherServer, "cpu:crossed", "again", T0.AddDays(8), NullLogger.Instance, ct)).GetProperty("status").GetString());
            Assert.Equal("dismissed", Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                postgres, OtherServer, "cpu:crossed", "known batch job", T0.AddDays(8), NullLogger.Instance, ct)).GetProperty("status").GetString());
            Assert.Equal(new[] { "cpu:other" }, await KeysAsync(Server));

            /* A projection saved for the other server is not read through the first server's name. */
            var otherProjection = await SaveAsync(postgres, T0, ct, OtherServerId);
            Assert.Equal("empty", Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(
                postgres, Server, otherProjection, T0, ct)).GetProperty("status").GetString());
            Assert.Equal(otherProjection, Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(
                postgres, OtherServer, otherProjection, T0, ct)).GetProperty("projection").GetProperty("projection_id").GetInt64());
            Assert.Equal(0, Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Server, null, T0, ct)).GetProperty("count").GetInt32());
        });
    }

    [Fact]
    public async Task TheRetentionPurge_RemovesSavedProjectionsAndMarksPastTheirYear_AndKeepsTheRest()
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            var sweepNow = T0.AddDays(400);
            var old = await SaveAsync(postgres, T0, ct);
            var recent = await SaveAsync(postgres, sweepNow.AddDays(-10), ct);
            await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, "cpu:old", T0, "mcp:test", null, 30, ct);
            await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, "cpu:seen", T0, "mcp:test", null, 30, ct);
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, "cpu:seen", sweepNow.AddDays(-5), 30, ct);

            /* Two marks that came back and were dismissed again. The rule still sees the first one's problem, so it stays dismissed. The
               second one's problem has not been seen for over a year, so it goes. */
            foreach (var key in new[] { "cpu:dismissed-seen", "cpu:dismissed-quiet" })
            {
                await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, key, T0, "mcp:test", null, 30, ct);
                await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, key, T0.AddDays(8), 30, ct);
                var markId = (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, ServerId, key, 30, ct))!.MarkId;
                Assert.True(await PerfCastSavedProjectionStore.DismissAgainAsync(postgres, ServerId, key, markId, T0.AddDays(9), "mcp:test", "known batch job", 30, ct));
            }

            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, ServerId, "cpu:dismissed-seen", sweepNow.AddDays(-2), 30, ct);

            /* A check that did not see the problem is not activity: a mark checked yesterday and never seen goes after its year. */
            await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, "cpu:checked", T0, "mcp:test", null, 30, ct);
            await PerfCastSavedProjectionStore.RecordCheckedAsync(postgres, ServerId, "cpu:checked", sweepNow.AddDays(-1), 30, ct);

            await DarlingRetention.PurgeWithPacerAsync(postgres, timescaleAvailable: false, NullLogger.Instance, ct, nowUtc: sweepNow);

            Assert.Null(await PerfCastSavedProjectionStore.GetAsync(postgres, ServerId, old, 30, ct));
            Assert.NotNull(await PerfCastSavedProjectionStore.GetAsync(postgres, ServerId, recent, 30, ct));
            await using var count = postgres.CreateCommand("SELECT count(*) FROM config.perfcast_projection_hours WHERE projection_id = $1");
            count.Parameters.AddWithValue(old);
            Assert.Equal(0L, (long)(await count.ExecuteScalarAsync(ct))!);
            var marks = (await PerfCastSavedProjectionStore.ReadMarksAsync(postgres, ServerId, PerfCastSavedProjectionStore.MaxMarksRead, 30, ct)).Marks;
            Assert.Equal(new[] { "cpu:dismissed-seen", "cpu:seen" }, marks.Select(m => m.ProblemKey).Order(StringComparer.Ordinal).ToArray());
            Assert.Equal(PerfCastMarkState.DismissedAgain, marks.Single(m => m.ProblemKey == "cpu:dismissed-seen").StateAt(sweepNow));
        });
    }

    /// <summary>The purge's cutoff is one UTC instant whatever the session TimeZone: 5 hours inside the year stays and 5 hours past it goes,
    /// in a zone 12 hours east of UTC (a naive cutoff would keep the expired rows) and 10 hours west (it would delete the kept ones).</summary>
    [Theory]
    [InlineData("Etc/GMT-12")]
    [InlineData("Etc/GMT+10")]
    public async Task TheRetentionPurge_CutsAtTheSameInstant_WhateverTheSessionTimeZone(string zone)
    {
        await WithStoreAsync(async (postgres, ct) =>
        {
            await using (var show = postgres.CreateCommand("SELECT current_setting('TimeZone')"))
            {
                Assert.Equal(zone, (string?)await show.ExecuteScalarAsync(ct));
            }

            var sweepNow = T0.AddDays(400);
            var cutoff = sweepNow.AddDays(-DarlingRetention.PerfCastSavedRetentionDays);
            var expired = await SaveAsync(postgres, cutoff.AddHours(-5), ct);
            var kept = await SaveAsync(postgres, cutoff.AddHours(5), ct);
            await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, "cpu:expired", cutoff.AddHours(-5), "mcp:test", null, 30, ct);
            await PerfCastSavedProjectionStore.MarkAsync(postgres, ServerId, "cpu:kept", cutoff.AddHours(5), "mcp:test", null, 30, ct);

            await DarlingRetention.PurgeWithPacerAsync(postgres, timescaleAvailable: false, NullLogger.Instance, ct, nowUtc: sweepNow);

            Assert.Null(await PerfCastSavedProjectionStore.GetAsync(postgres, ServerId, expired, 30, ct));
            Assert.NotNull(await PerfCastSavedProjectionStore.GetAsync(postgres, ServerId, kept, 30, ct));
            var marks = (await PerfCastSavedProjectionStore.ReadMarksAsync(postgres, ServerId, PerfCastSavedProjectionStore.MaxMarksRead, 30, ct)).Marks;
            Assert.Equal(new[] { "cpu:kept" }, marks.Select(m => m.ProblemKey).ToArray());
        }, zone);
    }
}
