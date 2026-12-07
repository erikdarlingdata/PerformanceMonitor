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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#10531: the reason a projection's mark shows.</summary>
public sealed class PerfCastMarkReasonShownTests
{
    [Fact]
    public void AReasonPastTheCap_IsCutWithDots_NeverBetweenTheHalvesOfASurrogatePair_AndAShortOneIsWhole()
    {
        var cap = DarlingMcpHeadroomTools.MarkReasonShown;
        Assert.Null(DarlingMcpHeadroomTools.ShownReason(null));
        Assert.Equal("fixed", DarlingMcpHeadroomTools.ShownReason("fixed"));
        Assert.Equal(new string('a', cap), DarlingMcpHeadroomTools.ShownReason(new string('a', cap)));
        Assert.Equal(new string('a', cap) + "...", DarlingMcpHeadroomTools.ShownReason(new string('a', cap + 1)));
        /* A pair whose high half is the last character the cap keeps is left out whole. */
        var pair = new string('a', cap - 1) + "\U0001F600" + "tail";
        Assert.Equal(new string('a', cap - 1) + "...", DarlingMcpHeadroomTools.ShownReason(pair));
    }
}

/// <summary>
/// #10531: the problem keys <c>get_headroom_projection</c> raises, the marks it joins by key, the rule pass that records sightings and
/// checks, and <c>confirmed_by_data</c> answered from the stored rule. The pass runs as of the wall clock, so the data is laid out relative
/// to it.
/// #1776 own-store: each test mints its own scratch database through <see cref="ScratchPostgres"/>.
/// </summary>
public sealed class PerfCastMarksWiringLiveTests
{
    private const string Box = "darling-marks-box";
    private const string Two = "darling-marks-two";
    private static readonly int BoxId = ServerIdHelper.GetDeterministicHashCode(Box);
    private static readonly int TwoId = ServerIdHelper.GetDeterministicHashCode(Two);
    private const string CpuKey = "cpu:crossed";
    private const string FullKey = "storage:FullDb:FullDb_1";
    private const string StaticKey = "storage:StaticDb:StaticDb_1";

    private static readonly DateTime Now = new(DateTime.UtcNow.Year, DateTime.UtcNow.Month, DateTime.UtcNow.Day, DateTime.UtcNow.Hour, 0, 0, DateTimeKind.Utc);

    private static string? ConnectionString => Environment.GetEnvironmentVariable("DARLING_TEST_PG");

    private static JsonElement Parse(string json) => JsonDocument.Parse(json).RootElement;

    private static async Task WithStoreAsync(Func<NpgsqlConnection, CancellationToken, Task> seed, Func<NpgsqlDataSource, NpgsqlConnection, CancellationToken, Task> body)
    {
        var cs = ConnectionString;
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the PerfCast marks wiring live tests (they mint their own scratch database).");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await using (var probe = new NpgsqlCommand("SELECT to_regclass('collect." + TimescaleSupport.PerfmonIntervalBaselineView + "') IS NULL", connection))
        {
            if (await probe.ExecuteScalarAsync(ct) is true)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct, TimescaleSupport.CreateBaselineFallbackViewSql(TimescaleSupport.PerfmonIntervalBaselineView, TimescaleSupport.CreatePerfmonIntervalBaselineSql));
            }
        }

        foreach (var (id, name) in new[] { (BoxId, Box), (TwoId, Two) })
        {
            await DarlingMcpTestData.RegisterServerAsync(connection, id, name, ct);
            /* The mark tools resolve the server through the monitored servers list, as every write does. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "INSERT INTO config.config_monitored_servers (server_id, name, host) VALUES ($1, $2, 'h1')", id, name);
        }
        var bodySucceeded = false;
        try
        {
            await seed(connection, ct);
            await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
            await body(postgres, connection, ct);
            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(scratch.ConnectionString, bodySucceeded, static (_, _) => Task.CompletedTask);
        }
    }

    /// <summary>14 days of minute CPU at <paramref name="percent"/> and 8 CPUs, ending at <see cref="Now"/>, or
    /// <paramref name="endDaysAgo"/> days before it.</summary>
    private static async Task CpuAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string server, int percent, int endDaysAgo = 0)
    {
        var to = Now.AddDays(-endDaysAgo);
        var from = to.AddDays(-14);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
SELECT (extract(epoch FROM t)::bigint / 60) * 1000 + ($1::bigint % 1000 + 1000) % 1000, t, $1, $2, t, $5, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 minute', interval '1 minute') AS t",
            serverId, server, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to), percent);
        await DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.cpu_scheduler_stats
    (collection_id, collection_time, server_id, server_name, max_workers_count, scheduler_count, cpu_count,
     total_runnable_tasks_count, total_work_queue_count, total_current_workers_count, avg_runnable_tasks_count, runnable_percent)
SELECT extract(epoch FROM t)::bigint * 10 + part, t, $1, $2, 960, 8, CASE WHEN part = 0 THEN 8 ELSE 1 END, 0, 0, 20, 0, 0
FROM generate_series($3::timestamp, $4::timestamp - interval '1 hour', interval '1 hour') AS t
CROSS JOIN (VALUES (0), (1)) AS p(part)",
            serverId, server, DarlingMcpTestData.Naive(from), DarlingMcpTestData.Naive(to));
    }

    private static int s_sizeIdBase = 3000;

    /// <summary>One size row a day for one data file over the 60 days before <see cref="Now"/>, used reaching <paramref name="usedLast"/>
    /// and growing <paramref name="slope"/> MB a day, with <paramref name="volumeFree"/> MB free on its volume. With <paramref name="lastDay"/>
    /// below 0 the rows stop that many days before the last one, and with <paramref name="firstDay"/> above -59 they start that many days
    /// before it.</summary>
    private static Task FileAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string server, string database, decimal usedLast, decimal slope, decimal volumeFree,
        int lastDay = 0, int firstDay = -59) =>
        DarlingMcpTestData.ExecAsync(c, ct,
            @"INSERT INTO collect.database_size_stats
    (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc,
     used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
SELECT $9::bigint * 1000 + 500 + d, $3::timestamp + d * interval '1 day', $1, $2, $4, 1, $4 || '_1', 'ROWS',
       $5 + $6 * d, $5 + $6 * d, -1, $7, $8, 64
FROM generate_series($11::int, $10::int) AS d",
            serverId, server, DarlingMcpTestData.Naive(Now.AddHours(-18)), database, usedLast, slope, "D:\\", volumeFree,
            (long)Interlocked.Increment(ref s_sizeIdBase), lastDay, firstDay);

    /// <summary>CPU over its limit, one data file 15 days from its volume's limit (FullDb) and one that is not growing (StaticDb).</summary>
    private static async Task CrossingServerAsync(NpgsqlConnection c, CancellationToken ct, int serverId, string server)
    {
        await CpuAsync(c, ct, serverId, server, 90);
        await FileAsync(c, ct, serverId, server, "FullDb", 1000m, 10m, 150m);
        await FileAsync(c, ct, serverId, server, "StaticDb", 500m, 0m, 50000m);
    }

    private static Task<string> ReadAsync(NpgsqlDataSource postgres, string server, CancellationToken ct) =>
        DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, server, cancellationToken: ct);

    private static JsonElement FileNamed(JsonElement root, string database) =>
        root.GetProperty("storage").GetProperty("files").EnumerateArray().Single(f => f.GetProperty("database").GetString() == database);

    private static Task<PerfCastMarkRulePassResult> PassAsync(NpgsqlDataSource postgres, DateTime now, CancellationToken ct,
        Func<int, CancellationToken, Task<PerfCastRaisedProblems>>? raise = null, Func<int, CancellationToken, Task>? afterServer = null,
        TimeProvider? clock = null) =>
        PerfCastMarkRulePass.RunPassAsync(postgres, now, TimeSpan.FromSeconds(60), clock ?? TimeProvider.System, NullLogger.Instance, ct, raise, afterServer);

    private static async Task MarkAsync(NpgsqlDataSource postgres, string server, string key, string? reason, DateTime at, CancellationToken ct) =>
        Assert.Equal("marked", Parse(await DarlingMcpPerfCastSavedTools.MarkPerfCastProblemResolvedAsync(postgres, server, key, reason, at, NullLogger.Instance, ct)).GetProperty("status").GetString());

    [Fact]
    public async Task EachRaisedProblem_HasAWellFormedKey_AndTheSameProblemReadTwiceHasTheSameKey()
    {
        await WithStoreAsync((c, ct) => CrossingServerAsync(c, ct, BoxId, Box), async (postgres, _, ct) =>
        {
            var first = Parse(await ReadAsync(postgres, Box, ct));
            Assert.Equal("reached_at_today", first.GetProperty("cpu").GetProperty("state").GetString());
            Assert.Equal(CpuKey, first.GetProperty("cpu").GetProperty("problem_key").GetString());
            Assert.True(first.GetProperty("cpu").GetProperty("highlighted").GetBoolean());
            Assert.Equal(JsonValueKind.Null, first.GetProperty("cpu").GetProperty("mark").ValueKind);
            Assert.Equal(FullKey, FileNamed(first, "FullDb").GetProperty("problem_key").GetString());
            Assert.True(FileNamed(first, "FullDb").GetProperty("highlighted").GetBoolean());
            /* A file that does not reach its limit raises no problem. */
            Assert.Equal(JsonValueKind.Null, FileNamed(first, "StaticDb").GetProperty("problem_key").ValueKind);
            Assert.Equal(JsonValueKind.Null, FileNamed(first, "StaticDb").GetProperty("highlighted").ValueKind);
            Assert.True(PerfCastProblemKinds.IsWellFormed(CpuKey) && PerfCastProblemKinds.IsKnown(CpuKey));
            Assert.True(PerfCastProblemKinds.IsWellFormed(FullKey) && PerfCastProblemKinds.IsKnown(FullKey));

            /* A later read of the same data, and a read with a multiplier and every hour, name the same problems the same way. */
            var second = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, Box, queries_multiplier: 1.5, include_hours: true, cancellationToken: ct));
            Assert.Equal(CpuKey, second.GetProperty("cpu").GetProperty("problem_key").GetString());
            Assert.Equal(FullKey, FileNamed(second, "FullDb").GetProperty("problem_key").GetString());

            /* The pass's rule read raises exactly those two. */
            var raised = await DarlingMcpHeadroomTools.RaisedProblemsAsync(postgres, (BoxId, Box, Box), Now, ct);
            Assert.Equal(new[] { CpuKey, FullKey }, raised.Keys.Order(StringComparer.Ordinal).ToArray());
            /* Both raised keys were evaluated, and so was the file that does not reach its limit. */
            Assert.True(raised.Checks(CpuKey) && raised.Checks(FullKey) && raised.Checks(StaticKey));
            Assert.DoesNotContain(StaticKey, raised.Keys);
        });
    }

    [Fact]
    public async Task ARulePassWhoseStorageSnapshotReadFails_LogsTheFailOpenWarning()
    {
        /* #10793: the storage read's database states snapshot read fails (the table renamed away) and fails open, so the storage rule
           still runs on every database. The pass's logger takes the warning, so the failure is never silent. */
        await WithStoreAsync((c, ct) => CrossingServerAsync(c, ct, BoxId, Box), async (postgres, connection, ct) =>
        {
            await MarkAsync(postgres, Box, FullKey, null, Now.AddDays(-8), ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE collect.database_states RENAME TO database_states_away");
            var logger = new CapturingTestLogger();
            var pass = await PerfCastMarkRulePass.RunPassAsync(postgres, Now, TimeSpan.FromSeconds(60), TimeProvider.System, logger, ct);
            Assert.True(logger.Lines.Any(l => l.Contains("newest database_states snapshot", StringComparison.Ordinal)), logger.Joined);
            Assert.Equal((1, 0), (pass.Seen, pass.Failed));
        });
    }

    [Fact]
    public async Task AFileWithANullName_RaisesNoKey_AndTheReadAndThePassStillAnswer()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CrossingServerAsync(c, ct, BoxId, Box);
            /* A data file reaching its volume's limit as FullDb does, collected with no logical file name. */
            await DarlingMcpTestData.ExecAsync(c, ct,
                @"INSERT INTO collect.database_size_stats
    (collection_id, collection_time, server_id, server_name, database_name, file_id, file_name, file_type_desc,
     used_size_mb, total_size_mb, max_size_mb, volume_mount_point, volume_free_mb, auto_growth_mb)
SELECT $5::bigint * 1000 + 500 + d, $3::timestamp + d * interval '1 day', $1, $2, $4, 1, NULL, 'ROWS',
       1000 + 10 * d, 1000 + 10 * d, -1, 'E:\', 150, 64
FROM generate_series(-59, 0) AS d",
                BoxId, Box, DarlingMcpTestData.Naive(Now.AddHours(-18)), "NullNameDb", (long)Interlocked.Increment(ref s_sizeIdBase));
        }, async (postgres, _, ct) =>
        {
            var root = Parse(await ReadAsync(postgres, Box, ct));
            Assert.Equal(CpuKey, root.GetProperty("cpu").GetProperty("problem_key").GetString());
            var nameless = FileNamed(root, "NullNameDb");
            Assert.Equal("", nameless.GetProperty("file_name").GetString());
            Assert.True(nameless.GetProperty("status").GetString() is "at_limit" or "full_by", nameless.GetProperty("status").GetString());
            Assert.Equal(JsonValueKind.Null, nameless.GetProperty("problem_key").ValueKind);
            Assert.Equal(JsonValueKind.Null, nameless.GetProperty("highlighted").ValueKind);
            Assert.Equal(FullKey, FileNamed(root, "FullDb").GetProperty("problem_key").GetString());

            var raised = await DarlingMcpHeadroomTools.RaisedProblemsAsync(postgres, (BoxId, Box, Box), Now, ct);
            Assert.Equal(new[] { CpuKey, FullKey }, raised.Keys.Order(StringComparer.Ordinal).ToArray());

            /* The pass reads that server and records both sightings, with no failure. */
            await MarkAsync(postgres, Box, CpuKey, null, Now.AddDays(-8), ct);
            await MarkAsync(postgres, Box, FullKey, null, Now.AddDays(-8), ct);
            var pass = await PassAsync(postgres, Now, ct);
            Assert.Equal((2, 0, 0), (pass.Seen, pass.Checked, pass.Failed));
        });
    }

    [Fact]
    public async Task AHiddenMarkKeepsTheNumbers_ThePassBringsItBackOnDay7_AndASecondDismissalStaysDismissed()
    {
        await WithStoreAsync((c, ct) => CrossingServerAsync(c, ct, BoxId, Box), async (postgres, _, ct) =>
        {
            var before = Parse(await ReadAsync(postgres, Box, ct));
            var reason = "fixed by the index " + new string('x', 200);
            await MarkAsync(postgres, Box, CpuKey, reason, Now.AddDays(-8), ct);

            var hidden = Parse(await ReadAsync(postgres, Box, ct));
            var cpu = hidden.GetProperty("cpu");
            Assert.False(cpu.GetProperty("highlighted").GetBoolean());
            Assert.Equal("hidden", cpu.GetProperty("mark").GetProperty("state").GetString());
            /* One mark fits the budget with its reason, which shows its first characters. */
            Assert.Equal(reason[..DarlingMcpHeadroomTools.MarkReasonShown] + "...", cpu.GetProperty("mark").GetProperty("reason").GetString());
            Assert.False(hidden.TryGetProperty("marks_note", out var note) && note.ValueKind != JsonValueKind.Null);
            /* The mark keeps every number. */
            foreach (var field in new[] { "state", "headroom", "projected_weekly_peak_percent", "today_use_percent", "days", "limit" })
            {
                Assert.Equal(before.GetProperty("cpu").GetProperty(field).GetRawText(), cpu.GetProperty(field).GetRawText());
            }

            var pass = await PassAsync(postgres, Now, ct);
            Assert.Equal(1, pass.Seen);
            var back = Parse(await ReadAsync(postgres, Box, ct)).GetProperty("cpu");
            Assert.True(back.GetProperty("highlighted").GetBoolean());
            Assert.Equal("came_back", back.GetProperty("mark").GetProperty("state").GetString());
            var since = Now.ToString("MM-dd", CultureInfo.InvariantCulture);
            Assert.Equal($"marked resolved on {Now.AddDays(-8).ToString("MM-dd", CultureInfo.InvariantCulture)}, still in the data since {since}",
                back.GetProperty("mark").GetProperty("text").GetString());

            Assert.Equal("dismissed", Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                postgres, Box, CpuKey, "known batch job", DateTime.UtcNow, NullLogger.Instance, ct)).GetProperty("status").GetString());
            var dismissed = Parse(await ReadAsync(postgres, Box, ct)).GetProperty("cpu");
            Assert.False(dismissed.GetProperty("highlighted").GetBoolean());
            Assert.Equal("dismissed_again", dismissed.GetProperty("mark").GetProperty("state").GetString());
        });
    }

    [Fact]
    public async Task ThePass_SeesARaisedProblem_ChecksOneNotRaised_SkipsRecentMarksAndUnevaluatedFiles_AndTheCheckConfirmsTheResolution()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CrossingServerAsync(c, ct, BoxId, Box);
            await FileAsync(c, ct, BoxId, Box, "RecentDb", 500m, 0m, 50000m);
        }, async (postgres, _, ct) =>
        {
            /* GoneDb has no size row on a server whose storage is read: the rule never evaluates its key. */
            const string GoneKey = "storage:GoneDb:GoneDb_1";
            const string RecentKey = "storage:RecentDb:RecentDb_1";
            const string DismissedKey = "storage:DismissedDb:DismissedDb_1";
            await MarkAsync(postgres, Box, CpuKey, null, Now.AddDays(-8), ct);
            await MarkAsync(postgres, Box, StaticKey, null, Now.AddDays(-8), ct);
            await MarkAsync(postgres, Box, GoneKey, null, Now.AddDays(-8), ct);
            await MarkAsync(postgres, Box, RecentKey, null, Now.AddDays(-8), ct);
            await MarkAsync(postgres, Box, DismissedKey, null, Now.AddDays(-10), ct);
            await MarkAsync(postgres, Box, "worker_threads:instance", null, Now.AddDays(-8), ct);
            await PerfCastSavedProjectionStore.RecordCheckedAsync(postgres, BoxId, RecentKey, Now.AddHours(-19), 30, ct);
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, BoxId, DismissedKey, Now.AddDays(-2), 30, ct);
            Assert.Equal("dismissed", Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                postgres, Box, DismissedKey, "accepted risk", Now.AddDays(-1), NullLogger.Instance, ct)).GetProperty("status").GetString());

            var pass = await PassAsync(postgres, Now, ct);
            /* The gone file and the dismissed one, whose database has no size row either, are not evaluated. */
            Assert.Equal((1, 1, 2, 0, 0), (pass.Seen, pass.Checked, pass.Skipped, pass.Deferred, pass.Failed));
            async Task<PerfCastProblemMark> StoredAsync(string key) => (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, BoxId, key, 30, ct))!;
            Assert.Equal<DateTime?>(Now, (await StoredAsync(CpuKey)).LastSeenAt);
            Assert.Equal<DateTime?>(Now, (await StoredAsync(CpuKey)).LastCheckedAt);
            Assert.Null((await StoredAsync(StaticKey)).LastSeenAt);
            Assert.Equal<DateTime?>(Now, (await StoredAsync(StaticKey)).LastCheckedAt);
            Assert.Null((await StoredAsync(GoneKey)).LastSeenAt);
            Assert.Null((await StoredAsync(GoneKey)).LastCheckedAt);
            /* Checked 19 hours ago: not due. Dismissed again with no size row: due, but not evaluated. A kind whose rule is not wired: not read. */
            Assert.Equal<DateTime?>(Now.AddHours(-19), (await StoredAsync(RecentKey)).LastCheckedAt);
            Assert.Equal<DateTime?>(Now.AddDays(-2), (await StoredAsync(DismissedKey)).LastCheckedAt);
            Assert.Null((await StoredAsync("worker_threads:instance")).LastCheckedAt);

            /* 21 hours on, the recent mark is due and the others checked by this pass are not. The gone and dismissed files are due again and
               skipped again. */
            var later = await PassAsync(postgres, Now.AddHours(2), ct);
            Assert.Equal((0, 1, 2), (later.Seen, later.Checked, later.Skipped));

            /* The check on day 8 with no sighting is the data confirming the static file's resolution. The CPU problem is still in the data.
               The gone file was never evaluated, so nothing confirms it. */
            var root = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Box, null, Now.AddHours(3), ct));
            JsonElement MarkOf(string key) => root.GetProperty("marks").EnumerateArray().Single(m => m.GetProperty("problem_key").GetString() == key);
            Assert.True(MarkOf(StaticKey).GetProperty("confirmed_by_data").GetBoolean());
            Assert.Equal(JsonValueKind.Null, MarkOf(GoneKey).GetProperty("confirmed_by_data").ValueKind);
            Assert.False(MarkOf(CpuKey).GetProperty("confirmed_by_data").GetBoolean());
            Assert.Equal("came_back", MarkOf(CpuKey).GetProperty("state").GetString());
            Assert.Equal(2, root.GetProperty("marks_summary").GetProperty("confirmed_by_data").GetInt32());
            Assert.Equal(4, root.GetProperty("marks_summary").GetProperty("not_confirmed_yet").GetInt32());
        });
    }

    /// <summary>#10690 item 1: a dismissed mark whose problem is still in the data keeps getting sightings, so the year's purge keeps it and
    /// it stays dismissed.</summary>
    [Fact]
    public async Task ADismissedMarkWhoseProblemPersists_IsStillSeen_AndStaysDismissedPastTheYearsPurge()
    {
        await WithStoreAsync((c, ct) => CrossingServerAsync(c, ct, BoxId, Box), async (postgres, connection, ct) =>
        {
            var markedAt = Now.AddDays(-400);
            await MarkAsync(postgres, Box, CpuKey, null, markedAt, ct);
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, BoxId, CpuKey, markedAt.AddDays(7), 30, ct);
            Assert.Equal("dismissed", Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                postgres, Box, CpuKey, "known batch job", markedAt.AddDays(8), NullLogger.Instance, ct)).GetProperty("status").GetString());

            /* Day 400: the problem is still in the data, and the pass records it on the dismissed mark. */
            var pass = await PassAsync(postgres, Now, ct);
            Assert.Equal((1, 0, 0), (pass.Seen, pass.Checked, pass.Skipped));

            /* The purge of every mark with no activity in the year before day 400. */
            await using (var purge = new NpgsqlCommand(PerfCastSavedProjectionStore.PurgeMarksSql, connection))
            {
                purge.Parameters.AddWithValue(Now.AddDays(-365));
                await purge.ExecuteNonQueryAsync(ct);
            }

            var stored = await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, BoxId, CpuKey, 30, ct);
            Assert.NotNull(stored);
            Assert.Equal<DateTime?>(Now, stored.LastSeenAt);
            Assert.Equal(PerfCastMarkState.DismissedAgain, stored.StateAt(Now));
            var cpu = Parse(await ReadAsync(postgres, Box, ct)).GetProperty("cpu");
            Assert.False(cpu.GetProperty("highlighted").GetBoolean());
            Assert.Equal("dismissed_again", cpu.GetProperty("mark").GetProperty("state").GetString());
        });
    }

    /// <summary>#10690 item 3: with no counted CPU hour the rule still reads the engine edition, so an Azure SQL Database file near 16 TB,
    /// which has no 16 TB cap there, raises no storage key, while the same file on a boxed SQL Server does.</summary>
    [Fact]
    public async Task WithNoCountedCpuHour_AnAzureFileNear16TB_RaisesNoStorageKey_AndTheSameFileOnABoxedServerDoes()
    {
        const string BigKey = "storage:BigDb:BigDb_1";
        await WithStoreAsync(async (c, ct) =>
        {
            foreach (var (id, name, edition, engine) in new[] { (BoxId, Box, "SQL Azure", 5), (TwoId, Two, "Enterprise Edition", 3) })
            {
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, vcore_count) VALUES ($1, $2, $3, $4, $5, $6, 8, NULL)",
                    (long)Interlocked.Increment(ref s_sizeIdBase), DarlingMcpTestData.Naive(Now.AddDays(-1)), id, name, edition, engine);
                /* 16,700,000 MB used and growing 5,000 MB a day: 16 TB (16,777,216 MB) in about 15 days, with the volume far from full. */
                await FileAsync(c, ct, id, name, "BigDb", 16_700_000m, 5_000m, 100_000_000m);
            }
        }, async (postgres, _, ct) =>
        {
            var azure = await DarlingMcpHeadroomTools.RaisedProblemsAsync(postgres, (BoxId, Box, Box), Now, ct);
            Assert.False(azure.Checks(CpuKey));
            Assert.True(azure.Checks(BigKey));
            Assert.DoesNotContain(BigKey, azure.Keys);

            var boxed = await DarlingMcpHeadroomTools.RaisedProblemsAsync(postgres, (TwoId, Two, Two), Now, ct);
            Assert.False(boxed.Checks(CpuKey));
            Assert.Contains(BigKey, boxed.Keys);
        });
    }

    /// <summary>#10690 item 11: an anchored read takes each mark as it stood at as_of. A sighting after the anchor does not bring it back, a
    /// second dismissal after it does not count, and a mark made after it is no mark.</summary>
    [Fact]
    public async Task AnAnchoredRead_TakesEachMarkAsItStoodAtAsOf()
    {
        await WithStoreAsync((c, ct) => CrossingServerAsync(c, ct, BoxId, Box), async (postgres, _, ct) =>
        {
            await MarkAsync(postgres, Box, CpuKey, "fixed", Now.AddDays(-8), ct);
            Assert.Equal(1, (await PassAsync(postgres, Now.AddHours(-2), ct)).Seen);
            Assert.Equal("dismissed", Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                postgres, Box, CpuKey, "known batch job", Now.AddHours(-1), NullLogger.Instance, ct)).GetProperty("status").GetString());

            async Task<JsonElement> CpuAtAsync(DateTime? asOf) => Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, Box,
                as_of: asOf?.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture), cancellationToken: ct)).GetProperty("cpu");

            /* Before the sighting: hidden. */
            var beforeSighting = await CpuAtAsync(Now.AddHours(-3));
            Assert.Equal(CpuKey, beforeSighting.GetProperty("problem_key").GetString());
            Assert.Equal("hidden", beforeSighting.GetProperty("mark").GetProperty("state").GetString());
            Assert.False(beforeSighting.GetProperty("highlighted").GetBoolean());

            /* After the sighting and before the second dismissal: came back. */
            var beforeDismissal = await CpuAtAsync(Now.AddMinutes(-90));
            Assert.Equal("came_back", beforeDismissal.GetProperty("mark").GetProperty("state").GetString());
            Assert.True(beforeDismissal.GetProperty("highlighted").GetBoolean());

            /* Before the mark: no mark. */
            var beforeMark = await CpuAtAsync(Now.AddDays(-8).AddHours(-1));
            Assert.Equal(CpuKey, beforeMark.GetProperty("problem_key").GetString());
            Assert.Equal(JsonValueKind.Null, beforeMark.GetProperty("mark").ValueKind);
            Assert.True(beforeMark.GetProperty("highlighted").GetBoolean());

            /* With no anchor the marks stand as they are now. */
            var now = await CpuAtAsync(null);
            Assert.Equal("dismissed_again", now.GetProperty("mark").GetProperty("state").GetString());
            Assert.False(now.GetProperty("highlighted").GetBoolean());
        });
    }

    /// <summary>#10690 item 11, the answer with no counted CPU hour: its storage section takes each mark as it stood at as_of too, so a second
    /// dismissal after the anchor does not count and a mark made after it is no mark.</summary>
    [Fact]
    public async Task WithNoCountedCpuHour_AnAnchoredRead_TakesEachStorageMarkAsItStoodAtAsOf()
    {
        const string BigKey = "storage:BigDb:BigDb_1";
        await WithStoreAsync(async (c, ct) =>
        {
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO collect.server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, vcore_count) VALUES ($1, $2, $3, $4, 'Enterprise Edition', 3, 8, NULL)",
                (long)Interlocked.Increment(ref s_sizeIdBase), DarlingMcpTestData.Naive(Now.AddDays(-1)), TwoId, Two);
            /* No CPU row, and one file 16 TB reaches in about 15 days. */
            await FileAsync(c, ct, TwoId, Two, "BigDb", 16_700_000m, 5_000m, 100_000_000m);
        }, async (postgres, connection, ct) =>
        {
            var anchor = Now.AddHours(-1);
            async Task<JsonElement> FileAtAsync(DateTime? asOf)
            {
                var root = Parse(await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, Two,
                    as_of: asOf?.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture), cancellationToken: ct));
                Assert.Equal("unavailable", root.GetProperty("status").GetString());
                Assert.False(root.TryGetProperty("cpu", out _));
                return FileNamed(root, "BigDb");
            }

            /* Marked 8 days before, seen on day 7 so it came back before the anchor, and dismissed a second time after it. */
            await MarkAsync(postgres, Two, BigKey, "fixed", Now.AddDays(-8), ct);
            await PerfCastSavedProjectionStore.RecordSeenAsync(postgres, TwoId, BigKey, Now.AddHours(-3), 30, ct);
            Assert.Equal("dismissed", Parse(await DarlingMcpPerfCastSavedTools.DismissPerfCastProblemAsync(
                postgres, Two, BigKey, "known growth", Now.AddMinutes(-30), NullLogger.Instance, ct)).GetProperty("status").GetString());

            var beforeDismissal = await FileAtAsync(anchor);
            Assert.Equal(BigKey, beforeDismissal.GetProperty("problem_key").GetString());
            Assert.Equal("came_back", beforeDismissal.GetProperty("mark").GetProperty("state").GetString());
            Assert.True(beforeDismissal.GetProperty("highlighted").GetBoolean());

            var dismissedNow = await FileAtAsync(null);
            Assert.Equal("dismissed_again", dismissedNow.GetProperty("mark").GetProperty("state").GetString());
            Assert.False(dismissedNow.GetProperty("highlighted").GetBoolean());

            /* Removed and marked again after the anchor: at the anchor there is no mark, and the removed one is not replayed. */
            Assert.Equal("removed", Parse(await DarlingMcpPerfCastSavedTools.RemovePerfCastProblemMarkAsync(
                postgres, Two, BigKey, Now.AddMinutes(-20), NullLogger.Instance, ct)).GetProperty("status").GetString());
            await MarkAsync(postgres, Two, BigKey, "fixed again", Now.AddMinutes(-10), ct);

            var beforeMark = await FileAtAsync(anchor);
            Assert.Equal(BigKey, beforeMark.GetProperty("problem_key").GetString());
            Assert.Equal(JsonValueKind.Null, beforeMark.GetProperty("mark").ValueKind);
            Assert.True(beforeMark.GetProperty("highlighted").GetBoolean());

            var markedNow = await FileAtAsync(null);
            Assert.Equal("hidden", markedNow.GetProperty("mark").GetProperty("state").GetString());
            Assert.False(markedNow.GetProperty("highlighted").GetBoolean());
        });
    }

    [Fact]
    public async Task AFileLeftOutForACollectionGap_IsSkipped_NeverCheckedNorConfirmed_WhileAnotherDatabaseCollects()
    {
        const string OfflineKey = "storage:OfflineDb:OfflineDb_1";
        await WithStoreAsync(async (c, ct) =>
        {
            await CrossingServerAsync(c, ct, BoxId, Box);
            /* OfflineDb reached its limit, then its size collection stopped: its last row is 4 days old (no sample in the 3 days before). */
            await FileAsync(c, ct, BoxId, Box, "OfflineDb", 1000m, 10m, 150m, lastDay: -4);
        }, async (postgres, _, ct) =>
        {
            await MarkAsync(postgres, Box, OfflineKey, null, Now.AddDays(-8), ct);
            var pass = await PassAsync(postgres, Now, ct);
            Assert.Equal((0, 0, 1, 0), (pass.Seen, pass.Checked, pass.Skipped, pass.Failed));
            var stored = (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, BoxId, OfflineKey, 30, ct))!;
            Assert.Null(stored.LastSeenAt);
            Assert.Null(stored.LastCheckedAt);
            var root = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Box, null, Now.AddHours(1), ct));
            var mark = root.GetProperty("marks").EnumerateArray().Single(m => m.GetProperty("problem_key").GetString() == OfflineKey);
            Assert.Equal(JsonValueKind.Null, mark.GetProperty("confirmed_by_data").ValueKind);

            /* The other database still collects, so the storage section is read and raises its problem. */
            var raised = await DarlingMcpHeadroomTools.RaisedProblemsAsync(postgres, (BoxId, Box, Box), Now, ct);
            Assert.Contains(FullKey, raised.Keys);
            Assert.False(raised.Checks(OfflineKey));
        });
    }

    [Fact]
    public async Task AMarkWithADetailNoRuleMakes_IsSkipped_NeverCheckedNorConfirmed()
    {
        /* Well formed keys of a wired kind that no rule raises: a CPU detail other than crossed, a storage detail of the data and log shape,
           and a database with no file part. */
        var keys = new[] { "cpu:typo", "storage:data", "storage:FullDb" };
        await WithStoreAsync((c, ct) => CrossingServerAsync(c, ct, BoxId, Box), async (postgres, _, ct) =>
        {
            foreach (var key in keys)
            {
                await MarkAsync(postgres, Box, key, null, Now.AddDays(-8), ct);
            }

            var pass = await PassAsync(postgres, Now, ct);
            Assert.Equal((0, 0, keys.Length, 0), (pass.Seen, pass.Checked, pass.Skipped, pass.Failed));
            var root = Parse(await DarlingMcpPerfCastSavedTools.GetSavedPerfCastProjectionsAsync(postgres, Box, null, Now.AddHours(1), ct));
            foreach (var key in keys)
            {
                Assert.Null((await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, BoxId, key, 30, ct))!.LastCheckedAt);
                var mark = root.GetProperty("marks").EnumerateArray().Single(m => m.GetProperty("problem_key").GetString() == key);
                Assert.Equal(JsonValueKind.Null, mark.GetProperty("confirmed_by_data").ValueKind);
            }
        });
    }

    [Fact]
    public async Task ThePass_StopsAtItsDeadline_AndAServerWhoseReadThrowsDoesNotStopTheNext()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CrossingServerAsync(c, ct, BoxId, Box);
            await CrossingServerAsync(c, ct, TwoId, Two);
        }, async (postgres, connection, ct) =>
        {
            await MarkAsync(postgres, Box, CpuKey, null, Now.AddDays(-8), ct);
            await MarkAsync(postgres, Two, CpuKey, null, Now.AddDays(-8), ct);

            /* The read of whichever server comes first throws. The other is still checked. */
            int? thrown = null;
            var failing = await PassAsync(postgres, Now, ct, raise: (serverId, token) =>
            {
                if (thrown is null)
                {
                    thrown = serverId;
                    throw new InvalidOperationException("the rule read failed");
                }

                return DarlingMcpHeadroomTools.RaisedProblemsAsync(postgres, (serverId, "s", "s"), Now, token);
            });
            Assert.Equal((1, 1, 1), (failing.Failed, failing.Seen, failing.Deferred));
            var other = thrown == BoxId ? TwoId : BoxId;
            Assert.Null((await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, thrown!.Value, CpuKey, 30, ct))!.LastCheckedAt);
            Assert.Equal<DateTime?>(Now, (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, other, CpuKey, 30, ct))!.LastCheckedAt);

            /* A pass whose clock passes the deadline after the first server stops there, and the next pass resumes. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "UPDATE config.perfcast_problem_marks SET last_checked_at = NULL, last_seen_at = NULL, seen_since = NULL");
            var clock = new HandClock();
            var cut = await PassAsync(postgres, Now, ct, clock: clock, afterServer: (_, _) =>
            {
                clock.Advance(TimeSpan.FromSeconds(61));
                return Task.CompletedTask;
            });
            Assert.True(cut.DeadlineReached);
            Assert.Equal((1, 1), (cut.Seen, cut.Deferred));
            var rest = await PassAsync(postgres, Now, ct);
            Assert.False(rest.DeadlineReached);
            Assert.Equal((1, 0), (rest.Seen, rest.Deferred));
        });
    }

    [Fact]
    public async Task CpuHistoryOnlyBeforeAnOutage_AndAFileWithTooLittleHistory_AreSkipped_NeverCheckedNorConfirmed()
    {
        const string NewKey = "storage:NewDb:NewDb_1";
        await WithStoreAsync(async (c, ct) =>
        {
            /* CPU collection stopped 8 days ago, so every counted hour in the 28-day window is from before the mark. */
            await CpuAsync(c, ct, BoxId, Box, 30, endDaysAgo: 8);
            await FileAsync(c, ct, BoxId, Box, "StaticDb", 500m, 0m, 50000m);
            /* One fresh sample: the projection lists the file with no date. */
            await FileAsync(c, ct, BoxId, Box, "NewDb", 1000m, 10m, 150m, firstDay: 0);
        }, async (postgres, _, ct) =>
        {
            await MarkAsync(postgres, Box, CpuKey, null, Now.AddDays(-8), ct);
            await MarkAsync(postgres, Box, NewKey, null, Now.AddDays(-8), ct);
            await MarkAsync(postgres, Box, StaticKey, null, Now.AddDays(-8), ct);
            var pass = await PassAsync(postgres, Now, ct);
            Assert.Equal((0, 1, 2, 0), (pass.Seen, pass.Checked, pass.Skipped, pass.Failed));
            Assert.Null((await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, BoxId, CpuKey, 30, ct))!.LastCheckedAt);
            Assert.Null((await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, BoxId, NewKey, 30, ct))!.LastCheckedAt);
            Assert.Equal<DateTime?>(Now, (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, BoxId, StaticKey, 30, ct))!.LastCheckedAt);
        });
    }

    [Fact]
    public async Task AFailedStorageRead_KeepsTheCpuVerdict_AndChecksNoStorageMark()
    {
        await WithStoreAsync((c, ct) => CrossingServerAsync(c, ct, BoxId, Box), async (postgres, connection, ct) =>
        {
            await MarkAsync(postgres, Box, CpuKey, null, Now.AddDays(-8), ct);
            await MarkAsync(postgres, Box, StaticKey, null, Now.AddDays(-8), ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER VIEW v_database_size_stats RENAME TO v_database_size_stats_gone");
            var pass = await PassAsync(postgres, Now, ct);
            await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER VIEW v_database_size_stats_gone RENAME TO v_database_size_stats");
            Assert.Equal((1, 0, 1, 0), (pass.Seen, pass.Checked, pass.Skipped, pass.Failed));
            Assert.Equal<DateTime?>(Now, (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, BoxId, CpuKey, 30, ct))!.LastSeenAt);
            Assert.Null((await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, BoxId, StaticKey, 30, ct))!.LastCheckedAt);
        });
    }

    [Fact]
    public async Task AServerWhoseReadTakesTheDeadline_IsNotFirstInTheNextHourlyPass()
    {
        await WithStoreAsync(async (c, ct) =>
        {
            await CrossingServerAsync(c, ct, BoxId, Box);
            await CrossingServerAsync(c, ct, TwoId, Two);
        }, async (postgres, _, ct) =>
        {
            await MarkAsync(postgres, Box, CpuKey, null, Now.AddDays(-8), ct);
            await MarkAsync(postgres, Two, CpuKey, null, Now.AddDays(-8), ct);
            var firsts = new List<int>();
            foreach (var at in new[] { Now, Now.AddHours(1) })
            {
                var clock = new HandClock();
                var cut = await PassAsync(postgres, at, ct, clock: clock, raise: (serverId, token) =>
                {
                    /* The first server's read takes the whole deadline, so the pass records nothing. */
                    firsts.Add(serverId);
                    clock.Advance(TimeSpan.FromSeconds(61));
                    return DarlingMcpHeadroomTools.RaisedProblemsAsync(postgres, (serverId, "s", "s"), Now, token);
                });
                Assert.True(cut.DeadlineReached);
                Assert.Equal((0, 2), (cut.Seen, cut.Deferred));
            }

            Assert.Equal(2, firsts.Count);
            Assert.NotEqual(firsts[0], firsts[1]);
        });
    }

    [Fact]
    public async Task AMarkOnEveryProblem_KeepsTheAnswerWithinTheResponseBudget()
    {
        var databases = Enumerable.Range(1, DarlingMcpHeadroomTools.StorageFilesShownMost + 5).Select(n => string.Create(CultureInfo.InvariantCulture, $"Database{n:00}")).ToList();
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, Box, 90);
            foreach (var database in databases)
            {
                await FileAsync(c, ct, BoxId, Box, database, 1000m, 10m, 150m);
            }
        }, async (postgres, _, ct) =>
        {
            var reason = string.Concat(Enumerable.Repeat("é", 500));
            var first = Parse(await ReadAsync(postgres, Box, ct));
            var keys = first.GetProperty("storage").GetProperty("files").EnumerateArray().Select(f => f.GetProperty("problem_key").GetString()!).Prepend(CpuKey).ToList();
            Assert.Equal(DarlingMcpHeadroomTools.StorageFilesShownMost + 1, keys.Count);
            foreach (var key in keys)
            {
                await MarkAsync(postgres, Box, key, reason, Now.AddDays(-8), ct);
            }

            await PassAsync(postgres, Now, ct);
            foreach (var include in new[] { false, true })
            {
                var json = await DarlingMcpHeadroomTools.GetHeadroomProjection(postgres, Box, include_hours: include, cancellationToken: ct);
                var bytes = System.Text.Encoding.UTF8.GetByteCount(json);
                Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"{bytes} bytes with include_hours {include}");
                var root = Parse(json);
                Assert.Equal("came_back", root.GetProperty("cpu").GetProperty("mark").GetProperty("state").GetString());
                /* 26 reasons of 80 non-ASCII characters pass the storage and limits sections' shared budget, so the reasons are left out
                   before any file is, and marks_note says so. Every other mark field stays. The sections list as many files as fit without
                   the reasons, and files_note counts the rest. */
                Assert.Equal(DarlingMcpHeadroomTools.ReasonsLeftOutNote, root.GetProperty("marks_note").GetString());
                var storage = root.GetProperty("storage");
                var listed = storage.GetProperty("files").GetArrayLength();
                Assert.Equal(databases.Count, storage.GetProperty("files_reaching_limit").GetInt32());
                Assert.Equal(listed, storage.GetProperty("files_shown").GetInt32());
                Assert.InRange(listed, 1, DarlingMcpHeadroomTools.StorageFilesShownMost);
                Assert.Equal(JsonValueKind.String, storage.GetProperty("files_note").ValueKind);
                Assert.All(root.GetProperty("storage").GetProperty("files").EnumerateArray().Prepend(root.GetProperty("cpu")), f =>
                {
                    var mark = f.GetProperty("mark");
                    Assert.Equal("came_back", mark.GetProperty("state").GetString());
                    Assert.True(f.GetProperty("highlighted").GetBoolean());
                    Assert.False(string.IsNullOrEmpty(mark.GetProperty("text").GetString()));
                    Assert.False(string.IsNullOrEmpty(mark.GetProperty("marked_at").GetString()));
                    Assert.False(mark.TryGetProperty("reason", out var r) && r.ValueKind != JsonValueKind.Null);
                });
            }
        });
    }

    /* #10690: only cpu:crossed carries a reason, and 25 unmarked files of 128-character databases pass the storage and limits sections'
       budget on their own. Leaving the reasons out frees nothing in storage, and the reply fits with the reason, so it stays. */
    [Fact]
    public async Task ACpuMarkReason_Stays_WhenTheSectionsPassTheirBudgetAndNoListedFileHasAReason()
    {
        var databases = Enumerable.Range(1, DarlingMcpHeadroomTools.StorageFilesShownMost).Select(n => string.Create(CultureInfo.InvariantCulture, $"{n:00}{new string('d', 126)}")).ToList();
        await WithStoreAsync(async (c, ct) =>
        {
            await CpuAsync(c, ct, BoxId, Box, 90);
            foreach (var database in databases)
            {
                await FileAsync(c, ct, BoxId, Box, database, 1000m, 10m, 150m);
            }
        }, async (postgres, _, ct) =>
        {
            const string reason = "planned upgrade";
            await MarkAsync(postgres, Box, CpuKey, reason, Now.AddDays(-1), ct);
            var json = await ReadAsync(postgres, Box, ct);
            var bytes = System.Text.Encoding.UTF8.GetByteCount(json);
            Assert.True(bytes <= McpResponseBudget.DefaultBytes, $"{bytes} bytes");
            var root = Parse(json);
            var storage = root.GetProperty("storage");
            /* The sections passed their budget: storage lists fewer than every file reaching its limit. */
            Assert.Equal(databases.Count, storage.GetProperty("files_reaching_limit").GetInt32());
            Assert.InRange(storage.GetProperty("files").GetArrayLength(), 0, databases.Count - 1);
            Assert.Equal(reason, root.GetProperty("cpu").GetProperty("mark").GetProperty("reason").GetString());
            string? marksNote = root.TryGetProperty("marks_note", out var n) && n.ValueKind == JsonValueKind.String ? n.GetString() : null;
            Assert.NotEqual(DarlingMcpHeadroomTools.ReasonsLeftOutNote, marksNote);
        });
    }

    /* #10690: the pass computes the CPU state without the guardrail, which cannot change cpu:crossed, so it reads no projection check.
       With the checks table the guardrail reads renamed away, a read that took the guardrail would throw, and the pass still sees the
       CPU problem with no failed server. */
    [Fact]
    public async Task ThePass_ReadsNoGuardrail_SoAnUnreadableChecksTableStillSeesTheCpuProblem()
    {
        await WithStoreAsync(async (c, ct) => await CrossingServerAsync(c, ct, BoxId, Box), async (postgres, c, ct) =>
        {
            await MarkAsync(postgres, Box, CpuKey, null, Now.AddDays(-8), ct);
            await DarlingMcpTestData.ExecAsync(c, ct, "ALTER TABLE config.perfcast_projection_checks RENAME TO perfcast_projection_checks_hidden");
            var pass = await PassAsync(postgres, Now, ct);
            Assert.Equal(0, pass.Failed);
            Assert.Equal<DateTime?>(Now, (await PerfCastSavedProjectionStore.ReadMarkAsync(postgres, BoxId, CpuKey, 30, ct))!.LastSeenAt);
        });
    }

    [Fact]
    public async Task AFailedMarksRead_LeavesEveryProblemHighlighted_WithANote_AndTheReadStillAnswers()
    {
        await WithStoreAsync((c, ct) => CrossingServerAsync(c, ct, BoxId, Box), async (postgres, connection, ct) =>
        {
            await MarkAsync(postgres, Box, CpuKey, null, Now.AddDays(-1), ct);
            Assert.False(Parse(await ReadAsync(postgres, Box, ct)).GetProperty("cpu").GetProperty("highlighted").GetBoolean());
            await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE config.perfcast_problem_marks RENAME TO perfcast_problem_marks_gone");
            var root = Parse(await ReadAsync(postgres, Box, ct));
            Assert.Equal("reached_at_today", root.GetProperty("cpu").GetProperty("state").GetString());
            Assert.True(root.GetProperty("cpu").GetProperty("highlighted").GetBoolean());
            Assert.Equal(JsonValueKind.Null, root.GetProperty("cpu").GetProperty("mark").ValueKind);
            Assert.True(FileNamed(root, "FullDb").GetProperty("highlighted").GetBoolean());
            Assert.StartsWith("The marks read failed", root.GetProperty("marks_note").GetString(), StringComparison.Ordinal);
            await DarlingMcpTestData.ExecAsync(connection, ct, "ALTER TABLE config.perfcast_problem_marks_gone RENAME TO perfcast_problem_marks");
        });
    }

    private sealed class HandClock : TimeProvider
    {
        private long _ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Interlocked.Read(ref _ticks);

        public void Advance(TimeSpan by) => Interlocked.Add(ref _ticks, by.Ticks);
    }
}
