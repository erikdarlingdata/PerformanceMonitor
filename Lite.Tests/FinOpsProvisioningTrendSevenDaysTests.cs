/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Common;
using PerformanceMonitorLite.Database;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #8548: the 7-day provisioning trend lists seven calendar days, the six whole days before today and today so far. The read is
/// run over a real store that holds a CPU sample on each of the last nine days of the display zone, so the rows it returns are
/// the ones the rule keeps: none from the day seven days back (a part day when the window began at this hour a week ago), and
/// only today's row marked as a day still running.
/// </summary>
public sealed class FinOpsProvisioningTrendSevenDaysTests : IDisposable
{
    private const int ServerId = 8548;
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "FinOpsTrendSeven_" + Guid.NewGuid().ToString("N")[..8]);
    private long _nextId = 1;

    public FinOpsProvisioningTrendSevenDaysTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best-effort cleanup */ }
    }

    [Fact]
    public async Task TheTrend_ListsTheSixWholeDaysBeforeToday_AndTodaySoFar()
    {
        using var duckDb = new DuckDbInitializer(Path.Combine(_dir, "trend.duckdb"));
        await duckDb.InitializeFromTemplateAsync();

        /* A zone in which it is noon now, so an hour either side of each sample stays on its own day whatever the hour of the run. */
        var nowUtc = DateTime.UtcNow;
        var zone = NoonZone(nowUtc);
        var today = TimeZoneInfo.ConvertTimeFromUtc(DateTime.SpecifyKind(nowUtc, DateTimeKind.Utc), zone).Date;

        /* One sample an hour ago on each of the last nine days, and one on the day a week back at an hour from now: inside a
           window that begins at this hour seven days ago, and on a day that is not one of the seven. */
        for (var daysBack = 0; daysBack <= 8; daysBack++)
        {
            await SeedCpuAsync(duckDb, nowUtc.AddDays(-daysBack).AddHours(-1));
        }
        await SeedCpuAsync(duckDb, nowUtc.AddDays(-7).AddHours(1));

        var rows = await new LocalDataService(duckDb).GetProvisioningTrendAsync(ServerId, zone);

        Assert.Equal(
            Enumerable.Range(0, 7).Select(i => today.AddDays(i - 6)).ToArray(),
            rows.Select(r => r.Day).ToArray());

        /* Today is still running, and its Day cell says so; the six days before it are whole and say nothing more than the date. */
        Assert.EndsWith(", so far", rows[^1].DayDisplay, StringComparison.Ordinal);
        Assert.All(rows.Take(6), r => Assert.DoesNotContain("so far", r.DayDisplay, StringComparison.Ordinal));
    }

    /// <summary>#13432: a failover three days ago leaves the days before it judged, and its own day says that the role changed.</summary>
    [Fact]
    public async Task AFailover_ChangesTheVerdict_OnlyFromItsOwnDayOn()
    {
        using var duckDb = new DuckDbInitializer(Path.Combine(_dir, "failover.duckdb"));
        await duckDb.InitializeFromTemplateAsync();
        var nowUtc = DateTime.UtcNow;
        for (var daysBack = 0; daysBack <= 6; daysBack++)
            await SeedCpuAsync(duckDb, nowUtc.AddDays(-daysBack).AddHours(-1));
        foreach (var (daysBack, hours, role) in new[] { (5, -2, "Primary"), (3, -2, "Primary"), (3, 2, "Secondary"), (1, -2, "Secondary") })
        {
            await ExecAsync(duckDb, $@"
INSERT INTO server_properties
    (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, cpu_count, hyperthread_ratio, physical_memory_mb, ag_replica_role)
VALUES ($1, $2, $3, 'trend-seven-days', 'Enterprise Edition', '16.0.4150.1', 'RTM', 3, 8, 1, 16384, '{role}')", nowUtc.AddDays(-daysBack).AddHours(hours));
        }

        var rows = await new LocalDataService(duckDb).GetProvisioningTrendAsync(ServerId, NoonZone(nowUtc));

        /* One CPU sample a day: a judged day reads NOT_ENOUGH_DATA. */
        Assert.Equal(
            ["NOT_ENOUGH_DATA", "NOT_ENOUGH_DATA", "NOT_ENOUGH_DATA", "NOT_JUDGED_ROLE_CHANGED", "NOT_JUDGED_SECONDARY", "NOT_JUDGED_SECONDARY", "NOT_JUDGED_SECONDARY"],
            rows.Select(r => r.Status));
        Assert.Equal("Not judged (replica role changed)", rows[3].StatusDisplay);
    }

    /// <summary>#13432: server_properties is read once a day, so the day of a failover holds one role there. The minute rows of the availability
    /// group hold both, and only the row of the connected replica counts.</summary>
    [Fact]
    public async Task AFailoverDay_IsSeenInTheAvailabilityGroupRows_WhenThePropertiesHoldOneRoleADay()
    {
        using var duckDb = new DuckDbInitializer(Path.Combine(_dir, "failover-ag.duckdb"));
        await duckDb.InitializeFromTemplateAsync();
        var nowUtc = DateTime.UtcNow;
        for (var daysBack = 0; daysBack <= 6; daysBack++)
            await SeedCpuAsync(duckDb, nowUtc.AddDays(-daysBack).AddHours(-1));
        for (var daysBack = 6; daysBack >= 1; daysBack--)
        {
            await ExecAsync(duckDb, $@"
INSERT INTO server_properties
    (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, cpu_count, hyperthread_ratio, physical_memory_mb, ag_replica_role)
VALUES ($1, $2, $3, 'trend-seven-days', 'Enterprise Edition', '16.0.4150.1', 'RTM', 3, 8, 1, 16384, '{(daysBack >= 3 ? "Primary" : "Secondary")}')", nowUtc.AddDays(-daysBack).AddHours(-1));
        }
        foreach (var (daysBack, hours, role, other) in new[]
                 {
                     (6, -2, "PRIMARY", "SECONDARY"), (4, -2, "PRIMARY", "SECONDARY"), (3, -2, "PRIMARY", "SECONDARY"),
                     (3, 2, "SECONDARY", "PRIMARY"), (2, -2, "SECONDARY", "PRIMARY"), (1, -2, "SECONDARY", "PRIMARY"),
                 })
        {
            foreach (var (replica, replicaRole, isLocal) in new[] { ("one", role, "true"), ("two", other, "false") })
            {
                await ExecAsync(duckDb, $@"
INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local)
VALUES ($1, $2, $3, 'trend-seven-days', 'ag', '{replica}', '{replicaRole}', {isLocal})", nowUtc.AddDays(-daysBack).AddHours(hours));
            }
        }

        var rows = await new LocalDataService(duckDb).GetProvisioningTrendAsync(ServerId, NoonZone(nowUtc));

        Assert.Equal(
            ["NOT_ENOUGH_DATA", "NOT_ENOUGH_DATA", "NOT_ENOUGH_DATA", "NOT_JUDGED_ROLE_CHANGED", "NOT_JUDGED_SECONDARY", "NOT_JUDGED_SECONDARY", "NOT_JUDGED_SECONDARY"],
            rows.Select(r => r.Status));
    }

    /// <summary>#13432: the 24-hour verdict and the right-sizing rows take the roles of the window from the availability group rows, while the newest
    /// server_properties row still holds the role from before the failover. Without such rows that row answers.</summary>
    [Theory]
    [InlineData("Primary", "PRIMARY", "SECONDARY", "NOT_JUDGED_ROLE_CHANGED", "role changed")]
    [InlineData("Secondary", "SECONDARY", "PRIMARY", "NOT_JUDGED_ROLE_CHANGED", "role changed")]
    [InlineData("Secondary", "PRIMARY", "PRIMARY", "RIGHT_SIZED", null)]
    [InlineData("Secondary", null, null, "NOT_JUDGED_SECONDARY", "secondary replica")]
    public async Task TheLast24Hours_TakeTheirRolesFromTheAvailabilityGroupRows(string storedRole, string? before, string? after, string verdict, string? finding)
    {
        using var duckDb = new DuckDbInitializer(Path.Combine(_dir, "roles-24.duckdb"));
        await duckDb.InitializeFromTemplateAsync();
        var nowUtc = DateTime.UtcNow;
        for (var i = 1; i <= 12; i++)
            await SeedCpuAsync(duckDb, nowUtc.AddMinutes(-i));
        await ExecAsync(duckDb, @"
INSERT INTO memory_stats
    (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, total_server_memory_mb, target_server_memory_mb, buffer_pool_mb, max_workers_count, current_workers_count)
VALUES ($1, $2, $3, 'trend-seven-days', 8192, 3000, 4000, 2000, 512, 50)", nowUtc.AddMinutes(-5));
        await ExecAsync(duckDb, $@"
INSERT INTO server_properties
    (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, cpu_count, hyperthread_ratio, physical_memory_mb, ag_replica_role)
VALUES ($1, $2, $3, 'trend-seven-days', 'Enterprise Edition', '16.0.4150.1', 'RTM', 3, 8, 1, 16384, '{storedRole}')", nowUtc.AddHours(-25));
        foreach (var (minutesBack, role) in new[] { (180, before), (60, after) })
        {
            if (role is null) continue;
            foreach (var (replica, replicaRole, isLocal) in new[] { ("one", role, "true"), ("two", role == "PRIMARY" ? "SECONDARY" : "PRIMARY", "false") })
            {
                await ExecAsync(duckDb, $@"
INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local)
VALUES ($1, $2, $3, 'trend-seven-days', 'ag', '{replica}', '{replicaRole}', {isLocal})", nowUtc.AddMinutes(-minutesBack));
            }
        }

        var data = new LocalDataService(duckDb);
        Assert.Equal(verdict, (await data.GetUtilizationEfficiencyAsync(ServerId))!.ProvisioningStatus);

        var hardware = (await data.GetRecommendationsAsync(ServerId, "", "", 1000m)).Where(r => r.Category == "Hardware").ToList();
        if (finding is null)
            Assert.DoesNotContain(hardware, r => r.Finding.StartsWith("Availability Group", StringComparison.Ordinal));
        else
            Assert.Contains(finding, Assert.Single(hardware).Finding, StringComparison.Ordinal);
    }

    /// <summary>#13443: a memory reading from before the 24 hours, with 80% of the memory stolen, decides neither the verdict nor the score.</summary>
    [Fact]
    public async Task AMemoryReadingFromBeforeTheWindow_DecidesNeitherTheVerdictNorTheScore()
    {
        using var duckDb = new DuckDbInitializer(Path.Combine(_dir, "stale-memory.duckdb"));
        await duckDb.InitializeFromTemplateAsync();
        var nowUtc = DateTime.UtcNow;
        for (var i = 1; i <= 12; i++)
            await SeedCpuAsync(duckDb, nowUtc.AddMinutes(-i));
        await ExecAsync(duckDb, @"
INSERT INTO memory_stats
    (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, total_server_memory_mb, target_server_memory_mb, buffer_pool_mb, max_workers_count, current_workers_count)
VALUES ($1, $2, $3, 'trend-seven-days', 2000, 1000, 1000, 200, 512, 50)", nowUtc.AddHours(-30));

        var row = await new LocalDataService(duckDb).GetUtilizationEfficiencyAsync(ServerId);

        Assert.Equal(("RIGHT_SIZED", "Health: -", 1000), (row!.ProvisioningStatus, row.HealthScoreText, row.TotalMemoryMb));
    }

    /// <summary>#13616: the inventory takes the role from the newest availability group snapshot since the properties row, so a failover shows at once.
    /// A second group this server is a secondary of, a RESOLVING row and a snapshot from before the properties row change nothing.</summary>
    [Theory]
    [InlineData("Secondary", "SECONDARY", "PRIMARY", "RIGHT_SIZED")]
    [InlineData("Primary", "PRIMARY", "SECONDARY", "NOT_JUDGED_SECONDARY")]
    [InlineData("Secondary", null, null, "NOT_JUDGED_SECONDARY")]
    [InlineData("Primary", "SECONDARY", null, "RIGHT_SIZED")]
    public async Task TheInventoryVerdict_TakesTheRoleOfTheNewestSnapshotSinceThePropertiesRow(string storedRole, string? before, string? after, string verdict)
    {
        using var duckDb = new DuckDbInitializer(Path.Combine(_dir, "inventory-role.duckdb"));
        await duckDb.InitializeFromTemplateAsync();
        var nowUtc = DateTime.UtcNow;
        for (var i = 1; i <= 12; i++)
            await SeedCpuAsync(duckDb, nowUtc.AddMinutes(-i));
        await ExecAsync(duckDb, @"
INSERT INTO memory_stats
    (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, total_server_memory_mb, target_server_memory_mb, buffer_pool_mb, max_workers_count, current_workers_count)
VALUES ($1, $2, $3, 'trend-seven-days', 8192, 3000, 4000, 2000, 512, 50)", nowUtc.AddMinutes(-5));
        await ExecAsync(duckDb, $@"
INSERT INTO server_properties
    (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, cpu_count, hyperthread_ratio, physical_memory_mb, ag_replica_role)
VALUES ($1, $2, $3, 'trend-seven-days', 'Enterprise Edition', '16.0.4150.1', 'RTM', 3, 8, 1, 16384, '{storedRole}')", nowUtc.AddHours(-6));
        foreach (var (hoursBack, group, local) in new[] { (7, "ag", before), (4, "ag", after), (4, "ag2", after is null ? null : "SECONDARY"), (1, "ag", after is null ? null : "RESOLVING") })
        {
            if (local is null) continue;
            foreach (var (replica, replicaRole, isLocal) in new[] { ("one", local, "true"), ("two", local == "PRIMARY" ? "SECONDARY" : "PRIMARY", "false") })
            {
                await ExecAsync(duckDb, $@"
INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local)
VALUES ($1, $2, $3, 'trend-seven-days', '{group}', '{replica}', '{replicaRole}', {isLocal})", nowUtc.AddHours(-hoursBack));
            }
        }

        var metrics = await new LocalDataService(duckDb).GetServerMetricsAsync();

        Assert.Equal(verdict, metrics[ServerId].ProvisioningStatus);
        if (after is not null)
        {
            Assert.Equal(after, metrics[ServerId].AgRole.Role, ignoreCase: true);
        }
    }

    /// <summary>#13748: the group "ag" is the local member of a distributed group, "other" a second group. The link rows are a minute after the group
    /// rows 4 hours and 10 minutes ago. A forwarder is judged as a secondary, and a primary of any other group, or without a link row of that
    /// hour, is not.</summary>
    [Theory]
    [InlineData("PRIMARY", null, "SECONDARY", "SECONDARY", "Secondary (distributed group)", "NOT_JUDGED_SECONDARY", "NOT_JUDGED_SECONDARY")]
    [InlineData("PRIMARY", null, "PRIMARY", "PRIMARY", "Primary", "RIGHT_SIZED", "RIGHT_SIZED")]
    [InlineData("PRIMARY", null, "PRIMARY", "SECONDARY", "Secondary (distributed group)", "NOT_JUDGED_SECONDARY", "NOT_JUDGED_ROLE_CHANGED")]
    [InlineData("PRIMARY", null, "SECONDARY", null, "Primary", "RIGHT_SIZED", "NOT_JUDGED_ROLE_CHANGED")]
    [InlineData("PRIMARY", "PRIMARY", "SECONDARY", "SECONDARY", "Primary", "RIGHT_SIZED", "RIGHT_SIZED")]
    [InlineData(null, null, "SECONDARY", "SECONDARY", "Secondary (distributed group)", "NOT_JUDGED_SECONDARY", "NOT_JUDGED_SECONDARY")]
    [InlineData("SECONDARY", null, "SECONDARY", "SECONDARY", "Secondary", "NOT_JUDGED_SECONDARY", "NOT_JUDGED_SECONDARY")]
    public Task AForwarderOfADistributedGroup_IsJudgedAsASecondary(
        string? local, string? other, string linkBefore, string? linkNow, string role, string inventoryVerdict, string verdict) =>
        AssertGroupRolesAsync(local, other, [240, 10], linkBefore, linkNow, null, local == "SECONDARY" ? "Secondary" : "Primary", role, inventoryVerdict, verdict);

    /// <summary>#13879: the group snapshots stop and the link snapshots go on, the newest nine minutes ago. A group that was primary more than an hour
    /// before that link says nothing about now, one of the last hour does,
    /// and so does a group that is the primary in that link snapshot.</summary>
    [Theory]
    [InlineData("PRIMARY", null, 240, "PRIMARY", null, "Secondary (distributed group)", "NOT_JUDGED_SECONDARY", "NOT_JUDGED_ROLE_CHANGED")]
    [InlineData("SECONDARY", "PRIMARY", 240, null, null, "Secondary (distributed group)", "NOT_JUDGED_SECONDARY", "NOT_JUDGED_ROLE_CHANGED")]
    [InlineData("SECONDARY", "PRIMARY", 30, null, null, "Primary", "RIGHT_SIZED", "RIGHT_SIZED")]
    [InlineData("SECONDARY", null, 240, null, null, "Secondary (distributed group)", "NOT_JUDGED_SECONDARY", "NOT_JUDGED_SECONDARY")]
    [InlineData("PRIMARY", "PRIMARY", 240, null, "PRIMARY", "Primary", "RIGHT_SIZED", "RIGHT_SIZED")]
    public Task AForwarderWhoseGroupSnapshotsStopped_IsNotJudgedByTheOldOnes(
        string local, string? other, int groupMinutesBack, string? linkBefore, string? otherLink, string role, string inventoryVerdict, string verdict) =>
        AssertGroupRolesAsync(local, other, [groupMinutesBack], linkBefore, "SECONDARY", otherLink, "Primary", role, inventoryVerdict, verdict);

    /// <summary>#13879, #14354: a later run that found no distributed group ends the role the server had through one, and a group snapshot after it
    /// counts as a primary's. A failed run ends nothing.</summary>
    [Theory]
    [InlineData("SUCCESS", false, "Primary", ProvisioningVerdict.RightSized, ProvisioningVerdict.RightSized)]
    [InlineData("SUCCESS", true, "Primary", ProvisioningVerdict.RightSized, ProvisioningVerdict.NotJudgedRoleChanged)]
    [InlineData("ERROR", false, "Secondary (distributed group)", ProvisioningVerdict.NotJudgedSecondary, ProvisioningVerdict.NotJudgedSecondary)]
    public Task AForwarderWhoseDistributedGroupWasRemoved_IsAPrimaryAgain(string runStatus, bool seenAsForwarder, string role, string inventoryVerdict, string verdict) =>
        AssertGroupRolesAsync("PRIMARY", null, seenAsForwarder ? [8, 1] : [1], null, "SECONDARY", null, "Primary", role, inventoryVerdict, verdict, emptyRunStatus: runStatus);

    /// <summary>#14354: an empty link run shortly after midnight gives its day no role. The group snapshots stopped the evening before, so the day takes
    /// the role of its own server_properties row.</summary>
    [Fact]
    public async Task ATrendDayWithOnlyAnEmptyLinkRun_TakesTheRoleOfItsPropertiesRow()
    {
        using var duckDb = new DuckDbInitializer(Path.Combine(_dir, "empty-run.duckdb"));
        await duckDb.InitializeFromTemplateAsync();
        var nowUtc = DateTime.UtcNow;
        var zone = NoonZone(nowUtc);
        for (var daysBack = 0; daysBack <= 6; daysBack++)
            await SeedCpuAsync(duckDb, nowUtc.AddDays(-daysBack).AddHours(-1));
        /* Yesterday's first instant in the zone of the trend. */
        var day = (nowUtc + zone.BaseUtcOffset).Date.AddDays(-1) - zone.BaseUtcOffset;
        await ExecAsync(duckDb, @"
INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local)
VALUES ($1, $2, $3, 'trend-seven-days', 'ag', 'one', 'SECONDARY', true)", day.AddHours(-2));
        await ExecAsync(duckDb, @"
INSERT INTO dag_link_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, role_desc, is_local)
VALUES ($1, $2, $3, 'trend-seven-days', 'dag', 'AG', 'SECONDARY', true)", day.AddMinutes(-10));
        await ExecAsync(duckDb, @"
INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, 'trend-seven-days', 'dag_link_states', 5, 'SUCCESS', 0)", day.AddMinutes(5));
        await ExecAsync(duckDb, @"
INSERT INTO server_properties
    (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, cpu_count, hyperthread_ratio, physical_memory_mb, ag_replica_role)
VALUES ($1, $2, $3, 'trend-seven-days', 'Enterprise Edition', '16.0.4150.1', 'RTM', 3, 8, 1, 16384, 'Secondary')", day.AddHours(2));

        var rows = await new LocalDataService(duckDb).GetProvisioningTrendAsync(ServerId, zone);

        Assert.Equal(["NOT_JUDGED_SECONDARY", "NOT_JUDGED_SECONDARY"], rows.Skip(4).Take(2).Select(r => r.Status));
    }

    /// <summary><paramref name="liveRole"/> is what the inventory's own read of the server says now: the role in the local group.</summary>
    private async Task AssertGroupRolesAsync(
        string? local, string? other, int[] groupMinutesBack, string? linkBefore, string? linkNow, string? otherLink, string liveRole, string role, string inventoryVerdict, string verdict, string? emptyRunStatus = null)
    {
        using var duckDb = new DuckDbInitializer(Path.Combine(_dir, "forwarder.duckdb"));
        await duckDb.InitializeFromTemplateAsync();
        var nowUtc = DateTime.UtcNow;
        for (var i = 1; i <= 12; i++)
            await SeedCpuAsync(duckDb, nowUtc.AddMinutes(-i));
        await ExecAsync(duckDb, @"
INSERT INTO memory_stats
    (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, total_server_memory_mb, target_server_memory_mb, buffer_pool_mb, max_workers_count, current_workers_count)
VALUES ($1, $2, $3, 'trend-seven-days', 8192, 3000, 4000, 2000, 512, 50)", nowUtc.AddMinutes(-5));
        await ExecAsync(duckDb, @"
INSERT INTO server_properties
    (collection_id, collection_time, server_id, server_name, edition, product_version, product_level, engine_edition, cpu_count, hyperthread_ratio, physical_memory_mb, ag_replica_role)
VALUES ($1, $2, $3, 'trend-seven-days', 'Enterprise Edition', '16.0.4150.1', 'RTM', 3, 8, 1, 16384, 'Primary')", nowUtc.AddHours(-5));
        foreach (var minutesBack in groupMinutesBack)
        {
            foreach (var (group, groupRole) in new[] { ("ag", local), ("other", other) })
            {
                if (groupRole is null) continue;
                await ExecAsync(duckDb, $@"
INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local)
VALUES ($1, $2, $3, 'trend-seven-days', '{group}', 'one', '{groupRole}', true)", nowUtc.AddMinutes(-minutesBack));
            }
        }
        foreach (var (minutesBack, group, link) in new[] { (239, "AG", linkBefore), (9, "AG", linkNow), (9, "other", otherLink) })
        {
            if (link is null) continue;
            await ExecAsync(duckDb, $@"
INSERT INTO dag_link_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, role_desc, is_local)
VALUES ($1, $2, $3, 'trend-seven-days', 'dag', '{group}', '{link}', true)", nowUtc.AddMinutes(-minutesBack));
        }
        if (emptyRunStatus is not null)
        {
            await ExecAsync(duckDb, $@"
INSERT INTO collection_log (log_id, collection_time, server_id, server_name, collector_name, duration_ms, status, rows_collected)
VALUES ($1, $2, $3, 'trend-seven-days', 'dag_link_states', 5, '{emptyRunStatus}', 0)", nowUtc.AddMinutes(-3));
        }

        var data = new LocalDataService(duckDb);
        var metrics = await data.GetServerMetricsAsync();
        var row = new ServerPropertyRow { StorageServerId = ServerId, AgReplicaRole = liveRole, LastUpdated = nowUtc };
        FinOpsServerInventory.ReapplyCollectedMetrics([row], metrics);

        Assert.Equal((role, inventoryVerdict), (row.AgReplicaRole, row.ProvisioningStatus));
        Assert.Equal(verdict, (await data.GetUtilizationEfficiencyAsync(ServerId))!.ProvisioningStatus);
        Assert.Equal(verdict, (await data.GetProvisioningTrendAsync(ServerId, NoonZone(nowUtc)))[^1].Status);
        Assert.Equal(role != "Primary", await data.IsDistributedForwarderAsync(ServerId));
    }

    /// <summary>A fixed-offset zone whose wall clock reads about noon at <paramref name="nowUtc"/>.</summary>
    private static TimeZoneInfo NoonZone(DateTime nowUtc)
    {
        var offset = TimeSpan.FromHours(12 - nowUtc.Hour);
        return TimeZoneInfo.CreateCustomTimeZone("trend-noon", offset, "trend-noon", "trend-noon");
    }

    private async Task SeedCpuAsync(DuckDbInitializer duckDb, DateTime at)
    {
        await ExecAsync(duckDb, @"
INSERT INTO cpu_utilization_stats
    (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization)
VALUES ($1, $2, $3, 'trend-seven-days', $2, 40, 5)", at);
    }

    private async Task ExecAsync(DuckDbInitializer duckDb, string sql, DateTime at)
    {
        using var connection = duckDb.CreateConnection();
        await connection.OpenAsync();
        using var cmd = connection.CreateCommand();
        cmd.CommandText = sql;
        cmd.Parameters.Add(new DuckDBParameter { Value = _nextId++ });
        cmd.Parameters.Add(new DuckDBParameter { Value = DateTime.SpecifyKind(at, DateTimeKind.Unspecified) });
        cmd.Parameters.Add(new DuckDBParameter { Value = ServerId });
        await cmd.ExecuteNonQueryAsync();
    }
}
