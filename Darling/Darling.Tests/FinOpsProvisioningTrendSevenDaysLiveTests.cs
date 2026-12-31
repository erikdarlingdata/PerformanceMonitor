/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #8548: the 7-day provisioning trend lists seven calendar days, the six whole days before today and today so far, in the
/// store's UTC-day read and in the MCP utilization view built on it. The store holds a CPU sample on each of the last nine UTC
/// days, the one seven days back in that day's last second: inside a window that begins at this hour a week ago, and on a day
/// that is not one of the seven. The read returns the seven days and marks only today's row partial. The payload's
/// <c>trend_days</c> is the most rows <c>provisioning_trend</c> holds, and each row's <c>part_day</c> is true on today's only.
/// </summary>
/* #1776 own-store: each fact seeds its own scratch database, so nothing here shares rows with another test. */
public sealed class FinOpsProvisioningTrendSevenDaysLiveTests
{
    private const string ServerName = "darling-finops-trend-seven-days";
    private static readonly int ServerId = ServerIdHelper.GetDeterministicHashCode(ServerName);

    [Fact]
    public Task TheStoreRead_ReturnsTheSixWholeDaysBeforeToday_AndTodaySoFar() => WithStoreAsync(async (dataSource, today, ct) =>
    {
        var rows = await DarlingFinOpsUtilizationReader.GetProvisioningTrendAsync(dataSource, ServerId, 30, ct);

        Assert.Equal(SevenDays(today), rows.Select(r => r.Day.Date).ToArray());
    });

    [Fact]
    public Task TheMcpPayload_HoldsTrendDaysRows_AndMarksOnlyTodayAPartDay() => WithStoreAsync(async (dataSource, today, ct) =>
    {
        using var doc = JsonDocument.Parse(await DarlingMcpFinOpsTools.GetFinOps(dataSource, "utilization", ServerName, 24, 10, cancellationToken: ct));
        var root = doc.RootElement;
        Assert.False(root.TryGetProperty("status", out var status) && status.GetString() != "ok", root.GetRawText());

        var trendDays = root.GetProperty("trend_days").GetInt32();
        var trend = root.GetProperty("provisioning_trend").EnumerateArray().ToList();

        Assert.Equal(7, trendDays);
        Assert.Equal(
            SevenDays(today).Select(d => d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)).ToArray(),
            trend.Select(r => r.GetProperty("day").GetString()).ToArray());
        Assert.Equal(trendDays, trend.Count);

        /* Today's row is the day still running; the six before it are whole. */
        Assert.Equal(
            new[] { false, false, false, false, false, false, true },
            trend.Select(r => r.TryGetProperty("part_day", out var partDay) && partDay.ValueKind == JsonValueKind.True).ToArray());
    });

    /// <summary>#13260: the stored target reaches the verdict in the 24-hour read, the trend, the inventory read and the MCP payload. 80% of
    /// the memory held is outside the buffer pool: pressure near the target or with none stored, and not far below it.</summary>
    [Theory]
    [InlineData(4000, ProvisioningVerdict.RightSized)]
    [InlineData(500, ProvisioningVerdict.UnderProvisioned)]
    [InlineData(null, ProvisioningVerdict.UnderProvisioned)]
    public Task TheStoredTargetMemory_DecidesWhetherStolenMemoryIsPressure(int? targetMb, string expected) => WithStoreAsync(async (dataSource, today, ct) =>
    {
        var nowUtc = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var yesterday = today.AddDays(-1);
        await using (var connection = await dataSource.OpenConnectionAsync(ct))
        {
            for (var i = 1; i <= 12; i++)
            {
                await SeedCpuAsync(connection, nowUtc.AddMinutes(-i), ct);
                await SeedCpuAsync(connection, yesterday.AddMinutes(i), ct);
            }
            /* Each sample is the only one of its day, or the newest, that decides its read. */
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM memory_stats WHERE server_id = $1", ServerId);
            foreach (var at in new[] { nowUtc.AddMinutes(-1), yesterday.AddMinutes(1) })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, total_server_memory_mb, target_server_memory_mb, buffer_pool_mb, max_workers_count, current_workers_count) VALUES ($1, $2, $3, $4, 8192, 500, "
                    + (targetMb?.ToString(CultureInfo.InvariantCulture) ?? "NULL") + ", 100, 512, 50)",
                    CollectionIdGenerator.Next(), at, ServerId, ServerName);
            }
        }

        var trend = await DarlingFinOpsUtilizationReader.GetProvisioningTrendAsync(dataSource, ServerId, 30, ct);
        Assert.Equal(expected, trend.Single(r => r.Day.Date == yesterday).Status);

        var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
        var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);
        var inventory = await DarlingFinOpsInventoryReader.GetServerMetricsAsync(dataSource, rollups, coverage, 30, cancellationToken: ct);
        Assert.Equal(expected, inventory[ServerId].ProvisioningStatus);

        using var doc = JsonDocument.Parse(await DarlingMcpFinOpsTools.GetFinOps(dataSource, "utilization", ServerName, 24, 10, cancellationToken: ct));
        Assert.Equal(expected, doc.RootElement.GetProperty("verdict").GetString());
        var hasNote = doc.RootElement.GetProperty("memory").TryGetProperty("stolen_memory_note", out var note) && note.ValueKind == JsonValueKind.String;
        Assert.Equal(expected == ProvisioningVerdict.UnderProvisioned, hasNote);
    });

    /// <summary>#13432: a primary that failed over three days ago is judged on its days as primary and not on its days as secondary, the day of the
    /// failover says so, a day with no role row takes the newest one before it, and the day before the first one takes none.</summary>
    [Fact]
    public Task AFailover_ChangesTheVerdict_OnlyFromItsOwnDayOn() => WithStoreAsync(async (dataSource, today, ct) =>
    {
        await using (var connection = await dataSource.OpenConnectionAsync(ct))
        {
            foreach (var (daysBack, hour, role) in new[] { (5, 1, "Primary"), (3, 1, "Primary"), (3, 20, "Secondary"), (1, 1, "Secondary") })
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, ag_replica_role) VALUES ($1, $2, $3, $4, 'Enterprise Edition', 3, 8, $5)",
                    CollectionIdGenerator.Next(), today.AddDays(-daysBack).AddHours(hour), ServerId, ServerName, role);
            }
        }

        var trend = await DarlingFinOpsUtilizationReader.GetProvisioningTrendAsync(dataSource, ServerId, 30, ct);

        /* One CPU sample a day: a judged day reads NOT_ENOUGH_DATA. */
        Assert.Equal(
            ["NOT_ENOUGH_DATA", "NOT_ENOUGH_DATA", "NOT_ENOUGH_DATA", "NOT_JUDGED_ROLE_CHANGED", "NOT_JUDGED_SECONDARY", "NOT_JUDGED_SECONDARY", "NOT_JUDGED_SECONDARY"],
            trend.Select(r => r.Status));
        Assert.NotNull(trend[3].StatusReason);
    });

    /// <summary>#13432: server_properties is read once a day, so the day of a failover holds one role there. The minute rows of the availability
    /// group hold both, and only the row of the connected replica counts.</summary>
    [Fact]
    public Task AFailoverDay_IsSeenInTheAvailabilityGroupRows_WhenThePropertiesHoldOneRoleADay() => WithStoreAsync(async (dataSource, today, ct) =>
    {
        await using (var connection = await dataSource.OpenConnectionAsync(ct))
        {
            for (var daysBack = 6; daysBack >= 1; daysBack--)
            {
                await DarlingMcpTestData.ExecAsync(connection, ct,
                    "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, ag_replica_role) VALUES ($1, $2, $3, $4, 'Enterprise Edition', 3, 8, $5)",
                    CollectionIdGenerator.Next(), today.AddDays(-daysBack).AddHours(2), ServerId, ServerName, daysBack >= 3 ? "Primary" : "Secondary");
            }
            foreach (var (daysBack, hour, role) in new[] { (6, 1, "PRIMARY"), (4, 1, "PRIMARY"), (3, 1, "PRIMARY"), (3, 20, "SECONDARY"), (2, 1, "SECONDARY"), (1, 1, "SECONDARY") })
            {
                foreach (var isLocal in new[] { true, false })
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        "INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local) VALUES ($1, $2, $3, $4, 'ag', $5, $6, $7)",
                        CollectionIdGenerator.Next(), today.AddDays(-daysBack).AddHours(hour), ServerId, ServerName, isLocal ? "one" : "two",
                        isLocal ? role : role == "PRIMARY" ? "SECONDARY" : "PRIMARY", isLocal);
                }
            }
        }

        var trend = await DarlingFinOpsUtilizationReader.GetProvisioningTrendAsync(dataSource, ServerId, 30, ct);

        Assert.Equal(
            ["NOT_ENOUGH_DATA", "NOT_ENOUGH_DATA", "NOT_ENOUGH_DATA", "NOT_JUDGED_ROLE_CHANGED", "NOT_JUDGED_SECONDARY", "NOT_JUDGED_SECONDARY", "NOT_JUDGED_SECONDARY"],
            trend.Select(r => r.Status));
    });

    /// <summary>#13432: the 24-hour verdict and the right-sizing rows take the roles of the window from the availability group rows, while the newest
    /// server_properties row still holds the role from before the failover. Without such rows that row answers.</summary>
    [Theory]
    [InlineData("Primary", "PRIMARY", "SECONDARY", ProvisioningVerdict.NotJudgedRoleChanged, "role changed")]
    [InlineData("Secondary", "SECONDARY", "PRIMARY", ProvisioningVerdict.NotJudgedRoleChanged, "role changed")]
    [InlineData("Secondary", "PRIMARY", "PRIMARY", ProvisioningVerdict.RightSized, null)]
    [InlineData("Secondary", null, null, ProvisioningVerdict.NotJudgedSecondary, "secondary replica")]
    public Task TheLast24Hours_TakeTheirRolesFromTheAvailabilityGroupRows(string storedRole, string? before, string? after, string verdict, string? finding) => WithStoreAsync(async (dataSource, today, ct) =>
    {
        var nowUtc = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await using (var connection = await dataSource.OpenConnectionAsync(ct))
        {
            for (var i = 1; i <= 12; i++)
                await SeedCpuAsync(connection, nowUtc.AddMinutes(-i), ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, ag_replica_role) VALUES ($1, $2, $3, $4, 'Enterprise Edition', 3, 8, $5)",
                CollectionIdGenerator.Next(), nowUtc.AddHours(-25), ServerId, ServerName, storedRole);
            foreach (var (minutesBack, role) in new[] { (180, before), (60, after) })
            {
                if (role is null) continue;
                foreach (var isLocal in new[] { true, false })
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        "INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local) VALUES ($1, $2, $3, $4, 'ag', $5, $6, $7)",
                        CollectionIdGenerator.Next(), nowUtc.AddMinutes(-minutesBack), ServerId, ServerName, isLocal ? "one" : "two",
                        isLocal ? role : role == "PRIMARY" ? "SECONDARY" : "PRIMARY", isLocal);
                }
            }
        }

        using var doc = JsonDocument.Parse(await DarlingMcpFinOpsTools.GetFinOps(dataSource, "utilization", ServerName, 24, 10, cancellationToken: ct));
        Assert.Equal(verdict, doc.RootElement.GetProperty("verdict").GetString());
        var reason = doc.RootElement.GetProperty("verdict_reason").GetString()!;
        Assert.Equal(verdict == ProvisioningVerdict.NotJudgedRoleChanged, reason.Contains("only a part of the last 24 hours", StringComparison.Ordinal));

        var hardware = (await DarlingFinOpsRecommendationsReader.GetRecommendationsAsync(dataSource, ServerId, 1000m, 30, cancellationToken: ct)).Where(r => r.Category == "Hardware").ToList();
        if (finding is null)
            Assert.DoesNotContain(hardware, r => r.Finding.StartsWith("Availability Group", StringComparison.Ordinal));
        else
            Assert.Contains(finding, Assert.Single(hardware).Finding, StringComparison.Ordinal);
    });

    /// <summary>#13443: memory collection stopped 30 hours ago with 80% of the memory stolen, and CPU goes on. The old reading decides neither
    /// today's verdict nor the score, and the answer gives its time.</summary>
    [Fact]
    public Task AMemoryReadingFromBeforeTheWindow_DecidesNothing_AndIsNamedWithItsTime() => WithStoreAsync(async (dataSource, today, ct) =>
    {
        var nowUtc = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var old = nowUtc.AddHours(-30);
        await using (var connection = await dataSource.OpenConnectionAsync(ct))
        {
            for (var i = 1; i <= 12; i++)
                await SeedCpuAsync(connection, nowUtc.AddMinutes(-i), ct);
            await DarlingMcpTestData.MoveRowsAsync(connection, ct, "memory_stats",
                $"collection_time = {DarlingMcpTestData.Literal(old)}, total_server_memory_mb = 1000, target_server_memory_mb = 1000, buffer_pool_mb = 200", $"server_id = {ServerId}");
        }

        using var doc = JsonDocument.Parse(await DarlingMcpFinOpsTools.GetFinOps(dataSource, "utilization", ServerName, 24, 10, cancellationToken: ct));
        Assert.Equal(ProvisioningVerdict.RightSized, doc.RootElement.GetProperty("verdict").GetString());
        Assert.Contains(old.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture), doc.RootElement.GetProperty("verdict_reason").GetString(), StringComparison.Ordinal);
        Assert.True(!doc.RootElement.TryGetProperty("health_score", out var score) || score.ValueKind == JsonValueKind.Null);

        var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
        var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);
        var inventory = (await DarlingFinOpsInventoryReader.GetServerMetricsAsync(dataSource, rollups, coverage, 30, cancellationToken: ct))[ServerId];
        Assert.Equal((ProvisioningVerdict.RightSized, (int?)null), (inventory.ProvisioningStatus, inventory.HealthScore));

        /* With no CPU sample either there is no verdict, and the old reading still shows its time. */
        await using (var connection = await dataSource.OpenConnectionAsync(ct))
            await DarlingMcpTestData.ExecAsync(connection, ct, "DELETE FROM cpu_utilization_stats WHERE server_id = $1", ServerId);
        var time = old.ToString("yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture);
        using var noCpu = JsonDocument.Parse(await DarlingMcpFinOpsTools.GetFinOps(dataSource, "utilization", ServerName, 24, 10, cancellationToken: ct));
        Assert.Contains(time, noCpu.RootElement.GetProperty("verdict_reason").GetString(), StringComparison.Ordinal);
        var dto = await DarlingFinOpsUtilizationReader.GetUtilizationEfficiencyAsync(dataSource, ServerId, 30, ct);
        Assert.Contains(time, FinOpsUtilizationFigures.Explanation(dto!, CultureInfo.InvariantCulture), StringComparison.Ordinal);
    });

    /// <summary>#13616: the inventory takes the role from the newest availability group snapshot since the properties row, so a failover shows at once.
    /// A second group this server is a secondary of, a RESOLVING row and a snapshot from before the properties row change nothing.</summary>
    [Theory]
    [InlineData("Secondary", "SECONDARY", "PRIMARY", "Primary", ProvisioningVerdict.RightSized)]
    [InlineData("Primary", "PRIMARY", "SECONDARY", "Secondary", ProvisioningVerdict.NotJudgedSecondary)]
    [InlineData("Secondary", null, null, "Secondary", ProvisioningVerdict.NotJudgedSecondary)]
    [InlineData("Primary", "SECONDARY", null, "Primary", ProvisioningVerdict.RightSized)]
    public Task TheInventoryRole_IsTheNewestSnapshotSinceThePropertiesRow(string storedRole, string? before, string? after, string role, string verdict) => WithStoreAsync(async (dataSource, today, ct) =>
    {
        var nowUtc = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await using (var connection = await dataSource.OpenConnectionAsync(ct))
        {
            for (var i = 1; i <= 12; i++)
                await SeedCpuAsync(connection, nowUtc.AddMinutes(-i), ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, ag_replica_role) VALUES ($1, $2, $3, $4, 'Enterprise Edition', 3, 8, $5)",
                CollectionIdGenerator.Next(), nowUtc.AddHours(-6), ServerId, ServerName, storedRole);
            foreach (var (hoursBack, group, local) in new[] { (7, "ag", before), (4, "ag", after), (4, "ag2", after is null ? null : "SECONDARY"), (1, "ag", after is null ? null : "RESOLVING") })
            {
                if (local is null) continue;
                foreach (var isLocal in new[] { true, false })
                {
                    await DarlingMcpTestData.ExecAsync(connection, ct,
                        "INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)",
                        CollectionIdGenerator.Next(), nowUtc.AddHours(-hoursBack), ServerId, ServerName, group, isLocal ? "one" : "two",
                        isLocal ? local : local == "PRIMARY" ? "SECONDARY" : "PRIMARY", isLocal);
                }
            }
        }

        var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
        var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);
        var metrics = await DarlingFinOpsInventoryReader.GetServerMetricsAsync(dataSource, rollups, coverage, 30, cancellationToken: ct);
        var row = (await DarlingFinOpsInventoryReader.GetServerInventoryAsync(dataSource, 30, cancellationToken: ct)).Single(r => r.ServerId == ServerId);
        var facts = await DarlingFinOpsRecommendationsReader.GetEditionFactsAsync(dataSource, ServerId, 30, ct);

        Assert.Equal((role, verdict, role), (row.AgReplicaRole, metrics[ServerId].ProvisioningStatus, facts?.AgReplicaRole));
    });

    /// <summary>#13748: the group "ag" is the local member of a distributed group, "other" a second group. The link rows are a minute after the group
    /// rows 4 hours and 10 minutes ago. A forwarder is judged as a secondary, and a primary of any other group, or without a link row of that
    /// hour, is not.</summary>
    [Theory]
    [InlineData("PRIMARY", null, "SECONDARY", "SECONDARY", "Secondary (distributed group)", ProvisioningVerdict.NotJudgedSecondary, ProvisioningVerdict.NotJudgedSecondary)]
    [InlineData("PRIMARY", null, "PRIMARY", "PRIMARY", "Primary", ProvisioningVerdict.RightSized, ProvisioningVerdict.RightSized)]
    [InlineData("PRIMARY", null, "PRIMARY", "SECONDARY", "Secondary (distributed group)", ProvisioningVerdict.NotJudgedSecondary, ProvisioningVerdict.NotJudgedRoleChanged)]
    [InlineData("PRIMARY", null, "SECONDARY", null, "Primary", ProvisioningVerdict.RightSized, ProvisioningVerdict.NotJudgedRoleChanged)]
    [InlineData("PRIMARY", "PRIMARY", "SECONDARY", "SECONDARY", "Primary", ProvisioningVerdict.RightSized, ProvisioningVerdict.RightSized)]
    [InlineData(null, null, "SECONDARY", "SECONDARY", "Secondary (distributed group)", ProvisioningVerdict.NotJudgedSecondary, ProvisioningVerdict.NotJudgedSecondary)]
    [InlineData("SECONDARY", null, "SECONDARY", "SECONDARY", "Secondary", ProvisioningVerdict.NotJudgedSecondary, ProvisioningVerdict.NotJudgedSecondary)]
    public Task AForwarderOfADistributedGroup_IsJudgedAsASecondary(
        string? local, string? other, string linkBefore, string? linkNow, string role, string inventoryVerdict, string verdict) =>
        AssertGroupRolesAsync(local, other, [240, 10], linkBefore, linkNow, null, role, inventoryVerdict, verdict);

    /// <summary>#13879: the group snapshots stop and the link snapshots go on, the newest nine minutes ago. A group that was primary more than an hour
    /// before that link says nothing about now, one of the last hour does,
    /// and so does a group that is the primary in that link snapshot.</summary>
    [Theory]
    [InlineData("PRIMARY", null, 240, "PRIMARY", null, "Secondary (distributed group)", ProvisioningVerdict.NotJudgedSecondary, ProvisioningVerdict.NotJudgedRoleChanged)]
    [InlineData("SECONDARY", "PRIMARY", 240, null, null, "Secondary (distributed group)", ProvisioningVerdict.NotJudgedSecondary, ProvisioningVerdict.NotJudgedRoleChanged)]
    [InlineData("SECONDARY", "PRIMARY", 30, null, null, "Primary", ProvisioningVerdict.RightSized, ProvisioningVerdict.RightSized)]
    [InlineData("SECONDARY", null, 240, null, null, "Secondary", ProvisioningVerdict.NotJudgedSecondary, ProvisioningVerdict.NotJudgedSecondary)]
    [InlineData("PRIMARY", "PRIMARY", 240, null, "PRIMARY", "Primary", ProvisioningVerdict.RightSized, ProvisioningVerdict.RightSized)]
    public Task AForwarderWhoseGroupSnapshotsStopped_IsNotJudgedByTheOldOnes(
        string local, string? other, int groupMinutesBack, string? linkBefore, string? otherLink, string role, string inventoryVerdict, string verdict) =>
        AssertGroupRolesAsync(local, other, [groupMinutesBack], linkBefore, "SECONDARY", otherLink, role, inventoryVerdict, verdict);

    private static Task AssertGroupRolesAsync(
        string? local, string? other, int[] groupMinutesBack, string? linkBefore, string? linkNow, string? otherLink, string role, string inventoryVerdict, string verdict, string? emptyRunStatus = null) => WithStoreAsync(async (dataSource, today, ct) =>
    {
        var nowUtc = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        await using (var connection = await dataSource.OpenConnectionAsync(ct))
        {
            for (var i = 1; i <= 12; i++)
                await SeedCpuAsync(connection, nowUtc.AddMinutes(-i), ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, ag_replica_role) VALUES ($1, $2, $3, $4, 'Enterprise Edition', 3, 8, 'Primary')",
                CollectionIdGenerator.Next(), nowUtc.AddHours(-5), ServerId, ServerName);
            foreach (var minutesBack in groupMinutesBack)
            {
                foreach (var (group, groupRole) in new[] { ("ag", local), ("other", other) })
                {
                    if (groupRole is not null) await SeedGroupRoleAsync(connection, nowUtc.AddMinutes(-minutesBack), group, groupRole, ct);
                }
            }
            foreach (var (minutesBack, group, link) in new[] { (239, "AG", linkBefore), (9, "AG", linkNow), (9, "other", otherLink) })
            {
                if (link is not null) await SeedLinkAsync(connection, nowUtc.AddMinutes(-minutesBack), group, link, ct);
            }
            if (emptyRunStatus is not null) await SeedLinkRunAsync(connection, nowUtc.AddMinutes(-3), emptyRunStatus, ct);
        }

        var rollups = await TimescaleSupport.DetectRollupsAsync(dataSource, ct);
        var coverage = await TimescaleSupport.DetectRollupCoverageAsync(dataSource, rollups, ct);
        var metrics = await DarlingFinOpsInventoryReader.GetServerMetricsAsync(dataSource, rollups, coverage, 30, cancellationToken: ct);
        var row = (await DarlingFinOpsInventoryReader.GetServerInventoryAsync(dataSource, 30, cancellationToken: ct)).Single(r => r.ServerId == ServerId);
        var facts = await DarlingFinOpsRecommendationsReader.GetEditionFactsAsync(dataSource, ServerId, 30, ct);
        var utilization = await DarlingFinOpsUtilizationReader.GetUtilizationEfficiencyAsync(dataSource, ServerId, 30, ct);

        Assert.False(emptyRunStatus == "SUCCESS" && facts is { IsDistributedAgForwarder: true });
        Assert.Equal((role, inventoryVerdict, role, verdict), (row.AgReplicaRole, metrics[ServerId].ProvisioningStatus, facts?.AgReplicaRole, utilization!.ProvisioningStatus));
    });

    /// <summary>#13879, #14354: a later run that found no distributed group ends the role the server had through one, and a group snapshot after it
    /// counts as a primary's. A failed run ends nothing.</summary>
    [Theory]
    [InlineData("SUCCESS", false, "Primary", ProvisioningVerdict.RightSized, ProvisioningVerdict.RightSized)]
    [InlineData("SUCCESS", true, "Primary", ProvisioningVerdict.RightSized, ProvisioningVerdict.NotJudgedRoleChanged)]
    [InlineData("ERROR", false, "Secondary (distributed group)", ProvisioningVerdict.NotJudgedSecondary, ProvisioningVerdict.NotJudgedSecondary)]
    public Task AForwarderWhoseDistributedGroupWasRemoved_IsAPrimaryAgain(string runStatus, bool seenAsForwarder, string role, string inventoryVerdict, string verdict) =>
        AssertGroupRolesAsync("PRIMARY", null, seenAsForwarder ? [8, 1] : [1], null, "SECONDARY", null, role, inventoryVerdict, verdict, emptyRunStatus: runStatus);

    /// <summary>#14354: the distributed group is removed on both days, and on the first one it is created again five hours later. The group snapshots lie
    /// between a link row and a run without rows on either side.</summary>
    [Theory]
    [InlineData("SUCCESS", "NOT_ENOUGH_DATA")]
    [InlineData("ERROR", "NOT_JUDGED_SECONDARY")]
    public Task ATrendDayAfterTheDistributedGroupWasRemoved_IsAPrimarysDay(string runStatus, string expected) => WithStoreAsync(async (dataSource, today, ct) =>
    {
        await using (var connection = await dataSource.OpenConnectionAsync(ct))
        {
            var (first, second) = (today.AddDays(-2), today.AddDays(-1));
            foreach (var at in new[] { first.AddMinutes(60), first.AddMinutes(360), second.AddMinutes(60) })
                await SeedLinkAsync(connection, at, "AG", "SECONDARY", ct);
            foreach (var at in new[] { first.AddMinutes(90), first.AddMinutes(330), second.AddMinutes(90) })
                await SeedGroupRoleAsync(connection, at, "ag", "PRIMARY", ct);
            foreach (var at in new[] { first.AddMinutes(70), first.AddMinutes(200), first.AddMinutes(325), second.AddMinutes(70) })
                await SeedLinkRunAsync(connection, at, runStatus, ct);
        }

        var trend = await DarlingFinOpsUtilizationReader.GetProvisioningTrendAsync(dataSource, ServerId, 30, ct);

        Assert.Equal([expected, expected], trend.Skip(4).Take(2).Select(r => r.Status));
    });

    /// <summary>#14354: an empty link run shortly after midnight gives its day no role. The group snapshots stopped the evening before, so the day takes
    /// the role of its own server_properties row.</summary>
    [Fact]
    public Task ATrendDayWithOnlyAnEmptyLinkRun_TakesTheRoleOfItsPropertiesRow() => WithStoreAsync(async (dataSource, today, ct) =>
    {
        var day = today.AddDays(-1);
        await using (var connection = await dataSource.OpenConnectionAsync(ct))
        {
            await SeedGroupRoleAsync(connection, day.AddHours(-2), "ag", "SECONDARY", ct);
            await SeedLinkAsync(connection, day.AddMinutes(-10), "AG", "SECONDARY", ct);
            await SeedLinkRunAsync(connection, day.AddMinutes(5), "SUCCESS", ct);
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, engine_edition, cpu_count, ag_replica_role) VALUES ($1, $2, $3, $4, 'Enterprise Edition', 3, 8, 'Secondary')",
                CollectionIdGenerator.Next(), day.AddHours(2), ServerId, ServerName);
        }

        var trend = await DarlingFinOpsUtilizationReader.GetProvisioningTrendAsync(dataSource, ServerId, 30, ct);

        Assert.Equal(["NOT_JUDGED_SECONDARY", "NOT_JUDGED_SECONDARY"], trend.Skip(4).Take(2).Select(r => r.Status));
    });

    /// <summary>#13748: a day takes the role in the distributed group too. The global primary became the forwarder three days ago.</summary>
    [Fact]
    public Task ATrendDayOfAForwarder_IsASecondarysDay() => WithStoreAsync(async (dataSource, today, ct) =>
    {
        await using (var connection = await dataSource.OpenConnectionAsync(ct))
        {
            foreach (var (daysBack, hour, link) in new[] { (6, 1, "PRIMARY"), (4, 1, "PRIMARY"), (3, 1, "PRIMARY"), (3, 20, "SECONDARY"), (2, 1, "SECONDARY"), (1, 1, "SECONDARY") })
            {
                var at = today.AddDays(-daysBack).AddHours(hour);
                await SeedGroupRoleAsync(connection, at, "ag", "PRIMARY", ct);
                await SeedLinkAsync(connection, at.AddMinutes(1), "AG", link, ct);
            }
        }

        var trend = await DarlingFinOpsUtilizationReader.GetProvisioningTrendAsync(dataSource, ServerId, 30, ct);

        Assert.Equal(
            ["NOT_ENOUGH_DATA", "NOT_ENOUGH_DATA", "NOT_ENOUGH_DATA", "NOT_JUDGED_ROLE_CHANGED", "NOT_JUDGED_SECONDARY", "NOT_JUDGED_SECONDARY", "NOT_ENOUGH_DATA"],
            trend.Select(r => r.Status));
    });

    private static Task SeedGroupRoleAsync(NpgsqlConnection connection, DateTime at, string group, string role, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO ag_replica_states (collection_id, collection_time, server_id, server_name, ag_name, replica_server_name, role_desc, is_local) VALUES ($1, $2, $3, $4, $5, 'one', $6, TRUE)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, group, role);

    private static Task SeedLinkAsync(NpgsqlConnection connection, DateTime at, string group, string role, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO dag_link_states (collection_id, collection_time, server_id, server_name, dag_name, member_ag_name, role_desc, is_local) VALUES ($1, $2, $3, $4, 'dag', $5, $6, TRUE)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName, group, role);

    /// <summary>A run of the link collector that stored no row.</summary>
    private static Task SeedLinkRunAsync(NpgsqlConnection connection, DateTime at, string status, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, rows_collected) VALUES ($1, $2, $3, 'dag_link_states', $4, 5, $5, 0)",
            CollectionIdGenerator.Next(), ServerId, ServerName, at, status);

    private static DateTime[] SevenDays(DateTime today) => Enumerable.Range(0, 7).Select(i => today.AddDays(i - 6)).ToArray();

    private static async Task WithStoreAsync(Func<NpgsqlDataSource, DateTime, CancellationToken, Task> body)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live provisioning trend test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        var nowUtc = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
        var today = nowUtc.Date;
        using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await DarlingMcpTestData.RegisterServerAsync(connection, ServerId, ServerName, ct);

            /* The seven days: a sample at each day's first instant, today's included, so every one is inside any window. */
            for (var daysBack = 0; daysBack <= 6; daysBack++)
            {
                await SeedCpuAsync(connection, today.AddDays(-daysBack), ct);
            }
            /* Seven days back, in the day's last second: after this hour a week ago, and before the first of the seven days. */
            await SeedCpuAsync(connection, today.AddDays(-6).AddSeconds(-1), ct);
            await SeedCpuAsync(connection, today.AddDays(-8).AddHours(12), ct);

            /* The utilization view answers only for a server with a memory sample in the last 24 hours. */
            await DarlingMcpTestData.ExecAsync(connection, ct,
                "INSERT INTO memory_stats (collection_id, collection_time, server_id, server_name, total_physical_memory_mb, total_server_memory_mb, target_server_memory_mb, buffer_pool_mb, max_workers_count, current_workers_count) VALUES ($1, $2, $3, $4, 8192, 3000, 4000, 2000, 512, 50)",
                CollectionIdGenerator.Next(), nowUtc.AddMinutes(-5), ServerId, ServerName);
        }

        await using var dataSource = NpgsqlDataSource.Create(scratch.ConnectionString);
        await body(dataSource, today, ct);
    }

    private static Task SeedCpuAsync(NpgsqlConnection connection, DateTime at, CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct,
            "INSERT INTO cpu_utilization_stats (collection_id, collection_time, server_id, server_name, sample_time, sqlserver_cpu_utilization, other_process_cpu_utilization) VALUES ($1, $2, $3, $4, $2, 40, 5)",
            CollectionIdGenerator.Next(), at, ServerId, ServerName);
}
