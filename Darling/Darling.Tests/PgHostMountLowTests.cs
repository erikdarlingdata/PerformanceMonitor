/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #12186: every real mount of a self-hosted target's host is graded, not only the one that holds the data directory. The pure arms plant a mount list, the
/// live ones plant <c>pg_host_stats</c> and <c>pg_disk_usage</c> rows and read the facts through the collector, so the stored shape is what is read.
/// #1776 own-store: the live tests mint their own database through <c>ScratchPostgres</c>, so they do not race the shared store.
/// </summary>
public sealed class PgHostMountLowTests
{
    private const int ServerId = 912186;
    private const string ServerName = "host-mounts";
    private const long GiB = 1024L * 1024 * 1024;

    private static string Disks(params (string Mount, string Fs, long TotalGiB, long FreeGiB)[] mounts) =>
        JsonSerializer.Serialize(mounts.Select(m => new Dictionary<string, object>
        {
            ["mount"] = m.Mount, ["fs_type"] = m.Fs, ["total_bytes"] = m.TotalGiB * GiB, ["used_bytes"] = (m.TotalGiB - m.FreeGiB) * GiB, ["free_bytes"] = m.FreeGiB * GiB,
        }));

    private static readonly IReadOnlyList<(string Name, string Location)> NoTablespaces = [];

    [Fact]
    public void ASquashfsMountAtOneHundredPercent_AndOtherPseudoTypes_AreNeverGraded()
    {
        var disks = PgTargetHostMounts.Parse(Disks(
            ("/data", "ext4", 100, 50), ("/snap/core/1", "squashfs", 1, 0), ("/mnt/cd", "ISO9660", 1, 0), ("/run", "tmpfs", 8, 0),
            ("/mnt/net", "fuse.sshfs", 10, 0), ("/var/lib/overlay", "Overlay", 10, 0)));

        Assert.Null(PgTargetHostMounts.ToFact(disks, "/data", NoTablespaces, ServerId));
    }

    [Fact]
    public void ALowMountThatIsNotTheDataDirectory_Fires_AndTheDataMountStaysClear()
    {
        var disks = PgTargetHostMounts.Parse(Disks(("/data", "ext4", 100, 50), ("/pgwal", "xfs", 50, 2)));

        var fact = PgTargetHostMounts.ToFact(disks, "/data/", NoTablespaces, ServerId)!;

        Assert.Equal(PgTargetFactKeys.HostMountLow, fact.Key);
        Assert.Contains("/pgwal", fact.ObjectName, StringComparison.Ordinal);
        Assert.Equal(2.0 * GiB, fact.Value);
        Assert.True(PgTargetScorer.ScoreBase(fact) > 0);
        Assert.Equal(1, fact.Metadata[PgTargetAdvice.HostMountsGradedKey]);

        /* A roomy second mount is graded and does not fire. */
        var roomy = PgTargetHostMounts.Parse(Disks(("/data", "ext4", 100, 50), ("/pgwal", "xfs", 50, 40)));
        Assert.Equal(0.0, PgTargetScorer.ScoreBase(PgTargetHostMounts.ToFact(roomy, "/data", NoTablespaces, ServerId)!));
    }

    [Fact]
    public void ATablespaceOnTheLowMount_IsNamed_ByTheLongestMountPointPrefix_AndTwoOnOneMountAreOneFinding()
    {
        var disks = PgTargetHostMounts.Parse(Disks(("/", "ext4", 100, 60), ("/mnt/fast", "ext4", 50, 1), ("/mnt/fast/archive", "ext4", 50, 40)));
        var tablespaces = new List<(string Name, string Location)>
        {
            ("hot", "/mnt/fast/hot"), ("warm", "/MNT/Fast/warm/"), ("cold", "/mnt/fast/archive/cold"), ("sibling", "/mnt/fastlane/x"),
        };

        var fact = PgTargetHostMounts.ToFact(disks, "/", tablespaces, ServerId)!;

        Assert.Equal("/mnt/fast (tablespace hot, warm)", fact.ObjectName);
        Assert.Empty(fact.Ranked.Skip(1));
        Assert.Equal(2, fact.Metadata[PgTargetAdvice.HostMountHoldersKey]);
        var advice = PgTargetAdvice.Compose(PgTargetFactKeys.HostMountLow, new Dictionary<string, Fact> { [fact.Key] = fact })!;
        Assert.Contains("tablespace hot, warm", advice.Headline, StringComparison.Ordinal);
    }

    [Fact]
    public void AMountNothingIsKnownToLiveOn_IsCalledAMountOnThisServersHost_AndTheAdviceNamesPgWalAndTablespaces()
    {
        var disks = PgTargetHostMounts.Parse(Disks(("/data", "ext4", 100, 50), ("/vol1", "ext4", 50, 1)));
        var fact = PgTargetHostMounts.ToFact(disks, "/data", NoTablespaces, ServerId)!;

        var advice = PgTargetAdvice.Compose(PgTargetFactKeys.HostMountLow, new Dictionary<string, Fact> { [fact.Key] = fact })!;

        Assert.Contains("a mount on this server's host", advice.Headline, StringComparison.Ordinal);
        Assert.Contains("pg_wal", advice.Investigation, StringComparison.Ordinal);
        Assert.Contains("tablespace", advice.Investigation, StringComparison.Ordinal);
    }

    /// <summary>#12186: an NFS or CIFS backup share is nobody's pg_wal, so a full one is not a warning with the pg_wal advice. A tablespace on it is the operator's choice and is graded.</summary>
    [Theory]
    [InlineData("nfs")]
    [InlineData("nfs4")]
    [InlineData("cifs")]
    [InlineData("smb3")]
    [InlineData("smbfs")]
    public void ANetworkShareAtNinetyFivePercent_IsIgnored_UnlessATablespaceLivesOnIt(string fs)
    {
        var disks = PgTargetHostMounts.Parse(Disks(("/data", "ext4", 100, 50), ("/mnt/backup", fs, 200, 10)));

        Assert.Null(PgTargetHostMounts.ToFact(disks, "/data", NoTablespaces, ServerId));

        var withTablespace = new List<(string Name, string Location)> { ("archive", "/mnt/backup/pg") };
        var fact = PgTargetHostMounts.ToFact(disks, "/data", withTablespace, ServerId)!;
        Assert.Equal("/mnt/backup (tablespace archive)", fact.ObjectName);
        Assert.True(PgTargetScorer.ScoreBase(fact) > 0);
    }

    [Fact]
    public void BootAtNinetyFivePercent_IsIgnored_AndSoIsTheEfiPartition()
    {
        var disks = PgTargetHostMounts.Parse(Disks(("/", "ext4", 100, 50), ("/boot", "ext4", 1, 0), ("/boot/efi", "vfat", 1, 0)));

        Assert.Null(PgTargetHostMounts.ToFact(disks, "/", NoTablespaces, ServerId));

        /* A volume that only starts like /boot is a real mount. */
        var lookalike = PgTargetHostMounts.Parse(Disks(("/", "ext4", 100, 50), ("/bootdata", "ext4", 10, 0)));
        Assert.NotNull(PgTargetHostMounts.ToFact(lookalike, "/", NoTablespaces, ServerId));
    }

    /// <summary>#12186: in a container /etc/hosts and /etc/resolv.conf are bind mounts of the data volume's file system, so they read the data directory's bytes and are the same finding as PG_HOST_DISK_LOW.</summary>
    [Fact]
    public void ABindMountWithTheDataDirectorysBytes_IsNotASecondFinding_EvenWhenTheDataMountIsNotListed()
    {
        var listed = PgTargetHostMounts.Parse(Disks(("/var/lib/postgresql/data", "ext4", 100, 3), ("/etc/hosts", "ext4", 100, 3), ("/etc/resolv.conf", "ext4", 100, 3)));
        Assert.Null(PgTargetHostMounts.ToFact(listed, "/var/lib/postgresql/data", NoTablespaces, ServerId));

        /* The data directory sits on the container's overlay root, which the collector no longer lists: its reading comes from the stored data_dir_* columns. */
        var unlisted = PgTargetHostMounts.Parse(Disks(("/etc/hosts", "ext4", 100, 3), ("/pgwal", "xfs", 50, 2)));
        var fact = PgTargetHostMounts.ToFact(unlisted, "/", NoTablespaces, ServerId, 100.0 * GiB, 3.0 * GiB)!;
        Assert.Equal("/pgwal", fact.ObjectName);
        Assert.Equal(1, fact.Metadata[PgTargetAdvice.HostMountsGradedKey]);
    }

    [Fact]
    public void MountsThatAreOneFileSystem_CollapseToTheShortestPath_AndNameTheOthers()
    {
        var disks = PgTargetHostMounts.Parse(Disks(("/", "ext4", 200, 150), ("/srv/pg/wal/deeper", "xfs", 50, 2), ("/srv/pg", "xfs", 50, 2), ("/mnt/alias", "xfs", 50, 2)));
        var tablespaces = new List<(string Name, string Location)> { ("ts", "/srv/pg/wal/deeper/ts") };

        var fact = PgTargetHostMounts.ToFact(disks, "/", tablespaces, ServerId)!;

        Assert.Equal("/srv/pg (tablespace ts) (also /mnt/alias, /srv/pg/wal/deeper)", fact.ObjectName);
        Assert.Equal(1, fact.Metadata[PgTargetAdvice.HostMountsGradedKey]);
        Assert.Equal(1, fact.Metadata[PgTargetAdvice.HostMountsLowKey]);
    }

    private static async Task<(NpgsqlConnection Connection, ScratchPostgres Scratch, AnalysisContext Context, DateTime Now)> OpenAsync(string cs, System.Threading.CancellationToken ct)
    {
        var scratch = await ScratchPostgres.CreateAsync(cs, ct);
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        await PgTargetFactCollectorTests.RegisterServerAsync(connection, ServerId, ServerName, MonitoredEngineKind.Postgres, 17, ct);
        var now = DarlingMcpTestData.TruncateToSeconds(DateTime.UtcNow);
        var context = new AnalysisContext
        {
            ServerId = ServerId, ServerName = ServerName, TimeRangeStart = now.AddHours(-1), TimeRangeEnd = now, ServerUtcOffset = TimeSpan.Zero,
            Coverage = new WindowCoverage { NominalMs = 3_600_000, ObservedMs = 3_600_000, SampleCount = 4 },
        };
        return (connection, scratch, context, now);
    }

    private static Task PlantHostRowAsync(NpgsqlConnection connection, DateTime now, string? disks, System.Threading.CancellationToken ct) =>
        DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_host_stats
    (collection_id, collection_time, server_id, server_name, cpu_busy_percent, cpu_count, data_dir_mount, data_dir_total_bytes, data_dir_used_bytes, data_dir_free_bytes, disks)
VALUES ($1, $2, $3, $4, 10, 8, '/data', $5, $6, $7, $8)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddMinutes(-5)), ServerId, ServerName, 100 * GiB, 50 * GiB, 50 * GiB, (object?)disks ?? DBNull.Value);

    [Fact]
    public async Task ALowWalVolumeAndItsTablespace_AreFoundFromTheStoredRows_AndTheDataDirectoryFactStaysClear()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the host mount live test.");
        var ct = TestContext.Current.CancellationToken;
        var (connection, scratch, context, now) = await OpenAsync(cs!, ct);
        await using var _ = scratch;
        await using var __ = connection;

        await PlantHostRowAsync(connection, now, Disks(("/data", "ext4", 100, 50), ("/pgwal", "xfs", 50, 2), ("/snap/x", "squashfs", 1, 0)), ct);
        await DarlingMcpTestData.ExecAsync(connection, ct, @"
INSERT INTO pg_disk_usage (collection_id, collection_time, server_id, server_name, tablespaces, tablespaces_readable)
VALUES ($1, $2, $3, $4, $5, true)",
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddMinutes(-5)), ServerId, ServerName,
            "[{\"name\":\"pg_default\",\"bytes\":1},{\"name\":\"wal_ts\",\"bytes\":2,\"location\":\"/pgwal/ts\"}]");

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);

        var dataDir = Assert.Single(facts, f => f.Key == PgTargetFactKeys.HostDiskLow);
        Assert.Equal(0.0, PgTargetScorer.ScoreBase(dataDir));
        var mount = Assert.Single(facts, f => f.Key == PgTargetFactKeys.HostMountLow);
        Assert.Equal("/pgwal (tablespace wal_ts)", mount.ObjectName);
        Assert.True(PgTargetScorer.ScoreBase(mount) > 0);
        Assert.DoesNotContain(context.CollectionFailures, f => f.Message.Contains("not graded", StringComparison.Ordinal));
    }

    /// <summary>
    /// #12190 review: a failed hourly sizing (the first one after a service restart) stores a tablespaces array holding only the base_backup element. That row is newer than the sized one
    /// but sized nothing, so the tablespace names still come from the sized row.
    /// </summary>
    [Fact]
    public async Task ANewerRowWithOnlyTheBaseBackupElement_DoesNotHideTheTablespaceLocationsOfTheSizedRow()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the host mount live test.");
        var ct = TestContext.Current.CancellationToken;
        var (connection, scratch, context, now) = await OpenAsync(cs!, ct);
        await using var _ = scratch;
        await using var __ = connection;

        await PlantHostRowAsync(connection, now, Disks(("/data", "ext4", 100, 50), ("/pgwal", "xfs", 50, 2)), ct);
        const string insert = @"
INSERT INTO pg_disk_usage (collection_id, collection_time, server_id, server_name, tablespaces, tablespaces_readable)
VALUES ($1, $2, $3, $4, $5, true)";
        await DarlingMcpTestData.ExecAsync(connection, ct, insert,
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddMinutes(-20)), ServerId, ServerName,
            "[{\"name\":\"pg_default\",\"bytes\":1},{\"name\":\"wal_ts\",\"bytes\":2,\"location\":\"/pgwal/ts\"}]");
        await DarlingMcpTestData.ExecAsync(connection, ct, insert,
            CollectionIdGenerator.Next(), DarlingMcpTestData.Naive(now.AddMinutes(-5)), ServerId, ServerName,
            "[{\"base_backup\":{\"readable\":true,\"name\":null,\"modified\":null}}]");

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);

        var mount = Assert.Single(facts, f => f.Key == PgTargetFactKeys.HostMountLow);
        Assert.Equal("/pgwal (tablespace wal_ts)", mount.ObjectName);
    }

    [Fact]
    public async Task NoHostStats_KeepsToday_AndCarriesNoCaveat()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the host mount live test.");
        var ct = TestContext.Current.CancellationToken;
        var (connection, scratch, context, _) = await OpenAsync(cs!, ct);
        await using var _1 = scratch;
        await using var _2 = connection;

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var facts = await new PgTargetFactCollector(postgres).CollectFactsAsync(context);

        Assert.DoesNotContain(facts, f => f.Key == PgTargetFactKeys.HostMountLow);
        /* A target with no host stats is a state, not a failed read: a clean pass carries no collection caveat (PgTargetCollectionCaveatsLiveTests). */
        Assert.Empty(context.CollectionFailures);
    }

    /// <summary>
    /// #12186: the collector stores one entry past the cap, so a list is cut only when it holds more than the cap. A host with exactly the cap's worth of mounts lost
    /// nothing and gets no caveat, and a stored list one past the cap does.
    /// </summary>
    [Theory]
    [InlineData(0, false)]
    [InlineData(1, true)]
    public async Task TheCapCaveat_IsSaidOnlyWhenTheStoredListIsPastTheCap(int pastTheCap, bool caveat)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the host mount live test.");
        var ct = TestContext.Current.CancellationToken;
        var (connection, scratch, context, now) = await OpenAsync(cs!, ct);
        await using var _1 = scratch;
        await using var _2 = connection;

        var mounts = Enumerable.Range(0, PgHostStatsCollector.MaxDisks + pastTheCap).Select(i => ($"/vol{i:00}", "ext4", 100L, 50L)).ToArray();
        await PlantHostRowAsync(connection, now, Disks(mounts), ct);

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        await new PgTargetFactCollector(postgres).CollectFactsAsync(context);

        Assert.Equal(caveat, context.CollectionFailures.Any(f => f.Outcome == CollectionFailureOutcome.Caveat && f.Message.Contains("more than 32 mounts", StringComparison.Ordinal)));
    }

    /// <summary>A cut list whose entries do not all carry a reading is still reported as cut: the count is of raw entries, before Parse skips any.</summary>
    [Fact]
    public void ACutListWithUnparseableEntries_IsStillPastTheCap()
    {
        var entries = Enumerable.Range(0, PgHostStatsCollector.MaxDisks + 1).Select(i => i % 2 == 0
            ? $"{{\"mount\":\"/vol{i:00}\",\"fs_type\":\"ext4\",\"total_bytes\":100,\"free_bytes\":50}}"
            : $"{{\"mount\":\"/vol{i:00}\",\"fs_type\":\"ext4\",\"total_bytes\":100,\"free_bytes\":null}}");
        var json = "[" + string.Join(",", entries) + "]";

        var mounts = PgTargetHostMounts.Parse(json, PgHostStatsCollector.MaxDisks, out var pastCap);

        Assert.True(pastCap);
        Assert.True(mounts.Count < PgHostStatsCollector.MaxDisks);
        Assert.DoesNotContain(mounts, m => m.Path == $"/vol{PgHostStatsCollector.MaxDisks:00}");
    }
}
