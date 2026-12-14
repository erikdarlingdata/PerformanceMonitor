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
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage.FinOps;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10787: the tenant sizes from the file series, the size a tenant adds to each volume, and the collector node's blind spots.
/// </summary>
public sealed class PerfCastTenantSizesTests
{
    private static readonly DateTime AsOf = new(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc);

    private const double Mb = 1048576.0;

    /// <summary>A sample a day for 20 days ending an hour before as_of, with 50,000 MB free on the volume.</summary>
    private static StorageFileSeries File(string database, int fileId, string type, decimal? usedMb, decimal? totalMb) =>
        new(database, fileId, $"{database}_{fileId}", type, "D:\\",
            Enumerable.Range(0, 20).Select(g => new StorageFileSample(AsOf.AddHours(-1).AddDays(-g), usedMb, totalMb, -1m, 50_000m, 64m)).ToList());

    private static PerfCastTenantCollectorFacts Facts(IReadOnlyList<string>? excluded = null, IReadOnlyList<DateTime>? legacy = null) =>
        new(0, 0, [], 0, 0, 0, excluded, 0, 0, 0, 0, legacy ?? []);

    /// <summary>The volume free room one tenant like the only database takes, in MB, and the storage assumption that says so.</summary>
    private static (decimal Drop, string Sentence) VolumeDrop(IReadOnlyList<StorageFileSeries> series)
    {
        var (sizes, inventory) = DarlingPerfCastTenantReader.SizesOf(series, AsOf);
        var read = new PerfCastTenantRead([], [], sizes, Facts(), "query_stats") { SizeInventory = inventory };
        var result = TenantGrowthEngine.Project(new TenantGrowthRequest(DarlingMcpHeadroomTenants.Inputs(read), [], [], AsOf, 1, null, inventory));
        var addition = DarlingMcpHeadroomTenants.Addition(result.Storage);
        Assert.NotNull(addition);
        var today = StorageHeadroomProjection.Project(series, AsOf, 30, 1m);
        var with = StorageHeadroomProjection.Project(series, AsOf, 30, 1m, addedOnVolume: addition);
        decimal Room(StorageHeadroomResult r) => r.Files.Single(f => f.FileId == 1).Limits.Single(l => l.Kind == StorageLimitKind.VolumeFree).HeadroomMb;
        return (Room(today) - Room(with), with.Assumptions.Single(a => a.Key == "added_databases").Sentence);
    }

    [Fact]
    public void A_tenant_takes_its_data_files_allocated_size_and_its_log_on_the_volume()
    {
        var (drop, sentence) = VolumeDrop([File("alpha", 1, "ROWS", 10m, 100m), File("alpha", 2, "LOG", 5m, 20m)]);
        Assert.Equal(120m, drop);
        Assert.Contains("with its log files", sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void With_no_log_read_a_tenant_takes_its_allocated_data_size_and_says_log_files_are_not_included()
    {
        var (drop, sentence) = VolumeDrop([File("alpha", 1, "ROWS", 10m, 100m)]);
        Assert.Equal(100m, drop);
        Assert.Contains("log files not included", sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void A_data_file_with_a_failed_used_space_read_still_counts_toward_its_database_size()
    {
        /* File 2's used size was not read, so the projection leaves it out, and its 300 MB allocated still take room on disk. File 3 is
           missing from its database's latest size collection, so it may be dropped and is not counted. */
        var dropped = File("alpha", 3, "ROWS", null, 500m) with { LastSeenUtc = AsOf.AddHours(-1), DatabaseLatestUtc = AsOf.AddMinutes(-30) };
        var (sizes, _) = DarlingPerfCastTenantReader.SizesOf([File("alpha", 1, "ROWS", 10m, 100m), File("alpha", 2, "ROWS", null, 300m), dropped], AsOf);
        var alpha = Assert.Single(sizes);
        Assert.Equal(1, alpha.DataFiles);
        Assert.Equal(400 * Mb, alpha.SizeBytes!.Value, 3);
        Assert.Equal(10 * Mb, alpha.DataUsedBytes!.Value, 3);
    }

    [Fact]
    public void A_database_whose_every_data_file_lacks_a_used_size_is_sized_from_its_allocated_size()
    {
        /* beta's only data file never had its used space read, so the projection leaves it out, and its 500 MB allocated still take room
           on disk. tempdb and master with no projected file stay out of the sizes and the left-out list. */
        var (sizes, inventory) = DarlingPerfCastTenantReader.SizesOf(
            [File("beta", 1, "ROWS", null, 500m), File("master", 1, "ROWS", null, 50m), File("tempdb", 1, "ROWS", null, 800m)], AsOf);
        var beta = Assert.Single(sizes);
        Assert.Equal("beta", beta.DatabaseName);
        Assert.Equal(500 * Mb, beta.SizeBytes!.Value, 3);
        Assert.Null(beta.DataUsedBytes);
        Assert.Null(beta.DataGrowthBytesPerDay);
        Assert.Equal(0, beta.DataFiles);
        Assert.Empty(inventory.DatabasesLeftOut);
        var input = Assert.Single(DarlingMcpHeadroomTenants.Inputs(new PerfCastTenantRead([], [], sizes, Facts(), "query_stats")));
        Assert.Equal((long)(500 * Mb), input.SizeBytesNow);
    }

    [Fact]
    public void A_read_of_only_rdsadmin_files_with_no_used_size_says_the_platforms_own_database_was_read_not_that_the_size_collector_has_not_run()
    {
        /* #11071: rdsadmin's only data file has no used size, so it gives no size row and no unit, and no statement CPU was read. The size
           read did read a file, so the reason names rdsadmin as the platform's own database rather than an unrun size collector. */
        var (sizes, inventory) = DarlingPerfCastTenantReader.SizesOf([File("rdsadmin", 1, "ROWS", null, 50m)], AsOf);
        Assert.Empty(sizes);
        Assert.Equal("rdsadmin", Assert.Single(inventory.VendorDatabasesRead!));
        var read = new PerfCastTenantRead([], [], sizes, Facts(), "query_stats") { SizeInventory = inventory };
        var result = TenantGrowthEngine.Project(new TenantGrowthRequest(DarlingMcpHeadroomTenants.Inputs(read), [], [], AsOf, 1, null, inventory));
        Assert.Equal(
            "The only database files read for this server other than the system databases' are those of rdsadmin, the cloud platform's own database, which is never a tenant, and no database statement CPU was read in the window, so there is no tenant to add more of.",
            result.RefusalReason);
    }

    [Fact]
    public void A_read_of_only_a_system_database_file_with_no_used_size_says_so_not_that_the_size_collector_has_not_run()
    {
        // #11071: master's only data file has no used size and no statement CPU was read, but the size read did read a file.
        var (sizes, inventory) = DarlingPerfCastTenantReader.SizesOf([File("master", 1, "ROWS", null, 50m)], AsOf);
        Assert.Empty(sizes);
        Assert.Empty(inventory.VendorDatabasesRead!);
        var read = new PerfCastTenantRead([], [], sizes, Facts(), "query_stats") { SizeInventory = inventory };
        var result = TenantGrowthEngine.Project(new TenantGrowthRequest(DarlingMcpHeadroomTenants.Inputs(read), [], [], AsOf, 1, null, inventory));
        Assert.Equal(
            "The only database files read for this server are the system databases', and no database statement CPU was read in the window, so there is no tenant to add more of.",
            result.RefusalReason);
    }

    [Fact]
    public void A_read_of_a_file_with_a_blank_database_name_and_no_used_size_names_it_not_a_system_database_file()
    {
        // #11071: a file with a blank database name, no used size and no statement CPU is not a system database's file.
        string Reason(IReadOnlyList<StorageFileSeries> series)
        {
            var (sizes, inventory) = DarlingPerfCastTenantReader.SizesOf(series, AsOf);
            Assert.Empty(sizes);
            var read = new PerfCastTenantRead([], [], sizes, Facts(), "query_stats") { SizeInventory = inventory };
            return TenantGrowthEngine.Project(new TenantGrowthRequest(DarlingMcpHeadroomTenants.Inputs(read), [], [], AsOf, 1, null, inventory)).RefusalReason!;
        }

        Assert.Equal(
            "The only database files read for this server are 1 file with no database name, and no database statement CPU was read in the window, so there is no tenant to add more of.",
            Reason([File("", 1, "ROWS", null, 50m)]));
        Assert.Equal(
            "The only database files read for this server are the system databases' and 1 file with no database name, and no database statement CPU was read in the window, so there is no tenant to add more of.",
            Reason([File("master", 1, "ROWS", null, 50m), File("", 1, "ROWS", null, 50m)]));
        Assert.Equal(
            "The only database files read for this server other than the system databases' are those of rdsadmin, the cloud platform's own database, which is never a tenant, and 2 files with no database name, and no database statement CPU was read in the window, so there is no tenant to add more of.",
            Reason([File("rdsadmin", 1, "ROWS", null, 50m), File("", 1, "ROWS", null, 50m), File("", 2, "ROWS", null, 50m)]));
    }

    private static JsonElement CollectorNode(PerfCastTenantCollectorFacts facts)
    {
        var read = new PerfCastTenantRead([], [], [], facts, "query_stats");
        var answer = new DarlingMcpHeadroomTenants.TenantAnswer("ok", new TenantGrowthResult(null, null, null, null, null, null, "not offered", null), read, null, null);
        var node = DarlingMcpHeadroomTenants.Node(answer, 2, null, null, "not offered", null, null);
        return JsonDocument.Parse(JsonSerializer.Serialize(node)).RootElement.GetProperty("collector");
    }

    [Fact]
    public void The_collector_node_names_the_excluded_databases_and_the_legacy_hourly_hours_with_a_share_sentence()
    {
        var excluded = Enumerable.Range(0, 30).Select(i => $"skip{i:00}").ToList();
        var legacy = new[] { AsOf.AddHours(-3), AsOf.AddHours(-2), AsOf.AddHours(-1) };
        var collector = CollectorNode(Facts(excluded, legacy));

        var names = collector.GetProperty("excluded_databases");
        Assert.Equal(30, names.GetProperty("count").GetInt32());
        Assert.Equal(DarlingMcpHeadroomTenants.NamesShown, names.GetProperty("first").GetArrayLength());
        Assert.Equal(3, collector.GetProperty("legacy_hourly_hours").GetInt32());
        var sentence = collector.GetProperty("sentence").GetString();
        Assert.Contains("skip09 and 20 more", sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("skip10", sentence, StringComparison.Ordinal);
        Assert.Contains("3 hours came from the legacy hourly", sentence, StringComparison.Ordinal);
    }

    [Fact]
    public void With_no_excluded_database_and_no_legacy_hour_the_collector_node_has_no_share_sentence()
    {
        var collector = CollectorNode(Facts());
        Assert.Equal(0, collector.GetProperty("excluded_databases").GetProperty("count").GetInt32());
        Assert.Equal(0, collector.GetProperty("legacy_hourly_hours").GetInt32());
        Assert.Equal(JsonValueKind.Null, collector.GetProperty("sentence").ValueKind);
    }
}
