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
/// #10942: the tenants section's 6,144-byte cap past its cut step, through <see cref="DarlingMcpHeadroomTenants.Node"/> with built
/// inputs. The host database is 128 non-ASCII letters, each unit name is that, a dot and 128 more, and the host's one data file, the
/// nearest file at the tenants and at the upper edge, has a 119-character non-ASCII name in six parts, so each name cut still writes
/// its letters as \uXXXX escapes. CPU is not offered, and the four sentences the section carries (the share's, the placement's, the
/// check's and the CPU reason) are <c>n</c> plain words each, the ballast that sets which step the section needs.
/// </summary>
public sealed class HeadroomTenantsSectionCapTests
{
    private static readonly DateTime AsOf = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);
    private static readonly string Host = new('д', 128);
    private static readonly string FileName = string.Join(".", Enumerable.Repeat(new string('ф', 19), 6));

    private static string Unit(int n) => Host + ".s" + n.ToString("00", System.Globalization.CultureInfo.InvariantCulture) + new string('ж', 125);

    private static string Words(int n) => string.Join(" ", Enumerable.Repeat("quiet", n)) + ".";

    private static StorageHeadroomResult AtLimit()
    {
        var limit = new StorageLimit(StorageLimitKind.MaxSize, 1000m, 0m);
        var file = new StorageFileProjection(
            Host, 1, FileName, "E:\\", 1000m, 1000m, 1.5, 1.5, 1042.0, 1042.0, 1.5, 2.5, [limit], limit, 0m, 1m, AsOf,
            StorageProjectionStatus.AtLimit, "The file is at its max size.", new PerfCastLimit("storage", 1000, "MB", "the file's max size"),
            new PerfCastHeadroom(PerfCastHeadroomState.ReachedAtToday, "data", 1.0, 1.0, AsOf, "The file is at its max size."), false);
        return new StorageHeadroomResult(AsOf, 28, 1m, [file], [], []) { FilesMovedByAddition = 1, FilesTakingDatabaseAddition = 1 };
    }

    /// <summary>The section's answer: tenant <c>s01</c>, upper tenant and largest schema <c>s02</c>, 11 schemas without a size or a
    /// growth, two tenants adding 40 MB now and 1 MB a day (80 and 2 at the upper edge) to the host.</summary>
    private static DarlingMcpHeadroomTenants.TenantAnswer Answer(int n, TenantUnitKind unit, PerfCastTenantRead? read = null)
    {
        var without = Enumerable.Range(3, 11).Select(Unit).ToList();
        var storage = new TenantStorageGrowth(40L * 1048576, 80L * 1048576, 1048576.0, 2.0 * 1048576, without, without, "Storage takes the tenants.")
        {
            HostDatabase = unit == TenantUnitKind.Schema ? Host : null,
            TenantDatabases = 1,
        };
        var result = new TenantGrowthResult(
            null,
            new TenantProfile(Unit(1), 12.5, 480),
            new TenantProfile(Unit(2), 25.25, 480),
            new TenantAttributedShare(50.5, 480, 3, 4, Words(n)),
            new TenantCpuCheck(true, 480, 1.25, 0.75, 2.5, 3.75, Words(n)),
            null,
            Words(n),
            storage)
        {
            Placed = unit == TenantUnitKind.Schema ? new TenantPlacedShare(60.5, 99.5, 0.5, 480, true, Unit(2), 55.5, Words(n)) : null,
        };
        return new DarlingMcpHeadroomTenants.TenantAnswer(DarlingMcpHeadroomTenants.StateOk, result, read, null, null) { Unit = unit };
    }

    private static (object? Node, JsonElement Json) Section(DarlingMcpHeadroomTenants.TenantAnswer answer, int n)
    {
        var st = AtLimit();
        var node = DarlingMcpHeadroomTenants.Node(answer, 2, null, null, Words(n), st, st);
        return (node, JsonDocument.Parse(JsonSerializer.Serialize(node)).RootElement.Clone());
    }

    private static IEnumerable<string> Strings(JsonElement e) => e.ValueKind switch
    {
        JsonValueKind.String => [e.GetString()!],
        JsonValueKind.Object => e.EnumerateObject().SelectMany(p => Strings(p.Value)),
        JsonValueKind.Array => e.EnumerateArray().SelectMany(Strings),
        _ => [],
    };

    /// <summary>Every count and number the schema section carries, as the inputs set them.</summary>
    private static void AssertNumbers(JsonElement s)
    {
        Assert.Equal(2, s.GetProperty("tenants_to_add").GetInt32());
        Assert.Equal(12.5, s.GetProperty("tenant").GetProperty("mean_cpu_percent").GetDouble());
        Assert.Equal(480, s.GetProperty("tenant").GetProperty("counted_hours").GetInt32());
        Assert.Equal(25.25, s.GetProperty("upper_tenant").GetProperty("mean_cpu_percent").GetDouble());
        Assert.Equal(480, s.GetProperty("upper_tenant").GetProperty("counted_hours").GetInt32());
        var share = s.GetProperty("attributed_share");
        Assert.Equal(50.5, share.GetProperty("share_percent").GetDouble());
        Assert.Equal(480, share.GetProperty("counted_hours").GetInt32());
        Assert.Equal(3, share.GetProperty("server_cpu_not_counted_hours").GetInt32());
        Assert.Equal(4, share.GetProperty("database_cpu_not_collected_hours").GetInt32());
        var placed = s.GetProperty("placed_share");
        Assert.Equal(60.5, placed.GetProperty("placed_share_percent").GetDouble());
        Assert.Equal(99.5, placed.GetProperty("placed_of_statement_percent").GetDouble());
        Assert.Equal(480, placed.GetProperty("counted_hours").GetInt32());
        Assert.Equal(TenantGrowthEngine.SchemaPlacedFloorPercent, placed.GetProperty("floor_percent").GetDouble());
        Assert.True(placed.GetProperty("passed").GetBoolean());
        Assert.Equal(55.5, placed.GetProperty("largest_schema_share_percent").GetDouble());
        Assert.Equal(0.5, s.GetProperty("unplaced_statement_percent").GetDouble());
        var check = s.GetProperty("check");
        Assert.True(check.GetProperty("passed").GetBoolean());
        Assert.Equal(480, check.GetProperty("hours").GetInt32());
        Assert.Equal(1.25, check.GetProperty("slope").GetDouble());
        Assert.Equal(2.5, check.GetProperty("in_sample_fit_error_points").GetDouble());
        Assert.Equal(3.75, check.GetProperty("busy_hour_fit_error_points").GetDouble());
        Assert.False(s.GetProperty("cpu").GetProperty("offered").GetBoolean());
        var storage = s.GetProperty("storage");
        Assert.Equal(40, storage.GetProperty("added_size_mb").GetDouble());
        Assert.Equal(80, storage.GetProperty("upper_added_size_mb").GetDouble());
        Assert.Equal(1, storage.GetProperty("added_growth_mb_per_day").GetDouble());
        Assert.Equal(2, storage.GetProperty("upper_added_growth_mb_per_day").GetDouble());
        Assert.True(storage.GetProperty("applied").GetBoolean());
        Assert.Equal(11, storage.GetProperty("schemas_without_size").GetProperty("count").GetInt32());
        Assert.Equal(11, storage.GetProperty("schemas_without_growth").GetProperty("count").GetInt32());
        foreach (var key in new[] { "nearest_at_tenants", "nearest_at_upper" })
        {
            var nearest = storage.GetProperty(key);
            Assert.Equal("reached_at_today", nearest.GetProperty("state").GetString());
            Assert.Equal("2026-11-30T00:00:00.0000000Z", nearest.GetProperty("reached_at_utc").GetString());
        }
        Assert.Equal("IO is not projected per tenant: the file IO collected per database file is not tied to a growth line yet, so the added schemas move only CPU and storage.", s.GetProperty("io").GetString());
    }

    /// <summary>At 138 words a sentence the section with its names cut is about 6,450 bytes, of which the four cut nearest names take
    /// about 650, so it passes the cap, and without them it is about 5,820. Only the nearest step brings it under: the sentences and the
    /// cut unit and host names stay.</summary>
    [Fact]
    public void With_the_names_cut_still_over_its_bytes_the_section_leaves_out_only_the_nearest_files_names()
    {
        var (node, s) = Section(Answer(138, TenantUnitKind.Schema), 138);
        int bytes = DarlingMcpHeadroomTenants.SectionSize(node);
        Assert.True(bytes <= DarlingMcpHeadroomTenants.SectionBytes, $"{bytes} bytes");
        AssertNumbers(s);
        var storage = s.GetProperty("storage");
        foreach (var key in new[] { "nearest_at_tenants", "nearest_at_upper" })
        {
            Assert.Equal(JsonValueKind.Null, storage.GetProperty(key).GetProperty("database").ValueKind);
            Assert.Equal(JsonValueKind.Null, storage.GetProperty(key).GetProperty("file_name").ValueKind);
        }

        Assert.Equal(DarlingMcpHeadroomTenants.CutName(Unit(1)), s.GetProperty("tenant").GetProperty("schema").GetString());
        Assert.Equal(DarlingMcpHeadroomTenants.CutName(Unit(2)), s.GetProperty("upper_tenant").GetProperty("schema").GetString());
        Assert.Equal(DarlingMcpHeadroomTenants.CutName(Unit(2)), s.GetProperty("placed_share").GetProperty("largest_schema").GetString());
        Assert.Equal(DarlingMcpHeadroomTenants.CutName(Host), s.GetProperty("host_database").GetString());
        Assert.Equal(Words(138), s.GetProperty("attributed_share").GetProperty("sentence").GetString());
        Assert.Equal(Words(138), s.GetProperty("placed_share").GetProperty("sentence").GetString());
        Assert.Equal(Words(138), s.GetProperty("check").GetProperty("sentence").GetString());
        Assert.Equal(Words(138), s.GetProperty("cpu").GetProperty("reason").GetString());
        Assert.Contains("nearest_at_tenants and nearest_at_upper name no database or file", s.GetProperty("names_note").GetString(), StringComparison.Ordinal);
        Assert.Equal(JsonValueKind.Null, storage.GetProperty("sentence").ValueKind);
    }

    /// <summary>At 600 words a sentence the section with the nearest names left out is still about 16,900 bytes. Leaving out every name
    /// and sentence brings it to about 1,800, and it is still the whole section, every count and number in place.</summary>
    [Fact]
    public void With_the_nearest_names_out_still_over_its_bytes_the_section_leaves_out_every_name_and_sentence()
    {
        var (node, s) = Section(Answer(600, TenantUnitKind.Schema), 600);
        int bytes = DarlingMcpHeadroomTenants.SectionSize(node);
        Assert.True(bytes <= DarlingMcpHeadroomTenants.SectionBytes, $"{bytes} bytes");
        AssertNumbers(s);
        foreach (var value in Strings(s))
            Assert.False(value.IndexOfAny(['д', 'ж', 'ф']) >= 0, value);
        Assert.Equal(JsonValueKind.Null, s.GetProperty("tenant").GetProperty("schema").ValueKind);
        Assert.Equal(JsonValueKind.Null, s.GetProperty("host_database").ValueKind);
        Assert.Equal(JsonValueKind.Null, s.GetProperty("attributed_share").GetProperty("sentence").ValueKind);
        Assert.Equal(JsonValueKind.Null, s.GetProperty("check").GetProperty("sentence").ValueKind);
        Assert.Equal(JsonValueKind.Null, s.GetProperty("cpu").GetProperty("reason").ValueKind);
        // #10967: io is the one sentence the step keeps, and the note says so.
        Assert.Equal(JsonValueKind.String, s.GetProperty("io").ValueKind);
        Assert.Contains("every unit, template, host, database and file name and every sentence but io is left out", s.GetProperty("names_note").GetString(), StringComparison.Ordinal);
    }

    /// <summary>The database unit with a collector whose cpu_source names 250 relations, about 8,700 bytes, which no step cuts, so with
    /// every name and sentence out the section still passes its bytes and is the short node: its unit, multipliers, additions and counts.
    /// The readers write cpu_source as query_stats and the few rollup relations they read, so only a built read reaches this.</summary>
    [Fact]
    public void With_its_numbers_and_sources_alone_over_its_bytes_the_section_is_the_short_node()
    {
        var collector = new PerfCastTenantCollectorFacts(0, 0, [], 0, 480, 0, null, 0, 0, 0, 0, []);
        var read = new PerfCastTenantRead([], [], [], collector, "query_stats" + string.Concat(Enumerable.Repeat("+collect.query_stats_io_hourly", 250)));
        var (node, s) = Section(Answer(600, TenantUnitKind.Database, read), 600);
        int bytes = DarlingMcpHeadroomTenants.SectionSize(node);
        Assert.True(bytes <= DarlingMcpHeadroomTenants.SectionBytes, $"{bytes} bytes");
        Assert.Equal("database", s.GetProperty("unit").GetString());
        Assert.Equal(2, s.GetProperty("tenants_to_add").GetInt32());
        Assert.Contains("cut to its 6,144-byte cap", s.GetProperty("names_note").GetString(), StringComparison.Ordinal);
        Assert.False(s.GetProperty("cpu").GetProperty("offered").GetBoolean());
        var storage = s.GetProperty("storage");
        Assert.Equal(40, storage.GetProperty("added_size_mb").GetDouble());
        Assert.Equal(80, storage.GetProperty("upper_added_size_mb").GetDouble());
        Assert.Equal(1, storage.GetProperty("added_growth_mb_per_day").GetDouble());
        Assert.Equal(2, storage.GetProperty("upper_added_growth_mb_per_day").GetDouble());
        Assert.True(storage.GetProperty("applied").GetBoolean());
        Assert.Equal(11, storage.GetProperty("without_size_count").GetInt32());
        Assert.Equal(11, storage.GetProperty("without_growth_count").GetInt32());
        Assert.False(s.TryGetProperty("collector", out _));
        foreach (var value in Strings(s))
            Assert.False(value.IndexOfAny(['д', 'ж', 'ф']) >= 0, value);
    }
}
