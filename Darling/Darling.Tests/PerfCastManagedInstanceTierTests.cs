/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10566: an Azure SQL Managed Instance whose server properties row carries its service tier, read from the store and judged by the
/// PerfCast SQL limits engine against the tier's user databases, instance storage and vCores, and one whose row carries no tier.
/// </summary>
/* #1776 own-store: each live fact mints its own scratch database through ScratchPostgres. */
public sealed class PerfCastManagedInstanceTierTests
{
    private static readonly DateTime AsOf = new(2026, 11, 30, 12, 0, 0, DateTimeKind.Utc);

    private const int HoursBack = 24;

    private const string ResourceLimitsUrl = "https://learn.microsoft.com/en-us/azure/azure-sql/managed-instance/resource-limits";

    private static int IdOf(string name) => ServerIdHelper.GetDeterministicHashCode(name);

    private static DateTime At(TimeSpan before) => DarlingMcpTestData.Naive(AsOf - before);

    /* Four system databases and two user databases, each with a data and a log file: 6 x 1,000 MB of data and 6 x 250 MB of log. */
    private static readonly string[] Databases = ["master", "model", "msdb", "tempdb", "Sales", "Orders"];

    private static async Task<SqlLimitsStoreFacts> ReadManagedInstanceAsync(string name, string edition, int? vcores)
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live Managed Instance tier test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        var id = IdOf(name);
        await using (var c = new NpgsqlConnection(scratch.ConnectionString))
        {
            await c.OpenAsync(ct);
            await PgMigrations.MigrateAsync(c, ct);
            await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, engine_edition, cpu_count, vcore_count) VALUES ($1, $2, $3, $4, $5, '12.0.2000.8', 8, 64, $6)",
                CollectionIdGenerator.Next(), At(TimeSpan.FromHours(2)), id, name, edition, vcores is { } v ? v : DBNull.Value);
            foreach (var db in Databases)
            {
                foreach (var (fileId, type, file, size) in new[] { (1, "ROWS", db + "_data", 1000m), (2, "LOG", db + "_log", 250m) })
                {
                    await DarlingMcpTestData.ExecAsync(c, ct,
                        "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb, max_size_mb) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, -1)",
                        CollectionIdGenerator.Next(), At(TimeSpan.FromHours(1)), id, name, db, fileId, type, file, size);
                }

                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO collect.database_states (collection_id, collection_time, server_id, server_name, database_name, state_desc) VALUES ($1, $2, $3, $4, $5, 'ONLINE')",
                    CollectionIdGenerator.Next(), At(TimeSpan.FromMinutes(30)), id, name, db);
            }
        }

        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);
        return await DarlingSqlLimitsReader.ReadAsync(ds, id, name, AsOf, HoursBack, cancellationToken: ct);
    }

    /* storageUsedMb: every data and log file of the six databases is 7,500 MB. Business Critical keeps tempdb on the instance storage, and
       General Purpose keeps it on local SSD storage of its own, so its 1,250 MB is left out there. */
    [Theory]
    [InlineData("General Purpose", 100, 80, 16d * 1024 * 1024, 6250d)]
    [InlineData("Business Critical", 100, 128, 16d * 1024 * 1024, 7500d)]
    [InlineData("Next-gen General Purpose", 500, 128, 32d * 1024 * 1024, 6250d)]
    public async Task AManagedInstanceWithItsTierRecorded_IsCheckedAgainstThatTiersCaps(string tier, int userDatabases, int vcores, double storageMb, double storageUsedMb)
    {
        var facts = await ReadManagedInstanceAsync("perfcast-mi-" + tier.Replace(' ', '-'), $"Azure SQL Managed Instance ({tier})", 16);
        Assert.Equal(DarlingSqlLimitsReader.StatusOk, facts.Status);
        Assert.Equal(PerfCastPlatform.AzureSqlManagedInstance, facts.Edition!.Platform);
        Assert.Equal(tier, facts.Edition.Edition);

        // 20 vCores needed, under every tier's most.
        var result = SqlLimitsEngine.Evaluate(facts.ToRequest(1, queriesCheckPassed: true, coresNeeded: 20)!);
        var row = Assert.IsType<PlatformLimitRow>(result.EditionRow);
        Assert.Equal($"Azure SQL Managed Instance {tier}", row.ProductName);
        Assert.Equal(ResourceLimitsUrl, row.SourceUrl);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "managed_instance_tier_not_recorded");
        Assert.Contains(result.Assumptions, a => a.Key == "managed_instance_tier_scale_up");

        var databases = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabasesPerInstance);
        Assert.Equal(2d, databases.Used);
        Assert.Equal(userDatabases, databases.Limit.Value);
        Assert.False(databases.Crossed);
        Assert.Equal(ResourceLimitsUrl, databases.SourceUrl);
        Assert.Equal($"The instance has 2 user databases of the {userDatabases:N0} Azure SQL Managed Instance {tier} allows. System databases and tempdb are not counted.", databases.Sentence);

        // Every data and log file counts toward instance storage, the system databases' too, and tempdb's where the tier keeps it there.
        var storage = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance");
        Assert.Equal(storageUsedMb, storage.Used);
        Assert.Equal(storageMb, storage.Limit.Value);
        Assert.Equal("instance storage", storage.Limit.Resource);
        Assert.False(storage.Crossed);
        Assert.Equal(ResourceLimitsUrl, storage.SourceUrl);
        Assert.DoesNotContain(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject != "instance");

        var cores = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.EditionCores);
        Assert.Equal(20d, cores.Used);
        Assert.Equal(vcores, cores.Limit.Value);
        Assert.False(cores.Crossed);
        Assert.Equal(ResourceLimitsUrl, cores.SourceUrl);

        // Past the tier's vCores, the vCore limit is crossed.
        var over = SqlLimitsEngine.Evaluate(facts.ToRequest(1, queriesCheckPassed: true, coresNeeded: vcores + 1)!);
        Assert.True(Assert.Single(over.Findings, f => f.Kind == SqlLimitKind.EditionCores).Crossed);
    }

    [Fact]
    public async Task AManagedInstanceWithNoTierRecorded_KeepsTheAssumption_AndIsCheckedAgainstNoTierCap()
    {
        var facts = await ReadManagedInstanceAsync("perfcast-mi-untiered", "SQL Azure", null);
        Assert.Equal(DarlingSqlLimitsReader.StatusOk, facts.Status);
        Assert.Null(facts.Edition!.Edition);

        var result = SqlLimitsEngine.Evaluate(facts.ToRequest(1, queriesCheckPassed: true, coresNeeded: 500)!);
        Assert.Null(result.EditionRow);
        Assert.Equal(
            "The limits of this Azure SQL Managed Instance's service tier are not checked yet, because the store does not record its tier.",
            Assert.Single(result.Assumptions, a => a.Key == "managed_instance_tier_not_recorded").Sentence);
        Assert.DoesNotContain(result.Findings, f => f.Kind is SqlLimitKind.DatabaseSize or SqlLimitKind.EditionCores
            or SqlLimitKind.EditionSockets or SqlLimitKind.EditionMemory or SqlLimitKind.DatabasesPerInstance);
    }

    [Fact]
    public async Task AManagedInstanceCountsItsUserDatabasesOnly_ToTheTierCap()
    {
        // 101 user databases cross General Purpose's 100: the four system databases never count.
        var facts = await ReadManagedInstanceAsync("perfcast-mi-userdbs", "Azure SQL Managed Instance (General Purpose)", 8);
        Assert.Equal((int?)2, facts.DatabaseCount);

        var request = facts.ToRequest(1, queriesCheckPassed: true, coresNeeded: null)! with { DatabaseCount = 101 };
        Assert.True(Assert.Single(SqlLimitsEngine.Evaluate(request).Findings, f => f.Kind == SqlLimitKind.DatabasesPerInstance).Crossed);
        var at = request with { DatabaseCount = 99 };
        Assert.False(Assert.Single(SqlLimitsEngine.Evaluate(at).Findings, f => f.Kind == SqlLimitKind.DatabasesPerInstance).Crossed);
    }

    [Fact]
    public async Task AManagedInstancesStorage_IsTheWholeInstances_WhenTheLimitsAreNarrowedToOneDatabase()
    {
        // database_name narrows the file findings to Sales, but instance storage is the instance's: the same 6,250 MB either way.
        var facts = await ReadManagedInstanceAsync("perfcast-mi-narrowed", "Azure SQL Managed Instance (General Purpose)", 16);
        var cpu = new CpuProjectionRequest([], [], [], AsOf);
        var projection = CpuHeadroomEngine.Project(cpu);

        var whole = Assert.Single(SqlLimitsJudge.Judge(facts, cpu, projection, null).Result!.Findings,
            f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance");
        var narrowed = Assert.Single(SqlLimitsJudge.Judge(facts, cpu, projection, "Sales").Result!.Findings,
            f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance");
        Assert.Equal(6250d, whole.Used);
        Assert.Equal(whole.Used, narrowed.Used);
        Assert.Equal(whole.Sentence, narrowed.Sentence);
    }

    [Fact]
    public async Task AManagedInstanceWithAUserDatabaseOfNoCollectedSize_StatesItsStorageAsAFloor_NotUnderTheCap()
    {
        // Three user databases and two with collected sizes: 6,250 MB is a floor of the instance's storage, so no verdict under 16 TB.
        var facts = await ReadManagedInstanceAsync("perfcast-mi-partial", "Azure SQL Managed Instance (General Purpose)", 16);
        var request = facts.ToRequest(1, queriesCheckPassed: true, coresNeeded: null)! with { DatabaseCount = 3 };
        var result = SqlLimitsEngine.Evaluate(request);
        Assert.DoesNotContain(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance");
        Assert.Contains("is a floor of the instance's storage", Assert.Single(result.Assumptions, a => a.Key == "instance_storage_partial").Sentence, StringComparison.Ordinal);

        var complete = SqlLimitsEngine.Evaluate(request with { DatabaseCount = 2 });
        Assert.False(Assert.Single(complete.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance").Crossed);
        Assert.DoesNotContain(complete.Assumptions, a => a.Key == "instance_storage_partial");
    }

    /* The sys.server_resource_stats page spells the sku values "General Purpose" and "Business Critical". The run-together spellings
       find the same rows, so either text the view returns is checked against its tier. */
    [Theory]
    [InlineData("General Purpose", "Azure SQL Managed Instance General Purpose")]
    [InlineData("GeneralPurpose", "Azure SQL Managed Instance General Purpose")]
    [InlineData("Business Critical", "Azure SQL Managed Instance Business Critical")]
    [InlineData("BusinessCritical", "Azure SQL Managed Instance Business Critical")]
    public void EachSkuSpelling_FindsItsTierRow(string sku, string productName)
    {
        var tier = DarlingSqlLimitsReader.EditionTextFor(PerfCastPlatform.AzureSqlManagedInstance, $"Azure SQL Managed Instance ({sku})");
        Assert.Equal(sku, tier);
        var edition = new SqlServerEditionInfo(PerfCastPlatform.AzureSqlManagedInstance, null, tier, 8);
        var result = SqlLimitsEngine.Evaluate(new SqlLimitsRequest(edition, 16, 1, true, 8, null, 3, [], [], []));
        Assert.Equal(productName, Assert.IsType<PlatformLimitRow>(result.EditionRow).ProductName);
    }

    [Fact]
    public void AnUnknownManagedInstanceTierText_HasNoRow_AndSaysSo()
    {
        var edition = new SqlServerEditionInfo(PerfCastPlatform.AzureSqlManagedInstance, null, "Hyperscale", 8);
        var result = SqlLimitsEngine.Evaluate(new SqlLimitsRequest(edition, 16, 1, true, 8, null, 3, [], [], []));
        Assert.Null(result.EditionRow);
        Assert.Equal(
            "The reference table has no row for Azure SQL Managed Instance tier Hyperscale, so no edition or tier limit is stated.",
            Assert.Single(result.Assumptions, a => a.Key == "edition_not_in_reference").Sentence);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "managed_instance_tier_not_recorded");
    }
}
