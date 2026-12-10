/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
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

    /* ordersBefore moves Orders' file collection to its own earlier run (#10905); by default every file is of the run an hour before as_of. */
    private static async Task<SqlLimitsStoreFacts> ReadManagedInstanceAsync(string name, string edition, int? vcores, TimeSpan? ordersBefore = null)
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
                        CollectionIdGenerator.Next(), At(db == "Orders" && ordersBefore is { } before ? before : TimeSpan.FromHours(1)), id, name, db, fileId, type, file, size);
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

        // Past the most vCores any General Purpose option allows (128 Next-gen, #10891) and Business Critical's 128, the limit is crossed.
        var over = SqlLimitsEngine.Evaluate(facts.ToRequest(1, queriesCheckPassed: true, coresNeeded: 129)!);
        Assert.True(Assert.Single(over.Findings, f => f.Kind == SqlLimitKind.EditionCores).Crossed);
    }

    /* #10905: the vcore_count the store records reaches the engine apart from the CPU count: 96 on a General Purpose instance proves the
       Next-gen option, so a need of 100 vCores is judged against Next-gen's 128 with a verdict. */
    [Fact]
    public async Task AManagedInstancesRecordedVcores_ReachTheEngine_AndProveNextGen()
    {
        var facts = await ReadManagedInstanceAsync("perfcast-mi-vcores", "Azure SQL Managed Instance (General Purpose)", 96);
        Assert.Equal((int?)96, facts.InstanceVcores);
        Assert.Equal((int?)2, facts.SnapshotUserDatabaseCount);
        Assert.True(facts.FilesFromOneRun);

        var result = SqlLimitsEngine.Evaluate(facts.ToRequest(1, queriesCheckPassed: true, coresNeeded: 100)!);
        Assert.Contains(result.Assumptions, a => a.Key == "managed_instance_next_gen_proven");
        var cores = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.EditionCores);
        Assert.Equal(128d, cores.Limit.Value);
        Assert.False(cores.Crossed);
        Assert.False(cores.Unverified);
    }

    /* #10905: the newest snapshot lists 100 user databases (A and Db2 to Db100). After it, A is dropped and B created, so the newer file
       rows hold Db2 to Db100 and B. The count is the union, 101, though the instance never held more than 100 at once: a classic General
       Purpose instance at its cap. It proves nothing, so the row stays General Purpose and the count keeps its band row. */
    [Fact]
    public async Task AManagedInstanceThatDropsADatabaseAndCreatesAnotherAfterItsSnapshot_IsNotProvenNextGen()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "Set DARLING_TEST_PG to run the live Managed Instance tier test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        const string name = "perfcast-mi-swap-after-snapshot";
        var id = IdOf(name);
        string[] system = ["master", "model", "msdb", "tempdb"];
        var kept = Enumerable.Range(2, 99).Select(i => "Db" + i.ToString(System.Globalization.CultureInfo.InvariantCulture)).ToArray();
        await using (var c = new NpgsqlConnection(scratch.ConnectionString))
        {
            await c.OpenAsync(ct);
            await PgMigrations.MigrateAsync(c, ct);
            await DarlingMcpTestData.RegisterServerAsync(c, id, name, ct);
            await DarlingMcpTestData.ExecAsync(c, ct,
                "INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition, product_version, engine_edition, cpu_count, vcore_count) VALUES ($1, $2, $3, $4, 'Azure SQL Managed Instance (General Purpose)', '12.0.2000.8', 8, 16, 16)",
                CollectionIdGenerator.Next(), At(TimeSpan.FromHours(2)), id, name);
            foreach (var db in system.Concat(["A"]).Concat(kept))
            {
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO collect.database_states (collection_id, collection_time, server_id, server_name, database_name, state_desc) VALUES ($1, $2, $3, $4, $5, 'ONLINE')",
                    CollectionIdGenerator.Next(), At(TimeSpan.FromMinutes(30)), id, name, db);
            }

            foreach (var db in system.Concat(kept).Concat(["B"]))
            {
                await DarlingMcpTestData.ExecAsync(c, ct,
                    "INSERT INTO database_size_stats (collection_id, collection_time, server_id, server_name, database_name, file_id, file_type_desc, file_name, total_size_mb, max_size_mb) VALUES ($1, $2, $3, $4, $5, 1, 'ROWS', $6, 100, -1)",
                    CollectionIdGenerator.Next(), At(TimeSpan.FromMinutes(10)), id, name, db, db + "_data");
            }
        }

        await using var ds = NpgsqlDataSource.Create(scratch.ConnectionString);
        var facts = await DarlingSqlLimitsReader.ReadAsync(ds, id, name, AsOf, HoursBack, cancellationToken: ct);
        Assert.Equal((int?)101, facts.DatabaseCount);
        Assert.False(facts.DatabaseCountIsLowerBound);
        Assert.Equal((int?)100, facts.SnapshotUserDatabaseCount);

        var result = SqlLimitsEngine.Evaluate(facts.ToRequest(1, queriesCheckPassed: true, coresNeeded: null)!);
        Assert.Equal("General Purpose", result.EditionRow?.Edition);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "managed_instance_next_gen_proven");
        var databases = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabasesPerInstance);
        Assert.True(databases.Unverified);
        Assert.False(databases.Crossed);
        Assert.Equal(101d, databases.Used);
        Assert.Equal(100d, databases.Limit.Value);
    }

    /* #10905: Orders' newest files are of a run two hours before the others', so the instance's files are not of one run and their sum
       cannot prove Next-gen. */
    [Fact]
    public async Task AManagedInstancesFilesFromTwoRuns_AreNotOfOneRun()
    {
        var facts = await ReadManagedInstanceAsync("perfcast-mi-two-runs", "Azure SQL Managed Instance (General Purpose)", 16, ordersBefore: TimeSpan.FromHours(3));
        Assert.Equal(12, facts.Files.Count);
        Assert.False(facts.FilesFromOneRun);
        Assert.False(facts.ToRequest(1, queriesCheckPassed: true, coresNeeded: null)!.FilesFromOneRun);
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
        // 500 user databases cross General Purpose's 100 and Next-gen's 500 (#10891): the four system databases never count.
        var facts = await ReadManagedInstanceAsync("perfcast-mi-userdbs", "Azure SQL Managed Instance (General Purpose)", 8);
        Assert.Equal((int?)2, facts.DatabaseCount);

        var request = facts.ToRequest(1, queriesCheckPassed: true, coresNeeded: null)! with { DatabaseCount = 500 };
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

    private const double MbPerTb = 1024d * 1024d;

    private const string NextGenNotRecorded =
        "The store does not record whether this instance uses the Next-gen General Purpose option, so no crossing is claimed.";

    /* #10891: a Managed Instance of the given tier with master, model, msdb and tempdb at 25 MB each (tempdb left out when tempdbRows is
       false) and one user database, Sales, whose data file makes the files the tier counts total totalMb: Business Critical counts tempdb,
       General Purpose does not. userDatabases is the user database count, coresNeeded the CPU slice's need in vCores. */
    private static SqlLimitsResult EvaluateTier(string tier, double? coresNeeded, int? userDatabases, double totalMb, bool tempdbRows = true)
    {
        var edition = new SqlServerEditionInfo(PerfCastPlatform.AzureSqlManagedInstance, null, tier, 8);
        static DatabaseFileSize FileOf(string database, double mb) => new(database, database + "_data", false, mb, null);
        var counted = tempdbRows && tier == "Business Critical" ? 100d : 75d;
        DatabaseFileSize[] files = tempdbRows
            ? [FileOf("master", 25d), FileOf("model", 25d), FileOf("msdb", 25d), FileOf("tempdb", 25d), FileOf("Sales", totalMb - counted)]
            : [FileOf("master", 25d), FileOf("model", 25d), FileOf("msdb", 25d), FileOf("Sales", totalMb - counted)];
        return SqlLimitsEngine.Evaluate(new SqlLimitsRequest(edition, 16, 1, true, coresNeeded, null, userDatabases, [], files, [])
        {
            SnapshotUserDatabaseCount = userDatabases,
            FilesFromOneRun = true,
        });
    }

    /* #10905: a Managed Instance of the given tier with master, model, msdb and tempdb at 25 MB each and userDatabasesWithFiles user
       databases, Db1 sized so the files the tier counts total totalMb and the rest at 1 MB each. userDatabases is the user database count,
       coresNeeded the CPU slice's need and instanceVcores the vCores server_properties records. As the reader gives it for a snapshot that
       lists every user database and files of one collection run, the snapshot's own count is userDatabases and the files are of one run. */
    private static SqlLimitsRequest InstanceRequest(
        string tier, double? coresNeeded, int? userDatabases, double totalMb, int userDatabasesWithFiles, int? instanceVcores = null)
    {
        var edition = new SqlServerEditionInfo(PerfCastPlatform.AzureSqlManagedInstance, null, tier, 8);
        static DatabaseFileSize FileOf(string database, double mb) => new(database, database + "_data", false, mb, null);
        var counted = (tier == "Business Critical" ? 100d : 75d) + (userDatabasesWithFiles - 1);
        var files = new System.Collections.Generic.List<DatabaseFileSize>
        {
            FileOf("master", 25d), FileOf("model", 25d), FileOf("msdb", 25d), FileOf("tempdb", 25d), FileOf("Db1", totalMb - counted),
        };
        for (var i = 2; i <= userDatabasesWithFiles; i++)
        {
            files.Add(FileOf("Db" + i.ToString(System.Globalization.CultureInfo.InvariantCulture), 1d));
        }

        return new SqlLimitsRequest(edition, 16, 1, true, coresNeeded, null, userDatabases, [], files, [])
        {
            InstanceVcores = instanceVcores,
            SnapshotUserDatabaseCount = userDatabases,
            FilesFromOneRun = true,
        };
    }

    /* A band row: the use kept, no verdict, the classic cap as its limit, its sentence the between-caps assumption's, and its summary no
       date with the use as today's. */
    private static void AssertBandRow(SqlLimitsResult result, SqlLimitFinding row, double used, double limit, string assumptionKey)
    {
        Assert.True(row.Unverified);
        Assert.False(row.Crossed);
        Assert.False(row.UseUnknown);
        Assert.Equal(used, row.Used);
        Assert.Equal(limit, row.Limit.Value);
        Assert.Equal(Assert.Single(result.Assumptions, a => a.Key == assumptionKey).Sentence, row.Sentence);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "managed_instance_next_gen_proven");
        var summary = Assert.Single(SqlLimitsSummaries.Map(result, 1, 1, true), s => s.Finding == row).Summary;
        Assert.Equal(PerfCastHeadroomState.NoDate, summary.Headroom.State);
        Assert.Equal(used, summary.TodayUse);
    }

    /* sys.server_resource_stats reports General Purpose for a Next-gen General Purpose instance too, so a General Purpose instance over a
       classic cap (80 vCores, 100 user databases, 16 TB) and within Next-gen's (128, 500, 32 TB) is no confident crossing, and both caps
       are named. Its use was measured, so its row is kept with no verdict (#10905). 100 user databases and a whole 16 TB are at the
       classic caps, not over them, so they prove nothing. */
    [Fact]
    public void AGeneralPurposeInstanceBetweenTheCaps_KeepsItsRowWithItsUseAndNoVerdict_AndNamesBothCaps()
    {
        var cores = EvaluateTier("General Purpose", 100, 1, MbPerTb);
        Assert.Equal(
            "At today's queries, CPU needs 100 vCores, more than the 80 Azure SQL Managed Instance General Purpose allows on scale-up and within the 128 Azure SQL Managed Instance Next-gen General Purpose allows. " + NextGenNotRecorded,
            Assert.Single(cores.Assumptions, a => a.Key == "managed_instance_cores_between_caps").Sentence);
        AssertBandRow(cores, Assert.Single(cores.Findings, f => f.Kind == SqlLimitKind.EditionCores), 100, 80, "managed_instance_cores_between_caps");

        var databases = SqlLimitsEngine.Evaluate(InstanceRequest("General Purpose", null, 100, MbPerTb, 100));
        Assert.Equal(
            "The instance has 100 user databases, at or over the 100 Azure SQL Managed Instance General Purpose allows and under the 500 Azure SQL Managed Instance Next-gen General Purpose allows. System databases and tempdb are not counted. " + NextGenNotRecorded,
            Assert.Single(databases.Assumptions, a => a.Key == "managed_instance_databases_between_caps").Sentence);
        AssertBandRow(databases, Assert.Single(databases.Findings, f => f.Kind == SqlLimitKind.DatabasesPerInstance), 100, 100, "managed_instance_databases_between_caps");

        var storage = EvaluateTier("General Purpose", null, 1, 16 * MbPerTb);
        Assert.Equal(
            "The data and log files of the 4 databases with collected sizes total 16,777,216 MB, at or over the 16,777,216 MB Azure SQL Managed Instance General Purpose allows on scale-up and under the 33,554,432 MB Azure SQL Managed Instance Next-gen General Purpose allows. " + NextGenNotRecorded,
            Assert.Single(storage.Assumptions, a => a.Key == "managed_instance_storage_between_caps").Sentence);
        AssertBandRow(storage, Assert.Single(storage.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance"), 16 * MbPerTb, 16 * MbPerTb, "managed_instance_storage_between_caps");
    }

    /* #10905: a classic General Purpose instance cannot hold more than 100 user databases or 16 TB, so a full count of 150 and a whole 20 TB
       prove the Next-gen option, and every limit is judged against the Next-gen row with a verdict. */
    [Fact]
    public void AGeneralPurposeInstanceWhoseReadingsProveNextGen_IsJudgedAgainstNextGensCaps()
    {
        var result = SqlLimitsEngine.Evaluate(InstanceRequest("General Purpose", 20, 150, 20 * MbPerTb, 150));
        Assert.Equal("Next-gen General Purpose", result.EditionRow?.Edition);
        Assert.Equal(
            "The instance has 150 user databases, more than the 100 Azure SQL Managed Instance General Purpose allows, and the data and log files of every database the tier counts total 20,971,520 MB, more than the 16,777,216 MB Azure SQL Managed Instance General Purpose allows on scale-up, so this instance uses the Next-gen General Purpose option, and its limits are the ones Azure SQL Managed Instance Next-gen General Purpose allows.",
            Assert.Single(result.Assumptions, a => a.Key == "managed_instance_next_gen_proven").Sentence);
        Assert.DoesNotContain(result.Assumptions, a => a.Key.EndsWith("_between_caps", StringComparison.Ordinal));

        var storage = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance");
        Assert.Equal(20 * MbPerTb, storage.Used);
        Assert.Equal(32 * MbPerTb, storage.Limit.Value);
        Assert.False(storage.Crossed);
        Assert.False(storage.Unverified);

        var databases = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabasesPerInstance);
        Assert.Equal(150d, databases.Used);
        Assert.Equal(500d, databases.Limit.Value);
        Assert.False(databases.Crossed);
        Assert.False(databases.Unverified);

        Assert.Equal(128d, Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.EditionCores).Limit.Value);
        Assert.All(
            SqlLimitsSummaries.Map(result, 1, 1, true).Where(s => s.Finding.Kind is SqlLimitKind.EditionCores or SqlLimitKind.DatabasesPerInstance
                || s.Finding is { Kind: SqlLimitKind.DatabaseSize, Subject: "instance" }),
            s => Assert.Equal(PerfCastHeadroomState.NotReached, s.Summary.Headroom.State));
    }

    /* #10905: 96 recorded vCores are more than a classic General Purpose instance has, so a need of 100 is not reached against Next-gen's
       128 and a need of 130 crosses it. 80 recorded vCores prove nothing, and the need of 100 stays in the band. */
    [Fact]
    public void AGeneralPurposeInstanceWithMoreRecordedVcoresThanTheClassicCap_IsJudgedAgainstNextGensVcores()
    {
        var within = SqlLimitsEngine.Evaluate(InstanceRequest("General Purpose", 100, 1, MbPerTb, 1, instanceVcores: 96));
        Assert.Equal(
            "The instance records 96 vCores, more than the 80 Azure SQL Managed Instance General Purpose allows, so this instance uses the Next-gen General Purpose option, and its limits are the ones Azure SQL Managed Instance Next-gen General Purpose allows.",
            Assert.Single(within.Assumptions, a => a.Key == "managed_instance_next_gen_proven").Sentence);
        var withinCores = Assert.Single(within.Findings, f => f.Kind == SqlLimitKind.EditionCores);
        Assert.False(withinCores.Crossed);
        Assert.False(withinCores.Unverified);
        Assert.Equal(128d, withinCores.Limit.Value);
        Assert.Equal("At today's queries, CPU needs 100 vCores, within the 128 that is the most this tier allows on scale-up.", withinCores.Sentence);
        Assert.DoesNotContain(within.Assumptions, a => a.Key == "managed_instance_cores_between_caps");

        var over = Assert.Single(SqlLimitsEngine.Evaluate(InstanceRequest("General Purpose", 130, 1, MbPerTb, 1, instanceVcores: 96)).Findings,
            f => f.Kind == SqlLimitKind.EditionCores);
        Assert.True(over.Crossed);
        Assert.Equal(128d, over.Limit.Value);
        Assert.Equal("At today's queries, CPU needs 130 vCores, more than the 128 that is the most this tier allows on scale-up.", over.Sentence);

        var atCap = SqlLimitsEngine.Evaluate(InstanceRequest("General Purpose", 100, 1, MbPerTb, 1, instanceVcores: 80));
        AssertBandRow(atCap, Assert.Single(atCap.Findings, f => f.Kind == SqlLimitKind.EditionCores), 100, 80, "managed_instance_cores_between_caps");
    }

    /* #10905: a floor of the storage over 16 TB (a user database with no collected size) and a lower-bound count of 150 prove nothing, so
       the storage stays in the band with its row and no verdict. */
    [Fact]
    public void AStorageFloorOrALowerBoundCountOverTheClassicCaps_ProvesNothing_AndStaysInTheBand()
    {
        var floor = SqlLimitsEngine.Evaluate(InstanceRequest("General Purpose", null, 2, 20 * MbPerTb, 1));
        Assert.Equal("General Purpose", floor.EditionRow?.Edition);
        AssertBandRow(floor, Assert.Single(floor.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance"), 20 * MbPerTb, 16 * MbPerTb, "managed_instance_storage_between_caps");
        // A floor's row says the instance's storage is at least the sum.
        Assert.Equal(
            "The instance's storage is at least 20,971,520 MB, the data and log files of the 4 databases with collected sizes, at or over the 16,777,216 MB Azure SQL Managed Instance General Purpose allows on scale-up and under the 33,554,432 MB Azure SQL Managed Instance Next-gen General Purpose allows. " + NextGenNotRecorded,
            Assert.Single(floor.Assumptions, a => a.Key == "managed_instance_storage_between_caps").Sentence);

        var lowerBound = SqlLimitsEngine.Evaluate(InstanceRequest("General Purpose", null, 150, 20 * MbPerTb, 150) with { DatabaseCountIsLowerBound = true });
        Assert.Equal("General Purpose", lowerBound.EditionRow?.Edition);
        Assert.Contains(lowerBound.Assumptions, a => a.Key == "databases_count_lower_bound");
        Assert.DoesNotContain(lowerBound.Findings, f => f.Kind == SqlLimitKind.DatabasesPerInstance);
        AssertBandRow(lowerBound, Assert.Single(lowerBound.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance"), 20 * MbPerTb, 16 * MbPerTb, "managed_instance_storage_between_caps");
    }

    [Fact]
    public void AGeneralPurposeInstanceOverBothCaps_IsACrossing_ThatNamesNextGensCapToo()
    {
        var cores = Assert.Single(EvaluateTier("General Purpose", 129, 1, MbPerTb).Findings, f => f.Kind == SqlLimitKind.EditionCores);
        Assert.True(cores.Crossed);
        Assert.Equal(80d, cores.Limit.Value);
        Assert.Equal(
            "At today's queries, CPU needs 129 vCores, more than the 80 that is the most this tier allows on scale-up. It is more than the 128 Azure SQL Managed Instance Next-gen General Purpose allows too.",
            cores.Sentence);

        // A full count of 500 is a proof of Next-gen (#10905), so it is a crossing of Next-gen's own 500.
        var databases = Assert.Single(EvaluateTier("General Purpose", null, 500, MbPerTb).Findings, f => f.Kind == SqlLimitKind.DatabasesPerInstance);
        Assert.True(databases.Crossed);
        Assert.Equal(500d, databases.Limit.Value);
        Assert.Equal("The instance has 500 user databases of the 500 Azure SQL Managed Instance Next-gen General Purpose allows. System databases and tempdb are not counted.", databases.Sentence);

        // A floor of 32 TB proves nothing but still reaches both caps. A whole 32 TB is a proof and a crossing of Next-gen's own 32 TB.
        var floor = Assert.Single(SqlLimitsEngine.Evaluate(InstanceRequest("General Purpose", null, 2, 32 * MbPerTb, 1)).Findings,
            f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance");
        Assert.True(floor.Crossed);
        Assert.Equal(16 * MbPerTb, floor.Limit.Value);
        Assert.EndsWith(" It is at or over the 33,554,432 MB Azure SQL Managed Instance Next-gen General Purpose allows too.", floor.Sentence, StringComparison.Ordinal);
        var whole = Assert.Single(EvaluateTier("General Purpose", null, 1, 32 * MbPerTb).Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance");
        Assert.True(whole.Crossed);
        Assert.Equal(32 * MbPerTb, whole.Limit.Value);
    }

    /* #10905: each proof is strict over the classic cap. 81 recorded vCores, 101 user databases in the newest snapshot and a whole sum
       1 MB over 16 TB plus its files' rounding (4 files the tier counts, 0.005 MB each) prove Next-gen. 80, 100 and exactly 16 TB do not. */
    [Fact]
    public void EachProof_HoldsJustOverTheClassicCap_AndNotAtIt()
    {
        static string? Edition(SqlLimitsRequest request) => SqlLimitsEngine.Evaluate(request).EditionRow?.Edition;

        Assert.Equal("Next-gen General Purpose", Edition(InstanceRequest("General Purpose", null, 1, MbPerTb, 1, instanceVcores: 81)));
        Assert.Equal("General Purpose", Edition(InstanceRequest("General Purpose", null, 1, MbPerTb, 1, instanceVcores: 80)));

        Assert.Equal("Next-gen General Purpose", Edition(InstanceRequest("General Purpose", null, 101, MbPerTb, 101)));
        Assert.Equal("General Purpose", Edition(InstanceRequest("General Purpose", null, 100, MbPerTb, 100)));

        Assert.Equal("Next-gen General Purpose", Edition(InstanceRequest("General Purpose", null, 1, (16 * MbPerTb) + 0.02 + 1, 1)));
        Assert.Equal("General Purpose", Edition(InstanceRequest("General Purpose", null, 1, 16 * MbPerTb, 1)));
    }

    /* #10905: the store keeps file sizes to 0.01 MB, so a whole sum of 4 files over 16 TB by 1/64 MB is within their rounding (0.02 MB)
       and can be a sum at the cap. It proves nothing, and the storage keeps its band row. 1/64 MB is exact in binary and at 6 places. */
    [Fact]
    public void AWholeSumOverTheClassicCapByNoMoreThanItsFilesRounding_ProvesNothing()
    {
        var result = SqlLimitsEngine.Evaluate(InstanceRequest("General Purpose", null, 1, (16 * MbPerTb) + (1d / 64), 1));
        Assert.Equal("General Purpose", result.EditionRow?.Edition);
        AssertBandRow(result, Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance"),
            (16 * MbPerTb) + (1d / 64), 16 * MbPerTb, "managed_instance_storage_between_caps");
    }

    /* #10905: each database's newest rows can be days apart, so a whole sum of files from more than one collection run is not a size the
       instance held at once. Over 16 TB it proves nothing and keeps its band row. The same files from one run prove Next-gen. */
    [Fact]
    public void AWholeSumOverTheClassicCap_ProvesNextGenOnlyFromOneCollectionRun()
    {
        var acrossRuns = SqlLimitsEngine.Evaluate(InstanceRequest("General Purpose", null, 1, 20 * MbPerTb, 1) with { FilesFromOneRun = false });
        Assert.Equal("General Purpose", acrossRuns.EditionRow?.Edition);
        AssertBandRow(acrossRuns, Assert.Single(acrossRuns.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance"),
            20 * MbPerTb, 16 * MbPerTb, "managed_instance_storage_between_caps");

        var oneRun = SqlLimitsEngine.Evaluate(InstanceRequest("General Purpose", null, 1, 20 * MbPerTb, 1));
        Assert.Equal("Next-gen General Purpose", oneRun.EditionRow?.Edition);
        Assert.Equal(
            "The data and log files of every database the tier counts total 20,971,520 MB, more than the 16,777,216 MB Azure SQL Managed Instance General Purpose allows on scale-up, so this instance uses the Next-gen General Purpose option, and its limits are the ones Azure SQL Managed Instance Next-gen General Purpose allows.",
            Assert.Single(oneRun.Assumptions, a => a.Key == "managed_instance_next_gen_proven").Sentence);
    }

    /* #10905: Business Critical has no Next-gen row, so readings over General Purpose's caps never promote it. */
    [Fact]
    public void ABusinessCriticalInstance_IsNeverProvenNextGen()
    {
        var result = SqlLimitsEngine.Evaluate(InstanceRequest("Business Critical", null, 150, 8 * MbPerTb, 150, instanceVcores: 96));
        Assert.Equal("Business Critical", result.EditionRow?.Edition);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "managed_instance_next_gen_proven");
    }

    /* #10905: 150 user databases in the snapshot prove Next-gen while the storage is a floor (149 with files). The instance is promoted once,
       by the count alone, and the floor under Next-gen's 32 TB is stated as a floor of the instance's storage. */
    [Fact]
    public void AStorageFloorBesideARealProof_PromotesOnce()
    {
        var result = SqlLimitsEngine.Evaluate(InstanceRequest("General Purpose", null, 150, 20 * MbPerTb, 149));
        Assert.Equal("Next-gen General Purpose", result.EditionRow?.Edition);
        Assert.Equal(
            "The instance has 150 user databases, more than the 100 Azure SQL Managed Instance General Purpose allows, so this instance uses the Next-gen General Purpose option, and its limits are the ones Azure SQL Managed Instance Next-gen General Purpose allows.",
            Assert.Single(result.Assumptions, a => a.Key == "managed_instance_next_gen_proven").Sentence);
        Assert.Contains(result.Assumptions, a => a.Key == "instance_storage_partial");
        Assert.DoesNotContain(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance");
        Assert.DoesNotContain(result.Assumptions, a => a.Key.EndsWith("_between_caps", StringComparison.Ordinal));
    }

    [Fact]
    public void AGeneralPurposeInstanceUnderTheClassicCaps_IsUnchanged()
    {
        var result = EvaluateTier("General Purpose", 80, 99, 16 * MbPerTb - 1);
        Assert.False(Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.EditionCores).Crossed);
        Assert.False(Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabasesPerInstance).Crossed);
        Assert.DoesNotContain(result.Assumptions, a => a.Key.EndsWith("_between_caps", StringComparison.Ordinal));
        Assert.DoesNotContain(result.Findings, f => f.Sentence.Contains("Next-gen", StringComparison.Ordinal));
    }

    /* Business Critical allows 16 TB of instance storage in the regions that offer it and 5.5 TB in the others, and the store does not
       record the region: a size between the two is never stated as not reached, its row is kept with its size and no verdict (#10905),
       and the scale-up assumption names both. */
    [Fact]
    public void ABusinessCriticalInstanceBetweenItsRegionalStorageCaps_KeepsItsRowWithNoVerdict()
    {
        var between = EvaluateTier("Business Critical", null, 1, 8 * MbPerTb);
        AssertBandRow(between, Assert.Single(between.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance"), 8 * MbPerTb, 16 * MbPerTb, "managed_instance_storage_between_caps");
        Assert.Equal(
            "The data and log files of the 5 databases with collected sizes total 8,388,608 MB, at or over the 5,767,168 MB Azure SQL Managed Instance Business Critical allows in the regions without 16 TB and under the 16,777,216 MB it allows on scale-up in the regions that offer it. The store does not record the instance's region, so no crossing is claimed.",
            Assert.Single(between.Assumptions, a => a.Key == "managed_instance_storage_between_caps").Sentence);
        Assert.Equal(
            "The vCore and instance storage limits are the most Azure SQL Managed Instance Business Critical allows on scale-up (16 TB of instance storage in the regions that offer it, 5.5 TB in the others), not the vCores and reserved storage this instance has today. The store does not record the instance's region.",
            Assert.Single(between.Assumptions, a => a.Key == "managed_instance_tier_scale_up").Sentence);

        var under = Assert.Single(EvaluateTier("Business Critical", null, 1, 5 * MbPerTb).Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance");
        Assert.False(under.Crossed);
        var over = Assert.Single(EvaluateTier("Business Critical", null, 1, 16 * MbPerTb).Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance");
        Assert.True(over.Crossed);
    }

    /* Business Critical counts tempdb in the instance storage, so with no tempdb file rows the sum is a floor: under the cap it is never
       stated as not reached. General Purpose does not count tempdb, so the same files are a whole sum there. */
    [Fact]
    public void AManagedInstanceMissingASystemDatabaseItsTierCounts_StatesItsStorageAsAFloor()
    {
        var noTempdb = EvaluateTier("Business Critical", null, 1, MbPerTb, tempdbRows: false);
        Assert.DoesNotContain(noTempdb.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance");
        Assert.Equal(
            "The data and log files of the 4 databases with collected sizes total 1,048,576 MB, but no file sizes were collected for tempdb, so 1,048,576 MB is a floor of the instance's storage and it is not compared with the 16,777,216 MB Azure SQL Managed Instance Business Critical allows on scale-up.",
            Assert.Single(noTempdb.Assumptions, a => a.Key == "instance_storage_partial").Sentence);

        var generalPurpose = EvaluateTier("General Purpose", null, 1, MbPerTb, tempdbRows: false);
        Assert.False(Assert.Single(generalPurpose.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance").Crossed);
        Assert.DoesNotContain(generalPurpose.Assumptions, a => a.Key == "instance_storage_partial");
    }

    /* With no user database count the store cannot say whether every user database's size was collected, so the sentence says the
       coverage could not be checked rather than that some sizes were not collected. */
    [Fact]
    public void AManagedInstanceWithNoUserDatabaseCount_SaysItsStorageCoverageCouldNotBeChecked()
    {
        var result = EvaluateTier("General Purpose", null, null, MbPerTb);
        Assert.DoesNotContain(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "instance");
        Assert.Equal(
            "The data and log files of the 4 databases with collected sizes total 1,048,576 MB, but the store holds no full count of the instance's user databases, so whether every user database's size was collected could not be checked, and 1,048,576 MB is not compared with the 16,777,216 MB Azure SQL Managed Instance General Purpose allows on scale-up.",
            Assert.Single(result.Assumptions, a => a.Key == "instance_storage_partial").Sentence);
    }
}
