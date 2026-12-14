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
using PerformanceMonitor.Analysis.PerfCast;
using Xunit;

namespace Darling.Tests;

/// <summary>Behaviour of PerfCast's SQL Server limits and edition and platform limits on seeded rows (#10526).</summary>
public sealed class PerfCastSqlLimitsEngineTests
{
    private static readonly DateTime T0 = new(2026, 11, 30, 0, 0, 0, DateTimeKind.Utc);

    private static SqlLimitsRequest Request(
        SqlServerEditionInfo edition,
        int? cpuCount = null,
        double multiplier = 1,
        bool checkPassed = true,
        double? coresNeeded = null,
        double? memoryMb = null,
        int? databases = null,
        IReadOnlyList<WorkerThreadSample>? workers = null,
        IReadOnlyList<DatabaseFileSize>? files = null,
        IReadOnlyList<IdentityCapacityLink>? identity = null,
        int? sockets = null,
        int? coresPerSocket = null,
        string? virtualMachineType = null) =>
        new(edition, cpuCount, multiplier, checkPassed, coresNeeded, memoryMb, databases,
            workers ?? [], files ?? [], identity ?? [], sockets, coresPerSocket, virtualMachineType);

    private const double Gb = 1024d;
    private const double Tb = 1024d * 1024d;

    private static SqlServerEditionInfo Box(int major, string edition) => new(PerfCastPlatform.SqlServer, major, edition);

    private static SqlServerEditionInfo AzureDb(string tier, string? objective, string? database = null) =>
        new(PerfCastPlatform.AzureSqlDatabase, null, tier, 5, objective, database);

    [Fact]
    public void EditionWhoseCoreCapIsUnderTheProjectedNeedIsStatedPlainly()
    {
        var result = SqlLimitsEngine.Evaluate(Request(
            Box(16, "Standard Edition (64-bit)"), cpuCount: 16, multiplier: 1.6, coresNeeded: 29.2, sockets: 2, coresPerSocket: 8));

        var cores = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.EditionCores);
        Assert.True(cores.Crossed);
        Assert.Equal(30, cores.Used);
        Assert.Equal(24, cores.Limit.Value);
        Assert.Equal("At 1.6x queries, CPU needs 30 cores, and this edition can use 24.", cores.Sentence);
    }

    [Fact]
    public void TheSameNeedFitsSqlServer2025StandardsHigherCoreCap()
    {
        var result = SqlLimitsEngine.Evaluate(Request(
            Box(17, "Standard Edition (64-bit)"), cpuCount: 16, multiplier: 1.6, coresNeeded: 29.2));

        var cores = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.EditionCores);
        Assert.False(cores.Crossed);
        Assert.Equal(32, cores.Limit.Value);
        Assert.Equal("At 1.6x queries, CPU needs 30 logical CPUs, within the 32 this edition can use.", cores.Sentence);
    }

    [Fact]
    public void AServerWithMoreCoresThanItsEditionCanUseIsAlreadyCrossed()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(15, "Standard Edition (64-bit)"), cpuCount: 32, sockets: 2, coresPerSocket: 16));

        var today = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.EditionCores);
        Assert.True(today.Crossed);
        Assert.Equal(32, today.Used);
        Assert.Equal("This server has 32 cores, and this edition can use 24.", today.Sentence);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "edition_cores_today_host_type_unknown");
    }

    [Fact]
    public void EnterpriseAndDeveloperHaveNoEditionCoreLimit()
    {
        foreach (var edition in new[] { "Enterprise Edition: Core-based Licensing (64-bit)", "Developer Edition (64-bit)" })
        {
            var result = SqlLimitsEngine.Evaluate(Request(Box(16, edition), cpuCount: 64, multiplier: 2, coresNeeded: 120));

            Assert.DoesNotContain(result.Findings, f => f.Kind == SqlLimitKind.EditionCores);
            Assert.Contains(result.Assumptions, a => a.Key == "edition_cores_os_maximum");
            Assert.Equal("Enterprise", result.EditionRow!.Edition);
        }
    }

    [Fact]
    public void AReferenceRowIsReadBackWithItsSourceAndCheckedDate()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 1.6, coresNeeded: 29.2));

        var row = result.EditionRow!;
        var cores = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.EditionCores);
        Assert.Equal(row.SourceUrl, cores.SourceUrl);
        Assert.Equal(row.CheckedOn, cores.CheckedOn);
        Assert.StartsWith("https://learn.microsoft.com/", cores.SourceUrl);
        Assert.Equal(new DateOnly(2026, 12, 6), cores.CheckedOn);

        Assert.All(PlatformLimitReference.Rows, r =>
        {
            Assert.StartsWith("https://learn.microsoft.com/", r.SourceUrl);
            Assert.NotEqual(default(DateOnly), r.CheckedOn);
        });
        Assert.All(PlatformLimitReference.EngineCaps, c =>
        {
            Assert.StartsWith("https://learn.microsoft.com/", c.SourceUrl);
            Assert.NotEqual(default(DateOnly), c.CheckedOn);
        });
    }

    [Fact]
    public void AnEditionTheTableDoesNotHoldGetsNoGuessedLimit()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(12, "Standard Edition (64-bit)"), cpuCount: 64, coresNeeded: 80));

        Assert.Null(result.EditionRow);
        Assert.DoesNotContain(result.Findings, f => f.Kind == SqlLimitKind.EditionCores);
        Assert.Contains(result.Assumptions, a => a.Key == "edition_not_in_reference");
    }

    [Fact]
    public void WorkerThreadsScaleWithTheMultiplierWhereTheCheckPassesAndStayLabeledUntested()
    {
        var workers = new[]
        {
            new WorkerThreadSample(T0, 300, 704),
            new WorkerThreadSample(T0.AddHours(1), 480, 704),
        };

        var passed = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 1.6, workers: workers));
        var scaled = Assert.Single(passed.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.Equal(768, scaled.Used, 6);
        Assert.Equal(704, scaled.Limit.Value);
        Assert.True(scaled.Crossed);
        Assert.True(scaled.Untested);
        Assert.Contains("(untested)", scaled.Sentence);
        Assert.Contains(passed.Assumptions, a => a.Key == "worker_threads_untested");

        var failed = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 1.6, checkPassed: false, workers: workers));
        var today = Assert.Single(failed.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.Equal(480, today.Used);
        Assert.False(today.Crossed);
        Assert.True(today.Untested);
        Assert.Contains(failed.Assumptions, a => a.Key == "worker_threads_multiplier_not_applied");
    }

    [Fact]
    public void FileSizesAreJudgedAgainstTheirOwnMaxSizeOrTheEngineCap()
    {
        var files = new[]
        {
            new DatabaseFileSize("db1", "db1_log", IsLog: true, SizeMb: 2 * Tb, MaxSizeMb: -1),
            new DatabaseFileSize("db1", "db1_data", IsLog: false, SizeMb: 9_000, MaxSizeMb: 10_000),
            new DatabaseFileSize("db1", "db1_data2", IsLog: false, SizeMb: 3 * Tb, MaxSizeMb: null),
        };

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Enterprise Edition: Core-based Licensing (64-bit)"), files: files));
        var byFile = result.Findings.Where(f => f.Kind == SqlLimitKind.FileSize).ToDictionary(f => f.Subject);

        var log = byFile["db1 db1_log"];
        Assert.Equal(2 * Tb, log.Limit.Value);
        Assert.True(log.Crossed);
        Assert.NotNull(log.SourceUrl);

        var capped = byFile["db1 db1_data"];
        Assert.Equal(10_000, capped.Limit.Value);
        Assert.False(capped.Crossed);
        Assert.Null(capped.SourceUrl);

        var unlimited = byFile["db1 db1_data2"];
        Assert.Equal(16 * Tb, unlimited.Limit.Value);
        Assert.False(unlimited.Crossed);
    }

    [Fact]
    public void ExpressDatabaseSizeCapCountsDataFilesOnly()
    {
        var files = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 6_000, MaxSizeMb: null),
            new DatabaseFileSize("app", "app_data2", IsLog: false, SizeMb: 4_500, MaxSizeMb: null),
            new DatabaseFileSize("app", "app_log", IsLog: true, SizeMb: 20_000, MaxSizeMb: null),
        };

        var old = SqlLimitsEngine.Evaluate(Request(Box(16, "Express Edition (64-bit)"), files: files));
        var db = Assert.Single(old.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.Equal(10_500, db.Used);
        Assert.Equal(10 * 1024, db.Limit.Value);
        Assert.True(db.Crossed);

        var newer = SqlLimitsEngine.Evaluate(Request(Box(17, "Express Edition (64-bit)"), files: files));
        Assert.False(Assert.Single(newer.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Crossed);
    }

    [Fact]
    public void ManagedInstanceGetsOnePlainAssumptionAndNoTierFinding()
    {
        var mi = new SqlServerEditionInfo(PerfCastPlatform.AzureSqlManagedInstance, null, null, 8);
        var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 20 * Tb, MaxSizeMb: null) };
        var result = SqlLimitsEngine.Evaluate(Request(mi, cpuCount: 128, multiplier: 2, coresNeeded: 96, memoryMb: 900_000, databases: 600, files: files));

        Assert.Null(result.EditionRow);
        var assumption = Assert.Single(result.Assumptions, a => a.Key == "managed_instance_tier_not_recorded");
        Assert.Equal("The limits of this Azure SQL Managed Instance's service tier are not checked yet, because the store does not record its tier.", assumption.Sentence);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "edition_not_in_reference");
        Assert.DoesNotContain(result.Findings, f => f.Kind is SqlLimitKind.DatabaseSize or SqlLimitKind.EditionCores
            or SqlLimitKind.EditionSockets or SqlLimitKind.EditionMemory or SqlLimitKind.DatabasesPerInstance);
    }

    [Fact]
    public void FileSizeUnderTheEngineCapRoundsAsTheStorageSectionDoes()
    {
        // #11073: a size far under its cap rounds to the whole MB, as the storage section prints the same file, never floored.
        var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 487_974.6, MaxSizeMb: null) };
        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Enterprise Edition (64-bit)"), files: files));

        var file = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.FileSize);
        Assert.Equal("The data file app_data in app is 487,975 MB of the engine's 16 TB data file cap.", file.Sentence);
        Assert.Equal("487,975 MB", StorageHeadroomProjection.Mb(487_974.6m));
    }

    [Fact]
    public void EnterpriseServerCalLicensingCanUseTwentyCores()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Enterprise Edition (64-bit)"), cpuCount: 32, coresNeeded: 18, sockets: 2, coresPerSocket: 16));

        Assert.Equal(PlatformLimitReference.ServerCal, result.EditionRow!.Edition);
        Assert.Equal("https://learn.microsoft.com/en-us/sql/sql-server/compute-capacity-limits-by-edition-of-sql-server", result.EditionRow.SourceUrl);
        var today = Assert.Single(result.Findings, f => f.Subject == "cores today");
        Assert.True(today.Crossed);
        Assert.Equal(20, today.Limit.Value);
        Assert.Equal("This server has 32 cores, and this edition can use 20.", today.Sentence);
        var needed = Assert.Single(result.Findings, f => f.Subject == "cores needed");
        Assert.False(needed.Crossed);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "edition_cores_os_maximum");
    }

    [Fact]
    public void AzureSqlDatabaseRowIsPickedByServiceObjective()
    {
        var gen5 = SqlLimitsEngine.Evaluate(Request(AzureDb("Hyperscale", "HS_Gen5_8"), coresNeeded: 100));
        Assert.Equal("HS_Gen5_", gen5.EditionRow!.ServiceObjectivePrefix);
        var gen5Cores = Assert.Single(gen5.Findings, f => f.Kind == SqlLimitKind.EditionCores);
        Assert.Equal(80, gen5Cores.Limit.Value);
        Assert.True(gen5Cores.Crossed);
        Assert.Equal("At today's queries, CPU needs 100 vCores, more than the 80 that is the most this tier allows on scale-up.", gen5Cores.Sentence);
        Assert.DoesNotContain(gen5.Assumptions, a => a.Key == "service_objective_not_in_reference");

        var premium = SqlLimitsEngine.Evaluate(Request(AzureDb("Hyperscale", "HS_PRMS_128"), coresNeeded: 100));
        Assert.Equal("HS_PRMS_", premium.EditionRow!.ServiceObjectivePrefix);
        var premiumCores = Assert.Single(premium.Findings, f => f.Kind == SqlLimitKind.EditionCores);
        Assert.Equal(192, premiumCores.Limit.Value);
        Assert.False(premiumCores.Crossed);
        Assert.DoesNotContain(premium.Assumptions, a => a.Key == "service_objective_not_in_reference");
    }

    [Fact]
    public void AnUnknownOrMissingServiceObjectiveGetsNoTierLimitAndSaysSo()
    {
        // 60 vCores fit both M-series and Fsv2, and the tier's DC-series row allows 40: borrowing it would claim a false crossing.
        foreach (var (tier, objective) in new[] { ("Business Critical", "BC_M_128"), ("General Purpose", "GP_Fsv2_72") })
        {
            var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 3.5 * Tb, MaxSizeMb: null) };
            var result = SqlLimitsEngine.Evaluate(Request(AzureDb(tier, objective, "app"), coresNeeded: 60, files: files));

            Assert.Null(result.EditionRow);
            Assert.DoesNotContain(result.Findings, f => f.Kind is SqlLimitKind.EditionCores or SqlLimitKind.DatabaseSize);
            Assert.DoesNotContain(result.Assumptions, a => a.Key == "edition_not_in_reference");
            Assert.Equal(
                $"The reference table has no row for the service objective {objective} in the {tier} tier, so no tier limit is stated.",
                Assert.Single(result.Assumptions, a => a.Key == "service_objective_not_in_reference").Sentence);
        }

        var none = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", null), coresNeeded: 60));
        Assert.Null(none.EditionRow);
        Assert.DoesNotContain(none.Findings, f => f.Kind == SqlLimitKind.EditionCores);
        Assert.Equal(
            "The server properties name no service objective for this General Purpose database, so its hardware is not known and no tier limit is stated.",
            Assert.Single(none.Assumptions, a => a.Key == "service_objective_not_in_reference").Sentence);
    }

    [Fact]
    public void AzureSqlDatabaseSizeIsJudgedAndTheDatabasesCheckIsSkipped()
    {
        var files = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 3 * Tb, MaxSizeMb: null),
            new DatabaseFileSize("app", "app_data2", IsLog: false, SizeMb: 1.5 * Tb, MaxSizeMb: null),
            new DatabaseFileSize("app", "app_log", IsLog: true, SizeMb: 1 * Tb, MaxSizeMb: null),
        };

        var result = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", "GP_Gen5_40", "app"), databases: 40_000, files: files));

        var db = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.Equal(4.5 * Tb, db.Used);
        Assert.Equal(4 * Tb, db.Limit.Value);
        Assert.True(db.Crossed);
        Assert.Equal("The data files of app total 4,718,592 MB, and 4,194,304 MB is the most this tier, Azure SQL Database General Purpose standard-series (Gen5), allows on scale-up.", db.Sentence);
        Assert.DoesNotContain(result.Findings, f => f.Kind == SqlLimitKind.DatabasesPerInstance);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "database_size_other_databases");
    }

    [Fact]
    public void AzureSiblingDatabasesAreNotCheckedAgainstTheConnectedDatabasesTier()
    {
        // One files snapshot holds every database on the logical server, and the service objective is the connected database's.
        var files = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 100 * Gb, MaxSizeMb: null),
            new DatabaseFileSize("master", "data_0", IsLog: false, SizeMb: 1 * Gb, MaxSizeMb: null),
            new DatabaseFileSize("sibling", "sibling_data", IsLog: false, SizeMb: 5 * Tb, MaxSizeMb: null),
            new DatabaseFileSize("sibling", "sibling_log", IsLog: true, SizeMb: 10 * Gb, MaxSizeMb: null),
        };

        var known = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", "GP_Gen5_8", "app"), files: files));
        var own = Assert.Single(known.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.Equal("app", own.Subject);
        Assert.False(own.Crossed);
        var skipped = Assert.Single(known.Assumptions, a => a.Key == "database_size_other_databases");
        Assert.Equal("The service objective GP_Gen5_8 describes app only, so no database size is checked against the tier for master and sibling.", skipped.Sentence);

        // The server properties do not record which database the service objective describes: no database is checked against the tier.
        var unknown = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", "GP_Gen5_8"), files: files));
        Assert.DoesNotContain(unknown.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        var none = Assert.Single(unknown.Assumptions, a => a.Key == "database_size_other_databases");
        Assert.Equal("The server properties do not record which database the service objective GP_Gen5_8 describes, so no database size is checked against the tier for app, master and sibling.", none.Sentence);

        // No file has a max size of its own, and the engine's file caps are boxed SQL Server's, so no file size is checked.
        Assert.DoesNotContain(unknown.Findings, f => f.Kind == SqlLimitKind.FileSize);
        Assert.Contains(unknown.Assumptions, a => a.Key == "file_cap_not_applicable");
    }

    [Fact]
    public void AnAzureFileWithNoPositiveMaxSizeGetsNoBoxedFileCapAndKeepsItsDatabaseLimit()
    {
        // max_size_mb -1 (unlimited) on an Azure SQL Database: the 16 TB data file cap is boxed SQL Server's, so the file gets no file size
        // finding and no citation, while a file with its own max size and the database's tier size limit are still checked.
        var files = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 100 * Gb, MaxSizeMb: -1),
            new DatabaseFileSize("app", "app_capped", IsLog: false, SizeMb: 10 * Gb, MaxSizeMb: 20 * Gb),
        };

        var result = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", "GP_Gen5_8", "app"), files: files));

        var file = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.FileSize);
        Assert.Equal("app app_capped", file.Subject);
        Assert.Equal(20 * Gb, file.Limit.Value);
        Assert.Null(file.SourceUrl);
        Assert.DoesNotContain(result.Findings, f => f.Limit.Basis.Contains("TB data file cap", StringComparison.Ordinal));
        Assert.Equal("1 file has no max size of its own, and the engine's file size caps are SQL Server's, not this platform's, so no file size limit is checked for it. Its database's size limit still applies.",
            Assert.Single(result.Assumptions, a => a.Key == "file_cap_not_applicable").Sentence);
        Assert.Equal("app", Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Subject);

        // The same file on boxed SQL Server keeps the engine's 16 TB cap.
        var boxed = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), files: files));
        Assert.Equal("the engine's 16 TB data file cap", Assert.Single(boxed.Findings, f => f.Subject == "app app_data").Limit.Basis);
        Assert.DoesNotContain(boxed.Assumptions, a => a.Key == "file_cap_not_applicable");
    }

    [Fact]
    public void WithNoEditionRowTheDatabasesCheckUsesTheEngineCap()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(12, "Standard Edition (64-bit)"), databases: 32_767));

        var dbs = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabasesPerInstance);
        Assert.Equal(32_767, dbs.Limit.Value);
        Assert.True(dbs.Crossed);
        Assert.Equal("The instance has 32,767 databases of the 32,767 SQL Server allows.", dbs.Sentence);
        Assert.Equal("https://learn.microsoft.com/en-us/sql/sql-server/maximum-capacity-specifications-for-sql-server", dbs.SourceUrl);

        var under = SqlLimitsEngine.Evaluate(Request(Box(12, "Standard Edition (64-bit)"), databases: 32_766));
        Assert.False(Assert.Single(under.Findings, f => f.Kind == SqlLimitKind.DatabasesPerInstance).Crossed);
    }

    [Fact]
    public void AMultiplierJustUnderTheMaxNeverCrossesByRoundingAndAnExactOneDoes()
    {
        // 640 x 1.0999999999 is 703.999999936, under the 704 max. Rounded to 6 decimals it would read 704 and cross.
        WorkerThreadSample[] workers = [new WorkerThreadSample(T0, 640, 704, WorkQueueCount: 0)];

        var under = Assert.Single(SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 1.0999999999, workers: workers)).Findings,
            f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.False(under.Crossed);
        Assert.Equal(703.999999936, under.Used, 9);
        Assert.Equal("At 1.1x queries, the peak of 640 worker threads becomes 703 of the 704 max worker threads (untested).", under.Sentence);

        var exact = Assert.Single(SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 1.1, workers: workers)).Findings,
            f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.True(exact.Crossed);
        Assert.Equal(704d, exact.Used);
    }

    [Fact]
    public void ADatabaseCountThatIsALowerBoundGivesNoInstanceVerdict()
    {
        var request = Request(Box(12, "Standard Edition (64-bit)"), databases: 1) with { DatabaseCountIsLowerBound = true };

        var result = SqlLimitsEngine.Evaluate(request);

        Assert.DoesNotContain(result.Findings, f => f.Kind == SqlLimitKind.DatabasesPerInstance);
        Assert.Equal("At least 1 database is on the instance: the count is of the databases with collected file sizes, and the store holds no recent database states snapshot to count the offline and excluded ones, so the instance's databases are not compared with the 32,767 SQL Server allows.",
            Assert.Single(result.Assumptions, a => a.Key == "databases_count_lower_bound").Sentence);
    }

    [Fact]
    public void StandardOnEightSocketsOfFourCanUseSixteenCores()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 32, coresNeeded: 20, sockets: 8, coresPerSocket: 4));

        var sockets = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.EditionSockets);
        Assert.True(sockets.Crossed);
        Assert.Equal(8, sockets.Used);
        Assert.Equal(4, sockets.Limit.Value);
        Assert.Equal("This server presents 8 sockets of 4 cores, and SQL Server 2022 Standard can use 4 sockets, so it can use 16 cores.", sockets.Sentence);

        var today = Assert.Single(result.Findings, f => f.Subject == "cores today");
        Assert.Equal(16, today.Limit.Value);
        Assert.Equal("This server has 32 cores, and this edition can use 16.", today.Sentence);
        var needed = Assert.Single(result.Findings, f => f.Subject == "cores needed");
        Assert.True(needed.Crossed);
        Assert.Equal("At today's queries, CPU needs 20 cores, and this edition can use 16.", needed.Sentence);
    }

    [Fact]
    public void SocketsThatHoldTheCoreCapAddNoSocketFinding()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 32, sockets: 2, coresPerSocket: 16));

        Assert.DoesNotContain(result.Findings, f => f.Kind == SqlLimitKind.EditionSockets);
        Assert.Equal(24, Assert.Single(result.Findings, f => f.Subject == "cores today").Limit.Value);
    }

    [Fact]
    public void SocketsUnderTheEditionsSocketCapStillBindOnSmallSockets()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 8, coresNeeded: 18, sockets: 2, coresPerSocket: 4));

        var sockets = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.EditionSockets);
        Assert.False(sockets.Crossed);
        Assert.Equal("This server presents 2 sockets of 4 cores. SQL Server 2022 Standard can use 4 sockets, so at this socket size it can use 16 cores.", sockets.Sentence);
        Assert.True(Assert.Single(result.Findings, f => f.Subject == "cores needed").Crossed);
    }

    [Fact]
    public void FileAtExactlyTheEngineCapIsJudgedOnTheEngineCap()
    {
        var files = new[]
        {
            new DatabaseFileSize("db1", "db1_log", IsLog: true, SizeMb: 1 * Tb, MaxSizeMb: 2 * Tb),
            new DatabaseFileSize("db1", "db1_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: 16 * Tb),
        };

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Enterprise Edition: Core-based Licensing (64-bit)"), files: files));
        var byFile = result.Findings.Where(f => f.Kind == SqlLimitKind.FileSize).ToDictionary(f => f.Subject);

        Assert.Equal("the engine's 2 TB log file cap", byFile["db1 db1_log"].Limit.Basis);
        Assert.NotNull(byFile["db1 db1_log"].SourceUrl);
        Assert.Equal("the engine's 16 TB data file cap", byFile["db1 db1_data"].Limit.Basis);
        Assert.NotNull(byFile["db1 db1_data"].SourceUrl);
    }

    [Fact]
    public void AFixedFileWithNoUsedSpaceHasAnUnknownUseAndVerdictAndRanksAfterTheMeasuredFiles()
    {
        // max_size 0 in a database the used space probe could not enter: used_size_mb is NULL. A measured file 10% of the way to its
        // max size ranks before it, though the unmeasured file's allocated size is all of its cap.
        var files = new[]
        {
            new DatabaseFileSize("db1", "db1_fixed", IsLog: false, SizeMb: 100, MaxSizeMb: 0),
            new DatabaseFileSize("db2", "db2_data", IsLog: false, SizeMb: 100, MaxSizeMb: 1_000),
        };

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), files: files));

        var listed = result.Findings.Where(f => f.Kind == SqlLimitKind.FileSize).ToList();
        Assert.Equal(new[] { "db2 db2_data", "db1 db1_fixed" }, listed.Select(f => f.Subject).ToArray());
        var file = listed[1];
        Assert.True(file.UseUnknown);
        Assert.Equal(0d, file.Used);
        Assert.Equal(100, file.Limit.Value);
        Assert.False(file.Crossed);
        Assert.False(listed[0].UseUnknown);
        Assert.Equal("The data file db1_fixed in db1 cannot grow past 100 MB, because its growth is disabled. Its used space was not collected, so how near it is to that size is not known.", file.Sentence);
        Assert.Equal("The used space of 1 file whose growth is disabled was not collected, so its use and whether it reached its size are not known, and it is ranked after the measured files.",
            Assert.Single(result.Assumptions, a => a.Key == "file_used_not_collected").Sentence);

        // The summary gives no use and no verdict: NoData, never NotReached.
        var summary = Assert.Single(SqlLimitsSummaries.Map(result, 1d, 1d, growthHolds: true), s => s.Finding.Subject == "db1 db1_fixed");
        Assert.Equal(PerfCastHeadroomState.NoData, summary.Summary.Headroom.State);
        Assert.Null(summary.Summary.TodayUse);
        Assert.Null(summary.Summary.Headroom.ReachedAtMultiplier);
        Assert.Equal(PerfCastHeadroomState.NotReached, Assert.Single(SqlLimitsSummaries.Map(result, 1d, 1d, growthHolds: true), s => s.Finding.Subject == "db2 db2_data").Summary.Headroom.State);
    }

    [Fact]
    public void EveryCrossedFileAndTheTenNearestTheirCapAreListedAndTheRestCounted()
    {
        var files = new List<DatabaseFileSize>
        {
            new("full", "full_a", IsLog: false, SizeMb: 1_000, MaxSizeMb: 1_000),
            new("full", "full_b", IsLog: false, SizeMb: 1_200, MaxSizeMb: 1_000),
        };
        for (var i = 1; i <= 15; i++)
        {
            files.Add(new DatabaseFileSize("db", $"f{i:00}", IsLog: false, SizeMb: i * 50, MaxSizeMb: 1_000));
        }

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), files: files));
        var listed = result.Findings.Where(f => f.Kind == SqlLimitKind.FileSize).Select(f => f.Subject).ToHashSet();

        Assert.Equal(12, listed.Count);
        Assert.Contains("full full_a", listed);
        Assert.Contains("full full_b", listed);
        for (var i = 6; i <= 15; i++)
        {
            Assert.Contains($"db f{i:00}", listed);
        }

        var rest = Assert.Single(result.Assumptions, a => a.Key == "files_not_listed");
        Assert.Equal("5 more files are further from their caps and are not listed.", rest.Sentence);
    }

    [Fact]
    public void WorkerThreadsPairEachSampleWithItsOwnMaxWorkers()
    {
        // A downscale: the peak before it is judged against the max before it, never the smaller max after it.
        var workers = new[]
        {
            new WorkerThreadSample(T0, 720, 1_000, WorkQueueCount: 1),
            new WorkerThreadSample(T0.AddHours(1), 340, 512, WorkQueueCount: 1),
            new WorkerThreadSample(T0.AddHours(2), 50, 0, WorkQueueCount: 9),
        };

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), workers: workers));

        var finding = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.False(finding.Crossed);
        Assert.Equal(720, finding.Used);
        Assert.Equal(1_000, finding.Limit.Value);
        Assert.Equal("Worker threads peaked at 720 of the 1,000 max worker threads (untested).", finding.Sentence);
    }

    [Fact]
    public void WorkerThreadsAtTheMaxCrossOnlyWhenATaskWaitedForAWorker()
    {
        var idle = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"),
            workers: [new WorkerThreadSample(T0, 800, 704, WorkQueueCount: 0)]));
        var idleFinding = Assert.Single(idle.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.False(idleFinding.Crossed);
        Assert.Equal(800, idleFinding.Used);
        var noQueue = Assert.Single(idle.Assumptions, a => a.Key == "worker_threads_no_queue");
        Assert.Equal("No sample at the max worker threads today had a task waiting for a worker, so no crossing is claimed. The worker count includes idle pooled workers and the workers of system tasks, which the max leaves out.", noQueue.Sentence);

        var starved = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"),
            workers: [new WorkerThreadSample(T0, 800, 704, WorkQueueCount: 0), new WorkerThreadSample(T0.AddHours(1), 704, 704, WorkQueueCount: 3)]));
        var starvedFinding = Assert.Single(starved.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.True(starvedFinding.Crossed);
        Assert.Equal(704, starvedFinding.Used);
        Assert.DoesNotContain(starved.Assumptions, a => a.Key == "worker_threads_no_queue");
        Assert.Equal("Worker threads reached 704 of the 704 max worker threads in a sample with a task waiting for a worker (untested). The highest sample in the window, 800 of 704, had no task waiting for a worker.", starvedFinding.Sentence);

        var zeroMax = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"),
            workers: [new WorkerThreadSample(T0, 10, 0, WorkQueueCount: 5)]));
        Assert.DoesNotContain(zeroMax.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
    }

    [Fact]
    public void WorkerThreadsAtTheMaxWithNoCollectedQueueAreNotStatedAsNoTaskWaiting()
    {
        var unread = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"),
            workers: [new WorkerThreadSample(T0, 800, 704, WorkQueueCount: null), new WorkerThreadSample(T0.AddHours(1), 300, 704, WorkQueueCount: 0)]));
        Assert.False(Assert.Single(unread.Findings, f => f.Kind == SqlLimitKind.WorkerThreads).Crossed);
        Assert.DoesNotContain(unread.Assumptions, a => a.Key == "worker_threads_no_queue");
        var notCollected = Assert.Single(unread.Assumptions, a => a.Key == "worker_threads_queue_not_collected");
        Assert.Equal("The work queue was not collected for the 1 sample at the max worker threads today, so whether a task waited for a worker in it is not known, and no crossing is claimed for it.", notCollected.Sentence);

        // Some samples at the max have a queue of 0 and some have none: each is said for what it is.
        var mixed = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"),
            workers:
            [
                new WorkerThreadSample(T0, 800, 704, WorkQueueCount: 0),
                new WorkerThreadSample(T0.AddHours(1), 750, 704),
                new WorkerThreadSample(T0.AddHours(2), 710, 704),
            ]));
        Assert.False(Assert.Single(mixed.Findings, f => f.Kind == SqlLimitKind.WorkerThreads).Crossed);
        Assert.Equal("No sample at the max worker threads today with a collected work queue had a task waiting for a worker, so no crossing is claimed. The worker count includes idle pooled workers and the workers of system tasks, which the max leaves out.",
            Assert.Single(mixed.Assumptions, a => a.Key == "worker_threads_no_queue").Sentence);
        Assert.Equal("The work queue was not collected for the 2 samples at the max worker threads today, so whether a task waited for a worker in them is not known, and no crossing is claimed for them.",
            Assert.Single(mixed.Assumptions, a => a.Key == "worker_threads_queue_not_collected").Sentence);
    }

    [Fact]
    public void FixedSizeFilesDoNotCrowdGrowingFilesOutOfTheNearestTen()
    {
        var files = new List<DatabaseFileSize>();
        for (var i = 1; i <= 12; i++)
        {
            files.Add(new DatabaseFileSize("fixed", $"x{i:00}", IsLog: false, SizeMb: 500, MaxSizeMb: 0));
            files.Add(new DatabaseFileSize("grow", $"g{i:00}", IsLog: false, SizeMb: 900 + i * 5, MaxSizeMb: 1_000));
        }

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), files: files));
        var listed = result.Findings.Where(f => f.Kind == SqlLimitKind.FileSize).ToDictionary(f => f.Subject);

        // The fixed files have no used space collected, so none is crossed, and each is still listed outside the nearest ten.
        Assert.Equal(22, listed.Count);
        for (var i = 1; i <= 12; i++)
        {
            Assert.False(listed[$"fixed x{i:00}"].Crossed);
        }

        for (var i = 3; i <= 12; i++)
        {
            Assert.False(listed[$"grow g{i:00}"].Crossed);
        }

        var rest = Assert.Single(result.Assumptions, a => a.Key == "files_not_listed");
        Assert.Equal("2 more files are further from their caps and are not listed.", rest.Sentence);
    }

    [Fact]
    public void ElasticPoolAndDtuObjectivesGetNoRowAndAnAssumptionNamingTheObjective()
    {
        var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 3.5 * Tb, MaxSizeMb: null) };

        var pool = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", "ElasticPool"), coresNeeded: 60, files: files));
        Assert.Null(pool.EditionRow);
        Assert.DoesNotContain(pool.Findings, f => f.Kind is SqlLimitKind.DatabaseSize or SqlLimitKind.EditionCores);
        Assert.DoesNotContain(pool.Assumptions, a => a.Key is "edition_not_in_reference" or "service_objective_not_in_reference");
        Assert.Equal(
            "This database is in an elastic pool (service objective ElasticPool), and the reference table holds single database limits only, so no tier limit is stated.",
            Assert.Single(pool.Assumptions, a => a.Key == "service_objective_not_vcore").Sentence);

        foreach (var (tier, objective) in new[] { ("Standard", "S3"), ("Premium", "P11"), ("Basic", "Basic"), ("General Purpose", "S0") })
        {
            var dtu = SqlLimitsEngine.Evaluate(Request(AzureDb(tier, objective), coresNeeded: 60, files: files));
            Assert.Null(dtu.EditionRow);
            Assert.DoesNotContain(dtu.Findings, f => f.Kind is SqlLimitKind.DatabaseSize or SqlLimitKind.EditionCores);
            Assert.Equal(
                $"The service objective {objective} is a DTU objective, and the reference table holds vCore limits only, so no tier limit is stated.",
                Assert.Single(dtu.Assumptions, a => a.Key == "service_objective_not_vcore").Sentence);
        }

        var serverless = SqlLimitsEngine.Evaluate(Request(AzureDb("Hyperscale", "HS_S_Gen5_4"), coresNeeded: 60));
        Assert.Equal("HS_S_", serverless.EditionRow!.ServiceObjectivePrefix);
        Assert.Equal(80, serverless.EditionRow.MaxCores);
        Assert.DoesNotContain(serverless.Assumptions, a => a.Key == "service_objective_not_vcore");
    }

    [Fact]
    public void SocketsOverTheEditionsSocketCapAreCrossedWhicheverCapIsSmaller()
    {
        var express = SqlLimitsEngine.Evaluate(Request(Box(16, "Express Edition (64-bit)"), cpuCount: 8, sockets: 2, coresPerSocket: 4));
        var expressSockets = Assert.Single(express.Findings, f => f.Kind == SqlLimitKind.EditionSockets);
        Assert.True(expressSockets.Crossed);
        Assert.Equal(2, expressSockets.Used);
        Assert.Equal(1, expressSockets.Limit.Value);
        Assert.Equal($"This server presents 2 sockets of 4 cores, and {express.EditionRow!.ProductName} can use 1 socket.", expressSockets.Sentence);

        var standard = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 48, sockets: 6, coresPerSocket: 8));
        var standardSockets = Assert.Single(standard.Findings, f => f.Kind == SqlLimitKind.EditionSockets);
        Assert.True(standardSockets.Crossed);
        Assert.Equal("This server presents 6 sockets of 8 cores, and SQL Server 2022 Standard can use 4 sockets.", standardSockets.Sentence);
        var today = Assert.Single(standard.Findings, f => f.Subject == "cores today");
        Assert.True(today.Crossed);
        Assert.Equal("This server has 48 cores, and this edition can use 24.", today.Sentence);
    }

    [Fact]
    public void AHyperthreadedHostWithinTheCoreCapIsNotClaimedCrossed()
    {
        // 4 sockets of 4 cores with two threads a core: 16 cores and 32 logical CPUs.
        var fourByFour = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 32, sockets: 4, coresPerSocket: 4));
        Assert.DoesNotContain(fourByFour.Findings, f => f.Subject == "cores today");
        Assert.False(Assert.Single(fourByFour.Findings, f => f.Kind == SqlLimitKind.EditionSockets).Crossed);
        Assert.Equal(
            "This server has 16 cores and 32 logical CPUs. This edition can use 16 cores on a physical host or 24 logical CPUs in a virtual machine, and the store does not record whether this server is a physical host or a virtual machine, so no crossing is claimed.",
            Assert.Single(fourByFour.Assumptions, a => a.Key == "edition_cores_today_host_type_unknown").Sentence);

        var twoByEight = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 32, coresNeeded: 30, sockets: 2, coresPerSocket: 8));
        Assert.DoesNotContain(twoByEight.Findings, f => f.Subject == "cores today");
        Assert.Contains(twoByEight.Assumptions, a => a.Key == "edition_cores_today_host_type_unknown");
        var needed = Assert.Single(twoByEight.Findings, f => f.Subject == "cores needed");
        Assert.False(needed.Crossed);
        Assert.Equal(15, needed.Used);
        Assert.Equal(
            "At today's queries, CPU needs 30 logical CPUs, which is 15 cores on this server. This edition can use 24 cores on a physical host or 24 logical CPUs in a virtual machine, and the store does not record whether this server is a physical host or a virtual machine, so no crossing is claimed.",
            needed.Sentence);
        Assert.Contains(twoByEight.Assumptions, a => a.Key == "edition_cores_needed_host_type_unknown");

        var wellOver = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 32, coresNeeded: 60, sockets: 2, coresPerSocket: 8));
        var over = Assert.Single(wellOver.Findings, f => f.Subject == "cores needed");
        Assert.True(over.Crossed);
        Assert.Equal(30, over.Used);
        Assert.Equal(
            "At today's queries, CPU needs 60 logical CPUs, which is 30 cores on this server, and this edition can use 24 cores on a physical host or 24 logical CPUs in a virtual machine.",
            over.Sentence);
        Assert.DoesNotContain(wellOver.Assumptions, a => a.Key == "edition_cores_needed_host_type_unknown");
    }

    [Fact]
    public void AKnownHostTypeReadsOneCountAndAnUnknownOneKeepsTheAssumption()
    {
        /* #10573: 2 sockets of 8 cores with two threads a core, 16 cores and 32 logical CPUs, on Standard (24 cores). The two readings differ:
           16 cores are within 24 and 32 logical CPUs are over 24. */
        var physical = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 32, coresNeeded: 40, sockets: 2, coresPerSocket: 8,
            virtualMachineType: "NONE"));
        Assert.DoesNotContain(physical.Findings, f => f.Subject == "cores today");
        Assert.DoesNotContain(physical.Assumptions, a => a.Key.Contains("host_type_unknown", StringComparison.Ordinal));
        var physicalNeeded = Assert.Single(physical.Findings, f => f.Subject == "cores needed");
        Assert.False(physicalNeeded.Crossed);
        Assert.Equal(20, physicalNeeded.Used);
        Assert.Equal("At today's queries, CPU needs 20 cores on this physical host, within the 24 this edition can use.", physicalNeeded.Sentence);

        var vm = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 32, coresNeeded: 40, sockets: 2, coresPerSocket: 8,
            virtualMachineType: "HYPERVISOR"));
        Assert.DoesNotContain(vm.Assumptions, a => a.Key.Contains("host_type_unknown", StringComparison.Ordinal));
        var vmToday = Assert.Single(vm.Findings, f => f.Subject == "cores today");
        Assert.True(vmToday.Crossed);
        Assert.Equal(32, vmToday.Used);
        Assert.Equal("logical CPUs", vmToday.Limit.Unit);
        Assert.Equal("This server is a virtual machine with 32 logical CPUs, and this edition can use 24 logical CPUs in a virtual machine.", vmToday.Sentence);
        var vmNeeded = Assert.Single(vm.Findings, f => f.Subject == "cores needed");
        Assert.True(vmNeeded.Crossed);
        Assert.Equal(40, vmNeeded.Used);
        Assert.Equal("At today's queries, CPU needs 40 logical CPUs, more than the 24 this edition can use in a virtual machine.", vmNeeded.Sentence);

        // OTHER is a virtual machine too.
        Assert.True(Assert.Single(SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 32, sockets: 2, coresPerSocket: 8,
            virtualMachineType: "OTHER")).Findings, f => f.Subject == "cores today").Crossed);

        // A null type, and a value the engine does not know, keep today's both-readings answer and its assumption.
        foreach (var unknown in new string?[] { null, "SOMETHING_NEW" })
        {
            var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 32, coresNeeded: 40, sockets: 2, coresPerSocket: 8,
                virtualMachineType: unknown));
            Assert.DoesNotContain(result.Findings, f => f.Subject == "cores today");
            Assert.Contains(result.Assumptions, a => a.Key == "edition_cores_today_host_type_unknown");
            var needed = Assert.Single(result.Findings, f => f.Subject == "cores needed");
            Assert.False(needed.Crossed);
            Assert.Contains(result.Assumptions, a => a.Key == "edition_cores_needed_host_type_unknown");
        }
    }

    [Fact]
    public void AVirtualMachinesSocketFindingCountsLogicalCpus_AndAgreesWithItsCoreFinding()
    {
        const string Standard = "Standard Edition (64-bit)";

        /* 4 sockets of 4 cores showing 32 logical CPUs: 8 logical CPUs a socket, so the 4 sockets Standard can use hold 32 logical CPUs and
           the 24 logical CPU cap is the one that binds. No socket size finding, and the core finding says 24 logical CPUs. */
        var wide = SqlLimitsEngine.Evaluate(Request(Box(16, Standard), cpuCount: 32, sockets: 4, coresPerSocket: 4, virtualMachineType: "HYPERVISOR"));
        Assert.DoesNotContain(wide.Findings, f => f.Kind == SqlLimitKind.EditionSockets);
        var wideToday = Assert.Single(wide.Findings, f => f.Subject == "cores today");
        Assert.True(wideToday.Crossed);
        Assert.Equal(24, wideToday.Limit.Value);
        Assert.Equal("the most logical CPUs SQL Server 2022 Standard can use in a virtual machine", wideToday.Limit.Basis);

        /* 8 sockets of 2 logical CPUs: the socket cap binds at 8 logical CPUs, and the socket finding says so in logical CPUs. */
        var narrow = SqlLimitsEngine.Evaluate(Request(Box(16, Standard), cpuCount: 16, sockets: 8, coresPerSocket: 2, virtualMachineType: "HYPERVISOR"));
        var narrowSockets = Assert.Single(narrow.Findings, f => f.Kind == SqlLimitKind.EditionSockets);
        Assert.True(narrowSockets.Crossed);
        Assert.Equal("This server presents 8 sockets of 2 logical CPUs, and SQL Server 2022 Standard can use 4 sockets, so it can use 8 logical CPUs.", narrowSockets.Sentence);

        // A physical host of the same shape keeps its socket finding in cores.
        var physical = SqlLimitsEngine.Evaluate(Request(Box(16, Standard), cpuCount: 32, sockets: 4, coresPerSocket: 4, virtualMachineType: "NONE"));
        Assert.Equal("This server presents 4 sockets of 4 cores. SQL Server 2022 Standard can use 4 sockets, so at this socket size it can use 16 cores.",
            Assert.Single(physical.Findings, f => f.Kind == SqlLimitKind.EditionSockets).Sentence);
    }

    [Fact]
    public void AVirtualMachineLimitTheSocketCapHoldsDown_NamesItsLogicalCpusPerSocket()
    {
        // 8 sockets of 2 logical CPUs on Standard: the 4 sockets it can use hold 8 logical CPUs, below its 24, for today and for the need.
        var narrow = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 16, coresNeeded: 6, sockets: 8, coresPerSocket: 2,
            virtualMachineType: "HYPERVISOR"));
        var today = Assert.Single(narrow.Findings, f => f.Subject == "cores today");
        Assert.True(today.Crossed);
        Assert.Equal(8, today.Limit.Value);
        Assert.Equal("the most logical CPUs SQL Server 2022 Standard can use in a virtual machine on 2 logical CPUs per socket", today.Limit.Basis);
        var needed = Assert.Single(narrow.Findings, f => f.Subject == "cores needed");
        Assert.False(needed.Crossed);
        Assert.Equal(8, needed.Limit.Value);
        Assert.Equal(today.Limit.Basis, needed.Limit.Basis);

        // Where the socket cap does not bind, the basis is the edition's own virtual machine limit.
        var wide = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 32, sockets: 4, coresPerSocket: 4, virtualMachineType: "HYPERVISOR"));
        Assert.Equal("the most logical CPUs SQL Server 2022 Standard can use in a virtual machine",
            Assert.Single(wide.Findings, f => f.Subject == "cores today").Limit.Basis);
    }

    [Fact]
    public void AVirtualMachineWithNoLogicalCpuCountClaimsNoPhysicalCoreCrossing()
    {
        // 4 sockets of 8 cores (32, over Standard's 24) on a virtual machine whose cpu_count is missing: the limit counts logical CPUs.
        foreach (var cpuCount in new int?[] { null, 0 })
        {
            var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: cpuCount, sockets: 4, coresPerSocket: 8,
                virtualMachineType: "HYPERVISOR"));
            Assert.DoesNotContain(result.Findings, f => f.Subject == "cores today");
        }

        // The same shape with no host type keeps today's cores-only crossing.
        Assert.True(Assert.Single(SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: null, sockets: 4, coresPerSocket: 8)).Findings,
            f => f.Subject == "cores today").Crossed);
    }

    [Fact]
    public void AVirtualMachineWithNoLogicalCpuCount_StatesNoSocketSizeInCores()
    {
        /* #10651: 6 sockets of 4 cores on a virtual machine whose cpu_count is missing. Its limit counts logical CPUs, and its cores per
           socket are not that unit, so the socket finding states the socket count over Standard's 4 and no socket size in cores. */
        var over = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: null, sockets: 6, coresPerSocket: 4,
            virtualMachineType: "HYPERVISOR"));
        var sockets = Assert.Single(over.Findings, f => f.Kind == SqlLimitKind.EditionSockets);
        Assert.True(sockets.Crossed);
        Assert.Equal(6, sockets.Used);
        Assert.Equal(4, sockets.Limit.Value);
        Assert.Equal(
            "This server presents 6 sockets, and SQL Server 2022 Standard can use 4 sockets. The store has no logical CPU count for this virtual machine, so its socket size in logical CPUs is not known.",
            sockets.Sentence);

        // 2 sockets of 4 cores, within Standard's 4 sockets: no socket size in logical CPUs is known, so no size is said to bind.
        var within = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: null, sockets: 2, coresPerSocket: 4,
            virtualMachineType: "HYPERVISOR"));
        Assert.DoesNotContain(within.Findings, f => f.Kind == SqlLimitKind.EditionSockets);
    }

    [Fact]
    public void APhysicalHostWithSocketsAndCoresButNoLogicalCpuCount_NamesThePhysicalCapItsLimitIs()
    {
        /* #10651: 8 sockets of 4 cores on a physical host with no cpu_count. Standard can use 4 sockets, so its cap is 16 cores, below
           its 24. The need is in logical CPUs and does not convert to cores, so a need over 16 claims no crossing, and its sentence names
           the 16 cores its limit's value is. */
        foreach (var need in new[] { 30d, 20d })
        {
            var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: null, coresNeeded: need, sockets: 8,
                coresPerSocket: 4, virtualMachineType: "NONE"));
            var needed = Assert.Single(result.Findings, f => f.Subject == "cores needed");
            Assert.False(needed.Crossed);
            // The need in logical CPUs does not compare with the cap in cores, so it carries no use and no verdict.
            Assert.True(needed.UseUnknown);
            Assert.Equal(16, needed.Limit.Value);
            Assert.Equal(
                $"At today's queries, CPU needs {need:0} logical CPUs on this physical host, more than the 16 cores this edition can use. The store has no logical CPU count for this server, so the need does not convert to cores and no crossing is claimed.",
                needed.Sentence);
            Assert.Contains(result.Assumptions, a => a.Key == "edition_cores_needed_unconverted");
            Assert.DoesNotContain(result.Assumptions, a => a.Key == "edition_cores_needed_no_core_count");
        }

        // A need within the 16 cores in logical CPUs is within them in cores, since a logical CPU is at most one core.
        var within = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: null, coresNeeded: 12, sockets: 8,
            coresPerSocket: 4, virtualMachineType: "NONE"));
        var withinNeeded = Assert.Single(within.Findings, f => f.Subject == "cores needed");
        Assert.False(withinNeeded.Crossed);
        Assert.Equal(16, withinNeeded.Limit.Value);
        Assert.Equal("At today's queries, CPU needs 12 logical CPUs on this physical host, within the 16 cores this edition can use.", withinNeeded.Sentence);
        Assert.DoesNotContain(within.Assumptions, a => a.Key == "edition_cores_needed_unconverted");
    }

    [Fact]
    public void SocketsAndCoresWithNoLogicalCpuCountOrHostType_NameBothReadingsAndClaimNoCrossing()
    {
        /* #10651: the same 8 sockets of 4 cores with no cpu_count and no host type. The physical reading's cap is 16 cores, which the need
           does not convert to, and the virtual machine reading's is 24 logical CPUs, so no crossing is claimed, and the store does have a
           socket and core count. */
        foreach (var need in new[] { 30d, 20d })
        {
            var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: null, coresNeeded: need, sockets: 8, coresPerSocket: 4));
            var needed = Assert.Single(result.Findings, f => f.Subject == "cores needed");
            Assert.False(needed.Crossed);
            Assert.Equal(16, needed.Limit.Value);
            Assert.Equal(
                $"At today's queries, CPU needs {need:0} logical CPUs. This edition can use 16 cores on a physical host or at most 24 logical CPUs in a virtual machine. The store has no logical CPU count for this server and does not record whether it is a physical host or a virtual machine, so no crossing is claimed.",
                needed.Sentence);
            Assert.Contains(result.Assumptions, a => a.Key == "edition_cores_needed_host_type_unknown");
        }

        var within = Assert.Single(SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: null, coresNeeded: 12, sockets: 8, coresPerSocket: 4)).Findings,
            f => f.Subject == "cores needed");
        Assert.False(within.Crossed);
        Assert.False(within.UseUnknown);
        // With no logical CPU count the socket cap in a virtual machine is not known, so 24 is only an upper bound there.
        Assert.Equal("At today's queries, CPU needs 12 logical CPUs, within the 16 cores this edition can use on a physical host. In a virtual machine it can use at most 24 logical CPUs.", within.Sentence);
    }

    [Fact]
    public void FewerLogicalCpusThanCoresWithNoHostType_ComparesTheNeedWithEachReading()
    {
        /* #10651: 8 sockets of 4 cores with 16 logical CPUs (an affinity mask or disabled cores) and no host type, on Standard (24 cores,
           4 sockets). The physical reading's cap is 16 cores, and the virtual machine reading's is 8 logical CPUs (4 sockets of 2). The
           store has the logical CPU count, so no sentence says it does not, and none says a need over 8 is within the virtual machine's. */
        SqlLimitsResult Evaluate(double need) => SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 16, coresNeeded: need,
            sockets: 8, coresPerSocket: 4));
        void NoFalseClaim(SqlLimitsResult result)
        {
            Assert.All(result.Findings.Select(f => f.Sentence).Concat(result.Assumptions.Select(a => a.Sentence)), s =>
            {
                Assert.DoesNotContain("no logical CPU count", s, StringComparison.Ordinal);
                Assert.DoesNotContain("is a virtual machine", s, StringComparison.Ordinal);
            });
        }

        // 6 is within both readings.
        var six = Evaluate(6);
        var sixNeeded = Assert.Single(six.Findings, f => f.Subject == "cores needed");
        Assert.False(sixNeeded.Crossed);
        Assert.False(sixNeeded.UseUnknown);
        Assert.Equal(6, sixNeeded.Used);
        Assert.Equal("At today's queries, CPU needs 6 logical CPUs, within the 16 cores on a physical host and the 8 logical CPUs in a virtual machine this edition can use.", sixNeeded.Sentence);
        Assert.DoesNotContain(six.Assumptions, a => a.Key == "edition_cores_needed_host_type_unknown");
        NoFalseClaim(six);

        // 12 is over the virtual machine's 8 and, a logical CPU being at most one core, within the physical host's 16 cores.
        var twelve = Evaluate(12);
        var twelveNeeded = Assert.Single(twelve.Findings, f => f.Subject == "cores needed");
        Assert.False(twelveNeeded.Crossed);
        Assert.False(twelveNeeded.UseUnknown);
        Assert.Equal(16, twelveNeeded.Limit.Value);
        Assert.Equal(
            "At today's queries, CPU needs 12 logical CPUs, more than the 8 logical CPUs this edition can use in a virtual machine and within the 16 cores it can use on a physical host. This server shows 16 logical CPUs for its 32 cores, and the store does not record whether this server is a physical host or a virtual machine, so no crossing is claimed.",
            twelveNeeded.Sentence);
        Assert.Contains(twelve.Assumptions, a => a.Key == "edition_cores_needed_host_type_unknown");
        NoFalseClaim(twelve);

        // 20 is over the virtual machine's 8 and does not convert to the physical host's cores, so it carries no use and no verdict.
        var twenty = Evaluate(20);
        var twentyNeeded = Assert.Single(twenty.Findings, f => f.Subject == "cores needed");
        Assert.False(twentyNeeded.Crossed);
        Assert.True(twentyNeeded.UseUnknown);
        Assert.Equal(16, twentyNeeded.Limit.Value);
        Assert.Equal(
            "At today's queries, CPU needs 20 logical CPUs, more than the 8 logical CPUs this edition can use in a virtual machine. On a physical host it can use 16 cores, and this server shows 16 logical CPUs for its 32 cores, so the need does not convert to cores. The store does not record whether this server is a physical host or a virtual machine, so no crossing is claimed.",
            twentyNeeded.Sentence);
        Assert.Contains(twenty.Assumptions, a => a.Key == "edition_cores_needed_host_type_unknown");
        NoFalseClaim(twenty);
    }

    [Fact]
    public void FewerLogicalCpusThanSockets_GiveNoPerSocketReading_NeverACapOfZero()
    {
        /* #10651: 8 sockets of 4 cores showing 4 logical CPUs on Standard (24 cores, 4 sockets). 4 logical CPUs over 8 sockets has no
           per-socket size in logical CPUs, so the socket cap is not read, never 4 sockets of 0. */
        void NoZero(SqlLimitsResult result)
        {
            Assert.All(result.Findings, f =>
            {
                Assert.NotEqual(0d, f.Limit.Value);
                Assert.DoesNotContain(" 0 logical CPUs", f.Sentence, StringComparison.Ordinal);
                Assert.DoesNotContain(" 0 logical CPUs", f.Limit.Basis, StringComparison.Ordinal);
            });
        }

        SqlLimitsResult Vm(double need) => SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 4, coresNeeded: need,
            sockets: 8, coresPerSocket: 4, virtualMachineType: "HYPERVISOR"));

        // Standard uses 4 of the 8 sockets, whose size in logical CPUs is not known, so 24 logical CPUs is only the most its limit can be.
        // A need of 3, within the 4 logical CPUs the machine shows, is within, with 24 named as an upper bound.
        var vm = Vm(3);
        NoZero(vm);
        var vmNeeded = Assert.Single(vm.Findings, f => f.Subject == "cores needed");
        Assert.False(vmNeeded.Crossed);
        Assert.False(vmNeeded.UseUnknown);
        Assert.Equal(3, vmNeeded.Used);
        Assert.Equal(
            "At today's queries, CPU needs 3 logical CPUs, within the 4 logical CPUs this virtual machine shows. It shows them for its 8 sockets, so its socket size in logical CPUs is not known, and this edition can use at most 24 logical CPUs in it.",
            vmNeeded.Sentence);
        var vmSockets = Assert.Single(vm.Findings, f => f.Kind == SqlLimitKind.EditionSockets);
        Assert.True(vmSockets.Crossed);
        Assert.EndsWith("This virtual machine shows 4 logical CPUs for its 8 sockets, so its socket size in logical CPUs is not known.", vmSockets.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain("no logical CPU count", vmSockets.Sentence, StringComparison.Ordinal);

        // A need of 6, over the 4 logical CPUs it shows, gives no verdict: the 4 sockets Standard uses may hold fewer than 6.
        var six = Vm(6);
        NoZero(six);
        var sixNeeded = Assert.Single(six.Findings, f => f.Subject == "cores needed");
        Assert.False(sixNeeded.Crossed);
        Assert.True(sixNeeded.UseUnknown);
        Assert.Equal(
            "At today's queries, CPU needs 6 logical CPUs, more than the 4 logical CPUs this virtual machine shows for its 8 sockets. Its socket size in logical CPUs is not known, so this edition can use at most 24 logical CPUs in it, and no crossing is claimed.",
            sixNeeded.Sentence);
        Assert.Contains(six.Assumptions, a => a.Key == "edition_cores_needed_socket_size_unknown");
        Assert.DoesNotContain("within the 24", sixNeeded.Sentence, StringComparison.Ordinal);

        // A need of 30, over the 24 the limit is at most, crosses.
        var thirty = Assert.Single(Vm(30).Findings, f => f.Subject == "cores needed");
        Assert.True(thirty.Crossed);
        Assert.False(thirty.UseUnknown);

        // With no host type the physical reading's cap is 16 cores (4 sockets of 4) and the virtual machine reading's at most the core cap.
        foreach (var (need, unknownUse) in new[] { (3d, false), (6d, true), (20d, true) })
        {
            var unknown = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 4, coresNeeded: need, sockets: 8, coresPerSocket: 4));
            NoZero(unknown);
            var needed = Assert.Single(unknown.Findings, f => f.Subject == "cores needed");
            Assert.False(needed.Crossed);
            Assert.Equal(unknownUse, needed.UseUnknown);
            Assert.DoesNotContain("within the 16 cores", need > 16 ? needed.Sentence : "", StringComparison.Ordinal);
            // 24 is never named as a known cap in a virtual machine.
            Assert.DoesNotContain("the 24 logical CPUs", needed.Sentence, StringComparison.Ordinal);
            Assert.Contains("at most 24 logical CPUs", needed.Sentence, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void ASocketCountOfZero_IsNoSocketReading_AndTheLimitsAnswer()
    {
        /* #10651: a row with socket_count 0 (a probe that read none) on Standard, for each host type: no per-socket division, no socket
           finding, and the cores needed still answered. */
        foreach (var vmType in new string?[] { "HYPERVISOR", "NONE", null })
        {
            var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 8, coresNeeded: 6, sockets: 0, coresPerSocket: 4,
                virtualMachineType: vmType));
            Assert.DoesNotContain(result.Findings, f => f.Kind == SqlLimitKind.EditionSockets);
            Assert.Single(result.Findings, f => f.Subject == "cores needed");
        }
    }

    [Fact]
    public void ANeedOfOneLogicalCpuIsSingular()
    {
        /* #10651: a need of 1 within the physical cap, on a physical host and on a host with no host type, each with no logical CPU count. */
        var physical = Assert.Single(SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: null, coresNeeded: 0.4, sockets: 8,
            coresPerSocket: 4, virtualMachineType: "NONE")).Findings, f => f.Subject == "cores needed");
        Assert.Equal("At today's queries, CPU needs 1 logical CPU on this physical host, within the 16 cores this edition can use.", physical.Sentence);
        var unknown = Assert.Single(SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: null, coresNeeded: 0.4, sockets: 8,
            coresPerSocket: 4)).Findings, f => f.Subject == "cores needed");
        Assert.Equal("At today's queries, CPU needs 1 logical CPU, within the 16 cores this edition can use on a physical host. In a virtual machine it can use at most 24 logical CPUs.", unknown.Sentence);
    }

    [Fact]
    public void APhysicalHostShowingFewerLogicalCpusThanCores_NamesBothCounts_AndClaimsNoUnconvertedCrossing()
    {
        // 4 sockets of 4 cores (16, Standard's socket cap) with 8 logical CPUs visible (an affinity mask or disabled cores).
        var over = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 8, coresNeeded: 20, sockets: 4, coresPerSocket: 4,
            virtualMachineType: "NONE"));
        var overNeeded = Assert.Single(over.Findings, f => f.Subject == "cores needed");
        Assert.False(overNeeded.Crossed);
        Assert.Equal(16, overNeeded.Limit.Value);
        Assert.Equal(
            "At today's queries, CPU needs 20 logical CPUs on this physical host, more than the 16 cores this edition can use. This server shows 8 logical CPUs for its 16 cores, so the need does not convert to cores and no crossing is claimed.",
            overNeeded.Sentence);
        Assert.Contains(over.Assumptions, a => a.Key == "edition_cores_needed_unconverted");
        Assert.DoesNotContain(over.Assumptions, a => a.Key == "edition_cores_needed_no_core_count");

        var within = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 8, coresNeeded: 12, sockets: 4, coresPerSocket: 4,
            virtualMachineType: "NONE"));
        var withinNeeded = Assert.Single(within.Findings, f => f.Subject == "cores needed");
        Assert.False(withinNeeded.Crossed);
        Assert.Equal("At today's queries, CPU needs 12 logical CPUs on this physical host, within the 16 cores this edition can use.", withinNeeded.Sentence);
        Assert.DoesNotContain(within.Assumptions, a => a.Key == "edition_cores_needed_unconverted");
    }

    [Fact]
    public void APhysicalHostWithNoSocketAndCoreCount_ClaimsNoCrossing_TodayOrNeeded()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 32, coresNeeded: 30, virtualMachineType: "NONE"));
        Assert.DoesNotContain(result.Findings, f => f.Subject == "cores today");
        Assert.Equal(
            "This server is a physical host with 32 logical CPUs, and SQL Server 2022 Standard can use 24 cores. The store has no socket and core count for this server, so no crossing is claimed.",
            Assert.Single(result.Assumptions, a => a.Key == "edition_cores_today_no_core_count").Sentence);
        var needed = Assert.Single(result.Findings, f => f.Subject == "cores needed");
        Assert.False(needed.Crossed);
        Assert.Equal(
            "At today's queries, CPU needs 30 logical CPUs on this physical host, more than the 24 cores this edition can use. The store has no socket and core count for this server, so no crossing is claimed.",
            needed.Sentence);
        Assert.Contains(result.Assumptions, a => a.Key == "edition_cores_needed_no_core_count");
        Assert.DoesNotContain(result.Assumptions, a => a.Key.Contains("host_type_unknown", StringComparison.Ordinal));
    }

    [Fact]
    public void AnAzureObjectiveReadBeforeItsFiles_ClaimsNoSizeCrossing_AndOneReadAfterThemDoes()
    {
        // BC_DC_16 holds 3 TB, and the files total 3.5 TB.
        var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 3.5 * Tb, MaxSizeMb: null) };

        var stale = SqlLimitsEngine.Evaluate(Request(AzureDb("Business Critical", "BC_DC_16", "app") with { ObjectiveOlderThanFiles = true }, files: files));
        Assert.False(Assert.Single(stale.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Crossed);
        Assert.Equal(
            "The data files of app were sized after the service objective BC_DC_16 was read, so the database may have been scaled since, and the size is not checked against its size cap.",
            Assert.Single(stale.Assumptions, a => a.Key == "database_size_objective_unverified").Sentence);

        var agreed = SqlLimitsEngine.Evaluate(Request(AzureDb("Business Critical", "BC_DC_16", "app"), files: files));
        Assert.True(Assert.Single(agreed.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Crossed);
        Assert.DoesNotContain(agreed.Assumptions, a => a.Key == "database_size_objective_unverified");

        // #10906: within the cap, an older objective the files name no objective of their own for gives no verdict either, since a
        // scale-down in between may have lowered the cap. The size is kept.
        var small = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: null) };
        var smallStale = SqlLimitsEngine.Evaluate(Request(AzureDb("Business Critical", "BC_DC_16", "app") with { ObjectiveOlderThanFiles = true }, files: small));
        var smallSize = Assert.Single(smallStale.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.False(smallSize.Crossed);
        Assert.True(smallSize.Unverified);
        Assert.False(smallSize.UseUnknown);
        Assert.Equal(1 * Tb, smallSize.Used);
        Assert.Single(smallStale.Assumptions, a => a.Key == "database_size_objective_unverified");
    }

    /// <summary>
    /// #10906: an Azure SQL Database objective read before files that all name another objective is judged by the cap of the files'
    /// objective, a verdict at every size. GP_Gen5_40 allows 4 TB and GP_Gen5_4 allows 1 TB: a scale-down to GP_Gen5_4 makes 900 GB the
    /// share of 1 TB and 1 TB and 1.5 TB crossings, and a scale-up from GP_Gen5_4 to GP_Gen5_40 makes 900 GB the share of 4 TB. A files
    /// objective in another tier takes that tier's row. One with no row (a hardware the table does not cover, or an elastic pool) gives no
    /// verdict, the size kept, as does a dropped database's objective. A confirmed objective keeps the properties row's cap.
    /// </summary>
    [Fact]
    public void AnAzureSizeAgainstAnObjectiveItsFilesReplaceIsJudgedAgainstTheFilesObjectivesCap()
    {
        static (SqlLimitFinding Size, SqlLimitsResult Result) Judge(SqlServerEditionInfo info, double mb)
        {
            var judged = SqlLimitsEngine.Evaluate(Request(info, files: new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: mb, MaxSizeMb: null) }));
            return (Assert.Single(judged.Findings, f => f.Kind == SqlLimitKind.DatabaseSize), judged);
        }

        var down = AzureDb("General Purpose", "GP_Gen5_40", "app") with { ObjectiveOlderThanFiles = true, FilesObjective = "GP_Gen5_4" };
        foreach (var (sizeMb, crossed) in new[] { (900 * Gb, false), (1 * Tb, true), (1.5 * Tb, true) })
        {
            var (size, result) = Judge(down, sizeMb);
            var label = $"GP_Gen5_40 to GP_Gen5_4 at {sizeMb}";
            Assert.True(crossed == size.Crossed, label);
            Assert.False(size.Unverified, label);
            Assert.False(size.UseUnknown, label);
            Assert.Equal(sizeMb, size.Used);
            Assert.Equal(1 * Tb, size.Limit.Value);
            Assert.Equal("the largest database the service objective GP_Gen5_4 its files name allows", size.Limit.Basis);
            Assert.Contains(" the service objective GP_Gen5_4 allows, the objective the files name: the service objective GP_Gen5_40 was read before they were sized, so the database was scaled since, or the reads may describe different databases under that name.", size.Sentence, StringComparison.Ordinal);
            Assert.DoesNotContain(result.Assumptions, a => a.Key == "database_size_objective_unverified");
            // The size is held to GP_Gen5_4's cap, not the family row's data size, so the scale-up assumption names the vCore limit only.
            // No create date was read, so it says what the files say, as the finding does (#10928).
            Assert.Equal(
                "The vCore limit is the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up, not the vCores of the service objective GP_Gen5_40 the database had when it was read. The database's files were sized after that read and name another service objective, so it was scaled since, or the reads may describe different databases under that name.",
                Assert.Single(result.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence);
        }

        var (upSize, upResult) = Judge(AzureDb("General Purpose", "GP_Gen5_4", "app") with { ObjectiveOlderThanFiles = true, FilesObjective = "gp_gen5_40", SameDatabaseGuidOnBothReads = true }, 900 * Gb);
        Assert.False(upSize.Crossed);
        Assert.False(upSize.Unverified);
        Assert.Equal(4 * Tb, upSize.Limit.Value);
        Assert.Contains("is the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up, for the service objective gp_gen5_40 the files name: the server properties read the service objective GP_Gen5_4, so the two reads saw different objectives for one database, which was scaled between them.", upSize.Sentence, StringComparison.Ordinal);
        Assert.DoesNotContain(upResult.Assumptions, a => a.Key == "database_size_objective_unverified");
        Assert.EndsWith(" The database's newest files name another service objective, so the two reads saw different objectives for one database, which was scaled between them.", Assert.Single(upResult.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence, StringComparison.Ordinal);

        var (tierSize, _) = Judge(AzureDb("General Purpose", "GP_Gen5_8", "app") with { ObjectiveOlderThanFiles = true, FilesObjective = "HS_Gen5_8" }, 3 * Tb);
        Assert.False(tierSize.Crossed);
        Assert.False(tierSize.Unverified);
        Assert.Equal(128 * Tb, tierSize.Limit.Value);

        foreach (var filesObjective in new[] { "GP_Fsv2_8", "ElasticPool" })
        {
            var (size, result) = Judge(down with { FilesObjective = filesObjective }, 900 * Gb);
            Assert.False(size.Crossed, filesObjective);
            Assert.True(size.Unverified, filesObjective);
            Assert.False(size.UseUnknown, filesObjective);
            Assert.Equal(900 * Gb, size.Used);
            Assert.Equal(
                $"The data files of app name the service objective {filesObjective}, which the reference table has no size cap for, and were sized after the service objective GP_Gen5_40 was read, so the size is not checked against the size cap that is the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up.",
                Assert.Single(result.Assumptions, a => a.Key == "database_size_objective_unverified").Sentence);
            // #10935: no size was judged against the files' objective, but the files still name another objective than the one read, so
            // the scale-up assumption says it was scaled since, or the reads may describe different databases under that name.
            Assert.EndsWith(" The database's files were sized after that read and name another service objective, so it was scaled since, or the reads may describe different databases under that name.", Assert.Single(result.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence, StringComparison.Ordinal);

            // #11008: with the same guid on both reads the sentence claims no read order, as the files-row arm says it.
            var (sameSize, sameResult) = Judge(down with { FilesObjective = filesObjective, SameDatabaseGuidOnBothReads = true }, 900 * Gb);
            Assert.True(sameSize.Unverified, filesObjective);
            Assert.False(sameSize.Crossed, filesObjective);
            Assert.Equal(
                $"The data files of app name the service objective {filesObjective}, which the reference table has no size cap for: the server properties read the service objective GP_Gen5_40, so the two reads saw different objectives for one database, which was scaled between them, and the size is not checked against the size cap that is the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up.",
                Assert.Single(sameResult.Assumptions, a => a.Key == "database_size_objective_unverified").Sentence);
        }

        var (droppedSize, droppedResult) = Judge(down with { ObjectivePredatesDatabase = true }, 900 * Gb);
        Assert.True(droppedSize.Unverified);
        Assert.False(droppedSize.Crossed);
        Assert.Equal(4 * Tb, droppedSize.Limit.Value);
        Assert.Single(droppedResult.Assumptions, a => a.Key == "database_size_objective_unverified");

        var (confirmedSize, _) = Judge(down with { ObjectiveOlderThanFiles = false }, 1.5 * Tb);
        Assert.False(confirmedSize.Crossed);
        Assert.False(confirmedSize.Unverified);
        Assert.Equal(4 * Tb, confirmedSize.Limit.Value);
    }

    /// <summary>
    /// #10935: GP_Gen5_40 read before files that all name GP_Gen5_4. Without the same database guid on both reads, another database
    /// under that name with GP_Gen5_4 reads the same as a scaled one, so neither the size finding nor the scale-up assumption says it was
    /// scaled: both say it was scaled or the reads may describe different databases under that name. With the same guid both say it was
    /// scaled. The size is judged against GP_Gen5_4's cap either way. Files that carry the database's own positive MaxSizeInBytes and
    /// objective pair, the usual Azure collection since V343, are judged by that pair instead, and the scale-up assumption is the same.
    /// </summary>
    [Fact]
    public void AnAzureObjectiveTheFilesReplaceSaysScaledOnlyWithTheSameDatabaseGuidOnBothReads()
    {
        var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 900 * Gb, MaxSizeMb: null, ServiceObjective: "GP_Gen5_4") };
        var ownPairFiles = new[] { files[0] with { MaxSizeBytes = 1024L * 1024L * 1024L * 1024L } };
        var older = AzureDb("General Purpose", "GP_Gen5_40", "app") with { ObjectiveOlderThanFiles = true, FilesObjective = "GP_Gen5_4" };
        // The fragments the guid rule turns on: the two reads saw different objectives for one database, in no order (#10991), or the
        // hedge. Each sentence is checked for its fragment and for the one it must not carry, not as a whole sentence, and the same-guid
        // sentences for no order between the reads: each collection_time is its run's start, so the run that started first may read last.
        const string scaled = "so the two reads saw different objectives for one database, which was scaled between them.";
        string[] order = { "sized after", "read before", "since" };
        const string hedge = "was scaled since, or the reads may describe different databases under that name.";

        foreach (var sameDatabase in new[] { false, true })
        {
            var (says, never) = sameDatabase ? (scaled, hedge) : (hedge, scaled);
            var label = $"same database guid on both reads: {sameDatabase}";
            var result = SqlLimitsEngine.Evaluate(Request(older with { SameDatabaseGuidOnBothReads = sameDatabase }, files: files));
            var size = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
            Assert.False(size.Crossed, label);
            Assert.False(size.Unverified, label);
            Assert.Equal(1 * Tb, size.Limit.Value);
            Assert.Contains("the service objective GP_Gen5_4 allows, the objective the files name", size.Sentence, StringComparison.Ordinal);
            Assert.EndsWith(says, size.Sentence, StringComparison.Ordinal);
            Assert.DoesNotContain(never, size.Sentence, StringComparison.Ordinal);
            Assert.True(!sameDatabase || !order.Any(o => size.Sentence.Contains(o, StringComparison.Ordinal)), $"{label}: {size.Sentence}");
            var scaleUp = Assert.Single(result.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence;
            Assert.Contains("not the vCores of the service objective GP_Gen5_40 the database had when it was read.", scaleUp, StringComparison.Ordinal);
            Assert.EndsWith(says, scaleUp, StringComparison.Ordinal);
            Assert.DoesNotContain(never, scaleUp, StringComparison.Ordinal);
            Assert.True(!sameDatabase || !order.Any(o => scaleUp.Contains(o, StringComparison.Ordinal)), $"{label}: {scaleUp}");

            var ownPair = SqlLimitsEngine.Evaluate(Request(older with { SameDatabaseGuidOnBothReads = sameDatabase }, files: ownPairFiles));
            var ownSize = Assert.Single(ownPair.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
            Assert.Equal(1 * Tb, ownSize.Limit.Value);
            Assert.Contains("of its MaxSizeInBytes of 1,048,576 MB", ownSize.Sentence, StringComparison.Ordinal);
            Assert.DoesNotContain("scaled", ownSize.Sentence, StringComparison.Ordinal);
            var ownScaleUp = Assert.Single(ownPair.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence;
            Assert.Contains("not the vCores of the service objective GP_Gen5_40 the database had when it was read.", ownScaleUp, StringComparison.Ordinal);
            Assert.EndsWith(says, ownScaleUp, StringComparison.Ordinal);
            Assert.DoesNotContain(never, ownScaleUp, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// #10935: at the family's top objective, GP_Gen5_128 read before files that all name gp_gen5_4 with no own size pair, the scale-up
    /// sentence speaks of the objective as it was read and says the database was scaled only with the same database guid on both reads,
    /// else that it was scaled or the reads may describe different databases under that name.
    /// </summary>
    [Fact]
    public void TheTopObjectiveTheFilesReplaceSaysScaledOnlyWithTheSameDatabaseGuidOnBothReads()
    {
        var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 900 * Gb, MaxSizeMb: null, ServiceObjective: "gp_gen5_4") };
        var older = AzureDb("General Purpose", "GP_Gen5_128", "app") with { ObjectiveOlderThanFiles = true, FilesObjective = "gp_gen5_4" };
        const string read = "The database had the service objective GP_Gen5_128 when it was read, with the 128 vCores that are the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up, so the vCore limit was the vCores it had then.";

        var recreated = SqlLimitsEngine.Evaluate(Request(older, files: files));
        var scaled = SqlLimitsEngine.Evaluate(Request(older with { SameDatabaseGuidOnBothReads = true }, files: files));

        Assert.Equal(1 * Tb, Assert.Single(recreated.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Limit.Value);
        Assert.Equal(
            read + " The database's files were sized after that read and name another service objective, so it was scaled since, or the reads may describe different databases under that name.",
            Assert.Single(recreated.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence);
        Assert.Equal(
            read + " The database's newest files name another service objective, so the two reads saw different objectives for one database, which was scaled between them.",
            Assert.Single(scaled.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence);
    }

    [Fact]
    public void AzureFilesCollectedBeforeTheDatabaseNowUnderTheirName_ClaimNoSizeAndNoVerdict_AtAnySize()
    {
        /* #10651: the database the BC_DC_16 objective (3 TB) describes was created after its newest file rows, so those files may be a
           dropped database's of the same name. Over and under the cap, its size and its files claim no size and no verdict, while another
           database's capped file keeps its crossing. */
        foreach (var total in new[] { 3.5 * Tb, 1 * Tb })
        {
            var files = new[]
            {
                new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: total, MaxSizeMb: null),
                new DatabaseFileSize("app", "app_capped", IsLog: false, SizeMb: 20 * Gb, MaxSizeMb: 20 * Gb),
                new DatabaseFileSize("app", "app_full", IsLog: false, SizeMb: 8_000, MaxSizeMb: -1, UsedSizeMb: 8_000, GrowthDisabled: true),
                new DatabaseFileSize("other", "other_capped", IsLog: false, SizeMb: 20 * Gb, MaxSizeMb: 20 * Gb),
            };
            var result = SqlLimitsEngine.Evaluate(Request(AzureDb("Business Critical", "BC_DC_16", "app") with { FilesPredateDatabase = true }, files: files));
            var size = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
            Assert.False(size.Crossed);
            Assert.True(size.UseUnknown, $"{total} MB");
            Assert.Equal(0d, size.Used);
            Assert.Equal("The data files of app were collected before the database now under that name was created, so its size is not known.", size.Sentence);
            Assert.Contains(result.Assumptions, a => a.Key == "database_size_objective_unverified");
            foreach (var subject in new[] { "app app_capped", "app app_full" })
            {
                var file = Assert.Single(result.Findings, f => f.Subject == subject);
                Assert.False(file.Crossed, subject);
                Assert.True(file.UseUnknown, subject);
                Assert.Equal(0d, file.Used);
                Assert.EndsWith("was collected before the database now under that name was created, so its size is not known.", file.Sentence, StringComparison.Ordinal);
                // #11008: the file's limit (its own max size, or its own size with growth disabled) is withheld with its size.
                Assert.True(file.LimitUnknown, subject);
                Assert.Equal(0d, file.Limit.Value);
                Assert.Equal(SqlLimitsEngine.WithheldFileLimitBasis, file.Limit.Basis);
            }

            var other = Assert.Single(result.Findings, f => f.Subject == "other other_capped");
            Assert.True(other.Crossed);
            Assert.False(other.LimitUnknown);
            Assert.Equal(20 * Gb, other.Limit.Value);
            Assert.False(size.LimitUnknown);
        }
    }

    /// <summary>
    /// #10991: a server properties row of app with a later collection time carries another database guid than its newest files, so the files may be another
    /// database's than the one now under that name. Over and under the cap, its size and its files claim no size and no verdict and say
    /// why by the guid, while another database's capped file keeps its crossing.
    /// </summary>
    [Fact]
    public void AzureFilesOfAnotherGuidThanANewerPropertiesRead_ClaimNoSizeAndNoVerdict_AtAnySize()
    {
        foreach (var total in new[] { 3.5 * Tb, 1 * Tb })
        {
            var files = new[]
            {
                new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: total, MaxSizeMb: null),
                new DatabaseFileSize("app", "app_capped", IsLog: false, SizeMb: 20 * Gb, MaxSizeMb: 20 * Gb),
                new DatabaseFileSize("app", "app_full", IsLog: false, SizeMb: 8_000, MaxSizeMb: -1, UsedSizeMb: 8_000, GrowthDisabled: true),
                new DatabaseFileSize("other", "other_capped", IsLog: false, SizeMb: 20 * Gb, MaxSizeMb: 20 * Gb),
            };
            var result = SqlLimitsEngine.Evaluate(Request(AzureDb("Business Critical", "BC_DC_16", "app") with { FilesOfAnotherDatabase = true }, files: files));
            var size = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
            Assert.False(size.Crossed);
            Assert.True(size.UseUnknown, $"{total} MB");
            Assert.Equal(0d, size.Used);
            Assert.Equal("The data files of app carry another database guid than a server properties row of that name with a later collection time, so they may be another database's, and its size is not known.", size.Sentence);
            Assert.StartsWith(
                "The data files of app carry another database guid than a server properties row of that name with a later collection time, so they may be another database's, and no size of the database and no crossing of ",
                Assert.Single(result.Assumptions, a => a.Key == "database_size_objective_unverified").Sentence, StringComparison.Ordinal);
            foreach (var subject in new[] { "app app_capped", "app app_full" })
            {
                var file = Assert.Single(result.Findings, f => f.Subject == subject);
                Assert.False(file.Crossed, subject);
                Assert.True(file.UseUnknown, subject);
                Assert.Equal(0d, file.Used);
                Assert.EndsWith(" carries another database guid than a server properties row of that name with a later collection time, so it may be another database's, and its size is not known.", file.Sentence, StringComparison.Ordinal);
                // #11008: the file's limit (its own max size, or its own size with growth disabled) is withheld with its size.
                Assert.True(file.LimitUnknown, subject);
                Assert.Equal(0d, file.Limit.Value);
                Assert.Equal(SqlLimitsEngine.WithheldFileLimitBasis, file.Limit.Basis);
            }

            var other = Assert.Single(result.Findings, f => f.Subject == "other other_capped");
            Assert.True(other.Crossed);
            Assert.False(other.LimitUnknown);
            Assert.Equal(20 * Gb, other.Limit.Value);
            Assert.False(size.LimitUnknown);
        }
    }

    [Fact]
    public void LogicalCpusAloneClaimNoEditionCoreCrossing()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(15, "Standard Edition (64-bit)"), cpuCount: 32, multiplier: 1.6, coresNeeded: 29.2));

        Assert.DoesNotContain(result.Findings, f => f.Subject == "cores today");
        Assert.Equal(
            "This server has 32 logical CPUs, and SQL Server 2019 Standard can use 24 cores on a physical host or 24 logical CPUs in a virtual machine. The store has no socket and core count for this server and does not record whether it is a physical host or a virtual machine, so no crossing is claimed.",
            Assert.Single(result.Assumptions, a => a.Key == "edition_cores_today_host_type_unknown").Sentence);
        var needed = Assert.Single(result.Findings, f => f.Subject == "cores needed");
        Assert.False(needed.Crossed);
        Assert.Equal(
            "At 1.6x queries, CPU needs 30 logical CPUs, more than the 24 this edition can use in a virtual machine. The store has no socket and core count for this server, so no crossing is claimed.",
            needed.Sentence);
        Assert.Contains(result.Assumptions, a => a.Key == "edition_cores_needed_host_type_unknown");
    }

    [Fact]
    public void EditionMemoryIsTheBufferPoolCap()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Web Edition (64-bit)"), memoryMb: 70_000));

        var memory = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.EditionMemory);
        Assert.Equal(64 * 1024, memory.Limit.Value);
        Assert.True(memory.Crossed);
        Assert.Equal("The buffer pool uses 70,000 MB, and SQL Server 2022 Web can use 65,536 MB for the buffer pool.", memory.Sentence);
    }

    [Fact]
    public void NoBufferPoolSizeGivesNoMemoryFindingAndSaysWhy()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), memoryMb: null));

        Assert.DoesNotContain(result.Findings, f => f.Kind == SqlLimitKind.EditionMemory);
        var assumption = Assert.Single(result.Assumptions, a => a.Key == "edition_memory_not_read");
        Assert.Equal("No buffer pool size was collected in the window, so memory is not compared with the buffer pool memory SQL Server 2022 Standard can use.", assumption.Sentence);
    }

    [Fact]
    public void IdentityColumnsAreLinkedFromTheirExistingProjection()
    {
        var runsOut = new DateTime(2027, 3, 1, 0, 0, 0, DateTimeKind.Utc);
        var link = new IdentityCapacityLink("sales", "dbo", "orders", "order_id", 87.5, AtLimit: false, T0, runsOut);

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), identity: [link]));

        var id = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.IdentityColumn);
        Assert.Equal(87.5, id.Used);
        Assert.Equal(runsOut, id.ReachedAtUtc);
        Assert.False(id.Crossed);
        Assert.Equal("The identity column sales.dbo.orders.order_id is 87.5% used, projected to run out on 2027-03-01 (from get_identity_capacity).", id.Sentence);
    }

    [Fact]
    public void AnIdentityColumnIsCrossedOnlyAtItsLimit()
    {
        var nearly = new IdentityCapacityLink("sales", "dbo", "orders", "order_id", 99.99, AtLimit: false, T0, null);
        var full = new IdentityCapacityLink("sales", "dbo", "lines", "line_id", 99.5, AtLimit: true, T0, null);

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), identity: [nearly, full]));
        var bySubject = result.Findings.Where(f => f.Kind == SqlLimitKind.IdentityColumn).ToDictionary(f => f.Subject);

        Assert.False(bySubject["sales.dbo.orders.order_id"].Crossed);
        Assert.Equal("The identity column sales.dbo.orders.order_id is 99.99% used (from get_identity_capacity).", bySubject["sales.dbo.orders.order_id"].Sentence);
        Assert.True(bySubject["sales.dbo.lines.line_id"].Crossed);
    }

    [Theory]
    [InlineData(16, "Enterprise Edition: Core-based Licensing (64-bit)", 3, "Enterprise")]
    [InlineData(16, "Enterprise Edition (64-bit)", 3, PlatformLimitReference.ServerCal)]
    [InlineData(16, "Enterprise Edition (64-bit)", null, PlatformLimitReference.ServerCal)]
    [InlineData(13, "Enterprise Edition (64-bit)", 3, PlatformLimitReference.ServerCal)]
    [InlineData(16, "Enterprise Evaluation Edition (64-bit)", 3, "Enterprise")]
    [InlineData(16, "Developer Edition (64-bit)", 3, "Enterprise")]
    [InlineData(17, "Enterprise Developer Edition (64-bit)", 3, "Enterprise")]
    [InlineData(17, "Standard Developer Edition (64-bit)", 2, "Standard")]
    [InlineData(17, "Standard Developer Edition (64-bit)", 3, "Standard")]
    [InlineData(16, "Standard Edition (64-bit)", 2, "Standard")]
    [InlineData(16, "Standard Edition (64-bit)", null, "Standard")]
    [InlineData(16, "Web Edition (64-bit)", 2, "Web")]
    [InlineData(16, "Web Edition (64-bit)", null, "Web")]
    [InlineData(17, "Web Edition (64-bit)", 2, null)]
    [InlineData(16, "Express Edition with Advanced Services (64-bit)", 4, "Express")]
    [InlineData(16, "Express Edition (64-bit)", null, "Express")]
    [InlineData(16, "Edition text the table does not know", 4, "Express")]
    [InlineData(16, "Business Intelligence Edition (64-bit)", 2, null)]
    [InlineData(16, "Business Intelligence Edition (64-bit)", null, null)]
    public void FindMatchesEveryNamedEditionString(int major, string edition, int? engineEdition, string? expected)
    {
        var row = PlatformLimitReference.Find(PerfCastPlatform.SqlServer, major, edition, engineEdition);

        Assert.Equal(expected, row?.Edition);
    }

    [Fact]
    public void AFileWithAGrowthIncrementOfZeroIsCappedAtItsCurrentSizeAndMeasuredByUsedSpace()
    {
        // FILEGROWTH = 0 with max size -1: the file cannot autogrow, so the engine's 16 TB data file cap is not its cap.
        var files = new[]
        {
            new DatabaseFileSize("db1", "db1_data", IsLog: false, SizeMb: 50_000, MaxSizeMb: -1, UsedSizeMb: 49_500, GrowthDisabled: true),
            new DatabaseFileSize("db1", "db1_full", IsLog: false, SizeMb: 8_000, MaxSizeMb: -1, UsedSizeMb: 8_000, GrowthDisabled: true),
        };

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), files: files));
        var byFile = result.Findings.Where(f => f.Kind == SqlLimitKind.FileSize).ToDictionary(f => f.Subject);

        var nearly = byFile["db1 db1_data"];
        Assert.Equal(50_000, nearly.Limit.Value);
        Assert.Equal(49_500, nearly.Used);
        Assert.False(nearly.Crossed);
        Assert.Equal("the file's current size, because its growth is disabled", nearly.Limit.Basis);
        Assert.Equal("The data file db1_data in db1 has 49,500 MB used of 50,000 MB and cannot grow past 50,000 MB, because its growth is disabled.", nearly.Sentence);
        Assert.True(byFile["db1 db1_full"].Crossed);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "file_used_not_collected");

        var unknown = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"),
            files: [new DatabaseFileSize("db1", "db1_data", IsLog: false, SizeMb: 50_000, MaxSizeMb: -1, GrowthDisabled: true)]));
        Assert.False(Assert.Single(unknown.Findings, f => f.Kind == SqlLimitKind.FileSize).Crossed);
        Assert.Equal("The used space of 1 file whose growth is disabled was not collected, so its use and whether it reached its size are not known, and it is ranked after the measured files.",
            Assert.Single(unknown.Assumptions, a => a.Key == "file_used_not_collected").Sentence);
    }

    [Fact]
    public void ABufferPoolReadingWithinTheMarginOfTheCapCountsAsReachingIt()
    {
        // Database Cache Memory on a pool held at SQL Server 2022 Standard's 131,072 MB cap reads a little under the cap.
        var held = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), memoryMb: 130_500));
        var memory = Assert.Single(held.Findings, f => f.Kind == SqlLimitKind.EditionMemory);
        Assert.True(memory.Crossed);
        Assert.Equal("The buffer pool uses 130,500 MB, and SQL Server 2022 Standard can use 131,072 MB for the buffer pool. That is within 2% of the cap, which counts as reaching it.", memory.Sentence);
        Assert.Equal("The buffer pool size is read as Database Cache Memory, the data pages inside the capped pool, which sit a little under the cap when the pool is held at it, so a reading within 2% of the cap (128,451 MB or more) counts as reaching it.",
            Assert.Single(held.Assumptions, a => a.Key == "edition_memory_margin").Sentence);

        var under = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), memoryMb: 128_000));
        var below = Assert.Single(under.Findings, f => f.Kind == SqlLimitKind.EditionMemory);
        Assert.False(below.Crossed);
        Assert.Equal("The buffer pool uses 128,000 MB, and SQL Server 2022 Standard can use 131,072 MB for the buffer pool.", below.Sentence);
    }

    [Fact]
    public void UncollectedFilesWorkersAndDatabaseCountAreEachNamedInAnAssumption()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Express Edition (64-bit)"), databases: null));

        Assert.DoesNotContain(result.Findings, f => f.Kind is SqlLimitKind.FileSize or SqlLimitKind.DatabaseSize
            or SqlLimitKind.WorkerThreads or SqlLimitKind.DatabasesPerInstance);
        Assert.Equal("No database file sizes were collected in the last 7 days, so no file size or database size is checked.",
            Assert.Single(result.Assumptions, a => a.Key == "files_not_collected").Sentence);
        Assert.Equal("No worker thread sample with a max worker threads count above 0 was collected in the window, so worker threads are not checked.",
            Assert.Single(result.Assumptions, a => a.Key == "worker_threads_not_collected").Sentence);
        Assert.Equal("No database count was collected, so the instance's databases are not compared with the 32,767 SQL Server allows.",
            Assert.Single(result.Assumptions, a => a.Key == "databases_not_counted").Sentence);

        var collected = SqlLimitsEngine.Evaluate(Request(Box(16, "Express Edition (64-bit)"), databases: 3,
            workers: [new WorkerThreadSample(T0, 30, 512, WorkQueueCount: 0)],
            files: [new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 100, MaxSizeMb: null)]));
        Assert.DoesNotContain(collected.Assumptions, a => a.Key is "files_not_collected" or "worker_threads_not_collected" or "databases_not_counted");
    }

    [Fact]
    public void ATaskWaitingWhileWorkersAreBelowTheMaxIsNotACrossing()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"),
            workers: [new WorkerThreadSample(T0, 695, 704, WorkQueueCount: 3), new WorkerThreadSample(T0.AddHours(1), 400, 704, WorkQueueCount: 0)]));

        var finding = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.False(finding.Crossed);
        Assert.Equal("Worker threads peaked at 695 of the 704 max worker threads (untested).", finding.Sentence);
        Assert.Equal("1 sample had a task waiting for a worker while the workers were below the max worker threads. That task waited for a new worker to be created, not for the max worker threads limit, so no crossing is claimed for it.",
            Assert.Single(result.Assumptions, a => a.Key == "worker_threads_queue_below_max").Sentence);
    }

    [Fact]
    public void AnAzureTiersLimitsAreStatedAsTheMostItAllowsOnScaleUp()
    {
        var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 200 * Gb, MaxSizeMb: null) };
        var result = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", "GP_S_Gen5_40", "app"), coresNeeded: 4, files: files));

        var cores = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.EditionCores);
        Assert.False(cores.Crossed);
        Assert.Equal("At today's queries, CPU needs 4 vCores, within the 80 that is the most this tier allows on scale-up.", cores.Sentence);
        var db = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.Equal("The data files of app total 204,800 MB, and 4,194,304 MB is the most this tier, Azure SQL Database General Purpose serverless, standard-series (Gen5), allows on scale-up.", db.Sentence);
        Assert.Equal("The vCore limit is the most Azure SQL Database General Purpose serverless, standard-series (Gen5) allows on scale-up, not the vCores the service objective GP_S_Gen5_40 has today, and the data size limit is the most it allows, which the service objective GP_S_Gen5_40 allows too.",
            Assert.Single(result.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "dc_series_preview");
    }

    [Fact]
    public void BusinessCriticalDcSeriesFourteenToTwentyAreHeldToThreeTerabytes()
    {
        var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 3.5 * Tb, MaxSizeMb: null) };

        var mid = SqlLimitsEngine.Evaluate(Request(AzureDb("Business Critical", "BC_DC_16", "app"), files: files));
        var midSize = Assert.Single(mid.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.Equal(3 * Tb, midSize.Limit.Value);
        Assert.True(midSize.Crossed);
        Assert.Equal("The data files of app total 3,670,016 MB of the 3,145,728 MB the service objective BC_DC_16 allows.", midSize.Sentence);
        Assert.Equal(40, mid.EditionRow!.MaxCores);
        Assert.Equal("Azure SQL Database Business Critical DC-series service objectives above 8 vCores are a preview offering, and up to 8 vCores are generally available, so the 40 vCore ceiling is the preview one.",
            Assert.Single(mid.Assumptions, a => a.Key == "dc_series_preview").Sentence);

        var top = SqlLimitsEngine.Evaluate(Request(AzureDb("Business Critical", "BC_DC_32", "app"), files: files));
        var topSize = Assert.Single(top.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.Equal(4 * Tb, topSize.Limit.Value);
        Assert.False(topSize.Crossed);

        Assert.Contains(SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", "GP_DC_8", "app"))).Assumptions, a => a.Key == "dc_series_preview");
    }

    [Fact]
    public void ExpressDatabaseSizeLeavesFilestreamOut()
    {
        var files = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 6_000, MaxSizeMb: null),
            new DatabaseFileSize("app", "app_fs", IsLog: false, SizeMb: 20_000, MaxSizeMb: -1, IsFilestream: true),
        };

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Express Edition (64-bit)"), files: files));

        var db = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.Equal(6_000, db.Used);
        Assert.False(db.Crossed);
    }

    [Fact]
    public void AFilestreamContainerIsNotJudgedAsAGrowthDisabledDataFile()
    {
        // A FILESTREAM container reads a growth of 0, a max size of 0 or -1 and no used space.
        var files = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 50_000, MaxSizeMb: -1),
            new DatabaseFileSize("app", "app_fs", IsLog: false, SizeMb: 20_000, MaxSizeMb: 0, GrowthDisabled: true, IsFilestream: true),
            new DatabaseFileSize("app", "app_mod", IsLog: false, SizeMb: 4_000, MaxSizeMb: -1, GrowthDisabled: true, IsFilestream: true),
        };

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), files: files));

        var file = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.FileSize);
        Assert.Equal("app app_data", file.Subject);
        Assert.False(file.Crossed);
        Assert.Equal(16 * Tb, file.Limit.Value);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "file_used_not_collected");
        Assert.Equal("2 FILESTREAM containers are not checked against a file size limit, because their size is limited by their volume, not by a file size cap.",
            Assert.Single(result.Assumptions, a => a.Key == "file_filestream_not_checked").Sentence);

        var one = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), files: files[..2]));
        Assert.Equal("app app_data", Assert.Single(one.Findings, f => f.Kind == SqlLimitKind.FileSize).Subject);
        Assert.Equal("1 FILESTREAM container is not checked against a file size limit, because its size is limited by its volume, not by a file size cap.",
            Assert.Single(one.Assumptions, a => a.Key == "file_filestream_not_checked").Sentence);

        var plain = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), files: files[..1]));
        Assert.DoesNotContain(plain.Assumptions, a => a.Key == "file_filestream_not_checked");
    }

    [Fact]
    public void SqlServer2016ServerCalLicensingIsLimitedToTwentyCores()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(13, "Enterprise Edition (64-bit)"), cpuCount: 32, sockets: 2, coresPerSocket: 16));

        Assert.Equal(PlatformLimitReference.ServerCal, result.EditionRow!.Edition);
        Assert.Equal("https://learn.microsoft.com/en-us/previous-versions/sql/sql-server/editions-and-components-of-sql-server-2016", result.EditionRow.SourceUrl);
        var today = Assert.Single(result.Findings, f => f.Subject == "cores today");
        Assert.True(today.Crossed);
        Assert.Equal("This server has 32 cores, and this edition can use 20.", today.Sentence);
    }

    [Fact]
    public void AWorkerCountBelowTheMaxTodayCrossesOnItsProjectionAlone()
    {
        // 480 of 704 today has free workers, so no task waits for one: the queue is 0 in every sample.
        WorkerThreadSample[] workers = [new WorkerThreadSample(T0, 480, 704, WorkQueueCount: 0)];

        var projected = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 1.6, workers: workers));
        var finding = Assert.Single(projected.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.True(finding.Crossed);
        Assert.True(finding.Untested);
        Assert.Equal(768, finding.Used, 6);
        Assert.Equal("At 1.6x queries, the 480 worker threads of a sample below the max worker threads today project to 768 of the 704 max worker threads (untested).", finding.Sentence);
        Assert.Equal("A projected crossing scales a worker count that includes idle pooled workers and the workers of system tasks, which the max leaves out, so it can come earlier than the real one. That errs toward less headroom, never more.",
            Assert.Single(projected.Assumptions, a => a.Key == "worker_threads_projected_count").Sentence);
        Assert.DoesNotContain(projected.Assumptions, a => a.Key is "worker_threads_no_queue" or "worker_threads_queue_not_collected");

        var today = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), workers: workers));
        Assert.False(Assert.Single(today.Findings, f => f.Kind == SqlLimitKind.WorkerThreads).Crossed);
        Assert.DoesNotContain(today.Assumptions, a => a.Key is "worker_threads_no_queue" or "worker_threads_projected_count");
    }

    [Fact]
    public void AWorkerCountAtTheMaxTodayNeedsATaskWaitingAtOneAndCrossesOnItsProjectionAboveOne()
    {
        WorkerThreadSample[] workers = [new WorkerThreadSample(T0, 704, 704, WorkQueueCount: 0)];

        var today = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), workers: workers));
        Assert.False(Assert.Single(today.Findings, f => f.Kind == SqlLimitKind.WorkerThreads).Crossed);
        Assert.Equal("No sample at the max worker threads today had a task waiting for a worker, so no crossing is claimed. The worker count includes idle pooled workers and the workers of system tasks, which the max leaves out.",
            Assert.Single(today.Assumptions, a => a.Key == "worker_threads_no_queue").Sentence);
        Assert.DoesNotContain(today.Assumptions, a => a.Key == "worker_threads_projected_count");

        // Above 1 no sample observes the projected load, so the busier count crosses on its projection as a quieter one does.
        var projected = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 1.6, workers: workers));
        var finding = Assert.Single(projected.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.True(finding.Crossed);
        Assert.True(finding.Untested);
        Assert.Equal(1_126.4, finding.Used, 6);
        Assert.Equal("At 1.6x queries, the 704 worker threads of a sample at the max worker threads today with no task waiting for a worker project to 1,127 of the 704 max worker threads (untested).", finding.Sentence);
        Assert.Single(projected.Assumptions, a => a.Key == "worker_threads_projected_count");
        Assert.DoesNotContain(projected.Assumptions, a => a.Key is "worker_threads_no_queue" or "worker_threads_queue_not_collected");

        // With a task waiting at the max today the crossing does not rest on the projected count.
        var waited = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 1.6,
            workers: [new WorkerThreadSample(T0, 704, 704, WorkQueueCount: 3)]));
        var waitedFinding = Assert.Single(waited.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.True(waitedFinding.Crossed);
        Assert.Equal("At 1.6x queries, the 704 worker threads of a sample with a task waiting for a worker become 1,127 of the 704 max worker threads (untested).", waitedFinding.Sentence);
        Assert.DoesNotContain(waited.Assumptions, a => a.Key == "worker_threads_projected_count");
    }

    [Fact]
    public void AboveAMultiplierOfOneTheBusierSampleAtTheMaxIsTheOneThatCrosses()
    {
        // The sample at the max today is the older one, so the pick is by how near the max a sample is, not by time.
        WorkerThreadSample[] workers =
        [
            new WorkerThreadSample(T0, 704, 704, WorkQueueCount: 0),
            new WorkerThreadSample(T0.AddHours(1), 480, 704, WorkQueueCount: 0),
        ];

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 1.6, workers: workers));

        var finding = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.True(finding.Crossed);
        Assert.Equal(1_126.4, finding.Used, 6);
        Assert.Equal("At 1.6x queries, the 704 worker threads of a sample at the max worker threads today with no task waiting for a worker project to 1,127 of the 704 max worker threads (untested).", finding.Sentence);
        Assert.Single(result.Assumptions, a => a.Key == "worker_threads_projected_count");
        Assert.DoesNotContain(result.Assumptions, a => a.Key is "worker_threads_no_queue" or "worker_threads_queue_not_collected");
    }

    [Fact]
    public void AWorkerCountAtTheMaxTodayWithNoCollectedQueueCrossesOnItsProjectionAboveOne()
    {
        WorkerThreadSample[] workers = [new WorkerThreadSample(T0, 704, 704, WorkQueueCount: null)];

        var today = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), workers: workers));
        Assert.False(Assert.Single(today.Findings, f => f.Kind == SqlLimitKind.WorkerThreads).Crossed);
        Assert.Single(today.Assumptions, a => a.Key == "worker_threads_queue_not_collected");

        var projected = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 1.6, workers: workers));
        var finding = Assert.Single(projected.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.True(finding.Crossed);
        Assert.True(finding.Untested);
        Assert.Equal("At 1.6x queries, the 704 worker threads of a sample at the max worker threads today with no collected work queue project to 1,127 of the 704 max worker threads (untested).", finding.Sentence);
        Assert.Single(projected.Assumptions, a => a.Key == "worker_threads_projected_count");
        Assert.DoesNotContain(projected.Assumptions, a => a.Key is "worker_threads_no_queue" or "worker_threads_queue_not_collected");
    }

    [Fact]
    public void AboveAMultiplierOfOneACountAtTheMaxCrossesWheneverOneBelowItDoes()
    {
        SqlLimitFinding At(double multiplier, params WorkerThreadSample[] workers) => Assert.Single(
            SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: multiplier, workers: workers)).Findings,
            f => f.Kind == SqlLimitKind.WorkerThreads);

        var below = At(1.1, new WorkerThreadSample(T0, 703, 704, WorkQueueCount: 0));
        Assert.True(below.Crossed);
        Assert.Equal(773.3, below.Used, 6);

        var atMax = At(1.1, new WorkerThreadSample(T0, 704, 704, WorkQueueCount: 0));
        Assert.True(atMax.Crossed);
        Assert.Equal(774.4, atMax.Used, 6);
        Assert.True(At(1.1, new WorkerThreadSample(T0, 704, 704, WorkQueueCount: null)).Crossed);

        // A quieter sample added to the window does not change whether it crosses or which sample crosses.
        var both = At(1.1, new WorkerThreadSample(T0, 704, 704, WorkQueueCount: 0), new WorkerThreadSample(T0.AddHours(1), 703, 704, WorkQueueCount: 0));
        Assert.True(both.Crossed);
        Assert.Equal(774.4, both.Used, 6);
    }

    [Fact]
    public void ATaskWaitingAtTheMaxTodayIsNeverNamedAsWaitingBelowTheMax()
    {
        // At a multiplier under 1 the sample no longer reaches the max, but its workers were at the max when the task waited.
        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 0.5,
            workers: [new WorkerThreadSample(T0, 704, 704, WorkQueueCount: 3)]));

        Assert.False(Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.WorkerThreads).Crossed);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "worker_threads_queue_below_max");
    }

    [Fact]
    public void AboveAMultiplierOfOneAHigherSampleWithNoTaskWaitingDoesNotHideAWaitAtTheMaxToday()
    {
        WorkerThreadSample[] both =
        [
            new WorkerThreadSample(T0, 800, 704, WorkQueueCount: 0),
            new WorkerThreadSample(T0.AddHours(1), 704, 704, WorkQueueCount: 3),
        ];

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 1.1, workers: both));
        var finding = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.True(finding.Crossed);
        Assert.Equal(880, finding.Used, 6);
        Assert.Equal(704, finding.Limit.Value);
        Assert.Equal("At 1.1x queries, the 800 worker threads of a sample at the max worker threads today with no task waiting for a worker project to 880 of the 704 max worker threads (untested). A sample at the max worker threads today, 704 of 704, had a task waiting for a worker.", finding.Sentence);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "worker_threads_projected_count");

        // With no task waiting in any sample the crossing rests on the projected count alone, and no sample is named as waiting.
        var alone = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 1.1,
            workers: [new WorkerThreadSample(T0, 800, 704, WorkQueueCount: 0)]));
        var aloneFinding = Assert.Single(alone.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.True(aloneFinding.Crossed);
        Assert.Equal(880, aloneFinding.Used, 6);
        Assert.Equal("At 1.1x queries, the 800 worker threads of a sample at the max worker threads today with no task waiting for a worker project to 880 of the 704 max worker threads (untested).", aloneFinding.Sentence);
        Assert.Single(alone.Assumptions, a => a.Key == "worker_threads_projected_count");
    }

    [Fact]
    public void UnderAMultiplierOfOneASampleThatWaitedAtTheMaxTodayIsNeverStatedAsNoTaskWaiting()
    {
        // 800 of 704 still reaches the max at 0.9x (720) with a queue of 0, and 704 of 704 with a task waiting falls to 633.6.
        WorkerThreadSample[] both =
        [
            new WorkerThreadSample(T0, 800, 704, WorkQueueCount: 0),
            new WorkerThreadSample(T0.AddHours(1), 704, 704, WorkQueueCount: 3),
        ];

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 0.9, workers: both));
        Assert.False(Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.WorkerThreads).Crossed);
        Assert.DoesNotContain(result.Assumptions, a => a.Sentence.StartsWith("No sample at the max worker threads today", StringComparison.Ordinal));
        Assert.Equal("No sample that still reaches the max worker threads at 0.9x queries had a task waiting for a worker, so no crossing is claimed. The worker count includes idle pooled workers and the workers of system tasks, which the max leaves out.",
            Assert.Single(result.Assumptions, a => a.Key == "worker_threads_no_queue").Sentence);
        Assert.Equal("1 sample, 704 of 704, had a task waiting for a worker at the max worker threads today. At 0.9x queries its workers fall below the max, so no crossing is claimed for it.",
            Assert.Single(result.Assumptions, a => a.Key == "worker_threads_queue_scaled_below_max").Sentence);

        var two = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 0.9,
            workers: [.. both, new WorkerThreadSample(T0.AddHours(2), 750, 704, WorkQueueCount: 2)]));
        Assert.Equal("2 samples had a task waiting for a worker at the max worker threads today, the highest 750 of 704. At 0.9x queries their workers fall below the max, so no crossing is claimed for them.",
            Assert.Single(two.Assumptions, a => a.Key == "worker_threads_queue_scaled_below_max").Sentence);

        // A sample at the max today with no collected queue that falls below the max is not counted among those that reach it.
        var unread = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 0.9,
            workers: [new WorkerThreadSample(T0, 800, 704, WorkQueueCount: null), new WorkerThreadSample(T0.AddHours(1), 704, 704, WorkQueueCount: null)]));
        Assert.Equal("The work queue was not collected for the 1 sample that still reaches the max worker threads at 0.9x queries, so whether a task waited for a worker in it is not known, and no crossing is claimed for it.",
            Assert.Single(unread.Assumptions, a => a.Key == "worker_threads_queue_not_collected").Sentence);
        Assert.DoesNotContain(unread.Assumptions, a => a.Key is "worker_threads_no_queue" or "worker_threads_queue_scaled_below_max");

        // With no sample falling below the max the sentence is the one at a multiplier of 1.
        var alone = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 0.9,
            workers: [new WorkerThreadSample(T0, 800, 704, WorkQueueCount: 0)]));
        Assert.False(Assert.Single(alone.Findings, f => f.Kind == SqlLimitKind.WorkerThreads).Crossed);
        Assert.Equal("No sample at the max worker threads today had a task waiting for a worker, so no crossing is claimed. The worker count includes idle pooled workers and the workers of system tasks, which the max leaves out.",
            Assert.Single(alone.Assumptions, a => a.Key == "worker_threads_no_queue").Sentence);
        Assert.DoesNotContain(alone.Assumptions, a => a.Key == "worker_threads_queue_scaled_below_max");

        // At 1x a sample that waited at the max today crosses, so no sample is stated as waiting below the max.
        var atOne = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), workers: both));
        Assert.True(Assert.Single(atOne.Findings, f => f.Kind == SqlLimitKind.WorkerThreads).Crossed);
        Assert.DoesNotContain(atOne.Assumptions, a => a.Key is "worker_threads_no_queue" or "worker_threads_queue_scaled_below_max" or "worker_threads_projected_count");
    }

    [Fact]
    public void AFixedSizeFileIsMeasuredByItsUsedSpace()
    {
        // max_size 0: a 500 GB file allocated ahead of its data, 5% used, has room left inside it.
        var files = new[] { new DatabaseFileSize("db1", "db1_fixed", IsLog: false, SizeMb: 500 * Gb, MaxSizeMb: 0, UsedSizeMb: 25 * Gb) };

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), files: files));

        var file = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.FileSize);
        Assert.False(file.Crossed);
        Assert.Equal(512_000, file.Limit.Value);
        Assert.Equal(25_600, file.Used);
        Assert.Equal("The data file db1_fixed in db1 has 25,600 MB used of 512,000 MB and cannot grow past 512,000 MB, because its growth is disabled.", file.Sentence);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "file_used_not_collected");
    }

    [Fact]
    public void BusinessCriticalDcSeriesObjectivesUnderBcDc32HaveTheirOwnSizes()
    {
        var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: null) };
        SqlLimitFinding Size(string objective) => Assert.Single(
            SqlLimitsEngine.Evaluate(Request(AzureDb("Business Critical", objective, "app"), files: files)).Findings,
            f => f.Kind == SqlLimitKind.DatabaseSize);

        var small = Size("BC_DC_4");
        Assert.Equal(768 * Gb, small.Limit.Value);
        Assert.True(small.Crossed);
        Assert.Equal("The data files of app total 1,048,576 MB of the 786,432 MB the service objective BC_DC_4 allows.", small.Sentence);
        Assert.Equal(768 * Gb, Size("BC_DC_2").Limit.Value);
        Assert.Equal(2_048 * Gb, Size("BC_DC_10").Limit.Value);
        Assert.Equal(3 * Tb, Size("BC_DC_12").Limit.Value);

        // A whole objective row never matches a longer objective that starts with it.
        Assert.Equal(3 * Tb, Size("BC_DC_20").Limit.Value);
        var top = Size("BC_DC_40");
        Assert.Equal(4 * Tb, top.Limit.Value);
        Assert.False(top.Crossed);
    }

    [Fact]
    public void GeneralPurposeDcSeriesTwoAndFourHaveTheirOwnSizes()
    {
        var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 2 * Tb, MaxSizeMb: null) };
        SqlLimitsResult Evaluate(string objective) =>
            SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", objective, "app"), files: files));
        SqlLimitFinding Size(string objective) => Assert.Single(Evaluate(objective).Findings, f => f.Kind == SqlLimitKind.DatabaseSize);

        var two = Evaluate("GP_DC_2");
        var twoSize = Assert.Single(two.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.Equal(1_024 * Gb, twoSize.Limit.Value);
        Assert.True(twoSize.Crossed);
        Assert.Equal("The data files of app total 2,097,152 MB of the 1,048,576 MB the service objective GP_DC_2 allows.", twoSize.Sentence);
        Assert.Equal("The vCore limit is the most Azure SQL Database General Purpose DC-series allows on scale-up, not the vCores the service objective GP_DC_2 has today.",
            Assert.Single(two.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence);
        Assert.Contains(two.Assumptions, a => a.Key == "dc_series_preview");

        var four = Size("GP_DC_4");
        Assert.Equal(1_536 * Gb, four.Limit.Value);
        Assert.True(four.Crossed);
        Assert.Equal(3 * Tb, Size("GP_DC_6").Limit.Value);

        // GP_DC_20 and GP_DC_40 start with GP_DC_2 and GP_DC_4 and still take the 3 TB family row.
        Assert.Equal(3 * Tb, Size("GP_DC_20").Limit.Value);
        var top = Size("GP_DC_40");
        Assert.Equal(3 * Tb, top.Limit.Value);
        Assert.False(top.Crossed);
    }

    /// <summary>
    /// #10597: each objective's database size limit in a standard-series (Gen5) family, and a database at the smallest objective's own max,
    /// which crosses there and fits the family's largest objective.
    /// </summary>
    private static void AssertGen5ObjectiveSizes(string tier, string family, (int Vcores, double MaxDataMb)[] expected)
    {
        SqlLimitFinding Size(string objective, double sizeMb) => Assert.Single(
            SqlLimitsEngine.Evaluate(Request(AzureDb(tier, objective, "app"),
                files: [new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: sizeMb, MaxSizeMb: null)])).Findings,
            f => f.Kind == SqlLimitKind.DatabaseSize);

        foreach (var (vcores, maxDataMb) in expected)
        {
            var objective = $"{family}{vcores}";
            Assert.True(maxDataMb == Size(objective, 1 * Gb).Limit.Value, $"{objective}: expected a {maxDataMb} MB database size limit");
        }

        var (smallestVcores, smallestMb) = expected[0];
        var smallest = $"{family}{smallestVcores}";
        var crossed = Size(smallest, smallestMb);
        Assert.True(crossed.Crossed);
        Assert.Equal($"the largest database the service objective {smallest} allows", crossed.Limit.Basis);
        var shown = smallestMb.ToString("N0", CultureInfo.InvariantCulture);
        Assert.Equal($"The data files of app total {shown} MB of the {shown} MB the service objective {smallest} allows.", crossed.Sentence);
        Assert.Equal("https://learn.microsoft.com/en-us/azure/azure-sql/database/resource-limits-vcore-single-databases", crossed.SourceUrl);
        Assert.Equal((DateOnly?)new DateOnly(2026, 12, 7), crossed.CheckedOn);

        var large = Size($"{family}24", smallestMb);
        Assert.Equal(4 * Tb, large.Limit.Value);
        Assert.False(large.Crossed);
    }

    [Fact]
    public void GeneralPurposeGen5ObjectivesUnderTwentyFourVcoresHaveTheirOwnSizes() =>
        AssertGen5ObjectiveSizes("General Purpose", "GP_Gen5_",
        [
            (2, 1_024 * Gb), (4, 1_024 * Gb), (6, 1_536 * Gb), (8, 2_048 * Gb), (10, 2_048 * Gb),
            (12, 3 * Tb), (14, 3 * Tb), (16, 3 * Tb), (18, 3 * Tb), (20, 3 * Tb),
            (24, 4 * Tb), (32, 4 * Tb), (40, 4 * Tb), (80, 4 * Tb), (128, 4 * Tb),
        ]);

    [Fact]
    public void GeneralPurposeServerlessGen5ObjectivesUnderTwentyFourVcoresHaveTheirOwnSizes() =>
        // GP_S_Gen5_10 to GP_S_Gen5_18 start with GP_S_Gen5_1 and take their own rows, not its 512 GB.
        AssertGen5ObjectiveSizes("General Purpose", "GP_S_Gen5_",
        [
            (1, 512 * Gb), (2, 1_024 * Gb), (4, 1_024 * Gb), (6, 1_024 * Gb), (8, 2_048 * Gb), (10, 2_048 * Gb),
            (12, 3 * Tb), (14, 3 * Tb), (16, 3 * Tb), (18, 3 * Tb), (20, 3 * Tb),
            (24, 4 * Tb), (32, 4 * Tb), (40, 4 * Tb), (80, 4 * Tb),
        ]);

    [Fact]
    public void BusinessCriticalGen5ObjectivesUnderTwentyFourVcoresHaveTheirOwnSizes() =>
        AssertGen5ObjectiveSizes("Business Critical", "BC_Gen5_",
        [
            (2, 1_024 * Gb), (4, 1_024 * Gb), (6, 1_536 * Gb), (8, 2_048 * Gb), (10, 2_048 * Gb),
            (12, 3 * Tb), (14, 3 * Tb), (16, 3 * Tb), (18, 3 * Tb), (20, 3 * Tb),
            (24, 4 * Tb), (32, 4 * Tb), (40, 4 * Tb), (80, 4 * Tb), (128, 4 * Tb),
        ]);

    [Fact]
    public void AnAzureDataFileWhoseOwnMaxSizeIsUnderItsObjectivesSizeIsCheckedAgainstItsOwnMax()
    {
        // #10597: GP_Gen5_8 allows 2048 GB, and the database's one data file has a max size of 250 GB.
        var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 250 * Gb, MaxSizeMb: 250 * Gb) };

        var result = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", "GP_Gen5_8", "app"), files: files));

        var file = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.FileSize);
        Assert.Equal(250 * Gb, file.Limit.Value);
        Assert.True(file.Crossed);
        Assert.Equal("The data file app_data in app is 256,000 MB of the file's max size of 256,000 MB.", file.Sentence);
        var db = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.Equal(2_048 * Gb, db.Limit.Value);
        Assert.False(db.Crossed);
    }

    [Fact]
    public void ACoreNeedAHairOverAWholeNumberIsNotRoundedUpPastTheEditionCap()
    {
        // 40% of 24 CPUs at 2.5x queries is 24 CPUs, and the doubles multiply to 24.000000000000004: a bare ceiling reads 25.
        var need = 0.4 * 24 * 2.5;
        Assert.True(need > 24d);

        var physical = SqlLimitsEngine.Evaluate(Request(
            Box(16, "Standard Edition (64-bit)"), cpuCount: 24, multiplier: 2.5, coresNeeded: need, sockets: 2, coresPerSocket: 12));
        var cores = Assert.Single(physical.Findings, f => f.Subject == "cores needed");
        Assert.False(cores.Crossed);
        Assert.Equal(24, cores.Used);
        Assert.Equal("At 2.5x queries, CPU needs 24 cores, within the 24 this edition can use.", cores.Sentence);

        // 12 cores and 24 logical CPUs: the need splits to 12.000000000000002 cores.
        var split = SqlLimitsEngine.Evaluate(Request(
            Box(16, "Standard Edition (64-bit)"), cpuCount: 24, multiplier: 2.5, coresNeeded: need, sockets: 2, coresPerSocket: 6));
        var half = Assert.Single(split.Findings, f => f.Subject == "cores needed");
        Assert.False(half.Crossed);
        Assert.Equal(12, half.Used);
        Assert.Equal(
            "At 2.5x queries, CPU needs 24 logical CPUs, which is 12 cores on this server, within the 24 cores on a physical host and the 24 logical CPUs in a virtual machine this edition can use.",
            half.Sentence);
        Assert.DoesNotContain(split.Assumptions, a => a.Key == "edition_cores_needed_host_type_unknown");

        // No socket and core count: the need is read in logical CPUs alone.
        var logical = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), cpuCount: 24, multiplier: 2.5, coresNeeded: need));
        var cpus = Assert.Single(logical.Findings, f => f.Subject == "cores needed");
        Assert.Equal(24, cpus.Used);
        Assert.Equal("At 2.5x queries, CPU needs 24 logical CPUs, within the 24 this edition can use.", cpus.Sentence);
        Assert.DoesNotContain(logical.Assumptions, a => a.Key == "edition_cores_needed_host_type_unknown");
    }

    [Fact]
    public void AVcoreNeedAHairOverAWholeNumberIsNotRoundedUpPastTheTierCap()
    {
        // 80% of 96 vCores at 2.5x queries is 192 vCores, and the doubles multiply to 192.00000000000003: a bare ceiling reads 193.
        var need = 0.8 * 96 * 2.5;
        Assert.True(need > 192d);

        var result = SqlLimitsEngine.Evaluate(Request(AzureDb("Hyperscale", "HS_PRMS_128"), multiplier: 2.5, coresNeeded: need));
        var vcores = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.EditionCores);
        Assert.Equal(192, vcores.Limit.Value);
        Assert.False(vcores.Crossed);
        Assert.Equal(192, vcores.Used);
        Assert.Equal("At 2.5x queries, CPU needs 192 vCores, within the 192 that is the most this tier allows on scale-up.", vcores.Sentence);
    }

    [Fact]
    public void AWorkerProjectionAHairUnderAWholeMaxReachesItAndCrosses()
    {
        // 45 workers at 1.4x queries is 63, a max of 63, and the doubles multiply to 62.99999999999999: a bare comparison reads it under the max.
        var projected = 45 * 1.4;
        Assert.True(projected < 63d);

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 1.4,
            workers: [new WorkerThreadSample(T0, 45, 63, WorkQueueCount: 0)]));
        var finding = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.True(finding.Crossed);
        Assert.Equal("At 1.4x queries, the 45 worker threads of a sample below the max worker threads today project to 63 of the 63 max worker threads (untested).", finding.Sentence);

        // A whole worker fewer at the same multiplier is 61.6, under the max.
        var fewer = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 1.4,
            workers: [new WorkerThreadSample(T0, 44, 63, WorkQueueCount: 0)]));
        var under = Assert.Single(fewer.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.False(under.Crossed);
        Assert.Equal("At 1.4x queries, the peak of 44 worker threads becomes 62 of the 63 max worker threads (untested).", under.Sentence);
    }

    [Fact]
    public void AWorkerProjectionThatMeetsTheMaxCarriesTheMaxAsItsUse()
    {
        // 45 x 1.4 multiplies to 62.99999999999999. The finding crosses the max of 63, and its Used is the settled 63, never under it.
        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 1.4,
            workers: [new WorkerThreadSample(T0, 45, 63, WorkQueueCount: 0)]));
        var finding = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.True(finding.Crossed);
        Assert.Equal(63d, finding.Used);
    }

    [Fact]
    public void AnUncrossedWorkerProjectionAHairUnderTheMaxIsShownUnderIt()
    {
        // 465 x 1.1 is 511.5 of a max of 512: it does not reach the max, so the shown count is 511, never the max.
        var above = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 1.1,
            workers: [new WorkerThreadSample(T0, 465, 512, WorkQueueCount: 0)]));
        var under = Assert.Single(above.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.False(under.Crossed);
        Assert.Equal("At 1.1x queries, the peak of 465 worker threads becomes 511 of the 512 max worker threads (untested).", under.Sentence);

        // 782 x 0.9 is 703.8 of 704: a sample that waited at the max today falls below it, and the sentence agrees with the assumption.
        var below = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), multiplier: 0.9,
            workers: [new WorkerThreadSample(T0, 782, 704, WorkQueueCount: 3)]));
        var scaled = Assert.Single(below.Findings, f => f.Kind == SqlLimitKind.WorkerThreads);
        Assert.False(scaled.Crossed);
        Assert.Equal("At 0.9x queries, the peak of 782 worker threads becomes 703 of the 704 max worker threads (untested).", scaled.Sentence);
        Assert.Contains(below.Assumptions, a => a.Key == "worker_threads_queue_scaled_below_max" && a.Sentence.Contains("fall below the max", StringComparison.Ordinal));
    }

    [Fact]
    public void AFractionalFileSizeUnderItsCapNeverPrintsAsTheCap()
    {
        // A growth-disabled file of 100.25 MB with 100.12 MB used is not crossed: whole MB would print 100 of 100, so a decimal is added.
        var disabled = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"),
            files: [new DatabaseFileSize("db1", "db1_data", IsLog: false, SizeMb: 100.25, MaxSizeMb: -1, UsedSizeMb: 100.12, GrowthDisabled: true)]));
        var full = Assert.Single(disabled.Findings, f => f.Kind == SqlLimitKind.FileSize);
        Assert.False(full.Crossed);
        Assert.Equal("The data file db1_data in db1 has 100.1 MB used of 100.3 MB and cannot grow past 100.3 MB, because its growth is disabled.", full.Sentence);

        // A file with its own fractional max size: the size, the cap in the sentence and the cap in the basis agree.
        var capped = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"),
            files: [new DatabaseFileSize("db1", "db1_log", IsLog: true, SizeMb: 100.12, MaxSizeMb: 100.25, UsedSizeMb: 10)]));
        var log = Assert.Single(capped.Findings, f => f.Kind == SqlLimitKind.FileSize);
        Assert.False(log.Crossed);
        Assert.Equal("The log file db1_log in db1 is 100.1 MB of the file's max size of 100.3 MB.", log.Sentence);
        Assert.Equal("the file's max size of 100.3 MB", log.Limit.Basis);

        // A whole MB cap keeps whole MB: 10,239.6 of 10,240 reads 10,239.
        var whole = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"),
            files: [new DatabaseFileSize("db1", "db1_data", IsLog: false, SizeMb: 10239.6, MaxSizeMb: 10240)]));
        Assert.Equal("The data file db1_data in db1 is 10,239 MB of the file's max size of 10,240 MB.", Assert.Single(whole.Findings, f => f.Kind == SqlLimitKind.FileSize).Sentence);
    }

    private static SqlLimitFinding CappedLog(double sizeMb, double maxSizeMb) =>
        Assert.Single(SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"),
            files: [new DatabaseFileSize("db1", "db1_log", IsLog: true, SizeMb: sizeMb, MaxSizeMb: maxSizeMb, UsedSizeMb: 10)])).Findings, f => f.Kind == SqlLimitKind.FileSize);

    [Fact]
    public void FileSizeUnderAHalfMbCap_PrintsUnderTheCapItIsComparedTo()
    {
        // #11073: 100.125 MB rounds to 100 and the 100.5 MB cap it is compared to rounds away from zero to 101, so the size prints
        // under its cap, never as "100 MB of 100 MB" with the finding not crossed.
        var log = CappedLog(100.125, 100.5);

        Assert.False(log.Crossed);
        Assert.Equal("The log file db1_log in db1 is 100 MB of the file's max size of 101 MB.", log.Sentence);
        Assert.Equal("the file's max size of 101 MB", log.Limit.Basis);
    }

    [Fact]
    public void FileSizeUnderAHalfMbCapWithAnOddWholePart_PrintsTheCapRoundedUp()
    {
        // #11073: a 101.5 MB cap rounds away from zero to 102, the value 101.25 MB is compared to.
        var log = CappedLog(101.25, 101.5);

        Assert.False(log.Crossed);
        Assert.Equal("The log file db1_log in db1 is 101 MB of the file's max size of 102 MB.", log.Sentence);
    }

    [Fact]
    public void FileSizeAtAHalfMbCap_PrintsBothRoundedAwayFromZero()
    {
        // #11073: a crossed size and its cap round alike, away from zero as the storage section prints the file, so 100.5 MB at a
        // 100.5 MB cap reads 101 MB of 101 MB, and a crossed size never prints under its cap.
        var log = CappedLog(100.5, 100.5);

        Assert.True(log.Crossed);
        Assert.Equal("The log file db1_log in db1 is 101 MB of the file's max size of 101 MB.", log.Sentence);
        Assert.Equal("101 MB", StorageHeadroomProjection.Mb(100.5m));
    }

    [Fact]
    public void ADatabaseSizeSumAHairUnderAWholeCapReachesIt()
    {
        // Data files of 9.98, 8,235.22 and 1,994.8 MB total 10,240 MB, the Express cap, and the doubles add to 10239.999999999998.
        DatabaseFileSize[] files =
        [
            new("app", "app_data", IsLog: false, SizeMb: 9.98, MaxSizeMb: null),
            new("app", "app_data2", IsLog: false, SizeMb: 8_235.22, MaxSizeMb: null),
            new("app", "app_data3", IsLog: false, SizeMb: 1_994.8, MaxSizeMb: null),
        ];
        Assert.True(files.Sum(f => f.SizeMb) < 10 * Gb);

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Express Edition (64-bit)"), files: files));
        var db = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.Equal(10 * Gb, db.Limit.Value);
        Assert.True(db.Crossed);
        Assert.Equal(10 * Gb, db.Used);
        Assert.Equal("The data files of app total 10,240 MB of the 10,240 MB SQL Server 2022 Express allows.", db.Sentence);

        // A whole MB under the cap does not reach it.
        DatabaseFileSize[] smaller = [files[0], files[1], files[2] with { SizeMb = 1_993.8 }];
        var under = Assert.Single(SqlLimitsEngine.Evaluate(Request(Box(16, "Express Edition (64-bit)"), files: smaller)).Findings,
            f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.False(under.Crossed);
        Assert.Equal(10_239, under.Used);

        // 10,239.6 MB rounds to the cap but is under it: not crossed, and the sentence shows the whole MB under the cap.
        DatabaseFileSize[] nearly = [files[0], files[1], files[2] with { SizeMb = 1_994.4 }];
        var near = Assert.Single(SqlLimitsEngine.Evaluate(Request(Box(16, "Express Edition (64-bit)"), files: nearly)).Findings,
            f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.False(near.Crossed);
        Assert.Equal(10_239.6, near.Used, 6);
        Assert.Equal("The data files of app total 10,239 MB of the 10,240 MB SQL Server 2022 Express allows.", near.Sentence);
    }

    [Fact]
    public void AFileSizeUnderItsCapIsShownUnderIt()
    {
        // 49,999.99 MB used of a 50,000 MB file whose growth is disabled rounds to the file's size but does not fill it.
        var fixedFile = Assert.Single(SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"),
                files: [new DatabaseFileSize("db1", "db1_data", IsLog: false, SizeMb: 50_000, MaxSizeMb: -1, UsedSizeMb: 49_999.99, GrowthDisabled: true)])).Findings,
            f => f.Kind == SqlLimitKind.FileSize);
        Assert.False(fixedFile.Crossed);
        Assert.Equal("The data file db1_data in db1 has 49,999 MB used of 50,000 MB and cannot grow past 50,000 MB, because its growth is disabled.", fixedFile.Sentence);

        // A 9,999.99 MB file under its own 10,000 MB max size rounds to the max but does not reach it.
        var capped = Assert.Single(SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"),
                files: [new DatabaseFileSize("db1", "db1_data", IsLog: false, SizeMb: 9_999.99, MaxSizeMb: 10_000)])).Findings,
            f => f.Kind == SqlLimitKind.FileSize);
        Assert.False(capped.Crossed);
        Assert.Equal("The data file db1_data in db1 is 9,999 MB of the file's max size of 10,000 MB.", capped.Sentence);
    }

    [Fact]
    public void AnEditionReadWithNoFactsToCheckGivesNoFinding()
    {
        // The edition is read but no worker sample, file, buffer pool, database count, CPU count, cores needed, socket count or identity
        // column is: every finding needs a fact, so there is none, and the Viewer's PerfCast table says no limit was found near (#10529).
        var result = SqlLimitsEngine.Evaluate(new SqlLimitsRequest(
            new SqlServerEditionInfo(PerfCastPlatform.SqlServer, 16, "Standard Edition (64-bit)"), null, 1, false, null, null, null,
            Array.Empty<WorkerThreadSample>(), Array.Empty<DatabaseFileSize>(), Array.Empty<IdentityCapacityLink>(), null, null));

        Assert.NotNull(result.EditionRow);
        Assert.Empty(result.Findings);
    }

    /// <summary>#10597: GP_DC_14 and GP_DC_16 have 1024 and 1536 GB on the page's part 2 of 2 table, not the 3 TB family row.</summary>
    [Fact]
    public void GeneralPurposeDcSeriesFourteenAndSixteenHaveTheirOwnSizes()
    {
        SqlLimitFinding Size(string objective, double sizeMb) => Assert.Single(
            SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", objective, "app"),
                files: [new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: sizeMb, MaxSizeMb: null)])).Findings,
            f => f.Kind == SqlLimitKind.DatabaseSize);

        var fourteen = Size("GP_DC_14", 1 * Tb);
        Assert.Equal(1_024 * Gb, fourteen.Limit.Value);
        Assert.True(fourteen.Crossed);
        var sixteen = Size("GP_DC_16", 1.5 * Tb);
        Assert.Equal(1_536 * Gb, sixteen.Limit.Value);
        Assert.True(sixteen.Crossed);
        Assert.False(Size("GP_DC_16", 1.4 * Tb).Crossed);
        Assert.Equal(3 * Tb, Size("GP_DC_18", 1 * Tb).Limit.Value);
    }

    private static SqlLimitsResult AzureOwn(params DatabaseFileSize[] files) =>
        SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", "GP_Gen5_8", "app"), files: files));

    /// <summary>#10597: a database over its own max size but under its objective's row names MaxSizeInBytes, and the reverse names the objective.</summary>
    [Fact]
    public void AnAzureDatabaseIsCheckedAgainstTheLowerOfItsMaxSizeAndItsObjective_NamingTheBindingOne()
    {
        const long fiveHundredGb = 500L * 1024 * 1024 * 1024;
        const long twoTb = 2L * 1024 * 1024 * 1024 * 1024;
        var result = AzureOwn(
            new DatabaseFileSize("capped", "capped_data", IsLog: false, SizeMb: 600 * Gb, MaxSizeMb: null, ServiceObjective: "GP_Gen5_8", MaxSizeBytes: fiveHundredGb),
            new DatabaseFileSize("small", "small_data", IsLog: false, SizeMb: 1.2 * Tb, MaxSizeMb: null, ServiceObjective: "GP_Gen5_2", MaxSizeBytes: twoTb));

        var capped = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "capped");
        Assert.True(capped.Crossed);
        Assert.Equal(500 * Gb, capped.Limit.Value);
        Assert.Contains("MaxSizeInBytes", capped.Limit.Basis, StringComparison.Ordinal);
        var small = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize && f.Subject == "small");
        Assert.True(small.Crossed);
        Assert.Equal(1 * Tb, small.Limit.Value);
        Assert.Contains("service objective GP_Gen5_2", small.Limit.Basis, StringComparison.Ordinal);
    }

    /// <summary>#10597: a NULL objective or max size is unknown, so the database keeps the assumption path and never passes.</summary>
    [Fact]
    public void AnAzureDatabaseWithANullObjectiveOrMaxSizeKeepsTheAssumptionAndGetsNoFinding()
    {
        var result = AzureOwn(
            new DatabaseFileSize("noobjective", "a_data", IsLog: false, SizeMb: 5 * Tb, MaxSizeMb: null, ServiceObjective: null, MaxSizeBytes: 1L << 40),
            new DatabaseFileSize("nomax", "b_data", IsLog: false, SizeMb: 5 * Tb, MaxSizeMb: null, ServiceObjective: "GP_Gen5_2", MaxSizeBytes: null));

        Assert.DoesNotContain(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        var sentence = Assert.Single(result.Assumptions, a => a.Key == "database_size_other_databases").Sentence;
        Assert.Contains("noobjective", sentence, StringComparison.Ordinal);
        Assert.Contains("nomax", sentence, StringComparison.Ordinal);
    }

    /// <summary>#10597 round two: a MaxSizeInBytes equal to the objective's maximum is the same as it, not lower.</summary>
    [Fact]
    public void AnAzureDatabaseWhoseMaxSizeEqualsItsObjectivesMaximumIsNotCalledLower()
    {
        const long twoTb = 2L * 1024 * 1024 * 1024 * 1024;
        var result = AzureOwn(
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: null, ServiceObjective: "GP_Gen5_8", MaxSizeBytes: twoTb));

        var db = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.Equal(2 * Tb, db.Limit.Value);
        Assert.DoesNotContain("lower", db.Sentence, StringComparison.Ordinal);
        Assert.Contains("the same as the service objective GP_Gen5_8", db.Sentence, StringComparison.Ordinal);
    }

    /// <summary>#10597 round two: with every database on its own pair, the scale-up assumption does not state the tier row's data size as a limit.</summary>
    [Fact]
    public void TheScaleUpAssumptionNamesNoDataSizeWhenNoDatabaseIsCheckedAgainstTheTierRow()
    {
        const long fourTb = 4L * 1024 * 1024 * 1024 * 1024;
        var files = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: null, ServiceObjective: "GP_Gen5_40", MaxSizeBytes: fourTb),
        };

        var result = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", "GP_Gen5_40", "app"), files: files));

        Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        var sentence = Assert.Single(result.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence;
        Assert.DoesNotContain("data size", sentence, StringComparison.Ordinal);
    }

    /// <summary>#10597 round two: a database with no tier row (DTU) still names the siblings that no check reaches.</summary>
    [Fact]
    public void ADtuDatabaseWithNoTierRowStillNamesItsUncheckedSiblings()
    {
        var files = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Gb, MaxSizeMb: null),
            new DatabaseFileSize("sibling", "sibling_data", IsLog: false, SizeMb: 1 * Gb, MaxSizeMb: null),
        };

        var result = SqlLimitsEngine.Evaluate(Request(AzureDb("Standard", "S0", "app"), files: files));

        Assert.Null(result.EditionRow);
        var sentence = Assert.Single(result.Assumptions, a => a.Key == "database_size_other_databases").Sentence;
        Assert.Contains("sibling", sentence, StringComparison.Ordinal);
    }

    private static SqlLimitsResult OnItsOwnPair(string tier, string objective)
    {
        const long fourTb = 4L * 1024 * 1024 * 1024 * 1024;
        var files = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: null, ServiceObjective: objective, MaxSizeBytes: fourTb),
        };

        return SqlLimitsEngine.Evaluate(Request(AzureDb(tier, objective, "app"), files: files));
    }

    /// <summary>#10799: an objective at its family's most vCores is never told its vCores today are below the scale-up limit.</summary>
    [Theory]
    [InlineData("General Purpose", "GP_Gen5_128", "Azure SQL Database General Purpose standard-series (Gen5)", "128")]
    [InlineData("Business Critical", "BC_Gen5_128", "Azure SQL Database Business Critical standard-series (Gen5)", "128")]
    [InlineData("General Purpose", "GP_S_Gen5_80", "Azure SQL Database General Purpose serverless, standard-series (Gen5)", "80")]
    [InlineData("General Purpose", "GP_DC_40", "Azure SQL Database General Purpose DC-series", "40")]
    [InlineData("Business Critical", "BC_DC_40", "Azure SQL Database Business Critical DC-series", "40")]
    [InlineData("Hyperscale", "HS_Gen5_80", "Azure SQL Database Hyperscale standard-series (Gen5)", "80")]
    public void TheScaleUpSentenceAtAFamilysTopObjectiveSaysItAlreadyHasTheMostVcores(string tier, string objective, string product, string vcores)
    {
        var result = OnItsOwnPair(tier, objective);

        Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        var sentence = Assert.Single(result.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence;
        Assert.DoesNotContain("not the vCores", sentence, StringComparison.Ordinal);
        Assert.Equal(
            $"The service objective {objective} already has the {vcores} vCores that are the most {product} allows on scale-up, so the vCore limit is the vCores it has today.",
            sentence);
    }

    /// <summary>#10799: below the family's most vCores the scale-up sentence keeps its hedge, and at the top it drops it.</summary>
    [Fact]
    public void TheScaleUpSentenceKeepsItsHedgeBelowTheTopObjectiveOnly()
    {
        var below = Assert.Single(OnItsOwnPair("General Purpose", "GP_Gen5_40").Assumptions, a => a.Key == "azure_tier_scale_up").Sentence;
        var top = Assert.Single(OnItsOwnPair("General Purpose", "GP_Gen5_128").Assumptions, a => a.Key == "azure_tier_scale_up").Sentence;

        Assert.Equal(
            "The vCore limit is the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up, not the vCores the service objective GP_Gen5_40 has today.",
            below);
        Assert.DoesNotContain("not the vCores the service objective GP_Gen5_128 has today", top, StringComparison.Ordinal);
    }

    /// <summary>#10799: checked against the family row at its top objective, the vCore and data size limits are the objective's own.</summary>
    [Fact]
    public void TheScaleUpSentenceAtTheTopObjectiveCheckedAgainstTheFamilyRowNamesTodaysLimits()
    {
        var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: null) };

        var top = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", "GP_Gen5_128", "app"), files: files));
        var below = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", "GP_Gen5_40", "app"), files: files));

        Assert.Equal(4 * Tb, Assert.Single(top.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Limit.Value);
        Assert.Equal(
            "The service objective GP_Gen5_128 already has the 128 vCores that are the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up, so the vCore and data size limits are the limits it has today.",
            Assert.Single(top.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence);
        Assert.Equal(
            "The vCore limit is the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up, not the vCores the service objective GP_Gen5_40 has today, and the data size limit is the most it allows, which the service objective GP_Gen5_40 allows too.",
            Assert.Single(below.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence);
    }

    /// <summary>
    /// #10799 round two: every objective a family row matches allows that row's data size (a smaller one has a row of its own), so the
    /// scale-up sentence below the family's most vCores hedges the vCores only and never says the data size is lower on that objective.
    /// </summary>
    [Theory]
    [InlineData("General Purpose", "GP_Gen5_40", "Azure SQL Database General Purpose standard-series (Gen5)")]
    [InlineData("Business Critical", "BC_Gen5_40", "Azure SQL Database Business Critical standard-series (Gen5)")]
    [InlineData("General Purpose", "GP_S_Gen5_24", "Azure SQL Database General Purpose serverless, standard-series (Gen5)")]
    [InlineData("General Purpose", "GP_DC_8", "Azure SQL Database General Purpose DC-series")]
    [InlineData("Business Critical", "BC_DC_32", "Azure SQL Database Business Critical DC-series")]
    [InlineData("Hyperscale", "HS_Gen5_8", "Azure SQL Database Hyperscale standard-series (Gen5)")]
    public void TheScaleUpSentenceBelowTheTopObjectiveNeverSaysItsDataSizeIsLower(string tier, string objective, string product)
    {
        var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: null) };

        var result = SqlLimitsEngine.Evaluate(Request(AzureDb(tier, objective, "app"), files: files));

        Assert.False(result.EditionRow!.ObjectiveSizeCap);
        Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        var sentence = Assert.Single(result.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence;
        Assert.DoesNotContain("lower", sentence, StringComparison.Ordinal);
        Assert.Equal(
            $"The vCore limit is the most {product} allows on scale-up, not the vCores the service objective {objective} has today, and the data size limit is the most it allows, which the service objective {objective} allows too.",
            sentence);
    }

    /// <summary>#10799 round two: at the family's top objective, checked against the family row, no "lower" claim is made either.</summary>
    [Theory]
    [InlineData("General Purpose", "GP_Gen5_128")]
    [InlineData("Business Critical", "BC_Gen5_128")]
    public void TheScaleUpSentenceAtTheGen5TopObjectiveMakesNoLowerClaim(string tier, string objective)
    {
        var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: null) };

        var result = SqlLimitsEngine.Evaluate(Request(AzureDb(tier, objective, "app"), files: files));

        var sentence = Assert.Single(result.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence;
        Assert.DoesNotContain("lower", sentence, StringComparison.Ordinal);
        Assert.StartsWith($"The service objective {objective} already has the 128 vCores", sentence, StringComparison.Ordinal);
    }

    /// <summary>
    /// #10799 round two: a top objective read before its database's newest files were sized (a downscale may have come in between) is
    /// described as it was read, never as the vCores the database already has today.
    /// </summary>
    [Fact]
    public void TheScaleUpSentenceAtTheTopObjectiveReadBeforeTheFilesSaysItHadThemWhenRead()
    {
        const long fourTb = 4L * 1024 * 1024 * 1024 * 1024;
        var paired = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: null, ServiceObjective: "GP_Gen5_40", MaxSizeBytes: fourTb),
        };
        var unpaired = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: null) };
        var stale = AzureDb("General Purpose", "GP_Gen5_128", "app") with { ObjectiveOlderThanFiles = true };

        var ownPair = Assert.Single(SqlLimitsEngine.Evaluate(Request(stale, files: paired)).Assumptions, a => a.Key == "azure_tier_scale_up").Sentence;
        var familyRow = Assert.Single(SqlLimitsEngine.Evaluate(Request(stale, files: unpaired)).Assumptions, a => a.Key == "azure_tier_scale_up").Sentence;

        Assert.Equal(
            "The database had the service objective GP_Gen5_128 when it was read, with the 128 vCores that are the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up, so the vCore limit was the vCores it had then. The database's files were sized after that read, so it may have been scaled since.",
            ownPair);
        Assert.Equal(
            "The database had the service objective GP_Gen5_128 when it was read, with the 128 vCores that are the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up, so the vCore and data size limits were the limits it had then. The database's files were sized after that read, so it may have been scaled since.",
            familyRow);
    }

    /// <summary>
    /// #10875: below the family's most vCores, an objective read before its database's newest files were sized (a scale-up may have come
    /// in between) is spoken of as the database had it when it was read, never as the vCores it has today, on its own pair and against
    /// the family row.
    /// </summary>
    [Fact]
    public void AnObjectiveBelowTheTopReadBeforeTheFilesSaysTheDatabaseHadItWhenRead()
    {
        const long fourTb = 4L * 1024 * 1024 * 1024 * 1024;
        var paired = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: null, ServiceObjective: "GP_Gen5_40", MaxSizeBytes: fourTb),
        };
        var unpaired = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: null) };
        var stale = AzureDb("General Purpose", "GP_Gen5_40", "app") with { ObjectiveOlderThanFiles = true };

        var ownPair = Assert.Single(SqlLimitsEngine.Evaluate(Request(stale, files: paired)).Assumptions, a => a.Key == "azure_tier_scale_up").Sentence;
        var familyRow = Assert.Single(SqlLimitsEngine.Evaluate(Request(stale, files: unpaired)).Assumptions, a => a.Key == "azure_tier_scale_up").Sentence;

        Assert.DoesNotContain("has today", ownPair, StringComparison.Ordinal);
        Assert.DoesNotContain("has today", familyRow, StringComparison.Ordinal);
        Assert.Equal(
            "The vCore limit is the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up, not the vCores of the service objective GP_Gen5_40 the database had when it was read. The database's files were sized after that read, so it may have been scaled since.",
            ownPair);
        Assert.Equal(
            "The vCore limit is the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up, not the vCores of the service objective GP_Gen5_40 the database had when it was read, and the data size limit is the most it allows, which the service objective GP_Gen5_40 allowed too. The database's files were sized after that read, so it may have been scaled since.",
            familyRow);
    }

    /// <summary>
    /// #10878: an objective read before its files and before the database now under that name was created may be a dropped database's,
    /// so no scale-up sentence says the database had it, at the family's top objective or below it, on its own pair or the family row,
    /// and the size note over the cap says the objective may be a dropped database's.
    /// </summary>
    [Fact]
    public void AnObjectiveReadBeforeTheDatabaseWasCreatedIsNeverCreditedToTheDatabase()
    {
        const string product = "Azure SQL Database General Purpose standard-series (Gen5)";
        const long fourTb = 4L * 1024 * 1024 * 1024 * 1024;
        var paired = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: null, ServiceObjective: "GP_Gen5_40", MaxSizeBytes: fourTb),
        };
        var unpaired = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: null) };
        string ScaleUp(string objective, DatabaseFileSize[] files) => Assert.Single(SqlLimitsEngine.Evaluate(Request(
            AzureDb("General Purpose", objective, "app") with { ObjectiveOlderThanFiles = true, ObjectivePredatesDatabase = true }, files: files))
            .Assumptions, a => a.Key == "azure_tier_scale_up").Sentence;

        Assert.Equal(
            $"The service objective GP_Gen5_128 was read before the database now under that name was created, so it may be a dropped database's. It had the 128 vCores that are the most {product} allows on scale-up, so the vCore limit was the vCores it had then.",
            ScaleUp("GP_Gen5_128", paired));
        Assert.Equal(
            $"The service objective GP_Gen5_128 was read before the database now under that name was created, so it may be a dropped database's. It had the 128 vCores that are the most {product} allows on scale-up, so the vCore and data size limits were the limits it had then.",
            ScaleUp("GP_Gen5_128", unpaired));
        Assert.Equal(
            $"The vCore limit is the most {product} allows on scale-up, not the vCores of the service objective GP_Gen5_40. The service objective GP_Gen5_40 was read before the database now under that name was created, so it may be a dropped database's.",
            ScaleUp("GP_Gen5_40", paired));
        Assert.Equal(
            $"The vCore limit is the most {product} allows on scale-up, not the vCores of the service objective GP_Gen5_40, and the data size limit is the most it allows, which the service objective GP_Gen5_40 allowed too. The service objective GP_Gen5_40 was read before the database now under that name was created, so it may be a dropped database's.",
            ScaleUp("GP_Gen5_40", unpaired));

        var over = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 3.5 * Tb, MaxSizeMb: null) };
        var stale = SqlLimitsEngine.Evaluate(Request(
            AzureDb("Business Critical", "BC_DC_16", "app") with { ObjectiveOlderThanFiles = true, ObjectivePredatesDatabase = true }, files: over));
        Assert.False(Assert.Single(stale.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Crossed);
        Assert.Equal(
            "The data files of app were sized after the service objective BC_DC_16 was read, which was before the database now under that name was created, so the objective may be a dropped database's, and the size is not checked against the size cap of the service objective BC_DC_16.",
            Assert.Single(stale.Assumptions, a => a.Key == "database_size_objective_unverified").Sentence);

        // Objective, then files, then the create date: both may be a dropped database's, so the objective is not called the database's.
        var both = SqlLimitsEngine.Evaluate(Request(AzureDb("Business Critical", "BC_DC_16", "app")
            with { ObjectiveOlderThanFiles = true, FilesPredateDatabase = true, ObjectivePredatesDatabase = true }, files: over));
        Assert.True(Assert.Single(both.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).UseUnknown);
        Assert.Equal(
            "The data files of app were collected before the database now under that name was created, so they may be a dropped database's, and no size of the database and no crossing of the size cap of the service objective BC_DC_16 is claimed.",
            Assert.Single(both.Assumptions, a => a.Key == "database_size_objective_unverified").Sentence);
    }

    /// <summary>
    /// #10878 round 2: files read at or before the objective, then the database created again after both, so the objective is not older
    /// than the files but predates the database. No scale-up sentence speaks of it in the present tense, at the family's top objective or
    /// below it.
    /// </summary>
    [Fact]
    public void AnObjectiveNotOlderThanTheFilesButReadBeforeTheDatabaseWasCreatedIsNeverCreditedToIt()
    {
        const string product = "Azure SQL Database General Purpose standard-series (Gen5)";
        var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: null) };
        string ScaleUp(string objective) => Assert.Single(SqlLimitsEngine.Evaluate(Request(
            AzureDb("General Purpose", objective, "app") with { FilesPredateDatabase = true, ObjectivePredatesDatabase = true, ObjectiveOlderThanFiles = false },
            files: files)).Assumptions, a => a.Key == "azure_tier_scale_up").Sentence;

        Assert.Equal(
            $"The service objective GP_Gen5_128 was read before the database now under that name was created, so it may be a dropped database's. It had the 128 vCores that are the most {product} allows on scale-up, so the vCore limit was the vCores it had then.",
            ScaleUp("GP_Gen5_128"));
        Assert.Equal(
            $"The vCore limit is the most {product} allows on scale-up, not the vCores of the service objective GP_Gen5_40. The service objective GP_Gen5_40 was read before the database now under that name was created, so it may be a dropped database's.",
            ScaleUp("GP_Gen5_40"));
    }

    /// <summary>
    /// #10878 round 2: an objective read before the database now under that name was created, with files sized after the create date,
    /// checks no size against its own cap, under the cap too, and the finding and its basis say the objective may be a dropped
    /// database's.
    /// </summary>
    [Fact]
    public void ASizeUnderADroppedDatabasesObjectiveCapIsNotCheckedAgainstIt()
    {
        var under = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Tb, MaxSizeMb: null) };

        var result = SqlLimitsEngine.Evaluate(Request(
            AzureDb("Business Critical", "BC_DC_16", "app") with { ObjectiveOlderThanFiles = true, ObjectivePredatesDatabase = true }, files: under));

        var size = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.True(result.EditionRow?.ObjectiveSizeCap);
        Assert.False(size.Crossed);
        Assert.EndsWith(
            "is what the service objective BC_DC_16 allows, which was read before the database now under that name was created, so it may be a dropped database's.",
            size.Sentence);
        Assert.Equal("the largest database the service objective BC_DC_16 allows, which may be a dropped database's", size.Limit.Basis);
        Assert.Equal(
            "The data files of app were sized after the service objective BC_DC_16 was read, which was before the database now under that name was created, so the objective may be a dropped database's, and the size is not checked against the size cap of the service objective BC_DC_16.",
            Assert.Single(result.Assumptions, a => a.Key == "database_size_objective_unverified").Sentence);
    }

    private static SqlLimitSummary SizeSummary(SqlServerEditionInfo edition, double sizeMb) =>
        Assert.Single(SqlLimitsSummaries.Map(SqlLimitsEngine.Evaluate(Request(edition,
            files: [new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: sizeMb, MaxSizeMb: null)])), 1, 1, growthHolds: true),
            s => s.Finding.Kind == SqlLimitKind.DatabaseSize);

    /// <summary>
    /// #10888: the 1 TiB BC_DC_16 fixture of #10883, objective read before the database now under that name was created, gives no verdict
    /// in the summary under its 3 TiB cap or over it: not NotReached and not a crossing, with the measured size kept as today's use.
    /// </summary>
    [Fact]
    public void ASizeAgainstADroppedDatabasesObjectiveGivesNoVerdictUnderOrOverTheCap()
    {
        var dropped = AzureDb("Business Critical", "BC_DC_16", "app") with { ObjectiveOlderThanFiles = true, ObjectivePredatesDatabase = true };
        foreach (var sizeMb in new[] { 1 * Tb, 3.5 * Tb })
        {
            var s = SizeSummary(dropped, sizeMb);
            Assert.False(s.Finding.Crossed);
            Assert.Equal(PerfCastHeadroomState.NoDate, s.Summary.Headroom.State);
            Assert.Null(s.Summary.Headroom.ReachedAtMultiplier);
            Assert.Equal(sizeMb, s.Summary.TodayUse);
        }
    }

    /// <summary>
    /// #10888: an objective read before the files were sized, with the size over its cap, gives no verdict in the summary (not
    /// NotReached), with the size kept. #10906: under the cap too, when the files name no objective of their own, and when they name
    /// BC_DC_8 (768 GB) the summary is that objective's verdict, 1 TB reached today and 512 GB not reached. An objective read after the
    /// create date and after the files maps to NotReached under the cap and a crossing over it.
    /// </summary>
    [Fact]
    public void ASizeOverAnOlderObjectivesCapGivesNoVerdictAndAFreshObjectiveMapsAsBefore()
    {
        var older = AzureDb("Business Critical", "BC_DC_16", "app") with { ObjectiveOlderThanFiles = true };
        var olderOver = SizeSummary(older, 3.5 * Tb);
        Assert.False(olderOver.Finding.Crossed);
        Assert.Equal(PerfCastHeadroomState.NoDate, olderOver.Summary.Headroom.State);
        Assert.Equal(3.5 * Tb, olderOver.Summary.TodayUse);
        var olderUnder = SizeSummary(older, 1 * Tb);
        Assert.Equal(PerfCastHeadroomState.NoDate, olderUnder.Summary.Headroom.State);
        Assert.Equal(1 * Tb, olderUnder.Summary.TodayUse);

        var scaled = older with { FilesObjective = "BC_DC_8" };
        var scaledOver = SizeSummary(scaled, 1 * Tb);
        Assert.True(scaledOver.Finding.Crossed);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, scaledOver.Summary.Headroom.State);
        Assert.Equal(1 * Tb, scaledOver.Summary.TodayUse);
        var scaledUnder = SizeSummary(scaled, 512 * Gb);
        Assert.Equal(PerfCastHeadroomState.NotReached, scaledUnder.Summary.Headroom.State);
        Assert.Equal(512 * Gb, scaledUnder.Summary.TodayUse);

        var fresh = AzureDb("Business Critical", "BC_DC_16", "app");
        var freshUnder = SizeSummary(fresh, 1 * Tb);
        Assert.Equal(PerfCastHeadroomState.NotReached, freshUnder.Summary.Headroom.State);
        Assert.Equal(1 * Tb, freshUnder.Summary.TodayUse);
        var freshOver = SizeSummary(fresh, 3.5 * Tb);
        Assert.True(freshOver.Finding.Crossed);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, freshOver.Summary.Headroom.State);
    }

    /// <summary>
    /// #10888, #10895: with the objective read before the database now under that name was created, the cores needed are not judged
    /// against the family's scale-up cap, which may be a dropped database's, and the need is not given either, because it is counted from
    /// that objective's vCores: 96 and 200 vCores against GP_Gen5's 128 give no use and no verdict (NoData), the sentence names no
    /// number, and edition_cores_objective_unverified says why. Without the flag both map as before, with no such assumption.
    /// </summary>
    [Fact]
    public void CoresNeededAgainstADroppedDatabasesObjectivesFamilyGiveNoVerdict()
    {
        const string product = "Azure SQL Database General Purpose standard-series (Gen5)";
        (SqlLimitSummary Summary, SqlLimitsResult Result) Cores(SqlServerEditionInfo edition, double needed)
        {
            var result = SqlLimitsEngine.Evaluate(Request(edition, coresNeeded: needed));
            return (Assert.Single(SqlLimitsSummaries.Map(result, 1, 1, growthHolds: true),
                s => s.Finding.Kind == SqlLimitKind.EditionCores && s.Finding.Subject == SqlLimitsEngine.CoresNeededSubject), result);
        }

        var dropped = AzureDb("General Purpose", "GP_Gen5_40", "app") with { ObjectivePredatesDatabase = true };
        foreach (var needed in new[] { 96d, 200d })
        {
            var (s, result) = Cores(dropped, needed);
            Assert.False(s.Finding.Crossed);
            Assert.True(s.Finding.UseUnknown);
            Assert.True(s.Finding.Unverified);
            Assert.Equal(0, s.Finding.Used);
            Assert.Null(s.Summary.TodayUse);
            Assert.Equal(PerfCastHeadroomState.NoData, s.Summary.Headroom.State);
            Assert.Equal(
                $"At today's queries, the vCores CPU needs are not known: they are counted from the vCores of the service objective GP_Gen5_40, which was read before the database now under that name was created, so it may be a dropped database's, and no need is checked against the 128 vCores that are the most {product} allows on scale-up.",
                s.Finding.Sentence);
            Assert.Equal(
                $"The cores needed are counted from the vCores of the service objective GP_Gen5_40, which was read before the database now under that name was created, so it may be a dropped database's, and the need is not known and not checked against the 128 vCores that are the most {product} allows on scale-up.",
                Assert.Single(result.Assumptions, a => a.Key == "edition_cores_objective_unverified").Sentence);
        }

        var fresh = AzureDb("General Purpose", "GP_Gen5_40", "app");
        var (freshWithin, freshResult) = Cores(fresh, 96);
        Assert.Equal(PerfCastHeadroomState.NotReached, freshWithin.Summary.Headroom.State);
        Assert.Equal(96, freshWithin.Summary.TodayUse);
        Assert.Equal("At today's queries, CPU needs 96 vCores, within the 128 that is the most this tier allows on scale-up.", freshWithin.Finding.Sentence);
        Assert.DoesNotContain(freshResult.Assumptions, a => a.Key == "edition_cores_objective_unverified");
        var (freshOver, _) = Cores(fresh, 200);
        Assert.True(freshOver.Finding.Crossed);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, freshOver.Summary.Headroom.State);
    }

    /// <summary>
    /// #10895: an objective read before the database's newest files and not confirmed by them may not be the one the database has now,
    /// and the need is counted from that properties row's vCores. GP_S_Gen5_40 (serverless, 80 vCores) at 60, 96 and 200, and GP_Gen5_40
    /// (provisioned, 128) at 96, within its own cap, give no use and no verdict (NoData), the sentence names no need, and
    /// edition_cores_objective_unverified says why, once. A confirmed objective (flag false) keeps the crossing at 96 and within at 60.
    /// </summary>
    [Fact]
    public void CoresNeededAgainstAnUnconfirmedOlderObjectiveGiveNoNeedAndNoVerdict()
    {
        (SqlLimitSummary Summary, SqlLimitsResult Result) Cores(SqlServerEditionInfo edition, double needed)
        {
            var result = SqlLimitsEngine.Evaluate(Request(edition, coresNeeded: needed));
            return (Assert.Single(SqlLimitsSummaries.Map(result, 1, 1, growthHolds: true),
                s => s.Finding.Kind == SqlLimitKind.EditionCores && s.Finding.Subject == SqlLimitsEngine.CoresNeededSubject), result);
        }

        var shapes = new (string Objective, string Product, int Cap, double Needed)[]
        {
            ("GP_S_Gen5_40", "Azure SQL Database General Purpose serverless, standard-series (Gen5)", 80, 60),
            ("GP_S_Gen5_40", "Azure SQL Database General Purpose serverless, standard-series (Gen5)", 80, 96),
            ("GP_S_Gen5_40", "Azure SQL Database General Purpose serverless, standard-series (Gen5)", 80, 200),
            ("GP_Gen5_40", "Azure SQL Database General Purpose standard-series (Gen5)", 128, 96),
        };
        foreach (var (objective, product, cap, needed) in shapes)
        {
            var label = $"{objective} at {needed}";
            var (s, result) = Cores(AzureDb("General Purpose", objective, "app") with { ObjectiveOlderThanFiles = true }, needed);
            Assert.Equal((int?)cap, result.EditionRow?.MaxCores);
            Assert.False(s.Finding.Crossed, label);
            Assert.True(s.Finding.UseUnknown, label);
            Assert.True(s.Finding.Unverified, label);
            Assert.Equal(0, s.Finding.Used);
            Assert.Null(s.Summary.TodayUse);
            Assert.Equal(PerfCastHeadroomState.NoData, s.Summary.Headroom.State);
            Assert.Equal(
                $"At today's queries, the vCores CPU needs are not known: they are counted from the vCores of the service objective {objective}, which was read before the database's newest files were sized and is not confirmed by them, so the database may have been scaled since, and no need is checked against the {cap} vCores that are the most {product} allows on scale-up.",
                s.Finding.Sentence);
            Assert.Equal(
                $"The cores needed are counted from the vCores of the service objective {objective}, which was read before the database's newest files were sized and is not confirmed by them, so the database may have been scaled since, and the need is not known and not checked against the {cap} vCores that are the most {product} allows on scale-up.",
                Assert.Single(result.Assumptions, a => a.Key == "edition_cores_objective_unverified").Sentence);

            // #10991: with the same database guid on both reads the sentences say the two reads may have seen different objectives for
            // one database, in no order.
            const string sameGuid = "which the database's newest files do not confirm, so the two reads may have seen different objectives for one database";
            var (same, sameResult) = Cores(AzureDb("General Purpose", objective, "app") with { ObjectiveOlderThanFiles = true, SameDatabaseGuidOnBothReads = true }, needed);
            Assert.False(same.Finding.Crossed, label);
            Assert.True(same.Finding.UseUnknown, label);
            Assert.Equal(
                $"At today's queries, the vCores CPU needs are not known: they are counted from the vCores of the service objective {objective}, {sameGuid}, and no need is checked against the {cap} vCores that are the most {product} allows on scale-up.",
                same.Finding.Sentence);
            Assert.Equal(
                $"The cores needed are counted from the vCores of the service objective {objective}, {sameGuid}, and the need is not known and not checked against the {cap} vCores that are the most {product} allows on scale-up.",
                Assert.Single(sameResult.Assumptions, a => a.Key == "edition_cores_objective_unverified").Sentence);
        }

        var confirmed = AzureDb("General Purpose", "GP_S_Gen5_40", "app");
        var (crossed, crossedResult) = Cores(confirmed, 96);
        Assert.True(crossed.Finding.Crossed);
        Assert.False(crossed.Finding.Unverified);
        Assert.Equal(PerfCastHeadroomState.ReachedAtToday, crossed.Summary.Headroom.State);
        Assert.Equal(96, crossed.Summary.TodayUse);
        Assert.DoesNotContain(crossedResult.Assumptions, a => a.Key == "edition_cores_objective_unverified");
        var (within, _) = Cores(confirmed, 60);
        Assert.Equal(PerfCastHeadroomState.NotReached, within.Summary.Headroom.State);
        Assert.Equal(60, within.Summary.TodayUse);
    }

    /// <summary>
    /// #10878 round 2: the over-the-cap note against a family row names the cap the finding holds, the most the hardware allows on
    /// scale-up, never "its size cap", with the objective read before the files only and before the database too.
    /// </summary>
    [Fact]
    public void AnOverTheCapNoteAgainstAFamilyRowNamesTheScaleUpCap()
    {
        const string cap = "the size cap that is the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up";
        var over = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 10 * Tb, MaxSizeMb: null) };
        string Note(SqlServerEditionInfo edition)
        {
            var result = SqlLimitsEngine.Evaluate(Request(edition, files: over));
            Assert.False(result.EditionRow?.ObjectiveSizeCap);
            Assert.False(Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Crossed);
            return Assert.Single(result.Assumptions, a => a.Key == "database_size_objective_unverified").Sentence;
        }

        var older = AzureDb("General Purpose", "GP_Gen5_40", "app") with { ObjectiveOlderThanFiles = true };
        Assert.Equal(
            $"The data files of app were sized after the service objective GP_Gen5_40 was read, so the database may have been scaled since, and the size is not checked against {cap}.",
            Note(older));
        Assert.Equal(
            $"The data files of app were sized after the service objective GP_Gen5_40 was read, which was before the database now under that name was created, so the objective may be a dropped database's, and the size is not checked against {cap}.",
            Note(older with { ObjectivePredatesDatabase = true }));

        // #10991: with the same database guid on both reads the note and the scale-up sentence claim no order between the reads.
        var sameGuid = older with { SameDatabaseGuidOnBothReads = true };
        Assert.Equal(
            $"The data files of app name no one service objective: the server properties read the service objective GP_Gen5_40, which the database's newest files do not confirm, so the two reads may have seen different objectives for one database, and the size is not checked against {cap}.",
            Note(sameGuid));
        Assert.EndsWith(
            " The database's newest files do not confirm that read, so the two reads may have seen different objectives for one database.",
            Assert.Single(SqlLimitsEngine.Evaluate(Request(sameGuid, files: over)).Assumptions, a => a.Key == "azure_tier_scale_up").Sentence,
            StringComparison.Ordinal);
    }

    /// <summary>
    /// #10878 round 2: an elastic pool objective and the sibling sentence's objective read before the database now under that name was
    /// created do not say this database is in the pool or that the objective describes it.
    /// </summary>
    [Fact]
    public void ADroppedDatabasesPoolAndSiblingObjectiveIsNotCalledThisDatabases()
    {
        var files = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Gb, MaxSizeMb: null),
            new DatabaseFileSize("sibling_a", "sibling_a_data", IsLog: false, SizeMb: 1 * Gb, MaxSizeMb: null),
        };

        var pool = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", "ElasticPool", "app") with { ObjectivePredatesDatabase = true }, files: files));

        Assert.Equal(
            "The service objective ElasticPool is an elastic pool's and was read before the database now under that name was created, so it may be a dropped database's, and the reference table holds single database limits only, so no tier limit is stated.",
            Assert.Single(pool.Assumptions, a => a.Key == "service_objective_not_vcore").Sentence);
        Assert.Equal(
            "The service objective ElasticPool was read for app only, before the database now under that name was created (it may be a dropped database's), so no database size is checked against the tier for sibling_a, and with no tier limit stated for ElasticPool, none is checked for app either.",
            Assert.Single(pool.Assumptions, a => a.Key == "database_size_other_databases").Sentence);
    }

    /// <summary>
    /// #10875: a DTU database dropped and created again under the same name, with no sibling in the files snapshot, still says its size
    /// is not known: its files' own pair checks nothing and no tier row or sibling sentence speaks of it.
    /// </summary>
    [Fact]
    public void ARecreatedDtuDatabaseWithNoSiblingSaysItsSizeIsNotKnown()
    {
        const long twoFiftyGb = 250L * 1024 * 1024 * 1024;
        var files = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 300 * Gb, MaxSizeMb: null, ServiceObjective: "S0", MaxSizeBytes: twoFiftyGb),
        };

        var result = SqlLimitsEngine.Evaluate(Request(AzureDb("Standard", "S0", "app") with { FilesPredateDatabase = true }, files: files));

        Assert.Null(result.EditionRow);
        Assert.DoesNotContain(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "database_size_other_databases");
        Assert.Equal(
            "The data files of app were collected before the database now under that name was created, so they may be a dropped database's, and its size is not known.",
            Assert.Single(result.Assumptions, a => a.Key == "database_size_objective_unverified").Sentence);
    }

    /// <summary>
    /// #10875: a recreated database checked against the family row gets a size-not-known finding, which checks nothing, so the scale-up
    /// sentence names the vCore limit only.
    /// </summary>
    [Fact]
    public void ARecreatedDatabasesScaleUpSentenceNamesTheVcoreLimitOnly()
    {
        const long twoFiftyGb = 250L * 1024 * 1024 * 1024;
        var paired = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 300 * Gb, MaxSizeMb: null, ServiceObjective: "GP_Gen5_40", MaxSizeBytes: twoFiftyGb),
        };
        var unpaired = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 300 * Gb, MaxSizeMb: null) };
        var recreated = AzureDb("General Purpose", "GP_Gen5_40", "app") with { FilesPredateDatabase = true };

        foreach (var files in new[] { paired, unpaired })
        {
            var result = SqlLimitsEngine.Evaluate(Request(recreated, files: files));

            Assert.True(Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).UseUnknown);
            Assert.Equal(
                "The vCore limit is the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up, not the vCores the service objective GP_Gen5_40 has today.",
                Assert.Single(result.Assumptions, a => a.Key == "azure_tier_scale_up").Sentence);
        }
    }

    /// <summary>
    /// #10878: a recreated database checked against a family row (its objective has no row of its own) names the cap its finding holds,
    /// the most the hardware allows on scale-up, never the size cap of its service objective.
    /// </summary>
    [Fact]
    public void ARecreatedDatabaseAgainstAFamilyRowNamesTheScaleUpCapItsFindingHolds()
    {
        var files = new[] { new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 300 * Gb, MaxSizeMb: null) };

        var result = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", "GP_Gen5_40", "app") with { FilesPredateDatabase = true }, files: files));

        Assert.False(result.EditionRow?.ObjectiveSizeCap);
        Assert.Equal("the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up",
            Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Limit.Basis);
        Assert.Equal(
            "The data files of app were collected before the database now under that name was created, so they may be a dropped database's, and no size of the database and no crossing of the size cap that is the most Azure SQL Database General Purpose standard-series (Gen5) allows on scale-up is claimed.",
            Assert.Single(result.Assumptions, a => a.Key == "database_size_objective_unverified").Sentence);
    }

    /// <summary>#10875: with no tier row, a connected database its own pair checked is not named as unchecked in the sibling sentence.</summary>
    [Fact]
    public void ASiblingSentenceLeavesOutTheConnectedDatabaseItsOwnPairChecked()
    {
        const long twoFiftyGb = 250L * 1024 * 1024 * 1024;
        var files = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Gb, MaxSizeMb: null, ServiceObjective: "S0", MaxSizeBytes: twoFiftyGb),
            new DatabaseFileSize("sibling_a", "sibling_a_data", IsLog: false, SizeMb: 1 * Gb, MaxSizeMb: null),
        };

        var result = SqlLimitsEngine.Evaluate(Request(AzureDb("Standard", "S0", "app"), files: files));

        Assert.Null(result.EditionRow);
        Assert.Equal("app", Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Subject);
        Assert.Equal(
            "The service objective S0 describes app only, so no database size is checked against the tier for sibling_a.",
            Assert.Single(result.Assumptions, a => a.Key == "database_size_other_databases").Sentence);
    }

    /// <summary>
    /// #10799 round two: a database dropped and created again under the same name keeps the old database's files, and their size pair, until
    /// the next size collection. That pair checks nothing: no size or crossing is claimed from it, and the sibling sentence names the
    /// connected database as unchecked.
    /// </summary>
    [Fact]
    public void FilesThatPredateTheDatabaseGiveNoSizeVerdictFromTheirOwnPair()
    {
        const long twoFiftyGb = 250L * 1024 * 1024 * 1024;
        var files = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 300 * Gb, MaxSizeMb: null, ServiceObjective: "S0", MaxSizeBytes: twoFiftyGb),
            new DatabaseFileSize("sibling_a", "sibling_a_data", IsLog: false, SizeMb: 1 * Gb, MaxSizeMb: null),
        };
        var vcoreFiles = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 300 * Gb, MaxSizeMb: null, ServiceObjective: "GP_Gen5_40", MaxSizeBytes: twoFiftyGb),
        };

        var dtu = SqlLimitsEngine.Evaluate(Request(AzureDb("Standard", "S0", "app") with { FilesPredateDatabase = true }, files: files));
        var vcore = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", "GP_Gen5_40", "app") with { FilesPredateDatabase = true }, files: vcoreFiles));

        Assert.DoesNotContain(dtu.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.Equal(
            "The service objective S0 describes app only, so no database size is checked against the tier for sibling_a, and with no tier limit stated for S0, none is checked for app either.",
            Assert.Single(dtu.Assumptions, a => a.Key == "database_size_other_databases").Sentence);
        var db = Assert.Single(vcore.Findings, f => f.Kind == SqlLimitKind.DatabaseSize);
        Assert.False(db.Crossed);
        Assert.True(db.UseUnknown);
        Assert.Equal(0d, db.Used);
    }

    /// <summary>
    /// #10799 round two, #10875: with no service objective recorded (null or blank), the sibling sentence names no objective, in its
    /// leading clause or its connected-database clause, and leaves no empty name behind.
    /// </summary>
    [Theory]
    [InlineData(null)]
    [InlineData("  ")]
    public void ASiblingSentenceWithNoServiceObjectiveSaysNoneIsRecorded(string? objective)
    {
        var files = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Gb, MaxSizeMb: null),
            new DatabaseFileSize("sibling_a", "sibling_a_data", IsLog: false, SizeMb: 1 * Gb, MaxSizeMb: null),
        };

        var known = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", objective, "app"), files: files));
        var unknown = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", objective), files: files));

        Assert.Null(known.EditionRow);
        Assert.Equal(
            "The server properties name no service objective for app, and one would describe app only, so no database size is checked against the tier for sibling_a, and none is checked for app either.",
            Assert.Single(known.Assumptions, a => a.Key == "database_size_other_databases").Sentence);
        Assert.Equal(
            "The server properties record no service objective and not which database one describes, so no database size is checked against the tier for app and sibling_a.",
            Assert.Single(unknown.Assumptions, a => a.Key == "database_size_other_databases").Sentence);
    }

    /// <summary>
    /// #10878: with no service objective in server_properties, a connected database checked on its own file pair (an objective and a max
    /// size on its file rows) is not said to have no objective in the store, and is not named as unchecked, beside one sibling.
    /// </summary>
    [Theory]
    [InlineData(null)]
    [InlineData("  ")]
    public void ASiblingSentenceWithNoPropertiesObjectiveAndTheConnectedDatabasesOwnPairNamesTheServerProperties(string? objective)
    {
        const long twoFiftyGb = 250L * 1024 * 1024 * 1024;
        var files = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Gb, MaxSizeMb: null, ServiceObjective: "S0", MaxSizeBytes: twoFiftyGb),
            new DatabaseFileSize("sibling_a", "sibling_a_data", IsLog: false, SizeMb: 1 * Gb, MaxSizeMb: null),
        };

        var result = SqlLimitsEngine.Evaluate(Request(AzureDb("General Purpose", objective, "app"), files: files));

        Assert.Null(result.EditionRow);
        Assert.Equal("app", Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).Subject);
        Assert.Equal(
            "The server properties name no service objective for app, and one would describe app only, so no database size is checked against the tier for sibling_a.",
            Assert.Single(result.Assumptions, a => a.Key == "database_size_other_databases").Sentence);
    }

    /// <summary>#10799: with no tier row, the sibling sentence says the connected database is not checked either.</summary>
    [Theory]
    [InlineData("Standard", "S0")]
    [InlineData("General Purpose", "ElasticPool")]
    public void ADtuOrPoolDatabasesSiblingSentenceNamesItselfAsUncheckedToo(string tier, string objective)
    {
        var files = new[]
        {
            new DatabaseFileSize("app", "app_data", IsLog: false, SizeMb: 1 * Gb, MaxSizeMb: null),
            new DatabaseFileSize("sibling_a", "sibling_a_data", IsLog: false, SizeMb: 1 * Gb, MaxSizeMb: null),
            new DatabaseFileSize("sibling_b", "sibling_b_data", IsLog: false, SizeMb: 1 * Gb, MaxSizeMb: null),
        };

        var result = SqlLimitsEngine.Evaluate(Request(AzureDb(tier, objective, "app"), files: files));

        Assert.Null(result.EditionRow);
        Assert.Equal(
            $"The service objective {objective} describes app only, so no database size is checked against the tier for sibling_a and sibling_b, and with no tier limit stated for {objective}, none is checked for app either.",
            Assert.Single(result.Assumptions, a => a.Key == "database_size_other_databases").Sentence);
    }
}
