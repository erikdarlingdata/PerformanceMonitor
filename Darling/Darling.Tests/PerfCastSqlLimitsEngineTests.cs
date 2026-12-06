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
        IReadOnlyList<IdentityCapacityLink>? identity = null) =>
        new(edition, cpuCount, multiplier, checkPassed, coresNeeded, memoryMb, databases,
            workers ?? [], files ?? [], identity ?? []);

    private static SqlServerEditionInfo Box(int major, string edition) => new(PerfCastPlatform.SqlServer, major, edition);

    [Fact]
    public void EditionWhoseCoreCapIsUnderTheProjectedNeedIsStatedPlainly()
    {
        var result = SqlLimitsEngine.Evaluate(Request(
            Box(16, "Standard Edition (64-bit)"), cpuCount: 16, multiplier: 1.6, coresNeeded: 29.2));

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
        Assert.Equal("At 1.6x queries, CPU needs 30 cores, within the 32 this edition can use.", cores.Sentence);
    }

    [Fact]
    public void AServerWithMoreCpusThanItsEditionCanUseIsAlreadyCrossed()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(15, "Standard Edition (64-bit)"), cpuCount: 32));

        var today = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.EditionCores);
        Assert.True(today.Crossed);
        Assert.Equal("This server has 32 CPUs, and this edition can use 24.", today.Sentence);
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
        const double Tb = 1024d * 1024d;
        var files = new[]
        {
            new DatabaseFileSize("db1", "db1_log", IsLog: true, SizeMb: 2 * Tb, MaxSizeMb: -1),
            new DatabaseFileSize("db1", "db1_data", IsLog: false, SizeMb: 9_000, MaxSizeMb: 10_000),
            new DatabaseFileSize("db1", "db1_data2", IsLog: false, SizeMb: 3 * Tb, MaxSizeMb: null),
        };

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Enterprise Edition (64-bit)"), files: files));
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
    public void ManagedInstanceTierCapsDatabasesAndVcores()
    {
        var mi = new SqlServerEditionInfo(PerfCastPlatform.AzureSqlManagedInstance, null, "GeneralPurpose");
        var result = SqlLimitsEngine.Evaluate(Request(mi, multiplier: 2, coresNeeded: 96, databases: 100));

        var dbs = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabasesPerInstance);
        Assert.Equal(100, dbs.Limit.Value);
        Assert.True(dbs.Crossed);

        var cores = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.EditionCores);
        Assert.Equal("At 2x queries, CPU needs 96 cores, and this tier can use 80.", cores.Sentence);
    }

    [Fact]
    public void EditionMemoryIsTheBufferPoolCap()
    {
        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Web Edition (64-bit)"), memoryMb: 70_000));

        var memory = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.EditionMemory);
        Assert.Equal(64 * 1024, memory.Limit.Value);
        Assert.True(memory.Crossed);
    }

    [Fact]
    public void IdentityColumnsAreLinkedFromTheirExistingProjection()
    {
        var runsOut = new DateTime(2027, 3, 1, 0, 0, 0, DateTimeKind.Utc);
        var link = new IdentityCapacityLink("sales", "dbo", "orders", "order_id", 87.5, runsOut);

        var result = SqlLimitsEngine.Evaluate(Request(Box(16, "Standard Edition (64-bit)"), identity: [link]));

        var id = Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.IdentityColumn);
        Assert.Equal(87.5, id.Used);
        Assert.Equal(runsOut, id.ReachedAtUtc);
        Assert.False(id.Crossed);
        Assert.Equal("The identity column sales.dbo.orders.order_id is 87.5% used, projected to run out on 2027-03-01 (from get_identity_capacity).", id.Sentence);
    }
}
