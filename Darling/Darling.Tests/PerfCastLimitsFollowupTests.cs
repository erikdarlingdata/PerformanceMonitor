/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using PerformanceMonitor.Analysis.PerfCast;
using Xunit;

namespace Darling.Tests;

/// <summary>#10793: the PerfCast limits engine's follow-ups to #10651, on seeded requests.</summary>
public sealed class PerfCastLimitsFollowupEngineTests
{
    private const double Gb = 1024d;

    private static SqlLimitsRequest Request(SqlServerEditionInfo edition, DatabaseFileSize[] files, int? cpuCount = null, double? coresNeeded = null,
        int? sockets = null, int? coresPerSocket = null, string? virtualMachineType = null) =>
        new(edition, cpuCount, 1, true, coresNeeded, null, null, [], files, [], sockets, coresPerSocket, virtualMachineType);

    private static SqlServerEditionInfo Standard2022 => new(PerfCastPlatform.SqlServer, 16, "Standard Edition (64-bit)");

    [Fact]
    public void AzurePredecessorFiles_WithNoMaxSizeOrNoUsedSpace_ClaimNothing_AndAreNotCountedAsCappedByTheDatabaseOrUnmeasured()
    {
        /* The database the BC_DC_16 objective describes was created after its newest file rows, so its files may be a dropped database's.
           A file with no max size of its own is not said to fall under its database's size limit, and a file whose growth is disabled with
           no used space collected says only that its size is not known, never that it cannot grow past its old size. */
        var files = new[]
        {
            new DatabaseFileSize("app", "app_nomax", IsLog: false, SizeMb: 10 * Gb, MaxSizeMb: null),
            new DatabaseFileSize("app", "app_frozen", IsLog: false, SizeMb: 8_000, MaxSizeMb: -1, UsedSizeMb: null, GrowthDisabled: true),
        };
        var edition = new SqlServerEditionInfo(PerfCastPlatform.AzureSqlDatabase, null, "Business Critical", 5, "BC_DC_16", "app", FilesPredateDatabase: true);
        var result = SqlLimitsEngine.Evaluate(Request(edition, files));

        Assert.DoesNotContain(result.Assumptions, a => a.Key == "file_cap_not_applicable");
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "file_used_not_collected");
        var frozen = Assert.Single(result.Findings, f => f.Subject == "app app_frozen");
        Assert.True(frozen.UseUnknown);
        Assert.False(frozen.Crossed);
        Assert.Equal("The data file app_frozen in app was collected before the database now under that name was created, so its size is not known.", frozen.Sentence);
        Assert.True(Assert.Single(result.Findings, f => f.Kind == SqlLimitKind.DatabaseSize).UseUnknown);

        /* The same files of a database created before them keep both assumptions. */
        var current = SqlLimitsEngine.Evaluate(Request(edition with { FilesPredateDatabase = false }, files));
        Assert.Contains(current.Assumptions, a => a.Key == "file_cap_not_applicable");
        Assert.Contains(current.Assumptions, a => a.Key == "file_used_not_collected");
    }

    [Fact]
    public void AVirtualMachinesLimitThatIsOnlyAnUpperBound_SaysAtMostInItsBasis_AndANeedWithNoVerdictKeepsUsedAtZero()
    {
        /* 8 sockets showing 4 logical CPUs on Standard (24 cores, 4 sockets): the socket size in logical CPUs is not known, so 24 logical
           CPUs is only the most the limit can be, which the limit's basis says as the sentence does. */
        foreach (var need in new[] { 3d, 6d })
        {
            var result = SqlLimitsEngine.Evaluate(Request(Standard2022, [], cpuCount: 4, coresNeeded: need, sockets: 8, coresPerSocket: 4, virtualMachineType: "HYPERVISOR"));
            var cores = Assert.Single(result.Findings, f => f.Subject == "cores needed");
            Assert.Equal("logical CPUs", cores.Limit.Unit);
            Assert.Equal(24d, cores.Limit.Value);
            Assert.StartsWith("at most ", cores.Limit.Basis, StringComparison.Ordinal);
            Assert.Contains("at most 24 logical CPUs", cores.Sentence, StringComparison.Ordinal);
            /* A need with no verdict carries 0 as its use, not the need (UseUnknown's contract). */
            Assert.Equal(need > 4 ? 0d : need, cores.Used);
            Assert.Equal(need > 4, cores.UseUnknown);
        }

        /* A virtual machine whose socket size is known keeps the plain basis. */
        var known = SqlLimitsEngine.Evaluate(Request(Standard2022, [], cpuCount: 16, coresNeeded: 6, sockets: 4, coresPerSocket: 4, virtualMachineType: "HYPERVISOR"));
        Assert.DoesNotContain("at most", Assert.Single(known.Findings, f => f.Subject == "cores needed").Limit.Basis, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(null, 6d)]
    [InlineData(6, 5d)]
    public void AVirtualMachineWithNoKnownSocketSize_NeedingMoreThanTheSocketsTheEditionCanUse_GetsNoVerdict(int? cpuCount, double need)
    {
        /* 8 sockets on Standard (24 cores, 4 sockets), with no logical CPU count or with 6 logical CPUs for the 8 sockets: the 4 sockets
           the edition can use may hold as few as 4 logical CPUs, so a need over 4 may pass the limit and is not said to be within it. */
        var result = SqlLimitsEngine.Evaluate(Request(Standard2022, [], cpuCount: cpuCount, coresNeeded: need, sockets: 8, coresPerSocket: 4, virtualMachineType: "HYPERVISOR"));
        var cores = Assert.Single(result.Findings, f => f.Subject == "cores needed");
        Assert.True(cores.UseUnknown);
        Assert.False(cores.Crossed);
        Assert.Equal(0d, cores.Used);
        Assert.Contains("the 4 sockets this edition can use may hold as few as 4 logical CPUs and at most 24", cores.Sentence, StringComparison.Ordinal);
        Assert.Contains(result.Assumptions, a => a.Key == "edition_cores_needed_vm_socket_size_unknown");
    }

    [Fact]
    public void AVirtualMachineWithNoLogicalCpuCount_NeedingNoMoreThanTheSocketsTheEditionCanUse_IsWithinTheLimit()
    {
        /* Every socket holds at least one logical CPU, so a need of 4 on the 4 sockets Standard can use is surely within its limit. */
        var result = SqlLimitsEngine.Evaluate(Request(Standard2022, [], cpuCount: null, coresNeeded: 4, sockets: 8, coresPerSocket: 4, virtualMachineType: "HYPERVISOR"));
        var cores = Assert.Single(result.Findings, f => f.Subject == "cores needed");
        Assert.False(cores.UseUnknown);
        Assert.False(cores.Crossed);
        Assert.Equal(4d, cores.Used);
        Assert.DoesNotContain(result.Assumptions, a => a.Key == "edition_cores_needed_vm_socket_size_unknown");
    }
}
