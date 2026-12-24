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
using System.IO;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>Pure-function pins for the #4214 store host profile: one per platform branch of the RAM/cgroup
/// resolution (ruling 2/10), the managed-block line detection, and the four-way verdict classification.</summary>
public sealed class DarlingStoreHostProfileTests
{
    /* ---------------------------- /proc/meminfo (ruling 2/10: pure over TEXT) ---------------------------- */

    [Fact]
    public void ParseProcMeminfoTotalBytes_ReadsMemTotalKbAsBytes()
    {
        const string meminfo = "MemTotal:       16384000 kB\nMemFree:         1000000 kB\n";
        Assert.Equal(16384000L * 1024, DarlingStoreHostProfile.ParseProcMeminfoTotalBytes(meminfo));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("MemFree: 1000 kB\n")]
    [InlineData("MemTotal: notanumber kB\n")]
    public void ParseProcMeminfoTotalBytes_ReturnsNullWhenUnreadable(string? meminfo)
    {
        Assert.Null(DarlingStoreHostProfile.ParseProcMeminfoTotalBytes(meminfo));
    }

    /* -------------------------------------- cgroup v2 memory.max -------------------------------------- */

    [Fact]
    public void ParseCgroupV2MemoryMaxBytes_ParsesARealLimit()
    {
        Assert.Equal(2147483648L, DarlingStoreHostProfile.ParseCgroupV2MemoryMaxBytes("2147483648\n"));
    }

    [Theory]
    [InlineData("max")]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("not-a-number")]
    public void ParseCgroupV2MemoryMaxBytes_MaxOrUnreadableMeansNoLimit(string? text)
    {
        Assert.Null(DarlingStoreHostProfile.ParseCgroupV2MemoryMaxBytes(text));
    }

    /* --------------------------- cgroup v1 memory.limit_in_bytes (the sentinel) --------------------------- */

    [Fact]
    public void ParseCgroupV1MemoryLimitBytes_ParsesARealLimit()
    {
        Assert.Equal(1073741824L, DarlingStoreHostProfile.ParseCgroupV1MemoryLimitBytes("1073741824\n"));
    }

    [Theory]
    [InlineData("9223372036854771712")]
    [InlineData("9223372036854775807")]
    public void ParseCgroupV1MemoryLimitBytes_NearLongMaxValueMeansNoLimit(string text)
    {
        Assert.Null(DarlingStoreHostProfile.ParseCgroupV1MemoryLimitBytes(text));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("0")]
    [InlineData("-5")]
    public void ParseCgroupV1MemoryLimitBytes_UnreadableOrNonPositiveIsNull(string? text)
    {
        Assert.Null(DarlingStoreHostProfile.ParseCgroupV1MemoryLimitBytes(text));
    }

    /* --------------------------------- effective limit + containerization --------------------------------- */

    [Fact]
    public void ComputeEffectiveMemoryLimitBytes_TakesTheSmallerCgroupCeiling()
    {
        Assert.Equal(2_000_000_000L, DarlingStoreHostProfile.ComputeEffectiveMemoryLimitBytes(8_000_000_000L, 2_000_000_000L));
    }

    [Fact]
    public void ComputeEffectiveMemoryLimitBytes_NoLimitMeansTotalRam()
    {
        Assert.Equal(8_000_000_000L, DarlingStoreHostProfile.ComputeEffectiveMemoryLimitBytes(8_000_000_000L, null));
    }

    [Fact]
    public void ComputeEffectiveMemoryLimitBytes_ACgroupLimitAboveTotalRamIsIgnored()
    {
        Assert.Equal(8_000_000_000L, DarlingStoreHostProfile.ComputeEffectiveMemoryLimitBytes(8_000_000_000L, 64_000_000_000L));
    }

    [Fact]
    public void IsContainerized_TrueOnAFiniteCgroupLimit()
    {
        Assert.True(DarlingStoreHostProfile.IsContainerized(2_000_000_000L, null));
    }

    [Fact]
    public void IsContainerized_TrueOnTheDotnetEnvVarEvenWithoutACgroupLimit()
    {
        Assert.True(DarlingStoreHostProfile.IsContainerized(null, "true"));
    }

    [Fact]
    public void IsContainerized_FalseOnBareMetal()
    {
        Assert.False(DarlingStoreHostProfile.IsContainerized(null, null));
    }

    /* -------------------------------------- managed-block line detection -------------------------------------- */

    [Fact]
    public void IsLineInsideManagedBlock_TrueForAContentLineInsideTheBlock()
    {
        var conf = "shared_buffers = 128MB\n"
            + "\n"
            + PerformanceMonitor.Darling.Service.DarlingManagedPostgres.ConfMarkerV3 + "\n"
            + "shared_buffers = 1024MB\n"
            + "effective_cache_size = 3072MB\n"
            + "\n"
            + "# an operator's own line, after the block\n"
            + "work_mem = 999MB\n";

        // line 4 = "shared_buffers = 1024MB" (1-based)
        Assert.True(DarlingStoreHostProfile.IsLineInsideManagedBlock(conf, 4));
        Assert.True(DarlingStoreHostProfile.IsLineInsideManagedBlock(conf, 5));
    }

    [Fact]
    public void IsLineInsideManagedBlock_FalseForALineAfterTheBlocksBlankTerminator()
    {
        var conf = "\n"
            + PerformanceMonitor.Darling.Service.DarlingManagedPostgres.ConfMarkerV3 + "\n"
            + "shared_buffers = 1024MB\n"
            + "\n"
            + "work_mem = 999MB\n";

        // line 5 = "work_mem = 999MB", spliced in after the blank line that ends the v3 block
        Assert.False(DarlingStoreHostProfile.IsLineInsideManagedBlock(conf, 5));
    }

    [Fact]
    public void IsLineInsideManagedBlock_FalseWhenNoMarkerPrecedesTheLine()
    {
        var conf = "shared_buffers = 128MB\nwork_mem = 4MB\n";
        Assert.False(DarlingStoreHostProfile.IsLineInsideManagedBlock(conf, 2));
    }

    /* ---------------------------- file attribution with darling-managed.conf (#4215) ---------------------------- */

    /// <summary>A fresh managed store's layout since #4215, recorded from a real one: initdb's
    /// own lines, the versioned blocks, and the include of <c>darling-managed.conf</c> as the LAST line of
    /// <c>postgresql.conf</c>, with the managed file carrying the same keys again. Lines (1-based):
    /// postgresql.conf 1 shared_buffers, 2 timezone, 3 log_timezone, 5 v3 marker, 6 shared_buffers, 8 v9
    /// marker, 9 timezone, 11 the include (+ <paramref name="postgresqlConfTail"/> after it);
    /// darling-managed.conf 2 shared_buffers, 3 timezone.</summary>
    private static string WriteFreshManagedStoreLayout(string postgresqlConfTail = "")
    {
        var dataDirectory = Directory.CreateTempSubdirectory("darling-attribution-").FullName;
        File.WriteAllText(Path.Combine(dataDirectory, "postgresql.conf"),
            "shared_buffers = 128MB\n"
            + "timezone = 'America/New_York'\n"
            + "log_timezone = 'America/New_York'\n"
            + "\n"
            + DarlingManagedPostgres.ConfMarkerV3 + "\n"
            + "shared_buffers = 1024MB\n"
            + "\n"
            + DarlingManagedPostgres.ConfMarkerV9 + "\n"
            + "timezone = 'UTC'\n"
            + "\n"
            + ManagedConfFile.IncludeLine + "\n"
            + postgresqlConfTail);
        File.WriteAllText(Path.Combine(dataDirectory, ManagedConfFile.FileName),
            "# Managed by PerformanceMonitor Darling -- generated fresh on every start (#4215).\n"
            + "shared_buffers = '1024MB'\n"
            + "timezone = 'UTC'\n");
        File.WriteAllText(Path.Combine(dataDirectory, "postgresql.auto.conf"),
            "# Do not edit this file manually!\n# It will be overwritten by the ALTER SYSTEM command.\n");
        return dataDirectory;
    }

    [Fact]
    public void AttributeManagedSetting_ALineInDarlingManagedConfIsManaged_NotAnOverride()
    {
        /* #4215: before the fix, the included-file branch classified EVERY winning line outside
           postgresql.conf as an operator override -- darling-managed.conf included -- so a store nobody had
           touched stored OperatorOverride for all eight sizing keys and timezone. */
        var dataDirectory = WriteFreshManagedStoreLayout();
        try
        {
            var sharedBuffers = DarlingStoreHostProfile.AttributeManagedSetting(dataDirectory, "shared_buffers");
            Assert.Equal(ConfSettingOrigin.ManagedBlock, sharedBuffers.Origin);
            Assert.EndsWith(ManagedConfFile.FileName, sharedBuffers.File, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(2, sharedBuffers.Line);
            Assert.Equal("1024MB", sharedBuffers.RawValue);
            Assert.Equal(HostSettingVerdict.Matches, DarlingStoreHostProfile.ClassifyVerdict(sharedBuffers, 1024, 1024).Verdict);

            var timezone = DarlingStoreHostProfile.AttributeManagedSetting(dataDirectory, "timezone");
            Assert.Equal(ConfSettingOrigin.ManagedBlock, timezone.Origin);
            Assert.EndsWith(ManagedConfFile.FileName, timezone.File, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(3, timezone.Line);
            Assert.Equal(HostSettingVerdict.Matches, DarlingStoreHostProfile.ClassifyValueVerdict(timezone, "UTC").Verdict);

            /* The file-identity check is not a blanket "managed": initdb's own line for a key the service
               never sets is still what it always was. */
            var logTimezone = DarlingStoreHostProfile.AttributeManagedSetting(dataDirectory, "log_timezone");
            Assert.Equal(ConfSettingOrigin.OperatorOverride, logTimezone.Origin);
            Assert.Equal(3, logTimezone.Line);
        }
        finally
        {
            DarlingManagedPostgresTests.TryDeleteRecursive(dataDirectory);
        }
    }

    [Fact]
    public void AttributeManagedSetting_APinAfterTheManagedIncludeOrAnOperatorsOwnIncludeStaysAnOverride()
    {
        /* The two places darling-managed.conf's own header tells an operator to pin a value: a line after the
           include in postgresql.conf, and (by the same rule) any include of their own. Both still win over the
           managed file, and both must still read as overrides. */
        var dataDirectory = WriteFreshManagedStoreLayout(
            "shared_buffers = 2GB\n"
            + "include 'operator-pins.conf'\n");
        try
        {
            File.WriteAllText(Path.Combine(dataDirectory, "operator-pins.conf"), "timezone = 'Europe/Paris'\n");

            var sharedBuffers = DarlingStoreHostProfile.AttributeManagedSetting(dataDirectory, "shared_buffers");
            Assert.Equal(ConfSettingOrigin.OperatorOverride, sharedBuffers.Origin);
            Assert.EndsWith("postgresql.conf", sharedBuffers.File, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(12, sharedBuffers.Line);

            var timezone = DarlingStoreHostProfile.AttributeManagedSetting(dataDirectory, "timezone");
            Assert.Equal(ConfSettingOrigin.OperatorOverride, timezone.Origin);
            Assert.EndsWith("operator-pins.conf", timezone.File, StringComparison.OrdinalIgnoreCase);
        }
        finally
        {
            DarlingManagedPostgresTests.TryDeleteRecursive(dataDirectory);
        }
    }

    /* ------------------- a fresh install on a small host, from the real writers (#11613) ------------------- */

    /// <summary>RAM of a 2 GB virtual machine as the host reports it, one MB short of 2 GiB: min(25%, 1 GB) of it
    /// is 511 MB, the figure the rehearsal install wrote. Under 4 GB the sizing is below its 1 GB cap.</summary>
    private const long SmallHostRamBytes = 2L * 1024 * 1024 * 1024 - 1024 * 1024;

    /// <summary>Lays a data directory out the way a fresh install ends up after its first start: initdb's stock
    /// line, the service's own v3 and v5 blocks (<c>shared_buffers</c> written in both, by the real builders), then
    /// the real <see cref="ManagedConfMigration.Rewrite"/> and the managed file the migration renders from the
    /// values in force. <paramref name="operatorTail"/> goes after the migrated <c>postgresql.conf</c>.</summary>
    private static string WriteFreshInstallOnSmallHost(string operatorTail = "")
    {
        var inputs = new ManagedConfFile.RenderInputs(
            FormulaVersion: ManagedConfFile.CurrentFormulaVersion, Platform: "windows", RamBytes: SmallHostRamBytes,
            RamAuthoritative: true, ProcessorCount: 2, HypertableCount: 42, PostgresMajor: 18,
            DataVolumeFreeBytes: 100_000_000_000L, DataVolumeTotalBytes: 500_000_000_000L, DataVolumeAuthoritative: true,
            Port: 5432, EffectivePreloadList: null);
        var derived = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (_, name, value) in DarlingManagedPostgres.ParseConfText(ManagedConfFile.RenderBody(inputs)))
        {
            derived[name] = value;
        }

        var legacyConf =
            "shared_buffers = 128MB\t\t\t# min 128kB\n"
            + DarlingManagedPostgres.BuildMemorySizingConfAppend(SmallHostRamBytes)
            + DarlingManagedPostgres.BuildColocatedSizingConfAppend(SmallHostRamBytes);
        var rewrite = ManagedConfMigration.Rewrite(legacyConf, derived, inputs.Port);

        var dataDirectory = Directory.CreateTempSubdirectory("darling-11613-").FullName;
        File.WriteAllText(Path.Combine(dataDirectory, "postgresql.conf"), rewrite.NewConfText + operatorTail);
        File.WriteAllText(Path.Combine(dataDirectory, ManagedConfFile.FileName), ManagedConfFile.RenderWithValues(inputs, derived));
        File.WriteAllText(Path.Combine(dataDirectory, "postgresql.auto.conf"),
            "# Do not edit this file manually!\n# It will be overwritten by the ALTER SYSTEM command.\n");
        return dataDirectory;
    }

    [Fact]
    public void AttributeManagedSetting_ASmallHostsOwnSharedBuffersWritesAreManaged_NotAnOverride()
    {
        /* #11613: the migration judged a v3 or v5 shared_buffers below the 1 GB cap (any host under 4 GB RAM) to be a
           hand edit, so it left the product's own lines in postgresql.conf, outside every block, and the settings
           check then WARNed "overridden" on a store nobody had touched. */
        var dataDirectory = WriteFreshInstallOnSmallHost();
        try
        {
            var attribution = DarlingStoreHostProfile.AttributeManagedSetting(dataDirectory, "shared_buffers");
            Assert.True(
                attribution.Origin == ConfSettingOrigin.ManagedBlock,
                $"shared_buffers read as {attribution.Origin} at {attribution.File}:{attribution.Line} = {attribution.RawValue}");
            Assert.EndsWith(ManagedConfFile.FileName, attribution.File, StringComparison.OrdinalIgnoreCase);
        }
        finally
        {
            DarlingManagedPostgresTests.TryDeleteRecursive(dataDirectory);
        }
    }

    [Fact]
    public void AttributeManagedSetting_ASmallHostWithAnOperatorLineAfterTheManagedBlocksStaysAnOverride()
    {
        /* The same fresh layout with the operator's own line after it: still a real override (#11613's fix must not
           turn the check off). */
        var dataDirectory = WriteFreshInstallOnSmallHost("\nshared_buffers = 2GB\n");
        try
        {
            var attribution = DarlingStoreHostProfile.AttributeManagedSetting(dataDirectory, "shared_buffers");
            Assert.Equal(ConfSettingOrigin.OperatorOverride, attribution.Origin);
            Assert.Equal("2GB", attribution.RawValue);
        }
        finally
        {
            DarlingManagedPostgresTests.TryDeleteRecursive(dataDirectory);
        }
    }

    /// <summary>A store the unfixed migration already went through (#11613): the product's own shared_buffers line sits
    /// below the include line, in postgresql.conf, with the value the service renders. Built from the real writers,
    /// then the line appended where the migration left it. Returns the attribution plus the rendered value in MB.</summary>
    private static (ConfSettingAttribution Attribution, long RenderedMb, string RenderedText) AttributeLeftoverLine(string lineValue)
    {
        var renderedText = ManagedConfFileRenderedSharedBuffers();
        var dataDirectory = WriteFreshInstallOnSmallHost("\nshared_buffers = " + lineValue + "\n");
        try
        {
            var renderedMb = long.Parse(renderedText.Replace("MB", "", StringComparison.Ordinal), CultureInfo.InvariantCulture);
            return (DarlingStoreHostProfile.AttributeManagedSetting(dataDirectory, "shared_buffers"), renderedMb, renderedText);
        }
        finally
        {
            DarlingManagedPostgresTests.TryDeleteRecursive(dataDirectory);
        }
    }

    private static string ManagedConfFileRenderedSharedBuffers()
    {
        var derivedMb = DarlingManagedPostgres.DeriveMemorySettings(SmallHostRamBytes).SharedBuffersMb;
        return derivedMb.ToString(CultureInfo.InvariantCulture) + "MB";
    }

    [Fact]
    public void ClassifyVerdict_ALeftoverLineWithTheManagedValue_IsNotAnOverride()
    {
        /* #11613: 511MB, the value the service renders for a 2 GB host, on a line below the include. pg_settings reports
           it in 8kB pages, so the compare goes through the same unit normalization the live read uses. */
        var (attribution, renderedMb, renderedText) = AttributeLeftoverLine(ManagedConfFileRenderedSharedBuffers());
        Assert.Equal(ConfSettingOrigin.OperatorOverride, attribution.Origin);
        Assert.Equal(renderedText, attribution.RawValue);

        var inForce = DarlingStoreHostProfile.NormalizePgSetting((renderedMb * 1024 / 8).ToString(CultureInfo.InvariantCulture), "8kB");
        var (source, verdict) = DarlingStoreHostProfile.ClassifyVerdict(attribution, inForce ?? long.MinValue, renderedMb);

        Assert.Equal(HostSettingVerdict.Matches, verdict);
        Assert.Contains("postgresql.conf", source, StringComparison.Ordinal);
        Assert.DoesNotContain("operator override", source, StringComparison.Ordinal);
    }

    [Fact]
    public void ClassifyVerdict_ALeftoverLineWithAnotherValue_StaysAnOverride()
    {
        /* The same layout, but the line pins a value that is not the rendered one (the host's RAM changed after the
           line was written, or an operator typed it). */
        var (attribution, renderedMb, _) = AttributeLeftoverLine("2GB");
        Assert.Equal(ConfSettingOrigin.OperatorOverride, attribution.Origin);

        var inForce = DarlingStoreHostProfile.NormalizePgSetting("2097152", "kB");
        var (_, verdict) = DarlingStoreHostProfile.ClassifyVerdict(attribution, inForce ?? long.MinValue, renderedMb);

        Assert.Equal(HostSettingVerdict.OperatorOverride, verdict);
    }

    [Fact]
    public void ClassifyVerdict_AnIncludeAlsoNamedPostgresqlConfWithTheManagedValue_StaysAnOverride()
    {
        /* #11628: an operator's include that is also called postgresql.conf, in another folder, is not the data
           directory's own postgresql.conf. A bare file name cannot tell them apart, so the leftover-line rule read
           this include's pin as the managed value and called it Matches. The full path tells them apart. */
        var renderedText = ManagedConfFileRenderedSharedBuffers();
        var dataDirectory = WriteFreshInstallOnSmallHost("\ninclude 'conf.d/postgresql.conf'\n");
        try
        {
            Directory.CreateDirectory(Path.Combine(dataDirectory, "conf.d"));
            File.WriteAllText(Path.Combine(dataDirectory, "conf.d", "postgresql.conf"), "shared_buffers = " + renderedText + "\n");

            var attribution = DarlingStoreHostProfile.AttributeManagedSetting(dataDirectory, "shared_buffers");
            Assert.Equal(ConfSettingOrigin.OperatorOverride, attribution.Origin);
            Assert.Equal(renderedText, attribution.RawValue);
            Assert.Equal(
                Path.GetFullPath(Path.Combine(dataDirectory, "conf.d", "postgresql.conf")),
                Path.GetFullPath(attribution.File!),
                ignoreCase: true);

            var renderedMb = long.Parse(renderedText.Replace("MB", "", StringComparison.Ordinal), CultureInfo.InvariantCulture);
            var (source, verdict) = DarlingStoreHostProfile.ClassifyVerdict(attribution, renderedMb, renderedMb);

            Assert.Equal(HostSettingVerdict.OperatorOverride, verdict);
            Assert.StartsWith("operator override", source, StringComparison.Ordinal);
        }
        finally
        {
            DarlingManagedPostgresTests.TryDeleteRecursive(dataDirectory);
        }
    }

    /* -------------------------------------------- verdict classification -------------------------------------------- */

    [Fact]
    public void ClassifyVerdict_ManagedBlockMatchingDerivedValueIsMatches()
    {
        var attribution = new PerformanceMonitor.Darling.Service.ConfSettingAttribution(
            PerformanceMonitor.Darling.Service.ConfSettingOrigin.ManagedBlock, "postgresql.conf", 42, "1024MB");
        var (_, verdict) = DarlingStoreHostProfile.ClassifyVerdict(attribution, 1024, 1024);
        Assert.Equal(HostSettingVerdict.Matches, verdict);
    }

    [Fact]
    public void ClassifyVerdict_ManagedBlockDisagreeingWithDerivedValueIsStale()
    {
        var attribution = new PerformanceMonitor.Darling.Service.ConfSettingAttribution(
            PerformanceMonitor.Darling.Service.ConfSettingOrigin.ManagedBlock, "postgresql.conf", 42, "512MB");
        var (_, verdict) = DarlingStoreHostProfile.ClassifyVerdict(attribution, 512, 2048);
        Assert.Equal(HostSettingVerdict.StaleAfterHardwareChange, verdict);
    }

    private const long Gb = 1024L * 1024 * 1024;

    private static HostSettingVerdict WalVerdictAfterWriteAndLaterReading(long freeAtWrite, long freeAtCheck)
    {
        /* What the service start wrote, then what a later check derives from a later reading of the volume. */
        var stored = DarlingManagedPostgres.DeriveWalSettings(freeAtWrite).MaxWalSizeMb;
        var rawDerived = DarlingManagedPostgres.DeriveWalSettings(freeAtCheck).MaxWalSizeMb;
        var derived = DarlingStoreHostProfile.ApplyWalDriftTolerance("max_wal_size", rawDerived, stored, freeAtCheck);
        var attribution = new PerformanceMonitor.Darling.Service.ConfSettingAttribution(
            PerformanceMonitor.Darling.Service.ConfSettingOrigin.ManagedBlock, "darling-managed.conf", 25, $"{stored}MB");
        return DarlingStoreHostProfile.ClassifyVerdict(attribution, stored, derived).Verdict;
    }

    /// <summary>#5459: a volume a few hundred MB either side of a ladder edge (16, 32, 64, 128 GB free) must not
    /// read stale on a store nobody touched. The plant is the churn a busy runner puts on the free-space reading
    /// between the write and the check; the unmodified comparison (derived straight from the later reading) is
    /// asserted to read stale for the same plant, so the test fails on the old shape.</summary>
    [Theory]
    [InlineData(16, 300)]
    [InlineData(32, 300)]
    [InlineData(64, 1024)]
    [InlineData(128, 2048)]
    public void WalSizeVerdict_FreeSpaceChurnAcrossARungEdgeStillMatches(long edgeGb, long churnMb)
    {
        var edge = edgeGb * Gb;
        var churn = churnMb * 1024L * 1024;

        /* Written just above the edge, checked just below it, and the other way round. */
        Assert.NotEqual(
            DarlingManagedPostgres.DeriveWalSettings(edge + churn).MaxWalSizeMb,
            DarlingManagedPostgres.DeriveWalSettings(edge - churn).MaxWalSizeMb);

        Assert.Equal(HostSettingVerdict.Matches, WalVerdictAfterWriteAndLaterReading(edge + churn, edge - churn));
        Assert.Equal(HostSettingVerdict.Matches, WalVerdictAfterWriteAndLaterReading(edge - churn, edge + churn));

        /* The old shape: the same plant compared without the tolerance reads stale. */
        var stored = DarlingManagedPostgres.DeriveWalSettings(edge + churn).MaxWalSizeMb;
        var oldDerived = DarlingManagedPostgres.DeriveWalSettings(edge - churn).MaxWalSizeMb;
        var attribution = new PerformanceMonitor.Darling.Service.ConfSettingAttribution(
            PerformanceMonitor.Darling.Service.ConfSettingOrigin.ManagedBlock, "darling-managed.conf", 25, $"{stored}MB");
        Assert.Equal(
            HostSettingVerdict.StaleAfterHardwareChange,
            DarlingStoreHostProfile.ClassifyVerdict(attribution, stored, oldDerived).Verdict);
    }

    /// <summary>#5459: the tolerance is a band, not a switch-off. Headroom that halved or doubled (the rung moves
    /// by one or more steps away from the band) still reads stale, at every edge and in both directions.</summary>
    [Theory]
    [InlineData(20, 10)]
    [InlineData(10, 20)]
    [InlineData(40, 16)]
    [InlineData(16, 40)]
    [InlineData(200, 60)]
    [InlineData(60, 200)]
    [InlineData(300, 20)]
    public void WalSizeVerdict_ARealChangeInHeadroomStillReadsStale(long freeAtWriteGb, long freeAtCheckGb)
    {
        Assert.Equal(
            HostSettingVerdict.StaleAfterHardwareChange,
            WalVerdictAfterWriteAndLaterReading(freeAtWriteGb * Gb, freeAtCheckGb * Gb));
    }

    /// <summary>#5459: only max_wal_size is tolerated, and an unreadable current value never is.</summary>
    [Fact]
    public void WalSizeVerdict_ToleranceAppliesOnlyToMaxWalSizeWithAReadableValue()
    {
        Assert.Equal(1024, DarlingStoreHostProfile.ApplyWalDriftTolerance("shared_buffers", 1024, 2048, 16 * Gb));
        Assert.Equal(1024, DarlingStoreHostProfile.ApplyWalDriftTolerance("max_wal_size", 1024, null, 16 * Gb));
        Assert.Equal(2048, DarlingStoreHostProfile.ApplyWalDriftTolerance("max_wal_size", 1024, 2048, 16 * Gb));
        Assert.Equal(1024, DarlingStoreHostProfile.ApplyWalDriftTolerance("max_wal_size", 1024, 4096, 16 * Gb));
    }

    /// <summary>The verdict a live check reaches for shared_buffers: the target BuildDerivedTargets gives
    /// (derived from the QUANTIZED reading), through the #5716 tolerance, into ClassifyVerdict.</summary>
    private static (HostSettingVerdict Verdict, long Derived) SharedBuffersVerdict(long rawRamBytes, long inForceMb)
    {
        var quantizedTarget = DarlingManagedPostgres.DeriveMemorySettings(
            DarlingManagedPostgres.QuantizeRam(rawRamBytes)).SharedBuffersMb;
        var derived = DarlingStoreHostProfile.ApplySharedBuffersRawReadingTolerance(
            "shared_buffers", quantizedTarget, inForceMb, rawRamBytes);
        var attribution = new PerformanceMonitor.Darling.Service.ConfSettingAttribution(
            PerformanceMonitor.Darling.Service.ConfSettingOrigin.ManagedBlock, "postgresql.conf", 90, $"{inForceMb}MB");
        return (DarlingStoreHostProfile.ClassifyVerdict(attribution, inForceMb, derived).Verdict, derived);
    }

    /// <summary>#5716: a 4 GB host whose OS reports 4092 MB. v5 wrote the RAW derivation (1023 MB); the
    /// quantized target is 1024 MB. Precondition asserts the plant really splits the two derivations.</summary>
    [Fact]
    public void SharedBuffersVerdict_RawReadingGave1023_QuantizedGives1024_1023InForceMatches()
    {
        const long raw = 4092L * 1024 * 1024;
        Assert.Equal(1023, DarlingManagedPostgres.DeriveMemorySettings(raw).SharedBuffersMb);
        Assert.Equal(1024, DarlingManagedPostgres.DeriveMemorySettings(DarlingManagedPostgres.QuantizeRam(raw)).SharedBuffersMb);

        var (verdict, derived) = SharedBuffersVerdict(raw, 1023);

        Assert.Equal(HostSettingVerdict.Matches, verdict);
        Assert.Equal(1023, derived); /* the reported derived figure is the one the verdict matched */
    }

    [Fact]
    public void SharedBuffersVerdict_SameHost_1024InForceMatches()
    {
        var (verdict, derived) = SharedBuffersVerdict(4092L * 1024 * 1024, 1024);

        Assert.Equal(HostSettingVerdict.Matches, verdict);
        Assert.Equal(1024, derived);
    }

    /// <summary>#5716 review: the raw reading drifts with no resize (balloon guests, <c>QuantizeRam</c>'s notes). A
    /// host whose v5 block wrote 1023 MB from 4092 MB and now reads 4088 MB (derivation 1022) is the SAME host:
    /// both readings quantize to 4 GB, so 1023 still reads Matches. With the band reverted to exact equality
    /// against today's raw derivation this fails (1023 != 1022).</summary>
    [Fact]
    public void SharedBuffersVerdict_RawReadingDriftedWithNoResize_1023InForceStillMatches()
    {
        const long wrote = 4092L * 1024 * 1024;
        const long now = 4088L * 1024 * 1024;
        Assert.Equal(1023, DarlingManagedPostgres.DeriveMemorySettings(wrote).SharedBuffersMb);
        Assert.Equal(1022, DarlingManagedPostgres.DeriveMemorySettings(now).SharedBuffersMb);
        Assert.Equal(DarlingManagedPostgres.QuantizeRam(wrote), DarlingManagedPostgres.QuantizeRam(now));

        var (verdict, derived) = SharedBuffersVerdict(now, 1023);

        Assert.Equal(HostSettingVerdict.Matches, verdict);
        Assert.Equal(1023, derived);
    }

    /// <summary>#5716 review: a 3 GB host (768 MB written) resized to 4 GB is a real change and reads stale.</summary>
    [Fact]
    public void SharedBuffersVerdict_FourGbHostWith768FromAThreeGbHost_IsStale()
    {
        Assert.Equal(768, DarlingManagedPostgres.DeriveMemorySettings(3L * 1024 * 1024 * 1024).SharedBuffersMb);

        var (verdict, derived) = SharedBuffersVerdict(4L * 1024 * 1024 * 1024, 768);

        Assert.Equal(HostSettingVerdict.StaleAfterHardwareChange, verdict);
        Assert.Equal(1024, derived);
    }

    /// <summary>#5716 review: the 4 GB bucket is 3.5 GB through 4.5 GB minus a byte. The reading at each end
    /// reads Matches against its own derivation; the band is the bucket's, so one byte past either end moves to
    /// the neighbouring bucket and the figure for the far end no longer fits.</summary>
    [Fact]
    public void SharedBuffersVerdict_BucketEdges_AreInsideTheBandAndOneBytePastIsNot()
    {
        const long gb = 1024L * 1024 * 1024;
        var (lowest, highest) = DarlingManagedPostgres.QuantizedRamBucket(4 * gb);
        Assert.Equal(4 * gb - gb / 2, lowest);
        Assert.Equal(4 * gb + gb / 2 - 1, highest);
        Assert.Equal(4 * gb, DarlingManagedPostgres.QuantizeRam(lowest));
        Assert.Equal(4 * gb, DarlingManagedPostgres.QuantizeRam(highest));
        Assert.Equal(3 * gb, DarlingManagedPostgres.QuantizeRam(lowest - 1));
        Assert.Equal(5 * gb, DarlingManagedPostgres.QuantizeRam(highest + 1));

        var lowestMb = DarlingManagedPostgres.DeriveMemorySettings(lowest).SharedBuffersMb;
        var highestMb = DarlingManagedPostgres.DeriveMemorySettings(highest).SharedBuffersMb;
        Assert.Equal(896, lowestMb);
        Assert.Equal(1024, highestMb);

        /* Reading at the bucket's lowest end: its own derivation (896) is in force. */
        Assert.Equal((HostSettingVerdict.Matches, 896L), SharedBuffersVerdict(lowest, lowestMb));
        /* Reading at the bucket's highest end: the capped 1024 is in force. */
        Assert.Equal((HostSettingVerdict.Matches, 1024L), SharedBuffersVerdict(highest, highestMb));

        /* One MB under the lowest derivation (what a 3.5 GB - 1 byte reading would have written) is stale. */
        Assert.Equal(HostSettingVerdict.StaleAfterHardwareChange, SharedBuffersVerdict(lowest, lowestMb - 1).Verdict);
        /* One byte under the bucket is a 3 GB host: its band tops out at 895 MB, so 896 is stale there. */
        Assert.Equal(HostSettingVerdict.StaleAfterHardwareChange, SharedBuffersVerdict(lowest - 1, 896).Verdict);
        /* One byte over is a 5 GB host; the cap makes the band 1024 only, so 1023 is stale. */
        Assert.Equal(HostSettingVerdict.StaleAfterHardwareChange, SharedBuffersVerdict(highest + 1, 1023).Verdict);
    }

    /// <summary>#5716: a 2 GB host moved to 4 GB keeps v5's 512 MB, below the 4 GB bucket's band.</summary>
    [Fact]
    public void SharedBuffersVerdict_FourGbHostWith512FromATwoGbHost_IsStale()
    {
        var (verdict, derived) = SharedBuffersVerdict(4092L * 1024 * 1024, 512);

        Assert.Equal(HostSettingVerdict.StaleAfterHardwareChange, verdict);
        Assert.Equal(1024, derived);
    }

    /// <summary>#5716: the tolerance is shared_buffers-only and needs a readable current value, so every other
    /// setting's target is untouched.</summary>
    [Fact]
    public void SharedBuffersTolerance_LeavesEveryOtherSettingAndAnUnreadableValueAlone()
    {
        const long raw = 4092L * 1024 * 1024;
        Assert.Equal(1024, DarlingStoreHostProfile.ApplySharedBuffersRawReadingTolerance("shared_buffers", 1024, null, raw));
        Assert.Equal(3072, DarlingStoreHostProfile.ApplySharedBuffersRawReadingTolerance("effective_cache_size", 3072, 1023, raw));
        Assert.Equal(1024, DarlingStoreHostProfile.ApplySharedBuffersRawReadingTolerance("work_mem", 1024, 1023, raw));
    }

    /// <summary>#5716: both verdict producers must route their derived target through the tolerance before
    /// ClassifyVerdict. <c>GatherSettingProfilesAsync</c> builds the startup profile (via
    /// <c>GatherStartupProfileAsync</c>, which the worker logs a warning from per stale row) and feeds
    /// <c>--check-settings</c>' first table and <c>get_store_host</c>; <c>ComputeAndStoreManagedConfVerdictsAsync</c>
    /// writes the stored <c>collect.managed_conf_verdicts</c> rows the viewer and MCP roles read. No self-alert
    /// consumes a stale verdict.</summary>
    [Theory]
    [InlineData("GatherSettingProfilesAsync")]
    [InlineData("ComputeAndStoreManagedConfVerdictsAsync")]
    public void SharedBuffersTolerance_IsAppliedBeforeClassifyVerdictByBothVerdictProducers(string member)
    {
        var body = CSharpSourceWalker.StripCommentsAndStrings(
            StartupCommandTimeoutTests.SerialLoopMemberBody("DarlingStoreHostProfile.cs", member));

        var tolerance = body.IndexOf("ApplySharedBuffersRawReadingTolerance(", StringComparison.Ordinal);
        var classify = body.IndexOf("ClassifyVerdict(", StringComparison.Ordinal);
        Assert.True(tolerance >= 0, member + " must call ApplySharedBuffersRawReadingTolerance");
        Assert.True(tolerance < classify, member + " must apply the tolerance before ClassifyVerdict");
    }

    [Fact]
    public void ClassifyVerdict_OperatorOverrideIsAlwaysOperatorOverride()
    {
        var attribution = new PerformanceMonitor.Darling.Service.ConfSettingAttribution(
            PerformanceMonitor.Darling.Service.ConfSettingOrigin.OperatorOverride, "postgresql.auto.conf", 3, "1GB");
        var (source, verdict) = DarlingStoreHostProfile.ClassifyVerdict(attribution, 1024, 1024);
        Assert.Equal(HostSettingVerdict.OperatorOverride, verdict);
        Assert.Contains("postgresql.auto.conf", source, StringComparison.Ordinal);
    }

    [Fact]
    public void ClassifyVerdict_UnsetFallsBackToOperatorOverride()
    {
        var attribution = new PerformanceMonitor.Darling.Service.ConfSettingAttribution(
            PerformanceMonitor.Darling.Service.ConfSettingOrigin.Unset, null, 0, null);
        var (_, verdict) = DarlingStoreHostProfile.ClassifyVerdict(attribution, 0, 1024);
        Assert.Equal(HostSettingVerdict.OperatorOverride, verdict);
    }

    /* ------------------------------ ApplyHandEditOverride (#4215) ------------------------------ */

    [Fact]
    public void ApplyHandEditOverride_StaleAndHandEdited_BecomesOperatorOverride()
    {
        var (source, verdict) = DarlingStoreHostProfile.ApplyHandEditOverride(
            "managed block (darling-managed.conf:3)", HostSettingVerdict.StaleAfterHardwareChange, isHandEdited: true);

        Assert.Equal(HostSettingVerdict.OperatorOverride, verdict);
        Assert.Contains("hand edit", source, StringComparison.Ordinal);
    }

    [Fact]
    public void ApplyHandEditOverride_StaleButNotHandEdited_StaysStale()
    {
        var (source, verdict) = DarlingStoreHostProfile.ApplyHandEditOverride(
            "managed block (darling-managed.conf:3)", HostSettingVerdict.StaleAfterHardwareChange, isHandEdited: false);

        Assert.Equal(HostSettingVerdict.StaleAfterHardwareChange, verdict);
        Assert.Equal("managed block (darling-managed.conf:3)", source);
    }

    [Fact]
    public void ApplyHandEditOverride_MatchesAndHandEdited_StaysMatches()
    {
        // A hand edit that happens to equal the derived value is not evidence of anything wrong.
        var (source, verdict) = DarlingStoreHostProfile.ApplyHandEditOverride(
            "managed block (darling-managed.conf:3)", HostSettingVerdict.Matches, isHandEdited: true);

        Assert.Equal(HostSettingVerdict.Matches, verdict);
        Assert.Equal("managed block (darling-managed.conf:3)", source);
    }

    /* ------------------------------------- FormatSourceForMcp (round-1 review, Medium 1) ------------------------------------- */
    /* Three shapes: a file inside the managed data directory redacts to a directory-relative path, a file
       outside it (an include elsewhere) redacts to the bare file name only, and anything with no SourceFile
       (not-managed / unreadable / not-visible) passes SourceDescription through unchanged — it is already a
       kind word, never a path. */

    [Fact]
    public void FormatSourceForMcp_FileInsideDataDirectory_ReturnsRelativePathNoParentNoRoot()
    {
        var dataDirectory = Path.Combine(Path.GetTempPath(), "pmdarling-test-pgdata");
        var confFile = Path.Combine(dataDirectory, "postgresql.conf");
        var setting = new HostSettingProfile(
            "shared_buffers", "1024MB", 1024, "unused-when-sourcefile-set", "1024MB", 1024,
            HostSettingVerdict.Matches, confFile, 42);

        var source = DarlingStoreHostProfile.FormatSourceForMcp(setting, dataDirectory);

        Assert.Equal("managed block (postgresql.conf:42)", source);
        Assert.DoesNotContain("..", source, StringComparison.Ordinal);
        Assert.DoesNotContain(dataDirectory, source, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void FormatSourceForMcp_ALeftoverLineWithTheManagedValue_IsNotCalledAManagedBlockOrAnOverride()
    {
        /* #11613: the row reads Matches, and a remote caller must still be told the line is outside the managed blocks. */
        var dataDirectory = Path.Combine(Path.GetTempPath(), "pmdarling-test-pgdata");
        var attribution = new ConfSettingAttribution(
            ConfSettingOrigin.OperatorOverride, Path.Combine(dataDirectory, "postgresql.conf"), 8, "511MB");
        Assert.True(DarlingStoreHostProfile.IsManagedValueFromOutsideBlocks(attribution, 511, 511));
        var setting = new HostSettingProfile(
            "shared_buffers", "511MB", 511, "unused-when-sourcefile-set", "511MB", 511,
            HostSettingVerdict.Matches, attribution.File, attribution.Line, LineOutsideManagedBlocks: true);

        var source = DarlingStoreHostProfile.FormatSourceForMcp(setting, dataDirectory);

        Assert.Equal("line outside the managed blocks, same value as managed (postgresql.conf:8)", source);
    }

    [Fact]
    public void FormatSourceForMcp_FileOutsideDataDirectory_ReturnsBareFileNameOnly()
    {
        var dataDirectory = Path.Combine(Path.GetTempPath(), "pmdarling-test-pgdata");
        var includedFile = Path.Combine(Path.GetTempPath(), "pmdarling-test-elsewhere", "included.conf");
        var setting = new HostSettingProfile(
            "work_mem", "4MB", 4, "unused-when-sourcefile-set", "4MB", 4,
            HostSettingVerdict.OperatorOverride, includedFile, 7);

        var source = DarlingStoreHostProfile.FormatSourceForMcp(setting, dataDirectory);

        Assert.Equal("operator override (included.conf:7)", source);
        Assert.DoesNotContain(dataDirectory, source, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain(Path.DirectorySeparatorChar.ToString(), source, StringComparison.Ordinal);
        Assert.DoesNotContain(Path.AltDirectorySeparatorChar.ToString(), source, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(HostSettingVerdict.NotManaged, "not-managed (bring-your-own store; pg_settings.source = configuration file)")]
    [InlineData(HostSettingVerdict.NotManaged, "unreadable — this connection's role, or this build of TimescaleDB, does not expose it")]
    public void FormatSourceForMcp_NoSourceFile_ReturnsSourceDescriptionVerbatim(HostSettingVerdict verdict, string sourceDescription)
    {
        var setting = new HostSettingProfile(
            "max_connections", "100", 100, sourceDescription, "100", 100, verdict);

        var source = DarlingStoreHostProfile.FormatSourceForMcp(setting, dataDirectory: null);

        Assert.Equal(sourceDescription, source);
    }

    /* --------------------------------------- TryResolveProfileDataDirectory / UNC refusal (round-1 review, Low 4) --------------------------------------- */
    /* A UNC-configured managed data directory is refused rather than reached over the network as the service's
       own identity (the NTLM-relay vector Low 4 describes) — mirrors DarlingManagedPostgres.TryResolveConfPath's
       own UNC refusal for an include directive. */

    // #9686: Needs Windows path rules (drive letters, UNC shares, the long-path prefix), which .NET applies on Windows only.
    [Trait("Platform", "Windows")]
    [Fact]
    public void TryResolveProfileDataDirectory_UncDataDirectory_ReturnsNull()
    {
        var postgres = new PostgresConfig { Managed = true, DataDirectory = @"\\host\share\pg" };

        Assert.Null(DarlingStoreHostProfile.TryResolveProfileDataDirectory(postgres));
    }

    [Fact]
    public void TryResolveProfileDataDirectory_LocalDataDirectory_ReturnsResolvedPath()
    {
        var local = Path.Combine(Path.GetTempPath(), "pmdarling-test-pgdata");
        var postgres = new PostgresConfig { Managed = true, DataDirectory = local };

        var resolved = DarlingStoreHostProfile.TryResolveProfileDataDirectory(postgres);

        Assert.NotNull(resolved);
        Assert.Equal(Path.GetFullPath(local), resolved);
    }

    // #9686: Needs Windows path rules (drive letters, UNC shares, the long-path prefix), which .NET applies on Windows only.
    [Trait("Platform", "Windows")]
    [Fact]
    public void ResolveVolumeAnchor_ManagedUncDataDirectory_FallsBackToServiceBaseDirectory()
    {
        var postgres = new PostgresConfig { Managed = true, DataDirectory = @"\\host\share\pg" };

        Assert.Equal(AppContext.BaseDirectory, DarlingStoreHostProfile.ResolveVolumeAnchor(postgres));
    }

    /* --------------------------------------------- pg_settings unit normalization --------------------------------------------- */

    [Theory]
    [InlineData("16384", "8kB", 128L)]     // shared_buffers-shaped: 16384 * 8kB = 131072 kB = 128 MB
    [InlineData("65536", "kB", 64L)]       // work_mem-shaped: 65536 kB = 64 MB
    [InlineData("4096", "MB", 4096L)]
    [InlineData("4", "GB", 4096L)]
    [InlineData("200", "", 200L)]
    [InlineData("74", null, 74L)]
    public void NormalizePgSetting_ConvertsEveryKnownUnitToMb(string setting, string? unit, long expectedMb)
    {
        Assert.Equal(expectedMb, DarlingStoreHostProfile.NormalizePgSetting(setting, unit));
    }

    [Fact]
    public void NormalizePgSetting_UnknownUnitReturnsNull()
    {
        Assert.Null(DarlingStoreHostProfile.NormalizePgSetting("1", "fortnight"));
    }

    /* --------------------------------------------- verdict text --------------------------------------------- */

    [Theory]
    [InlineData(HostSettingVerdict.Matches, "matches")]
    [InlineData(HostSettingVerdict.StaleAfterHardwareChange, "stale-after-hardware-change")]
    [InlineData(HostSettingVerdict.OperatorOverride, "operator-override")]
    [InlineData(HostSettingVerdict.NotManaged, "not-managed")]
    public void DescribeVerdict_MatchesTheRulingsFourNames(HostSettingVerdict verdict, string expected)
    {
        Assert.Equal(expected, DarlingStoreHostProfile.DescribeVerdict(verdict));
    }

    /* --------------------------------------------- CLI verb recognition --------------------------------------------- */

    [Fact]
    public void IsCheckSettingsVerb_RecognizesTheFlagCaseInsensitively()
    {
        Assert.True(DarlingCliCommands.IsCheckSettingsVerb("--check-settings"));
        Assert.True(DarlingCliCommands.IsCheckSettingsVerb("--Check-Settings"));
        Assert.False(DarlingCliCommands.IsCheckSettingsVerb("--check-setting"));
    }

    [Fact]
    public void IsKnownVerb_IncludesCheckSettings()
    {
        Assert.True(DarlingCliCommands.IsKnownVerb("--check-settings"));
    }

    /* --------------------------------------------- data volume --------------------------------------------- */

    private const long OneGb = 1024L * 1024 * 1024;

    /// <summary>The volume figures are the anchor's own: the read is asked for the anchor itself, never for the
    /// drive root above it, so an anchor on a volume mounted at a folder reports that volume's size and free
    /// space. The filesystem name and readiness still come from the drive letter.</summary>
    [Fact]
    public void GatherDataVolume_ReadsTheAnchorItself_NotItsDriveRoot()
    {
        var anchor = Directory.CreateTempSubdirectory("pm-host-volume-").FullName;
        try
        {
            var asked = new List<string>();

            var volume = DarlingStoreHostProfile.GatherDataVolume(anchor, path =>
            {
                asked.Add(path);
                return (64 * OneGb, 120 * OneGb);
            });

            Assert.True(volume.IsReady);
            Assert.Equal(64 * OneGb, volume.FreeBytes);
            Assert.Equal(120 * OneGb, volume.TotalBytes);
            Assert.Equal(new DriveInfo(Path.GetPathRoot(anchor)!).DriveFormat, volume.Filesystem);
            Assert.Equal(new[] { anchor }, asked);
        }
        finally
        {
            Directory.Delete(anchor);
        }
    }

    /// <summary>An anchor that is not there has no volume to ask, so the profile is not ready, with no figures
    /// and no filesystem. Asked of the drive letter above it, the same read answers for any path under the
    /// drive.</summary>
    // #9686: Needs the Windows per-path volume read, which fails for a folder that is not there, where Linux answers for the root volume.
    [Trait("Platform", "Windows")]
    [Fact]
    public void GatherDataVolume_AnchorThatIsNotThere_IsNotReady()
    {
        var missing = Path.Combine(Path.GetTempPath(), "pm-host-volume-missing-" + Guid.NewGuid().ToString("N"));

        var volume = DarlingStoreHostProfile.GatherDataVolume(missing);

        Assert.Equal(new HostDataVolumeProfile(0, 0, null, false), volume);
    }

    /// <summary>A read that fails keeps the profile's old answer for a disk it cannot see: not ready, no
    /// figures, no filesystem, and no exception out of the gather.</summary>
    [Fact]
    public void GatherDataVolume_ReadFails_IsNotReady()
    {
        var anchor = Directory.CreateTempSubdirectory("pm-host-volume-").FullName;
        try
        {
            var volume = DarlingStoreHostProfile.GatherDataVolume(
                anchor, _ => throw new IOException("the volume is not ready"));

            Assert.Equal(new HostDataVolumeProfile(0, 0, null, false), volume);
        }
        finally
        {
            Directory.Delete(anchor);
        }
    }

    /// <summary>A UNC anchor is never asked: the profile is not ready and the per-path read is not made,
    /// because that read would reach out to the share as this process's own identity, the reach
    /// <see cref="DarlingStoreHostProfile.TryResolveProfileDataDirectory"/> refuses for a data directory.</summary>
    // #9686: Needs Windows path rules (drive letters, UNC shares, the long-path prefix), which .NET applies on Windows only.
    [Trait("Platform", "Windows")]
    [Fact]
    public void GatherDataVolume_UncAnchor_IsNotReady_AndTheReadIsNeverMade()
    {
        var volume = DarlingStoreHostProfile.GatherDataVolume(
            @"\\pm-unc-probe\share\data", path => throw new InvalidOperationException("must not be asked: " + path));

        Assert.Equal(new HostDataVolumeProfile(0, 0, null, false), volume);
    }

    /// <summary>Left to itself the read answers for a real directory: ready, a positive size, and free space
    /// that fits inside it.</summary>
    [Fact]
    public void GatherDataVolume_RealDirectory_ReportsItsVolume()
    {
        var volume = DarlingStoreHostProfile.GatherDataVolume(Path.GetTempPath());

        Assert.True(volume.IsReady);
        Assert.True(volume.TotalBytes > 0);
        Assert.InRange(volume.FreeBytes, 0L, volume.TotalBytes);
        Assert.False(string.IsNullOrEmpty(volume.Filesystem));
    }
}
