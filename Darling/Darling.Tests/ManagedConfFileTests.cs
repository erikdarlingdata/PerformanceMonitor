/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// <c>darling-managed.conf</c> (#4215 Release A, part 1): the render, the body hash, hand-edit detection, the
/// preload merge, the include-line heal and the atomic replace. Ungated — every test here is pure logic or
/// plain file I/O in a throwaway temp directory, never a real PostgreSQL binary (that is
/// <c>DarlingManagedPostgresTests</c>, gated on <c>DARLING_TEST_PGRUNTIME</c>, and the live tests this PR adds
/// there for the <c>postgres -C</c> validation path).
/// </summary>
public sealed class ManagedConfFileTests
{
    private static ManagedConfFile.RenderInputs SampleInputs(
        bool ramAuthoritative = true,
        bool dataVolumeAuthoritative = true,
        string? effectivePreloadList = null,
        int port = 55432)
        => new(
            FormulaVersion: ManagedConfFile.CurrentFormulaVersion,
            Platform: "Windows",
            RamBytes: 17_179_869_184L, // 16 GiB
            RamAuthoritative: ramAuthoritative,
            ProcessorCount: 8,
            HypertableCount: 42,
            PostgresMajor: 18,
            DataVolumeFreeBytes: 100_000_000_000L,
            DataVolumeTotalBytes: 500_000_000_000L,
            DataVolumeAuthoritative: dataVolumeAuthoritative,
            Port: port,
            EffectivePreloadList: effectivePreloadList);

    private static int CountOccurrences(string haystack, string needle)
    {
        var count = 0;
        var index = 0;
        while ((index = haystack.IndexOf(needle, index, StringComparison.Ordinal)) >= 0)
        {
            count++;
            index += needle.Length;
        }

        return count;
    }

    /// <summary>
    /// A store whose conf was written before V259 sized its workers for 29 continuous aggregates. The next start
    /// derives them again for 30 (#8549), through both writers: the legacy v8 block (the stale-content check in
    /// ShouldAppendHardwareSizing) and darling-managed.conf (a body that differs from the fresh render's is replaced
    /// unless the file is a hand edit). Without this, a 16 GB host would keep 147 slots for 148 jobs and the
    /// three V259 policy jobs would launch in retried waves after downtime.
    /// </summary>
    [Fact]
    public void WorkerSettings_WrittenForTheOlderAggregateCount_AreDerivedAgainAtTheNextStart()
    {
        var inputs = SampleInputs();
        var quantizedRam = DarlingManagedPostgres.QuantizeRam(inputs.RamBytes);
        var current = DarlingManagedPostgres.DeriveWorkerSettings(inputs.HypertableCount, quantizedRam);
        var older = DarlingManagedPostgres.DeriveWorkerSettings(inputs.HypertableCount, TimescaleSupport.ContinuousAggregateCount - 1, quantizedRam);
        Assert.Equal(current.MaxBackgroundWorkers - DarlingManagedPostgres.PolicyJobsPerContinuousAggregate, older.MaxBackgroundWorkers);

        /* The legacy block writes the number bare, the managed file quotes every value. */
        string Older(string text) => text
            .Replace($"timescaledb.max_background_workers = {current.MaxBackgroundWorkers}\n", $"timescaledb.max_background_workers = {older.MaxBackgroundWorkers}\n", StringComparison.Ordinal)
            .Replace($"max_worker_processes = {current.MaxWorkerProcesses}\n", $"max_worker_processes = {older.MaxWorkerProcesses}\n", StringComparison.Ordinal)
            .Replace($"timescaledb.max_background_workers = '{current.MaxBackgroundWorkers}'", $"timescaledb.max_background_workers = '{older.MaxBackgroundWorkers}'", StringComparison.Ordinal)
            .Replace($"max_worker_processes = '{current.MaxWorkerProcesses}'", $"max_worker_processes = '{older.MaxWorkerProcesses}'", StringComparison.Ordinal);

        /* Legacy v8 block: the fingerprint (RAM, hypertables) still matches, only the content is stale. */
        var currentBlock = DarlingManagedPostgres.BuildHardwareSizingConfAppend(quantizedRam, inputs.HypertableCount);
        var olderBlock = Older(currentBlock);
        Assert.NotEqual(currentBlock, olderBlock);
        var fingerprint = DarlingManagedPostgres.BuildHardwareFingerprint(quantizedRam, inputs.HypertableCount);
        Assert.False(DarlingManagedPostgres.ShouldAppendHardwareSizing("# conf\n" + currentBlock, true, fingerprint, currentBlock));
        Assert.True(DarlingManagedPostgres.ShouldAppendHardwareSizing("# conf\n" + olderBlock, true, fingerprint, currentBlock));
        var healed = DarlingManagedPostgres.ReplaceOrAppendHardwareSizingBlock("# conf\n" + olderBlock, currentBlock);
        Assert.Contains($"timescaledb.max_background_workers = {current.MaxBackgroundWorkers}\n", healed, StringComparison.Ordinal);
        Assert.DoesNotContain($"timescaledb.max_background_workers = {older.MaxBackgroundWorkers}\n", healed, StringComparison.Ordinal);

        /* darling-managed.conf: an untouched file (header hash matches its body) with the older numbers is replaced. */
        var rendered = ManagedConfFile.Render(inputs);
        var olderBody = Older(ManagedConfFile.RenderBody(inputs));
        Assert.NotEqual(ManagedConfFile.RenderBody(inputs), olderBody);
        var olderFile = ManagedConfFile.RenderHeader(inputs, ManagedConfFile.ComputeBodyHash(olderBody)) + olderBody;
        Assert.False(ManagedConfFile.IsHandEdited(olderFile));
        Assert.True(ManagedConfFile.ShouldReplaceManagedConf(olderFile, rendered));
        Assert.Contains($"timescaledb.max_background_workers = '{current.MaxBackgroundWorkers}'", rendered, StringComparison.Ordinal);
        Assert.Contains($"timescaledb.max_background_workers = '{older.MaxBackgroundWorkers}'", olderFile, StringComparison.Ordinal);
    }

    [Fact]
    public void Render_SameInputs_IsByteIdentical()
    {
        var inputs = SampleInputs();
        var first = ManagedConfFile.Render(inputs);
        var second = ManagedConfFile.Render(inputs);
        Assert.Equal(first, second);
    }

    [Fact]
    public void RenderHeader_CarriesEveryDesignInput_AndNoTimestamp()
    {
        var text = ManagedConfFile.Render(SampleInputs());
        Assert.Contains("# formula-version=1\n", text, StringComparison.Ordinal);
        Assert.Contains("# platform=Windows\n", text, StringComparison.Ordinal);
        Assert.Contains("# ram-bytes=17179869184\n", text, StringComparison.Ordinal);
        Assert.Contains("# cpus=8\n", text, StringComparison.Ordinal);
        Assert.Contains("# hypertables=42\n", text, StringComparison.Ordinal);
        Assert.Contains("# postgres-major=18\n", text, StringComparison.Ordinal);
        Assert.Contains("# data-volume-free-gib=93\n", text, StringComparison.Ordinal);
        Assert.Contains("# data-volume-total-gib=466\n", text, StringComparison.Ordinal);

        /* No timestamp anywhere: two renders of the same inputs must be byte-identical, which a wall-clock
           field would break on every single start. */
        /* #7062: a date or time of day, not the current year as a bare number: a bare year can also
           appear as a setting value, which would fail the test in that year with no timestamp in the file. */
        Assert.DoesNotMatch(@"\d{4}-\d{2}-\d{2}|\d{1,2}:\d{2}:\d{2}", text);
    }

    [Fact]
    public void Render_BodyHashLine_MatchesComputeBodyHashOfTheActualBody()
    {
        var rendered = ManagedConfFile.Render(SampleInputs());
        var parsed = ManagedConfFile.ParseExisting(rendered);

        Assert.True(parsed.IsWellFormed);
        Assert.Equal(ManagedConfFile.ComputeBodyHash(parsed.Body), parsed.DeclaredHash);

        /* The body itself is exactly what RenderBody produces — the header carries nothing the hash needs to
           cover. */
        var expectedBody = ManagedConfFile.RenderBody(SampleInputs());
        Assert.Equal(expectedBody, parsed.Body);
    }

    [Fact]
    public void ComputeBodyHash_IsDeterministic_AndSensitiveToASingleCharacter()
    {
        var hashA = ManagedConfFile.ComputeBodyHash("shared_buffers = '2048MB'\n");
        var hashB = ManagedConfFile.ComputeBodyHash("shared_buffers = '2048MB'\n");
        var hashC = ManagedConfFile.ComputeBodyHash("shared_buffers = '2049MB'\n");

        Assert.Equal(hashA, hashB);
        Assert.NotEqual(hashA, hashC);
        Assert.Equal(64, hashA.Length); // hex SHA-256
        Assert.Equal(hashA, hashA.ToLowerInvariant()); // lower-case, so a plain string compare is enough
    }

    [Fact]
    public void IsHandEdited_FreshRender_IsFalse()
    {
        var rendered = ManagedConfFile.Render(SampleInputs());
        Assert.False(ManagedConfFile.IsHandEdited(rendered));
    }

    [Fact]
    public void IsHandEdited_ChangedBodyValue_IsTrue()
    {
        var rendered = ManagedConfFile.Render(SampleInputs());
        var parsed = ManagedConfFile.ParseExisting(rendered);
        var header = rendered[..^parsed.Body.Length];
        var editedBody = parsed.Body.Replace("= '", "= 'EDITED-", StringComparison.Ordinal);

        Assert.True(ManagedConfFile.IsHandEdited(header + editedBody));
    }

    [Fact]
    public void IsHandEdited_NoBodyHashLine_IsTrue()
    {
        Assert.True(ManagedConfFile.IsHandEdited("# some other tool wrote this\nshared_buffers = '128MB'\n"));
    }

    [Fact]
    public void ShouldReplaceManagedConf_DataVolumeFreeCrossesGiBBoundary_BodyUnchanged_IsFalse(
    )
    {
        /* #4215's flake: two starts whose ONLY difference is DataVolumeFreeBytes crossing a GiB rounding
           boundary (RenderHeader's display-only data-volume-free-gib field) must not be treated as a change —
           the body neither reader would derive differently changes at all. */
        var before = ManagedConfFile.Render(SampleInputs() with { DataVolumeFreeBytes = 29L * 1024 * 1024 * 1024 });
        var after = ManagedConfFile.Render(SampleInputs() with { DataVolumeFreeBytes = 28L * 1024 * 1024 * 1024 - 1 });

        Assert.NotEqual(before, after);
        Assert.False(ManagedConfFile.ShouldReplaceManagedConf(before, after));
    }

    [Fact]
    public void ShouldReplaceManagedConf_BodyChanges_IsTrue()
    {
        /* Contrast case: a real input change (RAM) changes the body, so it must still be written. */
        var before = ManagedConfFile.Render(SampleInputs());
        var after = ManagedConfFile.Render(SampleInputs() with { RamBytes = 34_359_738_368L /* 32 GiB */ });

        Assert.NotEqual(before, after);
        Assert.True(ManagedConfFile.ShouldReplaceManagedConf(before, after));
    }

    [Fact]
    public void ShouldReplaceManagedConf_ByteIdentical_IsFalse()
    {
        var rendered = ManagedConfFile.Render(SampleInputs());
        Assert.False(ManagedConfFile.ShouldReplaceManagedConf(rendered, rendered));
    }

    [Fact]
    public void ShouldReplaceManagedConf_NoExistingFile_IsTrue()
    {
        var rendered = ManagedConfFile.Render(SampleInputs());
        Assert.True(ManagedConfFile.ShouldReplaceManagedConf(null, rendered));
    }

    [Fact]
    public void ShouldReplaceManagedConf_HandEditedExisting_IsFalse()
    {
        var rendered = ManagedConfFile.Render(SampleInputs());
        var parsed = ManagedConfFile.ParseExisting(rendered);
        var header = rendered[..^parsed.Body.Length];
        var handEdited = header + parsed.Body.Replace("= '", "= 'EDITED-", StringComparison.Ordinal);

        var newRender = ManagedConfFile.Render(SampleInputs() with { RamBytes = 34_359_738_368L });
        Assert.True(ManagedConfFile.IsHandEdited(handEdited));
        Assert.False(ManagedConfFile.ShouldReplaceManagedConf(handEdited, newRender));
    }

    [Fact]
    public void DiffBodyKeys_ChangedValue_NamesTheKeyAndBothValues()
    {
        var diffs = ManagedConfFile.DiffBodyKeys(
            "shared_buffers = '2048MB'\nwork_mem = '16MB'\n",
            "shared_buffers = '4096MB'\nwork_mem = '16MB'\n");

        var diff = Assert.Single(diffs);
        Assert.Equal("shared_buffers", diff.Key);
        Assert.Equal("2048MB", diff.FileValue);
        Assert.Equal("4096MB", diff.RenderedValue);
    }

    [Fact]
    public void RenderBody_PreloadMerge_KeepsAnOperatorLibraryInForce()
    {
        /* An operator's own library, already in force when this render runs: the merge must not
           shrink the list down to a hard-coded literal. */
        var body = ManagedConfFile.RenderBody(SampleInputs(effectivePreloadList: "auto_explain"));

        var diffs = ManagedConfFile.DiffBodyKeys(string.Empty, body);
        var preload = Assert.Single(diffs, d => d.Key == "shared_preload_libraries");

        Assert.Contains("auto_explain", preload.RenderedValue, StringComparison.Ordinal);
        Assert.Contains("pg_stat_statements", preload.RenderedValue, StringComparison.Ordinal);
    }

    /// <summary>
    /// The render-level half of the #4336 upgrade-path fix: exactly one effective
    /// <c>shared_preload_libraries</c> line in the rendered managed-conf body, holding both
    /// <c>timescaledb</c> and <c>pg_stat_statements</c>. <c>DarlingStoreUpgradeTests</c> and
    /// <c>ManagedConfUpgradePathTests</c> assert the same rule across the two files on disk after a real
    /// bootstrap (gated, Windows-only); this pins the rule at the render itself, ungated.
    /// </summary>
    [Fact]
    public void RenderBody_PreloadLine_IsExactlyOne_WithBothLibraries()
    {
        var body = ManagedConfFile.RenderBody(SampleInputs());

        var occurrences = 0;
        var searchFrom = 0;
        while (true)
        {
            var found = body.IndexOf("shared_preload_libraries = '", searchFrom, StringComparison.Ordinal);
            if (found < 0)
            {
                break;
            }

            occurrences++;
            searchFrom = found + 1;
        }

        Assert.Equal(1, occurrences);

        var diffs = ManagedConfFile.DiffBodyKeys(string.Empty, body);
        var preload = Assert.Single(diffs, d => d.Key == "shared_preload_libraries");
        Assert.Contains("timescaledb", preload.RenderedValue, StringComparison.Ordinal);
        Assert.Contains("pg_stat_statements", preload.RenderedValue, StringComparison.Ordinal);
    }

    [Fact]
    public void RenderBody_NonAuthoritativeRam_SkipsHardwareSizingBlock_ButStillSetsSharedBuffers()
    {
        /* Mirrors v8's own discipline: without an authoritative RAM reading, do not mint a fresh hardware
           derivation — but v3/v5's values (from the always-available reading) still land in the body. */
        var body = ManagedConfFile.RenderBody(SampleInputs(ramAuthoritative: false));
        var diffs = ManagedConfFile.DiffBodyKeys(string.Empty, body);

        Assert.Contains(diffs, d => d.Key == "shared_buffers");
    }

    /// <summary>#4336: a snapshot value replaces the derived one.</summary>
    [Fact]
    public void RenderWithValues_SnapshotValue_ReplacesTheDerivedOne()
    {
        var inputs = SampleInputs();
        var derivedBody = ManagedConfFile.RenderBody(inputs);
        var derivedDiffs = ManagedConfFile.DiffBodyKeys(string.Empty, derivedBody);
        var derivedSharedBuffers = Assert.Single(derivedDiffs, d => d.Key == "shared_buffers").RenderedValue!;

        var snapshotValues = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var diff in derivedDiffs)
        {
            snapshotValues[diff.Key] = diff.RenderedValue!;
        }

        snapshotValues["shared_buffers"] = "9999MB";
        Assert.NotEqual(derivedSharedBuffers, snapshotValues["shared_buffers"]);

        var rendered = ManagedConfFile.RenderWithValues(inputs, snapshotValues);
        var renderedDiffs = ManagedConfFile.DiffBodyKeys(string.Empty, ManagedConfFile.ParseExisting(rendered).Body);

        Assert.Contains(renderedDiffs, d => d.Key == "shared_buffers" && d.RenderedValue == "9999MB");
    }

    /// <summary>#4336: <see cref="ManagedConfFile.IsHandEdited"/> is false on the
    /// result — the hash is recomputed over the snapshot-valued body, so Step A's own write reads as its own
    /// write, never as an edit.</summary>
    [Fact]
    public void RenderWithValues_ResultIsNotHandEdited()
    {
        var inputs = SampleInputs();
        var derivedBody = ManagedConfFile.RenderBody(inputs);
        var (_, values) = ExtractValues(derivedBody);

        var rendered = ManagedConfFile.RenderWithValues(inputs, values);

        Assert.False(ManagedConfFile.IsHandEdited(rendered));
    }

    /// <summary>#4336: an owned key missing from the map is ABSENT from the body — it
    /// stays at whatever default is already in force; Step A never invents a value the snapshot did not
    /// report.</summary>
    [Fact]
    public void RenderWithValues_OwnedKeyMissingFromMap_IsAbsentFromBody()
    {
        var inputs = SampleInputs();
        var derivedBody = ManagedConfFile.RenderBody(inputs);
        var (_, values) = ExtractValues(derivedBody);
        values.Remove("work_mem");

        var rendered = ManagedConfFile.RenderWithValues(inputs, values);
        var body = ManagedConfFile.ParseExisting(rendered).Body;

        Assert.DoesNotMatch(@"(?m)^work_mem\s*=", body);
        Assert.Contains("maintenance_work_mem", body, StringComparison.Ordinal);
    }

    /// <summary>#4336: a value containing a quote and a backslash
    /// round-trips exactly through <c>EscapeConfValue</c> and re-parsing.</summary>
    [Fact]
    public void RenderWithValues_QuoteAndBackslashValue_RoundTripsExactly()
    {
        var inputs = SampleInputs();
        var derivedBody = ManagedConfFile.RenderBody(inputs);
        var (_, values) = ExtractValues(derivedBody);
        const string trickyValue = @"C:\pgdata\it's ""quoted""";
        values["work_mem"] = trickyValue;

        var rendered = ManagedConfFile.RenderWithValues(inputs, values);
        var body = ManagedConfFile.ParseExisting(rendered).Body;
        var (_, roundTripped) = ExtractValues(body);

        Assert.Equal(trickyValue, roundTripped["work_mem"]);
    }

    /// <summary>#4215 fixes commit: an <c>extraKeys</c> entry is appended AFTER every owned key, from the
    /// same snapshot-value map, and the result still reads as this render's own write (not a hand edit).</summary>
    [Fact]
    public void RenderWithValues_ExtraKey_AppendedAfterOwnedKeys_ResultIsNotHandEdited()
    {
        var inputs = SampleInputs(dataVolumeAuthoritative: false); // v12 skipped: min_wal_size is not owned this render
        var derivedBody = ManagedConfFile.RenderBody(inputs);
        var (order, values) = ExtractValues(derivedBody);
        Assert.DoesNotContain("min_wal_size", order);

        values["min_wal_size"] = "512MB"; // the BEFORE snapshot's value for a key this render does not own
        var rendered = ManagedConfFile.RenderWithValues(inputs, values, extraKeys: new List<string> { "min_wal_size" });
        var parsed = ManagedConfFile.ParseExisting(rendered);
        var body = parsed.Body;
        var (renderedOrder, renderedValues) = ExtractValues(body);

        Assert.Equal("min_wal_size", renderedOrder[^1]); // after every owned key
        Assert.Equal("512MB", renderedValues["min_wal_size"]);
        Assert.False(ManagedConfFile.IsHandEdited(rendered));
    }

    /// <summary>#4246: v16's checkpoint interval is one of the builders <see cref="ManagedConfFile.RenderBody"/>
    /// calls, so the managed body itself carries <c>checkpoint_timeout</c> — not just the legacy v1-v16
    /// appenders <c>EnsureConfAppended</c> runs against a self-hosted conf.</summary>
    [Fact]
    public void RenderBody_ContainsCheckpointTimeout()
    {
        var body = ManagedConfFile.RenderBody(SampleInputs());

        Assert.Contains("checkpoint_timeout = '15min'", body, StringComparison.Ordinal);
    }

    /// <summary>v17's <c>log_line_prefix</c> is one of the builders <see cref="ManagedConfFile.RenderBody"/>
    /// calls, so the managed body itself carries it — not just the legacy v1-v17 appenders
    /// <c>EnsureConfAppended</c> runs against a self-hosted conf.</summary>
    [Fact]
    public void RenderBody_ContainsLogLinePrefix()
    {
        var body = ManagedConfFile.RenderBody(SampleInputs());

        Assert.Contains("log_line_prefix = '%m [%p] %a '", body, StringComparison.Ordinal);
    }

    /// <summary>The planner page-cost setting is rendered exactly once, at 1.1, in the managed body and in the
    /// full file text a start writes.</summary>
    [Fact]
    public void RenderBody_ContainsRandomPageCost_ExactlyOnce_At1Point1()
    {
        var inputs = SampleInputs();
        foreach (var text in new[] { ManagedConfFile.RenderBody(inputs), ManagedConfFile.Render(inputs) })
        {
            var lines = text.Split('\n').Where(l => l.StartsWith("random_page_cost", StringComparison.Ordinal)).ToList();
            Assert.Single(lines);
            Assert.Equal("random_page_cost = '1.1'", lines[0]);
        }
    }

    /// <summary>#7446: TimescaleDB's telemetry level is rendered exactly once, as off, in the managed body and in the
    /// full file text a start writes. A line the operator already assigns above the include is left out, and a store
    /// that migrates off the legacy blocks gets it through the managed-only keys.</summary>
    [Fact]
    public void RenderBody_ContainsTelemetryLevelOff_ExactlyOnce_AndLeavesAnOperatorsLineAlone()
    {
        var inputs = SampleInputs();
        foreach (var text in new[] { ManagedConfFile.RenderBody(inputs), ManagedConfFile.Render(inputs) })
        {
            var lines = text.Split('\n').Where(l => l.StartsWith("timescaledb.telemetry_level", StringComparison.Ordinal)).ToList();
            Assert.Single(lines);
            Assert.Equal("timescaledb.telemetry_level = 'off'", lines[0]);
        }

        Assert.Equal("off", ManagedConfFile.ManagedOnlyKeys["timescaledb.telemetry_level"]);

        var pinned = new Dictionary<string, ManagedConfFile.OperatorPinnedLine>
        {
            ["timescaledb.telemetry_level"] = new(5, "basic"),
        };
        var pinnedBody = ManagedConfFile.RenderBody(inputs with { OperatorPinned = pinned });
        Assert.DoesNotContain("timescaledb.telemetry_level", pinnedBody, StringComparison.Ordinal);
    }

    /// <summary>#9267: lock-wait logging is rendered exactly once, as on, in the managed body and in the full file text a
    /// start writes. A line the operator already assigns above the include is left out, and a store that migrates off the
    /// legacy blocks gets it through the managed-only keys.</summary>
    [Fact]
    public void RenderBody_ContainsLogLockWaitsOn_ExactlyOnce_AndLeavesAnOperatorsLineAlone()
    {
        var inputs = SampleInputs();
        foreach (var text in new[] { ManagedConfFile.RenderBody(inputs), ManagedConfFile.Render(inputs) })
        {
            var lines = text.Split('\n').Where(l => l.StartsWith("log_lock_waits", StringComparison.Ordinal)).ToList();
            Assert.Single(lines);
            Assert.Equal("log_lock_waits = 'on'", lines[0]);
        }

        Assert.True(ManagedConfFile.ManagedOnlyKeys.ContainsKey("log_lock_waits"), "a store that migrates off the legacy blocks must get the line");

        var pinned = new Dictionary<string, ManagedConfFile.OperatorPinnedLine>
        {
            ["log_lock_waits"] = new(5, "off"),
        };
        var pinnedBody = ManagedConfFile.RenderBody(inputs with { OperatorPinned = pinned });
        Assert.DoesNotContain("log_lock_waits", pinnedBody, StringComparison.Ordinal);
    }

    /// <summary>#11520: a store on Windows gets the autovacuum cost delay and limit at the constants' values, once each, in the managed
    /// body and in the full file text, and a store off Windows gets neither. A line the operator already assigns above the include is
    /// left out for that key alone. Both keys are managed-only, so a store that migrates off the legacy blocks gets them.</summary>
    [Fact]
    public void RenderBody_OnWindows_ContainsTheAutovacuumThrottlePair_AndOffWindowsNeither()
    {
        var windows = SampleInputs() with { IsWindowsHost = true };
        foreach (var text in new[] { ManagedConfFile.RenderBody(windows), ManagedConfFile.Render(windows) })
        {
            var lines = text.Split('\n').Where(l => l.StartsWith("autovacuum_vacuum_cost_", StringComparison.Ordinal)).ToList();
            Assert.Equal(
                new[]
                {
                    $"{WindowsVacuumTick.CostDelaySetting} = '{WindowsVacuumTick.CostDelayValue}'",
                    $"{WindowsVacuumTick.CostLimitSetting} = '{WindowsVacuumTick.CostLimitValue}'",
                },
                lines);
        }

        var elsewhere = SampleInputs() with { IsWindowsHost = false };
        foreach (var text in new[] { ManagedConfFile.RenderBody(elsewhere), ManagedConfFile.Render(elsewhere) })
        {
            Assert.DoesNotContain("autovacuum_vacuum_cost_", text, StringComparison.Ordinal);
        }

        Assert.Equal(WindowsVacuumTick.CostDelayValue, ManagedConfFile.ManagedOnlyKeys[WindowsVacuumTick.CostDelaySetting]);
        Assert.Equal(WindowsVacuumTick.CostLimitValue, ManagedConfFile.ManagedOnlyKeys[WindowsVacuumTick.CostLimitSetting]);

        var pinned = new Dictionary<string, ManagedConfFile.OperatorPinnedLine>
        {
            [WindowsVacuumTick.CostDelaySetting] = new(5, "2ms"),
        };
        var pinnedBody = ManagedConfFile.RenderBody(windows with { OperatorPinned = pinned });
        Assert.DoesNotContain(WindowsVacuumTick.CostDelaySetting, pinnedBody, StringComparison.Ordinal);
        Assert.Contains($"{WindowsVacuumTick.CostLimitSetting} = '{WindowsVacuumTick.CostLimitValue}'", pinnedBody, StringComparison.Ordinal);
    }

    /// <summary>#11520: the file an older build wrote for a Windows store (the body without the pair, a header hash that matches it) is
    /// not a hand edit, and a start replaces it. A hand-edited copy is left in force, never overwritten, and the changed-keys report
    /// names both keys as the ones a fresh render would add.</summary>
    [Fact]
    public void WindowsFileWithoutTheThrottlePair_IsReplacedWhenUntouched_AndReportedWhenHandEdited()
    {
        var inputs = SampleInputs() with { IsWindowsHost = true };
        var newFile = ManagedConfFile.Render(inputs);
        var previousBody = ManagedConfFile.RenderBody(inputs with { IsWindowsHost = false });
        Assert.NotEqual(ManagedConfFile.RenderBody(inputs), previousBody);
        var previousFile = ManagedConfFile.RenderHeader(inputs, ManagedConfFile.ComputeBodyHash(previousBody)) + previousBody;

        Assert.False(ManagedConfFile.IsHandEdited(previousFile));
        Assert.True(ManagedConfFile.ShouldReplaceManagedConf(previousFile, newFile));
        var diffs = ManagedConfFile.DiffBodyKeys(ManagedConfFile.ParseExisting(previousFile).Body, ManagedConfFile.ParseExisting(newFile).Body);
        Assert.Equal(
            new[] { WindowsVacuumTick.CostDelaySetting, WindowsVacuumTick.CostLimitSetting },
            diffs.Select(d => d.Key).ToArray());
        Assert.All(diffs, d => Assert.Null(d.FileValue));

        var edited = previousFile.Replace("checkpoint_timeout = '15min'", "checkpoint_timeout = '30min'", StringComparison.Ordinal);
        Assert.NotEqual(previousFile, edited);
        Assert.True(ManagedConfFile.IsHandEdited(edited));
        Assert.False(ManagedConfFile.ShouldReplaceManagedConf(edited, newFile));
        var editedDiffs = ManagedConfFile.DiffBodyKeys(ManagedConfFile.ParseExisting(edited).Body, ManagedConfFile.ParseExisting(newFile).Body);
        Assert.Contains(editedDiffs, d => d.Key == WindowsVacuumTick.CostDelaySetting && d.FileValue is null && d.RenderedValue == WindowsVacuumTick.CostDelayValue);
        Assert.Contains(editedDiffs, d => d.Key == WindowsVacuumTick.CostLimitSetting && d.FileValue is null && d.RenderedValue == WindowsVacuumTick.CostLimitValue);
    }

    /// <summary>A file the previous version wrote (the same body without the page-cost line, with a header hash
    /// that matches it) is not a hand edit, and a start replaces it with the new render.</summary>
    [Fact]
    public void PreviousVersionRender_IsNotHandEdited_AndIsReplacedWithTheNewLine()
    {
        var inputs = SampleInputs();
        var newBody = ManagedConfFile.RenderBody(inputs);
        var previousBody = string.Concat(newBody.Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Where(l => !l.StartsWith("random_page_cost", StringComparison.Ordinal))
            .Select(l => l + "\n"));
        Assert.NotEqual(newBody, previousBody);
        var previousFile = ManagedConfFile.RenderHeader(inputs, ManagedConfFile.ComputeBodyHash(previousBody)) + previousBody;
        var newFile = ManagedConfFile.Render(inputs);

        Assert.False(ManagedConfFile.IsHandEdited(previousFile));
        Assert.True(ManagedConfFile.ShouldReplaceManagedConf(previousFile, newFile));
        var diff = Assert.Single(ManagedConfFile.DiffBodyKeys(
            ManagedConfFile.ParseExisting(previousFile).Body, ManagedConfFile.ParseExisting(newFile).Body));
        Assert.Equal("random_page_cost", diff.Key);
        Assert.Null(diff.FileValue);
        Assert.Equal("1.1", diff.RenderedValue);
    }

    /// <summary>A hand-edited previous-version file keeps today's behaviour: it is detected, never replaced, and
    /// the diff names the page-cost key as the one a fresh render would add.</summary>
    [Fact]
    public void HandEditedPreviousVersionRender_IsLeftInForce_AndTheDiffNamesRandomPageCost()
    {
        var inputs = SampleInputs();
        var newFile = ManagedConfFile.Render(inputs);
        var previousBody = string.Concat(ManagedConfFile.RenderBody(inputs).Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Where(l => !l.StartsWith("random_page_cost", StringComparison.Ordinal))
            .Select(l => l + "\n"));
        var previousFile = ManagedConfFile.RenderHeader(inputs, ManagedConfFile.ComputeBodyHash(previousBody)) + previousBody;
        var edited = previousFile.Replace("checkpoint_timeout = '15min'", "checkpoint_timeout = '30min'", StringComparison.Ordinal);
        Assert.NotEqual(previousFile, edited);

        Assert.True(ManagedConfFile.IsHandEdited(edited));
        Assert.False(ManagedConfFile.ShouldReplaceManagedConf(edited, newFile));
        var diffs = ManagedConfFile.DiffBodyKeys(ManagedConfFile.ParseExisting(edited).Body, ManagedConfFile.ParseExisting(newFile).Body);
        Assert.Contains(diffs, d => d.Key == "random_page_cost" && d.FileValue is null && d.RenderedValue == "1.1");
        Assert.Contains(diffs, d => d.Key == "checkpoint_timeout");
    }

    /// <summary>v18 is one of the builders <see cref="ManagedConfFile.RenderBody"/> calls: the rendered body
    /// carries exactly one preload line, <c>timescaledb,pg_stat_statements,auto_explain</c> (v18's list wins
    /// over v13's), and every <c>auto_explain.*</c> setting, once.</summary>
    [Fact]
    public void RenderBody_CarriesAutoExplain_OnePreloadLine_AndEverySetting()
    {
        var body = ManagedConfFile.RenderBody(SampleInputs());

        Assert.Equal(1, CountOccurrences(body, "shared_preload_libraries = '"));
        Assert.Contains("shared_preload_libraries = 'timescaledb,pg_stat_statements,auto_explain'", body, StringComparison.Ordinal);
        foreach (var setting in new[]
        {
            "auto_explain.log_min_duration = '10s'",
            "auto_explain.log_analyze = 'off'",
            "auto_explain.log_format = 'json'",
            "auto_explain.log_nested_statements = 'off'",
            "auto_explain.log_verbose = 'on'",
            "auto_explain.log_settings = 'on'",
            "auto_explain.log_parameter_max_length = '0'",
        })
        {
            Assert.Equal(1, CountOccurrences(body, setting));
        }
    }

    /// <summary>An operator library already in force survives the v18 merge, and auto_explain is last.</summary>
    [Fact]
    public void RenderBody_V18Merge_KeepsAnOperatorLibrary_AndAppendsAutoExplainLast()
    {
        var body = ManagedConfFile.RenderBody(SampleInputs(effectivePreloadList: "timescaledb,pg_prewarm"));

        Assert.Contains("shared_preload_libraries = 'timescaledb,pg_prewarm,pg_stat_statements,auto_explain'", body, StringComparison.Ordinal);
    }

    /// <summary>A render over a list that already holds auto_explain is byte-identical to a second render
    /// over the list that render produced: the merge is idempotent across starts.</summary>
    [Fact]
    public void RenderBody_V18Merge_IsIdempotentAcrossStarts()
    {
        var first = ManagedConfFile.RenderBody(SampleInputs(effectivePreloadList: "timescaledb"));
        var preload = Assert.Single(ManagedConfFile.DiffBodyKeys(string.Empty, first), d => d.Key == "shared_preload_libraries");

        var second = ManagedConfFile.RenderBody(SampleInputs(effectivePreloadList: preload.RenderedValue));

        Assert.Equal(first, second);
    }

    /// <summary>#13984: a runtime that holds pg_prewarm gets it once, last, with an operator's own list and order kept. A runtime
    /// that does not hold it gets a list without it, also when the list in force names it. A second start changes nothing.</summary>
    [Theory]
    [InlineData(null, true, "timescaledb,pg_stat_statements,auto_explain,pg_prewarm")]
    [InlineData("timescaledb,pg_stat_statements,auto_explain", true, "timescaledb,pg_stat_statements,auto_explain,pg_prewarm")]
    [InlineData("own_a,timescaledb,own_b", true, "own_a,timescaledb,own_b,pg_stat_statements,auto_explain,pg_prewarm")]
    [InlineData("own_a,PG_Prewarm,timescaledb", true, "own_a,PG_Prewarm,timescaledb,pg_stat_statements,auto_explain")]
    [InlineData("own_a,pg_prewarm,timescaledb,own_b", false, "own_a,timescaledb,own_b,pg_stat_statements,auto_explain")]
    [InlineData("timescaledb,pg_stat_statements,auto_explain,PG_Prewarm", false, "timescaledb,pg_stat_statements,auto_explain")]
    [InlineData("pg_prewarm.dll,timescaledb,$libdir/pg_prewarm", false, "timescaledb,pg_stat_statements,auto_explain")]
    [InlineData("timescaledb,$libdir\\pg_prewarm.dll", false, "timescaledb,pg_stat_statements,auto_explain")]
    [InlineData("timescaledb,pg_prewarm.dll", true, "timescaledb,pg_prewarm.dll,pg_stat_statements,auto_explain")]
    public void RenderBody_PrewarmFollowsTheRuntime_AndKeepsTheOperatorsList(string? inForce, bool libraryPresent, string expected)
    {
        var first = PreloadLine(inForce, libraryPresent);

        Assert.Equal(expected, first);
        Assert.Equal(expected, PreloadLine(first, libraryPresent));

        static string PreloadLine(string? list, bool present)
        {
            var body = ManagedConfFile.RenderBody(SampleInputs(effectivePreloadList: list) with { PrewarmLibraryPresent = present });
            return Assert.Single(DarlingManagedPostgres.ParseConfText(body), a => a.Name == "shared_preload_libraries").Value;
        }
    }

    /// <summary>Pin: <see cref="ManagedConfFile.RenderBody"/> always renders <c>listen_addresses</c> as
    /// exactly loopback (<c>DarlingManagedPostgres.BuildConfAppend</c>'s v1 line) — never the network
    /// address an exposed store's command line adds. Every verification path that reads this rendered text
    /// (<see cref="ManagedConfMigrationRunner.VerifyStepB"/>, <see cref="ManagedConfMigrationRunner.FindUnstampedManagedFileErrors"/>)
    /// depends on that being true — it is the reason the command line always outranks this file for the key,
    /// on every exposed store, every start.</summary>
    [Fact]
    public void RenderBody_ListenAddresses_IsAlwaysLoopbackOnly()
    {
        var body = ManagedConfFile.RenderBody(SampleInputs());

        Assert.Contains("listen_addresses = '127.0.0.1'", body, StringComparison.Ordinal);
    }

    /// <summary>
    /// #4246 (claude-desktop's parity pin, 14:47Z): for EVERY marker in
    /// <see cref="DarlingManagedPostgres.AllManagedConfMarkers"/>, every key that marker's OWN legacy builder
    /// emits must show up in <see cref="ManagedConfFile.RenderBody"/>'s output too. The expected keys are DERIVED
    /// by parsing each builder's actual output (<see cref="DarlingManagedPostgres.ParseConfText"/>) rather than
    /// hand-typed here, so a future vN whose marker is added to <c>AllManagedConfMarkers</c> and whose builder is
    /// written, but whose builder call is never added to <c>RenderBody</c> (exactly this PR's own bug, for v16),
    /// fails this test on its own keys — with no hand roster to forget to update alongside it.
    ///
    /// <para>v14 (the legacy <c>maintenance_work_mem</c> cap) is the one documented skip. <c>RenderBody</c>
    /// decides v14 purely from its own inputs: it reduces the blocks above v14,
    /// reads whatever <c>maintenance_work_mem</c> is in force from that reduction, and calls the SAME
    /// <see cref="DarlingManagedPostgres.NeedsLegacyMaintenanceWorkMemCap"/> predicate
    /// <c>EnsureConfAppended</c>'s own heal uses. The skip is arithmetic, not a missing input: every
    /// <c>maintenance_work_mem</c> value this fixture's memory-sizing builders can ever produce is
    /// <see cref="DarlingManagedPostgres.DeriveMemorySettings"/>'s own value, which is capped at
    /// <see cref="DarlingManagedPostgres.MaintenanceWorkMemCapMb"/> (2047 MB = 2,096,128 kB) for ANY RAM size —
    /// the cap is a MIN in the formula, so raising RAM without bound never raises the derived value past it. That
    /// cap sits 1,023 kB UNDER <see cref="DarlingManagedPostgres.LegacyMaintenanceWorkMemMaxKb"/> (2,097,151 kB) —
    /// deliberately, so a fresh derivation never crosses the very limit v14 exists to cap. So no RAM figure this
    /// fixture could supply (there is no upper bound to check: the derivation's cap makes every RAM equally
    /// incapable) ever drives <c>RenderBody</c> to append v14 on its own. v14 only fires for a value ALREADY on
    /// disk from before this cap existed (a pre-#3909 store) or set directly by <c>ALTER SYSTEM</c> — inputs
    /// <c>RenderBody</c>'s formula-only inputs cannot produce. It is exercised directly by
    /// <c>NeedsLegacyMaintenanceWorkMemCap_OnlyForAnOverLimitValueOnPostgres17OrEarlier</c> in
    /// <c>DarlingManagedPostgresTests</c>, not here.</para>
    /// </summary>
    [Fact]
    public void RenderBody_CarriesEveryManagedConfMarkersOwnedKeys()
    {
        var inputs = SampleInputs();
        var body = ManagedConfFile.RenderBody(inputs);
        var (_, bodyValues) = ExtractValues(body);

        foreach (var marker in DarlingManagedPostgres.AllManagedConfMarkers)
        {
            var representativeBlock = BuildRepresentativeBlockOrNull(marker, inputs);
            if (representativeBlock is null)
            {
                continue; // v14: documented skip above, exercised elsewhere.
            }

            foreach (var (_, key, _) in DarlingManagedPostgres.ParseConfText(representativeBlock))
            {
                Assert.True(
                    bodyValues.ContainsKey(key),
                    $"marker '{marker}' owns key '{key}' (from its own builder's output) but RenderBody's rendered body does not carry it.");
            }
        }
    }

    /// <summary>Maps one <see cref="DarlingManagedPostgres.AllManagedConfMarkers"/> entry to its OWN legacy
    /// builder's output, called with inputs this fixture's <paramref name="inputs"/> can drive (RAM/disk
    /// authoritative, PostgreSQL 18) — the keys asserted against <c>RenderBody</c> are parsed back out of this
    /// text, never hand-typed. Throws for a marker with no entry here, so a marker added to
    /// <c>AllManagedConfMarkers</c> without a corresponding line here fails loudly instead of being silently
    /// skipped.</summary>
    private static string? BuildRepresentativeBlockOrNull(string marker, ManagedConfFile.RenderInputs inputs)
    {
        if (marker == DarlingManagedPostgres.ConfMarker)
        {
            return DarlingManagedPostgres.BuildConfAppend(inputs.Port);
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV2)
        {
            return DarlingManagedPostgres.BuildWorkerSizingConfAppend();
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV3)
        {
            return DarlingManagedPostgres.BuildMemorySizingConfAppend(inputs.RamBytes);
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV4)
        {
            return DarlingManagedPostgres.BuildWriteThroughputConfAppend();
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV5)
        {
            return DarlingManagedPostgres.BuildColocatedSizingConfAppend(inputs.RamBytes);
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV6)
        {
            return DarlingManagedPostgres.BuildLogRotationConfAppend();
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV7)
        {
            return DarlingManagedPostgres.BuildCompressionMemoryConfAppend(inputs.RamBytes);
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV8)
        {
            return DarlingManagedPostgres.BuildHardwareSizingConfAppend(inputs.RamBytes, inputs.HypertableCount);
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV9)
        {
            return DarlingManagedPostgres.BuildTimeZoneConfAppend();
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV10)
        {
            return DarlingManagedPostgres.BuildMessageLocaleConfAppend();
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV11)
        {
            return DarlingManagedPostgres.BuildJobExecutionLoggingConfAppend();
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV12)
        {
            return DarlingManagedPostgres.BuildWalSizingConfAppend(inputs.DataVolumeFreeBytes, inputs.DataVolumeTotalBytes, inputs.PostgresMajor);
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV13)
        {
            return DarlingManagedPostgres.BuildStatementStatisticsConfAppend(inputs.EffectivePreloadList);
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV14)
        {
            return null; // documented skip -- no RAM ever drives RenderBody's own inputs past the cap; see the class doc comment on RenderBody_CarriesEveryManagedConfMarkersOwnedKeys
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV15)
        {
            return DarlingManagedPostgres.BuildWalVolumeConfAppend();
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV16)
        {
            return DarlingManagedPostgres.BuildCheckpointIntervalConfAppend();
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV17)
        {
            return DarlingManagedPostgres.BuildLogLinePrefixConfAppend();
        }

        if (marker == DarlingManagedPostgres.ConfMarkerV18)
        {
            return DarlingManagedPostgres.BuildSlowPlanConfAppend(inputs.EffectivePreloadList);
        }

        throw new InvalidOperationException(
            $"marker '{marker}' is in AllManagedConfMarkers but has no representative-block mapping in this parity test -- add one.");
    }

    private static (List<string> Order, Dictionary<string, string> Values) ExtractValues(string body)
    {
        var order = new List<string>();
        var values = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (_, name, value) in DarlingManagedPostgres.ParseConfText(body))
        {
            if (values.TryAdd(name, value))
            {
                order.Add(name);
            }
            else
            {
                values[name] = value;
            }
        }

        return (order, values);
    }

    /// <summary>
    /// Carries #4342's heal ("Heal the v8 sizing block on stores resized before #4225 (#4207)") into
    /// <c>darling-managed.conf</c>: unlike the v1-v15 postgresql.conf blocks #4342 heals, <see
    /// cref="ManagedConfFile.RenderBody"/> never reads or reuses an existing v8 block's text — every start
    /// re-derives <c>work_mem</c> straight from <see cref="DarlingManagedPostgres.DeriveMemorySettings"/> and
    /// the CURRENT inputs, with nothing on disk to go stale in the first place. So a store whose LAST
    /// postgresql.conf write happened before #4225 (or even before #4207, when work_mem was not re-derived at
    /// all) still gets today's formula the moment darling-managed.conf starts rendering it, with no separate
    /// heal step needed: the current value is the only value this method is capable of writing.
    /// </summary>
    [Fact]
    public void RenderBody_AuthoritativeRam_WorkMemIsAlwaysTheCurrentDerivation_NeverAStaleV8Value()
    {
        // 15.6 GiB: v8's quantization (round-to-nearest-GiB, #2845) rounds this UP to 16 GiB, which
        // DeriveMemorySettings turns into work_mem=32MB. The un-quantized raw byte count derives 31MB
        // instead — a real divergence the 16-64MB clamp does not mask, so this pins that the render takes
        // the CURRENT (quantized) derivation rather than a stale (pre-quantization/pre-#4225) one.
        const long ramBytes = 16_749_363_609L; // ~15.6 GiB
        var body = ManagedConfFile.RenderBody(SampleInputs(ramAuthoritative: true) with { RamBytes = ramBytes });
        var (_, values) = ReduceToLastOccurrenceForTest(body);

        var quantized = DarlingManagedPostgres.QuantizeRam(ramBytes);
        var expected = DarlingManagedPostgres.DeriveMemorySettings(quantized);
        var stale = DarlingManagedPostgres.DeriveMemorySettings(ramBytes); // un-quantized: the stale story

        Assert.True(values.TryGetValue("work_mem", out var workMem));
        Assert.NotEqual(stale.WorkMemMb, expected.WorkMemMb); // sanity: this RAM figure actually diverges
        Assert.Equal($"{expected.WorkMemMb}MB", workMem);
        Assert.NotEqual($"{stale.WorkMemMb}MB", workMem);
    }

    /// <summary>
    /// The other half of #4342's heal: a non-authoritative RAM reading must not carry a stale hardware-sizing
    /// value forward. Because <see cref="ManagedConfFile.RenderBody"/> renders fresh every time rather than
    /// healing a persisted block, "not carrying it forward" here means the v8 block is skipped outright (as
    /// #4342's own <c>ShouldAppendHardwareSizing</c> requires an authoritative reading before acting at all)
    /// and <c>work_mem</c> falls back to v3's always-available derivation — never a value minted from a
    /// reading this render could not trust.
    /// </summary>
    [Fact]
    public void RenderBody_NonAuthoritativeRam_WorkMemFallsBackToV3_NotAStaleHardwareValue()
    {
        var body = ManagedConfFile.RenderBody(SampleInputs(ramAuthoritative: false));
        var (_, values) = ReduceToLastOccurrenceForTest(body);

        var v3Expected = DarlingManagedPostgres.DeriveMemorySettings(17_179_869_184L); // SampleInputs' RamBytes
        Assert.True(values.TryGetValue("work_mem", out var workMem));
        Assert.Equal($"{v3Expected.WorkMemMb}MB", workMem);
    }

    private static (System.Collections.Generic.List<string> Order, System.Collections.Generic.Dictionary<string, string> Values) ReduceToLastOccurrenceForTest(string body)
    {
        var diffs = ManagedConfFile.DiffBodyKeys(string.Empty, body);
        var order = new System.Collections.Generic.List<string>();
        var values = new System.Collections.Generic.Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var diff in diffs)
        {
            if (diff.RenderedValue is not null)
            {
                order.Add(diff.Key);
                values[diff.Key] = diff.RenderedValue;
            }
        }

        return (order, values);
    }

    [Fact]
    public void HasManagedInclude_NoIncludeLine_ReturnsFalse()
    {
        Assert.False(ManagedConfFile.HasManagedInclude("port = 5432\n"));
    }

    [Theory]
    [InlineData("include 'darling-managed.conf'")]
    [InlineData("include darling-managed.conf")]
    public void HasManagedInclude_AnyFormPostgresAccepts_ReturnsTrue(string includeLine)
    {
        Assert.True(ManagedConfFile.HasManagedInclude($"port = 5432\n{includeLine}\n"));
    }

    [Fact]
    public void TryReplaceAtomic_NoExistingFile_WritesContentAndLeavesNoTempFile()
    {
        var dir = Directory.CreateTempSubdirectory("darling-4215-replace-");
        try
        {
            var destPath = Path.Combine(dir.FullName, ManagedConfFile.FileName);
            var succeeded = ManagedConfFile.TryReplaceAtomic(
                destPath, "shared_buffers = '2048MB'\n", ManagedConfFile.DefaultMaxReplaceAttempts, ManagedConfFile.DefaultReplaceRetryDelay, out var error);

            Assert.True(succeeded);
            Assert.Null(error);
            Assert.Equal("shared_buffers = '2048MB'\n", File.ReadAllText(destPath));
            Assert.False(File.Exists(Path.Combine(dir.FullName, ManagedConfFile.TempFileName)));
        }
        finally
        {
            Directory.Delete(dir.FullName, recursive: true);
        }
    }

    [Fact]
    public async Task TryReplaceAtomic_RetriesWhileAnotherHandleHoldsTheFile()
    {
        var dir = Directory.CreateTempSubdirectory("darling-4215-replace-locked-");
        try
        {
            var destPath = Path.Combine(dir.FullName, ManagedConfFile.FileName);
            File.WriteAllText(destPath, "old\n");

            var blocker = new FileStream(destPath, FileMode.Open, FileAccess.Read, FileShare.Read);
            var releaseThread = new Thread(() =>
            {
                TestWait.Elapse(TimeSpan.FromMilliseconds(200));
                blocker.Dispose();
            })
            { IsBackground = true };
            releaseThread.Start();

            var succeeded = ManagedConfFile.TryReplaceAtomic(
                destPath, "new\n", maxAttempts: 200, retryDelay: TimeSpan.FromMilliseconds(50), out var error);

            releaseThread.Join();

            Assert.True(succeeded, error?.Message);
            Assert.Equal("new\n", File.ReadAllText(destPath));
        }
        finally
        {
            Directory.Delete(dir.FullName, recursive: true);
        }
    }

    // #9686: Reaches kernel32.dll through the code under test, and only Windows has it.
    [Trait("Platform", "Windows")]
    [Fact]
    public void WriteManagedConfFile_FreshDirectory_WritesFileAndAppendsIncludeLine()
    {
        var dir = Directory.CreateTempSubdirectory("darling-4215-write-");
        try
        {
            var confPath = Path.Combine(dir.FullName, "postgresql.conf");
            File.WriteAllText(confPath, "# base conf\n");
            var logger = new CapturingTestLogger();
            var cluster = new DarlingManagedPostgres(
                new PostgresConfig { Managed = true, Port = 55432, DataDirectory = dir.FullName }, logger);

            var result = cluster.WriteManagedConfFile(dir.FullName, postgresMajor: 18);

            Assert.True(result.Written);
            Assert.False(result.HandEdited);
            var managedPath = Path.Combine(dir.FullName, ManagedConfFile.FileName);
            Assert.Equal(result.RenderedText, File.ReadAllText(managedPath));
            Assert.Equal(1, CountOccurrences(File.ReadAllText(confPath), "include 'darling-managed.conf'"));

            /* A second call with nothing changed must be a no-op write, and must not touch the include line
               again — "appended once, never duplicated". */
            var second = cluster.WriteManagedConfFile(dir.FullName, postgresMajor: 18);
            Assert.False(second.Written);
            Assert.Equal(1, CountOccurrences(File.ReadAllText(confPath), "include 'darling-managed.conf'"));
        }
        finally
        {
            Directory.Delete(dir.FullName, recursive: true);
        }
    }

    private static Dictionary<string, string> ManagedFileValues(string dataDirectory)
        => DarlingManagedPostgres.ParseConfText(File.ReadAllText(Path.Combine(dataDirectory, ManagedConfFile.FileName)))
            .ToDictionary(a => a.Name, a => a.Value, StringComparer.OrdinalIgnoreCase);

    /// <summary>The value PostgreSQL ends up with from postgresql.conf and what it includes: the last assignment
    /// across the files, following the include (<c>ReadConfAssignments</c> reads them in the server's order).</summary>
    private static string? EffectiveValue(string dataDirectory, string key)
        => DarlingManagedPostgres.ReadConfAssignments(Path.Combine(dataDirectory, "postgresql.conf"), key)
            .Select(a => a.Value).LastOrDefault();

    /// <summary>
    /// A store migrated before a key became managed keeps the operator's line for it above the include, where
    /// <c>ManagedConfMigration.Rewrite</c> never moves it, and the include sits at the end of the file (#7370). The
    /// start path leaves the key out of <c>darling-managed.conf</c> rather than override that line, and says so.
    /// The file is first written with the key, as the build before this change did, so the heal of an existing
    /// managed file is covered too.
    /// </summary>
    // #9686: Reaches kernel32.dll through the code under test, and only Windows has it.
    [Trait("Platform", "Windows")]
    [Fact]
    public void WriteManagedConfFile_OperatorLineAboveTheInclude_StaysInForce_AndTheKeyIsLeftOut()
    {
        const string key = "random_page_cost";
        const string operatorValue = "2.5";
        var dir = Directory.CreateTempSubdirectory("darling-7370-pinned-");
        try
        {
            var confPath = Path.Combine(dir.FullName, "postgresql.conf");
            File.WriteAllText(confPath, "# base conf\n");
            var logger = new CapturingTestLogger();
            var cluster = new DarlingManagedPostgres(
                new PostgresConfig { Managed = true, Port = 55432, DataDirectory = dir.FullName }, logger);

            var first = cluster.WriteManagedConfFile(dir.FullName, postgresMajor: 18);
            Assert.True(first.Written);
            Assert.True(ManagedFileValues(dir.FullName).ContainsKey(key));
            var managedValue = EffectiveValue(dir.FullName, key);
            Assert.NotEqual(operatorValue, managedValue);

            /* The operator's own line near the top, the stock commented line uncommented and edited in place. */
            File.WriteAllText(confPath, $"#{key} = 2\n{key} = {operatorValue}\n" + File.ReadAllText(confPath));
            var second = cluster.WriteManagedConfFile(dir.FullName, postgresMajor: 18);

            Assert.True(second.Written);
            Assert.False(ManagedFileValues(dir.FullName).ContainsKey(key));
            Assert.Equal(operatorValue, EffectiveValue(dir.FullName, key));
            Assert.Contains(
                logger.Lines,
                line => line.Contains(key, StringComparison.Ordinal)
                    && line.Contains("line 2", StringComparison.Ordinal)
                    && line.Contains("stays in force", StringComparison.Ordinal));

            /* Nothing else about the file changed: the other managed keys are all still there. */
            var values = ManagedFileValues(dir.FullName);
            Assert.True(values.ContainsKey("shared_buffers"));
            var firstKeyCount = DarlingManagedPostgres.ParseConfText(first.RenderedText).Count();
            Assert.Equal(firstKeyCount - 1, DarlingManagedPostgres.ParseConfText(second.RenderedText).Count());

            /* A start with the operator's line still there writes nothing new. */
            var third = cluster.WriteManagedConfFile(dir.FullName, postgresMajor: 18);
            Assert.False(third.Written);
        }
        finally
        {
            Directory.Delete(dir.FullName, recursive: true);
        }
    }

    /// <summary>The post-start Legacy Step A gathers its inputs through the same method as the start path's write and
    /// never calls <c>WriteManagedConfFile</c>, so the log line comes from the gather: once per call, with the key, the
    /// value and the line.</summary>
    // #9686: Reaches kernel32.dll through the code under test, and only Windows has it.
    [Trait("Platform", "Windows")]
    [Fact]
    public void GatherManagedConfRenderInputs_OperatorLineAboveTheInclude_LogsOnceAndPinsTheKey()
    {
        var dir = Directory.CreateTempSubdirectory("darling-7370-gather-");
        try
        {
            File.WriteAllText(
                Path.Combine(dir.FullName, "postgresql.conf"),
                "# base conf\nrandom_page_cost = 2.5\ninclude 'darling-managed.conf'\n");
            var logger = new CapturingTestLogger();
            var cluster = new DarlingManagedPostgres(
                new PostgresConfig { Managed = true, Port = 55432, DataDirectory = dir.FullName }, logger);

            var inputs = cluster.GatherManagedConfRenderInputs(dir.FullName, postgresMajor: 18);

            Assert.Equal(new ManagedConfFile.OperatorPinnedLine(2, "2.5"), inputs.OperatorPinned!["random_page_cost"]);
            Assert.Single(
                logger.Lines,
                line => line.Contains("random_page_cost", StringComparison.Ordinal)
                    && line.Contains("line 2", StringComparison.Ordinal)
                    && line.Contains("stays in force", StringComparison.Ordinal));
        }
        finally
        {
            Directory.Delete(dir.FullName, recursive: true);
        }
    }

    /// <summary>#13984: the library file of the runtime about to start decides on every start. A store written by an earlier build
    /// gains pg_prewarm once, loses it when the runtime under the same path no longer holds the file, and an operator's list below the
    /// include stays the one in force.</summary>
    // #9686: Reaches kernel32.dll through the code under test, and only Windows has it.
    [Trait("Platform", "Windows")]
    [Fact]
    public void WriteManagedConfFile_PrewarmFollowsTheLibraryFileOfTheRuntime()
    {
        const string key = "shared_preload_libraries";
        var dir = Directory.CreateTempSubdirectory("darling-13984-");
        try
        {
            var dataDirectory = Path.Combine(dir.FullName, "pg");
            var bin = Path.Combine(dir.FullName, "pgsql", "bin");
            var library = Path.Combine(dir.FullName, "pgsql", "lib", "pg_prewarm.dll");
            Directory.CreateDirectory(dataDirectory);
            Directory.CreateDirectory(bin);
            Directory.CreateDirectory(Path.GetDirectoryName(library)!);
            File.WriteAllText(library, string.Empty);
            var confPath = Path.Combine(dataDirectory, "postgresql.conf");
            File.WriteAllText(confPath, "shared_preload_libraries = 'own_a,timescaledb'\n");
            var logger = new CapturingTestLogger();
            var cluster = new DarlingManagedPostgres(
                new PostgresConfig { Managed = true, Port = 55432, DataDirectory = dataDirectory }, logger);

            cluster.WriteManagedConfFile(dataDirectory, postgresMajor: 18);
            Assert.Equal("own_a,timescaledb,pg_stat_statements,auto_explain", EffectiveValue(dataDirectory, key));

            Assert.True(cluster.WriteManagedConfFile(dataDirectory, 18, bin).Written);
            Assert.Equal("own_a,timescaledb,pg_stat_statements,auto_explain,pg_prewarm", EffectiveValue(dataDirectory, key));
            Assert.False(cluster.WriteManagedConfFile(dataDirectory, 18, bin).Written);
            Assert.DoesNotContain(logger.Lines, line => line.Contains(library, StringComparison.Ordinal));

            File.Delete(library);
            Assert.True(cluster.WriteManagedConfFile(dataDirectory, 18, bin).Written);
            Assert.Equal("own_a,timescaledb,pg_stat_statements,auto_explain", EffectiveValue(dataDirectory, key));
            Assert.Single(logger.Lines, line => line.Contains(library, StringComparison.Ordinal));

            File.WriteAllText(library, string.Empty);
            File.AppendAllText(confPath, "shared_preload_libraries = 'timescaledb,own_b'\n");
            cluster.WriteManagedConfFile(dataDirectory, 18, bin);
            Assert.Equal("timescaledb,own_b", EffectiveValue(dataDirectory, key));

            File.AppendAllText(Path.Combine(dataDirectory, ManagedConfFile.FileName), "work_mem = '5MB'\n");
            File.Delete(library);
            var handEditLogger = new CapturingTestLogger();
            var afterHandEdit = new DarlingManagedPostgres(
                new PostgresConfig { Managed = true, Port = 55432, DataDirectory = dataDirectory }, handEditLogger);
            Assert.True(afterHandEdit.WriteManagedConfFile(dataDirectory, 18, bin).HandEdited);
            Assert.Contains("runs without pg_prewarm", Assert.Single(handEditLogger.Lines, line => line.Contains(library, StringComparison.Ordinal)), StringComparison.Ordinal);

            File.AppendAllText(confPath, "shared_preload_libraries = 'timescaledb,$libdir/pg_prewarm'\n");
            afterHandEdit.WriteManagedConfFile(dataDirectory, 18, bin);
            Assert.Contains(handEditLogger.Lines, line => line.Contains(library, StringComparison.Ordinal)
                && line.Contains("postgresql.conf line", StringComparison.Ordinal) && line.Contains("names pg_prewarm", StringComparison.Ordinal));
        }
        finally
        {
            Directory.Delete(dir.FullName, recursive: true);
        }
    }

    // #9686: Reaches kernel32.dll through the code under test, and only Windows has it.
    [Trait("Platform", "Windows")]
    [Fact]
    public void WriteManagedConfFile_NoOperatorLine_StillGetsTheManagedValues()
    {
        var dir = Directory.CreateTempSubdirectory("darling-7370-unpinned-");
        try
        {
            File.WriteAllText(Path.Combine(dir.FullName, "postgresql.conf"), "#random_page_cost = 4.0\n");
            var cluster = new DarlingManagedPostgres(
                new PostgresConfig { Managed = true, Port = 55432, DataDirectory = dir.FullName }, new CapturingTestLogger());

            cluster.WriteManagedConfFile(dir.FullName, postgresMajor: 18);

            var values = ManagedFileValues(dir.FullName);
            Assert.Equal("1.1", values["random_page_cost"]);
            Assert.Equal("1.1", EffectiveValue(dir.FullName, "random_page_cost"));
        }
        finally
        {
            Directory.Delete(dir.FullName, recursive: true);
        }
    }

    /// <summary>Step A's two readers of the file agree with a file that leaves a pinned key out: the snapshot-valued
    /// render does not invent the line, and the allowed-additions map (<c>ManagedOnlyKeys</c>) does not turn the
    /// operator's own applied row into a mismatch, since the key is in the before-snapshot with the same value.</summary>
    [Fact]
    public void RenderWithValues_AndStepACompare_AgreeWithAFileThatLeavesAPinnedKeyOut()
    {
        var pinned = new Dictionary<string, ManagedConfFile.OperatorPinnedLine>
        {
            ["random_page_cost"] = new(3, "2.5"),
        };
        var inputs = SampleInputs() with { OperatorPinned = pinned };

        var text = ManagedConfFile.RenderWithValues(inputs, new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["random_page_cost"] = "2.5",
            ["shared_buffers"] = "1GB",
        });

        var written = DarlingManagedPostgres.ParseConfText(text).Select(a => a.Name).ToList();
        Assert.DoesNotContain("random_page_cost", written);
        Assert.Contains("shared_buffers", written);

        /* The same inputs without the pin do write the key, so the absence above is the pin's doing. */
        var unpinned = ManagedConfFile.RenderWithValues(SampleInputs(), new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase));
        Assert.Contains("random_page_cost", DarlingManagedPostgres.ParseConfText(unpinned).Select(a => a.Name));

        /* Step A: the operator's row is applied before and after, with the same value. */
        var operatorRow = new FileSettingRow("postgresql.conf", 3, "random_page_cost", "2.5", true, null);
        var (match, mismatches) = ManagedConfFileSettings.Compare(
            new[] { operatorRow }, new[] { operatorRow }, ManagedConfFile.ManagedOnlyKeys);
        Assert.True(match);
        Assert.Empty(mismatches);
    }

    /// <summary>A line below the include already wins over the managed file, so it is not a pin and the key stays.</summary>
    [Fact]
    public void FindOperatorLinesAboveInclude_ALineBelowTheInclude_IsNotListed()
    {
        var conf = "# base\ninclude 'darling-managed.conf'\nrandom_page_cost = 2.5\n";

        Assert.Empty(ManagedConfFile.FindOperatorLinesAboveInclude(conf));
    }

    /// <summary>A conf with no include yet is a legacy conf: the migration's rule 3 moves the operator line, so nothing is left out.</summary>
    [Fact]
    public void FindOperatorLinesAboveInclude_NoInclude_ListsNothing()
        => Assert.Empty(ManagedConfFile.FindOperatorLinesAboveInclude("random_page_cost = 2.5\n"));

    /// <summary>
    /// A line inside one of the product's own marker blocks is never the operator's: the same assignment placed
    /// outside the block is listed (so the empty result is the block's doing, not a parse miss).
    /// </summary>
    [Fact]
    public void FindOperatorLinesAboveInclude_ALineInsideAnOldMarkerBlock_NeverCounts()
    {
        var block = DarlingManagedPostgres.BuildWorkerSizingConfAppend().TrimEnd('\n').Split('\n').ToList();
        var markerIndex = block.FindIndex(l => l.Contains(DarlingManagedPostgres.ConfMarkerV2, StringComparison.Ordinal));
        Assert.True(markerIndex >= 0 && block.Count >= markerIndex + 3, "the v2 block should hold its marker and at least two assignments");
        var inside = new List<string>(block);
        inside.Insert(markerIndex + 1, "random_page_cost = 8");
        var include = "include 'darling-managed.conf'";

        var withLineInsideTheBlock = string.Join('\n', inside) + "\n" + include + "\n";
        var withLineBeforeTheBlock = "random_page_cost = 8\n" + string.Join('\n', block) + "\n" + include + "\n";

        Assert.Empty(ManagedConfFile.FindOperatorLinesAboveInclude(withLineInsideTheBlock));
        var outside = ManagedConfFile.FindOperatorLinesAboveInclude(withLineBeforeTheBlock);
        Assert.Equal("8", outside["random_page_cost"].Value);
        Assert.Equal(1, outside["random_page_cost"].Line);
    }

    // #9686: Reaches kernel32.dll through the code under test, and only Windows has it.
    [Trait("Platform", "Windows")]
    [Fact]
    public void WriteManagedConfFile_HandEditedFile_IsNeverOverwritten()
    {
        var dir = Directory.CreateTempSubdirectory("darling-4215-handedit-");
        try
        {
            var confPath = Path.Combine(dir.FullName, "postgresql.conf");
            File.WriteAllText(confPath, "# base conf\n");
            var logger = new CapturingTestLogger();
            var cluster = new DarlingManagedPostgres(
                new PostgresConfig { Managed = true, Port = 55432, DataDirectory = dir.FullName }, logger);

            var first = cluster.WriteManagedConfFile(dir.FullName, postgresMajor: 18);
            Assert.True(first.Written);

            var managedPath = Path.Combine(dir.FullName, ManagedConfFile.FileName);
            var parsed = ManagedConfFile.ParseExisting(first.RenderedText);
            var header = first.RenderedText[..^parsed.Body.Length];
            var handEditedText = header + parsed.Body.Replace("= '", "= 'HANDEDITED-", StringComparison.Ordinal);
            File.WriteAllText(managedPath, handEditedText);

            var second = cluster.WriteManagedConfFile(dir.FullName, postgresMajor: 18);

            Assert.False(second.Written);
            Assert.True(second.HandEdited);
            Assert.NotEmpty(second.ChangedKeys);
            Assert.Equal(handEditedText, File.ReadAllText(managedPath));
            Assert.True(logger.CountAtLevel(LogLevel.Warning) > 0, logger.Joined);
        }
        finally
        {
            Directory.Delete(dir.FullName, recursive: true);
        }
    }

    [Fact]
    public void EnsureManagedIncludeLine_MissingLine_AppendsOnceAndWarnsOnlyOnce()
    {
        var dir = Directory.CreateTempSubdirectory("darling-4215-include-");
        try
        {
            var confPath = Path.Combine(dir.FullName, "postgresql.conf");
            File.WriteAllText(confPath, "port = 5432\n");
            var logger = new CapturingTestLogger();
            var cluster = new DarlingManagedPostgres(
                new PostgresConfig { Managed = true, Port = 55432, DataDirectory = dir.FullName }, logger);

            cluster.EnsureManagedIncludeLine(dir.FullName);
            Assert.Equal(1, CountOccurrences(File.ReadAllText(confPath), "include 'darling-managed.conf'"));
            Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));

            cluster.EnsureManagedIncludeLine(dir.FullName);
            Assert.Equal(1, CountOccurrences(File.ReadAllText(confPath), "include 'darling-managed.conf'"));
            Assert.Equal(1, logger.CountAtLevel(LogLevel.Warning));
        }
        finally
        {
            Directory.Delete(dir.FullName, recursive: true);
        }
    }
}
