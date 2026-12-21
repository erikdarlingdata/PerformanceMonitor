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
using System.Linq;
using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using System.Reflection;
using System.Runtime.Versioning;
using System.Security.Cryptography;
using System.Security.Principal;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service.Hosting;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service;

public static partial class DarlingCliCommands
{
    /* ================================================================================================
       --backfill-rollups: the staged, disk-preflighted rollup backfill (#1759 Phase 2).

       Why an operator verb and not a startup step: the #1680 arming gate is ALL-OR-NOTHING, so a store
       with a year of raw has to materialize the WHOLE history before the first purge arms and reclaims
       anything. Peak disk comes BEFORE any relief. Running that automatically at service start, on the
       exact stores worst affected (one already down to ~150 GB free), is a plausible disk-exhaustion
       event -- so it is explicit, preflighted, and refuses with numbers rather than filling the volume.

       This verb's job ENDS AT COVERAGE. It never arms a retention policy: the arming gate already
       self-heals, checking coverage on every service start and releasing the held purges by itself once
       a rollup genuinely covers raw. Arming here would duplicate that decision in a second place, and
       the whole reason nothing has been lost on these stores is that exactly one thing decides it.
       ================================================================================================ */

    /// <summary><c>--collapse-legacy-slices</c> (#1912): collapses the Query Store rows that #1907 stored as two additive rows (an interval's flushed and still-in-memory slice), then re-materializes the rollups they fed.
    /// Bounded by raw retention: older rows keep their understated counts, so run it promptly after upgrading.
    /// The refresh is clamped to the rows actually collapsed: a refresh over dropped raw chunks destroys the materialization there (pinned by <c>QueryStoreSliceRepairLiveTests</c>, #1759, #1793).
    /// Safe to re-run: the signature (rows sharing the dedup key and <c>collection_time</c>) cannot match a row collected since #1907.
    /// Returns 0 when the repair completed or had nothing to do, 1 on a load, mode or credential error.</summary>
    public static async Task<int> CollapseLegacySlicesAsync(
        string? configPath, bool dryRun, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(error);

        DarlingConfig config;
        try
        {
            config = DarlingConfig.Load(configPath);
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not load configuration: {ex.Message}");
            return 1;
        }

        var postgres = config.Postgres;
        if (postgres is null)
        {
            error.WriteLine("postgres section is required.");
            return 1;
        }

        /* Windows is needed only for a MANAGED store's DPAPI credential (#6071). A bring-your-own store runs here. */
        if (ManagedStoreCredentialRefusal("--collapse-legacy-slices", OperatingSystem.IsWindows(), postgres.Managed) is { } platformRefusal)
        {
            error.WriteLine(platformRefusal);
            return 1;
        }

        if (!TryBuildStoreConnectionString(postgres, out var connectionString, out var unusable))
        {
            error.WriteLine(unusable);
            return 1;
        }

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            error.WriteLine(postgres.Managed && OperatingSystem.IsWindows()
                ? DarlingStoreBootstrapEvidence.MissingStoreCredentialMessage(postgres)
                : "postgres.connectionString is empty, so there is no store to repair.");
            return 1;
        }

        await using var connection = PostgresTlsChainPolicy.CreateConnection(
            DarlingStoreConnection.PinSessionTimeZoneUtc(
                DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName)));
        try
        {
            await connection.OpenAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not connect to the store: {ex.Message}");
            return 1;
        }

        output.WriteLine();
        output.WriteLine("PerformanceMonitor Darling — Query Store slice repair (--collapse-legacy-slices)");
        output.WriteLine();

        QueryStoreSliceRepair.Survey survey;
        try
        {
            survey = await QueryStoreSliceRepair.SurveyAsync(connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not survey query_store_stats: {ex.Message}");
            return 1;
        }

        if (!survey.HasWork)
        {
            output.WriteLine("  Nothing to repair — no Query Store rows carry the pre-fix split-slice signature.");
            output.WriteLine();
            output.WriteLine("  That is the expected result on a store that has only ever run builds carrying the");
            output.WriteLine("  collection-side fix, and on any store where a previous run already repaired them.");
            return 0;
        }

        output.WriteLine($"  Split intervals found : {survey.SplitGroups:N0}");
        output.WriteLine($"  Rows involved         : {survey.SplitRows:N0}  (collapsing to {survey.SplitGroups:N0}, removing {survey.RowsRemoved:N0})");
        output.WriteLine($"  Collection-time span  : {survey.OldestUtc:yyyy-MM-dd HH:mm} .. {survey.NewestUtc:yyyy-MM-dd HH:mm} UTC");
        output.WriteLine();
        output.WriteLine("  Only rows still held in the raw tier can be repaired. Query Store history older than");
        output.WriteLine("  raw retention keeps its understated counts permanently — see the release notes.");
        output.WriteLine();

        if (dryRun)
        {
            output.WriteLine("  DRY RUN — nothing was changed.");
            return 0;
        }

        /* SLICED, not one call over the whole span. CollapseSliceAsync runs each slice in ONE
           transaction, and that transaction takes locks on the raw chunks it touches — which the compression
           policy also wants. Handing it the entire survey span would make one long transaction sitting across
           however much history the store keeps, which is exactly the lock-duration family that has bitten this
           repo before (#1564/#1567).

           Slice width is ADAPTIVE (#2105 round three): a day is the fast default, but on the field store
           that motivated this the FIRST day-wide stage aggregation blew through the 15-minute statement
           timeout — the operator watched it die at minute ~15 with the bare stream exception, three walls
           deep. A failed slice now halves the window and retries the SAME start (the shared
           QueryStoreBackfillState.AdaptiveSpan schedule the backfill worker uses, 24h base → 22.5m floor),
           a completed slice resets to full width, and only a slice that fails AT the floor gives up to the
           existing re-run message. Narrowing is announced so the operator sees progress, not a hang.

           The half-open upper bound includes the newest collapsed row — the survey reports that instant
           itself, not a bound past it — hence the final slice's one-second nudge. */
        long removed = 0;
        var sliceStart = survey.OldestUtc!.Value.Date;
        var spanStart = sliceStart;
        var collapseEnd = survey.NewestUtc!.Value.AddSeconds(1);
        var fullWidth = TimeSpan.FromDays(1);
        var consecutiveFailures = 0;
        var retriedAtWidth = false;

        while (sliceStart < collapseEnd)
        {
            var span = QueryStoreBackfillState.AdaptiveSpan(fullWidth, consecutiveFailures);
            var sliceEnd = sliceStart + span;
            if (sliceEnd > collapseEnd)
            {
                sliceEnd = collapseEnd;
            }

            /* The width the slice ACTUALLY covers — the final slice clamps to the range end, so the
               nominal AdaptiveSpan width can overstate it, and both the retry decision and the operator
               messages must speak in real terms (review catch). */
            var actualWidth = sliceEnd - sliceStart;

            try
            {
                var sliceRemoved = await QueryStoreSliceRepair.CollapseSliceAsync(
                    connection, sliceStart, sliceEnd, cancellationToken);
                removed += sliceRemoved;

                /* Per-slice progress (#2105 operator feedback): the run used to be SILENT between the
                   survey banner and DONE — on a big backlog that is an hour-plus of blank console that
                   reads as a hang, on the exact stores where trust in this verb is already bruised.
                   Percent is of the survey's own span, so it always ends at 100. */
                var pctDone = 100.0 * (sliceEnd - spanStart).Ticks / (collapseEnd - spanStart).Ticks;
                output.WriteLine($"  [OK] {sliceStart:yyyy-MM-dd HH:mm} +{actualWidth.TotalMinutes:F0}m — {sliceRemoved:N0} removed ({pctDone:F0}% of span, {removed:N0} total)");

                consecutiveFailures = 0;
                retriedAtWidth = false;
                sliceStart = sliceEnd;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                var next = NextNarrowingFailureCount(fullWidth, consecutiveFailures, actualWidth);

                /* A slice already at/below the adaptive floor (usually the clamped final tail — nothing
                   says the leftover is ≥ the floor) can't be narrowed, but its likeliest failure is the
                   transient/connection kind the fresh-connection retry exists for — so it earns ONE
                   same-width retry before the give-up (review catch: giving up on the tail's first
                   failure silently exempted the run's usual last slice from the retry mechanism). */
                var sameWidthRetry = next is null && !retriedAtWidth;

                if (next is int || sameWidthRetry)
                {
                    /* The statement-timeout failure this loop exists to survive surfaces as a broken
                       STREAM, not a clean server-side cancel — the connection underneath is very likely
                       dead, and retrying on it would fail instantly through every halving step (review
                       catch). Cycle it: close is safe on a broken connection, and reopen draws a fresh
                       physical connection. Session state doesn't matter — the slice's SET LOCAL and
                       per-command timeouts are transaction/command scoped. A failed REOPEN degrades to
                       the same clean idempotent-rerun message as every other failure here, never an
                       unhandled crash (review catch — this verb has no caller safety net). */
                    try
                    {
                        await connection.CloseAsync();
                        await connection.OpenAsync(cancellationToken);
                    }
                    catch (Exception reopenEx) when (reopenEx is not OperationCanceledException)
                    {
                        error.WriteLine(Inv($"  The collapse failed after {CountText.Plural(removed, "row")}; the slice at {sliceStart:yyyy-MM-dd HH:mm} failed ({FirstLineOf(ex.Message)}) and the store connection could not be reopened: {FirstLineOf(reopenEx.Message)}"));
                        error.WriteLine("  Slices already committed are safe. Re-run to continue — the repair is idempotent.");
                        return 1;
                    }

                    if (next is int narrowerFailures)
                    {
                        consecutiveFailures = narrowerFailures;
                        retriedAtWidth = false;
                        var narrower = QueryStoreBackfillState.AdaptiveSpan(fullWidth, narrowerFailures);
                        output.WriteLine($"  [RETRY] slice {sliceStart:yyyy-MM-dd HH:mm} +{actualWidth.TotalMinutes:F0}m failed ({FirstLineOf(ex.Message)}); narrowing to {narrower.TotalMinutes:F0}m and retrying.");
                    }
                    else
                    {
                        retriedAtWidth = true;
                        output.WriteLine($"  [RETRY] slice {sliceStart:yyyy-MM-dd HH:mm} +{actualWidth.TotalMinutes:F0}m failed ({FirstLineOf(ex.Message)}); already at the narrowest width — retrying once on a fresh connection.");
                    }

                    continue;
                }

                /* Narrowing exhausted AND the same-width retry spent — this range cannot be repaired
                   unattended. Each slice is its own transaction, so earlier slices are already committed
                   and are not lost — and the collapse is idempotent, so re-running picks up where this
                   stopped. */
                error.WriteLine(Inv($"  The collapse failed after {CountText.Plural(removed, "row")}; the failing {actualWidth.TotalMinutes:F0}m slice at {sliceStart:yyyy-MM-dd HH:mm} was rolled back: {ex.Message}"));
                error.WriteLine("  Slices already committed are safe. Re-run to continue — the repair is idempotent.");
                return 1;
            }
        }

        output.WriteLine($"  Collapsed. Rows removed: {removed:N0}");
        output.WriteLine();

        /* Re-materialize every rollup fed by query_store_stats, in the dependency order RollupBackfill.Targets
           already carries — a rollup refreshed before its source materializes nothing, reports success, and
           consumes the invalidations that covered the range. The window is the collapsed rows' own span,
           widened to whole buckets so a partially-covered bucket is recomputed rather than left half-old. */
        var freeze = await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, DateTime.UtcNow, cancellationToken);
        var affected = QueryStoreSliceRepairRefreshTargets(freeze);
        if (RollupBackfill.FrozenLegacyQueryStoreHourlySkipLine(freeze) is string sliceSkip)
        {
            output.WriteLine($"  [SKIP] {sliceSkip}");
        }

        /* ONE disclosure for the whole run, so a pre-2.21 store's missing `options` parameter is reported once
           rather than per rollup — and reported at all, which is the point of it being required (#1797). */
        var disclosure = new RefreshDisclosure(message => output.WriteLine($"  [NOTE] {message}"));

        var refreshed = 0;
        var floorSkipped = 0;
        foreach (var target in affected)
        {
            var from = Floor(survey.OldestUtc!.Value, target.BucketWidth);
            var to = Floor(survey.NewestUtc!.Value, target.BucketWidth) + target.BucketWidth;

            try
            {
                var repair = await RollupBackfill.RepairResultAsync(connection, target.View, from, to, disclosure, cancellationToken);
                if (repair.SkippedBelowFloor is DateTime skippedFloor)
                {
                    /* #10692: the rollup's refresh floor left the whole range out, so nothing was re-materialized. It is not a failure to
                       retry: a re-run clamps the same way. */
                    floorSkipped++;
                    output.WriteLine(RepairSkipLine(target.View, from, to, skippedFloor, PartialDayReason(repair)));
                    continue;
                }

                refreshed++;
                output.WriteLine(RepairOkLine(target.View, from, to, repair.RefreshedFrom, repair.LeftAloneDays));
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"  [FAIL] {target.View}: {ex.Message}");
            }
        }

        output.WriteLine();
        output.WriteLine(refreshed + floorSkipped == affected.Count
            ? $"  DONE — {CountText.Plural(removed, "row")} collapsed, {CountText.Plural(refreshed, "rollup")} re-materialized" + (floorSkipped > 0 ? $", {CountText.Plural(floorSkipped, "rollup")} skipped below the refresh floor." : ".")
            : $"  PARTIAL — {CountText.Plural(removed, "row")} collapsed, {refreshed} of {CountText.Plural(affected.Count, "rollup")} re-materialized" + (floorSkipped > 0 ? $", {CountText.Plural(floorSkipped, "rollup")} skipped below the refresh floor" : "") + ". The collapse itself is committed; re-run to retry the rollups.");

        return 0;
    }

    /// <summary>The slice repair's line for a rollup the refresh floor left out entirely (#10692), naming what the view holds below its floor.
    /// A floor of <see cref="DateTime.MaxValue"/> is a source that holds no row, said as that.
    /// <paramref name="partialDayReason"/> (#10809) replaces the floor's reason when the range was only the partial day (<see cref="PartialDayReason"/>).</summary>
    internal static string RepairSkipLine(string view, DateTime from, DateTime to, DateTime floor, string? partialDayReason = null)
    {
        var span = $"{from:yyyy-MM-dd HH:mm} .. {to:yyyy-MM-dd HH:mm} UTC";
        if (partialDayReason is not null)
        {
            return $"  [SKIP] {view}: not re-materialized. {span}: {partialDayReason}.";
        }

        if (floor == DateTime.MaxValue)
        {
            return $"  [SKIP] {view}: not re-materialized. {span}: its source holds no rows, so a refresh would delete the rows it holds.";
        }

        var holds = string.Equals(view, TimescaleSupport.QueryStoreStatsCorrectedDailyView, StringComparison.Ordinal)
            ? "it holds the days copied from the legacy daily and the days its source's retention drops, and a refresh would delete them"
            : "its source's retention has dropped or is about to drop the hours behind its days, and a refresh would delete them";
        return $"  [SKIP] {view}: not re-materialized. {span} lies below this rollup's refresh floor of {FloorText(floor)}, where {holds}.";
    }

    /// <summary>The slice repair's line for a rollup that was re-materialized (#10692): the bounds the refresh ran over. When the refresh
    /// floor moved the start up, <paramref name="refreshedFrom"/> is that start and the line says the part below it was left as it is.
    /// <paramref name="leftAloneDays"/> (#10809) are the days of the window a day-grain split left as they were, because the interval daily
    /// holds them in part. They are named after the bounds, so the line does not claim a day that was not rebuilt.</summary>
    internal static string RepairOkLine(string view, DateTime from, DateTime to, DateTime? refreshedFrom, IReadOnlyList<DateTime>? leftAloneDays = null)
    {
        var start = refreshedFrom is DateTime clamped && clamped > from ? clamped : from;
        var line = $"  [OK]   {view}: re-materialized {start:yyyy-MM-dd HH:mm} .. {to:yyyy-MM-dd HH:mm} UTC";
        if (start > from)
        {
            line += $" ({from:yyyy-MM-dd HH:mm} .. {start:yyyy-MM-dd HH:mm} UTC lies below its refresh floor and was left as it is)";
        }

        var inside = (leftAloneDays ?? Array.Empty<DateTime>()).Where(day => day >= start && day < to).OrderBy(day => day).ToList();
        return inside.Count > 0
            ? line + $" (left as it was: {string.Join(", ", inside.Select(day => day.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture)))})"
            : line;
    }

    /// <summary>The skip's own cause when the range was only the partial day the interval daily holds in part (#10809), which
    /// <see cref="RefreshResult.SkipReason"/> says, and null when the cause is the refresh floor, which the caller words per view and per
    /// hour. The skip's floor is the day after the partial day, so naming it as a refresh floor blames the wrong thing.</summary>
    internal static string? PartialDayReason(RefreshResult skipped)
        => skipped.SkippedBelowFloor is DateTime floor && !string.Equals(skipped.SkipReason, RollupBackfill.FloorSkipReason(floor), StringComparison.Ordinal)
            ? skipped.SkipReason
            : null;

    /// <summary>The reason a skipped <c>--backfill-rollups</c> slice adds to the short-cause list (#10809 review): the partial day, or the
    /// refresh floor worded through <see cref="FloorReason"/>, so the SHORT line names an hourly floor's hour the way the slice line does.</summary>
    internal static string SliceSkipReason(RefreshResult slice)
        => PartialDayReason(slice) ?? FloorReason(slice.SkippedBelowFloor!.Value);

    /// <summary>A refresh floor as text: the day for a midnight, which every daily's floor is, and the day with its hour for the corrected
    /// hourly's floor, which is the interval hourly's oldest bucket and can fall on any hour (#10809).</summary>
    internal static string FloorText(DateTime floor)
        => floor.ToString(floor.TimeOfDay == TimeSpan.Zero ? "yyyy-MM-dd" : "yyyy-MM-dd HH:mm", CultureInfo.InvariantCulture);

    /// <summary>The reason text for a skip at the refresh floor: <see cref="RollupBackfill.FloorSkipReason"/>, with an hourly floor's hour.</summary>
    internal static string FloorReason(DateTime floor)
        => floor == DateTime.MaxValue ? RollupBackfill.FloorSkipReason(floor) : "it lies below its refresh floor of " + FloorText(floor);

    /// <summary>The <c>--backfill-rollups</c> slice line's skip text (#10692), with no date for a source that holds no rows. A skip that was
    /// only the partial day says so through <paramref name="partialDayReason"/> (#10809).</summary>
    internal static string SliceSkipText(DateTime floor, string? partialDayReason = null)
        => partialDayReason is not null
            ? $", skipped: {partialDayReason}"
            : floor == DateTime.MaxValue
                ? ", skipped: its source holds no rows"
                : $", skipped: below this rollup's refresh floor of {FloorText(floor)}";

    /// <summary>The <c>--backfill-rollups</c> line for the forced whole-range refresh the floor left out entirely (#10720): it says the
    /// refresh was skipped and why, so the shortfall that follows is not read as a refresh that ran and reached nothing.</summary>
    internal static string EscalationSkipLine(string view, DateTime floor, string? partialDayReason = null)
        => $"    {view}: the forced refresh did not run, {partialDayReason ?? FloorReason(floor)}.";

    /// <summary>Why a <c>--backfill-rollups</c> rollup is still short after its slices (#10809). A failed slice is named first. Slices the
    /// refresh floor skipped are counted apart from the batch cap, with the reason each gave, because a skipped slice added no coverage
    /// and a re-run skips it the same way. Only when no slice was skipped is the silent batch cap the suspect.</summary>
    internal static string SliceShortCause(bool sliceFailed, long slicesRun, int floorSkippedSlices, IReadOnlyList<string> skipReasons)
    {
        if (sliceFailed)
        {
            return " (a slice failed above).";
        }

        if (floorSkippedSlices > 0)
        {
            var text = $" ({floorSkippedSlices:N0} of {slicesRun:N0} slices were skipped, {string.Join(" and ", skipReasons)}, so they added no coverage, and a re-run skips them the same way)";
            return floorSkippedSlices < slicesRun
                ? text + ". The other slices reported success, and a refresh that stops on its internal batch cap is silent to the client."
                : text + ".";
        }

        return " even though every slice reported success: a refresh that stops on its internal batch cap is silent to the client. Re-run to continue.";
    }

    /// <summary>The rollups the Query Store slice repair re-materializes after its collapse: those fed by query_store_stats, in
    /// <see cref="RollupBackfill.Targets"/>' dependency order, without the frozen legacy hourly on a frozen store
    /// (<see cref="RollupBackfill.TargetsFor"/>).</summary>
    internal static List<RollupBackfillTarget> QueryStoreSliceRepairRefreshTargets(LegacyQueryStoreFreeze freeze)
        => RollupBackfill.TargetsFor(freeze)
            .Where(t => string.Equals(t.RawTable, QueryStoreSliceRepair.Table, StringComparison.Ordinal))
            .ToList();

    /// <summary>The rollups <c>--backfill-rollups</c> plans, without the frozen legacy Query Store hourly on a frozen store
    /// (<see cref="RollupBackfill.TargetsFor"/>).</summary>
    internal static IReadOnlyList<RollupBackfillTarget> BackfillRollupsTargets(LegacyQueryStoreFreeze freeze)
        => RollupBackfill.TargetsFor(freeze);

    /// <summary>Floors an instant to its bucket, so a refresh window covers whole buckets on both edges.</summary>
    private static DateTime Floor(DateTime value, TimeSpan bucket)
        => bucket <= TimeSpan.Zero ? value : new DateTime(value.Ticks - (value.Ticks % bucket.Ticks), value.Kind);

    /// <summary>The collapse loop's narrowing decision, pure so it pins without a live timeout: the smallest failure count whose <see cref="QueryStoreBackfillState.AdaptiveSpan"/> width
    /// narrows a slice that COVERED <paramref name="actualWidth"/> (a clamped final slice can be narrower than several halving steps, and an identical window re-hits the same wall).
    /// Null when no step can: the slice is at or below the adaptive floor, where the caller's one same-width fresh-connection retry is the only move left.</summary>
    internal static int? NextNarrowingFailureCount(TimeSpan fullWidth, int consecutiveFailures, TimeSpan actualWidth)
    {
        var next = consecutiveFailures + 1;
        var narrower = QueryStoreBackfillState.AdaptiveSpan(fullWidth, next);
        while (narrower >= actualWidth)
        {
            var evenNarrower = QueryStoreBackfillState.AdaptiveSpan(fullWidth, next + 1);
            if (evenNarrower >= narrower)
            {
                return null;
            }

            next++;
            narrower = evenNarrower;
        }

        return next;
    }

    /// <summary>An exception message's first line, CR-trimmed — one-line operator output must stay one line.</summary>
    private static string FirstLineOf(string message)
        => message.Split('\n')[0].TrimEnd('\r');

    /// <summary>How <c>--recompress-plan-dim</c> handles the closing VACUUM FULL (#2076).</summary>
    public enum RecompressVacuumMode
    {
        /// <summary>Compact after a CONVERGED, zero-failure conversion — the default, because the moment of
        /// convergence is the moment of maximum bloat, and shipping the saving only as internal free space
        /// leaves operators wondering why df never moved.</summary>
        Auto,

        /// <summary>Compact even when there is nothing left to convert (<c>--vacuum-full</c>) — for a store
        /// converted by an earlier run/build whose file still sits at its high-water mark.</summary>
        Force,

        /// <summary>Never compact (<c>--no-vacuum-full</c>) — for operators who want the exclusive-lock
        /// window scheduled separately. The conversion's saving stays internal until they take it.</summary>
        Skip,
    }

    /// <summary>Parses the verb's trailing arguments. PURE so the flag grammar pins: <c>--dry-run</c>, <c>--vacuum-full</c>, <c>--no-vacuum-full</c> in any order, at most one bare argument (the config path).
    /// Unknown flags are NOT config paths: refusing beats silently treating a typo as a file.</summary>
    public static (string? ConfigPath, bool DryRun, RecompressVacuumMode Mode, long? FreeBytes, string? Error) ParseRecompressArgs(
        ReadOnlySpan<string> rest)
    {
        string? configPath = null;
        var dryRun = false;
        var mode = RecompressVacuumMode.Auto;
        long? freeBytes = null;

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (string.Equals(arg, "--dry-run", StringComparison.OrdinalIgnoreCase))
            {
                dryRun = true;
            }
            else if (string.Equals(arg, "--vacuum-full", StringComparison.OrdinalIgnoreCase))
            {
                mode = RecompressVacuumMode.Force;
            }
            else if (string.Equals(arg, "--no-vacuum-full", StringComparison.OrdinalIgnoreCase))
            {
                mode = RecompressVacuumMode.Skip;
            }
            else if (string.Equals(arg, FreeSpaceOption, StringComparison.OrdinalIgnoreCase))
            {
                if (TakeFreeSpaceOption(rest, ref i, ref freeBytes) is { } freeSpaceError)
                {
                    return (null, false, RecompressVacuumMode.Auto, null, freeSpaceError);
                }
            }
            else if (arg.StartsWith("--", StringComparison.Ordinal))
            {
                return (null, false, RecompressVacuumMode.Auto, null, $"unknown option '{arg}' for --recompress-plan-dim");
            }
            else
            {
                configPath = arg;
            }
        }

        // --free-space only feeds the closing VACUUM FULL's disk check, which --no-vacuum-full skips (#6791).
        if (freeBytes is not null && mode == RecompressVacuumMode.Skip)
        {
            return (null, false, RecompressVacuumMode.Auto, null,
                "--free-space has no effect with --no-vacuum-full: it only feeds the free-disk check before the closing VACUUM FULL, which --no-vacuum-full skips");
        }

        return (configPath, dryRun, mode, freeBytes, null);
    }

    /// <summary>Parses <c>--backfill-rollups</c>'s trailing arguments: <c>--dry-run</c>, <c>--free-space &lt;size&gt;</c> and at most one bare argument (the config path), in any order.
    /// Unknown <c>--</c> options are refused: a typo would be read as the config path, or swallow the size.</summary>
    public static (string? ConfigPath, bool DryRun, long? FreeBytes, string? Error) ParseBackfillArgs(
        ReadOnlySpan<string> rest)
    {
        string? configPath = null;
        var dryRun = false;
        long? freeBytes = null;

        for (var i = 0; i < rest.Length; i++)
        {
            var arg = rest[i];
            if (string.Equals(arg, "--dry-run", StringComparison.OrdinalIgnoreCase))
            {
                dryRun = true;
            }
            else if (string.Equals(arg, FreeSpaceOption, StringComparison.OrdinalIgnoreCase))
            {
                if (TakeFreeSpaceOption(rest, ref i, ref freeBytes) is { } freeSpaceError)
                {
                    return (null, false, null, freeSpaceError);
                }
            }
            else if (arg.StartsWith("--", StringComparison.Ordinal))
            {
                return (null, false, null, $"unknown option '{arg}' for --backfill-rollups");
            }
            else
            {
                configPath = arg;
            }
        }

        return (configPath, dryRun, freeBytes, null);
    }

    /// <summary>The option that hands a store verb the free space the operator checked on the store host (#6791).</summary>
    private const string FreeSpaceOption = "--free-space";

    /// <summary>
    /// Reads the value after <c>--free-space</c> at <paramref name="index"/>, moving the index onto the value.
    /// Returns the refusal text, or null when the size was taken.
    /// </summary>
    private static string? TakeFreeSpaceOption(ReadOnlySpan<string> rest, ref int index, ref long? freeBytes)
    {
        if (freeBytes is not null)
        {
            return "--free-space was given more than once. Pass it one time, with the free space of the store's data volume.";
        }

        if (index + 1 >= rest.Length || rest[index + 1].StartsWith("--", StringComparison.Ordinal))
        {
            return "--free-space needs a size after it, for example --free-space 41G.";
        }

        index++;
        var (bytes, error) = ParseFreeSpaceSize(rest[index]);
        if (error is not null)
        {
            return error;
        }

        freeBytes = bytes;
        return null;
    }

    /// <summary>Parses a <c>--free-space</c> size: a whole number of bytes, or a number followed by K, M, G or T, optionally followed by B or iB, in any case.
    /// All units are 1024-based, as <c>df -h</c> prints them, so its <c>41G</c> is accepted as written. Zero and negative sizes are refused: the verb reaches a no-free-space refusal by comparing.</summary>
    public static (long? Bytes, string? Error) ParseFreeSpaceSize(string? text)
    {
        var unreadable = $"--free-space could not read '{text}' as a size. Use a number of bytes, or a number with K, M, G or T, for example 41G or 512M.";
        var match = FreeSpaceSizePattern.Match(text ?? string.Empty);
        if (!match.Success
            || !double.TryParse(match.Groups["number"].Value, NumberStyles.Float, CultureInfo.InvariantCulture, out var number)
            || double.IsNaN(number) || double.IsInfinity(number))
        {
            return (null, unreadable);
        }

        var scale = match.Groups["unit"].Value.ToUpperInvariant() switch
        {
            "K" => 1024d,
            "M" => 1024d * 1024,
            "G" => 1024d * 1024 * 1024,
            "T" => 1024d * 1024 * 1024 * 1024,
            _ => 1d,
        };

        var bytes = number * scale;
        if (bytes < 1)
        {
            return (null, $"--free-space must be more than zero; '{text}' is not. Pass the free space you checked on the store's data volume, for example 41G.");
        }

        if (bytes >= long.MaxValue)
        {
            return (null, $"--free-space '{text}' is larger than any volume. Pass the free space you checked on the store's data volume, for example 41G.");
        }

        return ((long)bytes, null);
    }

    private static readonly System.Text.RegularExpressions.Regex FreeSpaceSizePattern = new(
        @"^\s*(?<number>-?\d+(?:\.\d+)?)\s*(?:(?<unit>[KMGTkmgt])(?:[iI]?[bB])?|[bB])?\s*$",
        System.Text.RegularExpressions.RegexOptions.CultureInvariant | System.Text.RegularExpressions.RegexOptions.NonBacktracking);

    /// <summary>#2171: whether the store's plan_xml_compression setting is 'none', the mode where the live writer stores plans as plain text and recompression would fight it forever.
    /// Reads defensively: the column arrives at V62 and the verb must keep working against older stores it exists to convert, so a missing column (42703) means no mode to conflict with.</summary>
    internal static async Task<bool> StoreIsSetToPlainTextPlansAsync(
        NpgsqlConnection connection, CancellationToken cancellationToken)
    {
        try
        {
            await using var codec = new NpgsqlCommand(
                "SELECT plan_xml_compression FROM config_service WHERE id = 1", connection)
            {
                CommandTimeout = ServiceCommandDeadlines.CliStoreReadSeconds,
            };

            return await codec.ExecuteScalarAsync(cancellationToken) is string mode
                && string.Equals(mode.Trim(), "none", StringComparison.OrdinalIgnoreCase);
        }
        catch (PostgresException ex) when (ex.SqlState == "42703")
        {
            /* Pre-V62 store: no column, no mode to conflict with — proceed. */
            return false;
        }
    }

    /// <summary><c>--recompress-plan-dim</c> (#2076): converts the plan dimension's pre-V54 text rows to the gzip form V54 writes (#2069), in bounded batches while the service runs.
    /// A verb because the dimension GC retires a row only when its digest stops being re-seen, so a stable plan's text never converts by attrition. <c>--dry-run</c> measures the real ratio first.
    /// Each batch is one transaction and an interrupted run resumes (the fetch predicate is the resume point). Each row's gzip bytes are round-trip verified before its text is nulled.
    /// It does not shrink the file (old row versions become free space inside the relation): that needs VACUUM FULL or repack.
    /// Returns 0 when done or nothing to do, 1 on a load, mode or credential error or any row failing verification.</summary>
    public static async Task<int> RecompressPlanDimAsync(
        string? configPath, bool dryRun, RecompressVacuumMode vacuumMode, TextWriter output, TextWriter error,
        CancellationToken cancellationToken, long? freeSpaceBytes = null)
    {
        ArgumentNullException.ThrowIfNull(output);
        ArgumentNullException.ThrowIfNull(error);

        DarlingConfig config;
        try
        {
            config = DarlingConfig.Load(configPath);
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not load configuration: {ex.Message}");
            return 1;
        }

        var postgres = config.Postgres;
        if (postgres is null)
        {
            error.WriteLine("postgres section is required.");
            return 1;
        }

        /* Windows is needed only for a MANAGED store's DPAPI credential (#6071). A bring-your-own store runs here. */
        if (ManagedStoreCredentialRefusal("--recompress-plan-dim", OperatingSystem.IsWindows(), postgres.Managed) is { } platformRefusal)
        {
            error.WriteLine(platformRefusal);
            return 1;
        }

        if (!TryBuildStoreConnectionString(postgres, out var connectionString, out var unusable))
        {
            error.WriteLine(unusable);
            return 1;
        }

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            error.WriteLine(postgres.Managed && OperatingSystem.IsWindows()
                ? DarlingStoreBootstrapEvidence.MissingStoreCredentialMessage(postgres)
                : "postgres.connectionString is empty, so there is no store to convert.");
            return 1;
        }

        await using var connection = PostgresTlsChainPolicy.CreateConnection(
            DarlingStoreConnection.PinSessionTimeZoneUtc(
                DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName)));
        try
        {
            await connection.OpenAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not connect to the store: {ex.Message}");
            return 1;
        }

        output.WriteLine();
        output.WriteLine("PerformanceMonitor Darling — plan-dimension recompression (--recompress-plan-dim)");
        output.WriteLine();

        /* #2171: a store configured plan_xml_compression = 'none' WANTS text rows — the operator chose
           direct-SQL readability, and this verb would convert exactly the rows the live writer keeps
           producing, the two fighting forever. Refuse with the way out rather than silently churning. */
        bool plainTextPlans;
        try
        {
            plainTextPlans = await StoreIsSetToPlainTextPlansAsync(connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            /* #2874: the only store call in this verb with no handler, and the one whose failure was
               therefore an unhandled CONSOLE STACK TRACE rather than a message — Program.cs's verb
               dispatch has no try/catch of its own, so anything escaping here escapes the process.
               StoreIsSetToPlainTextPlansAsync catches exactly one thing, SQLSTATE 42703 for the pre-V62
               store it exists to convert; a command deadline is an NpgsqlException wrapping a
               TimeoutException, which is neither that nor any PostgresException, so it walked straight
               out. A deadline on its own would have changed only how long the trace took to appear. */
            error.WriteLine($"Could not read the store's plan_xml_compression setting: {ex.Message}");
            return 1;
        }

        if (plainTextPlans)
        {
            error.WriteLine(
                "This store is configured plan_xml_compression = 'none' (plans deliberately stored as " +
                "plain text for direct-SQL consumers, #2171). Recompressing would convert rows the live " +
                "writer keeps producing as text - the two would fight forever. If you want gzip storage " +
                "back, set plan_xml_compression = 'gzip' in the store's service settings first, then " +
                "re-run this verb.");
            return 1;
        }

        PlanDimRecompression.Survey survey;
        try
        {
            survey = await PlanDimRecompression.SurveyAsync(connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not survey query_plan_dim: {ex.Message}");
            return 1;
        }

        output.WriteLine(Inv($"  {CountText.Plural(survey.Pending, "text row")} to convert; {survey.Converted:N0} already gzip; {survey.Total:N0} total."));
        output.WriteLine(Inv($"  Relation size (table + TOAST + indexes): {survey.RelationBytes / (1024.0 * 1024 * 1024):N1} GB."));
        output.WriteLine("  This verb covers collect.query_plan_dim only. Plan content stored since V362 lives in collect.plan_content,");
        output.WriteLine("  already gzip, and is not touched.");
        output.WriteLine();

        if (survey.Total == 0)
        {
            output.WriteLine("  collect.query_plan_dim is empty (its content has aged out or moved to collect.plan_content), so there is nothing to recompress.");
            output.WriteLine();
        }

        if (!survey.HasWork)
        {
            output.WriteLine("  Nothing to convert — every dimension row already carries gzip content.");
            output.WriteLine("  That is the expected end state: V54 writes gzip, and this verb (or GC attrition)");
            output.WriteLine("  has already converted whatever text rows existed.");

            if (vacuumMode == RecompressVacuumMode.Force)
            {
                /* The dry run shows the same free-disk check the real compaction ends with (#6791): there is no
                   conversion to project, so the estimate is the one the real run uses. */
                return dryRun
                    ? await PreviewCompactionAsync(connection, freeSpaceBytes, null, conversionWouldRun: false, output, error, cancellationToken)
                    : await CompactPlanDimAsync(connection, freeSpaceBytes, output, error, cancellationToken);
            }

            output.WriteLine("  (Pass --vacuum-full to compact a previously-converted store whose file still");
            output.WriteLine("  sits at its pre-conversion high-water mark.)");
            return 0;
        }

        if (dryRun)
        {
            PlanDimRecompression.Result sample;
            try
            {
                sample = await PlanDimRecompression.SampleAsync(connection, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"Could not sample query_plan_dim: {ex.Message}");
                return 1;
            }

            if (sample.Rows == 0)
            {
                output.WriteLine("  DRY RUN — the sample fetch returned no rows; nothing further to report.");
                return 0;
            }

            var ratio = sample.GzipBytes == 0 ? 0 : (double)sample.TextBytes / sample.GzipBytes;
            var avgGzip = sample.GzipBytes / (double)sample.Rows;
            var projected = survey.Pending * avgGzip;
            output.WriteLine(Inv($"  DRY RUN — sampled {CountText.Plural(sample.Rows, "pending row")}, compressed in memory, wrote nothing:"));
            output.WriteLine(Inv($"    measured ratio: {ratio:N1}x (raw text -> gzip), average {avgGzip / 1024.0:N1} KB per plan"));
            output.WriteLine(Inv($"    projected gzip content for all {survey.Pending:N0} pending rows: ~{projected / (1024.0 * 1024 * 1024):N1} GB"));
            output.WriteLine();
            output.WriteLine("  The real run converts in 1,000-row batches (one transaction each) while the service");
            output.WriteLine("  runs; it is safe to interrupt and re-run. When the conversion CONVERGES it ends with");
            output.WriteLine("  VACUUM FULL, which rewrites the dimension to its live content and returns the freed");
            output.WriteLine("  space to the volume — that step takes an EXCLUSIVE lock and is preflighted against");
            output.WriteLine("  free disk. Size the lock window by your dimension: measured ~46 minutes on a 174 GB");
            output.WriteLine("  dimension (7.1M plans), during which collection freshness DEGRADES and recovers within");
            output.WriteLine("  minutes after. --no-vacuum-full skips it to schedule that window separately.");

            if (vacuumMode == RecompressVacuumMode.Skip)
            {
                return 0;
            }

            /* The real run would end with the compaction, so the dry run shows its free-disk check (#6791). The
               estimate is what the compacted dimension will be AFTER conversion: heap + indexes + every row at the
               sampled gzip size. The stored estimate cannot be used here: before any row is converted its gzip
               term is 0 or far too small. */
            long heapAndIndexes;
            try
            {
                heapAndIndexes = await PlanDimRecompression.HeapAndIndexBytesAsync(connection, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"  Could not estimate the compacted size: {ex.Message}");
                return 1;
            }

            output.WriteLine();
            output.WriteLine(Inv($"  Closing VACUUM FULL, previewed (estimate = heap + indexes + {survey.Total:N0} rows x the sampled average gzip size):"));
            return await PreviewCompactionAsync(
                connection, freeSpaceBytes,
                PlanDimRecompression.ProjectCompactedBytes(heapAndIndexes, survey.Total, avgGzip),
                conversionWouldRun: true, output, error, cancellationToken);
        }

        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        var pending = survey.Pending;
        long lastNarrated = 0;
        PlanDimRecompression.Result result;
        try
        {
            result = await PlanDimRecompression.ConvertAsync(
                connection,
                running =>
                {
                    /* Narrate every ~25k rows: enough to prove liveness on a multi-hour run without
                       scrolling the console into noise. */
                    if (running.Rows - lastNarrated < 25_000)
                    {
                        return;
                    }

                    lastNarrated = running.Rows;
                    var pct = pending == 0 ? 100 : running.Rows * 100.0 / pending;
                    var rate = running.Rows / Math.Max(stopwatch.Elapsed.TotalSeconds, 1);
                    var etaSeconds = rate <= 0 ? 0 : (pending - running.Rows) / rate;
                    output.WriteLine(
                        Inv($"  {running.Rows:N0} / {pending:N0} ({pct:N1}%) — ") +
                        Inv($"{running.TextBytes / (1024.0 * 1024 * 1024):N1} GB text -> {running.GzipBytes / (1024.0 * 1024 * 1024):N1} GB gzip — ") +
                        Inv($"~{TimeSpan.FromSeconds(etaSeconds):hh\\:mm\\:ss} remaining"));
                },
                cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Conversion failed mid-run: {ex.Message}");
            error.WriteLine("Committed batches are converted; re-running resumes from the remainder.");
            return 1;
        }

        PlanDimRecompression.Survey after;
        try
        {
            after = await PlanDimRecompression.SurveyAsync(connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Post-run survey failed: {ex.Message}");
            after = default;
        }

        var finalRatio = result.GzipBytes == 0 ? 0 : (double)result.TextBytes / result.GzipBytes;
        output.WriteLine();
        output.WriteLine(Inv($"  DONE in {stopwatch.Elapsed:hh\\:mm\\:ss} — {CountText.Plural(result.Rows, "row")} converted, ") +
            Inv($"{result.TextBytes / (1024.0 * 1024 * 1024):N1} GB text -> {result.GzipBytes / (1024.0 * 1024 * 1024):N1} GB gzip ({finalRatio:N1}x)."));
        if (after.Total > 0)
        {
            output.WriteLine(Inv($"  Remaining text rows: {after.Pending:N0} (new sightings during the run convert on the next pass)."));
        }

        if (result.VerifyFailures > 0)
        {
            error.WriteLine(Inv($"  [WARN] {CountText.Plural(result.VerifyFailures, "row")} FAILED round-trip verification and kept {(result.VerifyFailures == 1 ? "its" : "their")} text unchanged."));
            error.WriteLine("  Investigate before re-running; those rows are readable exactly as before.");
            error.WriteLine("  VACUUM FULL was skipped — compaction can wait until the conversion is clean.");
            return 1;
        }

        if (vacuumMode == RecompressVacuumMode.Skip)
        {
            output.WriteLine("  --no-vacuum-full: the freed space stays INTERNAL to the relation (growth is flat,");
            output.WriteLine("  but the file keeps its high-water mark). Re-run with --vacuum-full to compact later.");
            return 0;
        }

        if (after.Total > 0 && after.Pending > 0)
        {
            output.WriteLine(Inv($"  {CountText.Plural(after.Pending, "row")} arrived mid-run and {(after.Pending == 1 ? "is" : "are")} still text — re-run to convert {(after.Pending == 1 ? "it" : "them")};"));
            output.WriteLine("  compaction will run when the conversion converges.");
            return 0;
        }

        return await CompactPlanDimAsync(connection, freeSpaceBytes, output, error, cancellationToken);
    }

    /// <summary>Formats an interpolated line with the invariant culture, so a size or count reads the same on a
    /// comma-decimal machine as in the docs (#6791).</summary>
    private static string Inv(FormattableString text) => text.ToString(CultureInfo.InvariantCulture);

    /// <summary>The dry run's version of the closing VACUUM FULL's free-disk check (#6791): resolves the free space as the real compaction does
    /// (<c>--free-space</c>, else measured), then runs <see cref="WritePlanDimVacuumPreflight"/>.
    /// <paramref name="projectedEstimate"/> is the post-conversion size when rows are still pending, null when nothing is pending and the real run's own estimate applies.
    /// Returns 0 when the compaction would fit, 1 when the real run would refuse it.</summary>
    private static async Task<int> PreviewCompactionAsync(
        NpgsqlConnection connection, long? freeSpaceBytes, long? projectedEstimate, bool conversionWouldRun,
        TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        var estimated = projectedEstimate ?? 0;
        if (projectedEstimate is null)
        {
            try
            {
                estimated = await PlanDimRecompression.EstimateCompactedBytesAsync(connection, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"  Could not estimate the compacted size: {ex.Message}");
                return 1;
            }
        }

        var (freeBytes, freeError) = await ResolveStoreFreeSpaceAsync(connection, freeSpaceBytes, cancellationToken);
        return WritePlanDimVacuumPreflight(
            estimated, freeBytes, freeError, freeSpaceBytes is not null, dryRun: true, conversionWouldRun, output, error)
            ? 0
            : 1;
    }

    /// <summary>The free-disk check in front of the closing VACUUM FULL, shared by the real run and the dry run so they cannot disagree (#6791).
    /// PURE over the estimate, the resolved free space (a number, or the refusal text from <c>ResolveStoreFreeSpaceAsync</c>) and whether it came from <c>--free-space</c>.
    /// Writes the provenance line when it did, and the estimate, required and free table on a shortfall (a dry run also writes it when the compaction fits).
    /// Returns true when the compaction fits.</summary>
    internal static bool WritePlanDimVacuumPreflight(
        long estimated, long freeBytes, string? freeError, bool freeFromOption, bool dryRun, bool conversionWouldRun,
        TextWriter output, TextWriter error)
    {
        var refusal = dryRun
            ? "  DRY RUN — the real run would REFUSE to VACUUM FULL"
            : "  REFUSING to VACUUM FULL";
        var remedy = conversionWouldRun
            ? "  The conversion itself would still run and commit; to compact afterwards, fix the above"
            : "  Nothing would be converted; to compact, fix the above";

        if (freeError is not null)
        {
            error.WriteLine($"{refusal}: {freeError}");
            if (dryRun)
            {
                error.WriteLine($"{remedy} (or pass --free-space <size>), or pass --no-vacuum-full to skip the compaction.");
            }
            else
            {
                error.WriteLine("  The conversion is committed; re-run with --vacuum-full (after fixing the above, or");
                error.WriteLine("  with --free-space <size>) to compact.");
            }

            return false;
        }

        if (freeFromOption)
        {
            output.WriteLine(Inv($"  Free space {GbText(freeBytes)} GB comes from --free-space; it was not measured."));
        }

        /* 1.2x headroom on a sampled estimate: the rewrite holds old + new copies simultaneously, and the
           new copy is the estimate — the old one is already on disk and costs nothing extra. */
        var required = (long)(estimated * 1.2);
        var fits = freeBytes >= required;
        if (!fits)
        {
            error.WriteLine($"{refusal}: not enough free disk for the compacted copy.");
        }

        if (!fits || dryRun)
        {
            var table = fits ? output : error;
            table.WriteLine(Inv($"    estimated compacted size : {GbText(estimated)} GB"));
            table.WriteLine(Inv($"    required (x1.2 headroom) : {GbText(required)} GB"));
            table.WriteLine(Inv($"    free on the store volume : {GbText(freeBytes)} GB"));
        }

        if (fits)
        {
            if (dryRun)
            {
                output.WriteLine("  The compacted copy fits: the real run's VACUUM FULL would be allowed to start.");
            }

            return true;
        }

        if (dryRun)
        {
            error.WriteLine($"{remedy} (after freeing up disk, or pass --free-space <size>), or pass --no-vacuum-full to skip the compaction.");
        }
        else
        {
            error.WriteLine("  The conversion is committed and its space is reusable internally; free up disk and");
            error.WriteLine("  re-run with --vacuum-full to compact.");
        }

        return false;
    }

    private static string GbText(long bytes) =>
        (bytes / (1024.0 * 1024 * 1024)).ToString("N1", CultureInfo.InvariantCulture);

    /// <summary>The closing VACUUM FULL (#2076): rewrites the dimension to its live content so the saving reaches the VOLUME.
    /// Preflighted against free disk on the store's own volume (the rewrite needs room for the compacted copy). An unmeasurable volume is a REFUSAL.
    /// Returns 0 on success, 1 on a preflight refusal or a failed vacuum (the conversion is committed either way).</summary>
    private static async Task<int> CompactPlanDimAsync(
        NpgsqlConnection connection, long? freeSpaceBytes, TextWriter output, TextWriter error,
        CancellationToken cancellationToken)
    {
        long estimated;
        try
        {
            estimated = await PlanDimRecompression.EstimateCompactedBytesAsync(connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"  Could not estimate the compacted size: {ex.Message}");
            return 1;
        }

        var (freeBytes, freeError) = await ResolveStoreFreeSpaceAsync(connection, freeSpaceBytes, cancellationToken);
        if (!WritePlanDimVacuumPreflight(
                estimated, freeBytes, freeError, freeSpaceBytes is not null, dryRun: false, conversionWouldRun: false, output, error))
        {
            return 1;
        }

        var before = (await PlanDimRecompression.SurveyAsync(connection, cancellationToken)).RelationBytes;
        output.WriteLine();
        output.WriteLine(Inv($"  Compacting (VACUUM FULL): rewriting ~{estimated / (1024.0 * 1024 * 1024):N1} GB of live content."));
        output.WriteLine("  This takes an EXCLUSIVE lock on the plan dimension — collections DEGRADE until it");
        output.WriteLine("  finishes and recover within minutes after (measured: ~46 minutes of lock on a 174 GB");
        output.WriteLine("  dimension; scale by yours). The service does not need to stop.");

        var stopwatch = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            await PlanDimRecompression.VacuumFullAsync(connection, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"  VACUUM FULL failed: {ex.Message}");
            error.WriteLine("  The original relation is untouched (the rewrite is transactional); the conversion");
            error.WriteLine("  is committed. Re-run with --vacuum-full to retry the compaction.");
            return 1;
        }

        var after = (await PlanDimRecompression.SurveyAsync(connection, cancellationToken)).RelationBytes;
        output.WriteLine(Inv($"  COMPACTED in {stopwatch.Elapsed:hh\\:mm\\:ss} — ") +
            Inv($"{before / (1024.0 * 1024 * 1024):N1} GB -> {after / (1024.0 * 1024 * 1024):N1} GB on disk."));
        return 0;
    }

    /// <summary>Materializes the query-acceleration rollups over pre-existing history so the held raw retention policies can arm themselves (#1759). Runs while the service is UP.
    /// <c>refresh_continuous_aggregate</c> blocks no writers but contends with the compression policy on the same chunks, so slices are one chunk wide (#1778).
    /// It cannot run inside a transaction, so each slice is its own statement and partial progress survives an abort.
    /// Resumable and idempotent: every pass re-plans from the measured coverage floor.
    /// Returns 0 when every rollup reached coverage, 1 on a load, mode or credential error, a preflight refusal, or any rollup finishing short of raw.</summary>
    public static async Task<int> BackfillRollupsAsync(
        string? configPath, bool dryRun, TextWriter output, TextWriter error, CancellationToken cancellationToken,
        long? freeSpaceBytes = null)
    {
        DarlingConfig config;
        try
        {
            config = DarlingConfig.Load(configPath);
        }
        catch (Exception ex)
        {
            error.WriteLine($"Could not load configuration: {ex.Message}");
            return 1;
        }

        var postgres = config.Postgres;
        if (postgres is null)
        {
            error.WriteLine("postgres section is required.");
            return 1;
        }

        /* Windows is needed only for a MANAGED store's DPAPI credential (#6071). A bring-your-own store runs here. */
        if (ManagedStoreCredentialRefusal("--backfill-rollups", OperatingSystem.IsWindows(), postgres.Managed) is { } platformRefusal)
        {
            error.WriteLine(platformRefusal);
            return 1;
        }

        /* Managed reads the service's own DPAPI-protected owner credential; bring-your-own uses the operator's
           configured string. Both are supported — this is a STORE operation, not a Windows one. */
        if (!TryBuildStoreConnectionString(postgres, out var connectionString, out var unusable))
        {
            error.WriteLine(unusable);
            return 1;
        }

        if (string.IsNullOrWhiteSpace(connectionString))
        {
            error.WriteLine(postgres.Managed && OperatingSystem.IsWindows()
                ? DarlingStoreBootstrapEvidence.MissingStoreCredentialMessage(postgres)
                : "postgres.connectionString is empty, so there is no store to back fill.");
            return 1;
        }

        await using var connection = PostgresTlsChainPolicy.CreateConnection(
            DarlingStoreConnection.PinSessionTimeZoneUtc(
                DarlingStoreConnection.WithApplicationName(connectionString, DarlingManagedPostgres.CliApplicationName)));
        try
        {
            await connection.OpenAsync(cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            error.WriteLine($"Could not connect to the store: {ex.Message}");
            return 1;
        }

        output.WriteLine();
        output.WriteLine("PerformanceMonitor Darling — rollup backfill (--backfill-rollups)");
        output.WriteLine();

        /* Plan every rollup. The list is in DEPENDENCY ORDER (hourlies, then the dailies sourced from them),
           and the run loop below preserves it — a daily refreshed over a range its hourly has not materialized
           reads an empty source, materializes nothing, reports success, and CONSUMES the invalidations that
           covered the range, so a later correct-order pass no-ops over the hole. */
        var plans = new List<(RollupBackfillTarget Target, RollupBackfillPlan Plan)>();
        var refusedPlans = new List<string>();
        var rawBytesCache = new Dictionary<string, long>(StringComparer.Ordinal);
        var rawOldestCache = new Dictionary<string, DateTime?>(StringComparer.Ordinal);
        var backfillFreeze = await TimescaleSupport.ReadLegacyQueryStoreHourlyFreezeAsync(connection, DateTime.UtcNow, cancellationToken);
        if (RollupBackfill.FrozenLegacyQueryStoreHourlySkipLine(backfillFreeze) is string backfillSkip)
        {
            output.WriteLine($"  [SKIP] {backfillSkip}");
        }

        foreach (var target in BackfillRollupsTargets(backfillFreeze))
        {
            RollupBackfillProbe probe;
            try
            {
                probe = await RollupBackfill.ProbeAsync(connection, target.View, target.Source, target.SourceTimeColumn, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                /* A missing rollup (a partially-built store) or a store without TimescaleDB lands here. Report
                   and carry on: the rollups are independent, and an operator who cannot fix one should not be
                   blocked from backfilling the rest. */
                error.WriteLine($"  [SKIP] {target.View}: cannot be probed ({ex.Message}).");
                continue;
            }

            /* The UNCALIBRATED estimate stays bounded by RAW's size even for a hierarchical daily, whose
               convergence target is now its hourly. Raw is the larger relation, so it is the conservative
               bound, and this branch only runs when the rollup has materialized nothing to measure — where
               erring high is the whole point (#1759). Deliberately not switched to the source with the rest of
               #1798: sizing a CAGG source would need its materialization hypertable, which buys accuracy in
               precisely the case where accuracy is not what is wanted. */
            if (!rawBytesCache.TryGetValue(target.RawTable, out var rawBytes))
            {
                rawBytes = await RollupBackfill.RawBytesAsync(connection, target.RawTable, cancellationToken);
                rawBytesCache[target.RawTable] = rawBytes;
            }

            /* BOUND THE PREFLIGHT AGAINST WHERE THE SOURCE WILL END UP, not where it starts now. A daily's
               source is an hourly that this same run deepens FIRST, so estimating from the pre-backfill floor
               under-counts precisely the region the run then writes — and the printed number is the commitment
               the operator accepted. Same invariant as the rows-per-bucket under-estimate, and it bites on the
               store shape where disk is tightest. A no-op for the hourlies, whose source IS raw. */
            if (!rawOldestCache.TryGetValue(target.RawTable, out var rootRawOldest))
            {
                rootRawOldest = await RollupBackfill.OldestInstantAsync(connection, target.RawTable, "collection_time", cancellationToken);
                rawOldestCache[target.RawTable] = rootRawOldest;
            }

            plans.Add((target, RollupBackfill.Plan(
                /* A rollup with its own row filter reads its raw table directly, so its floor is its probe's, which applies the filter (#10530). */
                target.View,
                RollupBackfill.SourceOldestFilterFor(target.View).Length > 0
                    ? probe.SourceOldestUtc
                    : RollupBackfill.EventualSourceFloor(probe.SourceOldestUtc, rootRawOldest),
                probe.CoverageOldestUtc,
                probe.MaterializedBuckets, probe.MaterializedBytes, rawBytes,
                target.BucketWidth)));
        }

        var work = plans.Where(p => !p.Plan.IsComplete).ToList();
        foreach (var (_, done) in plans.Where(p => p.Plan.IsComplete))
        {
            /* A refusal is NOT a skip. "Nothing to do" is a success an operator can scroll past; a plan the
               store's own data makes nonsense of names a row someone has to go and look at, and printing it as
               an [OK] line would bury it. */
            if (done.Refusal is string refusal)
            {
                error.WriteLine($"  [REFUSED] {done.View}: {refusal}");
                refusedPlans.Add($"{done.View}: {refusal}");
            }
            else
            {
                output.WriteLine($"  [OK]   {done.View}: nothing to do — {done.SkipReason}.");
            }
        }

        if (work.Count == 0)
        {
            output.WriteLine();
            if (refusedPlans.Count > 0)
            {
                /* Never "all covered, you are done" when a rollup was refused: that rollup is NOT covered, its
                   retention policy will stay held, and saying otherwise sends the operator away from a corrupt
                   row they need to fix. */
                error.WriteLine("REFUSED. Nothing was materialized for these rollups, and their retention policies stay held:");
                foreach (var refusal in refusedPlans)
                {
                    error.WriteLine("  - " + refusal);
                }

                return 1;
            }

            output.WriteLine("Every rollup already covers its own source. Any retention policy still held will arm itself on the service's next hourly retention re-evaluation (or its next start, whichever comes first).");
            return 0;
        }

        var totalEstimate = work.Sum(w => w.Plan.EstimatedBytes);
        var anyUncalibrated = work.Exists(w => !w.Plan.Calibrated);

        output.WriteLine("Plan:");
        foreach (var (_, plan) in work)
        {
            output.WriteLine(string.Create(
                CultureInfo.InvariantCulture,
                $"  {plan.View}: materialize {plan.FromUtc:yyyy-MM-dd} -> {plan.ToUtc:yyyy-MM-dd} ({plan.BucketsToAdd:N0} buckets in {plan.Slices:N0} slices), estimated {plan.EstimatedSize}")
                + (plan.Calibrated ? "" : " (UNCALIBRATED upper bound — this rollup has materialized nothing to measure)"));
        }

        output.WriteLine();
        output.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"Total estimated materialization: {RollupBackfillPlan.FormatBytes(totalEstimate)}; expected duration about {DescribeDuration(RollupBackfill.EstimatedDuration(totalEstimate))} at the ~16 MB/s throughput measured on this host class."));

        if (anyUncalibrated)
        {
            output.WriteLine(
                "NOTE: at least one estimate is an UPPER BOUND, not a measurement — that rollup has materialized " +
                "nothing this could be calibrated against. It is deliberately generous: refusing a backfill that " +
                "would have fit is recoverable, filling the volume is not.");
        }

        var (freeBytes, freeError) = await ResolveStoreFreeSpaceAsync(connection, freeSpaceBytes, cancellationToken);
        if (freeError is not null)
        {
            error.WriteLine();
            error.WriteLine("REFUSING: " + freeError);
            error.WriteLine(
                "This backfill materializes history BEFORE any purge can reclaim anything, so running it without " +
                "knowing the free space is exactly the disk-exhaustion risk it exists to avoid.");
            return 1;
        }

        output.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"Free space on the store volume: {RollupBackfillPlan.FormatBytes(freeBytes)}; required: {RollupBackfillPlan.FormatBytes(RollupBackfill.RequiredBytes(totalEstimate))} " +
            $"(a fixed {RollupBackfillPlan.FormatBytes(RollupBackfill.ReserveBytes)} free-space floor that is never touched, plus this plan's own estimate of {RollupBackfillPlan.FormatBytes(totalEstimate)} with {RollupBackfill.SafetyFactor:0.##}x headroom)."));
        if (freeSpaceBytes is not null)
        {
            output.WriteLine("The free space above came from --free-space; it was not measured.");
        }

        if (!RollupBackfill.HasRoom(totalEstimate, freeBytes))
        {
            error.WriteLine();
            error.WriteLine(FormatDiskRefusal(totalEstimate, freeBytes));
            return 1;
        }

        if (dryRun)
        {
            output.WriteLine();
            output.WriteLine("--dry-run: nothing was materialized. Re-run without --dry-run to proceed.");
            return 0;
        }

        output.WriteLine();
        /* Slices run NEWEST-FIRST (see RollupBackfill.Slices), so coverage extends DOWNWARD toward raw's oldest
           row and the measured floor is a truthful progress cursor rather than a value the first slice pins.
           That is what makes this claim safe to make: an interrupted run reports SHORT, not DONE. */
        output.WriteLine("Backfilling, newest-first, so coverage extends downward toward the oldest raw row.");
        output.WriteLine("Safe to interrupt: every completed slice is committed, an interrupted run reports SHORT rather");
        output.WriteLine("than claiming success, and re-running resumes from the measured floor.");

        /* THE DEGRADE HAS TO REACH THE OPERATOR. RefreshDisclosure carries both the run's options capability
           (latched once, so a pre-2.21 store pays one failed call rather than one per slice) and the sink that
           says so. It is a REQUIRED argument precisely because the first cut made it a trailing optional and
           both call sites silently omitted it — degrade-and-be-silent, while the call-site doc claimed the
           contract was held. Routed to stderr alongside the REFUSED/SHORT lines. */
        var disclosure = new RefreshDisclosure(message => error.WriteLine("  NOTE: " + message));

        var shortfalls = new List<string>();
        foreach (var (target, plannedUpFront) in work)
        {
            output.WriteLine();
            output.WriteLine($"  {plannedUpFront.View}:");

            /* RE-PLAN FROM LIVE MEASUREMENTS, because a hierarchical daily's target MOVES during this run.
               The plans above were all taken before any slice ran — necessary, since the disk preflight has to
               total the whole job before committing to any of it — but a daily converges to its HOURLY, and
               that hourly is backfilled EARLIER IN THIS SAME LOOP. Planning a daily from the pre-backfill
               snapshot aims it at where its source used to start, so it does almost nothing and is then judged
               against where its source now starts: SHORT on every daily, every time. Caught by the verb's own
               end-to-end test going red on exactly that.

               Re-planning here is the same measured-floor idiom that makes resume work, applied one level up:
               the up-front pass sizes the job, this one aims it. */
            RollupBackfillPlan plan;
            try
            {
                var live = await RollupBackfill.ProbeAsync(connection, target.View, target.Source, target.SourceTimeColumn, cancellationToken);
                plan = RollupBackfill.Plan(
                    target.View, live.SourceOldestUtc, live.CoverageOldestUtc,
                    live.MaterializedBuckets, live.MaterializedBytes,
                    rawBytesCache.TryGetValue(target.RawTable, out var cachedRawBytes) ? cachedRawBytes : 0,
                    target.BucketWidth);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"    FAILED to re-probe before running: {ex.Message}");
                shortfalls.Add($"{plannedUpFront.View} could not be re-probed before its slices ran");
                continue;
            }

            if (plan.Refusal is string replanRefusal)
            {
                /* A REFUSAL IS NOT A COMPLETION, and this is a GUARD rather than an assertion that the case
                   cannot arise. RollupBackfillPlan.Absurd sets IsComplete as well as Refusal, so testing
                   IsComplete first — as an earlier cut did — printed "already covers" over a refusal and
                   counted it as success.

                   On today's code a refused re-plan is close to unreachable: a corrupt source timestamp makes
                   the HOURLY's up-front plan refuse on the same row, and since a daily is now planned against
                   its source's eventual floor, the daily refuses up front too — so neither reaches this loop.
                   But "close to unreachable" is an argument about the current call graph, not a property, and
                   the failure it protects against is slicing a window the planner already rejected as garbage.
                   The guard costs three lines; the argument would have to be re-derived by every future
                   reader. */
                error.WriteLine($"    [REFUSED] {target.View}: {replanRefusal}");
                shortfalls.Add($"{target.View}: {replanRefusal}");
                continue;
            }

            if (plan.IsComplete)
            {
                /* Its source moved under it and it is already covered — normal for a daily whose hourly
                   turned out to reach no further back than the daily already did. */
                output.WriteLine($"    already covers {target.Source} — nothing to do.");
                continue;
            }

            /* #7981: which slices the engine already counts as built. Every planned slice sits below the
               coverage floor, so the rollup holds nothing in it; when the invalidation log has no entry over it
               either, a plain refresh does nothing there. That is the shape after a rollup's own retention has
               dropped buckets it had built (dropping writes no invalidation), as on a store whose raw data has
               an outage gap: every plain slice ran for nothing, and the forced fallback below did all the work
               over the whole range. Such a slice runs forced from the start instead. Without the log, every
               slice runs plain and the fallback still repairs a shortfall. */
            IReadOnlyList<(long Lowest, long Greatest)>? invalidations = null;
            try
            {
                invalidations = await RollupBackfill.ReadInvalidationLogAsync(connection, plan.View, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"    NOTE: the invalidation log for {plan.View} could not be read ({FirstLineOf(ex.Message)}); every slice runs plain.");
            }

            var slices = RollupBackfill.Slices(plan.FromUtc, plan.ToUtc)
                .Select(s => (s.FromUtc, s.ToUtc, Forced: invalidations is { Count: > 0 } && RollupBackfill.CountedAsBuilt(invalidations, s.FromUtc, s.ToUtc)))
                .ToList();
            var forcedSlices = slices.Count(s => s.Forced);
            if (forcedSlices > 0)
            {
                output.WriteLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"    {forcedSlices:N0} of {plan.Slices:N0} slices run forced: the rollup counts them as built but holds nothing in them, so a plain refresh over them would do nothing. Its own retention dropping buckets it had built leaves this shape."));
            }

            /* #10634: the width an off-grid aggregate's chunks get is set by the service's start sweep. This verb can run after a rung
               created the aggregate (V337's CPU rollups) and before that sweep, or after the sweep's width step failed for the view, and
               its first slice would then make chunks at TimescaleDB's default width, which stay until retention ages them out. Nothing
               happens when the width is set or the view is not off the grid.

               A width that cannot be set skips THIS rollup's slices and goes on to the next, like the re-probe above: the rollups are
               independent, and the slices would make chunks at the default width that stay until retention ages them out, which is
               the defect this call exists to prevent. The service's start sweep sets the width, so a re-run after it fills the rollup. */
            try
            {
                await TimescaleSupport.EnsureOffGridMaterializationChunkIntervalAsync(connection, plan.View, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                error.WriteLine($"    [FAILED] {plan.View}: its chunk width could not be set ({FirstLineOf(ex.Message)}); its slices were not run.");
                shortfalls.Add($"{plan.View} was not backfilled: its chunk width could not be set, and slices run without it would make chunks at the default width. Re-run once the service has started, its start sweep sets the width");
                continue;
            }

            var completed = 0L;
            var sliceFailed = false;
            string? sliceFailure = null;
            var forceUnavailable = false;
            var floorSkippedSlices = 0;
            var sliceSkipReasons = new List<string>();
            foreach (var (from, to, forced) in slices)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var force = forced && !forceUnavailable;
                try
                {
                    RefreshResult slice;
                    try
                    {
                        slice = await RollupBackfill.RunSliceResultAsync(connection, plan.View, from, to, disclosure, cancellationToken, force: force);
                    }
                    catch (PostgresException ex) when (force && ex.SqlState == RollupBackfill.UndefinedFunctionSqlState)
                    {
                        /* force arrived in TimescaleDB 2.18. On an older bring-your-own store the slices run
                           plain, said once, and a shortfall is reported below as on any such store. */
                        forceUnavailable = true;
                        force = false;
                        error.WriteLine($"    forced refresh unavailable on this store ({FirstLineOf(ex.Message)}); the slices run plain.");
                        slice = await RollupBackfill.RunSliceResultAsync(connection, plan.View, from, to, disclosure, cancellationToken);
                    }

                    var floor = slice.CoverageFloor;
                    completed++;
                    output.WriteLine(string.Create(
                        CultureInfo.InvariantCulture,
                        $"    [{completed:N0}/{plan.Slices:N0}] {from:yyyy-MM-dd} -> {to:yyyy-MM-dd}{(force ? ", forced" : "")}{(slice.SkippedBelowFloor is DateTime skippedAt ? SliceSkipText(skippedAt, PartialDayReason(slice)) : "")}; coverage now starts {floor:yyyy-MM-dd HH:mm}"));
                    if (slice.SkippedBelowFloor is not null)
                    {
                        floorSkippedSlices++;
                        var skipReason = SliceSkipReason(slice);
                        if (!sliceSkipReasons.Contains(skipReason))
                        {
                            sliceSkipReasons.Add(skipReason);
                        }
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    error.WriteLine($"    FAILED at {from:yyyy-MM-dd}: {ex.Message}");
                    sliceFailed = true;
                    sliceFailure = ex.Message;
                    break;
                }
            }

            /* #10645: a slice that completed and then could not release the corrected daily copy's lock closed the session, so the floor
               read and the probe below would end the verb in "Connection is not open" instead of this report. Nothing more runs on it. */
            if (connection.State != System.Data.ConnectionState.Open)
            {
                shortfalls.Add($"{plan.View} and the rollups after it were not finished: the session closed after a failed slice ({FirstLineOf(sliceFailure ?? "the connection is no longer open")})");
                break;
            }

            /* CONVERGENCE IS MEASURED, NEVER INFERRED. A refresh that stops on its internal batch cap logs
               server-side and returns success to the client, so "the calls did not throw" is no evidence that
               the range was materialized. The only honest check is to re-read the floor from DATA and compare
               it to the raw row it had to reach. */
            var finalFloor = await RollupBackfill.ReadCoverageFloorAsync(connection, plan.View, cancellationToken);
            var after = await RollupBackfill.ProbeAsync(connection, plan.View, target.Source, target.SourceTimeColumn, cancellationToken);
            var reached = finalFloor is not null && after.SourceOldestUtc is not null && finalFloor <= after.SourceOldestUtc;

            /* Short WITHOUT a slice having failed means the refreshes reported success over a range they did
               not materialize — the signature of an earlier pass cut short, whose invalidation records a plain
               refresh will now skip straight over. A slice the log showed as built already ran forced above;
               this catches what the log did not show, and it is the only case the forced form is worth paying
               for over the whole range. */
            if (!reached && !sliceFailed && after.SourceOldestUtc is not null)
            {
                output.WriteLine($"    {plan.View} is still short after every slice; escalating to a forced refresh over the range.");
                try
                {
                    var escalation = await RollupBackfill.RepairResultAsync(connection, plan.View, plan.FromUtc, plan.ToUtc, disclosure, cancellationToken);
                    finalFloor = escalation.CoverageFloor;
                    reached = finalFloor is not null && finalFloor <= after.SourceOldestUtc;
                    if (escalation.SkippedBelowFloor is DateTime escalationSkippedAt)
                    {
                        /* #10720: the rollup's refresh floor left the whole range out, so the forced refresh ran nothing and the floor below is
                           the one the slices left, not one it reached. Said as skipped, with the floor. */
                        output.WriteLine(EscalationSkipLine(plan.View, escalationSkippedAt, PartialDayReason(escalation)));
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    /* force arrived in TimescaleDB 2.18 — an older bring-your-own store raises 42883 here.
                       Reported, not fatal: the shortfall is already going to be reported below. */
                    error.WriteLine($"    forced refresh unavailable on this store ({ex.Message}).");
                }
            }

            if (reached)
            {
                output.WriteLine($"    COVERED: {plan.View} now starts at {finalFloor:yyyy-MM-dd HH:mm}, at or before {target.Source}'s oldest row ({after.SourceOldestUtc:yyyy-MM-dd HH:mm}) — which is what the arming gate measures for this tier.");
            }
            else
            {
                shortfalls.Add($"{plan.View} reaches back to {finalFloor:yyyy-MM-dd HH:mm} but its source {target.Source} reaches back to {after.SourceOldestUtc:yyyy-MM-dd HH:mm}");
                error.WriteLine(
                    $"    SHORT: {plan.View} did not reach its source {target.Source}'s oldest row" +
                    SliceShortCause(sliceFailed, completed, floorSkippedSlices, sliceSkipReasons));
            }
        }

        output.WriteLine();
        /* A refusal from the planning pass counts as a shortfall here too: those rollups were never attempted,
           so DONE would be a lie about them even when every rollup that DID run reached coverage. */
        shortfalls.AddRange(refusedPlans);

        if (shortfalls.Count > 0)
        {
            error.WriteLine("INCOMPLETE. These rollups do not yet cover their sources, so their retention policies stay held:");
            foreach (var shortfall in shortfalls)
            {
                error.WriteLine("  - " + shortfall);
            }

            error.WriteLine();
            error.WriteLine("Re-run --backfill-rollups; it resumes from the measured floor.");
            return 1;
        }

        output.WriteLine("DONE. Every rollup now covers its own source, which is what each retention policy's arming gate measures.");
        output.WriteLine();
        output.WriteLine("NEXT: nothing, unless you are in a hurry. The running service re-judges every held retention policy");
        output.WriteLine("on its hourly store-maintenance tick (and at every start) and releases the ones this coverage now");
        output.WriteLine("satisfies by itself — there is no arming step here and nothing to run by hand. The service log line");
        output.WriteLine("  'Retention re-evaluation: 0 policies held, N armed this pass, K unchanged'");
        output.WriteLine("on the next hour is the confirmation; the first purge then reclaims the raw tables in one pass, and");
        output.WriteLine("the Retention Held alert resolves on the hour after that. To arm immediately instead, restart the");
        output.WriteLine("PerformanceMonitor Darling service: the same gate runs on the start path.");
        output.WriteLine();
        /* #7114: this used to warn that a rollup's own retention could trim the coverage this run built before
           the hourly re-evaluation armed off it, putting the hold back. The gate now checks a rollup whose own
           retention is armed only as far back as that retention keeps, so that trim cannot re-hold anything. */
        output.WriteLine("A rollup's own retention may trim the older days this run built before then. That does not undo it:");
        output.WriteLine("the gate checks a rollup whose own retention is armed only as far back as that retention keeps.");
        return 0;
    }

    /// <summary>Free space on the volume the store's data directory lives on. Asked of the STORE (<c>current_setting('data_directory')</c>) rather than derived from config, so it is right in bring-your-own mode too.
    /// Returns an error string rather than a number where measuring would measure the WRONG volume: the login cannot read the setting, or the store is on another host so the path does not exist here.</summary>
    internal static Task<(long FreeBytes, string? Error)> ResolveStoreFreeSpaceAsync(
        NpgsqlConnection connection, long? givenFreeBytes, CancellationToken cancellationToken)
        => ResolveFreeSpaceAsync(
            givenFreeBytes,
            token => RollupBackfill.DataDirectoryAsync(connection, token),
            readAvailableFreeBytes: null,
            cancellationToken);

    /// <summary>The step that picks the free-space number (#6791). With <paramref name="givenFreeBytes"/> (the operator's <c>--free-space</c>) the store is NOT asked for its data directory
    /// and the path is NOT looked for here, because the store is on another host and neither answer would be about its volume.
    /// Without it the store is asked and the directory is measured here.</summary>
    internal static async Task<(long FreeBytes, string? Error)> ResolveFreeSpaceAsync(
        long? givenFreeBytes,
        Func<CancellationToken, Task<string?>> readDataDirectory,
        Func<string, long>? readAvailableFreeBytes,
        CancellationToken cancellationToken)
    {
        if (givenFreeBytes is { } given)
        {
            return (given, null);
        }

        var dataDirectory = await readDataDirectory(cancellationToken);
        return ResolveDirectoryFreeSpace(dataDirectory, readAvailableFreeBytes);
    }

    /// <summary>The sentence the two "cannot measure it here" refusals end on: the way out (#6791).</summary>
    private const string FreeSpaceWayOut =
        " Check the free space of the store's data volume on the store host (for example df -h <data_directory> there)" +
        " and pass it with --free-space <size>, for example --free-space 41G.";

    /// <summary>The mount a path lives on: of <paramref name="mountRoots"/>, the one whose root is the longest path prefix of <paramref name="fullPath"/> (#6791).
    /// A root matches only on a separator boundary, so /var/lib/pg does not claim /var/lib/pgdata. Null when no root contains the path. PURE. Paths use '/' (Linux and macOS).</summary>
    internal static string? ChooseMountRoot(IEnumerable<string> mountRoots, string fullPath)
    {
        string? best = null;
        foreach (var root in mountRoots)
        {
            if (string.IsNullOrEmpty(root))
            {
                continue;
            }

            var bare = root.Length > 1 ? root.TrimEnd('/') : root;
            var contains = bare == "/"
                || string.Equals(fullPath, bare, StringComparison.Ordinal)
                || fullPath.StartsWith(bare + "/", StringComparison.Ordinal);
            if (contains && (best is null || bare.Length > best.TrimEnd('/').Length))
            {
                best = root;
            }
        }

        return best;
    }

    /// <summary>Free bytes on the volume holding <paramref name="directory"/> outside Windows: the mount with the longest matching root, not the path root,
    /// which is always / on Linux and is the wrong volume when the data directory has a mount of its own (#6791).</summary>
    private static long ReadMountAvailableFreeBytes(string directory)
    {
        var fullPath = Path.GetFullPath(directory);
        var drives = DriveInfo.GetDrives();
        var root = ChooseMountRoot(drives.Select(d => d.Name), fullPath);
        var drive = root is null ? null : Array.Find(drives, d => d.Name == root);
        return (drive ?? new DriveInfo(Path.GetPathRoot(fullPath)!)).AvailableFreeSpace;
    }

    /// <summary><see cref="ResolveStoreFreeSpaceAsync"/> once the data directory is known. On Windows the free space is read for the volume that holds the directory,
    /// so a directory on a volume mounted at a folder is judged by its own volume, not the one behind its drive letter.
    /// <paramref name="readAvailableFreeBytes"/> replaces the read so a test can say what the volume holds and what a failed read looks like.</summary>
    internal static (long FreeBytes, string? Error) ResolveDirectoryFreeSpace(
        string? dataDirectory, Func<string, long>? readAvailableFreeBytes = null)
    {
        if (string.IsNullOrWhiteSpace(dataDirectory))
        {
            return (0, "could not read the store's data_directory, so the free space on the volume that will grow is unknown. The login needs superuser or pg_read_all_settings." + FreeSpaceWayOut);
        }

        if (!Directory.Exists(dataDirectory))
        {
            return (0, $"the store's data directory ({dataDirectory}) does not exist on this machine, so the store is on another host and this machine's free space is not the number that matters. Run this verb ON the store host." + FreeSpaceWayOut);
        }

        try
        {
            if (readAvailableFreeBytes is null)
            {
                if (OperatingSystem.IsWindows())
                {
                    readAvailableFreeBytes = DarlingStoreUpgrade.ReadAvailableFreeBytes;
                }
                else
                {
                    readAvailableFreeBytes = ReadMountAvailableFreeBytes;
                }
            }

            return (readAvailableFreeBytes(dataDirectory), null);
        }
        catch (Exception ex)
        {
            return (0, $"could not read free space for {dataDirectory}: {ex.Message}.");
        }
    }

    /// <summary>The refusal, with the exact shortfall and the two things an operator can do about it. PURE, so the numbers and options pin in a unit test.</summary>
    public static string FormatDiskRefusal(long estimatedBytes, long freeBytes)
    {
        var required = RollupBackfill.RequiredBytes(estimatedBytes);
        var shortfall = required - freeBytes;

        return string.Create(CultureInfo.InvariantCulture, $@"REFUSING: not enough free space to back fill safely.

  Estimated materialization : {RollupBackfillPlan.FormatBytes(estimatedBytes)}
  Required free space       : {RollupBackfillPlan.FormatBytes(required)}  (estimate x {RollupBackfill.SafetyFactor:0.##} headroom + {RollupBackfillPlan.FormatBytes(RollupBackfill.ReserveBytes)} reserve)
  Free space now            : {RollupBackfillPlan.FormatBytes(freeBytes)}
  SHORT BY                  : {RollupBackfillPlan.FormatBytes(shortfall)}

The rollups have to materialize the WHOLE history before the arming gate will release the raw
retention policies, so peak disk comes BEFORE any reclaim. Running this now would fill the volume
and take the store down without ever reaching the point where it frees anything.

Your options:
  1. Grow the volume by at least {RollupBackfillPlan.FormatBytes(shortfall)} and re-run. This is the option that ends
     with the raw purges armed and the space reclaimed permanently.
  2. Accept waiting. Nothing is broken and nothing is being lost: the arming gate is holding the raw
     purges closed precisely because the rollups do not cover this history yet, and reads of those old
     windows are served from raw. Raw keeps growing at full rate until the backfill happens, so this
     buys time rather than solving it.

Re-run with --dry-run at any time to re-check the numbers; the plan is recomputed from the store.");
    }

    /// <summary>A duration an operator can plan around ("about 3 hours"), not a timespan literal.</summary>
    private static string DescribeDuration(TimeSpan duration)
    {
        if (duration < TimeSpan.FromMinutes(1))
        {
            return "under a minute";
        }

        if (duration < TimeSpan.FromHours(1))
        {
            return string.Create(CultureInfo.InvariantCulture, $"{duration.TotalMinutes:0} minutes");
        }

        return duration < TimeSpan.FromDays(1)
            ? string.Create(CultureInfo.InvariantCulture, $"{duration.TotalHours:0.#} hours")
            : string.Create(CultureInfo.InvariantCulture, $"{duration.TotalDays:0.#} days");
    }
}
