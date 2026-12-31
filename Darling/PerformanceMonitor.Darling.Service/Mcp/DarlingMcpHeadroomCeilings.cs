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
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;

namespace PerformanceMonitor.Darling.Service.Mcp;

/// <summary>A server's engine kind as one read of <see cref="DarlingSqlLimitsReader.EngineKindSql"/> found it (#10677). Null
/// <paramref name="Kind"/> is a read that found no kind, which is not the same as no read.</summary>
internal readonly record struct EngineKindRead(string? Kind);

/// <summary>
/// #10533: the ceilings section of <c>get_headroom_projection</c>. The CPU projection's headroom hours go to the pure
/// <see cref="CeilingsEngine"/> with the lookback's CPU split and query and procedure CPU at the crossing hours of the week
/// (<see cref="DarlingHeadroomReader.ReadCeilingsAsync"/>). The store is read only when a projected hour reaches the limit.
/// </summary>
internal static class DarlingMcpHeadroomCeilings
{
    /// <summary>A PostgreSQL target: no query or procedure CPU is collected, and the engine is not called.</summary>
    internal const string StateNotCollected = "not_collected";

    /// <summary>The ceilings read threw or ran past its own deadline, as limits_status names a failed limits read. The rest of the answer
    /// is complete.</summary>
    internal const string StateFailed = "failed";

    /// <summary>The ceilings read's own deadline in seconds (#10686): one bound over every statement the section runs, well under the
    /// caller's, so a blocked optional read leaves the rest of the answer its time.</summary>
    internal const int ReadSeconds = 15;

    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    private static string? Format(DateTime? t) =>
        t is { } v ? DateTime.SpecifyKind(v, DateTimeKind.Utc).ToString("o", Inv) : null;

    /// <summary>
    /// The section for one projection. A PostgreSQL target answers <see cref="StateNotCollected"/>, a read that throws or runs past
    /// <paramref name="commandTimeoutSeconds"/> (one deadline over all statements) answers <see cref="StateFailed"/>, and only the
    /// caller's own cancellation propagates.
    /// </summary>
    internal static async Task<object> ReadAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowEnd, int lookbackDays, int lookaheadDays,
        CpuProjection projection, int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken, int? engineEdition = null) =>
        (await ReadSectionAsync(postgres, serverId, serverName, windowEnd, lookbackDays, lookaheadDays, projection, commandTimeoutSeconds, logger, cancellationToken, engineEdition)).Node;

    /// <summary>The section as <see cref="ReadAsync"/> reads it, and the engine's answer with its links it was fitted from (null on a state
    /// the engine did not answer), so the reply can list fewer consumers when the page of one day passes its budget (#10677).</summary>
    internal sealed record CeilingsSection(object Node, CeilingsFit? Result);

    /// <summary>The engine's answer and the findings read for its listed query consumers (#10533), keyed by query hash.
    /// Null <paramref name="Links"/> means no links were read, and <paramref name="LinksNote"/> says why. On a good read the
    /// note also names the spill source's shorter reach and a failed or timed-out missing_index read.
    /// <paramref name="MissingIndex"/> lets each fit count its unstored, too large and unsearched plans from what it still lists (#14205).
    /// <paramref name="AsOfUtc"/> is the section's window end (<see cref="LinkWindow"/>).
    /// <paramref name="RankedLowerKeys"/> are the hashes <see cref="RankByClassAsync"/> lists last (#10536), already
    /// reordered in <paramref name="Result"/>. Null is not judged, and <paramref name="ClassRankNote"/> says why.
    /// <paramref name="FarBelowClasses"/> and <paramref name="LeadRankedLowerKey"/> let each fit write its class_rank_note
    /// from what it still lists (#11179). <paramref name="Replay"/> is a call that gave as_of, whose missing_index links name
    /// no tool (<see cref="LinkNode"/>).</summary>
    internal sealed record CeilingsFit(
        CeilingsResult Result, IReadOnlyDictionary<string, IReadOnlyList<CeilingConsumerLink>>? Links, string? LinksNote = null,
        DateTime? AsOfUtc = null, string? ServerName = null, IReadOnlySet<string>? RankedLowerKeys = null, string? ClassRankNote = null,
        IReadOnlyDictionary<string, PerfCastAppliedClassRecord>? FarBelowClasses = null, string? LeadRankedLowerKey = null,
        bool Replay = false, CeilingsMissingIndexRead? MissingIndex = null);

    /// <summary>The most links one consumer lists, newest sighting first. links_left_off counts the rest.</summary>
    internal const int LinksPerConsumer = 3;

    private static readonly IReadOnlyDictionary<string, IReadOnlyList<CeilingConsumerLink>> NoLinks =
        new Dictionary<string, IReadOnlyList<CeilingConsumerLink>>(StringComparer.Ordinal);

    /// <summary><see cref="ReadAsync"/> with the engine's answer kept beside the node. <paramref name="storedServerName"/> is the registry's
    /// name each link passes as server_name (the display name when null). <paramref name="knownEngineKind"/> is the engine kind the limits read
    /// already read (#10677), null reads it here. <paramref name="cpuCounts"/> are the CPU count samples the projection converted its hours at, so
    /// the CPU time bound takes each lookback hour at its own count (null: today's count). <paramref name="replay"/> is a call that gave as_of (#11159).</summary>
    internal static async Task<CeilingsSection> ReadSectionAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime windowEnd, int lookbackDays, int lookaheadDays,
        CpuProjection projection, int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken, int? engineEdition = null,
        string? storedServerName = null, EngineKindRead? knownEngineKind = null, IReadOnlyList<CpuCountSample>? cpuCounts = null,
        bool replay = false)
    {
        ArgumentNullException.ThrowIfNull(projection);
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(TimeSpan.FromSeconds(commandTimeoutSeconds));
        var token = deadline.Token;
        try
        {
            /* #11067: every store read here is waited for only until the section's deadline, even on an open the store has not answered. */
            var engineKind = knownEngineKind is { } known
                ? known.Kind
                : await StoreReadDeadline.WithinAsync(t => DarlingSqlLimitsReader.ReadEngineKindAsync(postgres, serverId, commandTimeoutSeconds, t), token);

            if (MonitoredEngineKind.IsPostgres(engineKind))
            {
                return new(Status(StateNotCollected,
                    $"{serverName} runs {MonitoredEngineKind.DescribeEngineKind(engineKind)}, which collects no SQL Server query or procedure CPU, so no ceilings are given. This is a permanent engine gap, not a collection outage."), null);
            }

            var hours = projection.HeadroomHours;
            if (hours.Count == 0)
            {
                return new(Status(CeilingsEngine.StateProjectionUnavailable, "The CPU projection has no hours, so no ceilings are given."), null);
            }

            double limit = projection.Summary.Limit.Value;
            /* #11026: each end cut to the microsecond on its own, as the tenants section and the SQL cut them, so the engine bounds a
               partial first or last hour over the window the split and consumer reads count it over. */
            var asOf = DateTime.SpecifyKind(windowEnd, DateTimeKind.Utc);
            var end = PerfCastRawCpu.ToMicrosecond(asOf);
            var start = PerfCastRawCpu.ToMicrosecond(asOf.AddDays(-lookbackDays));
            // Edition 5 is an Azure SQL Database: its CPU percent is of the database's quota, and its other-process CPU is a placeholder.
            // The window is the one the split and consumer reads below take, so a partial first or last hour is bounded at its part (#10885).
            var request = new CeilingsRequest(hours, limit, [], [], projection.HeadroomMultiplier, lookaheadDays, projection.HourOfWeek,
                CpuCount: projection.TodayCpuCount, DatabaseQuota: engineEdition == 5,
                CpuCountOfHour: cpuCounts is null ? null : CpuHeadroomEngine.CpuCountOfHour(cpuCounts),
                WindowStartUtc: start, WindowEndUtc: end);
            var weekHours = hours.Where(h => h.CpuPercent >= limit).Select(h => projection.HourOfWeek(h.HourUtc)).ToHashSet();
            if (weekHours.Count > 0)
            {
                // The lookback's UTC hours at the crossing hours of the week, keyed on the projection's clock, and only the hours the fit
                // used (#10686): with level_shift exclude an incident the fit left out does not lead the attribution.
                var fit = projection.FitHoursUtc;
                var lookbackHours = Enumerable.Range(0, lookbackDays * 24 + 1)
                    .Select(i => CpuHeadroomEngine.HourOf(start).AddHours(i))
                    .Where(h => h < end && weekHours.Contains(projection.HourOfWeek(h)) && (fit is null || fit.Contains(h)))
                    .ToList();
                var read = await StoreReadDeadline.WithinAsync(t => DarlingHeadroomReader.ReadCeilingsAsync(
                    postgres, serverId, start, end, lookbackHours, DarlingHeadroomReader.CeilingsConsumersPerKind, commandTimeoutSeconds, t), token);
                request = request with { Split = read.Split, Consumers = read.Consumers };
            }

            var result = CeilingsEngine.Compute(request);
            var withLinks = (await ReadLinksAsync(postgres, serverId, storedServerName ?? serverName, start, end, result, commandTimeoutSeconds, logger, cancellationToken, token))
                with { Replay = replay };
            var ranked = await RankByClassAsync(postgres, serverId, withLinks, commandTimeoutSeconds, logger, cancellationToken, token);
            return new(Fitted(ranked, SectionBytes), ranked);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "get_headroom_projection: the ceilings read for server {ServerId} failed; the answer goes without its ceilings.", serverId);
            var timedOut = ex is TimeoutException || ex.InnerException is TimeoutException || ex is OperationCanceledException;
            return new(Status(StateFailed, timedOut
                ? string.Create(Inv, $"The ceilings read timed out after {commandTimeoutSeconds} s, so no ceilings are given. The CPU answer is complete.")
                : $"The ceilings read failed ({ex.GetType().Name}), so no ceilings are given. The CPU answer is complete."), null);
        }
    }

    /// <summary>Test seam (#10533): runs just before the links read with the token it reads under, so a test can fail or stall it.</summary>
    internal static readonly AsyncLocal<Func<CancellationToken, Task>?> TestOnlyBeforeLinksRead = new();

    /// <summary>Test seam (#10533): the rollup probe the spill reach is decided on, so a test can give a scratch store a tiered raw
    /// query_stats. Null reads the store's own probe.</summary>
    internal static readonly AsyncLocal<Func<NpgsqlDataSource, CancellationToken, ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)>>?> TestOnlyRollupsOf = new();

    /// <summary>The links_note when the spill source reaches less of the lookback than the section read (#10533): spills read raw query_stats
    /// only, so a spill older than <paramref name="spillFloor"/> cannot be linked, and an empty links list then means no finding in reach.
    /// Null when the spill source reaches the whole lookback.</summary>
    internal static string? SpillReachNote(DateTime? spillFloor, DateTime start, DateTime end)
    {
        if (spillFloor is not { } floor)
        {
            return null;
        }

        int lookbackHours = (int)Math.Round((end - start).TotalHours);
        string source = string.Create(Inv,
            $"Spill links reach back only to {PlanRiskEngine.Moment(floor)}, the oldest raw query statistics row get_query_trend still shows a spill from on this store");
        // #11073: a floor at or past as_of leaves no spill row in reach, so it does not say "the last 0" hours.
        return floor >= end
            ? string.Create(Inv,
                $"{source}. That is at or after as_of, so no spill row is in reach at this as_of, and no spill in the section's {lookbackHours} hours is linked. A consumer's empty links then means no forced plan or plan correction in the whole lookback.")
            : string.Create(Inv,
                $"{source}, so they cover {DarlingPlanRiskRead.SpillCoveredSpan(floor, end)} of the section's {lookbackHours} hours. A consumer's empty links then means no spill in that reach, and no forced plan or plan correction in the whole lookback.");
    }

    /// <summary>The links_note sentence when <paramref name="withoutPlan"/> listed query consumers have no stored plan in the section's window
    /// (#11159): a missing_index link reads the newest stored plan, so such a consumer cannot show one, and its absence there is not a plan
    /// that asks for no index. Null when every listed query consumer has a stored plan.</summary>
    internal static string? NoStoredPlanNote(int withoutPlan) => withoutPlan switch
    {
        <= 0 => null,
        1 => "1 listed query has no stored plan in the section's window, so it cannot show a missing_index link, and the lack of one does not mean its plan asks for no index.",
        _ => string.Create(Inv, $"{withoutPlan} listed queries have no stored plan in the section's window, so they cannot show a missing_index link, and the lack of one does not mean their plans ask for no index."),
    };

    /// <summary>The links_note sentence when <paramref name="planTooLarge"/> listed query consumers have a newest plan over the capture cap in at
    /// least one database (#14205). Its older plans are not looked for. The count includes a hash that still shows a sibling database's link. Null when there is none.</summary>
    internal static string? PlanTooLargeNote(int planTooLarge)
    {
        const int capKb = QueryPlanXmlCaptureLimits.MaxCapturedPlanXmlBytes / 1024;
        return planTooLarge switch
        {
            <= 0 => null,
            1 => string.Create(Inv, $"1 listed query may lack a missing_index link, because its newest plan in at least one database is over {capKb} KB, too large to store with its statistics. The lack of one does not mean its plan asks for no index."),
            _ => string.Create(Inv, $"{planTooLarge} listed queries may lack a missing_index link, because their newest plans in at least one database are over {capKb} KB, too large to store with their statistics. The lack of one does not mean their plans ask for no index."),
        };
    }

    /// <summary>The links_note sentence when <paramref name="notSearched"/> listed query hashes have a pair the missing_index read did not
    /// finish (#11191, #11385). The count includes a hash that still shows a link from a sibling database, so the sentence says those queries may
    /// lack a link from a stored plan the search did not reach. The reason is <paramref name="end"/>: the older-plan search ran out of time, or
    /// failed (see the service log). Null when none was missed.</summary>
    internal static string? NotSearchedNote(int notSearched, OlderPlanEnd end)
    {
        if (notSearched <= 0)
        {
            return null;
        }

        var why = end == OlderPlanEnd.Failed ? "the older-plan search failed, see the service log" : "the older-plan search ran out of time";
        return notSearched == 1
            ? $"1 listed query may lack a missing_index link from a stored plan the search did not reach, because {why}, and the lack of one does not mean its plan asks for no index. The other links are complete."
            : string.Create(Inv, $"{notSearched} listed queries may lack a missing_index link from a stored plan the search did not reach, because {why}, and the lack of one does not mean their plans ask for no index. The other links are complete.");
    }

    /// <summary>links_note for the consumers a fit still lists, so no sentence counts one the byte cut left off (#14205).</summary>
    private static string? LinksNoteOf(CeilingsFit fit, IEnumerable<ConsumerCeiling> listed)
    {
        if (fit.MissingIndex is not { } read)
        {
            return fit.LinksNote;
        }

        var keys = listed.Where(c => c.Kind == DarlingHeadroomReader.QueryKind).Select(c => c.Key).ToHashSet(StringComparer.Ordinal);
        return LinksNote(fit.LinksNote, NoStoredPlanNote(keys.Count(read.WithoutPlanHashes.Contains)),
            PlanTooLargeNote(keys.Count(read.PlanTooLargeHashes.Contains)), NotSearchedNote(keys.Count(read.NotSearchedHashes.Contains), read.NotSearchedEnd));
    }

    /// <summary>The links_note sentences that apply, in order, joined by a space. Null when none does.</summary>
    private static string? LinksNote(params string?[] sentences)
    {
        var present = sentences.Where(s => !string.IsNullOrEmpty(s)).ToList();
        return present.Count == 0 ? null : string.Join(" ", present);
    }

    /// <summary>
    /// The findings the store holds for <paramref name="result"/>'s listed query consumers (#10533), read only when it lists one, under the
    /// section's deadline (<paramref name="token"/>). No source keys a procedure, so a procedure's links are empty. A links or spill floor
    /// read that throws or runs past the deadline leaves null links and a links_note. The missing_index read runs beside them on a second
    /// connection (#14205) and isolated (<see cref="ReadMissingIndexLinksAsync"/>), so its failure keeps the store links. Failed store
    /// links end it, and it is always awaited. Only the caller's cancellation propagates.
    /// </summary>
    private static async Task<CeilingsFit> ReadLinksAsync(
        NpgsqlDataSource postgres, int serverId, string serverName, DateTime start, DateTime end, CeilingsResult result, int commandTimeoutSeconds,
        ILogger? logger, CancellationToken cancellationToken, CancellationToken token)
    {
        var hashes = result.Consumers
            .Where(c => c.Kind == DarlingHeadroomReader.QueryKind && c.Key.Length > 0)
            .Select(c => c.Key)
            .ToList();
        if (hashes.Count == 0)
        {
            return new(result, NoLinks);
        }

        /* The missing_index read takes these as its caller's request and its section deadline, so ending it here is a cancellation to it,
           not a timeout it would log and note. */
        using var missingIndexRequest = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        using var missingIndexDeadline = CancellationTokenSource.CreateLinkedTokenSource(token, missingIndexRequest.Token);
        var missingIndexTask = ReadMissingIndexLinksAsync(
            postgres, serverId, start, end, hashes, commandTimeoutSeconds, logger, missingIndexRequest.Token, missingIndexDeadline.Token);
        try
        {
            if (TestOnlyBeforeLinksRead.Value is { } seam)
            {
                await seam(token);
            }

            var rollupsOf = TestOnlyRollupsOf.Value;
            var read = await StoreReadDeadline.WithinAsync(
                t => DarlingHeadroomReader.ReadCeilingsLinksAsync(postgres, serverId, start, end, hashes, commandTimeoutSeconds, t), token);
            var spillFloor = await StoreReadDeadline.WithinAsync(
                t => DarlingHeadroomReader.ReadSpillReachFloorAsync(postgres, start, DateTime.UtcNow, rollupsOf, t), token);
            var (missingIndex, missingIndexNote) = await missingIndexTask;
            /* A spill older than the spill reach links to an answer that does not hold it, so it is not linked, and the note says so. The
               missing_index links join each consumer's list newest sighting first, after a store link seen at the same instant. */
            var links = read.ToDictionary(
                p => p.Key,
                p => (IReadOnlyList<CeilingConsumerLink>)p.Value
                    .Where(l => spillFloor is not { } floor || l.Source != DarlingHeadroomReader.SpillLinkSource || l.SeenUtc >= floor)
                    .Concat(missingIndex is not null && missingIndex.Links.TryGetValue(p.Key, out var mi) ? mi : [])
                    .OrderByDescending(l => l.SeenUtc)
                    .ToList(),
                StringComparer.Ordinal);
            return new(result, links,
                LinksNote(SpillReachNote(spillFloor, start, end), missingIndexNote), AsOfUtc: end, ServerName: serverName, MissingIndex: missingIndex);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "get_headroom_projection: the ceilings links read for server {ServerId} failed; the consumers list without links.", serverId);
            var timedOut = ex is TimeoutException || ex.InnerException is TimeoutException || ex is OperationCanceledException;
            return new(result, null, timedOut
                ? string.Create(Inv, $"The findings read timed out inside the section's {commandTimeoutSeconds} s, so links is null on every consumer. The consumers are complete.")
                : $"The findings read failed ({ex.GetType().Name}), so links is null on every consumer. The consumers are complete.");
        }
        finally
        {
            if (!missingIndexTask.IsCompleted)
            {
                await missingIndexRequest.CancelAsync();
            }

            await ((Task)missingIndexTask).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    /// <summary>The missing_index read's own bound in seconds (#11159), one bound across both statements of the routed read (#11191): the
    /// second statement's command timeout is what the first left. The plan parse after them has the same seconds from its own start and only
    /// the caller's request stops it (#11385), so the read can end up to one bound past the section's deadline, with the first statement's
    /// links standing.</summary>
    internal const int MissingIndexReadSeconds = 5;

    /// <summary>Test seam (#11159): runs just before the missing_index read with the token it reads under, so a test can fail or stall it.</summary>
    internal static readonly AsyncLocal<Func<CancellationToken, Task>?> TestOnlyBeforeMissingIndexRead = new();

    /// <summary>Test seam (#11159): the missing_index read's bound in place of <see cref="MissingIndexReadSeconds"/>. Null keeps it.</summary>
    internal static readonly AsyncLocal<TimeSpan?> TestOnlyMissingIndexBound = new();

    /// <summary>links_note's sentence when the missing_index read timed out (#11159).</summary>
    internal const string MissingIndexTimedOutNote =
        "The missing_index plan read timed out, so no consumer shows a missing_index link. The other links are complete.";

    /// <summary>links_note's sentence when the missing_index read failed (#11159).</summary>
    internal static string MissingIndexFailedNote(Exception ex) =>
        $"The missing_index plan read failed ({ex.GetType().Name}), so no consumer shows a missing_index link. The other links are complete.";

    /// <summary>
    /// The missing_index links of <paramref name="hashes"/> (#11159), in their own try beside the store links and the spill
    /// floor, bounded by <see cref="MissingIndexReadSeconds"/> and the section's <paramref name="token"/>. A throw or timeout
    /// gives a null read and a links_note sentence, so the store links stand. When only a routed read's older-plan
    /// statement fails or times out, or its plan parse hits the bound, the first statement's links stay and unsearched
    /// hashes are counted (<see cref="NotSearchedNote"/>, #11191), and the deadline ending there counts the same
    /// (#11385). A failed older-plan statement logs one Warning, a timeout logs nothing. <paramref name="coverageOf"/>
    /// null is the store's coverage.
    /// </summary>
    internal static async Task<(CeilingsMissingIndexRead? Read, string? Note)> ReadMissingIndexLinksAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, IReadOnlyCollection<string> hashes, int commandTimeoutSeconds,
        ILogger? logger, CancellationToken cancellationToken, CancellationToken token,
        Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>>? coverageOf = null)
    {
        var boundTime = TestOnlyMissingIndexBound.Value ?? TimeSpan.FromSeconds(MissingIndexReadSeconds);
        try
        {
            if (TestOnlyBeforeMissingIndexRead.Value is { } seam)
            {
                using var seamBound = CancellationTokenSource.CreateLinkedTokenSource(token);
                seamBound.CancelAfter(boundTime);
                await StoreReadDeadline.WithinAsync(async t =>
                {
                    await seam(t);
                    return 0;
                }, seamBound.Token);
            }

            /* The reader owns the bound: it abandons a statement still running at boundTime, and a stalled older-plan statement keeps the
               first statement's links (#11191). */
            var read = await DarlingHeadroomReader.ReadCeilingsMissingIndexLinksAsync(
                postgres, serverId, start, end, hashes, Math.Min(commandTimeoutSeconds, MissingIndexReadSeconds),
                coverageOf ?? DarlingHeadroomReader.StoreCoverageOf, boundTime, token, cancellationToken);
            if (read.OlderPlanFailure is { } failure)
            {
                logger?.LogWarning(failure, "get_headroom_projection: the missing_index older-plan read for server {ServerId} failed; {NotSearched} listed queries were not searched past their newest plan.", serverId, read.NotSearched);
            }

            return (read, null);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "get_headroom_projection: the missing_index read for server {ServerId} failed; the consumers list without missing_index links.", serverId);
            return (null, ex is TimeoutException || ex.InnerException is TimeoutException || ex is OperationCanceledException
                ? MissingIndexTimedOutNote
                : MissingIndexFailedNote(ex));
        }
    }

    /// <summary>Test seam (#10536): runs just before the class record read with the token it reads under, so a test can fail or stall it.</summary>
    internal static readonly AsyncLocal<Func<CancellationToken, Task>?> TestOnlyBeforeClassRead = new();

    /// <summary>class_rank_note when the class record read failed, timed out, or found no table or grant (#10536).</summary>
    internal const string ClassRecordNotReadNote = "The applied-change class record was not read, so the consumers are in ceiling order.";

    /// <summary>
    /// #10536: stably lists last each query consumer that has links and whose every link (all read, not only those listed) maps
    /// (<see cref="DarlingHeadroomReader.ChangeClassOfLinkSource"/>) to a class far below
    /// (<see cref="PerfCastAppliedClassRecord.FarBelow"/>). No figure changes. The record is read only when a listed consumer
    /// has a link. A failed or timed-out read, or no table (42P01) or grant (42501), keeps the engine's order with
    /// <see cref="ClassRecordNotReadNote"/>. With no links read nothing is judged.
    /// </summary>
    private static async Task<CeilingsFit> RankByClassAsync(
        NpgsqlDataSource postgres, int serverId, CeilingsFit fit, int commandTimeoutSeconds, ILogger? logger, CancellationToken cancellationToken,
        CancellationToken token)
    {
        if (fit.Links is not { } links)
        {
            return fit;
        }

        var consumers = fit.Result.Consumers;
        IReadOnlyList<CeilingConsumerLink> LinksOfConsumer(ConsumerCeiling c) =>
            c.Kind == DarlingHeadroomReader.QueryKind && links.TryGetValue(c.Key, out var l) ? l : [];
        if (!consumers.Any(c => LinksOfConsumer(c).Count > 0))
        {
            return fit with { RankedLowerKeys = new HashSet<string>(StringComparer.Ordinal) };
        }

        IReadOnlyList<PerfCastAppliedClassRecord> records;
        try
        {
            if (TestOnlyBeforeClassRead.Value is { } seam)
            {
                await seam(token);
            }

            records = await StoreReadDeadline.WithinAsync(
                t => PerfCastAppliedChangeStore.ReadClassRecordsAsync(postgres, commandTimeoutSeconds, t), token);
        }
        catch (PostgresException ex) when (ex.SqlState is PostgresErrorCodes.UndefinedTable or PostgresErrorCodes.InsufficientPrivilege)
        {
            logger?.LogInformation("get_headroom_projection: the applied-change class record for server {ServerId} is not readable ({SqlState}); the consumers stay in ceiling order.", serverId, ex.SqlState);
            return fit with { ClassRankNote = ClassRecordNotReadNote };
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            logger?.LogWarning(ex, "get_headroom_projection: the applied-change class record read for server {ServerId} failed; the consumers stay in ceiling order.", serverId);
            return fit with { ClassRankNote = ClassRecordNotReadNote };
        }

        var farBelow = records.Where(r => r.FarBelow).ToDictionary(r => r.ChangeClass, StringComparer.Ordinal);
        bool RankedLower(ConsumerCeiling c)
        {
            var own = LinksOfConsumer(c);
            return own.Count > 0 && own.All(l => DarlingHeadroomReader.ChangeClassOfLinkSource(l.Source) is { } cls && farBelow.ContainsKey(cls));
        }

        var lower = consumers.Where(RankedLower).Select(c => c.Key).ToHashSet(StringComparer.Ordinal);
        if (lower.Count == 0)
        {
            return fit with { RankedLowerKeys = lower };
        }

        var reordered = CeilingsEngine.RankLowerLast(consumers, RankedLower);
        return fit with
        {
            Result = fit.Result with { Consumers = reordered },
            RankedLowerKeys = lower,
            FarBelowClasses = farBelow,
            LeadRankedLowerKey = consumers.Count > 0 && RankedLower(consumers[0]) ? consumers[0].Key : null,
        };
    }

    /// <summary>class_rank_note for the consumers a node lists (#11179): a byte cut drops a ranked-lower consumer first, so the note counts
    /// only the ranked-lower consumers still listed and names only the classes of their links, and with none still listed there is no
    /// note. A section the ranking did not judge keeps <see cref="CeilingsFit.ClassRankNote"/>, null or the class record's not-read note.</summary>
    private static string? ClassRankNoteOf(CeilingsFit fit, IEnumerable<ConsumerCeiling> listed)
    {
        if (fit.RankedLowerKeys is not { Count: > 0 } lower || fit.FarBelowClasses is not { } farBelow || fit.Links is not { } links)
        {
            return fit.ClassRankNote;
        }

        var still = listed.Where(c => c.Kind == DarlingHeadroomReader.QueryKind && lower.Contains(c.Key)).ToList();
        if (still.Count == 0)
        {
            return null;
        }

        var classes = still
            .SelectMany(c => links.TryGetValue(c.Key, out var own) ? own : Array.Empty<CeilingConsumerLink>())
            .Select(l => DarlingHeadroomReader.ChangeClassOfLinkSource(l.Source)!)
            .ToHashSet(StringComparer.Ordinal);
        bool leadMoved = fit.LeadRankedLowerKey is { } lead && still.Any(c => string.Equals(c.Key, lead, StringComparison.Ordinal));
        return ClassRankNoteOf(still.Count, AppliedChangeRules.Classes.Where(classes.Contains).Select(c => farBelow[c]).ToList(), leadMoved);
    }

    /// <summary>class_rank_note for <paramref name="moved"/> consumers listed later (#10536), with each far-below class their links name in
    /// its record's own sentence (<see cref="DarlingMcpAppliedChangesSection.ClassSentence"/>).</summary>
    private static string ClassRankNoteOf(int moved, List<PerfCastAppliedClassRecord> classes, bool leadMoved)
    {
        string names = string.Join(" or ", classes.Select(c => c.ChangeClass));
        // "an index change", "a plan_force change": the article goes by the first class named.
        string article = "aeiou".Contains(names[0], StringComparison.Ordinal) ? "an" : "a";
        string delivers = classes.Count == 1 ? "that class delivers" : "each of those classes delivers";
        string head = moved == 1
            ? $"1 consumer is listed after the others because every link it has is {article} {names} change, and {delivers} far below its ceilings here."
            : string.Create(Inv, $"{moved} consumers are listed after the others because every link they have is {article} {names} change, and {delivers} far below its ceilings here.");
        string records = string.Join(" ", classes.Select(c => DarlingMcpAppliedChangesSection.ClassSentence(
            c.ChangeClass, c.Applied, c.Measured, c.MeasuredWithCeiling, c.MedianDeliveredFraction, c.FarBelow)));
        string lead = leadMoved ? " The section's sentence names the largest ceiling, which is listed later for this reason." : "";
        return $"{head} {records}{lead} {(moved == 1 ? "Its ceiling is" : "Their ceilings are")} unchanged.";
    }

    /// <summary>A section the engine did not answer, in <see cref="Node"/>'s shape: nothing judged, so no crossing, split or consumer. The
    /// saved projection's section (<see cref="DarlingMcpSavedCeilings"/>) answers its own states in this shape too.</summary>
    internal static object Status(string state, string sentence) => new
    {
        state,
        nothing_to_recommend = false,
        crossing_utc = (string?)null,
        crossing_hours = (int?)null,
        attribution_unknown_hours_of_week = (int?)null,
        sentence,
        split = (object?)null,
        consumers = Array.Empty<object>(),
        consumers_left_off = 0,
        consumers_note = (string?)null,
        links_note = (string?)null,
        class_rank_note = (string?)null,
    };

    /// <summary>The most the ceilings section takes in the reply, in bytes (#10686). It is the same in every page, so with long escaped labels
    /// it lists fewer consumers, and the storage and limits sections are cut by what it leaves the page of one day short of the reply
    /// budget.</summary>
    internal const int SectionBytes = 6 * 1024;

    /// <summary><paramref name="result"/>'s node cut to <paramref name="maxBytes"/>: while it passes them it lists one fewer consumer (the
    /// last listed, so a consumer ranked lower by its links' class goes first, #10536), down to <paramref name="floor"/> (one under its own cap, none when the reply cuts it last, after
    /// storage and limits list nothing, #10677), and consumers_left_off and consumers_note count the ones the cut left off.</summary>
    internal static object Fitted(CeilingsResult result, int maxBytes, int floor = 1) => Fitted(new CeilingsFit(result, NoLinks), maxBytes, floor);

    /// <summary><see cref="Fitted(CeilingsResult, int, int)"/> with each listed consumer's links, which count in the bytes the cut
    /// weighs.</summary>
    internal static object Fitted(CeilingsFit fit, int maxBytes, int floor = 1)
    {
        ArgumentNullException.ThrowIfNull(fit);
        int shown = fit.Result.Consumers.Count;
        var node = Node(fit, shown);
        while (shown > floor && JsonSerializer.SerializeToUtf8Bytes(node, McpHelpers.JsonOptions).Length > maxBytes)
        {
            shown--;
            node = Node(fit, shown);
        }

        return node;
    }

    /// <summary>The engine's answer as the reply carries it.</summary>
    internal static object Node(CeilingsResult result) => Node(new CeilingsFit(result, NoLinks), result.Consumers.Count);

    /// <summary>One consumer's links, newest sighting first and at most <see cref="LinksPerConsumer"/>, each the tool that reads the
    /// finding and its arguments. Null when no links were read (the read failed, or the section is a saved projection's), empty when no
    /// source holds a finding for the consumer in its reach.</summary>
    private static List<object>? LinksOf(CeilingsFit fit, ConsumerCeiling consumer)
    {
        if (fit.Links is null)
        {
            return null;
        }

        if (consumer.Kind != DarlingHeadroomReader.QueryKind || !fit.Links.TryGetValue(consumer.Key, out var links))
        {
            return [];
        }

        return PickLinks(links).Select(l => LinkNode(l, consumer.Key, fit.AsOfUtc, fit.ServerName, fit.Replay)).ToList();
    }

    /// <summary>
    /// At most <see cref="LinksPerConsumer"/> of one consumer's links, newest sighting first. Each source kind keeps its newest link first, and
    /// the rest of the slots go to the newest of the others, so plan correction links (one per database and query id) cannot crowd out the
    /// forced plan or spill link. links_left_off counts the links not kept.
    /// </summary>
    internal static List<CeilingConsumerLink> PickLinks(IReadOnlyList<CeilingConsumerLink> links)
    {
        var kept = new HashSet<int>();
        var kinds = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < links.Count && kept.Count < LinksPerConsumer; i++)
        {
            if (kinds.Add(links[i].Source))
            {
                kept.Add(i);
            }
        }

        for (var i = 0; i < links.Count && kept.Count < LinksPerConsumer; i++)
        {
            kept.Add(i);
        }

        return links.Where((_, i) => kept.Contains(i)).ToList();
    }

    /// <summary>
    /// The as_of and hours_back a link's tool reads with (#10533), inside its validator (<see cref="WebReadReach.MaxHoursFor"/>).
    /// get_forced_plans and get_plan_corrections answer from the newest capture in the window, so it ends at the
    /// sighting with one hour back. get_query_trend is a series: it ends at the section's end and reaches back to the
    /// sighting, or ends at the sighting when that span passes the tool's reach.
    /// </summary>
    internal static (string? AsOf, int HoursBack) LinkWindow(string tool, CeilingConsumerLink link, DateTime? sectionEndUtc)
    {
        int reach = WebReadReach.MaxHoursFor(tool);
        bool endsAtSighting = !string.Equals(tool, QueryTrendTool, StringComparison.Ordinal);
        return endsAtSighting || sectionEndUtc is null || link.HoursBack > reach
            ? (Format(link.SeenUtc), Math.Min(1, reach))
            : (Format(sectionEndUtc), link.HoursBack);
    }

    internal const string ForcedPlansTool = "get_forced_plans";
    internal const string PlanCorrectionsTool = "get_plan_corrections";
    internal const string QueryTrendTool = "get_query_trend";
    internal const string AnalyzeQueryPlanTool = "analyze_query_plan";

    /// <summary>A missing_index link's tool_note on an as_of call (#11159), which names no tool.</summary>
    internal const string MissingIndexReplayToolNote =
        "analyze_query_plan reads the newest stored plan, which can be newer than as_of, so it is not offered on a replay. The request shown is from the newest plan before as_of.";

    private static int? LinksLeftOff(CeilingsFit fit, ConsumerCeiling consumer) =>
        fit.Links is null ? null
        : consumer.Kind == DarlingHeadroomReader.QueryKind && fit.Links.TryGetValue(consumer.Key, out var links) ? Math.Max(links.Count - LinksPerConsumer, 0)
        : 0;

    /// <summary>One link as the reply carries it: the source, the tool that reads it, and only argument names that tool takes. Every link
    /// names the server, since a store with more than one target refuses a call without one. A forced plan or plan correction link names
    /// the consumer's Query Store query id, so the tool's default page holds the consumer's rows whatever else its database holds.</summary>
    private static object LinkNode(CeilingConsumerLink link, string queryHash, DateTime? sectionEndUtc, string? serverName, bool replay)
    {
        /* #11159: a missing_index link shows the request of the consumer's newest plan in the section's window, its table and column lists
           as analyze_query_plan's missing_indexes[] names them, always beside the shared caveat (CONTRIBUTING.md), and never the request as
           a statement to run. Its change_class is index, as on every link the class its source maps to, so a reader sees why the consumer
           moved. analyze_query_plan takes no window and reads the newest plan the store holds, so on a call without as_of the link names
           it with no window, and on an as_of call, where that plan can be newer than as_of, the link names no tool and tool_note says why. */
        if (link.Source == DarlingHeadroomReader.MissingIndexLinkSource && link.Index is { } index)
        {
            if (replay)
            {
                return new
                {
                    source = link.Source,
                    change_class = DarlingHeadroomReader.ChangeClassOfLinkSource(link.Source),
                    table = index.Table,
                    equality_columns = index.EqualityColumns,
                    inequality_columns = index.InequalityColumns,
                    include_columns = index.IncludeColumns,
                    requests = index.Requests,
                    caveat = PerformanceMonitor.PlanAnalysis.McpPlanAnalysisFormatter.MissingIndexCaveat,
                    tool_note = MissingIndexReplayToolNote,
                };
            }

            return new
            {
                source = link.Source,
                change_class = DarlingHeadroomReader.ChangeClassOfLinkSource(link.Source),
                table = index.Table,
                equality_columns = index.EqualityColumns,
                inequality_columns = index.InequalityColumns,
                include_columns = index.IncludeColumns,
                requests = index.Requests,
                caveat = PerformanceMonitor.PlanAnalysis.McpPlanAnalysisFormatter.MissingIndexCaveat,
                tool = AnalyzeQueryPlanTool,
                args = new { server_name = serverName, query_hash = queryHash, database_name = link.DatabaseName },
            };
        }

        var tool = link.Source switch
        {
            DarlingHeadroomReader.ForcedPlanLinkSource => ForcedPlansTool,
            DarlingHeadroomReader.PlanCorrectionLinkSource => PlanCorrectionsTool,
            _ => QueryTrendTool,
        };
        var (asOf, hoursBack) = LinkWindow(tool, link, sectionEndUtc);
        return new
        {
            source = link.Source,
            change_class = DarlingHeadroomReader.ChangeClassOfLinkSource(link.Source),
            tool,
            args = tool switch
            {
                ForcedPlansTool => (object)new { server_name = serverName, database_name = link.DatabaseName, query_id = link.QueryId, hours_back = hoursBack, as_of = asOf },
                PlanCorrectionsTool => new { server_name = serverName, database_name = link.DatabaseName, query_id = link.QueryId, hours_back = hoursBack, as_of = asOf },
                _ => new { server_name = serverName, query_hash = queryHash, database_name = link.DatabaseName, hours_back = hoursBack, as_of = asOf },
            },
        };
    }

    /// <summary>The engine's answer with its first <paramref name="shown"/> consumers listed, each with its links.</summary>
    private static object Node(CeilingsFit fit, int shown) => Node(fit.Result, shown, fit);

    private static object Node(CeilingsResult result, int shown, CeilingsFit fit) => new
    {
        state = result.State,
        nothing_to_recommend = result.NothingToRecommend,
        crossing_utc = Format(result.CrossingUtc),
        crossing_hours = result.CrossingHours,
        attribution_unknown_hours_of_week = result.AttributionUnknownHoursOfWeek,
        sentence = shown < result.Consumers.Count ? WithoutLeftOffClause(result) : result.Sentence,
        split = result.Split is not { } s ? null : new
        {
            cpu_scope = s.DatabaseQuota ? "database_quota" : "box",
            sqlserver_percent_of_box = s.SqlServerSharePercent,
            other_process_percent_of_box = s.OtherProcessSharePercent,
            hours = s.MatchedHours,
            box_busier = s.BoxBusier,
            sentence = s.Sentence,
        },
        consumers = result.Consumers.Take(shown).Select(c => new
        {
            kind = c.Kind,
            key = c.Key,
            label = c.Label,
            cpu_ms = c.CpuMs,
            share_of_kind_cpu_percent = c.ShareOfConsumerCpuPercent,
            crossing_utc = Format(c.CrossingUtc),
            clears = c.Clears,
            sentence = c.Sentence,
            links = LinksOf(fit, c),
            links_left_off = LinksLeftOff(fit, c),
            ranked_lower = fit.RankedLowerKeys is not { } lower ? (bool?)null : c.Kind == DarlingHeadroomReader.QueryKind && lower.Contains(c.Key),
        }).ToList(),
        consumers_left_off = result.ConsumersLeftOff + result.Consumers.Count - shown,
        consumers_note = shown < result.Consumers.Count
            ? string.Create(Inv, $"The reply budget listed {shown} of the {result.Consumers.Count} consumers the section shows, so consumers_left_off counts {result.ConsumersLeftOff + result.Consumers.Count - shown} consumers left off the list.")
            : null,
        links_note = LinksNoteOf(fit, result.Consumers.Take(shown)),
        class_rank_note = ClassRankNoteOf(fit, result.Consumers.Take(shown)),
    };

    /// <summary>The engine's sentence without its count of the consumers the display cap left off, for a node that lists fewer: the
    /// sentence's count would be the one before the cut, so consumers_note gives the only count (#10677). The clause is the engine's own
    /// text, and only engine text follows it, so its last match is the clause.</summary>
    private static string WithoutLeftOffClause(CeilingsResult result)
    {
        if (result.ConsumersLeftOff <= 0)
        {
            return result.Sentence;
        }

        string clause = CeilingsEngine.LeftOffClause(result.ConsumersLeftOff);
        int at = result.Sentence.LastIndexOf(clause, StringComparison.Ordinal);
        return at < 0 ? result.Sentence : result.Sentence.Remove(at, clause.Length);
    }
}
