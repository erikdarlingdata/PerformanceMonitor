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
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.PlanAnalysis;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// #10535, #10977: the plan risk read of one SQL Server target, shared by <c>get_headroom_projection</c>'s plan_risk section
/// and the Viewer's PerfCast tab. The top CPU queries' plans, their spill rows and the per-query grant cap feed the pure
/// <see cref="PlanRiskEngine"/>. The caller owns the deadline, the engine kind and the shape of the answer.
/// </summary>
internal static class DarlingPlanRiskRead
{
    /// <summary>A failed read's name for its sentence: the type, with the SQLSTATE of a PostgreSQL error (#12831). Never the server's
    /// message, which can hold data.</summary>
    internal static string FailureName(Exception failure) =>
        failure is PostgresException postgresError ? $"{failure.GetType().Name} {postgresError.SqlState}" : failure.GetType().Name;

    /// <summary>The largest plan the read parses, in UTF-8 bytes of its text less its leading BOMs (<see cref="WithoutLeadingBom"/>): 4 times the capture cap's figure (2 MB). The capture cap is
    /// measured in the collector's own unit, so this is a bound on the text the parser reads, not a multiple of the cap in its unit. A
    /// larger plan counts in plans_too_large, so one huge plan cannot spend the deadline.</summary>
    internal const long PlanRiskMaxParseBytes = 4L * QueryPlanXmlCaptureLimits.MaxCapturedPlanXmlBytes;

    /// <summary>The share of the default pool's regular semaphore target one query can be granted when the store holds no cap for the default
    /// workload group: the Resource Governor default request_max_memory_grant_percent. A stored cap
    /// (<see cref="ReadDefaultGroupGrantCapAsync"/>) replaces it (#11042).</summary>
    internal const int GrantCapPercent = 25;

    /// <summary>The default resource pool's pool_id: the pool whose regular semaphore the line's target is (<see cref="LineRow"/>), so a cap
    /// is taken only from a default group row that sits in it.</summary>
    internal const int DefaultPoolId = 2;

    /// <summary>The default workload group's group_id in sys.dm_resource_governor_workload_groups (1 is internal), the stable key: the name
    /// can differ in case on a case-insensitive collation.</summary>
    internal const int DefaultWorkloadGroupId = 2;

    /// <summary>#11042: the default workload group's newest stored request_max_memory_grant_percent (not NULL) in the window ($1 server_id,
    /// $2 start exclusive, $3 end inclusive, as the semaphore read bounds it, $4 the group_id, $5 the pool_id). Other groups' rows and a row after as_of are never read. It
    /// takes the plain table's (server_id, collection_time) index, newest first, so it stops at the first matching row.</summary>
    internal const string DefaultGroupGrantCapSql = """
        SELECT request_max_memory_grant_percent, collection_time
        FROM collect.resource_governor_stats
        WHERE server_id = $1
        AND   collection_time > $2
        AND   collection_time <= $3
        AND   group_id = $4
        AND   pool_id = $5
        AND   request_max_memory_grant_percent IS NOT NULL
        ORDER BY collection_time DESC
        LIMIT 1
        """;

    /// <summary>The default workload group's newest stored request_max_memory_grant_percent in the window as
    /// <see cref="PlanRiskEngine.ValidGrantCapPercent"/> reads it: null when no row holds one (an older row, the collector not run, the
    /// column NULL) or it is outside what the setting allows, and the line is then the 25% default (#11042). A stored 0 is returned as a 0 with
    /// its collection time, never as null: SQL Server runs the group's queries at the memory they require then, so the 25% line does not apply.</summary>
    internal static async Task<(double Percent, DateTime CollectionTime)?> ReadDefaultGroupGrantCapAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int commandTimeoutSeconds, CancellationToken token)
    {
        await using var command = postgres.CreateCommand(DefaultGroupGrantCapSql);
        command.CommandTimeout = commandTimeoutSeconds;
        StoreReadParameters.AddWindow(command, serverId, start, end);
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = DefaultWorkloadGroupId });
        command.Parameters.Add(new NpgsqlParameter<int> { TypedValue = DefaultPoolId });
        await using var reader = await command.ExecuteReaderAsync(token);
        if (!await reader.ReadAsync(token) || reader.IsDBNull(0))
        {
            return null;
        }

        double stored = reader.GetDouble(0);
        if (stored == 0)
        {
            return (0, reader.GetDateTime(1));
        }

        return PlanRiskEngine.ValidGrantCapPercent(stored) is { } percent ? (percent, reader.GetDateTime(1)) : null;
    }

    /// <summary>#11212: the newest semaphore snapshot, then the default group's grant cap, on one pooled connection at a time.
    /// <paramref name="yieldFirst"/> returns to the caller before the first command, so the plan read starts beside it. #11235: both reads stop
    /// being waited for when <paramref name="token"/> is cancelled, even on an open the store has not answered (<see cref="StoreReadDeadline"/>),
    /// so a stalled open never holds the read past its deadline. The hook is outside the wait, so a held hook is still awaited.</summary>
    private static async Task<(List<ResourceSemaphoreRow> Semaphores, (double Percent, DateTime CollectionTime)? GrantCap)> ReadLineAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int commandTimeoutSeconds,
        Func<CancellationToken, Task>? beforeSemaphoresRead, bool yieldFirst, CancellationToken token)
    {
        if (yieldFirst)
        {
            await Task.Yield();
        }

        if (beforeSemaphoresRead is not null)
        {
            await beforeSemaphoresRead(token);
        }

        return await StoreReadDeadline.WithinAsync(async t =>
        {
            var semaphores = await DarlingResourceSemaphoreReader.GetLatestAsync(postgres, serverId, start, end, commandTimeoutSeconds, t);
            var grantCap = await ReadDefaultGroupGrantCapAsync(postgres, serverId, start, end, commandTimeoutSeconds, t);
            return (semaphores, grantCap);
        }, token);
    }

    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    /// <summary>The engine's answer over [<paramref name="windowEnd"/> - <paramref name="lookbackDays"/>,
    /// <paramref name="windowEnd"/>]. Every statement runs under <paramref name="commandTimeoutSeconds"/> and
    /// <paramref name="token"/>, and a failure throws.</summary>
    /// <param name="rollupsOf">The rollup probe the ranking and the spill floor take. Null reads the store's.</param>
    /// <param name="beforePlanParse">Runs just before the plans are parsed. Null in the product.</param>
    /// <param name="beforePlansRead">Runs before the plan read with that read's token, also cancelled when the line read fails
    /// while it runs (#11320). Null in the product.</param>
    /// <param name="beforeSpillsRead">Runs at the start of the spills read with its token. Null in the product.</param>
    /// <param name="spillsReadDeadline">The spills read's own deadline. Null takes <see cref="SpillsReadSeconds"/>.</param>
    /// <param name="spillsBeforePlans">True reads spills, then plans and semaphores, in sequence, for a caller holding one
    /// pooled connection (#11075). False reads them side by side.</param>
    /// <param name="cpuSampleHours">UTC hours with a CPU sample over the same [start, end), from the projection's CPU read
    /// (<see cref="DarlingHeadroomReader.CpuHoursSql"/>, #11048), so the ranking skips the raw CPU rows. Null reads them.</param>
    /// <param name="beforeSemaphoresRead">Runs just before the semaphore read with its token. Null in the product.</param>
    /// <param name="lineBesidePlans">True reads semaphores and grant cap beside the plan read on their own connection, for a
    /// caller that budgets three connections (#11212). Ignored with <paramref name="spillsBeforePlans"/>.</param>
    internal static async Task<PlanRiskResult> ComputeAsync(
        NpgsqlDataSource postgres, int serverId, DateTime windowEnd, int lookbackDays, int commandTimeoutSeconds,
        Func<NpgsqlDataSource, CancellationToken, ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)>>? rollupsOf,
        Func<CancellationToken, Task>? beforePlanParse, CancellationToken token,
        Func<CancellationToken, Task>? beforePlansRead = null, Func<CancellationToken, Task>? beforeSpillsRead = null,
        TimeSpan? spillsReadDeadline = null, bool spillsBeforePlans = false, IReadOnlyCollection<DateTime>? cpuSampleHours = null,
        Func<CancellationToken, Task>? beforeSemaphoresRead = null, bool lineBesidePlans = false)
    {
        var end = DateTime.SpecifyKind(windowEnd, DateTimeKind.Utc);
        var start = end.AddDays(-lookbackDays);
        var hours = Enumerable.Range(0, lookbackDays * 24 + 1)
            .Select(i => CpuHeadroomEngine.HourOf(start).AddHours(i))
            .Where(h => h < end)
            .ToList();
        if (cpuSampleHours is not null)
        {
            var sampled = cpuSampleHours.Select(h => DateTime.SpecifyKind(h, DateTimeKind.Utc)).ToHashSet();
            hours = hours.Where(sampled.Contains).ToList();
        }

        /* #14461: only raw query_stats rows lead to a plan, so a query is ranked on its CPU since the hour they reach back to. A window that
           ends at or before that hour is ranked whole. */
        var rawFloor = await StoreReadDeadline.WithinAsync(
            t => DarlingHeadroomReader.ReadSpillReachFloorAsync(postgres, start, DateTime.UtcNow, rollupsOf, t), token);
        DateTime? rankedFrom = rawFloor is { } floor && CpuHeadroomEngine.HourOf(floor) is var floorHour && floorHour > start && floorHour < end
            ? floorHour
            : null;
        var rankStart = rankedFrom ?? start;
        if (rankedFrom is not null)
        {
            hours = hours.Where(h => h >= rankStart).ToList();
        }

        /* One ranking statement in the store over the hours holding a CPU sample: no other section reads the query kind at every hour
           of the lookback (ceilings reads only the crossing hours of the week), so there is no read to share. */
        Func<NpgsqlDataSource, CancellationToken, ValueTask<RollupCoverage>> coverageOf = rollupsOf is null
            ? async (source, ct) => (await ComposeStoreAvailability.GetRollupsAsync(source, ct)).Coverage
            : async (source, ct) => (await rollupsOf(source, ct)).Coverage;
        var ranked = cpuSampleHours is null
            ? await DarlingHeadroomReader.ReadPlanRiskCandidatesAsync(
                postgres, serverId, rankStart, end, hours, DarlingHeadroomReader.PlanRiskCandidates, commandTimeoutSeconds, coverageOf, token)
            : await DarlingHeadroomReader.ReadPlanRiskCandidatesOverCpuHoursAsync(
                postgres, serverId, rankStart, end, hours, DarlingHeadroomReader.PlanRiskCandidates, commandTimeoutSeconds, coverageOf, token);
        var top = Ranked(ranked);
        if (top.Count == 0)
        {
            return PlanRiskEngine.Compute(new PlanRiskRequest([], null, RankedFromUtc: rankedFrom));
        }

        var queries = top.Select(t => (t.QueryHash, t.DatabaseName)).ToList();
        /* #11039: the spills read runs beside the plan and semaphore reads, each command on its own pooled connection, under its own
           deadline inside the section's token. Both are awaited before any candidate is built. */
        using var spillsCancel = CancellationTokenSource.CreateLinkedTokenSource(token);
        var spillsTask = ReadSpillsAsync(postgres, serverId, queries, start, end, commandTimeoutSeconds, rollupsOf, beforeSpillsRead,
            spillsReadDeadline ?? TimeSpan.FromSeconds(SpillsReadSeconds), spillsCancel, token);
        PlanRiskPlansRead read;
        List<ResourceSemaphoreRow> semaphores;
        (double Percent, DateTime CollectionTime)? grantCap;
        /* #11212: the semaphore and grant cap reads take no hash, so for a caller that asks (lineBesidePlans) they read beside the plan
           read once the ranking has answered, one after the other on a pooled connection of their own: at most three of this read's
           commands are open at once, with the spills read. Any other caller reads them after the plans, on the connections it budgets. */
        using var lineCancel = CancellationTokenSource.CreateLinkedTokenSource(token);
        /* #11235: the plan read runs under a token of its own, so a line read that fails while it runs can stop it. */
        using var plansCancel = CancellationTokenSource.CreateLinkedTokenSource(token);
        Task<(List<ResourceSemaphoreRow> Semaphores, (double Percent, DateTime CollectionTime)? GrantCap)>? lineTask = null;
        Task<PlanRiskPlansRead>? plansTask = null;
        try
        {
            /* #11075: a caller with one pooled connection for the whole read reads the spills first and the plans after, so the spills read
               never waits for the plan read's connection past its own deadline. Its outcome is taken below, as in the side-by-side read. */
            if (spillsBeforePlans)
            {
                await ((Task)spillsTask).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
            else if (lineBesidePlans)
            {
                lineTask = ReadLineAsync(postgres, serverId, start, end, commandTimeoutSeconds, beforeSemaphoresRead, yieldFirst: true, lineCancel.Token);
            }

            plansTask = ReadPlansAsync(plansCancel.Token);
            if (lineTask is not null)
            {
                /* #11235: a line read that fails while the plan read runs is taken when it lands: the plan read is cancelled and the line's
                   failure is thrown then, not after the plan read has run on. A line read that succeeds changes nothing. */
                await Task.WhenAny(plansTask, lineTask);
                if (lineTask.IsCompleted && !lineTask.IsCompletedSuccessfully)
                {
                    await plansCancel.CancelAsync();
                    await lineTask;
                }
            }

            read = await plansTask;
            (semaphores, grantCap) = lineTask is null
                ? await ReadLineAsync(postgres, serverId, start, end, commandTimeoutSeconds, beforeSemaphoresRead, yieldFirst: false, token)
                : await lineTask;
        }
        catch
        {
            /* The plan read, the spills read and the semaphore read are stopped and awaited, so no command of this read outlives it. An open
               the store has not answered is left to its connection Timeout, which closes it (#11067). Their own outcomes are not the one thrown. */
            await plansCancel.CancelAsync();
            await spillsCancel.CancelAsync();
            await lineCancel.CancelAsync();
            if (plansTask is not null)
            {
                await ((Task)plansTask).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }

            await ((Task)spillsTask).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            if (lineTask is not null)
            {
                await ((Task)lineTask).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }

            throw;
        }

        /* The plan read: its hook, then each hash's plan. #11115: each hash's plan is read in its ranked database, so the plan judged and the
           row's database stay put between calls. */
        async Task<PlanRiskPlansRead> ReadPlansAsync(CancellationToken plansToken)
        {
            if (beforePlansRead is not null)
            {
                await beforePlansRead(plansToken);
            }

            /* #11320: the plan read stops waiting when plansToken is cancelled, even on an open the store has not answered, as the line
               read's does (#11235). A line read that fails while that open is parked ends the plan read at once, not at the connection
               Timeout. The hook is outside the wait, so a held hook is still awaited. */
            return await StoreReadDeadline.WithinAsync(
                t => DarlingHeadroomReader.ReadPlanRiskPlansAsync(
                    postgres, serverId, top.Select(c => (c.QueryHash, c.DatabaseName)).ToList(), start, end,
                    QueryPlanXmlCaptureLimits.MaxCapturedPlanXmlBytes, commandTimeoutSeconds, t),
                plansToken);
        }

        var (spillsRead, spillFloor, spills) = await spillsTask;
        /* #11082: spills not read with a floor are out of reach (the floor is at or after the window end), not past their deadline. */
        bool spillsOutOfReach = !spillsRead && spillFloor is not null;
        var plans = read.Plans;
        /* #11042: a stored 0 cap is no 25% line and no line at all. The engine gets it apart from the percent. */
        bool zeroCap = grantCap is { Percent: 0 };
        long? storeLine = zeroCap ? null : LineKb(semaphores, grantCap?.Percent);
        DateTime? storeLineSnapshot = LineRow(semaphores)?.CollectionTime;

        if (beforePlanParse is not null)
        {
            await beforePlanParse(token);
        }

        var candidates = new List<PlanRiskCandidate>(top.Count);
        for (int i = 0; i < top.Count; i++)
        {
            token.ThrowIfCancellationRequested();
            var pick = top[i];
            var (hash, cpuMs) = (pick.QueryHash, pick.CpuMs);
            plans.TryGetValue(hash, out var stored);
            PlanRiskPlanFacts? facts = null;
            bool tooLarge = stored?.TooLarge == true;
            if (stored?.Xml is { } xml)
            {
                /* The cap is measured on the text the parse reads, after its leading BOMs are dropped, so a plan meets the same cap as
                   text and as gzip (whose read drops a leading BOM before this) (#11025). It counts the bytes without copying the text, so
                   an over-cap plan is never copied. */
                if (ParseBytes(xml) > PlanRiskMaxParseBytes)
                {
                    tooLarge = true;
                }
                else
                {
                    /* The parser never throws on a bad plan: it sets ParseError. One that errs, or that it reads no statement from,
                       is not judged and counts in plans_missing. */
                    var parsed = ShowPlanParser.Parse(WithoutLeadingBom(xml), token);
                    facts = parsed.ParseError is not null || !parsed.Batches.Any(b => b.Statements.Count > 0) ? null : PlanRiskFacts.From(parsed);
                }
            }

            /* Spills not read are null, never 0: the engine judges no query on them. */
            PlanRiskSpill? spill = null;
            spills?.TryGetValue(hash, out spill);
            /* #11115: the row's database is the ranked one, the database with the most of the hash's CPU, whether or not a plan was read. */
            candidates.Add(spillsRead
                ? new PlanRiskCandidate(hash, pick.DatabaseName, Math.Round(cpuMs, 1), i + 1, facts, tooLarge,
                    spill?.Executions ?? 0, spill?.LastSpillUtc, spill?.Spills ?? 0, pick.OtherDatabases, pick.UnnamedCpu, spill?.OtherDatabases ?? 0)
                : new PlanRiskCandidate(hash, pick.DatabaseName, Math.Round(cpuMs, 1), i + 1, facts, tooLarge, null, null, null,
                    pick.OtherDatabases, pick.UnnamedCpu));
        }

        return PlanRiskEngine.Compute(new PlanRiskRequest(candidates, storeLine, read.LargestGrantGivenKb,
            spillsRead || spillsOutOfReach ? SpillReachNote(spillFloor, start, end) : null, storeLineSnapshot,
            StoreSnapshotRead: semaphores.Count > 0, SpillsRead: spillsRead, SpillsReadSeconds: NamedSeconds(spillsReadDeadline),
            GrantCapPercent: zeroCap ? null : grantCap?.Percent, GrantCapSnapshotUtc: zeroCap ? null : grantCap?.CollectionTime,
            GrantCapZeroSnapshotUtc: zeroCap ? grantCap?.CollectionTime : null,
            SpillsOutOfReach: spillsOutOfReach, SpillsKnownFromUtc: spillsRead && spillFloor > start ? spillFloor : null, RankedFromUtc: rankedFrom));
    }

    /// <summary>The spills read's own deadline in seconds, from its start, when the caller passes none (#11039). The plan_risk section's rank,
    /// plan and semaphore reads, and plan parse share the section's own deadline, and 5 s here leaves the plan parse its time after a slow
    /// spills read. The Viewer's PerfCast tab passes half its own plan risk deadline (ViewerDataService.PlanRiskSpillsDeadline). Past the
    /// deadline the answer keeps its ranking, plans, line and judgements, and says the spills were not read.</summary>
    internal const int SpillsReadSeconds = 5;

    /// <summary>The seconds the spills_not_read assumption names: <paramref name="deadline"/>'s whole seconds, at least 1, else
    /// <see cref="SpillsReadSeconds"/>.</summary>
    private static int NamedSeconds(TimeSpan? deadline) =>
        deadline is { } d ? Math.Max(1, (int)Math.Ceiling(d.TotalSeconds)) : SpillsReadSeconds;

    /// <summary>The spill floor and the spills of <paramref name="queries"/> under <paramref name="cancel"/>, which is linked to
    /// <paramref name="sectionToken"/> and cancelled after <paramref name="deadline"/>. When that deadline trips and
    /// <paramref name="sectionToken"/> has not, the spills are not read (Read false, Floor null). A floor at or after <paramref name="end"/>
    /// means no spill row is in reach, so the spills are not read either (Read false, Floor kept, #11082). Any other failure throws.</summary>
    private static async Task<(bool Read, DateTime? Floor, IReadOnlyDictionary<string, PlanRiskSpill>? Spills)> ReadSpillsAsync(
        NpgsqlDataSource postgres, int serverId, IReadOnlyList<(string QueryHash, string? DatabaseName)> queries, DateTime start, DateTime end, int commandTimeoutSeconds,
        Func<NpgsqlDataSource, CancellationToken, ValueTask<(RollupAvailability Rollups, RollupCoverage Coverage)>>? rollupsOf,
        Func<CancellationToken, Task>? beforeSpillsRead, TimeSpan deadline, CancellationTokenSource cancel, CancellationToken sectionToken)
    {
        /* Yields first, so the plan read starts beside this one whatever the hook or the floor read do synchronously. */
        await Task.Yield();
        cancel.CancelAfter(deadline);
        var ct = cancel.Token;
        try
        {
            if (beforeSpillsRead is not null)
            {
                await beforeSpillsRead(ct);
            }

            /* #11067: each store read stops waiting at the spills deadline, even on an open the store has not answered, which Npgsql
               holds to its connection Timeout whatever the token. The hook is outside the wait, so a held hook is still awaited and an
               error it throws after the deadline still fails the section. */
            var spillFloor = await StoreReadDeadline.WithinAsync(
                t => DarlingHeadroomReader.ReadSpillReachFloorAsync(postgres, start, DateTime.UtcNow, rollupsOf, t), ct);
            /* #11082: a floor at or after the window end leaves (floor, end] empty, so no spill row is in reach and the spills are not
               read. The floor is kept, so the answer says why. */
            if (spillFloor is { } past && past >= end)
            {
                return (false, spillFloor, null);
            }

            var spillFrom = spillFloor is { } floor && floor > start ? floor : start;
            var spills = await StoreReadDeadline.WithinAsync(
                t => DarlingHeadroomReader.ReadPlanRiskSpillsAsync(postgres, serverId, queries, spillFrom, end, commandTimeoutSeconds, t), ct);
            return (true, spillFloor, spills);
        }
        catch (Exception ex) when (IsCancellation(ex) && cancel.IsCancellationRequested && !sectionToken.IsCancellationRequested)
        {
            return (false, null, null);
        }
    }

    /// <summary>Is <paramref name="ex"/> the cancellation the spills read's own deadline causes: an <see cref="OperationCanceledException"/>
    /// (Npgsql's answer to a cancelled command or open), or an <see cref="NpgsqlException"/> wrapping one. A store error that lands as the
    /// deadline trips is neither, so it fails the section.</summary>
    private static bool IsCancellation(Exception ex) =>
        ex is OperationCanceledException || (ex is NpgsqlException && ex.InnerException is OperationCanceledException);

    /// <summary>The text the plan parse reads and its size cap measures: <paramref name="xml"/> less every leading byte order mark U+FEFF
    /// (#11011, #11025). The gzip read drops a leading one (<see cref="PayloadDimensions.DecompressContent"/> reads through a UTF-8
    /// StreamReader), and an XmlReader over a string fails on one at line 1, position 1. Dropping every leading U+FEFF here means a plan with
    /// any count of them is judged alike as text and as gzip. A U+FEFF after the first other character is the plan's own text and is kept.</summary>
    internal static string WithoutLeadingBom(string xml)
    {
        ArgumentNullException.ThrowIfNull(xml);
        var kept = LeadingBomsDropped(xml);
        return kept.Length == xml.Length ? xml : kept.ToString();
    }

    /// <summary>The UTF-8 bytes of the text the plan parse reads (<see cref="WithoutLeadingBom"/>), counted on a span of
    /// <paramref name="xml"/> without making that text (#11025).</summary>
    internal static long ParseBytes(string xml)
    {
        ArgumentNullException.ThrowIfNull(xml);
        return Encoding.UTF8.GetByteCount(LeadingBomsDropped(xml));
    }

    /// <summary><paramref name="xml"/> less every leading U+FEFF, as a span over it: the one strip <see cref="WithoutLeadingBom"/> and
    /// <see cref="ParseBytes"/> share.</summary>
    private static ReadOnlySpan<char> LeadingBomsDropped(string xml) => xml.AsSpan().TrimStart('\uFEFF');

    /// <summary>The candidates in rank order: the store's picks with a hash, most CPU first, ties to the smaller hash by ordinal, at most
    /// <see cref="DarlingHeadroomReader.PlanRiskCandidates"/>.</summary>
    internal static List<PlanRiskCandidateCpu> Ranked(IReadOnlyList<PlanRiskCandidateCpu> ranked) =>
        ranked
            .Where(c => c.QueryHash.Length > 0)
            .OrderByDescending(c => c.CpuMs)
            .ThenBy(c => c.QueryHash, StringComparer.Ordinal)
            .Take(DarlingHeadroomReader.PlanRiskCandidates)
            .ToList();

    /// <summary>The per-query grant cap in KB: <paramref name="grantCapPercent"/>% (the default workload group's stored cap, else
    /// <see cref="GrantCapPercent"/>, #11042) of target_memory_mb on the default pool's (pool_id 2) regular semaphore
    /// (resource_semaphore_id 0) in the newest snapshot, null when there is no such row or its target is not above 0.</summary>
    internal static long? LineKb(IReadOnlyList<ResourceSemaphoreRow> rows, double? grantCapPercent = null) =>
        LineRow(rows) is { } regular
            ? (long)Math.Floor(regular.TargetMemoryMb * 1024.0 * (grantCapPercent ?? GrantCapPercent) / 100.0)
            : null;

    /// <summary>The newest snapshot's row <see cref="LineKb"/> reads (the default pool's regular semaphore with a target above 0), whose
    /// collection time the line names as snapshot_utc, or null when there is none.</summary>
    internal static ResourceSemaphoreRow? LineRow(IReadOnlyList<ResourceSemaphoreRow> rows)
    {
        ArgumentNullException.ThrowIfNull(rows);
        var regular = rows.FirstOrDefault(r => r.PoolId == 2 && r.ResourceSemaphoreId == 0);
        return regular is null || !(regular.TargetMemoryMb > 0) ? null : regular;
    }

    /// <summary>The spill_reach_note when the spill source reaches less of the lookback than the read: spills read raw query_stats only, and
    /// the floor is the one the ceilings spill links take (<see cref="DarlingHeadroomReader.ReadSpillReachFloorAsync"/>): the oldest raw
    /// query_stats row the store's coverage probe measured, else the raw tier's retention back from now, kept inside the raw window
    /// get_query_trend serves. Null when it reaches the whole lookback.</summary>
    internal static string? SpillReachNote(DateTime? spillFloor, DateTime start, DateTime end)
    {
        if (spillFloor is not { } floor || floor <= start)
        {
            return null;
        }

        int lookbackHours = (int)Math.Round((end - start).TotalHours);
        string source = string.Create(Inv,
            $"Spills are read from the raw query statistics only, back to {PlanRiskEngine.Moment(floor)}: the later of the oldest raw row this store keeps (else its raw retention back from now) and the raw window that get_query_trend serves, as the ceilings spill links read them.");
        // #11073: a floor at or past as_of leaves no spill row in reach, so it does not say "the last 0" hours.
        return floor >= end
            ? string.Create(Inv, $"{source} That is at or after as_of, so no spill row is in reach at this as_of, and no spill in the section's {lookbackHours} hours is judged.")
            : string.Create(Inv, $"{source} They cover {SpillCoveredSpan(floor, end)} of the section's {lookbackHours} hours, and a spill before that is not judged.");
    }

    /// <summary>The span a spill floor before <paramref name="end"/> covers, as the plan risk and ceilings spill notes word it (#11073):
    /// "under an hour" below one whole hour, else "the last N" whole hours, floored so the span never reads as more than it covers.</summary>
    internal static string SpillCoveredSpan(DateTime floor, DateTime end)
    {
        int coveredHours = (int)Math.Floor((end - floor).TotalHours);
        return coveredHours == 0 ? "under an hour" : string.Create(Inv, $"the last {coveredHours}");
    }
}

/// <summary>
/// #10535: the grant facts of one parsed plan. The query's grant is the statement with the largest SerialDesiredMemoryKB (one grant per
/// query hash). Its memory consumers are its Sort and Hash Match operators, a TopN Sort left out (its memory is bounded by N rows). A
/// consumer's input grows with data when its input (a Sort's subtree, a Hash Match's build input, its first child) holds a scan or seek with
/// a table cardinality and at least <see cref="GrowingAccessMinimumRows"/> estimated rows.
/// </summary>
internal static class PlanRiskFacts
{
    /// <summary>The fewest estimated rows of a base object access that grows with data. A point seek reads fewer.</summary>
    internal const double GrowingAccessMinimumRows = 1000;

    internal static PlanRiskPlanFacts From(ParsedPlan plan)
    {
        ArgumentNullException.ThrowIfNull(plan);
        var statements = plan.Batches.SelectMany(b => b.Statements).ToList();
        bool actual = statements.Any(s => s.MemoryGrant?.HasMaxUsedMemory == true);
        var chosen = statements
            .Where(s => s.MemoryGrant is not null)
            .OrderByDescending(s => s.MemoryGrant!.SerialDesiredMemoryKB)
            .FirstOrDefault();
        if (chosen is null)
        {
            return new PlanRiskPlanFacts(0, 0, false, null, actual, []);
        }

        var consumers = new List<PlanNode>();
        if (chosen.RootNode is { } root)
        {
            Collect(root, consumers);
        }

        long? available = chosen.HardwareProperties is { EstimatedAvailableMemoryGrant: > 0 } hw ? hw.EstimatedAvailableMemoryGrant : null;
        return new PlanRiskPlanFacts(
            chosen.MemoryGrant!.SerialRequiredMemoryKB,
            chosen.MemoryGrant.SerialDesiredMemoryKB,
            consumers.Any(InputGrows),
            available,
            actual,
            consumers.Select(c => c.PhysicalOp).Distinct(StringComparer.Ordinal).Take(3).ToList());
    }

    /// <summary>Is <paramref name="node"/> a memory consumer: a Sort or Hash Match that is not a TopN Sort?</summary>
    internal static bool IsConsumer(PlanNode node) =>
        (string.Equals(node.PhysicalOp, "Sort", StringComparison.Ordinal) || string.Equals(node.PhysicalOp, "Hash Match", StringComparison.Ordinal))
        && !IsTopNSort(node.LogicalOp);

    /// <summary>A TopN Sort: the parser names a TopSort element's logical operator "Top N Sort", and showplan's own attribute is
    /// "TopN Sort".</summary>
    private static bool IsTopNSort(string logicalOp) =>
        string.Equals(logicalOp, "Top N Sort", StringComparison.Ordinal) || string.Equals(logicalOp, "TopN Sort", StringComparison.Ordinal);

    /// <summary>A Top or Top N operator with a fixed row count, or a node whose estimate carries a row goal. A TOP PERCENT returns a share
    /// of its input and a TOP WITH TIES returns every row tied with the last, so their rows grow with the data and neither bounds the walk
    /// (#10978).</summary>
    private static bool BoundsRows(PlanNode node) =>
        ((string.Equals(node.PhysicalOp, "Top", StringComparison.Ordinal)
          || string.Equals(node.LogicalOp, "Top", StringComparison.Ordinal)
          || IsTopNSort(node.LogicalOp))
         && !node.IsPercent
         && !node.WithTies)
        || node.EstimateRowsWithoutRowGoal > 0;

    private static void Collect(PlanNode node, List<PlanNode> consumers)
    {
        var stack = new Stack<PlanNode>();
        stack.Push(node);
        while (stack.Count > 0)
        {
            var n = stack.Pop();
            if (IsConsumer(n))
            {
                consumers.Add(n);
            }

            for (int i = n.Children.Count - 1; i >= 0; i--)
            {
                stack.Push(n.Children[i]);
            }
        }
    }

    /// <summary>Does the consumer's input hold a growing base object access? The walk stops at a Top or Top N operator with a fixed row count
    /// (not PERCENT, not WITH TIES) and at a node carrying a row goal (EstimateRowsWithoutRowGoal): the rows above it are bounded by the TOP
    /// or the goal, not by the table, so a scan below it does not make the consumer's input grow.</summary>
    internal static bool InputGrows(PlanNode consumer)
    {
        var inputs = string.Equals(consumer.PhysicalOp, "Hash Match", StringComparison.Ordinal)
            ? consumer.Children.Take(1)
            : consumer.Children;
        var stack = new Stack<PlanNode>(inputs);
        while (stack.Count > 0)
        {
            var n = stack.Pop();
            if (BoundsRows(n))
            {
                continue;
            }

            if (n.HasTableCardinality && n.EstimateRows >= GrowingAccessMinimumRows
                && (n.PhysicalOp.Contains("Scan", StringComparison.Ordinal) || n.PhysicalOp.Contains("Seek", StringComparison.Ordinal)))
            {
                return true;
            }

            foreach (var child in n.Children)
            {
                stack.Push(child);
            }
        }

        return false;
    }
}
