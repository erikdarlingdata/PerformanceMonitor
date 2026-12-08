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

namespace PerformanceMonitor.Analysis.PerfCast;

/// <summary>
/// SQL Server's own limits and edition and platform limits for PerfCast (#10526). Pure: it reads no store, and the
/// reference values come from <see cref="PlatformLimitReference"/>. A crossing is stated plainly and PerfCast never
/// prices the next tier.
/// </summary>
public static class SqlLimitsEngine
{
    /// <summary>
    /// How many files below their cap a result lists, nearest their cap first, unless the request sets
    /// <see cref="SqlLimitsRequest.ListEveryFile"/>. Every crossed file is listed.
    /// </summary>
    public const int NearestFilesListed = 10;

    /// <summary>How far back the newest database file snapshot is looked for, in days.</summary>
    public const int FileSizeDaysBack = 7;

    /// <summary>
    /// How close to the edition's buffer pool cap a reading counts as crossed, as a fraction of the cap. The reading is Database Cache
    /// Memory, the pages that hold data, which is part of the capped pool, so a pool at its cap reads a little under it.
    /// </summary>
    public const double BufferPoolCapMargin = 0.02;

    /// <summary>
    /// The subject of the edition cores finding the queries multiplier scales: the CPU slice's projected peak in cores. The other edition
    /// cores finding, "cores today", is the server's own cores, which no multiplier moves.
    /// </summary>
    public const string CoresNeededSubject = "cores needed";

    private static readonly CultureInfo Inv = CultureInfo.InvariantCulture;

    /// <summary>Evaluates every limit the request has inputs for.</summary>
    public static SqlLimitsResult Evaluate(SqlLimitsRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);

        var findings = new List<SqlLimitFinding>();
        var assumptions = new List<SqlLimitAssumption>();
        var e = request.Edition;
        PlatformLimitRow? row = null;
        if (e.Platform == PerfCastPlatform.AzureSqlManagedInstance && string.IsNullOrWhiteSpace(e.Edition))
        {
            // #10566: the collector reads the tier from sys.server_resource_stats. A row collected before that, or on an instance whose
            // view could not be read, still has no tier.
            assumptions.Add(new("managed_instance_tier_not_recorded",
                "The limits of this Azure SQL Managed Instance's service tier are not checked yet, because the store does not record its tier."));
        }
        else if (e.Platform == PerfCastPlatform.AzureSqlManagedInstance)
        {
            row = PlatformLimitReference.Find(e.Platform, null, e.Edition);
            // #10905: a reading a classic General Purpose instance cannot hold proves the Next-gen option, so every limit of the instance is
            // judged against the Next-gen row.
            if (NextGenOption(row) is { } nextGen && NextGenProof(request, row!) is { } proof)
            {
                assumptions.Add(new("managed_instance_next_gen_proven",
                    $"{proof}, so this instance uses the Next-gen General Purpose option, and its limits are the ones {nextGen.ProductName} allows."));
                row = nextGen;
            }

            if (row is null)
            {
                assumptions.Add(new("edition_not_in_reference",
                    $"The reference table has no row for {Describe(e)}, so no edition or tier limit is stated."));
            }
            else
            {
                // #10891: a tier whose storage cap depends on the region names both caps, as the store does not record the region.
                assumptions.Add(new("managed_instance_tier_scale_up", row is { LowerRegionInstanceStorageMb: { } lowerRegion, MaxInstanceStorageMb: { } regionCap }
                    ? $"The vCore and instance storage limits are the most {row.ProductName} allows on scale-up ({Tb(regionCap)} of instance storage in the regions that offer it, {Tb(lowerRegion)} in the others), not the vCores and reserved storage this instance has today. The store does not record the instance's region."
                    : $"The vCore and instance storage limits are the most {row.ProductName} allows on scale-up, not the vCores and reserved storage this instance has today."));
            }
        }
        else
        {
            row = PlatformLimitReference.Find(e.Platform, e.MajorVersion, e.Edition, e.EngineEdition, e.ServiceObjective);
            if (row is null && e.Platform == PerfCastPlatform.AzureSqlDatabase
                && PlatformLimitReference.NonVcoreObjectiveKind(e.ServiceObjective) is { } objectiveKind)
            {
                // An objective read before the database now under that name was created may be a dropped database's (#10878).
                assumptions.Add(new("service_objective_not_vcore", objectiveKind == "elastic pool"
                    ? e.ObjectivePredatesDatabase
                        ? $"The service objective {e.ServiceObjective!.Trim()} is an elastic pool's and was read before the database now under that name was created, so it may be a dropped database's, and the reference table holds single database limits only, so no tier limit is stated."
                        : $"This database is in an elastic pool (service objective {e.ServiceObjective!.Trim()}), and the reference table holds single database limits only, so no tier limit is stated."
                    : $"The service objective {e.ServiceObjective!.Trim()} is a DTU objective, and the reference table holds vCore limits only, so no tier limit is stated."));
            }
            else if (row is null && e.Platform == PerfCastPlatform.AzureSqlDatabase && PlatformLimitReference.HasTier(e.Platform, e.Edition))
            {
                // The tier is known but its hardware is not: another hardware's caps are never borrowed. The tier row is found from the
                // server_properties objective only, so the sentence names that read: the files' own pairs may carry one (#10878).
                assumptions.Add(new("service_objective_not_in_reference", string.IsNullOrWhiteSpace(e.ServiceObjective)
                    ? $"The server properties name no service objective for this {e.Edition!.Trim()} database, so its hardware is not known and no tier limit is stated."
                    : $"The reference table has no row for the service objective {e.ServiceObjective.Trim()} in the {e.Edition!.Trim()} tier, so no tier limit is stated."));
            }
            else if (row is null)
            {
                assumptions.Add(new("edition_not_in_reference",
                    $"The reference table has no row for {Describe(e)}, so no edition or tier limit is stated."));
            }
            else if (row.Platform == PerfCastPlatform.AzureSqlDatabase)
            {
                assumptions.Add(new("azure_tier_scale_up", ScaleUpSentence(row, e.ServiceObjective!, vcoresOnly: row.ObjectiveSizeCap, objectiveOlder: e.ObjectiveOlderThanFiles, objectivePredates: e.ObjectivePredatesDatabase, scaledKnown: FilesNameAnotherObjective(e), sameDatabase: e.SameDatabaseGuidOnBothReads)));
                if (row.GenerallyAvailableCores is { } ga)
                {
                    assumptions.Add(new("dc_series_preview",
                        $"{row.ProductName} service objectives above {ga.ToString(Inv)} vCores are a preview offering, and up to {ga.ToString(Inv)} vCores are generally available, so the {N(row.MaxCores ?? 0)} vCore ceiling is the preview one."));
                }
            }
        }

        WorkerThreads(request, findings, assumptions);
        FileSizes(request.Files, e, e.Platform == PerfCastPlatform.SqlServer, request.ListEveryFile ? int.MaxValue : NearestFilesListed, findings, assumptions);
        var ownLimits = e.Platform == PerfCastPlatform.AzureSqlDatabase
            ? AzureDatabaseOwnLimits(request.Files, e, findings)
            : new HashSet<string>(StringComparer.Ordinal);
        static bool Checked(SqlLimitFinding f) => f.Kind == SqlLimitKind.DatabaseSize && !f.UseUnknown;
        var databaseSizeFindings = findings.Count(Checked);
        var rescaledSizes = DatabaseSizes(request, row, findings, assumptions, ownLimits);
        // No database was checked against the tier row (each carried its own pair, none is listed, the connected database's files
        // predate it and its finding claims no size, #10875, or its files name another objective whose cap it was judged against,
        // #10906), so the row's data size is not a limit anything here is held to, and the scale-up assumption names the vCore limit
        // only (#10597).
        var noneHeldToRowSize = row is { Platform: PerfCastPlatform.AzureSqlDatabase, ObjectiveSizeCap: false }
            && findings.Count(Checked) - rescaledSizes == databaseSizeFindings;
        if (noneHeldToRowSize || rescaledSizes > 0)
        {
            // With no database held to the row's data size the scale-up assumption names the vCore limit only. Whether it says the
            // database was scaled since comes from the objective the files name, not from which check judged the size (#10935).
            var at = assumptions.FindIndex(a => a.Key == "azure_tier_scale_up");
            if (at >= 0)
            {
                assumptions[at] = new("azure_tier_scale_up", ScaleUpSentence(row!, e.ServiceObjective!, vcoresOnly: row!.ObjectiveSizeCap || noneHeldToRowSize, objectiveOlder: e.ObjectiveOlderThanFiles, objectivePredates: e.ObjectivePredatesDatabase, scaledKnown: FilesNameAnotherObjective(e), sameDatabase: e.SameDatabaseGuidOnBothReads));
            }
        }
        EditionCores(request, row, findings, assumptions);
        EditionMemory(request, row, findings, assumptions);
        if (e.Platform == PerfCastPlatform.AzureSqlManagedInstance)
        {
            ManagedInstanceUserDatabases(request, row, findings, assumptions);
            ManagedInstanceStorage(request, row, findings, assumptions);
        }
        else
        {
            DatabasesPerInstance(request, findings, assumptions);
        }

        IdentityColumns(request.IdentityColumns, findings);

        return new(row, findings, assumptions);
    }

    /// <summary>
    /// True when an Azure SQL Database objective was read before files that all name one other objective (#10906, #10935), compared
    /// trimmed and case-insensitive as <see cref="SqlServerEditionInfo.SingleFileObjective"/> settles it.
    /// </summary>
    private static bool FilesNameAnotherObjective(SqlServerEditionInfo e) =>
        e.Platform == PerfCastPlatform.AzureSqlDatabase
        && e.ObjectiveOlderThanFiles
        && !string.IsNullOrWhiteSpace(e.FilesObjective)
        && !string.Equals(e.FilesObjective.Trim(), e.ServiceObjective?.Trim(), StringComparison.OrdinalIgnoreCase);

    /// <summary>
    /// #10991: what files that name another objective than the one read say when both reads carry the same database guid. It claims no
    /// order between the reads: each collection_time is its run's start, so a properties run that started first may have read after the
    /// files run, and a scale between the two reads gives the same pair whichever read came first.
    /// </summary>
    private const string SameGuidScaled = "so the two reads saw different objectives for one database, which was scaled between them";

    /// <summary>
    /// #10991: what an objective older than files that do not confirm it says when both reads carry the same database guid, with no order
    /// between the reads (<see cref="SameGuidScaled"/>).
    /// </summary>
    private const string SameGuidMayHaveScaled = "which the database's newest files do not confirm, so the two reads may have seen different objectives for one database";

    /// <summary>
    /// The <c>azure_tier_scale_up</c> sentence for an Azure SQL Database row (#10799). <paramref name="vcoresOnly"/> names the vCore limit
    /// alone (a row for the whole objective, or no database checked against the row's data size), else the vCore and data size limits.
    /// An objective whose vCores are the row's <see cref="PlatformLimitRow.MaxCores"/> already has the most the product allows, and a
    /// family row's limits are its largest objective's (<see cref="PlatformLimitReference"/>), so the limits are the objective's own.
    /// <paramref name="objectiveOlder"/> (<see cref="SqlServerEditionInfo.ObjectiveOlderThanFiles"/>) says the objective was read before
    /// its database's newest files were sized, so the database may have been scaled since (with the same database guid on both reads, the
    /// two reads may have seen different objectives for one database, #10991), and the sentence speaks of the objective the
    /// database had when it was read, never of what the database has today, at the top objective and below it (#10875).
    /// <paramref name="scaledKnown"/> says the files all name another objective than the one read (<see cref="FilesNameAnotherObjective"/>,
    /// #10906), whichever check judged the size: the files' objective's row, the database's own MaxSizeInBytes and objective pair, or no
    /// check where the reference table has no row for the files' objective (#10935). With
    /// <paramref name="sameDatabase"/> (<see cref="SqlServerEditionInfo.SameDatabaseGuidOnBothReads"/>, the same database guid on both
    /// reads) the sentence says the two reads saw different objectives for one database, which was scaled between them: it speaks of the
    /// database those reads describe, not the database under that name now, which another database may have taken after both reads, and
    /// claims no order between the reads, because each collection_time is its run's start and a run that started first may have read
    /// last (<see cref="SameGuidScaled"/>, #10991), and without it that it was scaled since, or the reads may describe different databases under that name (one dropped and created
    /// again under it, or one renamed into it), as that size finding does (#10928, #10935). An objective
    /// read before the database now under that name was created (<paramref name="objectivePredates"/>,
    /// <see cref="SqlServerEditionInfo.ObjectivePredatesDatabase"/>) may be a dropped database's, so it is never credited to the database
    /// and is spoken of in the past tense, older than the files or not (#10878). An objective below the row's most vCores, or one whose vCores its name does not give, keeps the hedge on its vCores. Its
    /// data size is the row's: every objective with less data than its hardware's largest has a row of its own, so an objective a family
    /// row matches allows that row's data size too.
    /// </summary>
    private static string ScaleUpSentence(PlatformLimitRow row, string serviceObjective, bool vcoresOnly, bool objectiveOlder, bool objectivePredates, bool scaledKnown, bool sameDatabase)
    {
        var scaledSince = !scaledKnown
            ? sameDatabase
                ? " The database's newest files do not confirm that read, so the two reads may have seen different objectives for one database."
                : " The database's files were sized after that read, so it may have been scaled since."
            : sameDatabase
                ? $" The database's newest files name another service objective, {SameGuidScaled}."
                : " The database's files were sized after that read and name another service objective, so it was scaled since, or the reads may describe different databases under that name.";
        var objective = serviceObjective.Trim();
        var product = row.ProductName;
        var dropped = $"The service objective {objective} was read before the database now under that name was created, so it may be a dropped database's.";
        if (row.MaxCores is { } maxCores && ObjectiveVcores(objective) == maxCores)
        {
            if (objectivePredates)
            {
                return vcoresOnly
                    ? $"{dropped} It had the {N(maxCores)} vCores that are the most {product} allows on scale-up, so the vCore limit was the vCores it had then."
                    : $"{dropped} It had the {N(maxCores)} vCores that are the most {product} allows on scale-up, so the vCore and data size limits were the limits it had then.";
            }

            if (objectiveOlder)
            {
                return vcoresOnly
                    ? $"The database had the service objective {objective} when it was read, with the {N(maxCores)} vCores that are the most {product} allows on scale-up, so the vCore limit was the vCores it had then.{scaledSince}"
                    : $"The database had the service objective {objective} when it was read, with the {N(maxCores)} vCores that are the most {product} allows on scale-up, so the vCore and data size limits were the limits it had then.{scaledSince}";
            }

            return vcoresOnly
                ? $"The service objective {objective} already has the {N(maxCores)} vCores that are the most {product} allows on scale-up, so the vCore limit is the vCores it has today."
                : $"The service objective {objective} already has the {N(maxCores)} vCores that are the most {product} allows on scale-up, so the vCore and data size limits are the limits it has today.";
        }

        if (objectivePredates)
        {
            return vcoresOnly
                ? $"The vCore limit is the most {product} allows on scale-up, not the vCores of the service objective {objective}. {dropped}"
                : $"The vCore limit is the most {product} allows on scale-up, not the vCores of the service objective {objective}, and the data size limit is the most it allows, which the service objective {objective} allowed too. {dropped}";
        }

        if (objectiveOlder)
        {
            return vcoresOnly
                ? $"The vCore limit is the most {product} allows on scale-up, not the vCores of the service objective {objective} the database had when it was read.{scaledSince}"
                : $"The vCore limit is the most {product} allows on scale-up, not the vCores of the service objective {objective} the database had when it was read, and the data size limit is the most it allows, which the service objective {objective} allowed too.{scaledSince}";
        }

        return vcoresOnly
            ? $"The vCore limit is the most {product} allows on scale-up, not the vCores the service objective {objective} has today."
            : $"The vCore limit is the most {product} allows on scale-up, not the vCores the service objective {objective} has today, and the data size limit is the most it allows, which the service objective {objective} allows too.";
    }

    /// <summary>
    /// The vCores an Azure SQL Database service objective's name gives, the number after its last underscore (GP_Gen5_128 is 128,
    /// GP_S_Gen5_80 is 80, BC_DC_40 is 40), or null when the name does not end in one.
    /// </summary>
    private static int? ObjectiveVcores(string objective)
    {
        var tail = objective[(objective.LastIndexOf('_') + 1)..];
        return tail.Length > 0 && tail.All(char.IsAsciiDigit) && int.TryParse(tail, NumberStyles.None, Inv, out var vcores) ? vcores : null;
    }

    private static void WorkerThreads(SqlLimitsRequest r, List<SqlLimitFinding> findings, List<SqlLimitAssumption> assumptions)
    {
        // A sample with no max_workers_count above zero has nothing to compare with.
        var samples = r.WorkerSamples.Where(s => s.MaxWorkers > 0).ToList();
        if (samples.Count == 0)
        {
            assumptions.Add(new("worker_threads_not_collected",
                "No worker thread sample with a max worker threads count above 0 was collected in the window, so worker threads are not checked."));
            return;
        }

        var applied = r.QueriesCheckPassed ? r.QueriesMultiplier : 1d;

        // Each sample's workers are judged against that sample's own max_workers_count, so a peak from before a resize is never
        // compared with the max after it. total_current_workers_count holds idle pooled workers and the workers of system tasks,
        // which max_workers_count leaves out (#8778), so a count at the max today is not pressure on its own. At a multiplier of 1 or
        // under, a sample reaches the max only when it is at the max today, and it crosses only when a task waited for a worker in it
        // (total_work_queue_count above zero). One whose queue was not collected never crosses there and is not stated as a sample with
        // no task waiting either. At a multiplier above 1 no sample observes the projected load, and every count carries the same idle
        // and system workers, so every sample whose projection reaches the max crosses, labeled untested. A busier sample never reads
        // as having more headroom than a quieter one.
        // A projected count is the exact decimal product of the whole count and the multiplier as given (a double's 15 significant
        // digits), never a rounded double: 640 x 1.0999999999 is 703.999999936, under a 704 max, and 640 x 1.1 is 704, which meets it.
        var appliedExact = (decimal)applied;
        decimal Projected(int workers) => workers * appliedExact;
        bool Reaches(WorkerThreadSample s) => Projected(s.CurrentWorkers) >= s.MaxWorkers;
        static bool AtMaxToday(WorkerThreadSample s) => s.CurrentWorkers >= s.MaxWorkers;
        static bool Waited(WorkerThreadSample s) => AtMaxToday(s) && s.WorkQueueCount > 0;
        bool Crosses(WorkerThreadSample s) => Reaches(s) && (applied > 1d || s.WorkQueueCount > 0);
        static double Ratio(WorkerThreadSample s) => s.CurrentWorkers / (double)s.MaxWorkers;
        var crossing = samples.Where(Crosses).ToList();
        var crossed = crossing.Count > 0;
        var top = samples.OrderByDescending(Ratio).ThenByDescending(s => s.SampleTimeUtc).First();
        var pick = crossed ? crossing.OrderByDescending(Ratio).ThenByDescending(s => s.SampleTimeUtc).First() : top;
        var peak = pick.CurrentWorkers;
        var max = pick.MaxWorkers;

        // A task that waits for a worker while the workers are below the max is waiting for a new worker to be created, not for the max
        // worker threads limit, so its queue never makes a crossing. Such a sample is named here unless its projection crosses.
        var lagging = samples.Count(s => s.WorkQueueCount > 0 && !AtMaxToday(s) && !Reaches(s));
        if (lagging > 0)
        {
            assumptions.Add(new("worker_threads_queue_below_max", lagging == 1
                ? "1 sample had a task waiting for a worker while the workers were below the max worker threads. That task waited for a new worker to be created, not for the max worker threads limit, so no crossing is claimed for it."
                : $"{lagging.ToString("N0", Inv)} samples had a task waiting for a worker while the workers were below the max worker threads. Those tasks waited for a new worker to be created, not for the max worker threads limit, so no crossing is claimed for them."));
        }
        // The highest sample in which a task waited for a worker at the max today, when one did.
        var waitedToday = samples.Where(Waited).OrderByDescending(Ratio).ThenByDescending(s => s.SampleTimeUtc).FirstOrDefault();
        if (!crossed && applied <= 1d)
        {
            // Only at a multiplier of 1 or under is a sample held back for want of a queue, and there a sample that reaches the max is
            // at the max today. Above 1 every sample that reaches the max has crossed, so none of the assumptions below can be stated.
            // At 1 every sample at the max today reaches it. Under 1 one can fall below the max, and the sentences then speak of the
            // samples that still reach it at the multiplier, so one that fell below is never stated as a sample with no task waiting.
            var held = samples.Where(s => AtMaxToday(s) && Reaches(s)).ToList();
            var unmeasured = held.Count(s => s.WorkQueueCount is null);
            var fellBelow = samples.Any(s => AtMaxToday(s) && !Reaches(s));
            var scope = fellBelow ? $"that still reach the max worker threads at {Multiplier(applied)} queries" : "at the max worker threads today";
            var scopeOne = fellBelow ? $"that still reaches the max worker threads at {Multiplier(applied)} queries" : "at the max worker threads today";
            if (held.Count > unmeasured)
            {
                assumptions.Add(new("worker_threads_no_queue", unmeasured == 0
                    ? $"No sample {scopeOne} had a task waiting for a worker, so no crossing is claimed. The worker count includes idle pooled workers and the workers of system tasks, which the max leaves out."
                    : $"No sample {scopeOne} with a collected work queue had a task waiting for a worker, so no crossing is claimed. The worker count includes idle pooled workers and the workers of system tasks, which the max leaves out."));
            }

            if (unmeasured > 0)
            {
                assumptions.Add(new("worker_threads_queue_not_collected", unmeasured == 1
                    ? $"The work queue was not collected for the 1 sample {scopeOne}, so whether a task waited for a worker in it is not known, and no crossing is claimed for it."
                    : $"The work queue was not collected for the {unmeasured.ToString("N0", Inv)} samples {scope}, so whether a task waited for a worker in them is not known, and no crossing is claimed for them."));
            }

            // Uncrossed, so every sample in which a task waited at the max today falls below the max at this multiplier (never at 1).
            var waitedBelow = samples.Count(Waited);
            if (waitedToday is { } w)
            {
                assumptions.Add(new("worker_threads_queue_scaled_below_max", waitedBelow == 1
                    ? $"1 sample, {N(w.CurrentWorkers)} of {N(w.MaxWorkers)}, had a task waiting for a worker at the max worker threads today. At {Multiplier(applied)} queries its workers fall below the max, so no crossing is claimed for it."
                    : $"{waitedBelow.ToString("N0", Inv)} samples had a task waiting for a worker at the max worker threads today, the highest {N(w.CurrentWorkers)} of {N(w.MaxWorkers)}. At {Multiplier(applied)} queries their workers fall below the max, so no crossing is claimed for them."));
            }
        }

        // A crossing whose sample had no task waiting at the max today rests on the projected count alone, unless a task waited for a
        // worker at the max today in another sample: that sample crosses on its own wait, and the sentence names it.
        var otherWaited = crossed && !Waited(pick) ? waitedToday : null;
        if (crossed && !Waited(pick) && otherWaited is null)
        {
            assumptions.Add(new("worker_threads_projected_count",
                "A projected crossing scales a worker count that includes idle pooled workers and the workers of system tasks, which the max leaves out, so it can come earlier than the real one. That errs toward less headroom, never more."));
        }

        if (!r.QueriesCheckPassed && r.QueriesMultiplier != 1d)
        {
            assumptions.Add(new("worker_threads_multiplier_not_applied",
                "The queries multiplier is not applied to worker threads, because this server fails the queries check."));
        }

        assumptions.Add(new("worker_threads_untested",
            "Worker threads scale with the queries multiplier along a straight line. No lab window has scored that yet, so the worker thread limit is labeled untested."));

        // The projected count is the exact product, so a count that meets the max carries the max (45 x 1.4 is 63, never
        // 62.99999999999999). The shown count is the whole count at or above it, held under the max when the projection does not reach
        // it, so an uncrossed 511.5 of 512 reads 511 and 703.999999936 of 704 reads 703, never the max.
        var used = (double)Projected(peak);
        var shown = Reaches(pick) ? CeilingOf(used) : Math.Min(CeilingOf(used), max - 1);
        string sentence;
        if (crossing.Count == 0)
        {
            sentence = applied == 1d
                ? $"Worker threads peaked at {N(peak)} of the {N(max)} max worker threads (untested)."
                : $"At {Multiplier(applied)} queries, the peak of {N(peak)} worker threads becomes {N(shown)} of the {N(max)} max worker threads (untested).";
        }
        else
        {
            // The crossing sample is the highest that crosses. At a multiplier of 1 or under it had a task waiting at the max today, and
            // it need not be the window's highest. Above 1 it is the window's highest, and its sentence says whether a task waited in it.
            // When none did and a task waited at the max today in a lower sample, a second sentence names that sample.
            var at = $"At {Multiplier(applied)} queries, the {N(peak)} worker threads of a sample";
            var to = $"{N(shown)} of the {N(max)} max worker threads (untested).";
            sentence = applied == 1d
                ? $"Worker threads reached {N(peak)} of the {N(max)} max worker threads in a sample with a task waiting for a worker (untested)."
                : Waited(pick)
                    ? $"{at} with a task waiting for a worker become {to}"
                    : !AtMaxToday(pick)
                        ? $"{at} below the max worker threads today project to {to}"
                        : pick.WorkQueueCount is null
                            ? $"{at} at the max worker threads today with no collected work queue project to {to}"
                            : $"{at} at the max worker threads today with no task waiting for a worker project to {to}";
            if (Ratio(top) > Ratio(pick))
            {
                sentence += top.WorkQueueCount is null
                    ? $" The highest sample in the window, {N(top.CurrentWorkers)} of {N(top.MaxWorkers)}, has no collected work queue."
                    : $" The highest sample in the window, {N(top.CurrentWorkers)} of {N(top.MaxWorkers)}, had no task waiting for a worker.";
            }

            if (otherWaited is { } o)
            {
                sentence += $" A sample at the max worker threads today, {N(o.CurrentWorkers)} of {N(o.MaxWorkers)}, had a task waiting for a worker.";
            }
        }
        findings.Add(new(
            SqlLimitKind.WorkerThreads,
            "worker threads",
            used,
            new("worker threads", max, "threads", "max_workers_count"),
            crossed,
            Untested: true,
            sentence,
            null,
            null,
            null) { UsedShown = applied == 1d ? peak : shown });
    }

    /// <summary>#10651: true for the database an Azure SQL Database's service objective describes when it was created after its newest file
    /// rows were collected, so those files may be a dropped database's of the same name, or when a server properties row of it with a later collection time
    /// carries another database guid than those files (<see cref="SqlServerEditionInfo.FilesOfAnotherDatabase"/>, #10991), so they may
    /// be another database's.</summary>
    private static bool PredatesDatabase(SqlServerEditionInfo edition, string database) =>
        edition.Platform == PerfCastPlatform.AzureSqlDatabase && (edition.FilesPredateDatabase || edition.FilesOfAnotherDatabase)
        && string.Equals(edition.DatabaseName, database, StringComparison.Ordinal);

    /// <summary>#10991: why files <see cref="SqlServerEditionInfo.FilesOfAnotherDatabase"/> marks may be another database's. It claims no
    /// read order (#11008): the flag compares collection times, each its run's start.</summary>
    private const string OtherGuidFiles = "carry another database guid than a server properties row of that name with a later collection time, so they may be another database's";

    /// <summary>#10991: <see cref="OtherGuidFiles"/> for one file.</summary>
    private const string OtherGuidFile = "carries another database guid than a server properties row of that name with a later collection time, so it may be another database's";

    /// <summary>#11008: the basis of a file's limit withheld with its size (<see cref="SqlLimitFinding.LimitUnknown"/>).</summary>
    internal const string WithheldFileLimitBasis = "not known, because the file may be another database's";

    private static void FileSizes(
        IReadOnlyList<DatabaseFileSize> files, SqlServerEditionInfo edition, bool boxed, int nearestListed, List<SqlLimitFinding> findings,
        List<SqlLimitAssumption> assumptions)
    {
        var dataCap = PlatformLimitReference.EngineCap("data file size")!;
        var logCap = PlatformLimitReference.EngineCap("log file size")!;
        if (files.Count == 0)
        {
            assumptions.Add(new("files_not_collected",
                $"No database file sizes were collected in the last {FileSizeDaysBack.ToString(Inv)} days, so no file size or database size is checked."));
            return;
        }

        var ranked = new List<(SqlLimitFinding Finding, double Ratio, bool Unmeasured)>();
        var usedUnknown = 0;
        var containers = 0;
        var noFileCap = 0;

        // #10651: a file of the database an Azure SQL Database's service objective describes, collected before the database now under
        // that name was created, may be a dropped database's, so it claims no size and no verdict and ranks with the unmeasured files. Its
        // limit is withheld too (#11008): a file's limit is its own size or max size, or a cap only its use is judged against, so it says
        // nothing about the database now under that name.
        (SqlLimitFinding, double, bool) Ranked(SqlLimitFinding finding, double ratio, DatabaseFileSize f, string kind) =>
            PredatesDatabase(edition, f.DatabaseName)
                ? (finding with
                {
                    Used = 0d,
                    Limit = finding.Limit with { Value = 0d, Basis = WithheldFileLimitBasis },
                    LimitUnknown = true,
                    Crossed = false,
                    Sentence = edition.FilesOfAnotherDatabase
                        ? $"The {kind} file {f.FileName} in {f.DatabaseName} {OtherGuidFile}, and its size is not known."
                        : $"The {kind} file {f.FileName} in {f.DatabaseName} was collected before the database now under that name was created, so its size is not known.",
                    UseUnknown = true,
                }, -1d, true)
                : (finding, ratio, false);
        foreach (var f in files)
        {
            if (f.IsFilestream)
            {
                // A FILESTREAM or memory-optimized data container (type_desc FILESTREAM) reads a growth of 0 and no used space, and the
                // data file cap is not its limit: its size is bounded by its volume. It is left out, as the database size check leaves it out.
                containers++;
                continue;
            }

            var kind = f.IsLog ? "log" : "data";
            var subject = $"{f.DatabaseName} {f.FileName}";
            if (f is { GrowthDisabled: true } or { MaxSizeMb: 0d })
            {
                // max_size 0 and a growth increment of 0 (FILEGROWTH = 0, whatever the max size) both mean the file cannot autogrow: its
                // cap is its current size, and how near it is the space used inside it. With no used space collected (a database the probe
                // could not enter) its use and verdict are unknown: UseUnknown, no crossing, and it ranks after every measured file. The
                // file is still listed, beside every crossed file, so it never takes one of the nearest slots.
                if (f.UsedSizeMb is not { } used)
                {
                    // A file collected before the database now under its name was created (#10651) says only that, through Ranked, and is
                    // not counted as a file whose used space was not collected.
                    var unmeasured = new SqlLimitFinding(
                        SqlLimitKind.FileSize,
                        subject,
                        0d,
                        new($"{kind} file size", f.SizeMb, "MB", "the file's current size, because its growth is disabled"),
                        Crossed: false,
                        Untested: false,
                        $"The {kind} file {f.FileName} in {f.DatabaseName} cannot grow past {Mb(f.SizeMb)}, because its growth is disabled. Its used space was not collected, so how near it is to that size is not known.",
                        null,
                        null,
                        null) { UseUnknown = true };
                    if (PredatesDatabase(edition, f.DatabaseName))
                    {
                        ranked.Add(Ranked(unmeasured, -1d, f, kind));
                    }
                    else
                    {
                        usedUnknown++;
                        ranked.Add((unmeasured, -1d, true));
                    }

                    continue;
                }

                var (usedText, sizeText) = MbShown(used, f.SizeMb);
                ranked.Add(Ranked(new(
                    SqlLimitKind.FileSize,
                    subject,
                    used,
                    new($"{kind} file size", f.SizeMb, "MB", "the file's current size, because its growth is disabled"),
                    Crossed: used >= f.SizeMb,
                    Untested: false,
                    $"The {kind} file {f.FileName} in {f.DatabaseName} has {usedText} used of {sizeText} and cannot grow past {sizeText}, because its growth is disabled.",
                    null,
                    null,
                    null), f.SizeMb > 0d ? used / f.SizeMb : 1d, f, kind));
                continue;
            }

            var engine = f.IsLog ? logCap : dataCap;
            var ownMax = f.MaxSizeMb is > 0 ? f.MaxSizeMb.Value : (double?)null;
            if (!boxed && ownMax is null)
            {
                // The engine's file caps are boxed SQL Server's. An Azure SQL Database or managed instance file with no max size of its own
                // has no file cap stated here, and its database's size limit still applies. A file collected before the database now under
                // its name was created (#10651) is not counted: its database's size finding claims no size from it, so no limit is said to
                // apply to it.
                if (!PredatesDatabase(edition, f.DatabaseName))
                {
                    noFileCap++;
                }

                continue;
            }

            var useOwn = ownMax is not null && (!boxed || ownMax.Value < engine.Value);
            var cap = useOwn ? ownMax!.Value : engine.Value;
            var (sizeShown, capShown) = MbShown(f.SizeMb, cap);
            var basis = useOwn
                ? $"the file's max size of {capShown}"
                : $"the engine's {Tb(engine.Value)} {kind} file cap";
            ranked.Add(Ranked(new(
                SqlLimitKind.FileSize,
                subject,
                f.SizeMb,
                new($"{kind} file size", cap, "MB", basis),
                f.SizeMb >= cap,
                Untested: false,
                $"The {kind} file {f.FileName} in {f.DatabaseName} is {sizeShown} of {basis}.",
                useOwn ? null : engine.SourceUrl,
                useOwn ? null : engine.CheckedOn,
                null), f.SizeMb / cap, f, kind));
        }

        // Crossed first, then measured files nearest their cap, then the unmeasured files, which every listing keeps.
        var ordered = ranked.OrderByDescending(x => x.Finding.Crossed).ThenBy(x => x.Unmeasured).ThenByDescending(x => x.Ratio).ToList();
        var listed = ordered.Where(x => x.Finding.Crossed)
            .Concat(ordered.Where(x => !x.Finding.Crossed && !x.Unmeasured).Take(nearestListed))
            .Concat(ordered.Where(x => x.Unmeasured))
            .Select(x => x.Finding)
            .ToList();
        findings.AddRange(listed);
        var rest = ordered.Count - listed.Count;
        if (rest > 0)
        {
            assumptions.Add(new("files_not_listed",
                $"{rest.ToString("N0", Inv)} more files are further from their caps and are not listed."));
        }

        if (usedUnknown > 0)
        {
            // "Ranked", not "listed" (#10651): a caller that caps the files it shows (get_headroom_projection lists at most 10) cuts these
            // first, because they rank after every measured file, and that caller's own note counts the cut.
            assumptions.Add(new("file_used_not_collected", usedUnknown == 1
                ? "The used space of 1 file whose growth is disabled was not collected, so its use and whether it reached its size are not known, and it is ranked after the measured files."
                : $"The used space of {usedUnknown.ToString("N0", Inv)} files whose growth is disabled was not collected, so their use and whether they reached their size are not known, and they are ranked after the measured files."));
        }

        if (noFileCap > 0)
        {
            assumptions.Add(new("file_cap_not_applicable", noFileCap == 1
                ? "1 file has no max size of its own, and the engine's file size caps are SQL Server's, not this platform's, so no file size limit is checked for it. Its database's size limit still applies."
                : $"{noFileCap.ToString("N0", Inv)} files have no max size of their own, and the engine's file size caps are SQL Server's, not this platform's, so no file size limit is checked for them. Their databases' size limit still applies."));
        }

        if (containers > 0)
        {
            assumptions.Add(new("file_filestream_not_checked", containers == 1
                ? "1 FILESTREAM container is not checked against a file size limit, because its size is limited by its volume, not by a file size cap."
                : $"{containers.ToString("N0", Inv)} FILESTREAM containers are not checked against a file size limit, because their size is limited by their volume, not by a file size cap."));
        }
    }

    /// <summary>
    /// Checks each Azure SQL Database whose own service objective and max size were read in the same collection run as its files (#10597)
    /// against the LOWER of its <c>MaxSizeInBytes</c> and its objective's row, and names which one bound it. Returns the databases it
    /// checked. A database any of whose file rows lacks either value, or whose rows disagree, has an unknown limit: it is not returned,
    /// so it keeps the single-database check and the other-databases assumption, never a pass. A max size at or under zero is not a limit.
    /// The reader hands the engine only the newest run's rows per database, so an objective from another run is never paired with these files.
    /// Files collected before the database now under their name was created (<see cref="PredatesDatabase"/>, #10651) may be a dropped
    /// database's, and so may the pair on them, so that database is not checked here: the single-database check claims no size from them.
    /// </summary>
    private static HashSet<string> AzureDatabaseOwnLimits(
        IReadOnlyList<DatabaseFileSize> files, SqlServerEditionInfo edition, List<SqlLimitFinding> findings)
    {
        var handled = new HashSet<string>(StringComparer.Ordinal);
        foreach (var db in files.GroupBy(f => f.DatabaseName, StringComparer.Ordinal))
        {
            if (PredatesDatabase(edition, db.Key))
            {
                continue;
            }

            var rows = db.ToList();
            var maxes = rows.Select(f => f.MaxSizeBytes).Distinct().ToList();
            if (SqlServerEditionInfo.SingleFileObjective(rows.Select(f => f.ServiceObjective)) is not { } objective
                || maxes is not [{ } maxBytes and > 0])
            {
                continue;
            }

            var data = rows.Where(f => !f.IsLog && !f.IsFilestream).ToList();
            if (data.Count == 0)
            {
                continue;
            }

            handled.Add(db.Key);
            var size = Settled(data.Sum(f => f.SizeMb));
            var maxMb = maxBytes / 1048576d;
            var objectiveRow = PlatformLimitReference.FindObjectiveRow(objective);
            var objectiveBinds = objectiveRow?.MaxDatabaseSizeMb is { } objectiveMb && objectiveMb < maxMb;
            var cap = objectiveBinds ? objectiveRow!.MaxDatabaseSizeMb!.Value : maxMb;
            var (sizeShown, capShown) = MbShown(size, cap);
            var basis = objectiveBinds
                ? $"the largest database the service objective {objective} allows"
                : $"the database's own MaxSizeInBytes of {capShown}";
            findings.Add(new(
                SqlLimitKind.DatabaseSize,
                db.Key,
                size,
                new("database size", cap, "MB", basis),
                size >= cap,
                Untested: false,
                objectiveBinds
                    ? $"The data files of {db.Key} total {sizeShown} of the {capShown} the service objective {objective} allows, which is lower than its MaxSizeInBytes."
                    : $"The data files of {db.Key} total {sizeShown} of its MaxSizeInBytes of {capShown}"
                        + (objectiveRow?.MaxDatabaseSizeMb is not { } objectiveAllows
                            ? "."
                            : objectiveAllows == maxMb
                                ? $", the same as the service objective {objective} allows."
                                : $", which is lower than the service objective {objective} allows."),
                objectiveBinds ? objectiveRow!.SourceUrl : null,
                objectiveBinds ? objectiveRow!.CheckedOn : null,
                null));
        }

        return handled;
    }

    /// <summary>
    /// The database size findings against the tier row. Returns how many databases were judged against the cap of the objective their
    /// files name instead of the row's (#10906), so the caller does not count them as held to the row's data size.
    /// </summary>
    private static int DatabaseSizes(
        SqlLimitsRequest r, PlatformLimitRow? row, List<SqlLimitFinding> findings, List<SqlLimitAssumption> assumptions, HashSet<string> ownLimits)
    {
        if (r.Files.Count == 0)
        {
            return 0;
        }

        // A DTU or elastic pool database has no tier row, and its siblings still go unchecked, so they are named before the row guard.
        if (r.Edition.Platform == PerfCastPlatform.AzureSqlDatabase)
        {
            var own = r.Edition.DatabaseName;
            var others = r.Files.Where(f => !f.IsLog && !f.IsFilestream && !ownLimits.Contains(f.DatabaseName))
                .Select(f => f.DatabaseName).Distinct(StringComparer.Ordinal)
                .Where(d => !string.Equals(d, own, StringComparison.Ordinal)).ToList();
            if (others.Count > 0)
            {
                // With no tier row (a DTU or elastic pool objective, or one the table has no row for) the connected database is not
                // checked against a tier either, unless its own pair checked it (#10799). With no service objective in server_properties
                // (null or blank) no objective is named, in the leading clause either (#10875), and the clause speaks of the server
                // properties, not the store: the files' own pairs may still carry an objective (#10878).
                var objectiveText = r.Edition.ServiceObjective?.Trim();
                var noObjective = string.IsNullOrEmpty(objectiveText);
                var ownUnchecked = own is not null && row is null && !ownLimits.Contains(own);
                var leading = own is null
                    ? noObjective
                        ? "The server properties record no service objective and not which database one describes"
                        : $"The server properties do not record which database the service objective {objectiveText} describes"
                    : noObjective
                        ? $"The server properties name no service objective for {own}, and one would describe {own} only"
                        : r.Edition.ObjectivePredatesDatabase
                            ? $"The service objective {objectiveText} was read for {own} only, before the database now under that name was created (it may be a dropped database's)"
                            : $"The service objective {objectiveText} describes {own} only";
                var ownClause = noObjective
                    ? $"none is checked for {own} either"
                    : $"with no tier limit stated for {objectiveText}, none is checked for {own} either";
                assumptions.Add(new("database_size_other_databases", ownUnchecked
                    ? $"{leading}, so no database size is checked against the tier for {Names(others)}, and {ownClause}."
                    : $"{leading}, so no database size is checked against the tier for {Names(others)}."));
            }

            // With no tier size cap the predating files' own pair is skipped (AzureDatabaseOwnLimits) and the loop below never runs, so
            // the connected database's size would go unmentioned without this note, siblings or not (#10875). A tier row's loop gives the
            // same database its own note and a size-not-known finding.
            if (own is not null && row?.MaxDatabaseSizeMb is null && PredatesDatabase(r.Edition, own)
                && r.Files.Any(f => !f.IsLog && !f.IsFilestream && string.Equals(f.DatabaseName, own, StringComparison.Ordinal)))
            {
                assumptions.Add(new("database_size_objective_unverified", r.Edition.FilesOfAnotherDatabase
                    ? $"The data files of {own} {OtherGuidFiles}, and its size is not known."
                    : $"The data files of {own} were collected before the database now under that name was created, so they may be a dropped database's, and its size is not known."));
            }
        }

        if (row is null || row.MaxDatabaseSizeMb is not { } cap)
        {
            return 0;
        }

        // A database size cap counts data files only. FILESTREAM containers are left out: the edition pages state Express's cap without
        // FILESTREAM data, and Azure SQL Database has no FILESTREAM.
        var databases = r.Files.Where(f => !f.IsLog && !f.IsFilestream && !ownLimits.Contains(f.DatabaseName)).GroupBy(f => f.DatabaseName, StringComparer.Ordinal).ToList();
        if (row.Platform == PerfCastPlatform.AzureSqlDatabase)
        {
            // An Azure SQL Database files snapshot holds every database on the logical server (the files collector runs in each one),
            // and each has its own service objective. The tier row describes only the database server_properties is read in, so only
            // that database is checked against it. The others are named in database_size_other_databases above.
            var own = r.Edition.DatabaseName;
            databases = databases.Where(d => string.Equals(d.Key, own, StringComparison.Ordinal)).ToList();
        }

        // An Azure row's size cap is the most its hardware allows on scale-up, unless the row is for the matched objectives themselves.
        var objective = r.Edition.ServiceObjective?.Trim();
        var azure = row.Platform == PerfCastPlatform.AzureSqlDatabase;
        var product = row.ProductName;
        var objectiveCap = row.ObjectiveSizeCap;
        // An objective read before the database now under that name was created may be a dropped database's (#10878), so a cap that is
        // the objective's own is named as that objective's, never as the database's, and is not a verdict (unverified below).
        var droppedObjective = azure && r.Edition.ObjectivePredatesDatabase;
        var basis = !azure
            ? $"the largest database {product} allows"
            : objectiveCap
                ? droppedObjective
                    ? $"the largest database the service objective {objective} allows, which may be a dropped database's"
                    : $"the largest database the service objective {objective} allows"
                : $"the most {product} allows on scale-up";
        string Phrase(string db, double size)
        {
            var (sizeShown, capShown) = MbShown(size, cap);
            return !azure
                ? $"The data files of {db} total {sizeShown} of the {capShown} {product} allows."
                : objectiveCap
                    ? droppedObjective
                        ? $"The data files of {db} total {sizeShown}, and {capShown} is what the service objective {objective} allows, which was read before the database now under that name was created, so it may be a dropped database's."
                        : $"The data files of {db} total {sizeShown} of the {capShown} the service objective {objective} allows."
                    : $"The data files of {db} total {sizeShown}, and {capShown} is the most this tier, {product}, allows on scale-up.";
        }

        // The cap a size note names is the one the finding holds: the objective's own, or the family row's on scale-up (#10878).
        var capHeld = objectiveCap
            ? $"the size cap of {(droppedObjective ? "the" : "its")} service objective {objective ?? "unknown"}"
            : $"the size cap that is the most {product} allows on scale-up";

        // #10906: an objective read before these files that they do not confirm (ObjectiveOlderThanFiles) is not the size cap when the files
        // all name one other objective: the database was scaled after the read, or the reads may describe different databases under that
        // name (#10928), and the files were sized under theirs either way, so the size is judged against that objective's row, a verdict at
        // every size. A scale-down lowers the cap, a scale-up raises it. A dropped database's
        // objective (#10878) keeps its own rule below.
        var filesObjective = r.Edition.FilesObjective;
        var filesRow = azure && !droppedObjective && r.Edition.ObjectiveOlderThanFiles
            ? PlatformLimitReference.FindAzureDatabaseObjective(filesObjective)
            : null;
        var rescaled = 0;
        foreach (var db in databases)
        {
            var size = Settled(db.Sum(f => f.SizeMb));
            // Files collected before the database now under this name was created may be a dropped database's (#10651), so they say
            // nothing about the database's size: at any total the finding claims no size and no verdict (UseUnknown).
            if (azure && PredatesDatabase(r.Edition, db.Key))
            {
                assumptions.Add(new("database_size_objective_unverified", r.Edition.FilesOfAnotherDatabase
                    ? $"The data files of {db.Key} {OtherGuidFiles}, and no size of the database and no crossing of {capHeld} is claimed."
                    : $"The data files of {db.Key} were collected before the database now under that name was created, so they may be a dropped database's, and no size of the database and no crossing of {capHeld} is claimed."));
                findings.Add(new(
                    SqlLimitKind.DatabaseSize,
                    db.Key,
                    0d,
                    new("database size", cap, "MB", basis),
                    Crossed: false,
                    Untested: false,
                    r.Edition.FilesOfAnotherDatabase
                        ? $"The data files of {db.Key} {OtherGuidFiles}, and its size is not known."
                        : $"The data files of {db.Key} were collected before the database now under that name was created, so its size is not known.",
                    row.SourceUrl,
                    row.CheckedOn,
                    null) { UseUnknown = true });
                continue;
            }

            if (filesRow is { MaxDatabaseSizeMb: { } filesCap })
            {
                rescaled++;
                var (filesSizeShown, filesCapShown) = MbShown(size, filesCap);
                // #10935: only the same database guid on both reads says the database is the one the objective was read for. Without it,
                // another database under that name with another objective (one dropped and created again under it, one renamed into it,
                // a copy or a restore under it) reads the same as a scaled one. With it, the scale is said of the database those reads
                // describe (another database may have taken the name after both reads), and in no order (#10991): each collection_time
                // is its run's start, so a run that started first may have read last.
                var read = r.Edition.SameDatabaseGuidOnBothReads
                    ? $"the server properties read the service objective {objective ?? "unknown"}, {SameGuidScaled}"
                    : $"the service objective {objective ?? "unknown"} was read before they were sized, so the database was scaled since, or the reads may describe different databases under that name";
                findings.Add(new(
                    SqlLimitKind.DatabaseSize,
                    db.Key,
                    size,
                    new("database size", filesCap, "MB", filesRow.ObjectiveSizeCap
                        ? $"the largest database the service objective {filesObjective} its files name allows"
                        : $"the most {filesRow.ProductName} allows on scale-up, for the service objective {filesObjective} its files name"),
                    size >= filesCap,
                    Untested: false,
                    filesRow.ObjectiveSizeCap
                        ? $"The data files of {db.Key} total {filesSizeShown} of the {filesCapShown} the service objective {filesObjective} allows, the objective the files name: {read}."
                        : $"The data files of {db.Key} total {filesSizeShown}, and {filesCapShown} is the most {filesRow.ProductName} allows on scale-up, for the service objective {filesObjective} the files name: {read}.",
                    filesRow.SourceUrl,
                    filesRow.CheckedOn,
                    null));
                continue;
            }

            // ObjectiveOlderThanFiles with no objective of the files' own to judge by (no objective on some row, different objectives on
            // different rows, or one the reference table has no row for): the objective read may not be the one the files were sized
            // under, a scale-up in between raising the cap and a scale-down lowering it, so the size is kept and gives no verdict at any
            // size (#10895, #10906). Azure refuses a downgrade unless the database's used space is smaller than the target's max size (Scale
            // single database resources), which bounds the size at the moment of a scale-down only, not growth after it. One read before
            // the database now under that name was created may be a dropped database's (#10878), so its cap is unverified at every size too.
            var unverified = azure && (droppedObjective || r.Edition.ObjectiveOlderThanFiles);
            if (unverified)
            {
                assumptions.Add(new("database_size_objective_unverified", droppedObjective
                    ? $"The data files of {db.Key} were sized after the service objective {objective ?? "unknown"} was read, which was before the database now under that name was created, so the objective may be a dropped database's, and the size is not checked against {capHeld}."
                    : filesObjective is not null
                        // #11008: with the same guid on both reads, in no order, as the files-row arm above says it (#10991).
                        ? r.Edition.SameDatabaseGuidOnBothReads
                            ? $"The data files of {db.Key} name the service objective {filesObjective}, which the reference table has no size cap for: the server properties read the service objective {objective ?? "unknown"}, {SameGuidScaled}, and the size is not checked against {capHeld}."
                            : $"The data files of {db.Key} name the service objective {filesObjective}, which the reference table has no size cap for, and were sized after the service objective {objective ?? "unknown"} was read, so the size is not checked against {capHeld}."
                        : r.Edition.SameDatabaseGuidOnBothReads
                            ? $"The data files of {db.Key} name no one service objective: the server properties read the service objective {objective ?? "unknown"}, {SameGuidMayHaveScaled}, and the size is not checked against {(objectiveCap ? "its size cap" : capHeld)}."
                            : $"The data files of {db.Key} were sized after the service objective {objective ?? "unknown"} was read, so the database may have been scaled since, and the size is not checked against {(objectiveCap ? "its size cap" : capHeld)}."));
            }

            findings.Add(new(
                SqlLimitKind.DatabaseSize,
                db.Key,
                size,
                new("database size", cap, "MB", basis),
                size >= cap && !unverified,
                Untested: false,
                Phrase(db.Key, size),
                row.SourceUrl,
                row.CheckedOn,
                null) { Unverified = unverified });
        }

        return rescaled;
    }

    private static void EditionCores(
        SqlLimitsRequest r, PlatformLimitRow? row, List<SqlLimitFinding> findings, List<SqlLimitAssumption> assumptions)
    {
        if (row is null)
        {
            return;
        }

        if (row.MaxCores is not { } coreCap)
        {
            assumptions.Add(new("edition_cores_os_maximum",
                $"{row.ProductName} can use the operating system maximum of cores, so no edition core limit applies."));
            return;
        }

        var product = row.ProductName;
        var who = row.Platform == PerfCastPlatform.SqlServer ? "this edition" : "this tier";
        // A need that stays at today's below 1x (the CPU slice's drop is not known, #10796) is labeled at today's queries.
        var at = r.QueriesMultiplier == 1d || r.CoresNeededAtTodaysQueries ? "At today's queries" : $"At {Multiplier(r.QueriesMultiplier)} queries";
        if (row.Platform != PerfCastPlatform.SqlServer)
        {
            // An Azure tier's cap and the need are both in vCores.
            if (r.CoresNeeded is { } vcores)
            {
                var neededVcores = CeilingOf(vcores);
                var objective = r.Edition.ServiceObjective?.Trim() ?? "unknown";
                var azureDatabase = row.Platform == PerfCastPlatform.AzureSqlDatabase;
                // An objective read before the database now under that name was created may be a dropped database's (#10888), so its
                // family's cap may not be this database's, and the need is counted from that same properties row's vCores (an Azure SQL
                // Database's CPU count is its vcore_count), so the need is not known either (#10895): no use and no verdict.
                var dropped = azureDatabase && r.Edition.ObjectivePredatesDatabase;
                // An objective read before the database's newest files, which those files do not confirm (they name another objective, or
                // settle nothing), may not be the one the database has now (#10895). The need is counted from that properties row's vCores
                // too, and the CPU percent of every hour since a scale is a share of the new count, so neither the need nor the family's cap
                // is known: no use and no verdict, at any need. A confirmed or newer objective keeps every verdict.
                var stale = azureDatabase && !dropped && r.Edition.ObjectiveOlderThanFiles;
                // With the same database guid on both reads the reads describe one database, and no order between them is claimed (#10991).
                var staleWhy = r.Edition.SameDatabaseGuidOnBothReads
                    ? SameGuidMayHaveScaled
                    : "which was read before the database's newest files were sized and is not confirmed by them, so the database may have been scaled since";
                var over = !dropped && !stale && neededVcores > coreCap;
                if (dropped)
                {
                    assumptions.Add(new("edition_cores_objective_unverified",
                        $"The cores needed are counted from the vCores of the service objective {objective}, which was read before the database now under that name was created, so it may be a dropped database's, and the need is not known and not checked against the {N(coreCap)} vCores that are the most {product} allows on scale-up."));
                }
                else if (stale)
                {
                    assumptions.Add(new("edition_cores_objective_unverified",
                        $"The cores needed are counted from the vCores of the service objective {objective}, {staleWhy}, and the need is not known and not checked against the {N(coreCap)} vCores that are the most {product} allows on scale-up."));
                }

                // #10891: over the classic General Purpose vCores and within Next-gen's is no crossing, as the option is not recorded. The
                // need was measured, so its row is kept with no verdict (Unverified, #10905).
                var nextGen = NextGenOption(row);
                if (over && nextGen?.MaxCores is { } nextGenCores && neededVcores <= nextGenCores)
                {
                    var between = $"{at}, CPU needs {N(neededVcores)} vCores, more than the {N(coreCap)} {product} allows on scale-up and within the {N(nextGenCores)} {nextGen.ProductName} allows. {NextGenNotRecorded}";
                    assumptions.Add(new("managed_instance_cores_between_caps", between));
                    findings.Add(new(
                        SqlLimitKind.EditionCores,
                        CoresNeededSubject,
                        neededVcores,
                        new("cores", coreCap, "cores", $"the most vCores {product} allows on scale-up"),
                        Crossed: false,
                        Untested: false,
                        between,
                        row.SourceUrl,
                        row.CheckedOn,
                        null) { Unverified = true });
                    return;
                }

                var overNextGen = over && nextGen?.MaxCores is { } nextGenMax
                    ? $" It is more than the {N(nextGenMax)} {nextGen.ProductName} allows too."
                    : string.Empty;
                findings.Add(new(
                    SqlLimitKind.EditionCores,
                    CoresNeededSubject,
                    dropped || stale ? 0d : neededVcores,
                    new("cores", coreCap, "cores", $"the most vCores {product} allows on scale-up"),
                    over,
                    Untested: false,
                    dropped
                        ? $"{at}, the vCores CPU needs are not known: they are counted from the vCores of the service objective {objective}, which was read before the database now under that name was created, so it may be a dropped database's, and no need is checked against the {N(coreCap)} vCores that are the most {product} allows on scale-up."
                        : stale
                            ? $"{at}, the vCores CPU needs are not known: they are counted from the vCores of the service objective {objective}, {staleWhy}, and no need is checked against the {N(coreCap)} vCores that are the most {product} allows on scale-up."
                            : over
                                ? $"{at}, CPU needs {N(neededVcores)} vCores, more than the {N(coreCap)} that is the most {who} allows on scale-up.{overNextGen}"
                                : $"{at}, CPU needs {N(neededVcores)} vCores, within the {N(coreCap)} that is the most {who} allows on scale-up.",
                    row.SourceUrl,
                    row.CheckedOn,
                    null) { Unverified = dropped || stale, UseUnknown = dropped || stale });
            }

            return;
        }

        // Microsoft's compute capacity page: an edition uses the lesser of its sockets and its cores, and in a virtual machine the
        // limit counts logical processors, not cores. virtual_machine_type says which (#10573): NONE is a physical host, read in cores,
        // and HYPERVISOR or OTHER is a virtual machine, read in logical CPUs. A row without it (collected before V341, or an engine that
        // did not say) is read both ways, and a crossing is claimed only where both readings cross.
        var isVirtual = IsVirtualMachine(r.VirtualMachineType);
        int? sockets = r.SocketCount is > 0 ? r.SocketCount : null;
        int? perSocket = r.CoresPerSocket is > 0 ? r.CoresPerSocket : null;
        int? logical = r.CpuCount is > 0 ? r.CpuCount : null;
        int? cores = sockets * perSocket;
        var physicalCap = coreCap;
        var virtualCap = coreCap;
        if (row.MaxSockets is { } maxSockets && sockets is { } s)
        {
            if (perSocket is { } c)
            {
                physicalCap = Math.Min(coreCap, maxSockets * c);
            }

            // Fewer logical CPUs than sockets has no per-socket reading in logical CPUs (it would be 0), so the socket cap is not read and
            // virtualCap stays the core cap, an upper bound only (virtualAtMost below).
            if (logical is { } l && l >= s)
            {
                virtualCap = Math.Min(coreCap, maxSockets * (l / s));
            }

            // A virtual machine's socket size is in logical CPUs, the unit its core limit counts, so the two findings agree. A virtual
            // machine with no logical CPU count has no socket size in that unit, and its cores per socket are not one, so only a socket
            // count over the edition's is stated for it, as for one showing fewer logical CPUs than sockets.
            int? vmSocketSize = isVirtual == true && logical is { } vl && vl >= s ? vl / s : null;
            if (isVirtual == true && vmSocketSize is null)
            {
                if (s > maxSockets)
                {
                    findings.Add(new(
                        SqlLimitKind.EditionSockets,
                        "sockets",
                        s,
                        new("sockets", maxSockets, "sockets", $"the most sockets {product} can use"),
                        Crossed: true,
                        Untested: false,
                        logical is { } fewVmCpus
                            ? $"This server presents {Count(s, "socket")}, and {product} can use {Count(maxSockets, "socket")}. This virtual machine shows {N(fewVmCpus)} logical CPUs for its {Count(s, "socket")}, so its socket size in logical CPUs is not known."
                            : $"This server presents {Count(s, "socket")}, and {product} can use {Count(maxSockets, "socket")}. The store has no logical CPU count for this virtual machine, so its socket size in logical CPUs is not known.",
                        row.SourceUrl,
                        row.CheckedOn,
                        null));
                }
            }
            else if ((vmSocketSize ?? perSocket) is { } size)
            {
                var unit = vmSocketSize is null ? "core" : "logical CPU";
                var socketsCrossed = s > maxSockets;
                var sizeBinds = maxSockets * size < coreCap;
                if (socketsCrossed || sizeBinds)
                {
                    var sentence = socketsCrossed
                        ? sizeBinds
                            ? $"This server presents {Count(s, "socket")} of {Count(size, unit)}, and {product} can use {Count(maxSockets, "socket")}, so it can use {Count(maxSockets * size, unit)}."
                            : $"This server presents {Count(s, "socket")} of {Count(size, unit)}, and {product} can use {Count(maxSockets, "socket")}."
                        : $"This server presents {Count(s, "socket")} of {Count(size, unit)}. {product} can use {Count(maxSockets, "socket")}, so at this socket size it can use {Count(maxSockets * size, unit)}.";
                    findings.Add(new(
                        SqlLimitKind.EditionSockets,
                        "sockets",
                        s,
                        new("sockets", maxSockets, "sockets", $"the most sockets {product} can use"),
                        socketsCrossed,
                        Untested: false,
                        sentence,
                        row.SourceUrl,
                        row.CheckedOn,
                        null));
                }
            }
        }

        var basis = physicalCap < coreCap
            ? $"the most cores {product} can use on {perSocket!.Value.ToString(Inv)} cores per socket"
            : $"the most cores {product} can use";
        var limit = new SqlLimitValue("cores", physicalCap, "cores", basis);
        // With sockets and no logical CPU count, or fewer logical CPUs than sockets, the socket size in logical CPUs is not known, so the
        // socket cap in a virtual machine is not known and may bind below the core cap, and virtualCap is only an upper bound there.
        var virtualAtMost = (logical is null || logical < sockets) && sockets is not null && row.MaxSockets is not null;
        // virtualCap is below coreCap only where the socket cap binds, which needs both a socket count and a logical CPU count. Where it is
        // only an upper bound the basis says so, as the sentences do (#10793).
        var virtualBasis = virtualCap < coreCap && logical is { } bl && sockets is { } bs
            ? $"the most logical CPUs {product} can use in a virtual machine on {(bl / bs).ToString(Inv)} logical CPUs per socket"
            : virtualAtMost
                ? $"at most the most logical CPUs {product} can use in a virtual machine, its socket size in logical CPUs not known"
                : $"the most logical CPUs {product} can use in a virtual machine";
        var virtualLimit = new SqlLimitValue("cores", virtualCap, "logical CPUs", virtualBasis);
        var both = $"{who} can use {Count(physicalCap, "core")} on a physical host or {(virtualAtMost ? "at most " : "")}{N(virtualCap)} logical CPUs in a virtual machine";
        const string NotRecorded = "the store does not record whether this server is a physical host or a virtual machine, so no crossing is claimed";

        if (isVirtual == false && cores is { } hostCores)
        {
            if (hostCores > physicalCap)
            {
                findings.Add(new(
                    SqlLimitKind.EditionCores, "cores today", hostCores, limit, Crossed: true, Untested: false,
                    $"This server is a physical host with {Count(hostCores, "core")}, and {who} can use {N(physicalCap)}.",
                    row.SourceUrl, row.CheckedOn, null));
            }
        }
        else if (isVirtual == true && logical is { } vmCpus)
        {
            if (vmCpus > virtualCap)
            {
                findings.Add(new(
                    SqlLimitKind.EditionCores, "cores today", vmCpus, virtualLimit, Crossed: true, Untested: false,
                    $"This server is a virtual machine with {N(vmCpus)} logical CPUs, and {who} can use {N(virtualCap)} logical CPUs in a virtual machine.",
                    row.SourceUrl, row.CheckedOn, null));
            }
        }
        else if (isVirtual is null && cores is { } p)
        {
            var physicalCrossed = p > physicalCap;
            var virtualCrossed = logical is not { } l0 || l0 > virtualCap;
            if (physicalCrossed && virtualCrossed)
            {
                findings.Add(new(
                    SqlLimitKind.EditionCores,
                    "cores today",
                    p,
                    limit,
                    Crossed: true,
                    Untested: false,
                    logical is { } l1 && l1 != p
                        ? $"This server has {Count(p, "core")} and {N(l1)} logical CPUs, and {both}."
                        : $"This server has {Count(p, "core")}, and {who} can use {N(physicalCap)}.",
                    row.SourceUrl,
                    row.CheckedOn,
                    null));
            }
            else if (logical is { } l2 && (physicalCrossed || l2 > virtualCap))
            {
                assumptions.Add(new("edition_cores_today_host_type_unknown",
                    $"This server has {Count(p, "core")} and {N(l2)} logical CPUs. {Capital(both)}, and {NotRecorded}."));
            }
        }
        else if (isVirtual == false && logical is { } hostLogical && hostLogical > coreCap)
        {
            assumptions.Add(new("edition_cores_today_no_core_count",
                $"This server is a physical host with {N(hostLogical)} logical CPUs, and {product} can use {Count(coreCap, "core")}. The store has no socket and core count for this server, so no crossing is claimed."));
        }
        else if (isVirtual is null && logical is { } l3 && l3 > coreCap)
        {
            assumptions.Add(new("edition_cores_today_host_type_unknown",
                $"This server has {N(l3)} logical CPUs, and {product} can use {Count(coreCap, "core")} on a physical host or {N(coreCap)} logical CPUs in a virtual machine. The store has no socket and core count for this server and does not record whether it is a physical host or a virtual machine, so no crossing is claimed."));
        }

        if (r.CoresNeeded is not { } needed)
        {
            return;
        }

        // The need is in logical CPUs, as cpu_count counts them.
        var neededCpus = CeilingOf(needed);
        double used;
        bool crossed;
        string text;
        var useUnknown = false;
        var neededLimit = limit;
        if (isVirtual == true)
        {
            // A virtual machine's limit is in logical CPUs, the unit the need is in. With no logical CPU count, or fewer logical CPUs than
            // sockets, its socket size in logical CPUs is not known, so virtualCap is only the most the limit can be (virtualAtMost): a
            // need over it crosses, a need over the logical CPUs the machine shows or over the sockets the edition can use carries no
            // verdict (UseUnknown), and any other need names virtualCap as an upper bound, never as a known cap.
            used = neededCpus;
            crossed = neededCpus > virtualCap;
            neededLimit = virtualLimit;
            if (crossed || !virtualAtMost)
            {
                text = crossed
                    ? $"{at}, CPU needs {Cpus(neededCpus)}, more than the {N(virtualCap)} {who} can use in a virtual machine."
                    : $"{at}, CPU needs {Cpus(neededCpus)}, within the {N(virtualCap)} {who} can use in a virtual machine.";
            }
            else if (logical is { } fewVmCpus && neededCpus > fewVmCpus)
            {
                text = $"{at}, CPU needs {Cpus(neededCpus)}, more than the {N(fewVmCpus)} logical CPUs this virtual machine shows for its {Count(sockets!.Value, "socket")}. Its socket size in logical CPUs is not known, so {who} can use at most {N(virtualCap)} logical CPUs in it, and no crossing is claimed.";
                assumptions.Add(new("edition_cores_needed_socket_size_unknown",
                    "The cores needed are more than the logical CPUs this virtual machine shows, which are fewer than its sockets, so its socket size in logical CPUs and the edition's limit in it are not known, and no crossing is claimed."));
                useUnknown = true;
            }
            else
            {
                // Each socket the edition can use holds at least one logical CPU, and no more of them than the machine shows, so only a
                // need at or under the lesser of the sockets it can use and the logical CPUs shown is surely within the limit. A larger
                // need may pass the limit in logical CPUs, which is not known, so it carries no verdict (UseUnknown).
                var usableSockets = Math.Min(sockets!.Value, row.MaxSockets!.Value);
                var surelyWithin = Math.Min(usableSockets, logical ?? usableSockets);
                if (neededCpus > surelyWithin)
                {
                    text = logical is { } shownVmCpus
                        ? $"{at}, CPU needs {Cpus(neededCpus)}, within the {N(shownVmCpus)} logical CPUs this virtual machine shows for its {Count(sockets!.Value, "socket")}. Its socket size in logical CPUs is not known, so the {Count(usableSockets, "socket")} {who} can use may hold as few as {N(usableSockets)} logical CPUs and at most {N(virtualCap)}, and no crossing is claimed."
                        : $"{at}, CPU needs {Cpus(neededCpus)}. The store has no logical CPU count for this virtual machine, so its socket size in logical CPUs is not known: the {Count(usableSockets, "socket")} {who} can use may hold as few as {N(usableSockets)} logical CPUs and at most {N(virtualCap)}, and no crossing is claimed.";
                    assumptions.Add(new("edition_cores_needed_vm_socket_size_unknown",
                        "The cores needed are more than the sockets the edition can use, and this virtual machine's socket size in logical CPUs is not known, so the edition's limit in it may be below the need, and no crossing is claimed."));
                    useUnknown = true;
                }
                else
                {
                    text = logical is { } shownVmCpus
                        ? $"{at}, CPU needs {Cpus(neededCpus)}, within the {N(shownVmCpus)} logical CPUs this virtual machine shows. It shows them for its {Count(sockets!.Value, "socket")}, so its socket size in logical CPUs is not known, and {who} can use at most {N(virtualCap)} logical CPUs in it."
                        : $"{at}, CPU needs {Cpus(neededCpus)}. The store has no logical CPU count for this virtual machine, so its socket size in logical CPUs is not known, and {who} can use at most {N(virtualCap)} logical CPUs in it.";
                }
            }
        }
        else if (isVirtual == false && cores is { } hc && logical is { } hl && hl >= hc)
        {
            // A physical host's limit is in cores, so the need converts at this server's cores per logical CPU.
            var neededHostCores = CeilingOf(needed * hc / hl);
            used = neededHostCores;
            crossed = neededHostCores > physicalCap;
            text = crossed
                ? $"{at}, CPU needs {N(neededHostCores)} cores on this physical host, more than the {N(physicalCap)} {who} can use."
                : $"{at}, CPU needs {N(neededHostCores)} cores on this physical host, within the {N(physicalCap)} {who} can use.";
        }
        else if (cores is { } pc && logical is { } lc && lc >= pc)
        {
            var neededCores = CeilingOf(needed * pc / lc);
            var physicalOver = neededCores > physicalCap;
            var virtualOver = neededCpus > virtualCap;
            used = neededCores;
            crossed = physicalOver && virtualOver;
            if (lc == pc)
            {
                text = crossed
                    ? $"{at}, CPU needs {N(neededCores)} cores, and {who} can use {N(physicalCap)}."
                    : $"{at}, CPU needs {N(neededCores)} cores, within the {N(physicalCap)} {who} can use.";
            }
            else
            {
                var need = $"{at}, CPU needs {Cpus(neededCpus)}, which is {Count((int)neededCores, "core")} on this server";
                text = crossed
                    ? $"{need}, and {both}."
                    : physicalOver || virtualOver
                        ? $"{need}. {Capital(both)}, and {NotRecorded}."
                        : $"{need}, within the {Count(physicalCap, "core")} on a physical host and the {N(virtualCap)} logical CPUs in a virtual machine {who} can use.";
                if (!crossed && (physicalOver || virtualOver))
                {
                    assumptions.Add(new("edition_cores_needed_host_type_unknown",
                        $"The cores needed cross one reading of the edition limit and not the other, and {NotRecorded}."));
                }
            }
        }
        else
        {
            // The need stays in logical CPUs against a limit in cores. A logical CPU is at most one core, so a need within the cap in
            // logical CPUs is within it in cores. A need above it does not convert to cores, so the two counts do not compare: the finding
            // carries no use in the limit's unit and no verdict (UseUnknown).
            used = neededCpus;
            crossed = false;
            if (isVirtual == false && cores is { } fewCores && logical is { } fewCpus)
            {
                // A physical host showing fewer logical CPUs than cores (an affinity mask or disabled cores).
                if (neededCpus > physicalCap)
                {
                    text = $"{at}, CPU needs {Cpus(neededCpus)} on this physical host, more than the {Count(physicalCap, "core")} {who} can use. This server shows {N(fewCpus)} logical CPUs for its {Count(fewCores, "core")}, so the need does not convert to cores and no crossing is claimed.";
                    assumptions.Add(new("edition_cores_needed_unconverted",
                        "The cores needed are in logical CPUs, and this physical host shows fewer logical CPUs than cores, so the need does not convert to cores and no crossing is claimed."));
                    useUnknown = true;
                }
                else
                {
                    text = $"{at}, CPU needs {Cpus(neededCpus)} on this physical host, within the {Count(physicalCap, "core")} {who} can use.";
                }
            }
            else if (isVirtual == false && cores is not null)
            {
                // A physical host with sockets and cores per socket and no logical CPU count: its limit is the physical cap, in cores.
                if (neededCpus > physicalCap)
                {
                    text = $"{at}, CPU needs {Cpus(neededCpus)} on this physical host, more than the {Count(physicalCap, "core")} {who} can use. The store has no logical CPU count for this server, so the need does not convert to cores and no crossing is claimed.";
                    assumptions.Add(new("edition_cores_needed_unconverted",
                        "The cores needed are in logical CPUs, and the store has no logical CPU count for this physical host, so the need does not convert to cores and no crossing is claimed."));
                    useUnknown = true;
                }
                else
                {
                    text = $"{at}, CPU needs {Cpus(neededCpus)} on this physical host, within the {Count(physicalCap, "core")} {who} can use.";
                }
            }
            else if (isVirtual is null && cores is not null && logical is null)
            {
                // The same with no host type: the physical reading's limit is the physical cap in cores, which a need above it does not
                // convert to, and the virtual machine reading's is the core cap in logical CPUs, so no crossing is claimed.
                if (neededCpus > physicalCap)
                {
                    text = $"{at}, CPU needs {Cpus(neededCpus)}. {Capital(both)}. The store has no logical CPU count for this server and does not record whether it is a physical host or a virtual machine, so no crossing is claimed.";
                    assumptions.Add(new("edition_cores_needed_host_type_unknown",
                        "The cores needed are in logical CPUs, and the store has no logical CPU count for this server and does not record whether it is a physical host or a virtual machine, so no crossing is claimed."));
                    useUnknown = true;
                }
                else if (virtualAtMost)
                {
                    text = $"{at}, CPU needs {Cpus(neededCpus)}, within the {Count(physicalCap, "core")} {who} can use on a physical host. In a virtual machine it can use at most {N(virtualCap)} logical CPUs.";
                }
                else
                {
                    text = $"{at}, CPU needs {Cpus(neededCpus)}, within the {Count(physicalCap, "core")} on a physical host and the {N(virtualCap)} logical CPUs in a virtual machine {who} can use.";
                }
            }
            else if (isVirtual is null && cores is { } fewHostCores && logical is { } fewHostCpus)
            {
                // No host type, and fewer logical CPUs than cores (an affinity mask or disabled cores, more is read above). The virtual
                // machine reading's limit is in logical CPUs, the need's unit, and the physical reading's in cores. Fewer logical CPUs than
                // cores is fewer logical CPUs than cores per socket, so virtualCap is at most physicalCap, except with fewer logical CPUs
                // than sockets, where the socket cap is not read and virtualCap is the core cap, an upper bound only (virtualAtMost): a need
                // over the logical CPUs the server shows then carries no verdict on that reading, and virtualCap is never named as a known cap.
                var shows = $"this server shows {N(fewHostCpus)} logical CPUs for its {Count(fewHostCores, "core")}";
                var vmAtMost = $"In a virtual machine its socket size in logical CPUs is not known, because {shows} and {Count(sockets ?? 0, "socket")}, so {who} can use at most {N(virtualCap)} logical CPUs there.";
                if (neededCpus > physicalCap && neededCpus <= virtualCap)
                {
                    text = virtualAtMost
                        ? $"{at}, CPU needs {Cpus(neededCpus)}, more than the {Count(physicalCap, "core")} {who} can use on a physical host, and {shows}, so the need does not convert to cores. {vmAtMost} The store does not record whether this server is a physical host or a virtual machine, so no crossing is claimed."
                        : $"{at}, CPU needs {Cpus(neededCpus)}, within the {N(virtualCap)} logical CPUs {who} can use in a virtual machine and more than the {Count(physicalCap, "core")} it can use on a physical host. {Capital(shows)}, so the need does not convert to cores. The store does not record whether this server is a physical host or a virtual machine, so no crossing is claimed.";
                    assumptions.Add(new("edition_cores_needed_host_type_unknown",
                        "The cores needed are in logical CPUs, this server shows fewer logical CPUs than cores, so on a physical host the need does not convert to cores, and the store does not record whether it is a physical host or a virtual machine, so no crossing is claimed."));
                    useUnknown = true;
                }
                else if (neededCpus <= virtualCap && virtualAtMost && neededCpus > fewHostCpus)
                {
                    text = $"{at}, CPU needs {Cpus(neededCpus)}, within the {Count(physicalCap, "core")} {who} can use on a physical host and more than the {N(fewHostCpus)} logical CPUs this server shows. {vmAtMost} The store does not record whether this server is a physical host or a virtual machine, so no crossing is claimed.";
                    assumptions.Add(new("edition_cores_needed_socket_size_unknown",
                        "The cores needed are more than the logical CPUs this server shows, which are fewer than its sockets, so in a virtual machine its socket size in logical CPUs and the edition's limit there are not known, and no crossing is claimed."));
                    useUnknown = true;
                }
                else if (neededCpus <= virtualCap && virtualAtMost)
                {
                    text = $"{at}, CPU needs {Cpus(neededCpus)}, within the {Count(physicalCap, "core")} {who} can use on a physical host. {vmAtMost}";
                }
                else if (neededCpus <= virtualCap)
                {
                    text = $"{at}, CPU needs {Cpus(neededCpus)}, within the {Count(physicalCap, "core")} on a physical host and the {N(virtualCap)} logical CPUs in a virtual machine {who} can use.";
                }
                else if (neededCpus <= physicalCap)
                {
                    text = $"{at}, CPU needs {Cpus(neededCpus)}, more than the {N(virtualCap)} logical CPUs {who} can use in a virtual machine and within the {Count(physicalCap, "core")} it can use on a physical host. {Capital(shows)}, and {NotRecorded}.";
                    assumptions.Add(new("edition_cores_needed_host_type_unknown",
                        $"The cores needed cross one reading of the edition limit and not the other, and {NotRecorded}."));
                }
                else
                {
                    text = $"{at}, CPU needs {Cpus(neededCpus)}, more than the {N(virtualCap)} logical CPUs {who} can use in a virtual machine. On a physical host it can use {Count(physicalCap, "core")}, and {shows}, so the need does not convert to cores. The store does not record whether this server is a physical host or a virtual machine, so no crossing is claimed.";
                    assumptions.Add(new("edition_cores_needed_host_type_unknown",
                        "The cores needed are in logical CPUs, this server shows fewer logical CPUs than cores, so on a physical host the need does not convert to cores, and the store does not record whether it is a physical host or a virtual machine, so no crossing is claimed."));
                    useUnknown = true;
                }
            }
            else if (neededCpus > coreCap && isVirtual == false)
            {
                text = $"{at}, CPU needs {Cpus(neededCpus)} on this physical host, more than the {Count(coreCap, "core")} {who} can use. The store has no socket and core count for this server, so no crossing is claimed.";
                assumptions.Add(new("edition_cores_needed_no_core_count",
                    "The cores needed are in logical CPUs, and the store has no socket and core count for this physical host, so no crossing is claimed."));
                useUnknown = true;
            }
            else if (neededCpus > coreCap)
            {
                text = $"{at}, CPU needs {Cpus(neededCpus)}, more than the {N(coreCap)} {who} can use in a virtual machine. The store has no socket and core count for this server, so no crossing is claimed.";
                assumptions.Add(new("edition_cores_needed_host_type_unknown",
                    "The cores needed are in logical CPUs, and the store has no socket and core count for this server and does not record whether it is a physical host or a virtual machine, so no crossing is claimed."));
                useUnknown = true;
            }
            else
            {
                text = $"{at}, CPU needs {Cpus(neededCpus)}, within the {N(coreCap)} {who} can use.";
            }
        }

        findings.Add(new(
            SqlLimitKind.EditionCores,
            CoresNeededSubject,
            useUnknown ? 0d : used,
            neededLimit,
            crossed,
            Untested: false,
            text,
            row.SourceUrl,
            row.CheckedOn,
            null) { UseUnknown = useUnknown });
    }

    /// <summary>
    /// <c>virtual_machine_type_desc</c> as the core limit reads it (#10573): false for NONE (a physical host), true for HYPERVISOR or
    /// OTHER (a virtual machine), and null for none or any other value, which keeps the both-readings rule.
    /// </summary>
    internal static bool? IsVirtualMachine(string? virtualMachineType) => virtualMachineType?.Trim().ToUpperInvariant() switch
    {
        "NONE" => false,
        "HYPERVISOR" or "OTHER" => true,
        _ => null,
    };

    private static void EditionMemory(
        SqlLimitsRequest r, PlatformLimitRow? row, List<SqlLimitFinding> findings, List<SqlLimitAssumption> assumptions)
    {
        if (row is null || row.MaxMemoryMb is not { } cap)
        {
            return;
        }

        if (r.BufferPoolMb is not { } used)
        {
            assumptions.Add(new("edition_memory_not_read",
                $"No buffer pool size was collected in the window, so memory is not compared with the buffer pool memory {row.ProductName} can use."));
            return;
        }

        assumptions.Add(new("edition_memory_today",
            "Memory is compared as used today. PerfCast does not project memory yet."));

        // The reading is Database Cache Memory, the data pages inside the capped pool, so a pool held at its cap reads a little under it.
        var margin = BufferPoolCapMargin * 100d;
        var threshold = cap * (1d - BufferPoolCapMargin);
        var crossed = used >= threshold;
        assumptions.Add(new("edition_memory_margin",
            $"The buffer pool size is read as Database Cache Memory, the data pages inside the capped pool, which sit a little under the cap when the pool is held at it, so a reading within {margin.ToString("0.##", Inv)}% of the cap ({Mb(threshold)} or more) counts as reaching it."));
        findings.Add(new(
            SqlLimitKind.EditionMemory,
            "buffer pool memory",
            used,
            new("buffer pool memory", cap, "MB", $"the most buffer pool memory {row.ProductName} can use"),
            crossed,
            Untested: false,
            crossed && used < cap
                ? $"The buffer pool uses {Mb(used)}, and {row.ProductName} can use {Mb(cap)} for the buffer pool. That is within {margin.ToString("0.##", Inv)}% of the cap, which counts as reaching it."
                : $"The buffer pool uses {Mb(used)}, and {row.ProductName} can use {Mb(cap)} for the buffer pool.",
            row.SourceUrl,
            row.CheckedOn,
            null));
    }

    private static void DatabasesPerInstance(SqlLimitsRequest r, List<SqlLimitFinding> findings, List<SqlLimitAssumption> assumptions)
    {
        if (r.Edition.Platform != PerfCastPlatform.SqlServer)
        {
            return;
        }

        if (r.DatabaseCount is not { } count)
        {
            assumptions.Add(new("databases_not_counted",
                "No database count was collected, so the instance's databases are not compared with the 32,767 SQL Server allows."));
            return;
        }

        var engine = PlatformLimitReference.EngineCap("databases per instance")!;
        var cap = engine.Value;
        if (r.DatabaseCountIsLowerBound)
        {
            // Offline and excluded databases have no file rows, so a count from them alone is a floor, never the instance's count.
            assumptions.Add(new("databases_count_lower_bound",
                $"At least {(count == 1 ? "1 database is" : count.ToString("N0", Inv) + " databases are")} on the instance: the count is of the databases with collected file sizes, and the store holds no recent database states snapshot to count the offline and excluded ones, so the instance's databases are not compared with the {cap.ToString("N0", Inv)} SQL Server allows."));
            return;
        }

        findings.Add(new(
            SqlLimitKind.DatabasesPerInstance,
            "databases",
            count,
            new("databases per instance", cap, "databases", "the most databases per instance SQL Server allows"),
            count >= cap,
            Untested: false,
            $"The instance has {count.ToString("N0", Inv)} databases of the {cap.ToString("N0", Inv)} SQL Server allows.",
            engine.SourceUrl,
            engine.CheckedOn,
            null));
    }

    /// <summary>
    /// #10566: a Managed Instance's user databases against its tier's cap. <see cref="SqlLimitsRequest.DatabaseCount"/> is the user
    /// databases on a Managed Instance (the reader leaves master, model, msdb and tempdb out), the count the resource limits page caps.
    /// With no tier row nothing is stated, as for every other tier limit.
    /// </summary>
    private static void ManagedInstanceUserDatabases(
        SqlLimitsRequest r, PlatformLimitRow? row, List<SqlLimitFinding> findings, List<SqlLimitAssumption> assumptions)
    {
        if (row?.MaxUserDatabases is not { } cap)
        {
            return;
        }

        if (r.DatabaseCount is not { } count)
        {
            assumptions.Add(new("databases_not_counted",
                $"No database count was collected, so the instance's user databases are not compared with the {N(cap)} {row.ProductName} allows."));
            return;
        }

        if (r.DatabaseCountIsLowerBound)
        {
            assumptions.Add(new("databases_count_lower_bound",
                $"At least {(count == 1 ? "1 user database is" : N(count) + " user databases are")} on the instance: the count is of the databases with collected file sizes, and the store holds no recent database states snapshot to count the offline and excluded ones, so the instance's user databases are not compared with the {N(cap)} {row.ProductName} allows."));
            return;
        }

        // #10891: at or over the classic General Purpose cap and under Next-gen's is no crossing, as the option is not recorded. The count
        // was measured, so its row is kept with no verdict (Unverified, #10905). The newest snapshot's own count over the cap proves Next-gen
        // (NextGenProof). This count adds the databases whose file rows are newer than that snapshot, so it can read over the cap when the
        // snapshot does not, and then it reaches this band too.
        var nextGen = NextGenOption(row);
        if (count >= cap && nextGen?.MaxUserDatabases is { } nextGenCap && count < nextGenCap)
        {
            var between = $"The instance has {(count == 1 ? "1 user database" : N(count) + " user databases")}, at or over the {N(cap)} {row.ProductName} allows and under the {N(nextGenCap)} {nextGen.ProductName} allows. System databases and tempdb are not counted. {NextGenNotRecorded}";
            assumptions.Add(new("managed_instance_databases_between_caps", between));
            findings.Add(new(
                SqlLimitKind.DatabasesPerInstance,
                "databases",
                count,
                new("user databases per instance", cap, "databases", $"the most user databases per instance {row.ProductName} allows"),
                Crossed: false,
                Untested: false,
                between,
                row.SourceUrl,
                row.CheckedOn,
                null) { Unverified = true });
            return;
        }

        findings.Add(new(
            SqlLimitKind.DatabasesPerInstance,
            "databases",
            count,
            new("user databases per instance", cap, "databases", $"the most user databases per instance {row.ProductName} allows"),
            count >= cap,
            Untested: false,
            $"The instance has {(count == 1 ? "1 user database" : N(count) + " user databases")} of the {N(cap)} {row.ProductName} allows. System databases and tempdb are not counted.",
            row.SourceUrl,
            row.CheckedOn,
            null));
    }

    /// <summary>
    /// #10891: the Next-gen General Purpose row for a classic General Purpose Managed Instance row, else null. sys.server_resource_stats
    /// reports General Purpose for a Next-gen General Purpose instance too, so a General Purpose instance between the two rows' caps keeps
    /// its row with no verdict (Unverified, #10905), and one over both is a crossing. A reading a classic instance cannot hold proves the
    /// option (<see cref="NextGenProof"/>), and the instance is then judged against the Next-gen row.
    /// </summary>
    private static PlatformLimitRow? NextGenOption(PlatformLimitRow? row) =>
        row is { Platform: PerfCastPlatform.AzureSqlManagedInstance, Edition: "General Purpose" }
            ? PlatformLimitReference.Find(PerfCastPlatform.AzureSqlManagedInstance, null, "Next-gen General Purpose")
            : null;

    private const string NextGenNotRecorded =
        "The store does not record whether this instance uses the Next-gen General Purpose option, so no crossing is claimed.";

    /// <summary>
    /// #10905: the readings that prove a classic General Purpose row's instance is Next-gen General Purpose, in a sentence, or null. A
    /// classic General Purpose instance cannot hold more than its row's vCores, user databases or instance storage, so a reading over one
    /// of those that cannot overstate proves the option: a recorded vCore count (<see cref="SqlLimitsRequest.InstanceVcores"/>) over its
    /// vCores, the newest database states snapshot's own user databases (<see cref="SqlLimitsRequest.SnapshotUserDatabaseCount"/>) over its
    /// cap, or a whole instance storage sum from one collection run (<see cref="SqlLimitsRequest.FilesFromOneRun"/>) over its cap by more
    /// than the files' rounding (<see cref="FileSizeRoundingMb"/> each). <see cref="SqlLimitsRequest.DatabaseCount"/> adds databases whose
    /// file rows are newer than the snapshot, and a sum across runs adds sizes that may never have coexisted, so either can read over a cap
    /// the instance never held and proves nothing. A lower-bound count or a floor of the storage only undercounts, so one over a cap would
    /// prove the option too, but the proof keeps them out: they stay readings with no verdict. The one place the proof is made:
    /// <see cref="Evaluate"/> swaps the row before any limit reads it.
    /// </summary>
    private static string? NextGenProof(SqlLimitsRequest r, PlatformLimitRow row)
    {
        var readings = new List<string>();
        if (r.InstanceVcores is { } vcores && row.MaxCores is { } coreCap && vcores > coreCap)
        {
            readings.Add($"the instance records {N(vcores)} vCores, more than the {N(coreCap)} {row.ProductName} allows");
        }

        if (r.SnapshotUserDatabaseCount is { } count && !r.DatabaseCountIsLowerBound && row.MaxUserDatabases is { } databaseCap && count > databaseCap)
        {
            readings.Add($"the instance has {N(count)} user databases, more than the {N(databaseCap)} {row.ProductName} allows");
        }

        if (r.FilesFromOneRun && row.MaxInstanceStorageMb is { } storageCap && InstanceStorage(r, row) is { Partial: false } sum
            && sum.SizeMb > storageCap + (sum.Files * FileSizeRoundingMb))
        {
            readings.Add($"the data and log files of every database the tier counts total {Mb(sum.SizeMb)}, more than the {Mb(storageCap)} {row.ProductName} allows on scale-up");
        }

        if (readings.Count == 0)
        {
            return null;
        }

        var joined = string.Join(", and ", readings);
        return char.ToUpperInvariant(joined[0]) + joined[1..];
    }

    /// <summary>
    /// A Managed Instance's storage as its tier counts it (#10566, #10891): every collected data and log file of the whole instance, less
    /// FILESTREAM containers and, where the tier keeps tempdb off the instance storage, tempdb's. <see cref="Partial"/> is true when the
    /// sum is a floor: a user database has no collected size, a system database the tier counts has no file rows, or the user database
    /// count is unknown or a lower bound. <see cref="Files"/> is the number of files summed. Null when no file is counted.
    /// </summary>
    private sealed record InstanceStorageSum(
        double SizeMb, int Databases, int Files, bool CountUnknown, bool UserMissing, IReadOnlyList<string> MissingSystem)
    {
        public bool Partial => CountUnknown || UserMissing || MissingSystem.Count > 0;
    }

    private static InstanceStorageSum? InstanceStorage(SqlLimitsRequest r, PlatformLimitRow row)
    {
        var instanceFiles = r.InstanceFiles ?? r.Files;
        var files = instanceFiles.Where(f => !f.IsFilestream
            && (row.TempdbInInstanceStorage || !string.Equals(f.DatabaseName, "tempdb", StringComparison.Ordinal))).ToList();
        if (files.Count == 0)
        {
            return null;
        }

        var size = Settled(files.Sum(f => f.SizeMb));
        var databases = files.Select(f => f.DatabaseName).Distinct(StringComparer.Ordinal).Count();
        var userDatabasesWithFiles = files.Select(f => f.DatabaseName).Where(n => !ManagedInstanceSystemDatabases.Contains(n))
            .Distinct(StringComparer.Ordinal).Count();
        // #10891: a system database the tier counts (tempdb only where it is on the instance storage) with no file rows leaves the sum a
        // floor, as a user database with no collected size does. With no full user database count, the coverage cannot be checked.
        var missingSystem = new[] { "master", "model", "msdb", "tempdb" }
            .Where(n => row.TempdbInInstanceStorage || !string.Equals(n, "tempdb", StringComparison.Ordinal))
            .Where(n => !files.Any(f => string.Equals(f.DatabaseName, n, StringComparison.Ordinal)))
            .ToList();
        var countUnknown = r.DatabaseCount is null || r.DatabaseCountIsLowerBound;
        var userMissing = !countUnknown && userDatabasesWithFiles < r.DatabaseCount;
        return new(size, databases, files.Count, countUnknown, userMissing, missingSystem);
    }

    /// <summary>
    /// The most one file's collected size can read over its true size: the store keeps file sizes to 0.01 MB, so each is off by at most
    /// half of that, and a sum over a cap by no more than its files times this can be a sum at the cap (#10905).
    /// </summary>
    private const double FileSizeRoundingMb = 0.005;

    /// <summary>The system databases a Managed Instance's user database cap leaves out, as the store names them (#10566).</summary>
    private static readonly HashSet<string> ManagedInstanceSystemDatabases = new(StringComparer.Ordinal) { "master", "model", "msdb", "tempdb" };

    /// <summary>
    /// #10566: a Managed Instance's storage against the most its tier allows on scale-up. The resource limits page counts the data and log
    /// files of the user and system databases in the instance storage size, so every collected data and log file is summed, tempdb's only
    /// where the tier keeps it on the instance storage (<see cref="PlatformLimitRow.TempdbInInstanceStorage"/>). FILESTREAM containers are
    /// left out, as a Managed Instance has no FILESTREAM. The files are the whole instance's (<see cref="SqlLimitsRequest.InstanceFiles"/>)
    /// even when the request is narrowed to one database. When some databases have no collected size (the user database count is above the
    /// user databases with files, or a system database the tier counts has no file rows, #10891), the sum is a floor: it can cross the cap
    /// but never clears it, so under the cap it is stated as an assumption, not as a finding. When the user database count is unknown or a
    /// lower bound, the coverage cannot be checked, and under the cap that is stated the same way. A size between two caps the store cannot
    /// choose between (Business Critical's regional caps, General Purpose's and Next-gen General Purpose's) keeps its row with no verdict
    /// (#10891, #10905). With no tier row, or no files, nothing is stated.
    /// </summary>
    private static void ManagedInstanceStorage(
        SqlLimitsRequest r, PlatformLimitRow? row, List<SqlLimitFinding> findings, List<SqlLimitAssumption> assumptions)
    {
        if (row?.MaxInstanceStorageMb is not { } cap || InstanceStorage(r, row) is not { } sum)
        {
            return;
        }

        var size = sum.SizeMb;
        var databases = sum.Databases;
        var missingSystem = sum.MissingSystem;
        var userMissing = sum.UserMissing;
        var partial = sum.Partial;
        var (sizeShown, capShown) = MbShown(size, cap);
        var databasesShown = databases == 1 ? "1 database" : N(databases) + " databases";
        // #10891: storage between two caps the store cannot choose between gets no verdict. Business Critical's cap is 16 TB in the regions
        // that offer it and 5.5 TB in the others, and the region is not recorded. General Purpose's is 16 TB and Next-gen General
        // Purpose's 32 TB, and the option is not recorded. A floor in that band is no verdict either. The size was measured, so its row is
        // kept with no verdict (Unverified, #10905). A whole sum from one collection run over General Purpose's cap by more than its files'
        // rounding proves Next-gen (NextGenProof). A floor, a sum at the cap or within that rounding of it, and a sum across runs reach the
        // General Purpose band. A floor's sentence says the instance's storage is at least the sum.
        var nextGen = NextGenOption(row);
        string Lead(string shown) => partial
            ? $"The instance's storage is at least {shown}, the data and log files of the {databasesShown} with collected sizes"
            : $"The data and log files of the {databasesShown} with collected sizes total {shown}";
        string? between = null;
        if (row.LowerRegionInstanceStorageMb is { } lowerRegion && size >= lowerRegion && size < cap)
        {
            between = $"{Lead(sizeShown)}, at or over the {Mb(lowerRegion)} {row.ProductName} allows in the regions without {Tb(cap)} and under the {capShown} it allows on scale-up in the regions that offer it. The store does not record the instance's region, so no crossing is claimed.";
        }
        else if (size >= cap && nextGen?.MaxInstanceStorageMb is { } nextGenCap && size < nextGenCap)
        {
            var (nextGenSizeShown, nextGenCapShown) = MbShown(size, nextGenCap);
            between = $"{Lead(nextGenSizeShown)}, at or over the {Mb(cap)} {row.ProductName} allows on scale-up and under the {nextGenCapShown} {nextGen.ProductName} allows. {NextGenNotRecorded}";
        }

        if (between is not null)
        {
            assumptions.Add(new("managed_instance_storage_between_caps", between));
            findings.Add(new(
                SqlLimitKind.DatabaseSize,
                "instance",
                size,
                new("instance storage", cap, "MB", $"the most instance storage {row.ProductName} allows on scale-up"),
                Crossed: false,
                Untested: false,
                between,
                row.SourceUrl,
                row.CheckedOn,
                null) { Unverified = true });
            return;
        }

        if (partial && size < cap)
        {
            var missing = new List<string>();
            if (userMissing)
            {
                missing.Add("not every user database's size was collected");
            }

            if (missingSystem.Count > 0)
            {
                var names = missingSystem.Count == 1
                    ? missingSystem[0]
                    : string.Join(", ", missingSystem.Take(missingSystem.Count - 1)) + " and " + missingSystem[^1];
                missing.Add($"no file sizes were collected for {names}");
            }

            assumptions.Add(new("instance_storage_partial", missing.Count > 0
                ? $"The data and log files of the {databasesShown} with collected sizes total {sizeShown}, but {string.Join(", and ", missing)}, so {sizeShown} is a floor of the instance's storage and it is not compared with the {capShown} {row.ProductName} allows on scale-up."
                : $"The data and log files of the {databasesShown} with collected sizes total {sizeShown}, but the store holds no full count of the instance's user databases, so whether every user database's size was collected could not be checked, and {sizeShown} is not compared with the {capShown} {row.ProductName} allows on scale-up."));
            return;
        }

        findings.Add(new(
            SqlLimitKind.DatabaseSize,
            "instance",
            size,
            new("instance storage", cap, "MB", $"the most instance storage {row.ProductName} allows on scale-up"),
            size >= cap,
            Untested: false,
            $"The data and log files of the {databasesShown} with collected sizes total {sizeShown}, and {capShown} is the most instance storage this tier, {row.ProductName}, allows on scale-up.{(size >= cap && nextGen?.MaxInstanceStorageMb is { } nextGenMax ? $" It is at or over the {Mb(nextGenMax)} {nextGen.ProductName} allows too." : string.Empty)}",
            row.SourceUrl,
            row.CheckedOn,
            null));
    }

    private static void IdentityColumns(IReadOnlyList<IdentityCapacityLink> links, List<SqlLimitFinding> findings)
    {
        foreach (var c in links)
        {
            var name = $"{c.DatabaseName}.{c.SchemaName}.{c.TableName}.{c.ColumnName}";
            var when = c.ProjectedExhaustionUtc is { } t
                ? $", projected to run out on {t.ToString("yyyy-MM-dd", Inv)}"
                : string.Empty;
            findings.Add(new(
                SqlLimitKind.IdentityColumn,
                name,
                c.PercentUsed,
                new("identity values", 100, "percent", "the projection get_identity_capacity makes"),
                c.AtLimit,
                Untested: false,
                $"The identity column {name} is {c.PercentUsed.ToString("0.##", Inv)}% used{when} (from get_identity_capacity).",
                null,
                null,
                c.ProjectedExhaustionUtc));
        }
    }

    private static string Describe(SqlServerEditionInfo e) =>
        e.Platform switch
        {
            PerfCastPlatform.SqlServer => $"SQL Server major version {(e.MajorVersion?.ToString(Inv) ?? "unknown")} edition {e.Edition ?? "unknown"}",
            PerfCastPlatform.AzureSqlDatabase => $"Azure SQL Database tier {e.Edition ?? "unknown"}",
            _ => $"Azure SQL Managed Instance tier {e.Edition ?? "unknown"}",
        };

    /// <summary>Database names in a sentence: up to five by name, then how many more.</summary>
    private static string Names(List<string> names)
    {
        const int Shown = 5;
        var head = names.Take(Shown).ToList();
        var listed = head.Count == 1
            ? head[0]
            : string.Join(", ", head.Take(head.Count - 1)) + (names.Count > Shown ? ", " : " and ") + head[^1];
        return names.Count > Shown
            ? $"{listed} and {(names.Count - Shown).ToString("N0", Inv)} more"
            : listed;
    }

    /// <summary>
    /// A computed count or size rounded to 6 decimals, before it is compared with a limit or rounded up to a whole count. A product or
    /// sum of doubles can land a hair over a whole number (800 x 1.1 is 880.0000000000001, 0.4 x 24 x 2.5 is 24.000000000000004) or a
    /// hair under one (45 x 1.4 is 62.99999999999999, 9.98 + 8,235.22 + 1,994.8 is 10239.999999999998). Unrounded, a count that only
    /// meets a cap could read one more and cross it, or fall short of a max it meets while its sentence shows the max. The round moves a
    /// value by at most 5e-7. For the inputs settled here, a sum of sizes to 2 decimals and a CPU need rounded up to a whole count, a
    /// true value that is not whole is at least 0.01 from a whole limit, so the round never carries it onto one. It is not a rule for
    /// any double: a true 62.9999996 would be carried to 63, which is why worker threads compare an exact decimal product instead.
    /// </summary>
    private static double Settled(double x) => Math.Round(x, 6);

    /// <summary>The whole count at or above a computed one, rounded by <see cref="Settled"/> first.</summary>
    private static double CeilingOf(double x) => Math.Ceiling(Settled(x));

    private static string Count(int n, string unit) => n.ToString("N0", Inv) + " " + unit + (n == 1 ? string.Empty : "s");

    private static string N(double n) => n.ToString("N0", Inv);

    /// <summary>A need in logical CPUs, singular at 1.</summary>
    private static string Cpus(double n) => N(n) + (n == 1d ? " logical CPU" : " logical CPUs");

    private static string Capital(string s) => s.Length == 0 ? s : char.ToUpperInvariant(s[0]) + s[1..];

    private static string Multiplier(double m) => CpuHeadroomEngine.ShownMultiplier(m).ToString("0.###############", Inv) + "x";

    private static string Mb(double mb) => mb.ToString("N0", Inv) + " MB";

    /// <summary>
    /// A size and the limit it is stated against, as the sentence prints them. A size that reaches the limit prints both in whole MB,
    /// rounded away from zero. A size under it whose whole MB rounds under the limit's prints the same way, so 100.125 MB of a 100.5 MB
    /// file reads 100 MB of 101 MB. Else it is floored and the limit rounded at the fewest decimals (whole MB first, up to 6) at which the printed size is under
    /// the printed limit, so an uncrossed size never prints as its limit at any size: 10,239.6 MB of a 10,240 MB cap reads 10,239 MB of
    /// 10,240 MB, and 100.12 MB of a 100.25 MB file reads 100.1 MB of 100.3 MB. A size within a millionth of a MB of its limit, under a
    /// byte, is the one case that prints equal. The comparison is the finding's own (size at or over the limit), and a computed size is
    /// passed after <see cref="Settled"/>, so a sum a hair under a cap it meets still prints as the cap.
    /// </summary>
    private static (string Size, string Limit) MbShown(double mb, double limit)
    {
        // #11073: whole MB round away from zero on both sides, as the storage section prints a file's size, so one file reads one size
        // across the reply, and the limit prints as the value it is compared to. Away from zero never orders two values the other way,
        // so a crossed size never prints under its limit.
        var rounded = Math.Round(Settled(mb), MidpointRounding.AwayFromZero);
        var limitRounded = Math.Round(limit, MidpointRounding.AwayFromZero);
        if (mb >= limit)
        {
            return (Mb(rounded), Mb(limitRounded));
        }

        // A size whose whole MB rounds under the limit's prints rounded. Only a size that would round to its limit or past it is floored.
        if (rounded < limitRounded)
        {
            return (Mb(rounded), Mb(limitRounded));
        }

        for (var decimals = 0; ; decimals++)
        {
            var scale = Math.Pow(10, decimals);
            var size = Math.Floor(Settled(mb) * scale) / scale;
            var cap = Math.Round(limit, decimals, MidpointRounding.AwayFromZero);
            if (size < cap || decimals == 6)
            {
                var format = "N" + decimals.ToString(Inv);
                return (size.ToString(format, Inv) + " MB", cap.ToString(format, Inv) + " MB");
            }
        }
    }

    private static string Tb(double mb) => (mb / (1024d * 1024d)).ToString("0.#", Inv) + " TB";
}
