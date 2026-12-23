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
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: the live fact mints its own scratch database through ScratchPostgres and never touches the
   shared store. */

/// <summary>
/// #5633 item 14: the managed runtime's worker sizing must cover every TimescaleDB policy job a migrated store
/// holds, because after any downtime every job is overdue at the next start and each one asks for its own
/// background worker at once. Measured on a rig: 142 jobs against the old 74 slots (hypertables + 2) logged 61-68
/// "out of background workers" launch failures at one restart. The sizing is RAM-bound (16 slots per GB) between that
/// floor and a ceiling of every job the schema can create. The pure pin holds the formula; the live fact
/// holds the ceiling to the real job count, so a new collector or aggregate that adds policy jobs faster than
/// the formula grows fails here instead of in a field restart.
/// </summary>
public sealed class JobCountWithinWorkerSizingTests
{
    private const long Gb = 1024L * 1024 * 1024;

    /// <summary>
    /// The formula, pinned at 4, 8 and 16 GB hosts for the schema as measured in #5633 (72 hypertables, 29 aggregates; the live test below holds the real counts, 30 aggregates since V259) and at
    /// the empty store. workers = clamp(16 x GB, hypertables + 2, hypertables + 3 x aggregates + 2 + 16).
    /// </summary>
    [Fact]
    public void DeriveWorkerSettings_IsRamBoundedBetweenTheFloorAndTheJobCeiling()
    {
        Assert.Equal(16, DarlingManagedPostgres.WorkerSlotsPerGb);
        Assert.Equal(3, DarlingManagedPostgres.PolicyJobsPerContinuousAggregate);
        Assert.Equal(2, DarlingManagedPostgres.NonObjectPolicyJobs);
        Assert.Equal(16, DarlingManagedPostgres.WorkerSlotHeadroom);

        /* 4 GB: 64 is under the floor, so the old sizing (and its retried launches) stays. */
        var at4 = DarlingManagedPostgres.DeriveWorkerSettings(72, 29, 4 * Gb);
        Assert.Equal(74, at4.MaxBackgroundWorkers);
        Assert.Equal(85, at4.MaxWorkerProcesses);

        var at8 = DarlingManagedPostgres.DeriveWorkerSettings(72, 29, 8 * Gb);
        Assert.Equal(128, at8.MaxBackgroundWorkers);
        Assert.Equal(139, at8.MaxWorkerProcesses);

        /* 16 GB: 256 would be past every job the schema can create (72 + 3 x 29 + 2 + 16 = 177). */
        var at16 = DarlingManagedPostgres.DeriveWorkerSettings(72, 29, 16 * Gb);
        Assert.Equal(177, at16.MaxBackgroundWorkers);
        Assert.Equal(188, at16.MaxWorkerProcesses);
        Assert.Equal(177, DarlingManagedPostgres.DeriveWorkerCeiling(72, 29));

        /* The ceiling counts aggregates: one more aggregate adds up to three jobs and so three slots. */
        Assert.Equal(180, DarlingManagedPostgres.DeriveWorkerSettings(72, 30, 16 * Gb).MaxBackgroundWorkers);

        /* The floor is the pre-#5633 shape, and the empty store never goes below 2 + headroom. */
        Assert.Equal(DarlingManagedPostgres.DeriveWorkerFloor(72), at4);
        Assert.Equal(2, DarlingManagedPostgres.DeriveWorkerFloor(0).MaxBackgroundWorkers);
        Assert.Equal(18, DarlingManagedPostgres.DeriveWorkerSettings(0, 0, 8 * Gb).MaxBackgroundWorkers);

        /* Never below the floor, never above the ceiling, whatever the RAM (a 1 GB host and a 1 TB host). */
        foreach (var ram in new[] { 1 * Gb, 2 * Gb, 4 * Gb, 6 * Gb, 8 * Gb, 11 * Gb, 12 * Gb, 64 * Gb, 1024 * Gb })
        {
            var w = DarlingManagedPostgres.DeriveWorkerSettings(72, 29, ram);
            Assert.InRange(w.MaxBackgroundWorkers, 74, 177);
            Assert.Equal(3 + w.MaxBackgroundWorkers + 8, w.MaxWorkerProcesses);
        }

        /* The burst bound the factor exists for: at 15 MB a backend (the review's figure, above the 4-6 MB
           measured) a full burst of RAM-bound slots stays under a quarter of the host. */
        foreach (var gb in new[] { 8L, 12L, 16L })
        {
            var jobBackends = DarlingManagedPostgres.DeriveWorkerSettings(72, 29, gb * Gb).MaxBackgroundWorkers - 1;
            Assert.True(jobBackends * 15L * 1024 * 1024 <= gb * Gb / 4,
                $"at {gb} GB the RAM-bound slots must keep the burst under a quarter of RAM");
        }
    }

    /// <summary>
    /// #10226: the V331 rung adds the io sample-count children, each a continuous aggregate with its own policy jobs, so the worker ceiling of a 16 GB host rises by
    /// <see cref="DarlingManagedPostgres.PolicyJobsPerContinuousAggregate"/> slots per child. A store whose conf was written before the rung keeps its fingerprint (RAM and hypertables)
    /// and holds the older worker numbers, so the stale-content half of <see cref="DarlingManagedPostgres.ShouldAppendHardwareSizing"/> replaces the block at the next start and
    /// the store runs with a slot for every job it now has. The live test beside this one holds the ceiling to the real job count.
    /// </summary>
    [Fact]
    public void AStoreWhoseWorkerBlockPredatesTheIoChildren_IsRewrittenAtTheNextStart_WithASlotForEachNewJob()
    {
        var children = IoHourlySampleCounts.Pairs.Length;
        Assert.Equal(2, children);

        var quantizedRam = 16 * Gb;
        const int hypertables = 72;
        var current = DarlingManagedPostgres.DeriveWorkerSettings(hypertables, quantizedRam);
        var before = DarlingManagedPostgres.DeriveWorkerSettings(hypertables, TimescaleSupport.ContinuousAggregateCount - children, quantizedRam);
        Assert.Equal(children * DarlingManagedPostgres.PolicyJobsPerContinuousAggregate, current.MaxBackgroundWorkers - before.MaxBackgroundWorkers);

        var currentBlock = DarlingManagedPostgres.BuildHardwareSizingConfAppend(quantizedRam, hypertables);
        var olderBlock = currentBlock
            .Replace($"timescaledb.max_background_workers = {current.MaxBackgroundWorkers}\n", $"timescaledb.max_background_workers = {before.MaxBackgroundWorkers}\n", StringComparison.Ordinal)
            .Replace($"max_worker_processes = {current.MaxWorkerProcesses}\n", $"max_worker_processes = {before.MaxWorkerProcesses}\n", StringComparison.Ordinal);
        Assert.NotEqual(currentBlock, olderBlock);

        var fingerprint = DarlingManagedPostgres.BuildHardwareFingerprint(quantizedRam, hypertables);
        Assert.False(DarlingManagedPostgres.ShouldAppendHardwareSizing("# conf\n" + currentBlock, true, fingerprint, currentBlock));
        Assert.True(DarlingManagedPostgres.ShouldAppendHardwareSizing("# conf\n" + olderBlock, true, fingerprint, currentBlock));

        var healed = DarlingManagedPostgres.ReplaceOrAppendHardwareSizingBlock("# conf\n" + olderBlock, currentBlock);
        Assert.Contains($"timescaledb.max_background_workers = {current.MaxBackgroundWorkers}\n", healed, StringComparison.Ordinal);
        Assert.DoesNotContain($"timescaledb.max_background_workers = {before.MaxBackgroundWorkers}\n", healed, StringComparison.Ordinal);
    }

    /// <summary>
    /// A store built by the real migrations and every startup convergence step that creates jobs carries no
    /// more policy jobs than the sizing leaves room for, with one slot kept for the database's scheduler.
    /// </summary>
    [Fact]
    public async Task MigratedStore_PolicyJobCount_FitsTheManagedWorkerSizing_AgainstDevPostgres()
    {
        var baseConnectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(baseConnectionString),
            "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live policy-job count test.");

        var ct = TestContext.Current.CancellationToken;

        await using var scratch = await ScratchPostgres.CreateAsync(baseConnectionString!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await PgMigrations.MigrateAsync(connection, ct);
        Assert.True(await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct),
            "TimescaleDB must be available on CI for the policy-job count test");

        /* The same steps DarlingWorker's store-object convergence runs that create jobs. */
        await TimescaleSupport.ConvertToHypertablesAsync(connection, null, ct);
        await TimescaleSupport.ApplyCompressionPolicyAsync(connection, null, ct);
        await TimescaleSupport.EnsureCollectionLogHypertableAsync(connection, null, ct);
        await TimescaleSupport.EnsureContinuousAggregatesAsync(connection, null, ct);
        await TimescaleSupport.EnsureAggregateCompressionAsync(connection, null, ct);
        await TimescaleSupport.EnsureRetentionPoliciesAsync(connection, null, ct);

        await using var command = new NpgsqlCommand("SELECT count(*) FROM timescaledb_information.jobs", connection);
        var jobs = Convert.ToInt32(await command.ExecuteScalarAsync(ct));

        await using var aggregateCommand = new NpgsqlCommand("SELECT count(*) FROM timescaledb_information.continuous_aggregates", connection);
        var aggregates = Convert.ToInt32(await aggregateCommand.ExecuteScalarAsync(ct));
        await using var hypertableCommand = new NpgsqlCommand("SELECT count(*) FROM timescaledb_information.hypertables", connection);
        var hypertables = Convert.ToInt32(await hypertableCommand.ExecuteScalarAsync(ct));

        /* The counts the formula is keyed on are the store's real ones (a new aggregate must move the constant). */
        Assert.Equal(aggregates, TimescaleSupport.ContinuousAggregateCount);
        /* An off-grid hypertable (#8967, the attention table) holds a policy job (#9216) but is not counted in the sizing: the headroom covers it, and the ceiling check below proves it. */
        Assert.Equal(hypertables - CollectorCatalog.All.Count(c => c.CompressionOffGrid), TimescaleSupport.HypertableCount);

        /* The ceiling (what a host with enough RAM gets) covers every real job plus the scheduler, and is not
           loose: within 40 slots of the real count, so a count that outgrows the model or a constant that
           inflates it fails here. */
        var ceiling = DarlingManagedPostgres.DeriveWorkerSettings(
            TimescaleSupport.HypertableCount, TimescaleSupport.ContinuousAggregateCount, 1024L * Gb).MaxBackgroundWorkers;
        Assert.True(jobs > 0, "a migrated store has policy jobs");
        Assert.True(jobs + 1 <= ceiling,
            $"A migrated store holds {jobs} TimescaleDB jobs (+1 scheduler) but the managed ceiling grants {ceiling} background "
            + $"workers for {hypertables} hypertables and {aggregates} aggregates. After any downtime every job is overdue at the next "
            + "start, so the shortfall shows as 'out of background workers' launch failures (#5633 item 14). Raise "
            + "DarlingManagedPostgres.PolicyJobsPerContinuousAggregate, NonObjectPolicyJobs or WorkerSlotHeadroom.");
        /* The model grants the most jobs an aggregate carries (three). The hourly sample-count children (#9960, #10226) are leaves with a refresh and a
           retention policy, two jobs, so each leaves one granted slot unused on top of the 38 the rest of the model leaves (the bound was 40 with two
           children). A bound that follows the child count stays exact: a constant that inflates the ceiling by one slot still fails here. */
        var sampleCountChildren = IntervalHourlySampleCounts.Pairs.Length + IoHourlySampleCounts.Pairs.Length;
        /* Each io daily (#10226) carries one job, its refresh (no compression, no retention), so each leaves two granted slots unused. */
        var ioDailySlack = 2 * TimescaleSupport.IoSupersededDailyRollups.Length;
        /* The freeze (#10226) keeps each interval hourly, its sample-count child and its interval daily as continuous aggregates, so the model still
           grants them their slots, and drops five of their jobs for each io pair: the interval hourly's refresh and compression, the child's refresh, and
           the interval daily's refresh and compression. The hourly and the child keep their retention. Each io pair then leaves five more slots unused. */
        var frozenSlack = 5 * TimescaleSupport.IoSupersededHourlyRollups.Length;
        /* The grant hourly (#11213) carries two jobs, its refresh and its retention (not compressed), so the model's three leave one granted slot unused. */
        var grantHourlySlack = 1;
        /* The pick hourly (#11213) is the same shape, a refresh and a retention job, so it leaves one more. */
        var pickHourlySlack = 1;
        /* The server hourly (#12860) carries a refresh and a retention job too, one more. */
        var serverHourlySlack = 1;
        var allowedSlack = 38 + sampleCountChildren + ioDailySlack + frozenSlack + grantHourlySlack + pickHourlySlack + serverHourlySlack;
        Assert.True(ceiling - (jobs + 1) <= allowedSlack,
            $"The worker ceiling {ceiling} is more than {allowedSlack} slots above the {jobs} jobs (+1 scheduler) a migrated store holds; "
            + "lower the per-aggregate or headroom constants so the ceiling stays a measured bound.");

        /* A host big enough for the ceiling gets every job its own worker. */
        Assert.True(DarlingManagedPostgres.DeriveWorkerSettings(TimescaleSupport.HypertableCount, 16 * Gb).MaxBackgroundWorkers >= jobs + 1);
    }
}
