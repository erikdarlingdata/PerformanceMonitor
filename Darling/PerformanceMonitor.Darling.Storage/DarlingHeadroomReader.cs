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
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using NpgsqlTypes;
using PerformanceMonitor.Analysis.PerfCast;
using PerformanceMonitor.Common;

namespace PerformanceMonitor.Darling.Storage;

/// <summary>
/// What the PerfCast CPU projection reads for one server (#10524): hourly CPU from the minute samples, the CPU count samples under
/// the CpuAttribution count rule, and hourly Batch Requests/sec.
/// <list type="bullet">
/// <item><see cref="CpuCountSource"/> is "cpu_count" (cpu_scheduler_stats, one value per collection), "server_properties" (the
/// server_properties cpu_count captures, when the window has no cpu_scheduler_stats row), "vcore_count" (an Azure SQL Database,
/// where the stored cpu_count is the schedulers it can see and its service objective's vCores are what it is given), or null when
/// no count applies (an Azure SQL Database whose newest capture names no vCores, a DTU-model objective or an elastic pool, or no
/// count collected).</item>
/// <item><see cref="LoadCollectionsWithoutInterval"/> counts the load collections left out of Batch Requests/sec because they carry
/// no sample interval (rows written before the interval column).</item>
/// <item><see cref="ClockCaptures"/> are the server_properties captures' UTC offset and time zone id over the window, the same
/// captures as the count series (#10588), so the projection keys its hours on the server's local clock. When the count series'
/// seed before the window has no offset, the newest capture before the window that has one comes first (#10629).</item>
/// </list>
/// </summary>
public sealed record HeadroomCpuRead(
    IReadOnlyList<CpuHourSample> CpuHours,
    IReadOnlyList<CpuCountSample> CpuCounts,
    IReadOnlyList<LoadHourSample> LoadHours,
    string? CpuCountSource,
    int? EngineEdition,
    int LoadCollectionsWithoutInterval,
    bool LoadSourceMissing,
    IReadOnlyList<ServerClockCapture>? ClockCaptures = null)
{
    /// <summary>
    /// The read's own assumptions, which <c>get_headroom_projection</c> and the Viewer's PerfCast tab both list after the engine's
    /// (#10529), in this order: cpu_count_source (an Azure SQL Database's vcore_count, or no count on a DTU-model objective or an elastic
    /// pool), load_without_interval (load collections left out of Batch Requests/sec) and load_source_missing (no hourly Batch
    /// Requests/sec, so no queries multiplier). Empty when none applies.
    /// </summary>
    public IReadOnlyList<PerfCastAssumption> ReadAssumptions()
    {
        var assumptions = new List<PerfCastAssumption>();
        if (CpuCountSource == "vcore_count")
            assumptions.Add(new("cpu_count_source", "On an Azure SQL Database the CPU count is the vcore_count its service objective gives it, not the schedulers it can see."));
        else if (CpuCountSource is null && ServerHardwareScope.HardwareIsTheHosts(EngineEdition))
            assumptions.Add(new("cpu_count_source", "The service objective names no vCores (a DTU-model objective or an elastic pool), so no CPU count applies."));
        if (LoadCollectionsWithoutInterval > 0)
            assumptions.Add(new("load_without_interval", string.Create(CultureInfo.InvariantCulture, $"{LoadCollectionsWithoutInterval} load collections carry no sample interval and are left out of Batch Requests/sec.")));
        if (LoadSourceMissing)
            assumptions.Add(new("load_source_missing", "The store has no hourly Batch Requests/sec, so the queries multiplier is not offered."));
        return assumptions;
    }
}

/// <summary>
/// The store read behind <c>get_headroom_projection</c> (#10524): one server's minute CPU aggregated to hours in the store, its CPU
/// count samples and its hourly Batch Requests/sec, inside [start, end). CPU and CPU counts come from the raw tables. Batch
/// Requests/sec comes from the per-collection <c>perfmon_interval_baseline</c> view (a continuous aggregate on TimescaleDB, a plain
/// view without it), and a store without that view answers with no load source.
/// <para>A window that does not start on the hour has a partial first and last hour: each holds only the samples inside
/// [start, end), and counts, like every hour, only when 30 distinct minutes of it were sampled.</para>
/// </summary>
public static partial class DarlingHeadroomReader
{
    /// <summary>Hourly CPU by sample time (<c>sample_time_utc</c>, else <c>collection_time</c> on rows written before that column):
    /// the distinct sampled minutes in each hour, their mean and their continuous 95th percentile (percentile_cont, the same as
    /// <see cref="CpuHourSample.FromMinutes"/>). A ring-buffer catch-up collection lands its minutes in the hours they were sampled,
    /// and Azure SQL Database's 15 second rows count once per minute. Only rows collected before the window end are read, and the
    /// collection_time floor two hours under the start keeps the read on the window's chunks.</summary>
    internal const string CpuHoursSql = @"
SELECT
    date_trunc('hour', coalesce(u.sample_time_utc, u.collection_time)) AS hour_utc,
    count(DISTINCT date_trunc('minute', coalesce(u.sample_time_utc, u.collection_time)))::integer AS sampled_minutes,
    avg(u.sqlserver_cpu_utilization)::double precision AS mean_percent,
    percentile_cont(0.95) WITHIN GROUP (ORDER BY u.sqlserver_cpu_utilization)::double precision AS p95_percent
FROM collect.cpu_utilization_stats AS u
WHERE u.server_id = $1
AND   u.collection_time >= $2 - interval '2 hours'
AND   u.collection_time < $3
AND   coalesce(u.sample_time_utc, u.collection_time) >= $2
AND   coalesce(u.sample_time_utc, u.collection_time) < $3
AND   u.sqlserver_cpu_utilization IS NOT NULL
GROUP BY date_trunc('hour', coalesce(u.sample_time_utc, u.collection_time))
ORDER BY hour_utc";

    /// <summary>The hours <see cref="CpuHoursSql"/> returns and nothing else (#11404): the same rows by the same WHERE, one row per hour
    /// holding a non-null SQL Server CPU sample, with no minute count, mean or percentile. A caller that needs only the hours, the
    /// plan_risk ranking, reads them beside the CPU hours instead of after them, and its hour set is the CPU hours' by construction.</summary>
    internal const string CpuSampleHoursSql = @"
SELECT DISTINCT
    date_trunc('hour', coalesce(u.sample_time_utc, u.collection_time)) AS hour_utc
FROM collect.cpu_utilization_stats AS u
WHERE u.server_id = $1
AND   u.collection_time >= $2 - interval '2 hours'
AND   u.collection_time < $3
AND   coalesce(u.sample_time_utc, u.collection_time) >= $2
AND   coalesce(u.sample_time_utc, u.collection_time) < $3
AND   u.sqlserver_cpu_utilization IS NOT NULL
ORDER BY hour_utc";

    /// <summary>One CPU count per collection, every collection inside [start, end) and the newest one before start. The newest one
    /// before start is carried only when the window holds a collection of its own (<see cref="ReadAsync"/> drops it otherwise), so
    /// the hours before the window's first collection carry the count the server had going in, and a window with no collection
    /// (that collector off or failing) is counted from the server_properties captures. A collection written before #5710 can be
    /// split over several rows, so the highest of them stands for it.</summary>
    internal const string CpuCountsSql = @"
SELECT
    s.collection_time,
    max(s.cpu_count)::integer AS cpu_count
FROM collect.cpu_scheduler_stats AS s
WHERE s.server_id = $1
AND   s.collection_time >= coalesce(
          (SELECT max(s2.collection_time) FROM collect.cpu_scheduler_stats AS s2 WHERE s2.server_id = $1 AND s2.collection_time < $2 AND s2.cpu_count > 0),
          $2)
AND   s.collection_time < $3
AND   s.cpu_count > 0
GROUP BY s.collection_time
ORDER BY s.collection_time";

    /// <summary>The server's newest properties capture before the window end: the engine edition the count rule needs.</summary>
    internal const string PropertiesSql = @"
SELECT
    p.engine_edition
FROM collect.server_properties AS p
WHERE p.server_id = $1
AND   p.collection_time < $2
ORDER BY p.collection_time DESC
LIMIT 1";

    /// <summary>The properties series: every capture inside [start, end) and the newest one before start, oldest first, with its
    /// vCores and its cpu_count, so a vCore scale or a CPU count change inside the window is a count change, and its UTC offset
    /// and time zone id, so each hour takes the offset in effect at it (#10588).</summary>
    internal const string PropertiesSeriesSql = @"
SELECT
    p.collection_time,
    p.vcore_count,
    p.cpu_count::integer AS cpu_count,
    p.utc_offset_minutes,
    p.time_zone_id
FROM collect.server_properties AS p
WHERE p.server_id = $1
AND   p.collection_time >= coalesce(
          (SELECT max(p2.collection_time) FROM collect.server_properties AS p2 WHERE p2.server_id = $1 AND p2.collection_time < $2),
          $2)
AND   p.collection_time < $3
ORDER BY p.collection_time";

    /// <summary>The newest capture before start with a UTC offset (#10629). The properties series' seed is the newest capture
    /// before start, which the count rule needs whatever its offset, so a seed with no offset would leave the hours before the
    /// window's first offset to the oldest capture inside it. This one seeds the clock in its place.</summary>
    internal const string ClockSeedSql = @"
SELECT
    p.collection_time,
    p.utc_offset_minutes,
    p.time_zone_id
FROM collect.server_properties AS p
WHERE p.server_id = $1
AND   p.collection_time < $2
AND   p.utc_offset_minutes IS NOT NULL
ORDER BY p.collection_time DESC
LIMIT 1";

    /// <summary>Hourly Batch Requests/sec from the per-collection baseline: the hour's summed delta over its summed sample
    /// interval, over the collections inside [start, end). The bucket bounds keep the read on the window's chunks. A collection
    /// with no interval is left out of the rate and counted.</summary>
    internal const string LoadHoursSql = @"
SELECT
    b.bucket AS hour_utc,
    (sum(b.delta_cntr_value) FILTER (WHERE b.sample_interval_seconds IS NOT NULL))::double precision
        / nullif(sum(b.sample_interval_seconds) FILTER (WHERE b.sample_interval_seconds IS NOT NULL), 0) AS batch_requests_per_second,
    (count(*) FILTER (WHERE b.sample_interval_seconds IS NULL))::integer AS without_interval
FROM collect.perfmon_interval_baseline AS b
WHERE b.server_id = $1
AND   b.bucket >= date_trunc('hour', $2)
AND   b.bucket < $3
AND   b.collection_time >= $2
AND   b.collection_time < $3
GROUP BY b.bucket
ORDER BY b.bucket";

    /// <summary>Test seam (#11404): runs just before the load hours read, which starts with the CPU hours read, with the token the
    /// read takes, so a test can hold it. Unset in production.</summary>
    internal static readonly AsyncLocal<Func<CancellationToken, Task>?> TestOnlyBeforeLoadHoursRead = new();

    /// <summary>Test seam (#11404): runs just before the CPU hours read, the CPU counts read, the properties read, the properties
    /// series read and the clock seed read, with the statement's text (<see cref="CpuHoursSql"/>, <see cref="CpuCountsSql"/>,
    /// <see cref="PropertiesSql"/>, <see cref="PropertiesSeriesSql"/>, <see cref="ClockSeedSql"/>) and the token the read takes, once
    /// the statement holds its slot (<see cref="StatementSlots"/>), so a test can hold one and see which of the others start while it
    /// is held. Unset in production.</summary>
    internal static readonly AsyncLocal<Func<string, CancellationToken, Task>?> TestOnlyBeforeRead = new();

    /// <summary>Test seam (#11404): called with each statement's text and its <see cref="StatementPhase"/> as the statement asks for
    /// its slot, holds it and gives it back, so a test counts the statements open at once. Unset in production.</summary>
    internal static readonly AsyncLocal<Action<string, StatementPhase>?> TestOnlyStatementPhase = new();

    /// <summary>The steps of one statement of <see cref="ReadAsync(NpgsqlDataSource, int, DateTime, DateTime, int, Action{IReadOnlyList{CpuHourSample}}?, int, CancellationToken)"/>
    /// through its slot.</summary>
    internal enum StatementPhase
    {
        /// <summary>The statement asks for a slot.</summary>
        Requested,

        /// <summary>The statement holds its slot: its connection is open from here to <see cref="Closed"/>.</summary>
        Opened,

        /// <summary>The statement ended and gave its slot back.</summary>
        Closed,
    }

    /// <summary>The most statements <see cref="ReadAsync(NpgsqlDataSource, int, DateTime, DateTime, int, Action{IReadOnlyList{CpuHourSample}}?, int, CancellationToken)"/>
    /// runs at once with every read started together: the CPU hours, the CPU counts, the properties (then its series) and the load
    /// reads. A caller that counts the connections it opens holds this many, or fewer through the parallelism it passes.</summary>
    public const int FullParallelism = 4;

    /// <summary>The slots a read's statements run in (#11404): at most <see cref="Width"/> statements are open at once, each holding one
    /// pooled connection from its first command to its last row. A waiting statement starts as an earlier one ends, in the order the
    /// statements asked. A slot is held for one statement only, never while a statement waits on another read, so no order of
    /// statements can wait on itself.</summary>
    private sealed class StatementSlots(int width) : IDisposable
    {
        private readonly SemaphoreSlim _slots = new(width, width);

        public async Task<T> RunAsync<T>(string sql, Func<Task<T>> statement, CancellationToken token)
        {
            var phase = TestOnlyStatementPhase.Value;
            phase?.Invoke(sql, StatementPhase.Requested);
            await _slots.WaitAsync(token);
            try
            {
                phase?.Invoke(sql, StatementPhase.Opened);
                return await statement();
            }
            finally
            {
                phase?.Invoke(sql, StatementPhase.Closed);
                _slots.Release();
            }
        }

        public void Dispose() => _slots.Dispose();
    }

    /// <summary>Reads one server's CPU, CPU counts and load inside [<paramref name="start"/>, <paramref name="end"/>) with the statements
    /// started together (<see cref="FullParallelism"/> at once).</summary>
    public static Task<HeadroomCpuRead> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int commandTimeoutSeconds,
        CancellationToken cancellationToken = default) =>
        ReadAsync(postgres, serverId, start, end, commandTimeoutSeconds, null, FullParallelism, cancellationToken);

    /// <summary>Reads one server's CPU, CPU counts and load inside [<paramref name="start"/>, <paramref name="end"/>) with the statements
    /// started together (<see cref="FullParallelism"/> at once). See the overload with a parallelism.</summary>
    public static Task<HeadroomCpuRead> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int commandTimeoutSeconds,
        Action<IReadOnlyList<CpuHourSample>>? afterCpuHours, CancellationToken cancellationToken) =>
        ReadAsync(postgres, serverId, start, end, commandTimeoutSeconds, afterCpuHours, FullParallelism, cancellationToken);

    /// <summary>Reads one server's CPU, CPU counts and load inside [<paramref name="start"/>, <paramref name="end"/>). The CPU hours
    /// read, the CPU counts read (<see cref="ReadCpuCountsAsync(NpgsqlDataSource, int, DateTime, DateTime, int, int, CancellationToken)"/>)
    /// and the load read start together (#11404): none takes another's rows, and the CPU counts read is the longest. The clock seed read
    /// follows the counts read, which holds the capture it needs.
    /// <paramref name="parallelism"/> is the most statements open at once, so a caller that counts the connections it opens (a gate, a
    /// semaphore, a pool of its own) passes the number it reserved: <see cref="FullParallelism"/> starts the four reads together, and a
    /// smaller number starts that many in the order hours, counts, properties, load and runs each of the others as an earlier one ends.
    /// At 1 the statements run one after another. A number outside 1 to <see cref="FullParallelism"/> is taken as the nearest of them.
    /// The rows are the same at every width.
    /// <paramref name="afterCpuHours"/> is called with the CPU hours the moment their read ends, whether or not the counts and load reads
    /// have, so a caller whose work needs only those hours starts it then. It runs on the read's own flow, so it starts work and returns.
    /// The reads still running when one fails or the caller cancels are cancelled and awaited before the call ends, so no command of
    /// the read outlives it.</summary>
    public static async Task<HeadroomCpuRead> ReadAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int commandTimeoutSeconds,
        Action<IReadOnlyList<CpuHourSample>>? afterCpuHours, int parallelism, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        using var slots = new StatementSlots(Math.Clamp(parallelism, 1, FullParallelism));
        using var own = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var token = own.Token;
        var hoursTask = ReadCpuHoursAsync(postgres, serverId, start, end, commandTimeoutSeconds, slots, token);
        var countsTask = ReadCpuCountsAsync(postgres, serverId, start, end, commandTimeoutSeconds, slots, token);
        var loadTask = ReadLoadHoursAsync(postgres, serverId, start, end, commandTimeoutSeconds, slots, token);
        try
        {
            var hours = await hoursTask;
            afterCpuHours?.Invoke(hours);

            var (counts, source, engineEdition, clock) = await countsTask;

            /* #10629: a seed with no offset is skipped for the clock, and the newest capture before start that has one seeds it. */
            if (clock.Count > 0 && clock[0].CapturedAtUtc < start && clock[0].UtcOffsetMinutes is null)
            {
                await slots.RunAsync(ClockSeedSql, async () =>
                {
                    if (TestOnlyBeforeRead.Value is { } before)
                    {
                        await before(ClockSeedSql, token);
                    }

                    await using var command = postgres.CreateCommand(ClockSeedSql);
                    command.CommandTimeout = commandTimeoutSeconds;
                    command.Parameters.AddWithValue(serverId);
                    command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
                    await using var reader = await command.ExecuteReaderAsync(token);
                    if (await reader.ReadAsync(token))
                    {
                        clock.Insert(0, new ServerClockCapture(
                            DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc), reader.GetInt32(1), reader.IsDBNull(2) ? null : reader.GetString(2)));
                    }

                    return true;
                }, token);
            }

            var (load, withoutInterval, loadMissing) = await loadTask;
            return new HeadroomCpuRead(hours, counts, load, source, engineEdition, withoutInterval, loadMissing, clock);
        }
        finally
        {
            /* A read that failed or a cancel that came in leaves the others running: end them and observe their outcome. */
            if (!(hoursTask.IsCompleted && countsTask.IsCompleted && loadTask.IsCompleted))
            {
                await own.CancelAsync();
            }

            await Task.WhenAll(hoursTask, countsTask, loadTask).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    /// <summary>The CPU hours read of <see cref="ReadAsync(NpgsqlDataSource, int, DateTime, DateTime, int, Action{IReadOnlyList{CpuHourSample}}?, CancellationToken)"/>.</summary>
    private static Task<List<CpuHourSample>> ReadCpuHoursAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int commandTimeoutSeconds, StatementSlots slots, CancellationToken cancellationToken) =>
        slots.RunAsync(CpuHoursSql, async () =>
        {
            if (TestOnlyBeforeRead.Value is { } before)
            {
                await before(CpuHoursSql, cancellationToken);
            }

            var hours = new List<CpuHourSample>();
            await using var command = Command(postgres, CpuHoursSql, serverId, start, end, commandTimeoutSeconds);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                hours.Add(new CpuHourSample(
                    DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc),
                    reader.GetInt32(1),
                    reader.GetDouble(2),
                    reader.GetDouble(3)));
            }

            return hours;
        }, cancellationToken);

    /// <summary>The hours <see cref="CpuHoursSql"/> returns, oldest first, from <see cref="CpuSampleHoursSql"/> (#11404): every hour of
    /// [<paramref name="start"/>, <paramref name="end"/>) that holds a SQL Server CPU sample, whatever its sampled minutes.</summary>
    internal static async Task<List<DateTime>> ReadCpuSampleHoursAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int commandTimeoutSeconds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        var hours = new List<DateTime>();
        await using var command = Command(postgres, CpuSampleHoursSql, serverId, start, end, commandTimeoutSeconds);
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);
        while (await reader.ReadAsync(cancellationToken))
        {
            hours.Add(DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc));
        }

        return hours;
    }

    /// <summary>The load hours read of <see cref="ReadAsync(NpgsqlDataSource, int, DateTime, DateTime, int, Action{IReadOnlyList{CpuHourSample}}?, CancellationToken)"/>:
    /// the hourly Batch Requests/sec, the load collections with no sample interval, and whether the store has no load source.</summary>
    private static Task<(List<LoadHourSample> Load, int WithoutInterval, bool LoadMissing)> ReadLoadHoursAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int commandTimeoutSeconds, StatementSlots slots, CancellationToken cancellationToken) =>
        slots.RunAsync(LoadHoursSql, async () =>
        {
            var load = new List<LoadHourSample>();
            int withoutInterval = 0;
            bool loadMissing = false;
            try
            {
                if (TestOnlyBeforeLoadHoursRead.Value is { } beforeLoadHours)
                {
                    await beforeLoadHours(cancellationToken);
                }

                await using var command = Command(postgres, LoadHoursSql, serverId, start, end, commandTimeoutSeconds);
                await using var reader = await command.ExecuteReaderAsync(cancellationToken);
                while (await reader.ReadAsync(cancellationToken))
                {
                    withoutInterval += reader.GetInt32(2);
                    if (!reader.IsDBNull(1))
                    {
                        load.Add(new LoadHourSample(DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc), reader.GetDouble(1)));
                    }
                }
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UndefinedTable)
            {
                /* A store whose baseline supply was never set up has no load source: the projection runs without the multiplier. */
                loadMissing = true;
            }

            return (load, withoutInterval, loadMissing);
        }, cancellationToken);

    /// <summary>
    /// The CPU count read over [<paramref name="start"/>, <paramref name="end"/>), shared by the projection and the PerfCast resize read
    /// (#10534), so both rule the same samples: the cpu_scheduler_stats counts, the engine edition of the newest properties capture, the
    /// properties series and <see cref="ApplyCountRule"/>. Also returns the series' clock captures, unseeded. The counts read and the
    /// properties read start together (#11404), and the series read starts when the properties read ends: it keeps the vCores only on
    /// an engine whose hardware is the host's, which the properties read's engine edition says. At most two of its statements are
    /// open at once, and at most <paramref name="parallelism"/> (the counts read, then the properties read, then the series read when
    /// it is 1). The statements still running when one fails or the caller cancels are cancelled and awaited before the call ends.
    /// </summary>
    internal static async Task<(IReadOnlyList<CpuCountSample> Counts, string? Source, int? EngineEdition, List<ServerClockCapture> Clock)> ReadCpuCountsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int commandTimeoutSeconds, int parallelism, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(postgres);
        using var slots = new StatementSlots(Math.Clamp(parallelism, 1, FullParallelism));
        return await ReadCpuCountsAsync(postgres, serverId, start, end, commandTimeoutSeconds, slots, cancellationToken);
    }

    /// <summary><see cref="ReadCpuCountsAsync(NpgsqlDataSource, int, DateTime, DateTime, int, int, CancellationToken)"/> with every statement
    /// started together.</summary>
    internal static Task<(IReadOnlyList<CpuCountSample> Counts, string? Source, int? EngineEdition, List<ServerClockCapture> Clock)> ReadCpuCountsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int commandTimeoutSeconds, CancellationToken cancellationToken) =>
        ReadCpuCountsAsync(postgres, serverId, start, end, commandTimeoutSeconds, FullParallelism, cancellationToken);

    /// <summary>The count read over the <paramref name="slots"/> a caller's read shares.</summary>
    private static async Task<(IReadOnlyList<CpuCountSample> Counts, string? Source, int? EngineEdition, List<ServerClockCapture> Clock)> ReadCpuCountsAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int commandTimeoutSeconds, StatementSlots slots, CancellationToken cancellationToken)
    {
        using var own = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var token = own.Token;
        var samplesTask = ReadCountSamplesAsync(postgres, serverId, start, end, commandTimeoutSeconds, slots, token);
        var propertiesTask = ReadPropertiesAsync(postgres, serverId, start, end, commandTimeoutSeconds, slots, token);
        try
        {
            var samples = await samplesTask;

            /* The collection before start carries its count in only for a window that holds a collection of its own. With none inside
               [start, end) the collector was off or failing, so its last count is stale and the server_properties captures are the count. */
            if (!samples.Exists(s => s.At >= start))
            {
                samples.Clear();
            }

            var (engineEdition, vcores, propertyCounts, clock) = await propertiesTask;
            var (counts, source) = ApplyCountRule(samples, engineEdition, vcores, propertyCounts);
            return (counts, source, engineEdition, clock);
        }
        finally
        {
            if (!(samplesTask.IsCompleted && propertiesTask.IsCompleted))
            {
                await own.CancelAsync();
            }

            await Task.WhenAll(samplesTask, propertiesTask).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    private static Task<List<(DateTime At, int Count)>> ReadCountSamplesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int commandTimeoutSeconds, StatementSlots slots, CancellationToken cancellationToken) =>
        slots.RunAsync(CpuCountsSql, async () =>
        {
            if (TestOnlyBeforeRead.Value is { } before)
            {
                await before(CpuCountsSql, cancellationToken);
            }

            var samples = new List<(DateTime At, int Count)>();
            await using var command = Command(postgres, CpuCountsSql, serverId, start, end, commandTimeoutSeconds);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                samples.Add((DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc), reader.GetInt32(1)));
            }

            return samples;
        }, cancellationToken);

    /// <summary>The newest properties capture's engine edition, then the properties series, one statement open at a time.</summary>
    private static async Task<(int? EngineEdition, List<(DateTime At, int? Vcores)> Vcores, List<(DateTime At, int? CpuCount)> PropertyCounts, List<ServerClockCapture> Clock)> ReadPropertiesAsync(
        NpgsqlDataSource postgres, int serverId, DateTime start, DateTime end, int commandTimeoutSeconds, StatementSlots slots, CancellationToken cancellationToken)
    {
        var engineEdition = await slots.RunAsync(PropertiesSql, async () =>
        {
            if (TestOnlyBeforeRead.Value is { } before)
            {
                await before(PropertiesSql, cancellationToken);
            }

            int? edition = null;
            await using var command = postgres.CreateCommand(PropertiesSql);
            command.CommandTimeout = commandTimeoutSeconds;
            command.Parameters.AddWithValue(serverId);
            command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            if (await reader.ReadAsync(cancellationToken))
            {
                edition = reader.IsDBNull(0) ? null : reader.GetInt32(0);
            }

            return edition;
        }, cancellationToken);

        /* The properties series feeds the count on every engine: the vCores on an Azure SQL Database, and the cpu_count captures when
           the window holds no cpu_scheduler_stats row (that collector off or failing), so a CPU count change still reads as one. */
        var vcores = new List<(DateTime At, int? Vcores)>();
        var propertyCounts = new List<(DateTime At, int? CpuCount)>();
        var clock = new List<ServerClockCapture>();
        bool hostedServer = ServerHardwareScope.HardwareIsTheHosts(engineEdition);
        await slots.RunAsync(PropertiesSeriesSql, async () =>
        {
            if (TestOnlyBeforeRead.Value is { } before)
            {
                await before(PropertiesSeriesSql, cancellationToken);
            }

            await using var command = Command(postgres, PropertiesSeriesSql, serverId, start, end, commandTimeoutSeconds);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken);
            while (await reader.ReadAsync(cancellationToken))
            {
                var at = DateTime.SpecifyKind(reader.GetDateTime(0), DateTimeKind.Utc);
                if (hostedServer)
                {
                    vcores.Add((at, reader.IsDBNull(1) ? null : reader.GetInt32(1)));
                }

                propertyCounts.Add((at, reader.IsDBNull(2) ? null : reader.GetInt32(2)));
                clock.Add(new ServerClockCapture(at, reader.IsDBNull(3) ? null : reader.GetInt32(3), reader.IsDBNull(4) ? null : reader.GetString(4)));
            }

            return true;
        }, cancellationToken);

        return (engineEdition, vcores, propertyCounts, clock);
    }

    /// <summary>
    /// The CPU count rule, CpuAttribution's (<see cref="ServerHardwareScope.OwnCpuCount"/>): the stored cpu_count, except on an Azure
    /// SQL Database, where the count is its vcore_count and a DTU-model objective or an elastic pool has none. On an Azure SQL
    /// Database the properties captures are the count samples, each at its own time, so a vCore scale is a count change whenever
    /// it was captured, and when the newest capture names no vCores (a switch to a DTU-model objective or an elastic pool) no count
    /// applies. On every other engine the cpu_scheduler_stats counts are the samples, and when none is left the properties
    /// captures' cpu_count are.
    /// </summary>
    /// <param name="samples">The cpu_scheduler_stats counts, one per collection, empty when the window holds no collection.</param>
    /// <param name="engineEdition">The engine edition of the newest properties capture.</param>
    /// <param name="vcores">The properties captures' vCores, oldest first (empty off an Azure SQL Database).</param>
    /// <param name="propertyCounts">The properties captures' cpu_count, oldest first, used off an Azure SQL Database when no
    /// cpu_scheduler_stats count is left.</param>
    public static (IReadOnlyList<CpuCountSample> Counts, string? Source) ApplyCountRule(
        IReadOnlyList<(DateTime At, int Count)> samples, int? engineEdition, IReadOnlyList<(DateTime At, int? Vcores)> vcores,
        IReadOnlyList<(DateTime At, int? CpuCount)>? propertyCounts = null)
    {
        ArgumentNullException.ThrowIfNull(samples);
        ArgumentNullException.ThrowIfNull(vcores);
        var counts = new List<CpuCountSample>(Math.Max(samples.Count, vcores.Count));
        if (ServerHardwareScope.HardwareIsTheHosts(engineEdition))
        {
            if (vcores.Count == 0 || vcores[^1].Vcores is not > 0)
            {
                return (counts, null);
            }

            foreach (var (at, v) in vcores)
            {
                if (v is int own && own > 0)
                {
                    counts.Add(new CpuCountSample(at, own));
                }
            }

            return (counts, "vcore_count");
        }

        foreach (var (at, count) in samples)
        {
            if (ServerHardwareScope.OwnCpuCount(engineEdition, count, null) is int own && own > 0)
            {
                counts.Add(new CpuCountSample(at, own));
            }
        }

        if (counts.Count > 0)
        {
            return (counts, "cpu_count");
        }

        foreach (var (at, n) in propertyCounts ?? Array.Empty<(DateTime, int?)>())
        {
            if (n is int own && own > 0)
            {
                counts.Add(new CpuCountSample(at, own));
            }
        }

        return (counts, counts.Count == 0 ? null : "server_properties");
    }

    private static NpgsqlCommand Command(NpgsqlDataSource postgres, string sql, int serverId, DateTime start, DateTime end, int timeoutSeconds)
    {
        var command = postgres.CreateCommand(sql);
        command.CommandTimeout = timeoutSeconds;
        command.Parameters.AddWithValue(serverId);
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(start, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(NpgsqlDbType.Timestamp, DateTime.SpecifyKind(end, DateTimeKind.Unspecified));
        return command;
    }
}
