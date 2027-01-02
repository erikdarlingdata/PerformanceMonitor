/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>Which jobs and which workers the quiesce before an aggregate's drop (#5551) looks at: only the named aggregate's, in this database.</summary>
/* #1776 own-store: every database here is this class's own, made through ScratchPostgres. */
public sealed class AggregateJobQuiesceScopeLiveTests
{
    private const string View = "w14673_target";

    private static readonly TimescaleSupport.AggregateJobQuiesceOptions NoWait = new(TimeSpan.Zero, TimeSpan.FromMilliseconds(50));

    [Fact]
    public async Task TheQuiesce_StopsOnlyTheNamedAggregatesJobs_NotAnotherAggregatesNorOneOfTheSameNameInAnotherSchema()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString(), ct, emptyStore: true);
        await using var connection = await OpenAsync(scratch, ct);
        await ExecAsync(connection, "CREATE SCHEMA w14673_other", ct);
        var target = await CreateAggregateAsync(connection, "collect." + View, ct);
        var sibling = await CreateAggregateAsync(connection, "collect.w14673_sibling", ct);
        var sameName = await CreateAggregateAsync(connection, "w14673_other." + View, ct);

        var hold = await TimescaleSupport.QuiesceContinuousAggregateJobsAsync(connection, View, null, NoWait, ct);

        Assert.False(hold.Skip);
        Assert.Equal(new[] { target }, hold.Unscheduled);
        Assert.False(await IsScheduledAsync(connection, target, ct));
        Assert.True(await IsScheduledAsync(connection, sibling, ct), "another aggregate's job was stopped");
        Assert.True(await IsScheduledAsync(connection, sameName, ct), "the job of another schema's aggregate was stopped");
    }

    /// <summary>Job ids start at the same number in every database, so a worker of another store can carry the same id.</summary>
    [Fact]
    public async Task AWorkerOfAnotherDatabaseWithTheSameJobId_DoesNotHoldTheDrop()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(BaseConnectionString(), ct, emptyStore: true);
        await using var connection = await OpenAsync(scratch, ct);
        var job = await CreateAggregateAsync(connection, "collect." + View, ct);

        await using var otherScratch = await ScratchPostgres.CreateAsync(BaseConnectionString(), ct, emptyStore: true);
        await using var other = await OpenAsync(otherScratch, ct);
        await ScratchPostgres.StartSchedulerAsync(other, ct);
        await ExecAsync(other, "SELECT pg_advisory_lock(14673)", ct);
        await ExecAsync(other, @"
CREATE PROCEDURE collect.w14673_wait(job_id integer, config jsonb) LANGUAGE plpgsql AS $p$
BEGIN
    PERFORM pg_advisory_lock(14673);
END
$p$", ct);
        int otherJob;
        do
        {
            otherJob = await ScalarAsync<int>(other, "SELECT add_job('collect.w14673_wait', INTERVAL '1 day', initial_start => now() + INTERVAL '1 day')", ct);
        }
        while (otherJob < job);

        Assert.Equal(job, otherJob);
        await ExecAsync(other, $"SELECT alter_job({otherJob}, next_start => now())", ct);
        await TestWait.UntilAsync(
            async () => await ScalarAsync<long>(other, $"SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND backend_type LIKE '% [{otherJob}]' AND wait_event_type = 'Lock'", ct) == 1,
            $"the other database's worker of job {otherJob} waits on its lock", TimeSpan.FromSeconds(60), ct);

        var hold = await TimescaleSupport.QuiesceContinuousAggregateJobsAsync(connection, View, null, NoWait, ct);

        Assert.Equal(1L, await ScalarAsync<long>(other, $"SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND backend_type LIKE '% [{otherJob}]'", ct));
        Assert.False(hold.Skip, "the other database's worker held the drop");
        Assert.Equal(new[] { job }, hold.Unscheduled);
        await ExecAsync(other, "SELECT pg_advisory_unlock(14673)", ct);
    }

    private static string BaseConnectionString()
    {
        var value = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(value), "Set DARLING_TEST_PG to a Postgres connection string (with TimescaleDB installed) to run the live quiesce scope tests.");
        return value!;
    }

    private static async Task<NpgsqlConnection> OpenAsync(ScratchPostgres scratch, CancellationToken ct)
    {
        Assert.SkipWhen(!await LiveTimescaleProbe.TryEnableAsync(scratch.ConnectionString, ct), "The live quiesce scope tests need TimescaleDB.");
        var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        await ExecAsync(connection, "CREATE SCHEMA IF NOT EXISTS collect; SET search_path = collect, public", ct);
        return connection;
    }

    /// <summary>An aggregate over its own hypertable with one refresh job, not due for a day. Returns the job's id.</summary>
    private static async Task<int> CreateAggregateAsync(NpgsqlConnection connection, string view, CancellationToken ct)
    {
        await ExecAsync(connection, $"CREATE TABLE {view}_src (collection_time timestamp NOT NULL, v double precision NOT NULL)", ct);
        await ExecAsync(connection, $"SELECT create_hypertable('{view}_src', by_range('collection_time', INTERVAL '1 day'))", ct);
        await ExecAsync(connection, $@"
CREATE MATERIALIZED VIEW {view} WITH (timescaledb.continuous) AS
SELECT time_bucket('1 hour', collection_time) AS bucket, sum(v) AS s FROM {view}_src GROUP BY 1 WITH NO DATA", ct);
        return await ScalarAsync<int>(connection, $"SELECT add_continuous_aggregate_policy('{view}', start_offset => INTERVAL '3 days', end_offset => INTERVAL '1 hour', schedule_interval => INTERVAL '1 hour', initial_start => now() + INTERVAL '1 day')", ct);
    }

    private static Task<bool> IsScheduledAsync(NpgsqlConnection connection, int job, CancellationToken ct) =>
        ScalarAsync<bool>(connection, $"SELECT scheduled FROM timescaledb_information.jobs WHERE job_id = {job.ToString(CultureInfo.InvariantCulture)}", ct);

    private static async Task<T> ScalarAsync<T>(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        return (T)(await command.ExecuteScalarAsync(ct))!;
    }

    private static async Task ExecAsync(NpgsqlConnection connection, string sql, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }
}
