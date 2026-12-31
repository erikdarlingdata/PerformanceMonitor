using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Amazon.PI;
using Amazon.PI.Model;
using Amazon.RDS;
using Amazon.RDS.Model;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>pg_cpu_utilization reads from the last stored sample to now, however long ago that was.</summary>
/* #1776 own-store: ScratchPostgres mints a database of its own. */
public sealed class RdsCpuGapLiveTests
{
    private const string Host = "solo.abc123.us-east-1.rds.amazonaws.com";

    private sealed class OneInstanceRds : AmazonRDSClient
    {
        public OneInstanceRds()
            : base(new Amazon.Runtime.BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1)
        {
        }

        public override Task<DescribeDBInstancesResponse> DescribeDBInstancesAsync(
            DescribeDBInstancesRequest request, CancellationToken cancellationToken = default)
            => Task.FromResult(new DescribeDBInstancesResponse
            {
                DBInstances = new List<DBInstance> { new() { DbiResourceId = "db-solo" } },
            });
    }

    /// <summary>A cluster whose writer is now <see cref="Writer"/>.</summary>
    private sealed class FailedOverRds(DateTime? failover, bool oldWriterDeleted) : AmazonRDSClient(
        new Amazon.Runtime.BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1)
    {
        public string Writer { get; init; } = "node-b";

        /// <summary>The second event of the failover, once AWS has published it.</summary>
        public DateTime? Ended { get; set; }

        /// <summary>AWS does not accept the credential when the old writer is described.</summary>
        public bool Refused { get; init; }

        public override Task<DescribeDBClustersResponse> DescribeDBClustersAsync(
            DescribeDBClustersRequest request, CancellationToken cancellationToken = default)
            => Task.FromResult(new DescribeDBClustersResponse
            {
                DBClusters = new List<DBCluster> { new() { DBClusterMembers = new List<DBClusterMember> { new() { DBInstanceIdentifier = Writer, IsClusterWriter = true } } } },
            });

        public override Task<DescribeEventsResponse> DescribeEventsAsync(DescribeEventsRequest request, CancellationToken cancellationToken = default)
            => Task.FromResult(new DescribeEventsResponse
            {
                Events = new[] { failover, Ended }.OfType<DateTime>().Select(at => new Event
                {
                    Date = at, SourceIdentifier = request.SourceIdentifier, SourceType = request.SourceType, EventCategories = new List<string> { "failover" }, Message = "failover",
                }).ToList(),
            });

        public override Task<DescribeDBInstancesResponse> DescribeDBInstancesAsync(
            DescribeDBInstancesRequest request, CancellationToken cancellationToken = default)
            => Refused && request.DBInstanceIdentifier == "node-a"
            ? Task.FromException<DescribeDBInstancesResponse>(new AmazonRDSException("signed-request-text")
            {
                ErrorCode = "SignatureDoesNotMatch", StatusCode = System.Net.HttpStatusCode.Forbidden,
            })
            : oldWriterDeleted && request.DBInstanceIdentifier == "node-a"
            ? Task.FromException<DescribeDBInstancesResponse>(new DBInstanceNotFoundException("gone") { StatusCode = System.Net.HttpStatusCode.NotFound })
            : Task.FromResult(new DescribeDBInstancesResponse
            {
                DBInstances = new List<DBInstance> { new() { DbiResourceId = "db-" + request.DBInstanceIdentifier } },
            });
    }

    /// <summary>One CPU point a minute from StartTime to EndTime, both ends included, twenty to a page.</summary>
    private sealed class PagedPi : AmazonPIClient
    {
        public PagedPi()
            : base(new Amazon.Runtime.BasicAWSCredentials("a", "b"), Amazon.RegionEndpoint.USEast1)
        {
        }

        /// <summary>A minute that is not published yet.</summary>
        public DateTime? Late { get; set; }

        public override Task<GetResourceMetricsResponse> GetResourceMetricsAsync(
            GetResourceMetricsRequest request, CancellationToken cancellationToken = default)
        {
            var start = request.StartTime!.Value;
            var minute = new DateTime(start.Ticks - (start.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Utc);
            if (minute < start)
            {
                minute = minute.AddMinutes(1);
            }

            var offset = string.IsNullOrEmpty(request.NextToken) ? 0 : int.Parse(request.NextToken, CultureInfo.InvariantCulture);
            var points = new List<DataPoint>();
            var at = minute.AddMinutes(offset);
            for (; at <= request.EndTime!.Value && points.Count < 20; at = at.AddMinutes(1))
            {
                points.Add(new DataPoint { Timestamp = at, Value = request.Identifier == "db-node-b" ? 90 : 10 });
            }

            return Task.FromResult(new GetResourceMetricsResponse
            {
                MetricList = new List<MetricKeyDataPoints>
                {
                    new() { Key = new ResponseResourceMetricKey { Metric = "os.cpuUtilization.total.avg" }, DataPoints = points.Where(p => p.Timestamp != Late).ToList() },
                },
                NextToken = at <= request.EndTime.Value ? (offset + points.Count).ToString(CultureInfo.InvariantCulture) : null,
            });
        }
    }

    /// <summary>#13409: a minute that is published after a newer one is stored by the next run, once.</summary>
    [Fact]
    public async Task AMinuteThatArrivesAfterANewerOne_IsStoredOnce()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the CPU gap test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        var now = DateTime.UtcNow;
        var late = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Utc).AddMinutes(-4);
        var pi = new PagedPi { Late = late };
        var ingestor = new RdsCpuIngestor(
            store, rdsClientFactory: _ => new OneInstanceRds(), piClientFactory: _ => pi, verifier: RdsEndpointVerifier.ForTests(enforce: false));

        async Task<(long Rows, long Minutes, long Late)> StoredAsync()
        {
            await using var command = store.CreateCommand(
                "SELECT count(*), count(DISTINCT sample_time), count(*) FILTER (WHERE sample_time = $1) FROM collect.pg_cpu_utilization");
            command.Parameters.AddWithValue(DateTime.SpecifyKind(late, DateTimeKind.Unspecified));
            await using var reader = await command.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            return (reader.GetInt64(0), reader.GetInt64(1), reader.GetInt64(2));
        }

        await ingestor.IngestAsync(1, "s", Host, cancellationToken: ct);
        Assert.Equal(0, (await StoredAsync()).Late);

        pi.Late = null;
        await ingestor.IngestAsync(1, "s", Host, cancellationToken: ct);
        await ingestor.IngestAsync(1, "s", Host, cancellationToken: ct);
        var stored = await StoredAsync();
        Assert.Equal(1, stored.Late);
        Assert.Equal(stored.Minutes, stored.Rows);
    }

    [Fact]
    public async Task ARunAfterALongGap_StoresEveryMinuteSinceTheLastSampleOnce_AndSaysWhenItCannot()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the CPU gap test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        var now = DateTime.UtcNow;
        var whole = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Unspecified);

        async Task SeedAsync(int serverId, DateTime sample)
        {
            await using var insert = store.CreateCommand(
                "INSERT INTO collect.pg_cpu_utilization (collection_id, collection_time, server_id, server_name, sample_time, cpu_percent) "
                + "VALUES ($3, $2, $1, 's', $2, 1)");
            insert.Parameters.AddWithValue(serverId);
            insert.Parameters.AddWithValue(sample);
            insert.Parameters.AddWithValue((long)serverId);
            await insert.ExecuteNonQueryAsync(ct);
        }

        async Task<T> ScalarAsync<T>(string sql, int serverId)
        {
            await using var command = store.CreateCommand(sql);
            command.Parameters.AddWithValue(serverId);
            return (T)(await command.ExecuteScalarAsync(ct))!;
        }

        const string Rows = "SELECT count(*) FROM collect.pg_cpu_utilization WHERE server_id = $1";
        const string Minutes = "SELECT count(DISTINCT sample_time) FROM collect.pg_cpu_utilization WHERE server_id = $1";

        var ingestor = new RdsCpuIngestor(
            store, rdsClientFactory: _ => new OneInstanceRds(), piClientFactory: _ => new PagedPi(),
            verifier: RdsEndpointVerifier.ForTests(enforce: false));

        await SeedAsync(1, whole.AddMinutes(-60));
        var caughtUp = await ingestor.IngestAsync(1, "s", Host, cancellationToken: ct);
        await ingestor.IngestAsync(1, "s", Host, cancellationToken: ct);

        var stored = await ScalarAsync<long>(Rows, 1);
        Assert.True(stored >= 61, $"{stored} rows");
        Assert.Equal(stored, await ScalarAsync<long>(Minutes, 1));
        Assert.DoesNotContain("24 hours", caughtUp.ToString(), StringComparison.Ordinal);

        await SeedAsync(2, whole.AddHours(-30));
        var cut = await ingestor.IngestAsync(2, "s", Host, cancellationToken: ct);

        Assert.InRange(await ScalarAsync<long>(Rows, 2), 1430, 1443);
        Assert.Contains("24 hours", cut.ToString(), StringComparison.Ordinal);
    }

    /// <summary>#13408: after a failover the minutes before it are the old writer's, and the new writer's CPU as a reader is not stored.</summary>
    [Theory]
    [InlineData(true, false, false)]
    [InlineData(false, false, false)]
    [InlineData(true, true, false)]
    [InlineData(true, false, true)]
    public async Task AFailover_StoresEachWritersCpuForItsOwnTimeOnly(bool timeKnown, bool oldWriterDeleted, bool refusedFirst)
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the CPU failover test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        var now = DateTime.UtcNow;
        var whole = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Utc);
        var seen = whole.AddMinutes(-20);
        var failover = whole.AddMinutes(-10);

        await using (var seed = store.CreateCommand(
            "INSERT INTO collect.pg_cpu_utilization (collection_id, collection_time, server_id, server_name, sample_time, cpu_percent) VALUES (1, $1, 1, 's', $1, 10)"))
        {
            seed.Parameters.AddWithValue(DateTime.SpecifyKind(whole.AddMinutes(-25), DateTimeKind.Unspecified));
            await seed.ExecuteNonQueryAsync(ct);
        }

        await using (var seed = store.CreateCommand(
            "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (1, $1, 'writer', $2, now())"))
        {
            seed.Parameters.AddWithValue(PgCpuUtilizationCollector.Instance.Name);
            seed.Parameters.AddWithValue(System.Text.Json.JsonSerializer.Serialize(new RdsWaitInsightsIngestor.WriterSpan("node-a", DateTime.MinValue, seen)));
            await seed.ExecuteNonQueryAsync(ct);
        }

        if (refusedFirst)
        {
            /* The next run reads the same minutes: a rejected credential says nothing about the old writer. */
            var log = new CapturingTestLogger();
            var refused = new RdsCpuIngestor(
                store, rdsClientFactory: _ => new FailedOverRds(failover, oldWriterDeleted) { Refused = true }, piClientFactory: _ => new PagedPi(),
                logger: log, verifier: RdsEndpointVerifier.ForTests(enforce: false));
            var failure = await Record.ExceptionAsync(() => refused.IngestAsync(1, "s", "duo.cluster-abc123.us-east-1.rds.amazonaws.com", cancellationToken: ct));
            Assert.DoesNotContain("signed-request-text", log.Joined + failure?.Message, StringComparison.Ordinal);
        }

        var ingestor = new RdsCpuIngestor(
            store, rdsClientFactory: _ => new FailedOverRds(timeKnown ? failover : null, oldWriterDeleted), piClientFactory: _ => new PagedPi(),
            verifier: RdsEndpointVerifier.ForTests(enforce: false));
        var outcome = await ingestor.IngestAsync(1, "s", "duo.cluster-abc123.us-east-1.rds.amazonaws.com", cancellationToken: ct);
        await ingestor.IngestAsync(1, "s", "duo.cluster-abc123.us-east-1.rds.amazonaws.com", cancellationToken: ct);

        async Task<long> MinutesAsync(string where, DateTime at)
        {
            await using var command = store.CreateCommand("SELECT count(*) FROM collect.pg_cpu_utilization WHERE server_id = 1 AND " + where);
            command.Parameters.AddWithValue(DateTime.SpecifyKind(at, DateTimeKind.Unspecified));
            return (long)(await command.ExecuteScalarAsync(ct))!;
        }

        Assert.Equal(0, await MinutesAsync("cpu_percent = 90 AND sample_time < $1", timeKnown ? failover : now));
        /* Counted from the newest stored minute: the read also fills the minutes missing just before it. */
        Assert.Equal(oldWriterDeleted ? 1 : timeKnown ? 15 : 5, await MinutesAsync("cpu_percent = 10 AND sample_time >= $1", whole.AddMinutes(-25)));
        Assert.Equal(timeKnown, await MinutesAsync("cpu_percent = 90 AND sample_time >= $1", failover) >= 10);
        Assert.Equal(!timeKnown || oldWriterDeleted, outcome.ReadGapNote is not null);
    }

    /// <summary>#13481: while AWS has reported only the start of a failover, the new writer's CPU is not stored. The run after the end was
    /// reported stores it from that end.</summary>
    [Fact]
    public async Task AFailoverWhoseEndIsNotReportedYet_WaitsForTheNewWritersCpu()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the CPU failover test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        var now = DateTime.UtcNow;
        var whole = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Utc);
        var began = whole.AddMinutes(-6);
        var ended = whole.AddMinutes(-3);

        await using (var seed = store.CreateCommand(
            "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (1, $1, 'writer', $2, now())"))
        {
            seed.Parameters.AddWithValue(PgCpuUtilizationCollector.Instance.Name);
            seed.Parameters.AddWithValue(System.Text.Json.JsonSerializer.Serialize(new RdsWaitInsightsIngestor.WriterSpan("node-a", DateTime.MinValue, whole.AddMinutes(-8))));
            await seed.ExecuteNonQueryAsync(ct);
        }

        var rds = new FailedOverRds(began, oldWriterDeleted: false);
        var ingestor = new RdsCpuIngestor(
            store, rdsClientFactory: _ => rds, piClientFactory: _ => new PagedPi(), verifier: RdsEndpointVerifier.ForTests(enforce: false));

        async Task<(long Old, long New, DateTime? NewFrom)> StoredAsync()
        {
            await using var command = store.CreateCommand(
                "SELECT count(*) FILTER (WHERE cpu_percent = 10), count(*) FILTER (WHERE cpu_percent = 90), min(sample_time) FILTER (WHERE cpu_percent = 90) FROM collect.pg_cpu_utilization WHERE server_id = 1");
            await using var reader = await command.ExecuteReaderAsync(ct);
            await reader.ReadAsync(ct);
            return (reader.GetInt64(0), reader.GetInt64(1), reader.IsDBNull(2) ? null : reader.GetDateTime(2));
        }

        var waiting = await ingestor.IngestAsync(1, "s", "duo.cluster-abc123.us-east-1.rds.amazonaws.com", cancellationToken: ct);
        var before = await StoredAsync();
        Assert.True(before.Old > 0);
        Assert.Equal(0, before.New);
        Assert.Null(waiting.ReadGapNote);

        rds.Ended = ended;
        var known = await ingestor.IngestAsync(1, "s", "duo.cluster-abc123.us-east-1.rds.amazonaws.com", cancellationToken: ct);
        var after = await StoredAsync();
        Assert.True(after.Old >= before.Old);
        Assert.Equal(DateTime.SpecifyKind(ended, DateTimeKind.Unspecified), after.NewFrom);
        Assert.NotNull(known.ReadGapNote);
    }

    private static async Task SeedAsync(NpgsqlDataSource store, DateTime lastSample, string writerState, CancellationToken ct)
    {
        await using var sample = store.CreateCommand(
            "INSERT INTO collect.pg_cpu_utilization (collection_id, collection_time, server_id, server_name, sample_time, cpu_percent) VALUES (1, $1, 1, 's', $1, 10)");
        sample.Parameters.AddWithValue(DateTime.SpecifyKind(lastSample, DateTimeKind.Unspecified));
        await sample.ExecuteNonQueryAsync(ct);

        await using var state = store.CreateCommand(
            "INSERT INTO collect.collector_state (server_id, collector_name, state_key, state_value, updated_at) VALUES (1, $1, 'writer', $2, now())");
        state.Parameters.AddWithValue(PgCpuUtilizationCollector.Instance.Name);
        state.Parameters.AddWithValue(writerState);
        await state.ExecuteNonQueryAsync(ct);
    }

    private static async Task<long> MinutesAsync(NpgsqlDataSource store, double cpu, DateTime from, DateTime before, CancellationToken ct)
    {
        await using var command = store.CreateCommand(
            "SELECT count(*) FROM collect.pg_cpu_utilization WHERE server_id = 1 AND cpu_percent = $1 AND sample_time >= $2 AND sample_time < $3");
        command.Parameters.AddWithValue(cpu);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(from, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(DateTime.SpecifyKind(before, DateTimeKind.Unspecified));
        return (long)(await command.ExecuteScalarAsync(ct))!;
    }

    /// <summary>#13481: node-b became the writer five minutes ago and has already lost it to node-c. Its minutes before that are a reader's.</summary>
    [Fact]
    public async Task ASecondFailoverInsideTheLateWindow_DoesNotStoreTheMiddleWritersMinutesAsAReader()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the CPU failover test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        var now = DateTime.UtcNow;
        var whole = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Utc);
        var becameWriter = whole.AddMinutes(-5);
        await SeedAsync(store, whole.AddMinutes(-9), System.Text.Json.JsonSerializer.Serialize(
            new RdsWaitInsightsIngestor.WriterSpan("node-b", becameWriter, whole.AddMinutes(-3))), ct);

        var ingestor = new RdsCpuIngestor(
            store, rdsClientFactory: _ => new FailedOverRds(null, oldWriterDeleted: false) { Writer = "node-c" }, piClientFactory: _ => new PagedPi(),
            verifier: RdsEndpointVerifier.ForTests(enforce: false));
        await ingestor.IngestAsync(1, "s", "duo.cluster-abc123.us-east-1.rds.amazonaws.com", cancellationToken: ct);

        Assert.Equal(0, await MinutesAsync(store, 90, whole.AddHours(-1), becameWriter, ct));
        Assert.Equal(2, await MinutesAsync(store, 90, becameWriter, whole.AddMinutes(1), ct));
    }

    /// <summary>#13481: the old writer's last minute, published after the run that followed the failover, is stored once. The saved state has
    /// no list of earlier writers, as a release before this one wrote it.</summary>
    [Fact]
    public async Task TheOldWritersLastMinute_ThatArrivesAfterTheFailoverWasRead_IsStoredOnce()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "Set DARLING_TEST_PG to run the CPU failover test.");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var store = NpgsqlDataSource.Create(scratch.ConnectionString);
        await using (var connection = await store.OpenConnectionAsync(ct))
        {
            await PgMigrations.MigrateAsync(connection, ct);
        }

        var now = DateTime.UtcNow;
        var whole = new DateTime(now.Ticks - (now.Ticks % TimeSpan.TicksPerMinute), DateTimeKind.Utc);
        var began = whole.AddMinutes(-5);
        var ended = whole.AddMinutes(-4);
        var last = whole.AddMinutes(-6);
        var seen = whole.AddMinutes(-7).ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture);
        await SeedAsync(store, whole.AddMinutes(-8), "{\"Writer\":\"node-a\",\"FromUtc\":\"0001-01-01T00:00:00\",\"SeenUtc\":\"" + seen + "\"}", ct);

        var pi = new PagedPi { Late = last };
        var ingestor = new RdsCpuIngestor(
            store, rdsClientFactory: _ => new FailedOverRds(began, oldWriterDeleted: false) { Ended = ended }, piClientFactory: _ => pi,
            verifier: RdsEndpointVerifier.ForTests(enforce: false));

        await ingestor.IngestAsync(1, "s", "duo.cluster-abc123.us-east-1.rds.amazonaws.com", cancellationToken: ct);
        Assert.Equal(0, await MinutesAsync(store, 10, last, last.AddMinutes(1), ct));
        Assert.True(await MinutesAsync(store, 90, ended, whole.AddMinutes(1), ct) > 0);

        pi.Late = null;
        await ingestor.IngestAsync(1, "s", "duo.cluster-abc123.us-east-1.rds.amazonaws.com", cancellationToken: ct);
        await ingestor.IngestAsync(1, "s", "duo.cluster-abc123.us-east-1.rds.amazonaws.com", cancellationToken: ct);
        Assert.Equal(1, await MinutesAsync(store, 10, last, last.AddMinutes(1), ct));
        Assert.Equal(0, await MinutesAsync(store, 90, whole.AddHours(-1), ended, ct));
    }
}
