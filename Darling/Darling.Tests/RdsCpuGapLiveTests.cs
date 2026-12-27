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
                points.Add(new DataPoint { Timestamp = at, Value = 10 });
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
}
