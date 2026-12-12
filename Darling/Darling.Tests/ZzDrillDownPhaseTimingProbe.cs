using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

public sealed class ZzDrillDownPhaseTimingProbe
{
    private const int TestServerId = -1_135_301;
    private const string ServerName = "ProbeSrv";

    private sealed class Fetcher : IPlanFetcher
    {
        public Task<string?> FetchPlanXmlAsync(int serverId, string planHandle, CancellationToken cancellationToken) => Task.FromResult<string?>("<ShowPlanXML xmlns=\"http://schemas.microsoft.com/sqlserver/2004/07/showplan\" Version=\"1.564\" Build=\"16.0.4215.2\"><BatchSequence><Batch><Statements/></Batch></BatchSequence></ShowPlanXML>");
        public Task<string?> FetchStatementPlanXmlAsync(int serverId, string planHandle, int a, int b, CancellationToken cancellationToken) => FetchPlanXmlAsync(serverId, planHandle, cancellationToken);
    }

    [Fact]
    public async Task Probe()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "no pg");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using (var connection = new NpgsqlConnection(scratch.ConnectionString))
        {
            await connection.OpenAsync(ct);
            await PgMigrations.MigrateAsync(connection, ct);
            await using var seed = new NpgsqlCommand(@"
INSERT INTO query_stats (collection_id, collection_time, server_id, server_name, database_name, query_hash, query_plan_hash, plan_handle,
     statement_start_offset, statement_end_offset, creation_time, delta_execution_count, delta_worker_time, delta_elapsed_time, delta_logical_reads, delta_spills, query_text)
SELECT -9000000 - g, now() at time zone 'utc' - (g % 240) * interval '1 minute', $1, $2, 'ProbeDb' || (g % 3), '0xQ' || (g % 400), '0xP' || (g % 400), '0xH' || (g % 400),
       0, 100, now() at time zone 'utc' - interval '2 day', 10, 500000 + g, 1000000, 1000 + g, g % 7, 'SELECT ' || g
FROM generate_series(1, 100000) AS g", connection);
            seed.CommandTimeout = 300;
            seed.Parameters.AddWithValue(TestServerId);
            seed.Parameters.AddWithValue(ServerName);
            await seed.ExecuteNonQueryAsync(ct);
            await using var props = new NpgsqlCommand(@"INSERT INTO server_properties (collection_id, collection_time, server_id, server_name, edition) VALUES (-9999999, now() at time zone 'utc', $1, $2, 'Standard Edition (64-bit)')", connection);
            props.Parameters.AddWithValue(TestServerId);
            props.Parameters.AddWithValue(ServerName);
            await props.ExecuteNonQueryAsync(ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var collector = new PgDrillDownCollector(postgres, new Fetcher());
        string[][] kinds =
        [
            ["BAD_ACTOR_0xQ1"], ["BAD_ACTOR_0xQ2"], ["BAD_ACTOR_0xQ3"], ["CPU_SPIKE"], ["QUERY_SPILLS"], ["PARAMETER_SENSITIVITY"],
            ["PLAN_REGRESSION"], ["PLAN_WARNING"], ["DEADLOCKS"], ["BLOCKING_EVENTS"], ["TEMPDB_USAGE"], ["IO_READ_LATENCY_MS"], ["DB_CONFIG"],
        ];

        AnalysisFinding Make(string[] keys) => new()
        {
            RootFactKey = keys[0], StoryPath = keys[0], PathKeys = keys.ToList(), Severity = 1.0,
            DatabaseName = keys[0].StartsWith("BAD_ACTOR_", StringComparison.Ordinal) ? "ProbeDb1" : null,
        };

        AnalysisContext Ctx()
        {
            var end = DateTime.SpecifyKind(DateTime.UtcNow, DateTimeKind.Unspecified);
            return new AnalysisContext { ServerId = TestServerId, ServerName = ServerName, TimeRangeStart = end.AddHours(-4), TimeRangeEnd = end, ServerUtcOffset = TimeSpan.Zero };
        }

        foreach (var width in new[] { 1, 4, 1, 4, 1, 4 })
        {
            var ctx = Ctx();
            ctx.FamilyParallelism = width;
            var all = kinds.Select(Make).ToList();
            var sw = Stopwatch.StartNew();
            await collector.EnrichFindingsAsync(all, ctx);
            Console.WriteLine($"KEEP: whole pass width {width} {kinds.Length} findings total={sw.ElapsedMilliseconds}ms");
        }

        for (var round = 1; round <= 3; round++)
        {
            var ctx = Ctx();
            var all = kinds.Select(Make).ToList();
            var total = Stopwatch.StartNew();
            var parts = new List<string>();
            foreach (var f in all)
            {
                var sw = Stopwatch.StartNew();
                await collector.EnrichFindingsAsync([f], ctx);
                parts.Add($"{f.RootFactKey}={sw.ElapsedMilliseconds}ms");
            }
            Console.WriteLine($"KEEP: round {round} serial {kinds.Length} findings total={total.ElapsedMilliseconds}ms " + string.Join(" ", parts));
        }
    }
}
