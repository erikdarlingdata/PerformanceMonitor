using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/* #1776 own-store: scratch database. Temporary timing run for #10446, never committed. */
[Collection("live-postgres")]
public sealed class AnalyzeServerPassClockTimingTemp
{
    [Fact]
    public async Task Time()
    {
        var cs = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(cs), "no pg");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(cs!, ct);
        using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        const string name = "timing-10446";
        const int id = -1044602;
        using (var reg = new NpgsqlCommand(@"INSERT INTO servers (server_id, server_name, display_name, is_enabled, sql_major_version, created_date, modified_date)
VALUES ($1, $2, $2, TRUE, 15, now(), now())", connection))
        {
            reg.Parameters.AddWithValue(id);
            reg.Parameters.AddWithValue(name);
            await reg.ExecuteNonQueryAsync(ct);
        }

        var baseId = CollectionIdGenerator.Next();
        using (var plant = new NpgsqlCommand(@"
INSERT INTO wait_stats (collection_id, collection_time, server_id, server_name, wait_type, delta_waiting_tasks, delta_wait_time_ms)
SELECT $1 + g, (now() at time zone 'utc') - (g * interval '5 minutes'), $2, $3, w.t,
       50, CASE WHEN g BETWEEN 12 AND 36 THEN 400000 ELSE 60000 + (g % 7) * 1000 END
FROM generate_series(0, 2400) AS g
CROSS JOIN (VALUES ('PAGEIOLATCH_SH'), ('LCK_M_X'), ('CXPACKET')) AS w(t)", connection))
        {
            plant.Parameters.AddWithValue(baseId);
            plant.Parameters.AddWithValue(id);
            plant.Parameters.AddWithValue(name);
            await plant.ExecuteNonQueryAsync(ct);
        }

        await using var postgres = NpgsqlDataSource.Create(scratch.ConnectionString);
        var service = new DarlingAnalysisService(postgres);
        var lines = new List<string>();
        var asOf = DateTime.UtcNow.AddHours(-1).ToString("o", CultureInfo.InvariantCulture);
        await DarlingMcpTools.AnalyzeServer(service, postgres, name, 24, asOf);

        foreach (var hours in new[] { 24, 168 })
        {
            for (var i = 0; i < 5; i++)
            {
                DateTime hookAt = default;
                DarlingMcpTools.BeforeThePassForTests.Value = () => { hookAt = DateTime.UtcNow; return Task.CompletedTask; };
                var start = DateTime.UtcNow;
                var reply = await DarlingMcpTools.AnalyzeServer(service, postgres, name, hours, asOf);
                var end = DateTime.UtcNow;
                DarlingMcpTools.BeforeThePassForTests.Value = null;
                using var doc = JsonDocument.Parse(reply);
                var status = doc.RootElement.GetProperty("status").GetString();
                var findings = doc.RootElement.TryGetProperty("findings", out var f) ? f.GetRawText() : "";
                var hash = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(findings)))[..12];
                var left = doc.RootElement.TryGetProperty("reads_left_out", out _) || doc.RootElement.TryGetProperty("drill_downs_left_out", out _)
                    || doc.RootElement.TryGetProperty("families_left_out", out _);
                var pass = service.LastAnalysisTime ?? end;
                lines.Add(FormattableString.Invariant(
                    $"TIMING hours={hours} total_ms={(end - start).TotalMilliseconds:0} pre_ms={(hookAt - start).TotalMilliseconds:0} analyze_ms={(pass - hookAt).TotalMilliseconds:0} post_ms={(end - pass).TotalMilliseconds:0} status={status} findings_hash={hash} count={(doc.RootElement.TryGetProperty("finding_count", out var c) ? c.GetInt32() : -1)} left_out={left}"));
            }
        }

        File.WriteAllLines(Path.Combine(Path.GetTempPath(), "timing10446.txt"), lines);
    }
}
