using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;

namespace Darling.Tests;

/* #11775 throwaway lab: seeds, restarts PostgreSQL, times the two duration trend tools cold, lists the statements with pg_stat_statements,
   then EXPLAINs the main statement cold. Runs only when PM_DURATION_LAB=1. */
[Collection("timing")]
public sealed class DurationTrendColdLab
{
    private static void Say(string line) => Console.WriteLine("KEEP: " + line);

    private static async Task RestartAsync(string adminCs, CancellationToken ct)
    {
        string data, port;
        await using (var c = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(adminCs) { Pooling = false }.ConnectionString))
        {
            await c.OpenAsync(ct);
            await using var cmd = new NpgsqlCommand("SHOW data_directory", c);
            data = (string)(await cmd.ExecuteScalarAsync(ct))!;
            await using var p = new NpgsqlCommand("SHOW port", c);
            port = (string)(await p.ExecuteScalarAsync(ct))!;
        }

        var bin = Path.GetFullPath(Path.Combine(data, "..", "pgsql", "bin", "pg_ctl.exe"));
        var log = Path.GetFullPath(Path.Combine(data, "..", "pg.log"));
        var psi = new ProcessStartInfo(bin) { UseShellExecute = true, WindowStyle = ProcessWindowStyle.Hidden };
        psi.Arguments = $"restart -D \"{data}\" -o \"-p {port}\" -m fast -w -t 120 -l \"{log}\"";
        using var proc = Process.Start(psi)!;
        Assert.True(proc.WaitForExit(180000), "pg_ctl restart did not return");
        Assert.Equal(0, proc.ExitCode);
        NpgsqlConnection.ClearAllPools();
    }

    private static async Task ReportStatementsAsync(string cs, string label, CancellationToken ct)
    {
        await using var c = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(cs) { Pooling = false }.ConnectionString);
        await c.OpenAsync(ct);
        await using var cmd = new NpgsqlCommand(
            """
            SELECT calls, round(total_exec_time::numeric, 1), shared_blks_hit, shared_blks_read, left(regexp_replace(query, '\s+', ' ', 'g'), 150)
            FROM pg_stat_statements
            WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
            AND   query NOT ILIKE '%pg_stat_statements%'
            ORDER BY total_exec_time DESC
            LIMIT 14
            """, c);
        await using var r = await cmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
        {
            Say(string.Create(CultureInfo.InvariantCulture, $"{label} stmt calls={r.GetInt64(0)} ms={r.GetValue(1)} hit={r.GetInt64(2)} read={r.GetInt64(3)} :: {r.GetString(4)}"));
        }

        await r.DisposeAsync();

        await using var total = new NpgsqlCommand(
            "SELECT COALESCE(sum(calls),0), COALESCE(sum(total_exec_time),0)::int, COALESCE(sum(shared_blks_read),0) FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database()) AND query NOT ILIKE '%pg_stat_statements%'", c);
        await using var tr = await total.ExecuteReaderAsync(ct);
        await tr.ReadAsync(ct);
        Say(string.Create(CultureInfo.InvariantCulture, $"{label} TOTAL statements={tr.GetValue(0)} exec_ms={tr.GetValue(1)} blks_read={tr.GetValue(2)}"));
    }

    [Fact]
    public async Task Lab()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_DURATION_LAB") == "1", "PM_DURATION_LAB=1");
        var admin = Environment.GetEnvironmentVariable("DARLING_TEST_PG")!;
        var ct = TestContext.Current.CancellationToken;
        var scale = double.Parse(Environment.GetEnvironmentVariable("PM_LAB_SCALE") ?? "0.5", CultureInfo.InvariantCulture);
        var end = DateTime.UtcNow;
        var sw = Stopwatch.StartNew();
        var seeded = await DarlingSpeedBudgetStore.SeedAsync(admin, end, scale, new DarlingSpeedBudgetState(), ct);
        Say($"seeded scale {scale} in {sw.Elapsed.TotalSeconds:0} s; rows query_stats={seeded.RowsByTable.GetValueOrDefault("query_stats")} procedure_stats={seeded.RowsByTable.GetValueOrDefault("procedure_stats")}");
        var ok = false;
        try
        {
            var server = seeded.Servers.First(s => s.Kind == DarlingSeededServerKind.Busy);
            await using (var c = new NpgsqlConnection(seeded.ConnectionString))
            {
                await c.OpenAsync(ct);
                await using var ext = new NpgsqlCommand("CREATE EXTENSION IF NOT EXISTS pg_stat_statements", c);
                await ext.ExecuteNonQueryAsync(ct);
            }

            foreach (var tool in new[] { "get_query_duration_trend", "get_procedure_duration_trend" })
            {
                for (var pass = 0; pass < 2; pass++)
                {
                    await RestartAsync(seeded.ConnectionString, ct);
                    await using (var c = new NpgsqlConnection(new NpgsqlConnectionStringBuilder(seeded.ConnectionString) { Pooling = false }.ConnectionString))
                    {
                        await c.OpenAsync(ct);
                        await using var reset = new NpgsqlCommand("SELECT pg_stat_statements_reset()", c);
                        await reset.ExecuteNonQueryAsync(ct);
                    }

                    await using var pg = NpgsqlDataSource.Create(seeded.ConnectionString);
                    var watch = Stopwatch.StartNew();
                    var reply = tool == "get_query_duration_trend"
                        ? await DarlingMcpTrendTools.GetQueryDurationTrend(pg, server.ServerName, 24, null, null, null, ct)
                        : await DarlingMcpTrendTools.GetProcedureDurationTrend(pg, server.ServerName, 24, null, null, null, null, ct);
                    watch.Stop();
                    var routeAt = reply.IndexOf("\"tier", StringComparison.Ordinal);
                    Say($"{tool} cold pass {pass}: {watch.Elapsed.TotalMilliseconds:0} ms, {reply.Length} chars, status/tier: {(routeAt >= 0 ? reply.Substring(routeAt, Math.Min(80, reply.Length - routeAt)) : reply[..Math.Min(100, reply.Length)])}");
                    await ReportStatementsAsync(seeded.ConnectionString, tool + " p" + pass, ct);
                }
            }

            ok = true;
        }
        finally
        {
            await LiveStoreCleanup.RunOwnedAsync(ok, () => DarlingSpeedBudgetStore.DropAsync(seeded, CancellationToken.None));
        }
    }
}
