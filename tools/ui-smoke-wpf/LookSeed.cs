using System;
using System.Globalization;
using System.Threading.Tasks;
using DuckDB.NET.Data;
using PerformanceMonitor.Collectors;

namespace UiSmokeWpf;

/// <summary>The collection log of three servers for the look at the event screens. Throwaway branch only.</summary>
internal static class LookSeed
{
    public static readonly string[] Servers = ["Ev A", "Ev B", "Ev C"];

    private static long s_id = 9_000_000_000;

    /// <summary>The runs go on for 60 minutes after the seed, so a scene that comes later has no unwatched end.</summary>
    public static async Task AddAsync(DuckDBConnection conn)
    {
        var now = DateTime.UtcNow;
        var a = new DateTime(now.Year, now.Month, now.Day, now.Hour, now.Minute, 0, DateTimeKind.Utc);
        Console.WriteLine($"LOOK seed: A = {a:yyyy-MM-dd HH:mm} UTC, {a.ToLocalTime():HH:mm} local");
        foreach (var server in Servers)
        {
            var id = ServerIdHelper.GetDeterministicHashCode(ServerIdHelper.BuildStorageName(server, null, false));
            foreach (var (collector, every) in new[]
            {
                ("system_health_events", 5), ("deadlocks", 5), ("default_trace_events", 5), ("long_query_completions", 5), ("blocked_process_report", 1),
            })
            {
                var error = (server, collector) switch
                {
                    ("Ev B", "system_health_events" or "deadlocks" or "blocked_process_report") =>
                        "'ring_buffer_truncated=1; ring_buffer_events_hidden=1200; newest_visible_event_age_s=5400'",
                    ("Ev C", "blocked_process_report" or "deadlocks" or "long_query_completions") => "'ring_buffer_evicted=37'",
                    _ => "NULL",
                };
                var gap = server == "Ev A" ? "AND NOT (m > -40 AND m < -20)" : "";
                using var cmd = conn.CreateCommand();
                cmd.CommandText = $@"
INSERT INTO collection_log (log_id, server_id, server_name, collector_name, collection_time, duration_ms, status, error_message, rows_collected)
SELECT {s_id} + row_number() OVER (), {id}, '{server}', '{collector}',
       TIMESTAMP '{a.ToString("yyyy-MM-dd HH:mm:ss", CultureInfo.InvariantCulture)}' + to_minutes(CAST(m AS INTEGER)), 20, 'SUCCESS',
       CASE WHEN m = -30 THEN {error} END, 0
FROM range(-1560, 61, {every}) r(m) WHERE true {gap}";
                var n = await cmd.ExecuteNonQueryAsync();
                s_id += 10_000;
                Console.WriteLine($"LOOK seed {server} {collector}: {n} runs");
            }
        }
    }
}
