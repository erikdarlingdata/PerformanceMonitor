using System.Text;

namespace PerformanceMonitor.Exporter;

/// <summary>
/// Builds the optional-table EXPLAIN gate SQL: one <c>EXPLAIN (COSTS OFF)</c> per window/snapshot table from
/// <see cref="SqlBuilder.BuildOptionalSelect(OptionalTable, IReadOnlyList{string})"/>, plus the collector-schedule check.
/// Pure text, never connects.
/// </summary>
public static class OptionalGateScript
{
    private const string SnapshotStarPlaceholder = "__gate_star__";

    public static string Build(IEnumerable<OptionalTable> tables, DateTime fromUtc, DateTime toUtc, string store)
    {
        var list = tables.ToList();
        var from = fromUtc.ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ");
        var to = toUtc.ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ");
        var names = string.Join(",", list.Select(t => $"'{t.Name}'"));

        var sb = new StringBuilder();
        sb.AppendLine("SET default_transaction_read_only = on; SET max_parallel_workers_per_gather = 0; SET statement_timeout = '60s';");
        sb.AppendLine($"-- Optional-table EXPLAIN gate, store {store}, window [{from}, {to})");
        sb.AppendLine($"SELECT 'SCHED', coalesce(server_id::text,'ALL'), collector_name, frequency_minutes, enabled FROM config.config_collector_schedules WHERE collector_name IN ({names}) ORDER BY collector_name, server_id NULLS FIRST;");
        sb.AppendLine($"SELECT 'SCHEDCOUNT', collector_name, count(*), min(frequency_minutes), max(frequency_minutes) FROM config.config_collector_schedules WHERE collector_name IN ({names}) GROUP BY 2 ORDER BY 2;");

        foreach (var table in list)
        {
            if (table.Kind == OptionalTableKind.Dimension)
            {
                sb.AppendLine($"-- {table.Name}: Dimension, no window read (fed by another table's keys); no EXPLAIN");
                continue;
            }

            // The runner never reads a Blocked table, and its registry entry can name columns the store lacks.
            if (table.Status == OptionalTableStatus.Blocked)
            {
                sb.AppendLine($"-- {table.Name}: Blocked, the runner skips it; no EXPLAIN");
                continue;
            }

            // Project only columns every table has: about a third of the registry has no `server_name`, and a missing column fails the
            // whole script. A window table projects its time column. A snapshot table has none, so it reads `*`: BuildOptionalSelect
            // quotes every name (a quoted "*" does not exist), so a placeholder is swapped for the star afterwards.
            var columns = table.Kind == OptionalTableKind.Snapshot
                ? new[] { SnapshotStarPlaceholder }
                : new[] { table.TimeColumn! };
            var sql = SqlBuilder.BuildOptionalSelect(table, columns)
                .Replace($"\"{SnapshotStarPlaceholder}\"", "*", StringComparison.Ordinal)
                .Replace("@from", $"'{from}'").Replace("@to", $"'{to}'");
            sb.AppendLine($"EXPLAIN (COSTS OFF) {sql};");
        }

        return sb.ToString();
    }
}
