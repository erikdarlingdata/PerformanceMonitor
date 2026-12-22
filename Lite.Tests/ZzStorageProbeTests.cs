using System;
using System.IO;
using System.Text;
using DuckDB.NET.Data;
using Xunit;

namespace PerformanceMonitorLite.Tests;

public class ZzStorageProbeTests
{
    [Fact]
    public void Probe()
    {
        var path = Path.Combine(Path.GetTempPath(), Guid.NewGuid().ToString("N") + ".duckdb");
        var report = new StringBuilder();
        using var connection = new DuckDBConnection($"Data Source={path}");
        connection.Open();

        void Run(string sql)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }

        void See(string label, params string[] tables)
        {
            foreach (var t in tables)
            {
                using var command = connection.CreateCommand();
                command.CommandText = $"SELECT count(*), count(*) FILTER (WHERE NOT persistent), count(*) FILTER (WHERE has_updates), count(*) FILTER (WHERE block_id < 0 AND persistent), count(*) FILTER (WHERE persistent AND block_id >= 0) FROM pragma_storage_info('{t}')";
                using var reader = command.ExecuteReader();
                reader.Read();
                report.AppendLine($"{label} {t}: segments={reader.GetValue(0)} transient={reader.GetValue(1)} updated={reader.GetValue(2)} persistentNoBlock={reader.GetValue(3)} inBlocks={reader.GetValue(4)}");
            }
        }

        Run("CREATE TABLE a(c INTEGER, k INTEGER, s VARCHAR)");
        Run("CREATE TABLE e(c INTEGER)");
        See("empty", "e", "a");
        Run("INSERT INTO a SELECT 7, range::INTEGER, 'x' || range::VARCHAR FROM range(5000)");
        See("inserted", "a");
        Run("CHECKPOINT");
        See("checkpointed", "a", "e");
        Run("INSERT INTO a SELECT 7, range::INTEGER, 'y' FROM range(100)");
        See("appended", "a");
        Run("CHECKPOINT");
        See("appended+checkpoint", "a");
        Run("DELETE FROM a WHERE k < 10");
        See("deleted", "a");
        Run("CHECKPOINT");
        See("deleted+checkpoint", "a");
        Run("UPDATE a SET k = -1 WHERE k = 50");
        See("updated", "a");
        Run("CHECKPOINT");
        See("updated+checkpoint", "a");
        Run("DELETE FROM a");
        See("emptied", "a");
        Run("CHECKPOINT");
        See("emptied+checkpoint", "a");
        Run("BEGIN");
        Run("INSERT INTO a SELECT 7, range::INTEGER, 'z' FROM range(300000)");
        Run("COMMIT");
        See("bulk", "a");
        Run("CHECKPOINT");
        See("bulk+checkpoint", "a");
        File.WriteAllText(Path.Combine(AppContext.BaseDirectory, "probe.txt"), report.ToString());
    }
}
