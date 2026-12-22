using System;
using System.IO;
using System.Text;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Database;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/* TEMPORARY (#12596): what error type a failed read inside a CHECKPOINT raises. Deleted before the PR. */
public class ZzTempFatalProbeTests
{
    private static void Run(DuckDBConnection connection, string sql)
    {
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    [Fact]
    public void Probe()
    {
        var root = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(root);
        var source = Path.Combine(root, "monitor.duckdb");
        long total;
        long blockSize;
        using (var connection = new DuckDBConnection($"Data Source={source}"))
        {
            connection.Open();
            Run(connection, "CREATE TABLE damaged_probe AS SELECT i, CAST(random() AS VARCHAR) AS s FROM range(400000) r(i)");
            Run(connection, "CHECKPOINT");
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT total_blocks::BIGINT, block_size::BIGINT FROM pragma_database_size()";
            using var reader = command.ExecuteReader();
            reader.Read();
            total = reader.GetInt64(0);
            blockSize = reader.GetInt64(1);
        }

        var report = new StringBuilder($"blocks={total} size={blockSize}");
        string[] changes =
        [
            "DELETE FROM damaged_probe WHERE rowid >= 200000 AND rowid % 2 = 0",
            "DELETE FROM damaged_probe WHERE rowid % 3 = 0",
            "INSERT INTO damaged_probe SELECT i, 'x' FROM range(1000) r(i)",
            "UPDATE damaged_probe SET i = 0 WHERE rowid = 399999",
        ];
        for (var n = 0; n < changes.Length; n++)
        {
            var folder = Path.Combine(root, "cut" + n);
            Directory.CreateDirectory(folder);
            var cut = Path.Combine(folder, "monitor.duckdb");
            File.Copy(source, cut);
            using (var stream = new FileStream(cut, FileMode.Open, FileAccess.Write, FileShare.None))
            {
                stream.SetLength(DuckDbInitializer.StoreHeaderBytes + (total / 2) * blockSize);
            }

            var step = "open";
            try
            {
                using var connection = new DuckDBConnection($"Data Source={cut}");
                connection.Open();
                step = "change";
                Run(connection, changes[n]);
                step = "checkpoint";
                Run(connection, "CHECKPOINT");
                step = "none";
                report.Append($"\n|| [{n}] no error");
            }
            catch (DuckDBException ex)
            {
                var message = ex.Message.Replace('\n', ' ');
                report.Append($"\n|| [{n}] step={step} type={ex.ErrorType} msg={message[..Math.Min(190, message.Length)]}");
            }
        }

        Assert.Fail(report.ToString());
    }
}
