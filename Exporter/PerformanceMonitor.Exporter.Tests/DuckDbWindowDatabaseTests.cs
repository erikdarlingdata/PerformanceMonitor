using System.Globalization;
using DuckDB.NET.Data;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// The raw windows live in in-memory DuckDB databases keyed by their path (<see cref="DuckDbSession.CreateWindowDatabase(string)"/>):
/// every consumer's <see cref="DuckDbSession.Open"/> of that path must reach the same rows, with the configured limits,
/// and <see cref="DuckDbSession.DeleteTempDatabase"/> must close it and leave nothing on disk.
/// </summary>
public sealed class DuckDbWindowDatabaseTests
{
    private static string NewPath() => Path.Combine(Path.GetTempPath(), $"darling-export-window-test-{Guid.NewGuid():N}.duckdb");

    private static object? Scalar(DuckDBConnection c, string sql)
    {
        using var command = c.CreateCommand();
        command.CommandText = sql;
        return command.ExecuteScalar();
    }

    [Fact]
    public void Every_open_of_the_path_reaches_the_same_in_memory_rows_and_no_file_is_written()
    {
        var path = NewPath();
        try
        {
            using (var build = DuckDbSession.CreateWindowDatabase(path))
            {
                Scalar(build, "CREATE TABLE query_stats_raw AS SELECT range AS i FROM range(1000)");
            }

            Assert.True(DuckDbSession.IsWindowDatabase(path));
            using (var first = DuckDbSession.Open(path))
            {
                Assert.Equal(1000L, Convert.ToInt64(Scalar(first, "SELECT count(*) FROM query_stats_raw"), CultureInfo.InvariantCulture));
                // a consumer's own table (a rollup, the Query Store dedup) is visible to the next consumer, as in the file
                Scalar(first, "CREATE TABLE rollup AS SELECT i % 10 AS k, count(*) AS n FROM query_stats_raw GROUP BY ALL");
            }

            using (var second = DuckDbSession.Open(path))
            {
                Assert.Equal(10L, Convert.ToInt64(Scalar(second, "SELECT count(*) FROM rollup"), CultureInfo.InvariantCulture));
                Assert.Equal(DuckDbSession.Threads.ToString(CultureInfo.InvariantCulture), Convert.ToString(Scalar(second, "SELECT current_setting('threads')"), CultureInfo.InvariantCulture));
                Assert.Equal("false", Convert.ToString(Scalar(second, "SELECT current_setting('preserve_insertion_order')"), CultureInfo.InvariantCulture)!.ToLowerInvariant());
                Assert.EndsWith(".spill", Convert.ToString(Scalar(second, "SELECT current_setting('temp_directory')"), CultureInfo.InvariantCulture));
                using (var reference = DuckDbSession.OpenInMemory(path + ".reference.spill"))
                {
                    // the window keeps the configured memory limit, the same as any other exporter instance
                    Assert.Equal(Scalar(reference, "SELECT current_setting('memory_limit')"), Scalar(second, "SELECT current_setting('memory_limit')"));
                }
            }

            Assert.False(File.Exists(path));
        }
        finally
        {
            DuckDbSession.DeleteTempDatabase(path);
            DuckDbSession.DeleteSpillDirectory(path + ".reference.spill");
        }

        Assert.False(DuckDbSession.IsWindowDatabase(path));
        Assert.False(Directory.Exists(path + ".spill"));
        Assert.False(File.Exists(path));
    }

    [Fact]
    public void A_second_window_on_the_same_path_is_refused_and_the_first_stays_usable()
    {
        var path = NewPath();
        try
        {
            using (var build = DuckDbSession.CreateWindowDatabase(path))
            {
                Scalar(build, "CREATE TABLE t AS SELECT 1 AS x");
            }

            Assert.Throws<InvalidOperationException>(() => DuckDbSession.CreateWindowDatabase(path));
            using var again = DuckDbSession.Open(path);
            Assert.Equal(1, Convert.ToInt32(Scalar(again, "SELECT x FROM t"), CultureInfo.InvariantCulture));
        }
        finally
        {
            DuckDbSession.DeleteTempDatabase(path);
        }
    }

    [Fact]
    public void A_connection_still_open_when_the_window_is_deleted_keeps_working_until_it_is_disposed()
    {
        var path = NewPath();
        using (var build = DuckDbSession.CreateWindowDatabase(path))
        {
            Scalar(build, "CREATE TABLE t AS SELECT 7 AS x");
        }

        using var consumer = DuckDbSession.Open(path);
        DuckDbSession.DeleteTempDatabase(path);
        Assert.Equal(7, Convert.ToInt32(Scalar(consumer, "SELECT x FROM t"), CultureInfo.InvariantCulture));
        Assert.False(DuckDbSession.IsWindowDatabase(path));
    }

    [Fact]
    public void A_window_longer_than_one_hour_stays_an_on_disk_file()
    {
        var hourPath = NewPath();
        var longPath = NewPath();
        try
        {
            using (var hour = DuckDbSession.CreateWindowDatabase(hourPath, TimeSpan.FromHours(1)))
            {
                Scalar(hour, "CREATE TABLE t AS SELECT 1 AS x");
            }

            using (var multiHour = DuckDbSession.CreateWindowDatabase(longPath, TimeSpan.FromHours(3)))
            {
                Scalar(multiHour, "CREATE TABLE t AS SELECT 2 AS x");
            }

            Assert.True(DuckDbSession.IsWindowDatabase(hourPath));
            Assert.False(File.Exists(hourPath));
            Assert.False(DuckDbSession.IsWindowDatabase(longPath));
            Assert.True(File.Exists(longPath));
            using var reopened = DuckDbSession.Open(longPath);
            Assert.Equal(2, Convert.ToInt32(Scalar(reopened, "SELECT x FROM t"), CultureInfo.InvariantCulture));
        }
        finally
        {
            DuckDbSession.DeleteTempDatabase(hourPath);
            DuckDbSession.DeleteTempDatabase(longPath);
        }

        Assert.False(File.Exists(longPath));
    }
}
