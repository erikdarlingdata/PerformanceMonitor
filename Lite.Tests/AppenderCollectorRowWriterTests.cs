using DuckDB.NET.Data;
using PerformanceMonitorLite.Services;
using Xunit;

namespace Lite.Tests;

public class AppenderCollectorRowWriterTests
{
    /// <summary>One statement holding half a surrogate pair must not lose the batch it is collected with (#12893).</summary>
    [Fact]
    public void LoneSurrogate_IsStored_AndTheOtherRowsStay()
    {
        using var connection = new DuckDBConnection("DataSource=:memory:");
        connection.Open();
        using (var create = connection.CreateCommand())
        {
            create.CommandText = "CREATE TABLE t (id INTEGER, query_text VARCHAR)";
            create.ExecuteNonQuery();
        }

        var writer = new AppenderCollectorRowWriter();
        var texts = new[] { "before", "a\uD83Db", "after" };
        using (var appender = connection.CreateAppender("t"))
        {
            for (var i = 0; i < texts.Length; i++)
            {
                var row = appender.CreateRow();
                writer.CurrentRow = row;
                writer.Value(i).Value(texts[i]);
                row.EndRow();
            }
        }

        using var read = connection.CreateCommand();
        read.CommandText = "SELECT string_agg(query_text, '|' ORDER BY id) FROM t";
        Assert.Equal("before|a\uFFFDb|after", read.ExecuteScalar());
    }
}
