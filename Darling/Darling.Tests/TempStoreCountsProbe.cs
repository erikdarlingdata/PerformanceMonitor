using System;
using System.IO;
using System.Text;
using System.Threading.Tasks;
using Npgsql;
using Xunit;

namespace Darling.Tests;

/// <summary>Temporary probe for #10740: counts on a freshly migrated store. Removed before the PR is ready.</summary>
public sealed class TempStoreCountsProbe
{
    [Fact]
    public async Task Count()
    {
        var connectionString = Environment.GetEnvironmentVariable("DARLING_TEST_PG");
        Assert.SkipWhen(string.IsNullOrEmpty(connectionString), "needs DARLING_TEST_PG");
        var ct = TestContext.Current.CancellationToken;
        await using var scratch = await ScratchPostgres.CreateAsync(connectionString!, ct);
        await using var connection = new NpgsqlConnection(scratch.ConnectionString);
        await connection.OpenAsync(ct);
        var text = new StringBuilder();
        async Task Q(string label, string sql)
        {
            await using var command = new NpgsqlCommand(sql, connection);
            await using var reader = await command.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                var parts = new string[reader.FieldCount];
                for (var i = 0; i < parts.Length; i++)
                {
                    parts[i] = Convert.ToString(reader.GetValue(i)) ?? "";
                }

                text.Append(label).Append(": ").AppendLine(string.Join(" | ", parts));
            }
        }

        await Q("tsdb", "select extversion from pg_extension where extname = 'timescaledb'");
        await Q("schema", "select max(version) from darling_schema_version");
        await Q("hypertables", "select count(*) from timescaledb_information.hypertables");
        await Q("caggs", "select count(*) from timescaledb_information.continuous_aggregates");
        await Q("jobs total", "select count(*) from timescaledb_information.jobs");
        await Q("jobs", "select proc_name, count(*) from timescaledb_information.jobs group by 1 order by 1");
        File.WriteAllText(Path.Combine(AppContext.BaseDirectory, "counts.txt"), text.ToString());
    }
}
