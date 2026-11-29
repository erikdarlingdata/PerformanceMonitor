using Npgsql;
using PerformanceMonitor.Exporter;
using Xunit;

namespace PerformanceMonitor.Exporter.Tests;

/// <summary>
/// The explain gate script must be valid SQL for every registry table. It projects columns by name, and a table that has no
/// `server_name` column of its own (its name is looked up from `server_id`, or it has none) fails the whole gate script when
/// the gate names that column.
/// </summary>
[Trait("Category", "Slow")]
public sealed class OptionalGateScriptTests : IClassFixture<StoreColumnCoverageTests.MigratedStore>
{
    private static readonly DateTime From = new(2026, 10, 22, 11, 0, 0, DateTimeKind.Utc);

    private readonly StoreColumnCoverageTests.MigratedStore _store;

    public OptionalGateScriptTests(StoreColumnCoverageTests.MigratedStore store) => _store = store;

    /// <summary>The tables the gate plans: not a Dimension (no window read), not Blocked (the runner skips it).</summary>
    private static IEnumerable<OptionalTable> GatedTables() =>
        OptionalTables.All.Where(t => t.Kind != OptionalTableKind.Dimension && t.Status != OptionalTableStatus.Blocked);

    [Fact]
    public void Every_gate_statement_projects_no_bare_server_name_and_no_quoted_star()
    {
        foreach (var table in GatedTables())
        {
            var script = OptionalGateScript.Build([table], From, From.AddHours(1), "store_a");
            var explain = script.Split('\n').Single(l => l.StartsWith("EXPLAIN", StringComparison.Ordinal));

            // A literal "server_name" projection fails on every table with no such column; "*" in quotes is a column.
            Assert.DoesNotContain("\"server_name\" FROM", explain, StringComparison.Ordinal);
            Assert.DoesNotContain("\"*\"", explain, StringComparison.Ordinal);
            Assert.DoesNotContain("__gate_star__", explain, StringComparison.Ordinal);
            Assert.DoesNotContain("@from", explain, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void A_blocked_table_gets_a_comment_not_a_statement()
    {
        var blocked = OptionalTables.All.First(t => t.Status == OptionalTableStatus.Blocked && t.Kind != OptionalTableKind.Dimension);

        var script = OptionalGateScript.Build([blocked], From, From.AddHours(1), "store_a");

        Assert.DoesNotContain("EXPLAIN (COSTS OFF)", script, StringComparison.Ordinal);
        Assert.Contains($"-- {blocked.Name}: Blocked", script, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Every_gate_statement_plans_against_a_store_built_from_the_migrations()
    {
        if (_store.Builder is null) { return; } // no Docker

        await using var connection = new NpgsqlConnection(_store.Builder.ConnectionString);
        await connection.OpenAsync();
        var failures = new List<string>();
        foreach (var table in GatedTables())
        {
            await using (var exists = new NpgsqlCommand("SELECT to_regclass(@q) IS NOT NULL", connection))
            {
                exists.Parameters.AddWithValue("q", $"{table.Schema}.{table.Name}");
                if (!(bool)(await exists.ExecuteScalarAsync())!) { continue; } // absent: the runner skips it too
            }

            var script = OptionalGateScript.Build([table], From, From.AddHours(1), "store_a");
            var explain = script.Split('\n').Single(l => l.StartsWith("EXPLAIN", StringComparison.Ordinal)).TrimEnd('\r', ';');
            try
            {
                await using var command = new NpgsqlCommand(explain, connection);
                await using var reader = await command.ExecuteReaderAsync();
                while (await reader.ReadAsync()) { }
            }
            catch (PostgresException ex)
            {
                failures.Add($"{table.Name}: {ex.MessageText}");
            }
        }

        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
    }
}
