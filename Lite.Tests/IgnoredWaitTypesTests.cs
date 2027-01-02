using System;
using System.Collections.Generic;
using System.Linq;
using DuckDB.NET.Data;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #1240: the wait-stats tab filters ignored waits at display time via
/// <see cref="IgnoredWaitTypes.BuildExclusionClause"/>, so benign waits already collected into the
/// DuckDB don't surface in the tab/picker. Guards the SQL fragment + its injection-safety sanitization.
/// </summary>
public class IgnoredWaitTypesTests
{
    [Fact]
    public void BuildExclusionClause_Empty_ReturnsEmptyString()
    {
        Assert.Equal("", IgnoredWaitTypes.BuildExclusionClause(new string[0]));
        Assert.Equal("", IgnoredWaitTypes.BuildExclusionClause(null));
    }

    /// <summary>A stored name with a trailing space is hidden with its clean name, a name in other case is kept, and a row with no
    /// name is dropped: the rows a NOT IN list over the trimmed name keeps.</summary>
    [Fact]
    public void BuildExclusionClause_KeepsTheRowsANotInListKeeps()
    {
        using var connection = OpenWithWaits("SOS_WORK_DISPATCHER", "SOS_WORK_DISPATCHER ", "sos_work_dispatcher", "CXPACKET", "CXPACKET ", "SLEEP_TASK", null);
        var clause = IgnoredWaitTypes.BuildExclusionClause(new[] { "SOS_WORK_DISPATCHER", "SLEEP_TASK" });

        var kept = KeptBy(connection, clause);

        Assert.Equal(new[] { "sos_work_dispatcher", "CXPACKET", "CXPACKET " }, kept);
        Assert.Equal(KeptBy(connection, "AND rtrim(wait_type) NOT IN ('SOS_WORK_DISPATCHER', 'SLEEP_TASK')"), kept);
    }

    /// <summary>#14678: DuckDB runs an IN list of constants as one comparison per name on every row it reads, so the plan of a
    /// filtered read must hold none.</summary>
    [Fact]
    public void BuildExclusionClause_DoesNotPlanAComparisonPerName()
    {
        using var connection = OpenWithWaits("CXPACKET", "SLEEP_TASK");

        Assert.Contains("NOTIN(", PlanOf(connection, "AND rtrim(wait_type) NOT IN ('SOS_WORK_DISPATCHER', 'SLEEP_TASK')"));
        Assert.DoesNotContain("IN(", PlanOf(connection, IgnoredWaitTypes.BuildExclusionClause(new[] { "SOS_WORK_DISPATCHER", "SLEEP_TASK" })));
    }

    [Fact]
    public void BuildExclusionClause_DropsUnsafeNames()
    {
        // A real wait_type is always an identifier; drop anything else so the inlined SQL can't be injected.
        using var connection = OpenWithWaits("GOOD_WAIT", "ALSO_OK", "CXPACKET");
        var clause = IgnoredWaitTypes.BuildExclusionClause(new[] { "GOOD_WAIT", "bad'); DROP TABLE x;--", "ALSO_OK" });

        Assert.DoesNotContain("DROP", clause);
        Assert.Equal(new[] { "CXPACKET" }, KeptBy(connection, clause));
    }

    private static DuckDBConnection OpenWithWaits(params string?[] names)
    {
        var connection = new DuckDBConnection("Data Source=:memory:");
        connection.Open();
        using var create = connection.CreateCommand();
        create.CommandText = "CREATE TABLE waits (id INTEGER, wait_type VARCHAR)";
        create.ExecuteNonQuery();
        for (var i = 0; i < names.Length; i++)
        {
            using var insert = connection.CreateCommand();
            insert.CommandText = "INSERT INTO waits VALUES ($1, $2)";
            insert.Parameters.Add(new DuckDBParameter { Value = i });
            insert.Parameters.Add(new DuckDBParameter { Value = (object?)names[i] ?? DBNull.Value });
            insert.ExecuteNonQuery();
        }

        return connection;
    }

    private static List<string?> KeptBy(DuckDBConnection connection, string clause)
    {
        using var command = connection.CreateCommand();
        command.CommandText = $"SELECT wait_type FROM waits WHERE id >= 0 {clause} ORDER BY id";
        using var reader = command.ExecuteReader();
        var kept = new List<string?>();
        while (reader.Read())
        {
            kept.Add(reader.IsDBNull(0) ? null : reader.GetString(0));
        }

        return kept;
    }

    private static string PlanOf(DuckDBConnection connection, string clause)
    {
        using var command = connection.CreateCommand();
        command.CommandText = $"EXPLAIN (FORMAT JSON) SELECT wait_type FROM waits WHERE id >= 0 {clause}";
        using var reader = command.ExecuteReader();
        Assert.True(reader.Read());
        return string.Concat(reader.GetString(1).Where(c => !char.IsWhiteSpace(c)));
    }
}
