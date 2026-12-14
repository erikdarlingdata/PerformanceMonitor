using System;
using System.Collections.Generic;
using System.Text.Json;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #6523: one reader of DuckDB's EXPLAIN ANALYZE / enable_profiling JSON for every test that counts what a read scanned.
/// DuckDB 2.0 moved the plan under a root "operator" array and renamed the node keys (operator_type -> type,
/// operator_cardinality -> intermediate_rows, operator_rows_scanned -> rows_scanned), so a test that reads the 1.x keys finds
/// no node and counts nothing. The old keys are still read, so a profile of either shape gives the same answer.
/// </summary>
internal static class DuckDbProfileJson
{
    /// <summary>
    /// Every object in a profile. It follows every property and array and not only "children" and "operator", so a plan nested a
    /// level deeper than this release puts it is still found. It keeps its own stack: a plan can be thousands of levels deep.
    /// </summary>
    internal static IEnumerable<JsonElement> Operators(JsonElement root)
    {
        var pending = new Stack<JsonElement>();
        pending.Push(root);
        while (pending.Count > 0)
        {
            var element = pending.Pop();
            if (element.ValueKind == JsonValueKind.Object)
            {
                yield return element;
                foreach (var property in element.EnumerateObject())
                {
                    pending.Push(property.Value);
                }
            }
            else if (element.ValueKind == JsonValueKind.Array)
            {
                foreach (var item in element.EnumerateArray())
                {
                    pending.Push(item);
                }
            }
        }
    }

    /// <summary>The node's physical operator type (TABLE_SCAN, WINDOW and so on), or empty.</summary>
    internal static string Type(JsonElement node) =>
        (Property(node, "operator_type", "type") is { ValueKind: JsonValueKind.String } t ? t.GetString() : null)?.Trim() ?? "";

    /// <summary>The rows the node produced, or null when it reports none.</summary>
    internal static long? RowsOut(JsonElement node) => Number(node, "operator_cardinality", "intermediate_rows");

    /// <summary>The rows the node read before its filters, or null when it reports none.</summary>
    internal static long? RowsScanned(JsonElement node) => Number(node, "operator_rows_scanned", "rows_scanned");

    /// <summary>The seconds the node spent (operator_timing in 1.x, timing in 2.0), or null when it reports none.</summary>
    internal static double? Seconds(JsonElement node) =>
        Property(node, "operator_timing", "timing") is { ValueKind: JsonValueKind.Number } value ? value.GetDouble() : null;

    /// <summary>The scan's table function (READ_PARQUET) or table name from extra_info, or empty.</summary>
    internal static string Source(JsonElement node)
    {
        if (node.TryGetProperty("extra_info", out var info) && info.ValueKind == JsonValueKind.Object)
        {
            foreach (var key in new[] { "Function", "Table" })
            {
                if (info.TryGetProperty(key, out var value))
                {
                    return value.ToString().Trim();
                }
            }
        }

        return "";
    }

    /// <summary>True for a node that reads a Parquet file.</summary>
    internal static bool IsParquetScan(JsonElement node) =>
        string.Equals(Source(node), "READ_PARQUET", StringComparison.OrdinalIgnoreCase);

    /// <summary>True for a node that reads a table, a view's table or a Parquet file.</summary>
    internal static bool IsScan(JsonElement node) =>
        IsParquetScan(node) || Type(node) is "TABLE_SCAN" or "SEQ_SCAN" or "READ_PARQUET";

    /// <summary>The scan's label for a failure message: its source when it has one, else its type.</summary>
    internal static string Label(JsonElement node) => Source(node) is { Length: > 0 } source ? source : Type(node);

    private static JsonElement? Property(JsonElement node, string first, string second) =>
        node.TryGetProperty(first, out var value) ? value : node.TryGetProperty(second, out value) ? value : null;

    private static long? Number(JsonElement node, string first, string second) =>
        Property(node, first, second) is not { } value ? null
        : value.ValueKind == JsonValueKind.Number ? value.GetInt64()
        : long.TryParse(value.ToString(), System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var parsed) ? parsed
        : null;
}
