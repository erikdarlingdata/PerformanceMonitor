/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #11715: seeds the full-size store into a temp folder and prints how long it took, the store's size, the archive files and the rows
/// of each table. It asserts only that the seed finishes under the 3 minute bar. It runs only when <c>PM_TIMING_HARNESS</c> is
/// <c>1</c>. <c>PM_TIMING_OUT</c> is a file the report is also written to.
/// </summary>
[Collection("timing")]
public sealed class LiteSpeedBudgetStoreTimingTests
{
    private readonly ITestOutputHelper _output;

    public LiteSpeedBudgetStoreTimingTests(ITestOutputHelper output) => _output = output;

    /// <summary>Every base table of the store with no row in it, so a table the collectors write but the seed missed shows.</summary>
    private static List<string> EmptyTables(string storePath)
    {
        using var duckDb = new PerformanceMonitorLite.Database.DuckDbInitializer(storePath);
        duckDb.InitializeAsync().GetAwaiter().GetResult();
        /* Synchronous on purpose: the database lock is thread-affine (#2463). */
        using var readLock = duckDb.AcquireReadLock();
        using var connection = duckDb.CreateConnection();
        connection.Open();
        var tables = new List<string>();
        using (var cmd = connection.CreateCommand())
        {
            cmd.CommandText = "SELECT table_name FROM information_schema.tables WHERE table_schema = 'main' AND table_type = 'BASE TABLE' ORDER BY 1";
            using var reader = cmd.ExecuteReader();
            while (reader.Read()) tables.Add(reader.GetString(0));
        }

        var empty = new List<string>();
        foreach (var table in tables)
        {
            using var count = connection.CreateCommand();
            count.CommandText = "SELECT count(*) FROM \"" + table + "\"";
            if (Convert.ToInt64(count.ExecuteScalar(), CultureInfo.InvariantCulture) == 0) empty.Add(table);
        }

        return empty;
    }

    [Fact]
    public async Task FullSizeSeedTimesAndSizes()
    {
        Assert.SkipUnless(Environment.GetEnvironmentVariable("PM_TIMING_HARNESS") == "1", "Timing harness: set PM_TIMING_HARNESS=1 to run.");

        var root = Path.Combine(Path.GetTempPath(), "LiteSeed_" + Guid.NewGuid().ToString("N")[..8]);
        try
        {
            var started = DateTime.UtcNow;
            var seeded = await LiteSpeedBudgetStore.SeedAsync(root, DateTime.UtcNow, TestContext.Current.CancellationToken);
            var elapsed = DateTime.UtcNow - started;

            var bytes = Directory.GetFiles(root, "*", SearchOption.AllDirectories).Sum(f => new FileInfo(f).Length);
            var lines = new System.Collections.Generic.List<string>
            {
                $"seed seconds {elapsed.TotalSeconds:F1} (insert {seeded.InsertSeconds:F1}, archive {seeded.ArchiveSeconds:F1})",
                $"store size MB {bytes / 1048576.0:F0} (store file MB {new FileInfo(seeded.StorePath).Length / 1048576.0:F0})",
                $"archive pass seconds {string.Join(" ", seeded.ArchivePassSeconds.Select(x => x.ToString("F1", CultureInfo.InvariantCulture)))}, newest-row build {seeded.NewestRowSeconds:F1}",
                $"archive files {seeded.ArchiveFileCount} in {seeded.ArchivePasses} passes, stamp days {string.Join(",", seeded.ArchiveStampDays)}",
                "archive files per table: " + string.Join("; ", seeded.ArchiveFilesByTable.GroupBy(p => p.Value).OrderBy(g => g.Key).Select(g => $"{g.Key} file(s) in {g.Count()} tables" + (g.Key > 1 ? " (" + string.Join(",", g.Select(p => p.Key)) + ")" : ""))),
                "zero-row tables: " + string.Join(", ", seeded.RowsByTable.Where(p => p.Value == 0).Select(p => p.Key)),
                $"tables {seeded.RowsByTable.Count} rows {seeded.RowsByTable.Values.Sum()}",
            };
            lines.Add("empty tables in the store: " + string.Join(", ", EmptyTables(seeded.StorePath)));
            lines.AddRange(seeded.RowsByTable.OrderByDescending(p => p.Value).Select(p => $"  {p.Key} {p.Value}"));
            foreach (var line in lines) _output.WriteLine(line);
            var outFile = Environment.GetEnvironmentVariable("PM_TIMING_OUT");
            if (!string.IsNullOrEmpty(outFile)) File.WriteAllLines(outFile, lines);

            Assert.True(elapsed < TimeSpan.FromMinutes(3), $"the seed took {elapsed.TotalSeconds:F0} seconds");
        }
        finally
        {
            try { Directory.Delete(root, recursive: true); } catch { /* Best-effort cleanup */ }
        }
    }
}
