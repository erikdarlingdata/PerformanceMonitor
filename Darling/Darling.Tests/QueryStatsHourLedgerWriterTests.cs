/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// Source and seam pins for the hour-ledger writer (#4605, plan lane 2). The live behaviour is
/// <see cref="QueryStatsHourLedgerWriterLiveTests"/> (it covers the upsert's place in the COPY's transaction); these pins
/// hold the SHAPE the live tests cannot see: that the ledger batch keys on the table the COPY writes, where the per-row
/// tally guard is called in <c>CopyBatchOnceAsync</c>, and that the interval's position is resolved from the schema.
/// </summary>
public sealed class QueryStatsHourLedgerWriterTests
{
    private static string Here([CallerFilePath] string thisFile = "") => thisFile;

    /// <summary>The body of <c>CopyBatchOnceAsync</c> with comments and string literals blanked (character-aligned), so a word in prose is not code.</summary>
    private static string CopyBatchOnceCode()
    {
        var path = Path.Combine(Path.GetDirectoryName(Here())!, "..", "PerformanceMonitor.Darling.Service", "DarlingCollectorRunner.cs");
        var text = RepoFile.ReadRepoFile(path);
        var start = text.IndexOf("private async Task<int> CopyBatchOnceAsync<TRow>(", StringComparison.Ordinal);
        Assert.True(start > 0);
        var end = text.IndexOf("private static List<string>? DistinctQueryStoreDatabases", start, StringComparison.Ordinal);
        Assert.True(end > start);
        return CSharpSourceWalker.StripCommentsAndStrings(text[start..end]);
    }

    [Fact]
    public void TheUpsert_IsOnlyForQueryStats_KeysOnTheStorageNameTheCopyWrites_AndTakesTheWritersTally()
    {
        var code = CopyBatchOnceCode();

        /* Keyed on the table the COPY writes, not on the CLR type: a query_stats-bound definition that is not the catalog's
           sealed QueryStatsCollector is counted too, or fails loudly (#4605). */
        Assert.Contains("var ledgerBatch = string.Equals(definition.TargetTable, QueryStatsCollector.Instance.TargetTable, StringComparison.OrdinalIgnoreCase);", code, StringComparison.Ordinal);
    }

    [Fact]
    public void TheTally_StartsOnTheAttemptsOwnWriter_BeforeTheFirstRow_AndANamedTransactionTermCoversTheLedger()
    {
        var code = CopyBatchOnceCode();
        var rowLoop = code.IndexOf("foreach (var row in rows)", StringComparison.Ordinal);

        /* A row that wrote the interval through another overload would be untallied: the batch fails before the COPY completes.
           The comparison lives in EnsureEveryRowTallied (its own test below fails without it), so this pins the CALL: it sits
           after the row loop, before the COPY completes, and directly inside `if (ledgerBatch)`. */
        var guard = code.IndexOf("QueryStatsHourLedgerWriter.EnsureEveryRowTallied(definition.Name, rowsWritten, writer.CountedWrites)", StringComparison.Ordinal);
        Assert.True(guard > rowLoop && guard < code.IndexOf("importer.CompleteAsync(", StringComparison.Ordinal));
        Assert.Matches(@"if \(ledgerBatch\)\s*\{\s*QueryStatsHourLedgerWriter\.EnsureEveryRowTallied\(definition\.Name, rowsWritten, writer\.CountedWrites\);", code);
    }

    [Fact]
    public void EnsureEveryRowTallied_ThrowsOnAnyMismatch_AndPassesOnEquality()
    {
        QueryStatsHourLedgerWriter.EnsureEveryRowTallied("query_stats", 3, 3);
        Assert.Throws<InvalidOperationException>(() => QueryStatsHourLedgerWriter.EnsureEveryRowTallied("query_stats", 3, 2));
        Assert.Throws<InvalidOperationException>(() => QueryStatsHourLedgerWriter.EnsureEveryRowTallied("query_stats", 3, 4));
        Assert.Throws<InvalidOperationException>(() => QueryStatsHourLedgerWriter.EnsureEveryRowTallied("query_stats", 1, 0));
    }

    [Fact]
    public void AddBatchAsync_WritesNothingForACountOfZero_BeforeAnyCommandIsBuilt()
    {
        var path = Path.Combine(Path.GetDirectoryName(Here())!, "..", "PerformanceMonitor.Darling.Storage", "QueryStatsHourLedgerWriter.cs");
        var code = CSharpSourceWalker.StripCommentsAndStrings(File.ReadAllText(path));
        var skip = code.IndexOf("if (count <= 0)", StringComparison.Ordinal);
        var command = code.IndexOf("new NpgsqlCommand(", StringComparison.Ordinal);

        Assert.True(skip > 0 && command > skip, "a count of 0 returns before a command is built (no round trip)");
        Assert.Contains("CommandTimeout = commandTimeoutSeconds", code, StringComparison.Ordinal);
    }

    [Fact]
    public void TheIntervalPosition_IsResolvedByName_AndIsTheColumnTheCopyNamesAtThatPosition()
    {
        var definition = QueryStatsCollector.Instance;
        var index = QueryStatsHourLedgerWriter.IntervalPayloadIndex(definition);

        Assert.Equal("sample_interval_seconds", definition.PayloadColumns[index].Name);
        Assert.Equal(CollectorColumnType.Integer, definition.PayloadColumns[index].Type);

        /* The COPY lists collection_time, server_id and server_name (and a collection id when the table has one) before the payload. */
        var copy = PgCollectorRowWriter.CopyCommandFor(definition);
        var open = copy.IndexOf('(', StringComparison.Ordinal);
        var close = copy.IndexOf(')', open);
        var columns = copy[(open + 1)..close].Split(',').Select(c => c.Trim()).ToArray();
        var prefix = 3 + (definition.IncludesCollectionId ? 1 : 0);
        Assert.Equal("sample_interval_seconds", columns[prefix + index]);
    }
}
