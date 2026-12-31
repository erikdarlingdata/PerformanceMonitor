/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using Npgsql;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10110: a refresh the store stopped for a resource (a read past <c>temp_file_limit</c>, a full disk, no memory, the statement time limit) says what the
/// store ran out of, where every other failure keeps the plain "did not load" words. A tab with a range picker adds that a shorter range reads less. A tab
/// with no range (Store Health and the other whole-store tabs) says the Viewer log has the details, since there is no range to shorten.
/// </summary>
[Collection("viewer-logger-statics")]
public sealed class ViewerStoreResourceFailureTextTests
{
    private static PostgresException Store(string sqlState) => new("store said no", "ERROR", "ERROR", sqlState);

    [Theory]
    [InlineData("53400", "The snapshot did not load because the store's temporary file limit was reached. Try a shorter range.")]
    [InlineData("53100", "The snapshot did not load because the store ran out of disk space. Try a shorter range.")]
    [InlineData("53200", "The snapshot did not load because the store ran out of memory. Try a shorter range.")]
    [InlineData("57014", "The snapshot did not load because the store stopped the read at its statement time limit. Try a shorter range.")]
    public void AStoreResourceError_OnATabWithARangePicker_NamesTheCauseAndTheShorterRange(string sqlState, string expected)
    {
        Assert.Equal(expected, ViewerRefreshFailure.PlainText("Queries > Active Queries", "snapshot read", null, Store(sqlState), hasRange: true));
    }

    [Theory]
    [InlineData("53400", "The snapshot did not load because the store's temporary file limit was reached. The Viewer log has the details.")]
    [InlineData("53100", "The snapshot did not load because the store ran out of disk space. The Viewer log has the details.")]
    [InlineData("53200", "The snapshot did not load because the store ran out of memory. The Viewer log has the details.")]
    [InlineData("57014", "The snapshot did not load because the store stopped the read at its statement time limit. The Viewer log has the details.")]
    public void AStoreResourceError_OnATabWithNoRange_NamesTheCauseAndNoRange(string sqlState, string expected)
    {
        var text = ViewerRefreshFailure.PlainText("Store Health", "snapshot read", null, Store(sqlState));

        Assert.Equal(expected, text);
        Assert.DoesNotContain("range", text, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void AStoreResourceError_BehindAWrapper_IsFoundInTheChain()
    {
        var wrapped = new InvalidOperationException("wrapper", new IOException("transport", Store("53400")));

        var withRange = ViewerRefreshFailure.PlainText("Queries > Active Queries", "snapshot read", null, wrapped, hasRange: true);
        Assert.Contains("snapshot", withRange);
        Assert.Contains("temporary file limit", withRange);
        Assert.Contains("shorter range", withRange);
        var noRange = ViewerRefreshFailure.PlainText("Store Health", "snapshot read", null, wrapped);
        Assert.Contains("snapshot", noRange);
        Assert.Contains("temporary file limit", noRange);
        Assert.Contains("Viewer log", noRange);
        Assert.DoesNotContain("shorter range", noRange);
    }

    [Fact]
    public void ARefreshFailure_OnAStoreResourceError_ReportsTheSameWords_AndTheRestNoteFollows()
    {
        var text = ViewerRefreshFailure.Report("srv: Queries > Active Queries", "snapshot read", 523, Store("53400"), hasRange: true);
        var chart = ViewerRefreshFailure.Report("srv: Queries > Top Queries by Duration", "slicer read", 523, Store("53400"), ViewerRefreshFailure.GridIsCurrent, hasRange: true);
        var noRange = ViewerRefreshFailure.Report("Store Health", "snapshot read", 523, Store("53400"));

        Assert.Contains("snapshot", text);
        Assert.Contains("temporary file limit", text);
        Assert.Contains("shorter range", text);
        Assert.Contains("chart", chart);
        Assert.Contains("temporary file limit", chart);
        Assert.Contains("shorter range", chart);
        Assert.Contains("grid is current", chart);
        Assert.Contains("snapshot", noRange);
        Assert.Contains("temporary file limit", noRange);
        Assert.Contains("Viewer log", noRange);
        Assert.DoesNotContain("shorter range", noRange);
    }

    /// <summary>A tab that does not say whether it has a range picker never promises one: the remedy is opt-in per call site.</summary>
    [Fact]
    public void ARefreshFailure_WithNoRangeSaid_NeverNamesARange()
    {
        var text = ViewerRefreshFailure.Report("Store Health", "snapshot read", 523, Store("53200"));

        Assert.Equal("The snapshot did not load because the store ran out of memory. The Viewer log has the details.", text);
        Assert.DoesNotContain(ViewerRefreshFailure.ShorterRange, text, StringComparison.Ordinal);
    }

    [Fact]
    public void ATabWithNoNamedRead_NamesTheCauseToo()
    {
        var overview = ViewerRefreshFailure.PlainText("Overview", null, null, Store("53200"), hasRange: true);
        Assert.Contains("Overview", overview);
        Assert.Contains("out of memory", overview);
        Assert.Contains("shorter range", overview);
        var storeHealth = ViewerRefreshFailure.PlainText("Store Health", null, null, Store("53200"));
        Assert.Contains("Store Health", storeHealth);
        Assert.Contains("out of memory", storeHealth);
        Assert.Contains("Viewer log", storeHealth);
    }

    [Theory]
    [InlineData("42P01")]
    [InlineData("08006")]
    [InlineData("40P01")]
    public void AnyOtherStoreError_KeepsTheGenericWords(string sqlState)
    {
        var text = ViewerRefreshFailure.PlainText("Queries > Active Queries", "snapshot read", null, Store(sqlState));
        Assert.Contains("snapshot", text);
        Assert.DoesNotContain("because", text);
    }

    [Fact]
    public void ANonStoreFailure_AndNoFailureAtAll_KeepTheGenericWords()
    {
        var fault = ViewerRefreshFailure.PlainText("Queries > Active Queries", "snapshot read", null, new IOException("reset"));
        Assert.Contains("snapshot", fault);
        Assert.DoesNotContain("because", fault);
        Assert.DoesNotContain("reset", fault);
        var noFault = ViewerRefreshFailure.PlainText("Queries > Active Queries", "snapshot read");
        Assert.Contains("snapshot", noFault);
        Assert.DoesNotContain("because", noFault);
        var noRead = ViewerRefreshFailure.PlainText("Overview", null, null, new IOException("reset"));
        Assert.Contains("Overview", noRead);
        Assert.Contains("Viewer log", noRead);
        Assert.DoesNotContain("because", noRead);
        Assert.DoesNotContain("reset", noRead);
    }

    /// <summary>The driver reports a read the caller cancelled as an OperationCanceledException that carries the store's 57014, which is the caller's doing and not a time limit.</summary>
    [Fact]
    public void ACancelledRead_ThatCarriesTheStores57014_IsNotAStatementTimeLimit()
    {
        var cancelled = new OperationCanceledException("The read was cancelled.", Store("57014"));

        Assert.Null(ViewerRefreshFailure.StoreResourceCause(cancelled));
        Assert.Equal("The snapshot did not load.", ViewerRefreshFailure.PlainText("Queries > Active Queries", "snapshot read", null, cancelled));
        Assert.NotNull(ViewerRefreshFailure.StoreResourceCause(Store("57014")));
    }

    [Fact]
    public void TheStoreResourceCause_IsNull_ForAnythingButTheFourResourceErrors()
    {
        Assert.Null(ViewerRefreshFailure.StoreResourceCause(new TimeoutException("client side")));
        Assert.Null(ViewerRefreshFailure.StoreResourceCause(Store("23505")));
        Assert.NotNull(ViewerRefreshFailure.StoreResourceCause(Store("53400")));
    }
}
