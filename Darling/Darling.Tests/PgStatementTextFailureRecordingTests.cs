/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using Npgsql;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5320: the hourly statement text fetch runs the statement filter's pattern on the monitored target under a
/// 60 s command timeout. A fetch that fails (a timeout above all) is recorded as an ERROR row in the collection
/// log under the fetch's own name, so it shows in collection health; before this it only reached the service log.
/// </summary>
public sealed class PgStatementTextFailureRecordingTests
{
    [Fact]
    public void ATimeoutIsNamedAsOneWithItsDeadline()
    {
        var timeout = new NpgsqlException("Exception while reading from stream", new TimeoutException("Timeout during reading attempt"));

        var message = PgStatementText.DescribeFailure(timeout);

        Assert.Contains("timed out after 60 s", message, StringComparison.Ordinal);
        Assert.Contains("no statement text was stored", message, StringComparison.Ordinal);
        Assert.Contains("Exception while reading from stream", message, StringComparison.Ordinal);
    }

    [Fact]
    public void AnyOtherFailureKeepsItsOwnMessage()
    {
        Assert.Equal("the target refused the read", PgStatementText.DescribeFailure(new InvalidOperationException("the target refused the read")));
    }


}
