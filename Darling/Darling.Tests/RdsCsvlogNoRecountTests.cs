/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Threading.Tasks;
using Npgsql;
using Xunit;
using static Darling.Tests.RdsCsvlogDiscardSupport;

namespace Darling.Tests;

/// <summary>
/// #12603: a csvlog read that RDS answers with no marker leaves the position where it was, so the next read asks for the same bytes
/// again. The discards of the first read are not counted, and the read whose marker advances counts them once.
/// </summary>
public sealed class RdsCsvlogNoRecountTests
{
    /// <summary>The first read of a newest file starts inside a record and gets no marker. The same bytes come back on the next read with a
    /// marker. The cut head is counted once across the two reads, by the read that moved the position.</summary>
    [Theory]
    [InlineData("log events")]
    [InlineData("deadlocks")]
    [InlineData("plans")]
    public async Task AReadWithNoMarker_CountsItsHeadFragmentOnce_WhenTheSameBytesAreReadAgain(string reader)
    {
        var read = RestOf(Failed(1)) + Failed(2);
        var client = new ScriptedRds((read, false, null), (read, false, "A-1"));
        await using var store = NpgsqlDataSource.Create(DeadStore);
        var ingest = IngestorFor(reader, client, store);

        var first = await ingest();
        var second = await ingest();

        Assert.Equal(0, first.CsvRecordsDiscarded);
        Assert.Equal(1, second.CsvRecordsDiscarded);
        Assert.Equal(2, client.Downloads.Count);
        Assert.Null(client.Downloads[0].Marker);
        Assert.Null(client.Downloads[1].Marker);
    }
}
