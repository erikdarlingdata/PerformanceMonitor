// Copyright (c) Erik Darling Data. All rights reserved.
// Licensed under the terms in the LICENSE file in the repository root.

using System;
using System.Linq;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// V101 (#2655) — PostgreSQL 18's measured I/O byte totals.
///
/// <para>18 removed <c>op_bytes</c> from <c>pg_stat_io</c>, and both byte figures the I/O read serves were
/// derived from it, so on 18 they came back null with nothing saying why. The three columns 18 replaced it
/// with are a DIFFERENT quantity, not a rename: <c>op_bytes</c> was the per-operation block size that a
/// reader multiplies by a count to ESTIMATE volume, while these are measured totals. 18 also introduced
/// vectored reads, so one entry in <c>reads</c> can cover several blocks — measured on a real 18.6 target
/// through the running service, <c>client backend/bulkread</c> reported 4,742 reads against 448,724,992
/// bytes, which the old estimate would have called 38,846,464. An 11.6x undercount, not a rounding
/// difference. That is why the two must never be served under the same name without saying which is
/// which.</para>
/// </summary>
public sealed class Pg18IoBytesTests
{
    /* ---------------- the rung ---------------- */

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        Assert.Equal("pg18-io-bytes", PgMigrations.Scripts.Single(s => s.Version == 101).Name);
    }

    /* ---------------- the read ---------------- */

    /// <summary>
    /// The SELECT list and the positional reader have to agree; a mismatch here shifts every column after
    /// the gap and reports one counter's value under another's name.
    /// </summary>
    [Fact]
    public void TheReadsSelectListMatchesThePositionalReader()
    {
        var sql = DarlingPgIoReader.PgIoSql;

        /* Anchored WITHOUT leading whitespace: PgIoSql is a raw string literal, so the compiler strips the
           common indentation and the runtime string is not indented the way the source file is. */
        var fromIdx = sql.IndexOf("FROM differenced", StringComparison.Ordinal);
        var outer = sql[sql.LastIndexOf("SELECT", fromIdx, StringComparison.Ordinal)..fromIdx];

        var items = outer
            .Split('\n')
            .Select(l => l.Trim())
            .Where(l => l.Length > 0 && !l.StartsWith("/*", StringComparison.Ordinal)
                        && !l.StartsWith("*", StringComparison.Ordinal)
                        && !l.StartsWith("SELECT", StringComparison.Ordinal))
            .Count(l => l.Contains(" AS ", StringComparison.Ordinal)
                        || l.TrimEnd(',') is "backend_type" or "object_type" or "context");

        /* 15 before this rung, plus read_bytes, write_bytes, extend_bytes and byte_counters_tracked, plus the
           two window totals #3541 A7 appended (window_total_reads, window_total_read_time_ms) - which the
           positional reader lifts onto the PAGE at ordinals 19 and 20 rather than onto the row, plus the write and
           extend volumes' own flags (#13527) and timed_reads (#13450). */
        Assert.Equal(24, items);
    }
}
