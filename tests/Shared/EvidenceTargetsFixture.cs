/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.TestsShared;

/// <summary>
/// #10260: one set of Query Store rows that both products' investigation evidence reads (<c>regression_targets</c>) are run over, with the one candidate set both must give.
/// Darling's test seeds it into the PostgreSQL store and Lite's into DuckDB; each asserts the same <see cref="Expected"/>, so a read that groups, floors or picks differently in one
/// product fails there. Each row is one snapshot of one (query, plan_id) in its own interval. A higher <see cref="Row.Rank"/> ran later.
/// </summary>
internal static class EvidenceTargetsFixture
{
    internal sealed record Row(long Query, long Plan, long Interval, int Rank, long Executions, long CpuUs, string? Hash);

    /// <summary>
    /// Query 1: one plan_id carries a cheap hash and, later, a costly one (the shape of equivalence query 12). Query 2: a plan_id mixes rows with no hash, the cheapest of the query,
    /// with a costly hashed group (query 13). Query 3: a group with no hash is the newest (query 20). Query 4: one hash under two plan_ids is one plan, so there is no pair. Query 5: a
    /// cheap group with one execution is below the floor, so the only eligible group has no pair. Query 6: a newest group with one execution is below the floor too, so the pair is the
    /// two eligible groups. Query 7: the newest hash sits under plan 9 and plan 5, which also holds a third hash, so it is named by plan 9, the id no other hash holds.
    /// </summary>
    internal static readonly IReadOnlyList<Row> Rows =
    [
        new(1, 1, 101, 1, 200, 100, "0xA1"),
        new(1, 1, 102, 3, 200, 1000, "0xB1"),

        new(2, 132, 201, 1, 200, 100, "0xCHEAP2"),
        new(2, 131, 202, 2, 200, 10, null),
        new(2, 131, 203, 3, 200, 1000, "0xCOSTLY2"),

        new(3, 201, 301, 1, 200, 100, "0xCHEAP3"),
        new(3, 202, 302, 2, 200, 1000, "0xCOSTLY3"),
        new(3, 203, 303, 3, 200, 1000, null),

        new(4, 5, 401, 1, 200, 100, "0xH4"),
        new(4, 9, 402, 2, 200, 1000, "0xH4"),

        new(5, 1, 501, 1, 1, 1, "0xONE5"),
        new(5, 2, 502, 2, 200, 1000, "0xREG5"),

        new(6, 1, 601, 1, 200, 100, "0xC6"),
        new(6, 2, 602, 2, 200, 1000, "0xK6"),
        new(6, 3, 603, 3, 1, 5000, "0xN6"),

        new(7, 7, 701, 1, 200, 100, "0xH3"),
        new(7, 5, 702, 2, 200, 300, "0xH2"),
        new(7, 9, 703, 3, 200, 1000, "0xH1"),
        new(7, 5, 704, 4, 200, 1000, "0xH1"),
    ];

    /// <summary>The targets both reads give, as <c>query|good plan_id|good hash|bad plan_id|bad hash</c>, in ordinal order.</summary>
    internal static readonly IReadOnlyList<string> Expected =
    [
        "1|1|0xA1|1|0xB1",
        "2|132|0xCHEAP2|131|0xCOSTLY2",
        "3|201|0xCHEAP3|202|0xCOSTLY3",
        "6|1|0xC6|2|0xK6",
        "7|7|0xH3|9|0xH1",
    ];
}
