/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Analysis;
using PerformanceMonitor.Darling.Service.Mcp;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>#12277: the ranking and overlap decisions behind get_pg_index_candidates, over rows already read from the store.</summary>
public sealed class PgIndexCandidatesTests
{
    private static readonly IReadOnlyDictionary<(string, string, string), PgIndexGapsFinding.TableRate> NoRates =
        new Dictionary<(string, string, string), PgIndexGapsFinding.TableRate>();

    private static DarlingPgIndexCandidateReader.QualstatsRow Predicate(string table, string column, long queryId = 1, long filtered = 900, long evaluated = 1000, string op = "=") =>
        new("app", "public", table, column, op, queryId, 10, evaluated, filtered, 0.1);

    private static DarlingPgIndexGapsReader.PgIndexGapRow ForeignKey(string table, string columns, bool? partitioned = false, long tableBytes = 1_000_000) =>
        new("app", "public", table, PgIndexGapsCollector.KindForeignKey, null, null, columns, columns, table + "_fk", "public", "parent",
            null, null, tableBytes, null, null, null, DateTime.UtcNow, null, null, null, null, null, partitioned);

    private static DarlingPgIndexCandidateReader.ExistingIndexRow Existing(string table, string name, string definition, bool partial = false, string method = "btree") =>
        new("app", "public", table, name, method, definition, true, partial, false);

    [Fact]
    public void EachSourceGivesACandidate_AndTheSameColumnsFromBothAreOneCandidateNamingBoth()
    {
        var candidates = PgIndexCandidates.Build(
            [Predicate("orders", "status"), Predicate("orders", "customer_id", queryId: 7)],
            [ForeignKey("orders", "customer_id"), ForeignKey("items", "\"Order Id\"")],
            [],
            NoRates);

        Assert.Equal(3, candidates.Count);
        var both = Assert.Single(candidates, c => c.Table == "orders" && c.Columns.SequenceEqual(["customer_id"]));
        Assert.Equal(["fk", "qualstats"], both.Sources);
        Assert.Equal(7, Assert.Single(both.QueriesServed).QueryId);
        Assert.Equal("CREATE INDEX CONCURRENTLY ON public.orders (customer_id);", both.CreateStatement);

        var predicateOnly = Assert.Single(candidates, c => c.Columns.SequenceEqual(["status"]));
        Assert.Equal(["qualstats"], predicateOnly.Sources);
        Assert.Equal(90.0, predicateOnly.FilteredPct!.Value, 6);

        var fkOnly = Assert.Single(candidates, c => c.Table == "items");
        Assert.Equal(["fk"], fkOnly.Sources);
        Assert.Equal(["Order Id"], fkOnly.Columns);
        Assert.Equal("CREATE INDEX CONCURRENTLY ON public.items (\"Order Id\");", fkOnly.CreateStatement);
        Assert.Null(fkOnly.RowsFiltered);

        /* Both sources agree on one, so it ranks first. */
        Assert.Same(both, candidates[0]);
    }

    [Fact]
    public void ACandidateThatIsAPrefixOfAnExistingIndex_ReadsCoveredBy_AndRanksLast()
    {
        var candidates = PgIndexCandidates.Build(
            [Predicate("orders", "customer_id", filtered: 5_000_000), Predicate("orders", "status", filtered: 10)],
            [],
            [Existing("orders", "ix_cust_created", "CREATE INDEX ix_cust_created ON public.orders USING btree (customer_id, created_at DESC) INCLUDE (total)")],
            NoRates);

        var covered = Assert.Single(candidates, c => c.Columns.SequenceEqual(["customer_id"]));
        Assert.Equal(("covered_by", "ix_cust_created"), (covered.Overlap.Kind, covered.Overlap.Index));
        /* The second column of an index does not serve a predicate on it. */
        var none = Assert.Single(candidates, c => c.Columns.SequenceEqual(["status"]));
        Assert.Equal("none", none.Overlap.Kind);
        Assert.Same(covered, candidates[^1]);
    }

    [Fact]
    public void SameAndCovers_AreToldApart_AndPartialExpressionAndNonBtreeIndexesNeverCount()
    {
        var candidates = PgIndexCandidates.Build(
            [Predicate("t", "a"), Predicate("t", "b"), Predicate("t", "c")],
            [ForeignKey("t", "\"a\", \"b\"")],
            [
                Existing("t", "ix_a", "CREATE INDEX ix_a ON public.t USING btree (a)"),
                Existing("t", "ix_c_partial", "CREATE INDEX ix_c_partial ON public.t USING btree (c) WHERE (c > 0)", partial: true),
                Existing("t", "ix_b_hash", "CREATE INDEX ix_b_hash ON public.t USING hash (b)", method: "hash"),
                Existing("t", "ix_lower_b", "CREATE INDEX ix_lower_b ON public.t USING btree (lower(b))"),
            ],
            NoRates);

        Assert.Equal(("same", "ix_a"), Kind(candidates, "a"));
        Assert.Equal(("none", null), Kind(candidates, "b"));
        Assert.Equal(("none", null), Kind(candidates, "c"));
        /* ix_a leads the foreign key's (a, b): building the pair covers the existing single column index. */
        Assert.Equal(("covers", "ix_a"), Kind(candidates, "a", "b"));

        static (string, string?) Kind(List<PgIndexCandidates.Candidate> all, params string[] columns)
        {
            var c = Assert.Single(all, x => x.Columns.SequenceEqual(columns));
            return (c.Overlap.Kind, c.Overlap.Index);
        }
    }

    [Fact]
    public void ATableWithNoStoredIndex_IsUnknown_NotNone()
    {
        var candidates = PgIndexCandidates.Build([Predicate("small", "k")], [], [], NoRates);
        Assert.Equal("unknown", Assert.Single(candidates).Overlap.Kind);
    }

    [Fact]
    public void ADefinitionsKeyColumnsAreParsed_ForQuotedNamesSortOrderAndOperatorClasses()
    {
        Assert.Equal(["a", "B c", "d"], PgIndexCandidates.KeyColumnsOf("CREATE INDEX x ON public.t USING btree (a, \"B c\" DESC NULLS LAST, d text_pattern_ops) INCLUDE (e, f)"));
        Assert.Equal(["a"], PgIndexCandidates.KeyColumnsOf("CREATE UNIQUE INDEX x ON s.t USING btree (a COLLATE \"C\")"));
        Assert.Null(PgIndexCandidates.KeyColumnsOf("CREATE INDEX x ON public.t USING btree (lower(a))"));
        Assert.Null(PgIndexCandidates.KeyColumnsOf("CREATE INDEX x ON public.t USING btree ((a + 1))"));
    }

    [Fact]
    public void APartitionedTable_DropsConcurrently_ForTheForeignKeyAndForAPredicateOnTheSameTable()
    {
        var candidates = PgIndexCandidates.Build(
            [Predicate("events", "kind")],
            [ForeignKey("events", "parent_id", partitioned: true), ForeignKey("plain", "parent_id", partitioned: false)],
            [],
            NoRates);

        Assert.Equal("CREATE INDEX ON public.events (parent_id);", candidates.Single(c => c.Table == "events" && c.Columns[0] == "parent_id").CreateStatement);
        Assert.Equal("CREATE INDEX ON public.events (kind);", candidates.Single(c => c.Columns[0] == "kind").CreateStatement);
        Assert.Equal("CREATE INDEX CONCURRENTLY ON public.plain (parent_id);", candidates.Single(c => c.Table == "plain").CreateStatement);
    }

    [Fact]
    public void WriteCost_IsNullWhenTheCountersAreAbsent_AndADailyRateWhenTheyAreNot()
    {
        var rates = new Dictionary<(string, string, string), PgIndexGapsFinding.TableRate>
        {
            [PgIndexCandidates.TableKey("app", "public", "hot")] = new(Inserts: 100, Updates: 200, Deletes: 100, HotUpdates: 150, SpanSeconds: 86400),
        };
        var candidates = PgIndexCandidates.Build([Predicate("hot", "a"), Predicate("cold", "a")], [], [], rates);

        Assert.Null(candidates.Single(c => c.Table == "cold").WriteCost);
        var cost = candidates.Single(c => c.Table == "hot").WriteCost!;
        Assert.Equal(400.0, cost.InsUpdDelPerDay!.Value, 6);
        Assert.Equal(0.75, cost.HotUpdateShare!.Value, 6);

        /* No difference to take (one sample, span 0) is no rate at all. */
        Assert.Null(PgIndexCandidates.WriteCostOf(new PgIndexGapsFinding.TableRate(0, 0, 0, 0, 0)));
        Assert.Null(PgIndexCandidates.WriteCostOf(null));
    }

    [Fact]
    public void TheTopStatus_IsEmptyOnlyWhenEverySourceThatCanRunReadClean()
    {
        static DarlingMcpPgIndexCandidateTools.SourceResult S(string name, string state) => new(name, state, null, 0);

        Assert.Equal("ok", DarlingMcpPgIndexCandidateTools.TopStatus([S("qualstats", "used")], 1));
        Assert.Equal("empty", DarlingMcpPgIndexCandidateTools.TopStatus([S("qualstats", "empty"), S("fk", "empty")], 0));
        Assert.Equal("empty", DarlingMcpPgIndexCandidateTools.TopStatus([S("qualstats", "not_collected"), S("fk", "empty")], 0));
        Assert.Equal("unavailable", DarlingMcpPgIndexCandidateTools.TopStatus([S("qualstats", "unavailable"), S("fk", "empty")], 0));
        Assert.Equal("precondition", DarlingMcpPgIndexCandidateTools.TopStatus([S("qualstats", "precondition"), S("fk", "empty")], 0));
        Assert.Equal("not_collected", DarlingMcpPgIndexCandidateTools.TopStatus([S("qualstats", "not_collected"), S("fk", "not_collected")], 0));
    }
}
