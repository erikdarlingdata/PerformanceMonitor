/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// The plan chain: <c>PG_PLAN_REGRESSION</c> → the statement's <c>PG_BAD_ACTOR_&lt;queryid&gt;</c> (through
/// <see cref="PgTargetFactKeys.BadActorFamily"/>), <c>PG_PARAMETER_SENSITIVITY</c> → <c>PG_PLAN_REGRESSION</c>,
/// <c>ANOMALY_PG_PLAN_REGRESSION</c> → <c>PG_PLAN_REGRESSION</c>, and <c>PG_SEQ_SCAN_ADVISORY</c> → the bad actor and →
/// <c>PG_PLAN_REGRESSION</c> when the same statement does the scan (<see cref="PgTargetScorer.SeqScanTopStatement"/>,
/// never a compare on <c>ObjectName</c>, which is the relation).
/// Predicates read the destination's <see cref="Fact.BaseSeverity"/>, never <see cref="Fact.Severity"/>: an amplifier
/// must not open the edge that then corroborates it. A base-0 context fact cannot open an edge.
/// Edges FROM a bad actor into this family are declared in <c>PgTargetRelationshipGraph.Query.cs</c>.
/// <see cref="PgTargetRelationshipGraph.ResolveBadActor"/> has no per-statement input and resolves to the top bad
/// actor, so the regression edge opens only when that actor IS the regressed statement
/// (<see cref="PgTargetScorer.SameStatementFired"/>). Otherwise the story ends at the regression.
/// </summary>
public sealed partial class PgTargetRelationshipGraph
{
    private const string PlanCategory = "plans";

    /* filled by lane 27 of #3691 — the regression, sensitivity and anomaly edges. Lane 30 added the two Seq-Scan edges
       below the marker; the marker stays, as v1's did. */
    private partial void BuildPlanEdges()
    {
        /* The regression walks to the statement the queries family graded — when the pass's top bad actor is the
           regressed statement (see the class summary for why the two must be the same fact). */
        AddEdge(PgTargetFactKeys.PlanRegression, PgTargetFactKeys.BadActorFamily, PlanCategory,
            "PG_BAD_ACTOR fired for the same queryid: the statement whose plan flipped is the one holding the window's execution time",
            facts => facts.TryGetValue(PgTargetFactKeys.PlanRegression, out var regression) && regression.BaseSeverity > 0
                && !string.IsNullOrEmpty(regression.ObjectName)
                && string.Equals(ResolveBadActor(facts), PgTargetFactKeys.BadActorKeyPrefix + regression.ObjectName, StringComparison.Ordinal)
                && PgTargetScorer.SameStatementFired(facts, PgTargetFactKeys.PlanRegression, PgTargetFactKeys.BadActorKeyPrefix));

        /* Mechanism to cost: the skew names WHY the plan flips; the regression says what the flip cost. Same statement,
           by ObjectName (the query_id), both fired. */
        AddEdge(PgTargetFactKeys.ParameterSensitivity, PgTargetFactKeys.PlanRegression, PlanCategory,
            "PG_PLAN_REGRESSION fired on the same queryid: the plan variance the skewed column explains stepped the statement's per-call time",
            facts => PgTargetScorer.SameStatementFired(facts, PgTargetFactKeys.ParameterSensitivity, PgTargetFactKeys.PlanRegression));

        /* The deviation folds onto the fact that names the flip (PgTargetFactKeys.AnomalyToFamilies names the same fold
           for the reconciler); the edge is what puts both in one story when the anomaly outranks. Since lane 39 the
           anomaly usually names a statement itself (the keyed series), so the edge asks the SAME queryid: an edge from
           statement A's deviation into statement B's regression would tell the operator the step it reads about was
           the one the deviation measured, which is the wrong-name error the bad-actor alias edge above refuses. On the
           cold fallback series the anomaly names nobody and the edge opens on the regression alone, as it did before
           the switch — one predicate for the amplifier and the edge (PgTargetScorer.PlanRegressionAnomalyCorroborates),
           so the lift and the story can never disagree about which statement the deviation belongs to. */
        AddEdge(PgTargetFactKeys.AnomalyPlanRegression, PgTargetFactKeys.PlanRegression, PlanCategory,
            "PG_PLAN_REGRESSION fired for the statement this deviation is about: the per-call slowdown has a captured plan flip behind it",
            PgTargetScorer.PlanRegressionAnomalyCorroborates);

        /* lane 30: PG_SEQ_SCAN_ADVISORY → PgTargetFactKeys.BadActorFamily (the statement the scan was captured under) — under
           the regression's rule: the alias resolves to the pass's TOP bad actor, so the edge opens only when that is the
           top pair's statement; otherwise the story ends at the scan and the amplifier still lifts it. */
        AddEdge(PgTargetFactKeys.SeqScanAdvisory, PgTargetFactKeys.BadActorFamily, PlanCategory,
            "PG_BAD_ACTOR fired for the statement behind the top scanned pair: the statement reading the relation sequentially is the one holding the window's execution time",
            facts => PgTargetScorer.SeqScanTopStatement(facts) is { } id
                && string.Equals(ResolveBadActor(facts), PgTargetFactKeys.BadActorKey(id), StringComparison.Ordinal)
                && PgTargetScorer.SeqScanTopStatementBadActorFired(facts));

        /* Shape to cost: the scan is a candidate reason the regressed statement's new plan is slower — same statement,
           the regression fired. */
        AddEdge(PgTargetFactKeys.SeqScanAdvisory, PgTargetFactKeys.PlanRegression, PlanCategory,
            "PG_PLAN_REGRESSION fired on the statement behind the top scanned pair: its plan changed and got slower in the window the sequential scan was captured",
            facts => PgTargetScorer.SeqScanTopStatementRegressed(facts));
    }
}
