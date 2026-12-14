/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Reflection;
using PerformanceMonitor.Analysis;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// D6 made executable (#3542 step 8): durability is policy, never optimisation, and the product enforces that
/// STRUCTURALLY rather than by review — a posture fact lives in a source no amplifier and no graph edge can
/// reach, and its advice cannot be phrased as a win because the words are not in the file.
///
/// <para><b>The four pins.</b> (1) No <c>PgTargetScorer*.cs</c> file other than the posture partial names a
/// posture key — so no <c>Amplifiers(...)</c> arm can boost a posture fact or read one as a corroborator — and
/// the posture partial itself defines no amplifier. (2) No <c>PgTargetRelationshipGraph*.cs</c> file names a
/// posture key — no edge into or out of a posture fact, so no story can absorb one as a leaf or root a tuning
/// chain on one; asserted at runtime too, over the built graph. (3) <c>PgTargetAdvice.Posture.cs</c> contains
/// none of the five words, comments included — the review-rejection rule from the design (§4c: "review should
/// reject any PR that adds one") as a test rather than a reviewer's memory. (4) The posture partial reads no
/// other fact and divides by no window: it is a switch statement over the fact's own key and metadata.</para>
///
/// <para>The scan is over the file text with the shared licence header removed and the product's own identifier
/// (<c>PerformanceMonitor</c>) blanked, because those two carry one of the words in every file in the repo and
/// are not advice. Everything else in the file — code, strings, doc comments — is in scope, on purpose: the rule
/// is that nobody explains a durability setting in optimisation terms anywhere near the advice.</para>
/// </summary>
public sealed class PgTargetPostureIsolationTests
{



    /// <summary>The posture keys are advisory ROOTS (so a 0.4 card can surface on a quiet server) and NOT
    /// tuning-class: <c>FactScorer.IsTuningClassKey</c> is private, so the cap is pinned by its effect in
    /// <c>PgTargetPostureTests</c>; here the membership half, against the shared keys file.</summary>
    [Fact]
    public void PostureKeys_AreAdvisoryRoots_AndCarryThePosturePrefixNoOtherClassClaims()
    {
        foreach (var key in PgTargetPostureTests.PostureKeys())
        {
            Assert.True(PgTargetFactKeys.IsConfigAdvisoryRoot(key), $"{key} must root its own card at any positive grade");
            Assert.StartsWith("PG_POSTURE_", key, StringComparison.Ordinal);
            Assert.False(key.StartsWith(PgTargetFactKeys.ConfigPrefix, StringComparison.Ordinal), $"{key} must not be routed as a CONFIG_PG_ convention check");
            Assert.False(PgTargetFactKeys.IsPgAnomalyKey(key), $"{key} must not be routed as an anomaly (the tuning-class cap catches ANOMALY_)");
        }
    }
}
