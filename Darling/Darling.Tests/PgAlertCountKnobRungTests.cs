/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Globalization;
using System.Linq;
using System.Reflection;
using Npgsql;
using PerformanceMonitor.Alerting;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// V122 / #3444: the PostgreSQL Deadlocks and Blocking alerts' count thresholds move into
/// <c>config.config_alert_settings</c>.
///
/// <para>They were <c>private const int … = 1</c> in <c>DarlingWorker</c> with no settings, config or JSON
/// path at all, while their SQL Server twins have been settable since V1 — so the same two conditions were
/// tunable on one engine and compile-time on the other. #3297 is the precedent this issue cites: a threshold
/// whose right value differs per workload does not belong in a compile-time constant.</para>
///
/// <para>The "I am the top rung" claims have moved ON to <see cref="FleetSweepStateRungTests"/> (V123),
/// the same handoff this file received from <see cref="OversizedPlanBacklogPins"/> (V121) and that file
/// received from <see cref="DeadlockRateBandRungTests"/> (V120). What stays here is everything true of
/// this rung wherever it sits in the ladder; what left is every claim that was really about being NEWEST.
/// Keeping a copy of those would assert this rung is still the top, which is how the NEXT rung's build
/// goes red — the note V120's file left for V121's and V121's left for this one.</para>
/// </summary>
public sealed class PgAlertCountKnobRungTests
{
    private const int RungVersion = 122;
    private const int PreviousVersion = 121;

    /// <summary>This rung's sentinel ordinal in the viewer probe. No longer the last argument — V123
    /// appended its own — so this is a position within the signature rather than its end.</summary>
    private const int ProbeOrdinal = 97;

    private const string DeadlockColumn = "pg_deadlock_count_threshold";
    private const string BlockingColumn = "pg_blocking_count_threshold";

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        Assert.Equal(
            "pg-deadlock-blocking-count-knobs",
            PgMigrations.Scripts.Single(s => s.Version == RungVersion).Name);
    }

    /// <summary>
    /// The rung adds both columns to the singleton settings row, schema-qualified, with the constants they
    /// replace as their defaults.
    ///
    /// <para>The DEFAULTS are compared against the shared constants rather than against literals, which is
    /// the half that matters: the C# seed, the viewer row, the Restore-Defaults button and the worker's
    /// clamp all name the same two constants, so if the rung text alone held a literal a moved default
    /// would leave the column behind and an upgraded store would fire at a threshold no surface reports.
    /// And the constants themselves are pinned to 1 — the exact value the deleted <c>DarlingWorker</c>
    /// consts carried — because #3444's acceptance is that an upgraded, untouched store fires exactly
    /// where it did.</para>
    /// </summary>
    [Fact]
    public void TheRungAddsBothColumns_SchemaQualified_WithTheDefaultsTheConstantsShippedAt()
    {
        var rung = PgMigrations.Scripts.Single(s => s.Version == RungVersion).Sql;

        /* Schema-qualified for the reason every config rung is: the migrate session's search_path puts
           collect first, so a bare name would resolve to the wrong schema (and the wrong ACL). */
        Assert.Equal(2, CountOf(rung, "ALTER TABLE config.config_alert_settings"));
        Assert.DoesNotContain("ALTER TABLE config_alert_settings", rung, StringComparison.Ordinal);

        /* IF NOT EXISTS on both, so re-running the ladder over a store that already has them is a no-op
           rather than a 42701 that aborts the whole migration. */
        Assert.Equal(2, CountOf(rung, "ADD COLUMN IF NOT EXISTS"));

        /* integer, matching the twins on this same table, NOT the double precision the V119/V120 knob
           rungs used: these are counts of discrete events with no meaningful fractional part. */
        Assert.DoesNotContain("double precision", rung, StringComparison.Ordinal);

        /* The defaults ARE the constants — restated as literals in the rung only because a rung is a SQL
           string, and derived from the constants here so a moved default reds this pin. */
        Assert.Contains(
            $"ADD COLUMN IF NOT EXISTS {DeadlockColumn} integer NOT NULL DEFAULT "
            + PostgresAlertEvaluator.DeadlockCountThresholdDefault.ToString(CultureInfo.InvariantCulture) + ";",
            rung, StringComparison.Ordinal);
        /* The blocking default moved to 3 in #7083 (V235 moves the stored value). This rung's text is frozen at the 1 it shipped. */
        Assert.Contains(
            $"ADD COLUMN IF NOT EXISTS {BlockingColumn} integer NOT NULL DEFAULT 1;",
            rung, StringComparison.Ordinal);

        /* And the constants equal the replaced consts' value. 1 is written here and in the issue's own
           measurement of the deleted declarations, nowhere else: a default moved away from it is an
           upgrade that changes behaviour on every untouched store, which is the one outcome #3444's
           acceptance forbids. */
        Assert.Equal(1, PostgresAlertEvaluator.DeadlockCountThresholdDefault);
        /* #7083: the PostgreSQL blocking bar moved to 3, and V235 moves a store still at this rung's 1. */
        Assert.Equal(3, PostgresAlertEvaluator.BlockingCountThresholdDefault);

        /* No reload beacon of its own: config_alert_settings already carries V17's statement-level
           trg_bump_alert_settings, so a second trigger here would be a duplicate bump per write. */
        Assert.DoesNotContain("config_bump_version", rung, StringComparison.Ordinal);

        /* And no per-table GRANT: this table carries table-level grants with no column carve, which is what
           every earlier knob rung on it says. A grant appearing here would mean the carve had changed and
           this rung had quietly taken on an ACL decision. */
        Assert.DoesNotContain("GRANT", rung, StringComparison.Ordinal);
    }

    /// <summary>
    /// The viewer probe's three sites carry this rung's sentinel, and its arm still answers.
    ///
    /// <para>The probe asks the question, the caller reads the answer, the map has the parameter — three
    /// sites, and a sentinel present at only some of them shifts every LATER ordinal onto the wrong column.
    /// The top-arm claims (last argument, textual newest-first ordering) moved to
    /// <see cref="FleetSweepStateRungTests"/> with the V123 handoff.</para>
    /// </summary>
    [Fact]
    public void TheProbeCarriesThisRungsSentinel_AndAFullyMigratedStoreMapsToTheLaddersTop()
    {
        Assert.Contains($"column_name = '{DeadlockColumn}'", ViewerDataService.StoreSchemaProbeSql, StringComparison.Ordinal);

        Assert.Equal(StorageVersion.SchemaVersion, ViewerDataService.RequiredStoreSchemaVersion);

        var method = typeof(ViewerDataService)
            .GetMethod("MapProbedSchemaVersion", BindingFlags.NonPublic | BindingFlags.Static)!;
        var arity = method.GetParameters().Length;

        /* The ordinal has to be a position that exists, and one that is no longer the last: `arity - 1`
           asserted this rung is the NEWEST sentinel, which stopped being true the moment V123 appended its
           own. Strictly-less is the form every other non-top rung's test here uses. */
        Assert.True(ProbeOrdinal < arity - 1);

        /* Every sentinel true = a fully-migrated store, which must map to exactly the ladder's top. Stated
           against StorageVersion rather than this rung's number, so it survives every later rung instead of
           needing an edit per rung. Built by reflection so the arity tracks the signature. */
        var all = Enumerable.Repeat((object)true, arity).ToArray();
        Assert.Equal(PgStoreVersionsFunction.Version, (int)method.Invoke(null, all)!);

        /* This rung's own arm answers for a store that stopped here. Expressed as "false above" rather than
           as one named ordinal, so a rung landing on top of this one does not quietly turn this case into a
           test of that rung. */
        var atThisRung = Enumerable.Range(0, arity).Select(i => (object)(i <= ProbeOrdinal)).ToArray();
        Assert.Equal(RungVersion, (int)method.Invoke(null, atThisRung)!);

        /* One rung behind: the same store WITHOUT this rung's sentinel reports the previous rung. */
        var behind = (object[])atThisRung.Clone();
        behind[ProbeOrdinal] = false;
        Assert.Equal(PreviousVersion, (int)method.Invoke(null, behind)!);
    }




    /* ─────────────────────── the seam actually reaches the gates ─────────────────────── */


    /// <summary>
    /// Behaviour, through the same gate the worker calls: a raised threshold fires at N and not at 1.
    /// Driven through <see cref="DarlingAlertSettings"/> rather than handing the gate a literal, so what is
    /// tested is the seam the worker reads, clamp included.
    /// </summary>
    [Fact]
    public void ARaisedThreshold_FiresAtN_NotAtOne()
    {
        var config = new DarlingConfig();
        config.Alerts.PgDeadlockCountThreshold = 5;
        config.Alerts.PgBlockingCountThreshold = 5;
        var settings = new DarlingAlertSettings(config);

        foreach (var threshold in new[] { settings.PgDeadlockCountThreshold, settings.PgBlockingCountThreshold })
        {
            Assert.Equal(5, threshold);

            /* Four events inside the window: below the raised bar, so quiet — this is the page-per-event
               noise #3444's reporter had no lever against. */
            Assert.False(RollingCountAlertGate.Evaluate(
                4, threshold, watermark: 0, cooldownElapsed: true, suppressed: false).Fire);

            /* The fifth crosses it. */
            Assert.True(RollingCountAlertGate.Evaluate(
                5, threshold, watermark: 0, cooldownElapsed: true, suppressed: false).Fire);
        }
    }

    /// <summary>
    /// The shipped defaults reproduce the fire-at-1 behaviour of the constants they replace — #3444's
    /// acceptance: upgrading changes nothing until an operator chooses to.
    /// </summary>
    [Fact]
    public void TheShippedDefaults_ReproduceTheFireAtOneBehaviour()
    {
        var settings = new DarlingAlertSettings(new DarlingConfig());

        var threshold = settings.PgDeadlockCountThreshold;
        Assert.False(RollingCountAlertGate.Evaluate(
            0, threshold, watermark: 0, cooldownElapsed: true, suppressed: false).Fire);
        Assert.True(RollingCountAlertGate.Evaluate(
            1, threshold, watermark: 0, cooldownElapsed: true, suppressed: false).Fire);

        /* #7083: the PostgreSQL blocking bar ships at 3, so one root no longer pages on the count alone. */
        var blocking = settings.PgBlockingCountThreshold;
        Assert.Equal(3, blocking);
        Assert.False(RollingCountAlertGate.Evaluate(
            1, blocking, watermark: 0, cooldownElapsed: true, suppressed: false).Fire);
        Assert.True(RollingCountAlertGate.Evaluate(
            3, blocking, watermark: 0, cooldownElapsed: true, suppressed: false).Fire);
    }

    /// <summary>
    /// The clamp floors a hand-edited store row, so the gate cannot fire on a count of zero — the failure
    /// the floor exists for, stated on <see cref="PostgresAlertEvaluator.CountThresholdFloor"/>'s own doc.
    /// Since #3528 the SQL Server twins floor at the same constant, so all four count gates are asserted
    /// together — the asymmetry this doc used to record is gone.
    /// </summary>
    [Theory]
    [InlineData(0)]
    [InlineData(-5)]
    public void AHandEditedRowBelowTheFloor_ReadsAsTheFloor_SoNothingFiresOnNothing(int stored)
    {
        var config = new DarlingConfig();
        config.Alerts.PgDeadlockCountThreshold = stored;
        config.Alerts.PgBlockingCountThreshold = stored;
        config.Alerts.DeadlockCountThreshold = stored;
        config.Alerts.BlockingCountThreshold = stored;
        var settings = new DarlingAlertSettings(config);

        Assert.Equal(PostgresAlertEvaluator.CountThresholdFloor, settings.PgDeadlockCountThreshold);
        Assert.Equal(PostgresAlertEvaluator.CountThresholdFloor, settings.PgBlockingCountThreshold);
        /* #3528: the SQL Server twins, floored at the same constant — a store row hand-edited to 0 no
           longer makes count >= threshold true on a deadlock-free (or blocking-free) server. */
        Assert.Equal(PostgresAlertEvaluator.CountThresholdFloor, settings.DeadlockCountThreshold);
        Assert.Equal(PostgresAlertEvaluator.CountThresholdFloor, settings.BlockingCountThreshold);

        Assert.False(RollingCountAlertGate.Evaluate(
            0, settings.PgDeadlockCountThreshold, watermark: 0, cooldownElapsed: true, suppressed: false).Fire);
    }

    /// <summary>
    /// The viewer row round-trips through the bind at the APPENDED ordinals — the four-parallel-sequences
    /// trap the V119/V120 files name (the column list, the upsert's $N placeholders, the bind order and the
    /// reader ordinals all have to agree), held here for the one sequence no SQL text pin can see: the bind.
    /// A column bound out of order re-maps every later parameter silently, because the types mostly line up.
    /// </summary>
    [Fact]
    public void TheViewerRow_RoundTripsThroughTheBind_AtTheAppendedOrdinals()
    {
        var bind = typeof(ViewerDataService)
            .GetMethod("BindAlertSettings", BindingFlags.NonPublic | BindingFlags.Static)!;

        var row = AlertSettingsRow.Defaults();
        /* Deliberately NOT the shipped 1s, and not each other — a bind that dropped one column and shifted
           the rest would otherwise still present the right value at one of the two positions. */
        row.PgDeadlockCountThreshold = 9;
        row.PgBlockingCountThreshold = 11;

        using var command = new NpgsqlCommand();
        bind.Invoke(null, new object[] { command, row });

        /* The bind supplies exactly as many parameters as the upsert's highest placeholder. */
        var highestPlaceholder = System.Text.RegularExpressions.Regex
            .Matches(ViewerDataService.AlertSettingsUpsertSql, @"\$(\d+)")
            .Select(m => int.Parse(m.Groups[1].Value, CultureInfo.InvariantCulture))
            .Max();
        Assert.Equal(command.Parameters.Count, highestPlaceholder);

        /* This pair rode at the END when V122 was the newest rung. V124 (#3466) then appended the
           fleet-sweep cadence knobs past it — the same append rule, applied by the next rung — so the
           END now belongs to that rung's own pin (FleetSweepCadenceKnobRungTests) and THIS rung pins
           its permanent absolute seats: $63/$64 in the upsert, indexes 62/63 in the bind, matching the
           reader's GetInt32(62)/(63). Absolute is the point — appended columns never move again, which
           is what "every earlier ordinal keeps its column" promises, and what this now asserts from
           the seats themselves rather than from a distance-to-the-end that every later rung changes. */
        Assert.Equal(9, Assert.IsType<NpgsqlParameter<int>>(command.Parameters[62]).TypedValue);
        Assert.Equal(11, Assert.IsType<NpgsqlParameter<int>>(command.Parameters[63]).TypedValue);
    }

    /// <summary>Non-overlapping occurrences of <paramref name="needle"/>.</summary>
    private static int CountOf(string haystack, string needle)
    {
        var count = 0;
        var at = haystack.IndexOf(needle, StringComparison.Ordinal);
        while (at >= 0)
        {
            count++;
            at = haystack.IndexOf(needle, at + needle.Length, StringComparison.Ordinal);
        }

        return count;
    }
}
