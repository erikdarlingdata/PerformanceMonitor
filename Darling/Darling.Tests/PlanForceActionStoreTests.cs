/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Threading.Tasks;
using Npgsql;
using PerformanceMonitor.Analysis;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// V107 (#2138 phase 1) — the force-plan bot's journal and the per-server opt-in column: the rung's
/// registration and DDL pins run everywhere; the store round-trip (journal → history windows →
/// pending-review linkage) runs gated on <c>DARLING_TEST_PG</c>. The history reads matter most: the
/// cooldowns and the failure memory are properties of these WINDOWED queries, so this is where
/// "give-up state heals by the window sliding" is proven against a real store rather than assumed.
/// </summary>
[Collection("live-postgres")]
public sealed class PlanForceActionStoreTests
{
    /// <summary>Distinctive fake id — a real server_id is a storage-name hash, never this.</summary>
    private const int TestServerId = -213821;

    private readonly LivePostgresStoreFixture _fixture;

    public PlanForceActionStoreTests(LivePostgresStoreFixture fixture) => _fixture = fixture;

    /* ---------------- the rung (ungated) ---------------- */

    [Fact]
    public void TheRungIsRegisteredAtItsVersion()
    {
        Assert.Equal("plan-force-actions", PgMigrations.Scripts.Single(s => s.Version == 107).Name);
    }

    [Fact]
    public void TheRungCreatesTheJournal_AndTheOptInColumnDefaultsClosed()
    {
        var sql = PgMigrations.Scripts.Single(s => s.Version == 107).Sql;

        Assert.Contains("CREATE TABLE IF NOT EXISTS collect.plan_force_actions", sql, StringComparison.Ordinal);
        /* Identity PK so review rows can reference their force row; GENERATED ALWAYS so INSERTs need
           no sequence USAGE grant (the V64 reasoning). */
        Assert.Contains("action_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY", sql, StringComparison.Ordinal);
        Assert.Contains("related_action_id bigint", sql, StringComparison.Ordinal);

        /* Write-gate 2 must default CLOSED on every existing and future row — the whole point of the
           two-gate contract is that no migration, seed, or restore can open it by omission. */
        Assert.Contains("ALTER TABLE config.config_monitored_servers", sql, StringComparison.Ordinal);
        Assert.Contains("ADD COLUMN IF NOT EXISTS plan_force_bot_enabled boolean NOT NULL DEFAULT FALSE", sql, StringComparison.Ordinal);
    }

    /* ---------------- the store round-trip (gated) ---------------- */

    [Fact]
    public async Task JournalRows_RoundTrip_AndDriveTheWindowedHistoryReads()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live journal round-trip.");
        Assert.True(_fixture.Established, "The live-postgres fixture did not establish the store.");

        await using var postgres = NpgsqlDataSource.Create(_fixture.ConnectionString!);
        var store = new PgPlanForceActionStore(postgres);
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;

        /* Pre-clean through the same #1902 helper the teardown uses (bodySucceeded: true so a failure
           here surfaces as its own error): a prior ABORTED run on a long-lived dev store may have left
           rows under this server id, and count-shaped assertions below would misread them as bugs. */
        await LiveStoreCleanup.RunAsync(_fixture.ConnectionString!, bodySucceeded: true,
            (cleanup, cleanupCt) => DeleteRowsAsync(cleanup, cleanupCt));

        var bodySucceeded = false;
        try
        {
            /* 1. A shadow-mode decision round-trips with every field intact. */
            var wouldForceId = await store.JournalAsync(Record(now.AddHours(-1),
                action: PgPlanForceActionStore.ActionWouldForce,
                decision: PgPlanForceActionStore.ActionWouldForce,
                reasons: "dry_run,server_not_opted_in",
                outcome: PgPlanForceActionStore.OutcomeLogged), ct);
            Assert.True(wouldForceId > 0);

            var recent = await store.GetRecentActionsAsync(TestServerId, now.AddDays(-1), 50, ct);
            var row = Assert.Single(recent);
            Assert.Equal(PgPlanForceActionStore.ActionWouldForce, row.Action);
            Assert.Equal("dry_run,server_not_opted_in", row.Reasons);
            Assert.Equal(12.5, row.RegressionFactor);
            Assert.Equal("orders", row.DatabaseName);
            Assert.Equal(42, row.QueryId);
            Assert.True(row.ParameterSensitivityCoFired == false);
            Assert.Equal(DateTimeKind.Utc, row.ActionTimeUtc.Kind);

            /* 2. The per-query cooldown window sees it; the server budget counts it. */
            var history = await store.GetQueryHistoryAsync(
                TestServerId, "orders", 42, ForcePlanBotSettings.Default, now, ct);
            Assert.NotNull(history.LastJournaledForQueryUtc);
            Assert.Equal(1, history.ServerActionsLast24h);
            Assert.Equal(0, history.RecentFailedForces);

            /* A different query on the same server: no per-query memory, same server budget. */
            var other = await store.GetQueryHistoryAsync(
                TestServerId, "orders", 43, ForcePlanBotSettings.Default, now, ct);
            Assert.Null(other.LastJournaledForQueryUtc);
            Assert.Equal(1, other.ServerActionsLast24h);

            /* 3. Failure memory is windowed, not latched: two review unforces inside the window
               count; the same rows aged past the cooldown horizon count zero — eligibility returns
               by the window sliding, with no reset write anywhere (#2677). */
            await store.JournalAsync(Record(now.AddHours(-2),
                action: PgPlanForceActionStore.ActionUnforce, decision: "not_net_benefit",
                reasons: "not_net_benefit", outcome: PgPlanForceActionStore.OutcomeSucceeded), ct);
            await store.JournalAsync(Record(now.AddHours(-3),
                action: PgPlanForceActionStore.ActionUnforce, decision: "force_failing",
                reasons: "force_failing", outcome: PgPlanForceActionStore.OutcomeSucceeded), ct);

            var withFailures = await store.GetQueryHistoryAsync(
                TestServerId, "orders", 42, ForcePlanBotSettings.Default, now, ct);
            Assert.Equal(2, withFailures.RecentFailedForces);

            var tinyWindow = ForcePlanBotSettings.Default with { FailedForceCooldownHours = 1 };
            var slid = await store.GetQueryHistoryAsync(
                TestServerId, "orders", 42, tinyWindow.Normalize(), now, ct);
            Assert.Equal(0, slid.RecentFailedForces);

            /* 4. Pending-review linkage: a succeeded live force is owed a review until a related
               review/unforce row closes it. */
            var forceId = await store.JournalAsync(Record(now.AddMinutes(-90),
                action: PgPlanForceActionStore.ActionForce, decision: PgPlanForceActionStore.ActionForce,
                reasons: "", outcome: PgPlanForceActionStore.OutcomeSucceeded,
                mode: PgPlanForceActionStore.ModeLive), ct);

            var pending = await store.GetPendingReviewsAsync(TestServerId, now, ct);
            var pendingRow = Assert.Single(pending);
            Assert.Equal(forceId, pendingRow.ActionId);

            await store.JournalAsync(Record(now,
                action: PgPlanForceActionStore.ActionReview, decision: "net_benefit_confirmed",
                reasons: "net_benefit_confirmed", outcome: PgPlanForceActionStore.OutcomeLogged,
                mode: PgPlanForceActionStore.ModeLive, relatedActionId: forceId), ct);

            Assert.Empty(await store.GetPendingReviewsAsync(TestServerId, now, ct));

            /* 5. A LIVE force writes an intent row and a completion row (both action='force', the
               completion pointing back via related_action_id). The daily budget must count that as
               ONE action — the double-count would spend the blast-radius cap at twice the rate for
               exactly the actions it exists to bound. Before this pair: the would_force (1) and the
               step-4 force (2); the pair adds its INTENT only (3). */
            var intentId = await store.JournalAsync(Record(now.AddMinutes(-30),
                action: PgPlanForceActionStore.ActionForce, decision: PgPlanForceActionStore.ActionForce,
                reasons: "", outcome: PgPlanForceActionStore.OutcomeAttempting,
                mode: PgPlanForceActionStore.ModeLive), ct);
            await store.JournalAsync(Record(now.AddMinutes(-30),
                action: PgPlanForceActionStore.ActionForce, decision: PgPlanForceActionStore.ActionForce,
                reasons: "", outcome: PgPlanForceActionStore.OutcomeSucceeded,
                mode: PgPlanForceActionStore.ModeLive, relatedActionId: intentId), ct);

            var afterPair = await store.GetQueryHistoryAsync(
                TestServerId, "orders", 42, ForcePlanBotSettings.Default, now, ct);
            Assert.Equal(3, afterPair.ServerActionsLast24h);

            /* 6. The fleet-wide audit read (null server filter) — exercises the DBNull parameter
               path a server-scoped read never touches. */
            var fleetWide = await store.GetRecentActionsAsync(null, now.AddDays(-1), 100, ct);
            Assert.True(fleetWide.Count >= 5);

            /* 7. Orphaned intents (#2731 round 3): an 'attempting' row whose completion journal
               write never landed surfaces for review once past the grace window — a force the
               journal lost track of must not escape review — while a FRESH intent (mid-force) and an
               intent with a completion row do not. */
            var freshIntent = await store.JournalAsync(Record(now.AddMinutes(-2),
                action: PgPlanForceActionStore.ActionForce, decision: PgPlanForceActionStore.ActionForce,
                reasons: "", outcome: PgPlanForceActionStore.OutcomeAttempting,
                mode: PgPlanForceActionStore.ModeLive), ct);
            var orphanIntent = await store.JournalAsync(Record(now.AddMinutes(-30),
                action: PgPlanForceActionStore.ActionForce, decision: PgPlanForceActionStore.ActionForce,
                reasons: "", outcome: PgPlanForceActionStore.OutcomeAttempting,
                mode: PgPlanForceActionStore.ModeLive), ct);

            var withOrphan = await store.GetPendingReviewsAsync(TestServerId, now, ct);
            Assert.DoesNotContain(withOrphan, r => r.ActionId == freshIntent);
            Assert.DoesNotContain(withOrphan, r => r.ActionId == intentId); /* has a completion row */
            Assert.Contains(withOrphan, r => r.ActionId == orphanIntent);

            /* A review row closes the orphan exactly like a completed force. */
            await store.JournalAsync(Record(now,
                action: PgPlanForceActionStore.ActionReview, decision: "no_longer_forced",
                reasons: "no_longer_forced", outcome: PgPlanForceActionStore.OutcomeLogged,
                mode: PgPlanForceActionStore.ModeLive, relatedActionId: orphanIntent), ct);
            Assert.DoesNotContain(
                await store.GetPendingReviewsAsync(TestServerId, now, ct),
                r => r.ActionId == orphanIntent);

            /* 8. OWN-FORCES-ONLY, as a predicate rather than a circumstance (V113, #2138 phase 1).
               Until an operator could write to this table, the property held because the bot was the
               only writer; it does not hold by itself any more. An operator's succeeded live force is
               shaped EXACTLY like a bot force the read would return — same action, same outcome, same
               server, no closing row — so the only thing that can keep it out is the actor filter, and
               nothing else in this scenario could make the assertion pass.

               The bot-actored twin is journaled in the same breath as the discriminating control: without
               it, an actor filter that matched NOTHING (a typo in the value, a filter on the wrong column)
               would satisfy the first assertion perfectly. */
            var operatorForce = await store.JournalAsync(Record(now.AddMinutes(-90),
                action: PgPlanForceActionStore.ActionForce, decision: PgPlanForceActionStore.ActionForce,
                reasons: "", outcome: PgPlanForceActionStore.OutcomeSucceeded,
                mode: PgPlanForceActionStore.ModeLive,
                actor: PgPlanForceActionStore.ActorOperator), ct);
            var botForce = await store.JournalAsync(Record(now.AddMinutes(-90),
                action: PgPlanForceActionStore.ActionForce, decision: PgPlanForceActionStore.ActionForce,
                reasons: "", outcome: PgPlanForceActionStore.OutcomeSucceeded,
                mode: PgPlanForceActionStore.ModeLive,
                actor: PgPlanForceActionStore.ActorBot), ct);

            var reviewable = await store.GetPendingReviewsAsync(TestServerId, now, ct);
            Assert.DoesNotContain(reviewable, r => r.ActionId == operatorForce);
            Assert.Contains(reviewable, r => r.ActionId == botForce);

            /* And the actor round-trips on the read, so a consumer can tell the two apart in the audit
               trail rather than only the review read being able to. A column written but never read back
               is a column that drifts. */
            var audited = await store.GetRecentActionsAsync(TestServerId, now.AddDays(-1), 200, ct);
            Assert.Equal(
                PgPlanForceActionStore.ActorOperator,
                Assert.Single(audited, r => r.ActionId == operatorForce).Actor);
            Assert.Equal(
                PgPlanForceActionStore.ActorBot,
                Assert.Single(audited, r => r.ActionId == botForce).Actor);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(_fixture.ConnectionString!, bodySucceeded,
                (cleanup, cleanupCt) => DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task TheNewestRowsStateUnavailableBlocker_ShortensTheHold_ByTheWholeReasonToken()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live journal round-trip.");
        Assert.True(_fixture.Established, "The live-postgres fixture did not establish the store.");

        await using var postgres = NpgsqlDataSource.Create(_fixture.ConnectionString!);
        var store = new PgPlanForceActionStore(postgres);
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;

        await LiveStoreCleanup.RunAsync(_fixture.ConnectionString!, bodySucceeded: true,
            (cleanup, cleanupCt) => DeleteRowsAsync(cleanup, cleanupCt));

        var bodySucceeded = false;
        try
        {
            /* #4769: no row yet, so no flag. */
            var none = await store.GetQueryHistoryAsync(TestServerId, "orders", 42, ForcePlanBotSettings.Default, now, ct);
            Assert.False(none.LastJournalWasStateUnavailable);

            async Task<bool> JournalAndReadAsync(int minutesAgo, string reasons)
            {
                await store.JournalAsync(Record(now.AddMinutes(-minutesAgo),
                    action: PgPlanForceActionStore.ActionBlocked, decision: PgPlanForceActionStore.ActionBlocked,
                    reasons: reasons, outcome: PgPlanForceActionStore.OutcomeLogged), ct);
                var history = await store.GetQueryHistoryAsync(
                    TestServerId, "orders", 42, ForcePlanBotSettings.Default, now, ct);
                Assert.NotNull(history.LastJournaledForQueryUtc);
                return history.LastJournalWasStateUnavailable;
            }

            Assert.True(await JournalAndReadAsync(50, "state_unavailable"));
            /* The newest row rules: a later row with a different blocker restores the full cooldown. */
            Assert.False(await JournalAndReadAsync(40, "apc_owns_it"));
            /* The token is matched wherever it sits in the comma-joined names... */
            Assert.True(await JournalAndReadAsync(30, "parameter_sensitivity_cofired,state_unavailable"));
            /* ...and only as a whole token. */
            Assert.False(await JournalAndReadAsync(20, "state_unavailable_elsewhere"));

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(_fixture.ConnectionString!, bodySucceeded,
                (cleanup, cleanupCt) => DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task TheTargetStateRead_TakesEachDatabasesNewestEnablementRowInTheLookback_NotOnlyTheServersNewestCapture()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live target-state read.");
        Assert.True(_fixture.Established, "The live-postgres fixture did not establish the store.");

        await using var postgres = NpgsqlDataSource.Create(_fixture.ConnectionString!);
        var store = new PgPlanForceActionStore(postgres);
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;

        await LiveStoreCleanup.RunAsync(_fixture.ConnectionString!, bodySucceeded: true,
            (cleanup, cleanupCt) => DeleteEnablementRowsAsync(cleanup, cleanupCt));

        var bodySucceeded = false;
        try
        {
            /* #4770: a capture lands one database at a time, so the server's newest capture can lack a database
               that an earlier capture (3 hours ago) had. That database keeps its earlier state; one with no row
               inside the 24-hour lookback comes back with no enablement at all (unknown). */
            await PlantEnablementAsync(postgres, 1, now.AddHours(-3), "orders", "ON", ct);
            await PlantEnablementAsync(postgres, 2, now.AddMinutes(-10), "other", "OFF", ct);
            await PlantEnablementAsync(postgres, 3, now.AddHours(-30), "old", "ON", ct);

            var (states, unavailableReason) = await store.TryGetTargetStatesAsync(
                TestServerId,
                new[] { new ForcePlanTarget("orders", 1, 1), new ForcePlanTarget("other", 2, 2), new ForcePlanTarget("old", 3, 3) },
                now, ct);

            Assert.Null(unavailableReason);
            Assert.NotNull(states);
            var earlier = states[new ForcePlanTargetKey("orders", 1, 1)];
            Assert.Equal("ON", earlier.ForceLastGoodPlanActualState);
            Assert.NotNull(earlier.EnablementObservedAtUtc);
            Assert.Equal("OFF", states[new ForcePlanTargetKey("other", 2, 2)].ForceLastGoodPlanActualState);
            var none = states[new ForcePlanTargetKey("old", 3, 3)];
            Assert.Null(none.ForceLastGoodPlanActualState);
            Assert.Null(none.EnablementObservedAtUtc);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(_fixture.ConnectionString!, bodySucceeded,
                (cleanup, cleanupCt) => DeleteEnablementRowsAsync(cleanup, cleanupCt));
        }
    }

    [Fact]
    public async Task TheTargetStateRead_CarriesTheRegressedPlanId_OfTheNewestRecommendation()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live target-state read.");
        Assert.True(_fixture.Established, "The live-postgres fixture did not establish the store.");

        await using var postgres = NpgsqlDataSource.Create(_fixture.ConnectionString!);
        var store = new PgPlanForceActionStore(postgres);
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;

        await LiveStoreCleanup.RunAsync(_fixture.ConnectionString!, bodySucceeded: true,
            (cleanup, cleanupCt) => DeleteEnablementRowsAsync(cleanup, cleanupCt));

        var bodySucceeded = false;
        try
        {
            /* #4736: a recommendation row names two plans, the regressed (worse) one and the last good one, and the
               guidance and the bot's blocker both compare the regressed id with the proposed plan. An older
               capture of query 42 named plan 9 as regressed and was withdrawn; the newest names plan 7 (regressed)
               and plan 99 (last good). The read must hand back the newest row's regressed id, 7: not 9 (the older
               row), not 99 (the neighbouring column), and not nothing. Query 43 has no recommendation at all. */
            await PlantRecommendationAsync(postgres, 1, now.AddMinutes(-40), "orders", 42, "Reverted", regressedPlanId: 9, lastGoodPlanId: 98, ct);
            await PlantRecommendationAsync(postgres, 2, now.AddMinutes(-10), "orders", 42, "Active", regressedPlanId: 7, lastGoodPlanId: 99, ct);

            var (states, unavailableReason) = await store.TryGetTargetStatesAsync(
                TestServerId,
                new[] { new ForcePlanTarget("orders", 42, 7), new ForcePlanTarget("orders", 43, 7) },
                now, ct);

            Assert.Null(unavailableReason);
            Assert.NotNull(states);
            var named = states[new ForcePlanTargetKey("orders", 42, 7)];
            Assert.Equal("Active", named.ApcState);
            Assert.Equal(7L, named.ApcRegressedPlanId);
            Assert.Equal(99L, named.ApcLastGoodPlanId);
            Assert.Null(states[new ForcePlanTargetKey("orders", 43, 7)].ApcRegressedPlanId);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(_fixture.ConnectionString!, bodySucceeded,
                (cleanup, cleanupCt) => DeleteEnablementRowsAsync(cleanup, cleanupCt));
        }
    }

    /// <summary>A row written before #4326 holds the read failure's raw exception text. Neither read hands it out.</summary>
    [Fact]
    public async Task ALegacyRowsRawExceptionText_IsRedactedByTheStoreReads()
    {
        Assert.SkipWhen(string.IsNullOrEmpty(Environment.GetEnvironmentVariable("DARLING_TEST_PG")),
            "Set DARLING_TEST_PG to a Postgres connection string to run the live journal redaction.");
        Assert.True(_fixture.Established, "The live-postgres fixture did not establish the store.");

        await using var postgres = NpgsqlDataSource.Create(_fixture.ConnectionString!);
        var store = new PgPlanForceActionStore(postgres);
        var ct = TestContext.Current.CancellationToken;
        var now = DateTime.UtcNow;

        await LiveStoreCleanup.RunAsync(_fixture.ConnectionString!, bodySucceeded: true,
            (cleanup, cleanupCt) => DeleteRowsAsync(cleanup, cleanupCt));

        var bodySucceeded = false;
        try
        {
            var legacy = "state_unavailable: the forcing and automatic-plan-correction state read failed (NpgsqlException: at host db-primary-02.internal)";
            var forceId = await store.JournalAsync(Record(now.AddMinutes(-30),
                action: PgPlanForceActionStore.ActionForce, decision: PgPlanForceActionStore.ActionForce,
                reasons: "forced", outcome: PgPlanForceActionStore.OutcomeSucceeded,
                mode: PgPlanForceActionStore.ModeLive) with { Detail = legacy }, ct);

            var recent = Assert.Single(await store.GetRecentActionsAsync(TestServerId, now.AddDays(-1), 50, ct));
            Assert.DoesNotContain("db-primary-02", recent.Detail!, StringComparison.Ordinal);
            var pending = Assert.Single(await store.GetPendingReviewsAsync(TestServerId, now, ct), r => r.ActionId == forceId);
            Assert.DoesNotContain("db-primary-02", pending.Detail!, StringComparison.Ordinal);

            bodySucceeded = true;
        }
        finally
        {
            await LiveStoreCleanup.RunAsync(_fixture.ConnectionString!, bodySucceeded,
                (cleanup, cleanupCt) => DeleteRowsAsync(cleanup, cleanupCt));
        }
    }

    private static PlanForceActionRecord Record(
        DateTime timeUtc,
        string action,
        string decision,
        string reasons,
        string outcome,
        string mode = PgPlanForceActionStore.ModeDryRun,
        long? relatedActionId = null,
        /* Defaults to the bot because every pre-V113 scenario in this file is a bot scenario, so the
           existing cases keep asserting exactly what they asserted. The operator value is passed
           explicitly, only by the tests whose subject is the actor. */
        string actor = PgPlanForceActionStore.ActorBot) => new(
            ActionId: 0,
            ActionTimeUtc: timeUtc,
            ServerId: TestServerId,
            ServerName: "plan-force-store-e2e",
            DatabaseName: "orders",
            QueryId: 42,
            PlanId: 7,
            Action: action,
            Mode: mode,
            Actor: actor,
            Decision: decision,
            Reasons: reasons,
            RegressionFactor: 12.5,
            LatestCpuPerExecUs: 50000,
            BestCpuPerExecUs: 4000,
            ReplicaRole: null,
            ParameterSensitivityCoFired: false,
            Outcome: outcome,
            Detail: null,
            RelatedActionId: relatedActionId);

    private static async Task DeleteRowsAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "DELETE FROM collect.plan_force_actions WHERE server_id = $1", connection);
        command.Parameters.AddWithValue(TestServerId);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One enablement-only <c>plan_correction</c> row (no recommendation), the shape the collector
    /// writes for every database on every capture. <c>collection_time</c> is naive UTC.</summary>
    private static async Task PlantEnablementAsync(
        NpgsqlDataSource postgres, long collectionId, DateTime collectionTimeUtc, string database, string actualState,
        System.Threading.CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(
            """
            INSERT INTO plan_correction
                (collection_id, collection_time, server_id, server_name, database_name, force_last_good_plan_actual_state)
            VALUES ($1, $2, $3, $4, $5, $6)
            """);
        command.Parameters.AddWithValue(collectionId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(TestServerId);
        command.Parameters.AddWithValue("plan-force-store-e2e");
        command.Parameters.AddWithValue(database);
        command.Parameters.AddWithValue(actualState);
        await command.ExecuteNonQueryAsync(ct);
    }

    /// <summary>One <c>plan_correction</c> row carrying a recommendation for <paramref name="queryId"/>, with the
    /// enablement columns the collector writes beside it. <c>collection_time</c> is naive UTC.</summary>
    private static async Task PlantRecommendationAsync(
        NpgsqlDataSource postgres, long collectionId, DateTime collectionTimeUtc, string database, long queryId,
        string state, long regressedPlanId, long lastGoodPlanId, System.Threading.CancellationToken ct)
    {
        await using var command = postgres.CreateCommand(
            """
            INSERT INTO plan_correction
                (collection_id, collection_time, server_id, server_name, database_name, force_last_good_plan_actual_state,
                 recommendation_name, recommendation_state, score, query_id, regressed_plan_id, last_good_plan_id)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            """);
        command.Parameters.AddWithValue(collectionId);
        command.Parameters.AddWithValue(DateTime.SpecifyKind(collectionTimeUtc, DateTimeKind.Unspecified));
        command.Parameters.AddWithValue(TestServerId);
        command.Parameters.AddWithValue("plan-force-store-e2e");
        command.Parameters.AddWithValue(database);
        command.Parameters.AddWithValue("OFF");
        command.Parameters.AddWithValue($"PR_{queryId}_{collectionId}");
        command.Parameters.AddWithValue(state);
        command.Parameters.AddWithValue(50);
        command.Parameters.AddWithValue(queryId);
        command.Parameters.AddWithValue(regressedPlanId);
        command.Parameters.AddWithValue(lastGoodPlanId);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task DeleteEnablementRowsAsync(NpgsqlConnection connection, System.Threading.CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "DELETE FROM plan_correction WHERE server_id = $1", connection);
        command.Parameters.AddWithValue(TestServerId);
        await command.ExecuteNonQueryAsync(ct);
    }
}
