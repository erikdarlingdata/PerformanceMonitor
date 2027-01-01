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
/// registration and DDL pins run everywhere; the store round-trip (journal → history windows) runs gated on <c>DARLING_TEST_PG</c>. The history reads matter most: the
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
            Assert.Equal(PgPlanForceActionStore.ActorBot, row.Actor);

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
                action: "unforce", decision: "not_net_benefit",
                reasons: "not_net_benefit", outcome: "succeeded"), ct);
            await store.JournalAsync(Record(now.AddHours(-3),
                action: "unforce", decision: "force_failing",
                reasons: "force_failing", outcome: "succeeded"), ct);

            var withFailures = await store.GetQueryHistoryAsync(
                TestServerId, "orders", 42, ForcePlanBotSettings.Default, now, ct);
            Assert.Equal(2, withFailures.RecentFailedForces);

            var tinyWindow = ForcePlanBotSettings.Default with { FailedForceCooldownHours = 1 };
            var slid = await store.GetQueryHistoryAsync(
                TestServerId, "orders", 42, tinyWindow.Normalize(), now, ct);
            Assert.Equal(0, slid.RecentFailedForces);

            /* 4. A live force writes an intent row and a completion row (both action='force', the
               completion pointing back via related_action_id). The daily budget must count that as
               ONE action — the double-count would spend the blast-radius cap at twice the rate for
               exactly the actions it exists to bound. The would_force counts 1, and the pair adds its
               INTENT only (2). */
            var intentId = await store.JournalAsync(Record(now.AddMinutes(-30),
                action: PgPlanForceActionStore.ActionForce, decision: PgPlanForceActionStore.ActionForce,
                reasons: "", outcome: "attempting",
                mode: PgPlanForceActionStore.ModeLive), ct);
            await store.JournalAsync(Record(now.AddMinutes(-30),
                action: PgPlanForceActionStore.ActionForce, decision: PgPlanForceActionStore.ActionForce,
                reasons: "", outcome: "succeeded",
                mode: PgPlanForceActionStore.ModeLive, relatedActionId: intentId), ct);

            var afterPair = await store.GetQueryHistoryAsync(
                TestServerId, "orders", 42, ForcePlanBotSettings.Default, now, ct);
            Assert.Equal(2, afterPair.ServerActionsLast24h);

            /* 5. The fleet-wide audit read (null server filter) — exercises the DBNull parameter
               path a server-scoped read never touches. */
            var fleetWide = await store.GetRecentActionsAsync(null, now.AddDays(-1), 100, ct);
            Assert.True(fleetWide.Count >= 5);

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

    /// <summary>A row written before #4326 holds the read failure's raw exception text. The audit read does not hand it out.</summary>
    [Fact]
    public async Task ALegacyRowsRawExceptionText_IsRedactedByTheAuditRead()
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
            await store.JournalAsync(Record(now.AddMinutes(-30),
                action: PgPlanForceActionStore.ActionForce, decision: PgPlanForceActionStore.ActionForce,
                reasons: "forced", outcome: "succeeded",
                mode: PgPlanForceActionStore.ModeLive) with { Detail = legacy }, ct);

            var recent = Assert.Single(await store.GetRecentActionsAsync(TestServerId, now.AddDays(-1), 50, ct));
            Assert.DoesNotContain("db-primary-02", recent.Detail!, StringComparison.Ordinal);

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
        long? relatedActionId = null) => new(
            ActionId: 0,
            ActionTimeUtc: timeUtc,
            ServerId: TestServerId,
            ServerName: "plan-force-store-e2e",
            DatabaseName: "orders",
            QueryId: 42,
            PlanId: 7,
            Action: action,
            Mode: mode,
            Actor: PgPlanForceActionStore.ActorBot,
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
