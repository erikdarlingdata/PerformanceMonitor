/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Threading.Tasks;
using Xunit;

namespace Darling.Tests;

/* The plan-hash check of a force (#10260), on the plan force live setup (a partial class, so the private setup is shared). Query Store reuses a plan_id after its ids
   restart, so the same (database, query_id, plan_id) can name another plan than the one the collected rows describe. A force pins the plan the server has behind the plan_id
   now: it must be one the store collected under that plan_id, and a plan_id collected under two plans needs the call to name the one it means. An unforce is the way back and
   is never checked. These need SQL Server and run in CI; PlanHashGuardTests carries the same decision without a server. */
public sealed partial class PlanForceToolLiveTests
{
    private const string PlanHashChanged = "plan_hash_changed";
    private const string PlanHashAmbiguous = "plan_hash_ambiguous";
    private const string PlanHashNotExpected = "plan_hash_not_expected";

    /// <summary>A <c>query_plan_hash</c> in the collectors' text form that no plan on the test server has.</summary>
    private const string OtherPlanHash = "0xFFFFFFFFFFFFFFFF";

    /// <summary>The store collected the plan_id under a plan the server does not have behind it now: refused before anything is written, on a dry run and on a write, naming both hashes.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AForceOfAPlanWhoseLiveHashIsNotOneTheStoreCollected_IsRefusedAsPlanHashChanged_AndWritesNothing(bool dryRun)
    {
        await RunAsync(Without.Nothing, async c =>
        {
            var (query, planA, _) = await c.Sql.TwoPlansAsync("pfp1", c.Ct);
            var live = await c.Sql.PlanHashAsync(planA, c.Ct);
            Assert.NotNull(live);
            await SeedCollectedPlanAsync(c, c.Sql.Database, query, planA, queryPlanHash: OtherPlanHash);

            var json = Parse(await CallForceAsync(c, force: true, query, planA, dryRun));
            Assert.Equal("refused", (string?)json["status"]);
            Assert.Equal(PlanHashChanged, (string?)json["reason"]);
            var message = (string?)json["message"];
            Assert.Contains(live, message, StringComparison.OrdinalIgnoreCase);
            Assert.Contains(OtherPlanHash, message, StringComparison.OrdinalIgnoreCase);
            Assert.Null(await c.Sql.ForcedPlanAsync(query, c.Ct));
            Assert.Equal(0, await JournalActionRowsAsync(c));
            Assert.Equal("1", await RefusedRowsAsync(c, PlanHashChanged));
        });
    }

    /// <summary>The collected hash is the server's, in either case: the check passes, and the write forces the plan.</summary>
    [Fact]
    public async Task AForceOfAPlanWhoseLiveHashIsTheCollectedOne_Runs()
    {
        await RunAsync(Without.Nothing, async c =>
        {
            var (query, planA, _) = await c.Sql.TwoPlansAsync("pfp2", c.Ct);
            var live = await c.Sql.PlanHashAsync(planA, c.Ct);
            Assert.NotNull(live);
            await SeedCollectedPlanAsync(c, c.Sql.Database, query, planA, queryPlanHash: live.ToLowerInvariant());

            var dry = Parse(await CallForceAsync(c, force: true, query, planA, dryRun: true));
            Assert.Equal("dry_run", (string?)dry["status"]);
            Assert.Equal(live, (string?)dry["before"]!["requested_plan"]!["query_plan_hash"], StringComparer.OrdinalIgnoreCase);

            var written = Parse(await CallForceAsync(c, force: true, query, planA, dryRun: false));
            Assert.Equal("done", (string?)written["status"]);
            Assert.Equal(planA, await c.Sql.ForcedPlanAsync(query, c.Ct));
            Assert.Equal("0", await RefusedRowsAsync(c, PlanHashChanged));
        });
    }

    /// <summary>
    /// The store collected the plan_id under two plans, one of them the server's. Without <c>expected_plan_hash</c> the call is refused as ambiguous, naming both plans. With the other
    /// plan's hash it is refused as not expected. With the server's it runs. Nothing is written by a refusal.
    /// </summary>
    [Fact]
    public async Task AForceOfAPlanIdCollectedUnderTwoPlans_NeedsTheLiveOneNamed()
    {
        await RunAsync(Without.Nothing, async c =>
        {
            var (query, planA, _) = await c.Sql.TwoPlansAsync("pfp3", c.Ct);
            var live = await c.Sql.PlanHashAsync(planA, c.Ct);
            Assert.NotNull(live);
            await SeedCollectedPlanAsync(c, c.Sql.Database, query, planA, queryPlanHash: live);
            await SeedCollectedPlanAsync(c, c.Sql.Database, query, planA, queryPlanHash: OtherPlanHash);

            var none = Parse(await CallForceAsync(c, force: true, query, planA, dryRun: false));
            Assert.Equal("refused", (string?)none["status"]);
            Assert.Equal(PlanHashAmbiguous, (string?)none["reason"]);
            Assert.Contains(live, (string?)none["message"], StringComparison.OrdinalIgnoreCase);
            Assert.Contains(OtherPlanHash, (string?)none["message"], StringComparison.OrdinalIgnoreCase);

            var wrong = Parse(await CallForceAsync(c, force: true, query, planA, dryRun: false, expectedPlanHash: OtherPlanHash));
            Assert.Equal("refused", (string?)wrong["status"]);
            Assert.Equal(PlanHashNotExpected, (string?)wrong["reason"]);
            Assert.Null(await c.Sql.ForcedPlanAsync(query, c.Ct));
            Assert.Equal(0, await JournalActionRowsAsync(c));
            Assert.Equal("1", await RefusedRowsAsync(c, PlanHashAmbiguous));
            Assert.Equal("1", await RefusedRowsAsync(c, PlanHashNotExpected));

            var dry = Parse(await CallForceAsync(c, force: true, query, planA, dryRun: true, expectedPlanHash: live.ToLowerInvariant()));
            Assert.Equal("dry_run", (string?)dry["status"]);

            var written = Parse(await CallForceAsync(c, force: true, query, planA, dryRun: false, expectedPlanHash: live));
            Assert.Equal("done", (string?)written["status"]);
            Assert.Equal(planA, await c.Sql.ForcedPlanAsync(query, c.Ct));
        });
    }

    /// <summary>An unforce is the way back, so the plan-hash check never applies to it: the collected hash is not the server's and no hash is named, and the force comes off.</summary>
    [Fact]
    public async Task AnUnforceOfAPlanWhoseLiveHashIsNotCollected_IsNotChecked_AndRemovesTheForce()
    {
        await RunAsync(Without.Nothing, async c =>
        {
            var (query, planA, _) = await c.Sql.TwoPlansAsync("pfp4", c.Ct);
            await c.Sql.ForceDirectlyAsync(query, planA, c.Ct);
            await SeedCollectedPlanAsync(c, c.Sql.Database, query, planA, queryPlanHash: OtherPlanHash);
            await SeedCollectedPlanAsync(c, c.Sql.Database, query, planA, queryPlanHash: "0xEEEEEEEEEEEEEEEE");

            var written = Parse(await CallForceAsync(c, force: false, query, planA, dryRun: false));
            Assert.Equal("done", (string?)written["status"]);
            Assert.Null(await c.Sql.ForcedPlanAsync(query, c.Ct));
            Assert.Equal("0", await RefusedRowsAsync(c, PlanHashChanged));
            Assert.Equal("0", await RefusedRowsAsync(c, PlanHashAmbiguous));
        });
    }

    /// <summary>
    /// With approval required, the proposal stores the hash the call named and the press prepares the force again with it: a plan_id collected under two plans is refused when the
    /// call names none, proposed when it names the server's, and the press forces the plan. A press that dropped the named hash would be refused as ambiguous.
    /// </summary>
    [Fact]
    public async Task AProposalOfAForceNamingThePlan_CarriesItToThePress_AndForcesThePlan()
    {
        await RunAsync(Without.Nothing, async c =>
        {
            await SinglePersonAsync(c);
            var (query, planA, _) = await c.Sql.TwoPlansAsync("pfp5", c.Ct);
            var live = await c.Sql.PlanHashAsync(planA, c.Ct);
            Assert.NotNull(live);
            await SeedCollectedPlanAsync(c, c.Sql.Database, query, planA, queryPlanHash: live);
            await SeedCollectedPlanAsync(c, c.Sql.Database, query, planA, queryPlanHash: OtherPlanHash);

            var unnamed = Parse(await CallForceAsync(c, force: true, query, planA, dryRun: false));
            Assert.Equal("refused", (string?)unnamed["status"]);
            Assert.Equal(PlanHashAmbiguous, (string?)unnamed["reason"]);

            var proposalId = ProposalIdOf(await CallForceAsync(c, force: true, query, planA, dryRun: false, expectedPlanHash: live));
            Assert.Null(await c.Sql.ForcedPlanAsync(query, c.Ct));

            var confirmed = await ApproveAsync(c, proposalId);
            Assert.True("run" == confirmed.Status, confirmed.Code + " " + confirmed.Message);
            Assert.Equal(planA, await c.Sql.ForcedPlanAsync(query, c.Ct));
        }, approval: "required");
    }

    /// <summary>
    /// A proposal of a force that names no hash, for a plan_id the store collected under the server's hash, stores that live hash as its expected_plan_hash, so the press checks
    /// the plan the proposal was for and not only the rows the store still holds then. The binding does not carry it.
    /// </summary>
    [Fact]
    public async Task AProposalOfAForceNamingNoPlan_StoresTheLiveHash_OutsideTheBinding()
    {
        await RunAsync(Without.Nothing, async c =>
        {
            await SinglePersonAsync(c);
            var (query, planA, _) = await c.Sql.TwoPlansAsync("pfp6", c.Ct);
            var live = await c.Sql.PlanHashAsync(planA, c.Ct);
            Assert.NotNull(live);
            await SeedCollectedPlanAsync(c, c.Sql.Database, query, planA, queryPlanHash: live);

            var proposalId = ProposalIdOf(await CallForceAsync(c, force: true, query, planA, dryRun: false));
            var id = proposalId.ToString();
            Assert.Equal(live, await PgScalarAsync(c.Connection, $"SELECT target->>'expected_plan_hash' FROM config.agent_action_proposals WHERE proposal_id = '{id}'::uuid", c.Ct),
                StringComparer.OrdinalIgnoreCase);
            Assert.Equal("false", await PgScalarAsync(c.Connection, $"SELECT (binding ? 'expected_plan_hash')::text FROM config.agent_action_proposals WHERE proposal_id = '{id}'::uuid", c.Ct));

            var confirmed = await ApproveAsync(c, proposalId);
            Assert.True("run" == confirmed.Status, confirmed.Code + " " + confirmed.Message);
            Assert.Equal(planA, await c.Sql.ForcedPlanAsync(query, c.Ct));
        }, approval: "required");
    }

    /// <summary>
    /// A proposal of a force whose plan moved before the press: the proposal stores the other collected plan's hash, so the plan behind the plan_id on the server is not the
    /// plan the proposal was made for. The first press ends the proposal superseded with the press's own words (the plan changed since the proposal, propose the force again),
    /// and nothing is forced or journaled as run.
    /// </summary>
    [Fact]
    public async Task AProposalOfAForceWhosePlanMovedBeforeThePress_EndsSuperseded_SayingToProposeTheForceAgain()
    {
        await RunAsync(Without.Nothing, async c =>
        {
            await SinglePersonAsync(c);
            var (query, planA, _) = await c.Sql.TwoPlansAsync("pfp7", c.Ct);
            var live = await c.Sql.PlanHashAsync(planA, c.Ct);
            Assert.NotNull(live);
            await SeedCollectedPlanAsync(c, c.Sql.Database, query, planA, queryPlanHash: live);
            await SeedCollectedPlanAsync(c, c.Sql.Database, query, planA, queryPlanHash: OtherPlanHash);

            var proposalId = ProposalIdOf(await CallForceAsync(c, force: true, query, planA, dryRun: false, expectedPlanHash: live));
            var id = proposalId.ToString();
            await PgExecAsync(c.Connection,
                $"UPDATE config.agent_action_proposals SET target = jsonb_set(target, '{{expected_plan_hash}}', to_jsonb('{OtherPlanHash}'::text)) WHERE proposal_id = '{id}'::uuid", c.Ct);

            var first = await Press(c).FirstPressAsync(proposalId, Approver, c.Ct);
            Assert.True("superseded" == first.Status, first.Code + " " + first.Message);
            Assert.Equal(PlanHashNotExpected, first.Code);
            Assert.Contains($"The plan behind plan_id {planA} changed since this force was proposed", first.Message, StringComparison.Ordinal);
            Assert.Contains("propose the force again", first.Message, StringComparison.Ordinal);
            Assert.Equal("superseded", await ProposalStateAsync(c, proposalId));
            Assert.Null(await c.Sql.ForcedPlanAsync(query, c.Ct));
            Assert.Equal(0, await JournalActionRowsAsync(c));
        }, approval: "required");
    }
}
