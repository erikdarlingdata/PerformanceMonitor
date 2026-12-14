using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Notifications;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #1154: the shared per-incident-fingerprint cooldown. Replaces the old per-(serverId, metricName)
/// throttle that silently dropped a genuinely distinct incident arriving inside the window. These
/// tests pin the send decision (send if ANY candidate key is fresh; stamp ALL on success), the
/// metric-level fallback for non-fingerprinted alerts, the per-fingerprint restart seed, and the
/// 2×-window eviction bound. Windows are large (minutes) so the real-clock math is deterministic
/// within a sub-second test run; the one eviction test uses a tiny window with a generous delay.
/// </summary>
public class IncidentCooldownTests
{
    private static readonly TimeSpan Window = TimeSpan.FromMinutes(15);

    private static AlertIncident Incident(string dedupKey) =>
        new(dedupKey, new[] { "db.dbo." + dedupKey });

    private static IReadOnlyList<AlertIncident> Incidents(params string[] keys) =>
        keys.Select(Incident).ToList();

    /// <summary>A cooldown with no restart seed (history returns null for every key).</summary>
    private static IncidentCooldown NoSeed() =>
        new(keyPrefix: "", seedLastSentUtc: (_, _, _) => Task.FromResult<DateTime?>(null));

    [Fact]
    public async Task BypassCooldown_SendsInsideTheWindow_AndTheStampRestartsTheWindow()
    {
        // #5641: a Warning-to-Critical escalation of the opted-in alert is delivered at once.
        var cd = NoSeed();

        var warning = await cd.EvaluateAsync("1", "Runnable Queue", null, Window);
        Assert.True(warning.ShouldSend);
        Assert.False(warning.Bypassed);
        cd.Stamp(warning);
        Assert.False((await cd.EvaluateAsync("1", "Runnable Queue", null, Window)).ShouldSend);

        var escalation = await cd.EvaluateAsync("1", "Runnable Queue", null, Window, bypassCooldown: true);
        Assert.True(escalation.ShouldSend);
        Assert.True(escalation.Bypassed);
        Assert.False(escalation.AnyFirstNotice);
        cd.Stamp(escalation);

        Assert.False((await cd.EvaluateAsync("1", "Runnable Queue", null, Window)).ShouldSend);
        // another metric's window is untouched by the flag
        Assert.True((await cd.EvaluateAsync("1", "High CPU", null, Window)).ShouldSend);
    }

    [Fact]
    public async Task DistinctFingerprints_BothFresh_SendsWithOneKeyPerFingerprint()
    {
        var cd = NoSeed();
        var d = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A", "B"), Window);

        Assert.True(d.ShouldSend);
        Assert.Equal(2, d.Keys.Count);
        Assert.Equal(2, d.Keys.Distinct().Count());
    }

    [Fact]
    public async Task SameFingerprintRepeat_WithinWindow_Suppressed()
    {
        var cd = NoSeed();

        var first = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A"), Window);
        Assert.True(first.ShouldSend);
        cd.Stamp(first);

        var second = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A"), Window);
        Assert.False(second.ShouldSend);   // #1091: a re-fire of the same fingerprint stays suppressed
    }

    [Fact]
    public async Task DistinctFingerprint_WithinWindowOfAnother_StillSends()
    {
        // gotqn's #1154 repro: A delivered, then a DIFFERENT incident B arrives in the window.
        var cd = NoSeed();

        var a = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A"), Window);
        cd.Stamp(a);

        var b = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("B"), Window);
        Assert.True(b.ShouldSend);         // B is not throttled by A's unrelated cooldown
    }

    [Fact]
    public async Task SummaryWithMixedFreshness_SendsThenStampAllSuppressesEither()
    {
        var cd = NoSeed();

        var a = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A"), Window);
        cd.Stamp(a);

        // Summary {A (in cooldown), B (fresh)} -> send because B is fresh; stamp BOTH.
        var summary = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A", "B"), Window);
        Assert.True(summary.ShouldSend);
        cd.Stamp(summary);

        // Now A and B are both freshly stamped -> either one alone is suppressed.
        Assert.False((await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A"), Window)).ShouldSend);
        Assert.False((await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("B"), Window)).ShouldSend);
    }

    [Fact]
    public async Task AllIncidentsInCooldown_Suppressed()
    {
        var cd = NoSeed();
        var first = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A", "B"), Window);
        cd.Stamp(first);

        var again = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A", "B"), Window);
        Assert.False(again.ShouldSend);
    }

    [Fact]
    public async Task NonFingerprinted_FallsBackToMetricKey_LikePre1154()
    {
        var cd = NoSeed();

        // No incidents -> single metric-level key.
        var cpu = await cd.EvaluateAsync("1", "High CPU", null, Window);
        Assert.True(cpu.ShouldSend);
        Assert.Single(cpu.Keys);
        cd.Stamp(cpu);

        // Same metric within window -> suppressed (today's behavior).
        Assert.False((await cd.EvaluateAsync("1", "High CPU", null, Window)).ShouldSend);
        // A different metric is its own key -> fresh.
        Assert.True((await cd.EvaluateAsync("1", "tempdb Space", new List<AlertIncident>(), Window)).ShouldSend);
        // A different server is its own key -> fresh.
        Assert.True((await cd.EvaluateAsync("2", "High CPU", null, Window)).ShouldSend);
    }

    [Fact]
    public async Task Seed_WithinWindow_Suppresses_OlderThanWindow_Sends()
    {
        // Seed returns "just now" for A and an old time for B.
        var cd = new IncidentCooldown("", (_, _, dedupKey) => Task.FromResult<DateTime?>(
            dedupKey == "A" ? DateTime.UtcNow
            : dedupKey == "B" ? DateTime.UtcNow - TimeSpan.FromMinutes(17)
            : null));

        Assert.False((await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A"), Window)).ShouldSend); // seeded in-window
        Assert.True((await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("B"), Window)).ShouldSend);  // seeded but stale
        Assert.True((await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("C"), Window)).ShouldSend);  // never sent
    }

    [Fact]
    public async Task NullSeedDelegate_NeverSeeds_FirstTouchAlwaysFresh()
    {
        // Mirrors the webhook null-store path: no seeding, pure in-memory.
        var cd = new IncidentCooldown("webhook:", seedLastSentUtc: null);

        var d = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A"), Window);
        Assert.True(d.ShouldSend);
    }

    [Fact]
    public async Task FailedSend_NotStamped_DoesNotStartCooldown()
    {
        var cd = NoSeed();

        // Evaluate but do NOT stamp (simulating a failed send).
        var d = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A"), Window);
        Assert.True(d.ShouldSend);

        // Next evaluation still sends — a failed send must not consume the cooldown.
        Assert.True((await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A"), Window)).ShouldSend);
    }

    /// <summary>
    /// The auto-resolve paired lifecycle, at the cooldown seam: a recovery the webhook actually DELIVERED
    /// clears the metric-level entry its firing left behind, so a down-back-down soberly re-arms. Without
    /// the clear the second "Server Unreachable" meets the first incident's window and never posts — the
    /// exact outage the resolve was meant to close ends up silenced.
    /// </summary>
    [Fact]
    public async Task ClearMetric_ForgetsTheFiringEntry_LeavingSiblingsAlone()
    {
        var cd = NoSeed();

        var down = await cd.EvaluateAsync("1", "Server Unreachable", null, Window);
        Assert.True(down.ShouldSend);
        cd.Stamp(down);
        Assert.False((await cd.EvaluateAsync("1", "Server Unreachable", null, Window)).ShouldSend);

        // A delivered close clears the pair's FIRING — the metric under which the outage posted — and the
        // next outage of the same pair on the same server posts again:
        cd.ClearMetric("1", "Server Unreachable");
        Assert.True((await cd.EvaluateAsync("1", "Server Unreachable", null, Window)).ShouldSend);

        // ...while a different metric and a different server keep their own entries.
        var cpu = await cd.EvaluateAsync("1", "High CPU", null, Window);
        cd.Stamp(cpu);
        Assert.False((await cd.EvaluateAsync("1", "High CPU", null, Window)).ShouldSend);

        cd.ClearMetric("1", "Server Unreachable");
        Assert.False((await cd.EvaluateAsync("1", "High CPU", null, Window)).ShouldSend);
    }

    /// <summary>
    /// #5469 part 2: a scope folds into the metric-level key, so two scopes of one metric on one server hold
    /// separate windows, a scoped clear forgets only its own, and a null scope is the unscoped key. A scoped
    /// key is not seeded from the history (it carries no scope), so a sibling's history row never throttles it.
    /// </summary>
    [Fact]
    public async Task Scope_SplitsTheMetricLevelKey_ClearsAndSeedsPerScope()
    {
        var seedCalls = 0;
        var cd = new IncidentCooldown("", (_, _, _) => { seedCalls++; return Task.FromResult<DateTime?>(DateTime.UtcNow); });

        // The unscoped key seeds from history (a row in the window), the scoped keys do not.
        Assert.False((await cd.EvaluateAsync("1", "AG Replica Disconnected", null, Window)).ShouldSend);
        Assert.Equal(1, seedCalls);
        var a = await cd.EvaluateAsync("1", "AG Replica Disconnected", null, Window, "AG:A");
        Assert.True(a.ShouldSend);
        Assert.Equal(1, seedCalls);
        cd.Stamp(a);

        Assert.False((await cd.EvaluateAsync("1", "AG Replica Disconnected", null, Window, "AG:A")).ShouldSend);
        var b = await cd.EvaluateAsync("1", "AG Replica Disconnected", null, Window, "AG:B");
        Assert.True(b.ShouldSend);
        cd.Stamp(b);

        cd.ClearMetric("1", "AG Replica Disconnected", "AG:A");
        Assert.True((await cd.EvaluateAsync("1", "AG Replica Disconnected", null, Window, "AG:A")).ShouldSend);
        Assert.False((await cd.EvaluateAsync("1", "AG Replica Disconnected", null, Window, "AG:B")).ShouldSend);
    }

    /// <summary>
    /// The clear must survive the history seed (the review's point 2): both production paths construct the
    /// cooldown with a history store, so the entry <see cref="ClearMetric"/> removed gets RE-SEEDED from the
    /// alert history on the next evaluation — and the next "Server Unreachable" was throttled against the
    /// first outage's own send row, exactly the down-back-down reopening the clear exists to fix. The tests
    /// above pass only because they seed nothing; this one pins the clear on a seeding store. Sticky for
    /// PRE-clear rows only, both directions: the old row stays ignored (and stays ignored on every later
    /// evaluation, since the skipped key is never stamped), while a genuine post-clear send re-arms.
    /// </summary>
    [Fact]
    public async Task ClearMetric_BeatsAPreClearHistoryRow_AndAPostClearSeedStillApplies()
    {
        // The pre-clear world: history answers the first outage's send time, five minutes into a
        // 15-minute window. The first evaluation is throttled by it — the seed applies while no clear
        // has been recorded for the key.
        var outageSentUtc = DateTime.UtcNow - TimeSpan.FromMinutes(5);
        DateTime? seedAnswer = outageSentUtc;
        var cd = new IncidentCooldown("", (_, _, _) => Task.FromResult(seedAnswer));

        Assert.False((await cd.EvaluateAsync("1", "Server Unreachable", null, Window)).ShouldSend);

        // A delivered close records its instant and drops the entry. The pre-clear row behind the seed is
        // now older than the clear, and every later evaluation must keep ignoring it — the throttled answer
        // was exactly the regression this fix is for.
        cd.ClearMetric("1", "Server Unreachable");
        Assert.True((await cd.EvaluateAsync("1", "Server Unreachable", null, Window)).ShouldSend);
        Assert.True((await cd.EvaluateAsync("1", "Server Unreachable", null, Window)).ShouldSend);

        // The inverse, same cooldown state (the key is still unstamped in memory): the history now answers
        // with a genuinely post-clear send. That row re-arms the key normally — the next repeat inside ITS
        // window is throttled again.
        await Task.Delay(1, TestContext.Current.CancellationToken); // the seed must answer strictly after the clear instant
        seedAnswer = DateTime.UtcNow;
        Assert.False((await cd.EvaluateAsync("1", "Server Unreachable", null, Window)).ShouldSend);
    }

    /* ─────────────── #3313: the per-fingerprint verdicts, not only their reduction ─────────────── */

    /// <summary>
    /// #3313: the decision reports WHICH fingerprints were outside their own window, not only that one of
    /// them was. The "send if ANY is fresh" reduction above is the right answer to "does this post" and was
    /// the only answer available, so the channel builders rendered the whole incident set — including the
    /// ones still inside their own window, already delivered minutes earlier.
    ///
    /// <para>Reported as a member of the same decision rather than left to a second call: the cooldown
    /// evicts, seeds from history and stamps, so a render evaluating freshness for itself would not be
    /// asking the same question the send decision answered. Consumed by
    /// <c>IncidentDeliveryFilter.ForDelivery</c>; the render side is pinned in
    /// <c>Darling.Tests.IncidentDeliveryFilterTests</c>.</para>
    /// </summary>
    [Fact]
    public async Task Decision_NamesOnlyTheFingerprintsOutsideTheirOwnWindow()
    {
        var cd = NoSeed();

        var a = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A"), Window);
        cd.Stamp(a);
        Assert.Equal(new[] { "A" }, a.DeliverableDedupKeys);

        // Summary {A (in cooldown), B (fresh)}: posts because B is fresh, but only B is deliverable.
        var summary = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A", "B"), Window);
        Assert.True(summary.ShouldSend);
        Assert.Equal(2, summary.Keys.Count);           // both keys are still stamped on success (#1154)
        Assert.Equal(new[] { "B" }, summary.DeliverableDedupKeys);

        /* And with the fresh one FIRST. Both members are reductions over an ordered key list, so a
           last-one-wins or first-one-wins reduction is right on exactly one of the two orders — measured,
           not theoretical: writing this assertion is what caught a mutation of the ShouldSend reduction
           that the single-order form above passed. */
        var reversed = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("B", "A"), Window);
        Assert.True(reversed.ShouldSend);
        Assert.Equal(new[] { "B" }, reversed.DeliverableDedupKeys);
    }

    /// <summary>
    /// #5641 review: a bypassed (escalation) send delivers the whole alert, so the deliverable fingerprints
    /// must cover every incident it carries. Before the fix they stayed the freshness-filtered list, so an
    /// incident-carrying alert that escalated inside its window sent with an empty list and the delivery
    /// filter cut every incident out of the card. The un-bypassed answer is unchanged.
    /// </summary>
    [Fact]
    public async Task Decision_OnABypassedSend_NamesEveryFingerprintItDelivers()
    {
        var cd = NoSeed();

        var first = await cd.EvaluateAsync("1", "Runnable Queue", Incidents("A", "B"), Window);
        cd.Stamp(first);

        // Inside the window, no bypass: nothing to send, nothing deliverable.
        var held = await cd.EvaluateAsync("1", "Runnable Queue", Incidents("A", "B"), Window);
        Assert.False(held.ShouldSend);
        Assert.Empty(held.DeliverableDedupKeys!);

        // The escalation: both incidents are still inside their windows, and both are delivered.
        var escalation = await cd.EvaluateAsync("1", "Runnable Queue", Incidents("A", "B"), Window, bypassCooldown: true);
        Assert.True(escalation.ShouldSend);
        Assert.True(escalation.Bypassed);
        Assert.Equal(new[] { "A", "B" }, escalation.DeliverableDedupKeys);
        Assert.Equal(escalation.Keys.Count, escalation.DeliverableDedupKeys!.Count);

        // A fresh sibling riding in with a bypass: still every fingerprint, not only the fresh one.
        cd.Stamp(escalation);
        var withSibling = await cd.EvaluateAsync("1", "Runnable Queue", Incidents("A", "C"), Window, bypassCooldown: true);
        Assert.Equal(new[] { "A", "C" }, withSibling.DeliverableDedupKeys);

        // Without the bypass the same shape still reports only the fresh one (#3313).
        var plain = await cd.EvaluateAsync("1", "Runnable Queue", Incidents("A", "D"), Window);
        Assert.Equal(new[] { "D" }, plain.DeliverableDedupKeys);
    }

    /// <summary>
    /// The metric-level fallback reports null, not an empty list. Empty would read as "no incident is
    /// deliverable" and blank every CPU / memory / poison-wait / tempdb / failed-job card, plus the #2109 AG
    /// database alerts — none of which carries a fingerprint at all.
    /// </summary>
    [Fact]
    public async Task Decision_ReportsNoDeliverableSet_WhenThereAreNoFingerprints()
    {
        var cd = NoSeed();

        Assert.Null((await cd.EvaluateAsync("1", "High CPU", null, Window)).DeliverableDedupKeys);
        Assert.Null((await cd.EvaluateAsync("1", "High CPU", new List<AlertIncident>(), Window)).DeliverableDedupKeys);
    }

    /// <summary>
    /// A stamped-and-suppressed alert reports an EMPTY deliverable set, which is the state the null above
    /// has to stay distinguishable from. Unreachable through a send (ShouldSend is false, so nothing
    /// renders), and pinned for exactly that reason: it is the only pairing of the two members a renderer
    /// must never see, so nothing else would notice the two collapsing into one value.
    /// </summary>
    [Fact]
    public async Task Decision_ReportsAnEmptyDeliverableSet_WhenEveryFingerprintIsSuppressed()
    {
        var cd = NoSeed();

        var first = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A", "B"), Window);
        cd.Stamp(first);

        var again = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A", "B"), Window);
        Assert.False(again.ShouldSend);
        Assert.NotNull(again.DeliverableDedupKeys);
        Assert.Empty(again.DeliverableDedupKeys!);
    }

    /* ─────────────── #3430: first notice versus repeat ─────────────── */

    /// <summary>
    /// #3430: the decision reports whether any candidate key had NO prior successful send on this channel.
    /// That is the only place in the pipeline where "never delivered" is distinguishable from "delivered,
    /// and the window has elapsed" — the freshness test the send decision is made on collapses the two, and
    /// both arrive as <c>ShouldSend</c> true.
    ///
    /// <para>It is load-bearing because <c>RepeatDeliveryBudget</c> exempts a first notice from its
    /// per-metric ceiling: a bit that read "repeat" for a never-delivered incident would let that incident
    /// be folded into another server's card, which is the loss #1154 removed. A seed that returns a STALE
    /// time is the shape that has to read as a repeat, and it is the shape the measured case produces — the
    /// three-day blanket mute left every fingerprint's last delivery days old.</para>
    /// </summary>
    [Fact]
    public async Task Decision_SeparatesANeverDeliveredFingerprintFromAStaleOne()
    {
        var cd = new IncidentCooldown("", (_, _, dedupKey) => Task.FromResult<DateTime?>(
            dedupKey == "STALE" ? DateTime.UtcNow - TimeSpan.FromDays(3) : null));

        var stale = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("STALE"), Window);
        Assert.True(stale.ShouldSend);
        Assert.False(stale.AnyFirstNotice);

        var unseen = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("NEW"), Window);
        Assert.True(unseen.ShouldSend);
        Assert.True(unseen.AnyFirstNotice);

        /* A batch carrying one of each is a first notice: it names an incident nobody has been told about,
           so the whole delivery has to go out. A reduction that asked "are ALL of them first notices" reads
           false here and would fold a card carrying a never-delivered incident. Both orders, because the
           reduction is over an ordered key list. */
        Assert.True((await cd.EvaluateAsync("2", "Deadlocks Detected", Incidents("STALE", "NEW"), Window)).AnyFirstNotice);
        Assert.True((await cd.EvaluateAsync("3", "Deadlocks Detected", Incidents("NEW", "STALE"), Window)).AnyFirstNotice);
    }

    /// <summary>
    /// #10161: a metric-level key (no fingerprint, such as AG Replica Disconnected) is seeded only from a send
    /// inside Evict's horizon of two windows. An older send is an earlier episode's, so the key reads as a
    /// first notice, where unbounded it read as a repeat for ever. A send inside the horizon still seeds, so a
    /// restart does not re-announce it. A fingerprinted key keeps its stale seed (the test above).
    /// </summary>
    [Fact]
    public async Task MetricLevelSeed_IsBoundedToTwoWindows_FingerprintedSeedIsNot()
    {
        var cd = new IncidentCooldown("", (serverId, _, _) => Task.FromResult<DateTime?>(
            serverId == "old" ? DateTime.UtcNow - TimeSpan.FromHours(21)
            : serverId == "inside" ? DateTime.UtcNow - TimeSpan.FromMinutes(25)
            : null));

        var old = await cd.EvaluateAsync("old", "AG Replica Disconnected", null, Window);
        Assert.True(old.ShouldSend);
        Assert.True(old.AnyFirstNotice);

        var inside = await cd.EvaluateAsync("inside", "AG Replica Disconnected", null, Window);
        Assert.True(inside.ShouldSend);
        Assert.False(inside.AnyFirstNotice);

        var fingerprinted = await cd.EvaluateAsync("old", "Deadlocks Detected", Incidents("A"), Window);
        Assert.False(fingerprinted.AnyFirstNotice);
    }

    /// <summary>
    /// A key this process has already stamped is a repeat on the next evaluation, with no history read
    /// involved. The in-memory map and the history seed are two routes to the same fact and only one of them
    /// is exercised after the first touch, so a bit derived from the seed's answer alone would read "first
    /// notice" forever on a deployment whose alerts all pre-date its last restart.
    /// <para>The stale-SEED route — a repeat that is ALSO <c>ShouldSend</c>, which is the pairing the
    /// aggregate acts on — is pinned in
    /// <see cref="Decision_SeparatesANeverDeliveredFingerprintFromAStaleOne"/>. Splitting them keeps both
    /// deterministic: reaching that pairing through the map would need the evaluation to sit between one and
    /// two windows after the stamp, and a test that sleeps into a window is a test that fails on a busy
    /// build agent.</para>
    /// </summary>
    [Fact]
    public async Task Decision_ReportsARepeat_OnceTheKeyHasBeenStamped()
    {
        var cd = NoSeed();

        var first = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A"), Window);
        Assert.True(first.AnyFirstNotice);
        cd.Stamp(first);

        var again = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A"), Window);
        Assert.False(again.AnyFirstNotice);

        /* And the map route does not bleed across keys: a sibling fingerprint on the same server and metric
           has its own key and is still a first notice. */
        Assert.True((await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("B"), Window)).AnyFirstNotice);
    }

    /// <summary>
    /// With no history store the seed delegate is null, so nothing can be seeded and every cold key reads
    /// as a first notice. That is the honest answer — this channel has no way to know — and it means the
    /// #3430 ceiling simply never engages on that deployment rather than folding on a guess.
    /// </summary>
    [Fact]
    public async Task Decision_ReportsAFirstNotice_WhenThereIsNoHistoryStoreToAsk()
    {
        var cd = new IncidentCooldown("webhook:", seedLastSentUtc: null);

        Assert.True((await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A"), Window)).AnyFirstNotice);
        Assert.True((await cd.EvaluateAsync("1", "High CPU", null, Window)).AnyFirstNotice);
    }

    [Fact]
    public async Task Eviction_DropsKeysPastTwiceWindow_KeepsDictBounded()
    {
        var window = TimeSpan.FromMilliseconds(50);
        var cd = NoSeed();

        var a = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("A"), window);
        cd.Stamp(a);
        Assert.Equal(1, cd.TrackedKeyCount);

        // The clear record faces the same bound: dropped past 2x its own window.
        cd.ClearMetric("1", "Server Unreachable");
        Assert.Equal(1, cd.TrackedClearCount);

        await Task.Delay(250, TestContext.Current.CancellationToken); // > 2x window: A is now evictable

        var b = await cd.EvaluateAsync("1", "Deadlocks Detected", Incidents("B"), window);
        cd.Stamp(b);

        // A was pruned at the top of the second Evaluate, so only B remains (not 2).
        Assert.Equal(1, cd.TrackedKeyCount);
        // And the clear record was pruned by the same sweep (a clear's instant is two windows old here).
        Assert.Equal(0, cd.TrackedClearCount);
    }

    /// <summary>
    /// #5469: the history seed is pair-aware across a restart. A pair edge's stored send is skipped when the
    /// pair's OTHER edge sent more recently (that edge opened or closed a newer incident), and applied when it
    /// is the newest. Models "down, up, down, restart, up" (the recovery must be a first notice) and "down,
    /// up, restart, down" (the firing must be one), each on a FRESH cooldown over the same history.
    /// </summary>
    [Fact]
    public async Task PairedEdge_Seed_SkipsAnEdgeTheOtherEdgeHasSupersededAcrossARestart()
    {
        var now = DateTime.UtcNow;
        var history = new Dictionary<string, DateTime>
        {
            ["Server Unreachable"] = now.AddMinutes(-3),
            ["Server Restored"] = now.AddMinutes(-2),
        };
        Task<DateTime?> Seed(string server, string metric, string? dedup) =>
            Task.FromResult<DateTime?>(history.TryGetValue(metric, out var at) ? at : null);

        // down, up, then a restart, then down: the recovery (t-2) is newer than the firing (t-3), so the
        // firing's stored send describes a closed incident and the new outage announces.
        var afterUp = new IncidentCooldown("webhook:", Seed);
        Assert.True((await afterUp.EvaluateAsync(
            "1", "Server Unreachable", null, Window, null, "Server Restored")).ShouldSend);

        // down, up, down, then a restart, then up: the second firing (t-1) is newer than the recovery (t-2).
        history["Server Unreachable"] = now.AddMinutes(-1);
        var afterDown = new IncidentCooldown("webhook:", Seed);
        Assert.True((await afterDown.EvaluateAsync(
            "1", "Server Restored", null, Window, null, "Server Unreachable")).ShouldSend);

        // The newest edge still seeds: the firing (t-1) itself is inside its window after a restart.
        var firingAgain = new IncidentCooldown("webhook:", Seed);
        Assert.False((await firingAgain.EvaluateAsync(
            "1", "Server Unreachable", null, Window, null, "Server Restored")).ShouldSend);

        // Without the pair (every caller but auto-resolve) the seed is today's: the older row still seeds.
        history["Server Unreachable"] = now.AddMinutes(-3);
        var unpaired = new IncidentCooldown("webhook:", Seed);
        Assert.False((await unpaired.EvaluateAsync("1", "Server Unreachable", null, Window)).ShouldSend);
    }

    /// <summary>
    /// #5469 tie rule: only a STRICTLY newer send on the other edge supersedes this edge's row. Both edges
    /// stored at the same instant (a same-tick pair) seed as on dev, so each edge stays throttled.
    /// </summary>
    [Fact]
    public async Task PairedEdge_Seed_TreatsEqualTimesAsNotSuperseded()
    {
        var at = DateTime.UtcNow.AddMinutes(-2);
        Task<DateTime?> Seed(string server, string metric, string? dedup) => Task.FromResult<DateTime?>(at);

        var firing = new IncidentCooldown("webhook:", Seed);
        Assert.False((await firing.EvaluateAsync(
            "1", "Server Unreachable", null, Window, null, "Server Restored")).ShouldSend);

        var recovery = new IncidentCooldown("webhook:", Seed);
        Assert.False((await recovery.EvaluateAsync(
            "1", "Server Restored", null, Window, null, "Server Unreachable")).ShouldSend);
    }
}
