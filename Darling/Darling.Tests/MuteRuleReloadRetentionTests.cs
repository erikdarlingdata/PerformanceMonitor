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
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// An <see cref="IMuteRuleStore"/> whose READ is scripted per call, so a reload can be made to fail the way
/// a store blip makes it fail — and only the read. The mutating members record what the service asked of
/// them, because "does a failed reload also write to the store it could not read" is a question about this
/// seam rather than about the cache.
///
/// <para>Shared with <c>DarlingSelfAlertTests</c>, whose stale-mute fixtures feed a real
/// <see cref="MuteRuleService"/> cache into the condition: that condition's input IS this cache, so its
/// fixture has to be able to produce a cache whose last load failed.</para>
/// </summary>
internal sealed class ScriptedMuteRuleStore : IMuteRuleStore
{
    private readonly Queue<Func<IReadOnlyList<MuteRule>>> _reads = new();

    /// <summary>Ids handed to <see cref="DeleteExpiredAsync"/>, in call order.</summary>
    public List<string> PurgedIds { get; } = new();

    /// <summary>How many times the service asked this store for the rules.</summary>
    public int Loads { get; private set; }

    /// <summary>Queues a successful read returning exactly these rules.</summary>
    public ScriptedMuteRuleStore Returning(params MuteRule[] rules)
    {
        var snapshot = rules.ToList();
        _reads.Enqueue(() => snapshot);
        return this;
    }

    /// <summary>Queues a read that faults the way an unreachable or locked store faults.</summary>
    public ScriptedMuteRuleStore Failing(string message = "store read boom")
    {
        _reads.Enqueue(() => throw new InvalidOperationException(message));
        return this;
    }

    public Task<IReadOnlyList<MuteRule>> LoadAllAsync(CancellationToken cancellationToken = default)
    {
        Loads++;

        Assert.True(_reads.Count > 0, $"read #{Loads} was not scripted by this fixture");

        /* Invoked OUTSIDE the returned task on purpose: both real stores fault while opening a connection
           or executing, so the exception leaves LoadAllAsync rather than arriving on an awaited task. */
        return Task.FromResult(_reads.Dequeue()());
    }

    public Task InsertAsync(MuteRule rule) => Task.CompletedTask;

    public Task UpdateAsync(MuteRule rule) => Task.CompletedTask;

    public Task SetEnabledAsync(string ruleId, bool enabled) => Task.CompletedTask;

    public Task DeleteAsync(string ruleId) => Task.CompletedTask;

    public Task DeleteExpiredAsync(IReadOnlyList<string> expiredIds)
    {
        PurgedIds.AddRange(expiredIds);
        return Task.CompletedTask;
    }
}

/// <summary>
/// #3354: <b>a failed reload must not reduce the set of rules in force.</b>
///
/// <para>The defect was three links, each of which read correctly on its own. Both stores swallowed a
/// failed <c>LoadAllAsync</c> and returned an empty list; <c>MuteRuleService.LoadAsync</c> replaced its
/// cache with whatever came back, with nothing distinguishing "this store has no rules" from "I could not
/// read them"; and <c>LoadAsync</c> is reached on every control-plane reload, not only at startup. So one
/// failed read dropped every mute an operator had in force, the alert engine delivered the flood those
/// rules existed to stop, and the change was invisible — the rule list and the stale-mute condition read
/// the same wrongly-empty cache.</para>
///
/// <para><b>Why the original rationale was right where it was written.</b> At first load an empty set is a
/// real answer: a fresh or unmigrated store has no rules, and refusing to start over that would be worse.
/// That case still works and needs no special case — the cache is empty at first load, so retaining it IS
/// starting clean. One rule covers startup and reload, which is why the fix is a deletion.</para>
///
/// <para>The pins below come in PAIRS wherever they can. A retention arm alone is satisfied by a cache that
/// never updates at all, so each one has an arm beside it proving a legitimately-empty read still empties
/// the cache.</para>
/// </summary>
public sealed class MuteRuleReloadRetentionTests
{
    private static MuteRule Rule(string id, string? metric = "High CPU") => new()
    {
        Id = id,
        Enabled = true,
        CreatedAtUtc = new DateTime(2026, 9, 1, 0, 0, 0, DateTimeKind.Utc),
        MetricName = metric,
    };

    private static MuteRuleService Service(IMuteRuleStore store) =>
        new(store, NullLogger<MuteRuleService>.Instance);

    private static AlertMuteContext Cpu =>
        new() { ServerName = "srv-1", MetricName = "High CPU" };

    [Fact]
    public async Task AFailedReload_LeavesThePreviouslyLoadedRulesInForce()
    {
        var store = new ScriptedMuteRuleStore().Returning(Rule("a"), Rule("b")).Failing();
        var service = Service(store);

        await service.LoadAsync();
        Assert.Equal(2, service.GetRules().Count);
        Assert.True(service.IsAlertMuted(Cpu));

        /* The reload the control plane fires on any config write. The read faults — which is not evidence
           that the operator deleted the rules they put in force a minute ago. */
        await Assert.ThrowsAsync<InvalidOperationException>(service.LoadAsync);

        Assert.Equal(new[] { "a", "b" }, service.GetRules().Select(r => r.Id).OrderBy(id => id, StringComparer.Ordinal));
        Assert.True(service.IsAlertMuted(Cpu));
        Assert.Equal(2, store.Loads);
    }

    [Fact]
    public async Task ALegitimatelyEmptyReload_StillEmptiesTheCache()
    {
        /* The arm that makes the one above mean something. An operator deleting their last rule is the case
           a "never shrink the cache" fix would break, and it is indistinguishable from a failed read unless
           the store answers the two differently — which is the whole change. */
        var store = new ScriptedMuteRuleStore().Returning(Rule("a"), Rule("b")).Returning();
        var service = Service(store);

        await service.LoadAsync();
        Assert.True(service.IsAlertMuted(Cpu));

        await service.LoadAsync();

        Assert.Empty(service.GetRules());
        Assert.False(service.IsAlertMuted(Cpu));
    }

    [Fact]
    public async Task TheFirstLoadOnAnUnreadableStore_StartsCleanRatherThanInventingRules()
    {
        /* The sound half of the original rationale, kept. A headless service against a store that is not
           migrated yet mutes nothing, and the retention rule delivers that for free because there is
           nothing to retain. */
        var store = new ScriptedMuteRuleStore().Failing("relation config_mute_rules does not exist");
        var service = Service(store);

        await Assert.ThrowsAsync<InvalidOperationException>(service.LoadAsync);

        Assert.Empty(service.GetRules());
        Assert.False(service.IsAlertMuted(Cpu));
    }

    [Fact]
    public async Task AFailedReload_WritesNothingToTheStoreItCouldNotRead()
    {
        /* The expiry purge runs after the cache assignment, so a failed read skips it — right for two
           reasons. It is a DELETE against a store that just failed a SELECT, and it is the one path that
           could legitimately shrink the retained set: a rule that expired during the outage must not be
           dropped from the cache on the strength of a read that never happened. */
        var expired = Rule("gone");
        expired.ExpiresAtUtc = new DateTime(2026, 9, 2, 0, 0, 0, DateTimeKind.Utc);

        var store = new ScriptedMuteRuleStore().Returning(Rule("a")).Failing();
        var service = Service(store);

        await service.LoadAsync();
        await Assert.ThrowsAsync<InvalidOperationException>(service.LoadAsync);

        Assert.Empty(store.PurgedIds);

        /* The control: a SUCCESSFUL load carrying an expired rule does purge, so the emptiness above is the
           failure path and not a purge that never fires for anyone. */
        var live = new ScriptedMuteRuleStore().Returning(Rule("a"), expired);
        await Service(live).LoadAsync();
        Assert.Equal(new[] { "gone" }, live.PurgedIds);
    }

    /* ---------------- the mechanism, pinned from source ---------------- */




    /* ---------------- helpers ---------------- */


    /// <summary>
    /// One named member's body, in both spellings at the same offsets.
    ///
    /// <para>Both are needed and for opposite reasons. A keyword scan has to read STRIPPED source or the
    /// paragraph explaining why a <c>catch</c> is gone satisfies a scan for one — every member this file
    /// reads now carries such a paragraph. A scan for a read name or a table name has to read RAW source,
    /// because those live in string literals and stripping blanks them. Returning one value carrying both
    /// keeps a call site from reaching for whichever it happens to have.</para>
    /// </summary>
    private static (string Raw, string Stripped) Member(string source, string member)
    {
        var stripped = CSharpSourceWalker.StripCommentsAndStrings(source);

        var decl = Regex.Match(
            stripped,
            @"^[ \t]*(?:private|internal|public|protected)[^\r\n=]*?\b" + Regex.Escape(member) + @"\s*\(",
            RegexOptions.Multiline);

        Assert.True(decl.Success, $"{member} has no declaration — a rename has moved it out from under this pin");

        var open = stripped.IndexOf('{', decl.Index);
        Assert.True(open > 0, $"{member} has no block body");

        var body = CSharpSourceWalker.BraceBalanced(stripped, open);
        return (source[open..(open + body.Length)], body);
    }

    /// <summary>
    /// The innermost <c>try { … }</c> block containing <paramref name="offset"/>, or null when the offset
    /// sits in no try at all. Every try in the file is brace-balanced and the TIGHTEST enclosing one wins,
    /// rather than trusting the nearest preceding <c>try</c> token — a call in a sibling block after an
    /// unrelated try would otherwise read as guarded.
    /// </summary>
    private static (int Start, int End)? EnclosingTryBlock(string stripped, int offset)
    {
        (int Start, int End)? tightest = null;

        foreach (Match m in Regex.Matches(stripped, @"\btry\s*\{"))
        {
            var open = stripped.IndexOf('{', m.Index);
            var block = CSharpSourceWalker.BraceBalanced(stripped, open);
            var end = open + block.Length;

            if (offset <= open || offset >= end)
            {
                continue;
            }

            if (tightest is null || open > tightest.Value.Start)
            {
                tightest = (open, end);
            }
        }

        return tightest;
    }
}
