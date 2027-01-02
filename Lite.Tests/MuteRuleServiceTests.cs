using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// E3b ordering invariant for the now-shared <see cref="MuteRuleService"/>: the
/// service persists through <see cref="IMuteRuleStore"/> FIRST and only mutates
/// its in-memory cache if the persist succeeded (persist-then-cache). On a persist
/// failure the rule must NOT linger in the cache. This is the deliberate behaviour
/// change for Dashboard (§4.2), which previously mutated the cache before saving.
/// </summary>
public class MuteRuleServiceTests
{
    /// <summary>In-memory fake; the persist and the READ each optionally throw to exercise the two error
    /// paths, which are opposite by design — a failed persist must not enter the cache, and a failed read
    /// must not empty it.</summary>
    private sealed class FakeMuteRuleStore : IMuteRuleStore
    {
        private readonly bool _throwOnInsert;
        public List<MuteRule> Persisted { get; } = new();

        /// <summary>#3354: when set, the READ faults the way a store blip makes it fault.</summary>
        public bool ThrowOnLoad { get; set; }

        /// <summary>#4889: when set, UPDATE / SET-ENABLED / DELETE / PURGE fault the way a refused store write does.</summary>
        public bool ThrowOnWrite { get; set; }

        public FakeMuteRuleStore(bool throwOnInsert = false) => _throwOnInsert = throwOnInsert;

        public Task<IReadOnlyList<MuteRule>> LoadAllAsync(CancellationToken cancellationToken = default)
        {
            if (ThrowOnLoad) throw new InvalidOperationException("store read boom");
            return Task.FromResult<IReadOnlyList<MuteRule>>(Persisted.ToList());
        }

        public Task InsertAsync(MuteRule rule)
        {
            if (_throwOnInsert) throw new InvalidOperationException("persist boom");
            Persisted.Add(rule);
            return Task.CompletedTask;
        }

        /// <summary>#14276: when set, the first UPDATE waits for it, then fails or succeeds as it does.</summary>
        public Task? FirstUpdate { get; set; }

        public Task UpdateAsync(MuteRule rule)
        {
            var wait = FirstUpdate ?? Task.CompletedTask;
            FirstUpdate = null;
            return ThrowOnWrite ? throw new InvalidOperationException("write boom") : wait;
        }

        public Task SetEnabledAsync(string ruleId, bool enabled) => ThrowOnWrite ? throw new InvalidOperationException("write boom") : Task.CompletedTask;
        public Task DeleteAsync(string ruleId) => ThrowOnWrite ? throw new InvalidOperationException("write boom") : Task.CompletedTask;

        /// <summary>#14649: when set, runs while a purge's store delete is under way.</summary>
        public Func<Task>? DuringPurge { get; set; }

        public Task DeleteExpiredAsync(IReadOnlyList<string> expiredIds) =>
            ThrowOnWrite ? throw new InvalidOperationException("write boom") : DuringPurge?.Invoke() ?? Task.CompletedTask;
    }

    private static MuteRule NewRule(string id) => new()
    {
        Id = id,
        Enabled = true,
        CreatedAtUtc = DateTime.UtcNow,
        ServerName = "Srv",
        MetricName = "CPU"
    };

    /// <summary>#14276: a second address edit saved while the first one's rules are still moving takes them along too.</summary>
    [Theory]
    [InlineData(false, 3)]
    [InlineData(true, 1)]
    public async Task MoveServerRulesAsync_WaitsForTheMoveBeforeIt_AlsoWhenThatOneFails(bool firstFails, int endsOn)
    {
        var firstWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var service = new MuteRuleService(new FakeMuteRuleStore { FirstUpdate = firstWrite.Task }, new AppLoggerAdapter<MuteRuleService>());
        var rule = NewRule("moved");
        rule.ServerId = 1;
        var next = NewRule("next");
        next.ServerId = 2;
        await service.AddRuleAsync(rule);
        await service.AddRuleAsync(next);

        var first = service.MoveServerRulesAsync(1, 2);
        var second = service.MoveServerRulesAsync(2, 3);
        if (firstFails) firstWrite.SetException(new InvalidOperationException("write boom"));
        else firstWrite.SetResult();

        Assert.Equal(!firstFails, await first);
        Assert.True(await second);
        Assert.Equal((endsOn, 3), (service.GetRules().Single(r => r.Id == "moved").ServerId, service.GetRules().Single(r => r.Id == "next").ServerId));
    }

    [Fact]
    public async Task AddRuleAsync_PersistSucceeds_RuleEntersCache()
    {
        var store = new FakeMuteRuleStore();
        var service = new MuteRuleService(store, new AppLoggerAdapter<MuteRuleService>());

        await service.AddRuleAsync(NewRule("rule-1"));

        Assert.Single(store.Persisted);
        Assert.Contains(service.GetRules(), r => r.Id == "rule-1");
    }

    [Fact]
    public async Task AddRuleAsync_PersistFails_RuleDoesNotLingerInCache()
    {
        var store = new FakeMuteRuleStore(throwOnInsert: true);
        var service = new MuteRuleService(store, new AppLoggerAdapter<MuteRuleService>());

        /* AddRuleAsync swallows the persist failure (logs + early-returns) — it must NOT throw. */
        var saved = await service.AddRuleAsync(NewRule("rule-1"));
        Assert.False(saved);

        /* Persist-then-cache: nothing persisted, and the cache must be empty too
           (the deliberate Dashboard behaviour change in §4.2). */
        Assert.Empty(store.Persisted);
        Assert.Empty(service.GetRules());
    }

    [Fact]
    public async Task AllFourWrites_StoreSucceeds_ReportTrue()
    {
        var store = new FakeMuteRuleStore();
        var service = new MuteRuleService(store, new AppLoggerAdapter<MuteRuleService>());

        Assert.True(await service.AddRuleAsync(NewRule("rule-1")));
        Assert.Equal(MuteRuleEditResult.Saved, await service.UpdateRuleAsync(NewRule("rule-1"), service.GetRules()[0]));
        Assert.True(await service.SetRuleEnabledAsync("rule-1", false));
        Assert.True(await service.RemoveRuleAsync("rule-1"));
    }

    private static async Task<(FakeMuteRuleStore Store, MuteRuleService Service)> SeededAsync()
    {
        var store = new FakeMuteRuleStore();
        var service = new MuteRuleService(store, new AppLoggerAdapter<MuteRuleService>());
        await service.AddRuleAsync(NewRule("rule-1"));
        store.ThrowOnWrite = true;
        return (store, service);
    }

    [Fact]
    public async Task RemoveRuleAsync_PersistFails_RuleStaysInCache()
    {
        var (_, service) = await SeededAsync();
        var saved = await service.RemoveRuleAsync("rule-1");
        Assert.False(saved);
        Assert.Single(service.GetRules());
    }

    [Fact]
    public async Task UpdateRuleAsync_PersistFails_CacheKeepsTheOldRule()
    {
        var (_, service) = await SeededAsync();
        var edited = NewRule("rule-1");
        edited.MetricName = "Memory";
        Assert.Equal(MuteRuleEditResult.NotSaved, await service.UpdateRuleAsync(edited, service.GetRules()[0]));
        Assert.Equal("CPU", Assert.Single(service.GetRules()).MetricName);
    }

    [Fact]
    public async Task SetRuleEnabledAsync_PersistFails_CacheKeepsTheOldState()
    {
        var (_, service) = await SeededAsync();
        var saved = await service.SetRuleEnabledAsync("rule-1", false);
        Assert.False(saved);
        Assert.True(Assert.Single(service.GetRules()).Enabled);
    }

    [Fact]
    public async Task PurgeExpiredRulesAsync_PersistFails_ExpiredRuleStaysInCache()
    {
        var store = new FakeMuteRuleStore();
        var service = new MuteRuleService(store, new AppLoggerAdapter<MuteRuleService>());
        var expired = NewRule("expired");
        expired.ExpiresAtUtc = DateTime.UtcNow.AddHours(-1);
        await service.AddRuleAsync(expired);

        store.ThrowOnWrite = true;
        Assert.Equal(0, await service.PurgeExpiredRulesAsync());
        Assert.Equal("expired", Assert.Single(service.GetRules()).Id);

        store.ThrowOnWrite = false;
        Assert.Equal(1, await service.PurgeExpiredRulesAsync());
        Assert.Empty(service.GetRules());
    }

    /// <summary>#14649: a purge that runs while an edit gives an expired rule a later end leaves that rule to the edit.</summary>
    [Fact]
    public async Task PurgeExpiredRulesAsync_WhileAnEditExtendsTheRule_KeepsIt()
    {
        var write = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var service = new MuteRuleService(new FakeMuteRuleStore { FirstUpdate = write.Task }, new AppLoggerAdapter<MuteRuleService>());
        var expired = NewRule("extended");
        expired.ExpiresAtUtc = DateTime.UtcNow.AddHours(-1);
        await service.AddRuleAsync(expired);
        var extended = NewRule("extended");
        extended.ExpiresAtUtc = DateTime.UtcNow.AddHours(1);

        var edit = service.UpdateRuleAsync(extended, expired);
        var purged = await service.PurgeExpiredRulesAsync();
        write.SetResult();

        Assert.Equal(MuteRuleEditResult.Saved, await edit);
        Assert.Equal(0, purged);
        Assert.Equal(extended.ExpiresAtUtc, Assert.Single(service.GetRules()).ExpiresAtUtc);
    }

    /// <summary>#14649: a reload during the store delete brings the rule back with a later end, and the purge keeps it.</summary>
    [Fact]
    public async Task PurgeExpiredRulesAsync_ReloadBringsALaterEnd_KeepsTheRule()
    {
        var store = new FakeMuteRuleStore();
        var service = new MuteRuleService(store, new AppLoggerAdapter<MuteRuleService>());
        var expired = NewRule("extended");
        expired.ExpiresAtUtc = DateTime.UtcNow.AddHours(-1);
        await service.AddRuleAsync(expired);
        store.DuringPurge = () =>
        {
            store.DuringPurge = null;
            var extended = NewRule("extended");
            extended.ExpiresAtUtc = DateTime.UtcNow.AddHours(1);
            store.Persisted.Clear();
            store.Persisted.Add(extended);
            return service.LoadAsync();
        };

        Assert.Equal(0, await service.PurgeExpiredRulesAsync());
        Assert.False(Assert.Single(service.GetRules()).IsExpired);
    }

    /// <summary>
    /// #3354, asserted on THIS SKU as well: a failed reload must not reduce the set of rules in force.
    /// Lite's store used to swallow the read fault and return an empty list with no log line at all, so
    /// Lite lost every mute on a DuckDB blip and left no artefact of having done so. The invariant lives in
    /// the shared service — the read is awaited before the cache assignment and nothing catches — and this
    /// is the arm that says Lite's compilation of it behaves the same way Darling's does.
    /// </summary>
    [Fact]
    public async Task LoadAsync_ReadFails_TheRulesAlreadyInForceStayInForce()
    {
        var store = new FakeMuteRuleStore();
        var service = new MuteRuleService(store, new AppLoggerAdapter<MuteRuleService>());

        await service.AddRuleAsync(NewRule("rule-1"));
        await service.LoadAsync();
        Assert.Single(service.GetRules());

        store.ThrowOnLoad = true;
        await Assert.ThrowsAsync<InvalidOperationException>(service.LoadAsync);

        Assert.Single(service.GetRules());
        Assert.Contains(service.GetRules(), r => r.Id == "rule-1");
    }

    /// <summary>
    /// The arm that keeps the one above from being satisfied by a cache that never updates: a SUCCESSFUL
    /// empty read is an operator deleting their last rule, and it still empties the cache.
    /// </summary>
    [Fact]
    public async Task LoadAsync_ReadSucceedsAndIsEmpty_TheCacheIsEmptied()
    {
        var store = new FakeMuteRuleStore();
        var service = new MuteRuleService(store, new AppLoggerAdapter<MuteRuleService>());

        await service.AddRuleAsync(NewRule("rule-1"));
        Assert.Single(service.GetRules());

        store.Persisted.Clear();
        await service.LoadAsync();

        Assert.Empty(service.GetRules());
    }
}
