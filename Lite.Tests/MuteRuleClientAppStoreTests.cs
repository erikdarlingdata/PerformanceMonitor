using System;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite.Services;
using Xunit;

namespace PerformanceMonitorLite.Tests;

/// <summary>
/// #5640: Lite's mute table round-trips <c>client_app_pattern</c> through DuckDbMuteRuleStore (insert, update,
/// clear, a rule that never set it), and the pattern matches like the other text patterns. The column itself
/// is created by the DuckDB initializer (the attention rung owns that DDL).
/// </summary>
public class MuteRuleClientAppStoreTests : IDisposable
{
    private readonly string _tempDir;
    private readonly string _dbPath;

    public MuteRuleClientAppStoreTests()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "LiteTests_" + Guid.NewGuid().ToString("N")[..8]);
        Directory.CreateDirectory(_tempDir);
        _dbPath = Path.Combine(_tempDir, "test.duckdb");
    }

    public void Dispose()
    {
        try
        {
            if (Directory.Exists(_tempDir))
                Directory.Delete(_tempDir, recursive: true);
        }
        catch
        {
            /* Best-effort cleanup */
        }
    }

    [Fact]
    public async Task DuckDbMuteRuleStore_RoundTripsClientAppPattern_ThroughInsertUpdateAndClear()
    {
        using var initializer = new PerformanceMonitorLite.Database.DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        var store = new DuckDbMuteRuleStore(initializer);

        var withApp = new MuteRule { Id = Guid.NewGuid().ToString(), ServerName = "srv", MetricName = "Client Timeouts", ClientAppPattern = "ssms" };
        var without = new MuteRule { Id = Guid.NewGuid().ToString(), ServerName = "srv", MetricName = "High CPU" };
        await store.InsertAsync(withApp);
        await store.InsertAsync(without);

        var loaded = await store.LoadAllAsync();
        Assert.Equal("ssms", loaded.Single(r => r.Id == withApp.Id).ClientAppPattern);
        Assert.Null(loaded.Single(r => r.Id == without.Id).ClientAppPattern);

        withApp.ClientAppPattern = "OrdersApi";
        without.ClientAppPattern = "ssms";
        await store.UpdateAsync(withApp);
        await store.UpdateAsync(without);
        loaded = await store.LoadAllAsync();
        Assert.Equal("OrdersApi", loaded.Single(r => r.Id == withApp.Id).ClientAppPattern);
        Assert.Equal("ssms", loaded.Single(r => r.Id == without.Id).ClientAppPattern);

        withApp.ClientAppPattern = null;
        await store.UpdateAsync(withApp);
        Assert.Null((await store.LoadAllAsync()).Single(r => r.Id == withApp.Id).ClientAppPattern);
    }

    /// <summary>#13493: an edit that was opened before a pause does not start the rule again, in the store or in the service's list.</summary>
    [Fact]
    public async Task AnEditOpenedBeforeAPause_KeepsTheRulePaused()
    {
        using var initializer = new PerformanceMonitorLite.Database.DuckDbInitializer(_dbPath);
        await initializer.InitializeFromTemplateAsync();
        var store = new DuckDbMuteRuleStore(initializer);
        var service = new MuteRuleService(store, new AppLoggerAdapter<MuteRuleService>());
        var rule = new MuteRule { Id = "r", ServerName = "srv", MetricName = "High CPU" };
        await service.AddRuleAsync(rule);
        var opened = rule.Clone();
        var edited = rule.Clone();

        Assert.True(await service.SetRuleEnabledAsync("r", false));
        edited.Reason = "edited";
        Assert.Equal(MuteRuleEditResult.Saved, await service.UpdateRuleAsync(edited, opened));

        var stored = (await store.LoadAllAsync()).Single();
        Assert.Equal(("edited", false), (stored.Reason, stored.Enabled));
        var listed = service.GetRules().Single();
        Assert.Equal(("edited", false), (listed.Reason, listed.Enabled));

        Assert.True(await service.SetRuleEnabledAsync("r", true));
        Assert.True((await store.LoadAllAsync()).Single().Enabled);
    }

    [Theory]
    [InlineData("Management Studio", "Microsoft SQL Server Management Studio", true)]
    [InlineData("management studio", "Microsoft SQL Server Management Studio", true)]
    [InlineData("Management Studio", "OrdersApi", false)]
    [InlineData("Management Studio", null, false)]
    public void ClientAppPattern_IsACaseInsensitiveContains_AndNeverMatchesAMissingApp(string pattern, string? app, bool expected)
    {
        var rule = new MuteRule { ClientAppPattern = pattern };
        var context = new AlertMuteContext { ServerName = "srv", MetricName = "Client Timeouts", ClientAppName = app };

        Assert.Equal(expected, rule.MatchesAt(context, new DateTime(2026, 10, 12, 12, 0, 0, DateTimeKind.Utc)));
    }

    [Fact]
    public void LiteEditorAndMcpMuteRuleOutput_CarryTheClientAppField()
    {
        /* The wire shape of a rule (get_mute_rules and the write tools' echo) names the client application pattern. */
        var json = System.Text.Json.JsonSerializer.Serialize(
            PerformanceMonitorLite.Mcp.McpAlertTools.MutePayload(new MuteRule { ClientAppPattern = "OrdersApi" }));
        using var doc = System.Text.Json.JsonDocument.Parse(json);
        Assert.Equal("OrdersApi", doc.RootElement.GetProperty("client_app_pattern").GetString());
    }
}
