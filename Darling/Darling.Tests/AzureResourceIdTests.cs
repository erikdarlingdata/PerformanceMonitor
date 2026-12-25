/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Targets;
using PerformanceMonitor.Darling.Storage;
using Xunit;
using Edit = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpServerAdminTools;

namespace Darling.Tests;

/// <summary>
/// #12299 part A: the Azure resource id of a flexible server and the service-wide <c>azureMonitor</c> block. The settings table (shape, provider
/// case, name against the host, host suffix, PostgreSQL only), the subscription list on add and edit, the config load and its refusal of a literal
/// service principal secret, and the migration rung. The ids are made-up guids and names.
/// </summary>
public sealed class AzureResourceIdTests
{
    private const string Sub = "11111111-2222-3333-4444-555555555555";
    private const string OtherSub = "99999999-2222-3333-4444-555555555555";
    private const string Host = "orders-db.postgres.database.azure.com";
    private const string Id = "/subscriptions/" + Sub + "/resourceGroups/rg-data/providers/Microsoft.DBforPostgreSQL/flexibleServers/orders-db";

    private const string HorizonHost = "orders-hz.ab12.cd34.eastus.horizondb.azure.com";
    private const string SqlId = "/subscriptions/" + Sub + "/resourceGroups/rg-data/providers/Microsoft.Sql/servers/orders-sql";
    private const string InstanceId = "/subscriptions/" + Sub + "/resourceGroups/rg-data/providers/Microsoft.Sql/managedInstances/orders-mi";
    private const string HorizonId = "/subscriptions/" + Sub + "/resourceGroups/rg-data/providers/Microsoft.HorizonDb/clusters/orders-hz";

    private static readonly DateTime Stamp = new(2026, 10, 5, 12, 0, 0, 123, DateTimeKind.Unspecified);

    private static Edit.ServerEditRow PgRow(string? azure = null, string host = Host) => new(
        ServerId: 51, Name: "orders", Host: host, Port: 5432, Database: null, ReadOnlyIntent: false, Engine: "postgres",
        Auth: "sql", Username: "monitor", EncryptMode: "Mandatory", TrustServerCertificate: false,
        MultiSubnetFailover: false, MonthlyCostUsd: 10m, ModifiedAt: Stamp.AddTicks(7), AzureResourceId: azure);

    private static (Edit.ServerEditPlan? Plan, string? Error) Plan(Edit.ServerEditRow row, string json, AzureSubscriptionAllowlist list)
    {
        var (changes, error) = Edit.ParseEditChanges(json);
        Assert.Null(error);
        return Edit.PlanEdit(row, changes!, TestKeyRings.Healthy.Status, AwsRoleAllowlist.Empty, list);
    }

    [Theory]
    [InlineData(Id, true, Host, null)]
    [InlineData("/SUBSCRIPTIONS/" + Sub + "/RESOURCEGROUPS/rg-data/PROVIDERS/MICROSOFT.DBFORPOSTGRESQL/FLEXIBLESERVERS/ORDERS-DB", true, Host, null)]
    [InlineData("/subscriptions/" + Sub + "/resourceGroups/rg-data/providers/Microsoft.Sql/servers/orders-db", true, Host, AzureResourceSettings.NeedsSqlServerMessage)]
    [InlineData(SqlId, false, "orders-sql.database.windows.net", null)]
    [InlineData(SqlId, false, "tcp:orders-sql.database.windows.net,1433", null)]
    [InlineData(SqlId, false, "orders-sql.ab12cd.database.windows.net", AzureResourceSettings.HostNotAzureMessage)]
    [InlineData(SqlId, false, "sql01.example.test", AzureResourceSettings.HostNotAzureMessage)]
    [InlineData(SqlId, false, "other-sql.database.windows.net", AzureResourceSettings.NameMustMatchHostMessage)]
    [InlineData(SqlId + "/databases/orders", false, "orders-sql.database.windows.net", AzureResourceSettings.InvalidResourceIdMessage)]
    [InlineData(InstanceId, false, "orders-mi.ab12cd.database.windows.net", null)]
    [InlineData(InstanceId, false, "orders-mi.public.ab12cd.database.windows.net,3342", null)]
    [InlineData(InstanceId, false, "orders-mi.database.windows.net", AzureResourceSettings.HostNotAzureMessage)]
    [InlineData(InstanceId, false, "orders-mi.privatelink.database.windows.net", AzureResourceSettings.HostNotAzureMessage)]
    [InlineData("/subscriptions/" + Sub + "/resourceGroups/rg-data/providers/Microsoft.DBforPostgreSQL/flexibleServers/other-db", true, Host, AzureResourceSettings.NameMustMatchHostMessage)]
    [InlineData(Id, true, "orders-db.example.test", AzureResourceSettings.HostNotAzureMessage)]
    [InlineData(Id, true, "orders-db.privatelink.postgres.database.azure.com", AzureResourceSettings.HostNotAzureMessage)]
    [InlineData(Id, false, Host, AzureResourceSettings.NeedsPostgresMessage)]
    [InlineData("not an id", true, Host, AzureResourceSettings.InvalidResourceIdMessage)]
    [InlineData(HorizonId, true, HorizonHost, null)]
    [InlineData(HorizonId, true, Host, AzureResourceSettings.HostNotAzureMessage)]
    [InlineData(Id, true, HorizonHost, AzureResourceSettings.HostNotAzureMessage)]
    [InlineData(HorizonId, true, "orders-hz.horizondb.azure.com", AzureResourceSettings.HostNotAzureMessage)]
    [InlineData(HorizonId, true, "other-hz.ab12.cd34.eastus.horizondb.azure.com", AzureResourceSettings.NameMustMatchHostMessage)]
    [InlineData(HorizonId + "/pools/defaultpool", true, HorizonHost, AzureResourceSettings.InvalidResourceIdMessage)]
    public void TheSettingsTable_AcceptsAndRefuses(string id, bool postgres, string host, string? expected)
    {
        Assert.Equal(expected, AzureResourceSettings.Validate(id, postgres, host));
    }

    [Theory]
    [InlineData("/subscriptions/" + Sub + "/resourceGroups/rg-data/providers/Microsoft.DBforPostgreSQL/flexibleServers/or\u212Aers-db")]
    [InlineData("/subscriptions/" + Sub + "/resourceGroups/rg-\u212Aata/providers/Microsoft.DBforPostgreSQL/flexibleServers/orders-db")]
    [InlineData("/subscription\u017F/" + Sub + "/resourceGroups/rg-data/providers/Microsoft.DBforPostgreSQL/flexibleServers/orders-db")]
    public void AnIdWithACharacterOutsideAscii_IsRefused_EvenWhenTheCaseFoldWouldMatchIt(string id)
    {
        /* #12315: the case-insensitive pattern folds U+212A (Kelvin sign) onto k and U+017F onto s, but the store's CHECK does not, and the
           store's refusal carries the row in its DETAIL. The app refuses the id first. */
        Assert.Equal(AzureResourceSettings.InvalidResourceIdMessage, AzureResourceSettings.ValidateResourceId(id));
        Assert.Null(AzureResourceSettings.ServerNameOf(id));
        Assert.Null(AzureResourceSettings.SubscriptionOf(id));
    }

    [Fact]
    public void ABlankId_IsNotSet_AndNeedsNothingElse()
    {
        Assert.Null(AzureResourceSettings.Normalize("   "));
        Assert.Null(AzureResourceSettings.Validate(null, isPostgres: false, host: null));
    }

    [Fact]
    public void TheAllowlist_RefusesASubscriptionNotOnIt_AndAnEmptyListAllowsNone()
    {
        Assert.False(AzureSubscriptionAllowlist.Empty.IsAllowed(Id));
        var list = AzureSubscriptionAllowlist.From([Sub.ToUpperInvariant(), "not-a-guid"]);
        Assert.Equal(1, list.Count);
        Assert.True(list.IsAllowed(Id));
        Assert.False(AzureSubscriptionAllowlist.From([OtherSub]).IsAllowed(Id));
        Assert.NotNull(AzureSubscriptionAllowlist.ValidateEntry("not-a-guid"));
    }

    [Fact]
    public void Edit_SettingAnId_NeedsAListedSubscription_AndReturnsTheChangedField()
    {
        var json = JsonSerializer.Serialize(new { azure_resource_id = Id });

        var (_, noList) = Plan(PgRow(), json, AzureSubscriptionAllowlist.Empty);
        Assert.Equal(AzureResourceSettings.NoSubscriptionListMessage, noList);

        var (_, wrong) = Plan(PgRow(), json, AzureSubscriptionAllowlist.From([OtherSub]));
        Assert.Equal(AzureResourceSettings.SubscriptionNotAllowedMessage, wrong);

        var (plan, error) = Plan(PgRow(), json, AzureSubscriptionAllowlist.From([Sub]));
        Assert.Null(error);
        Assert.Contains("azure_resource_id", plan!.ChangedFields);
        Assert.True(plan.Reconnects);
        Assert.False(plan.NeedsProbe);
        Assert.Equal(Id, plan.Sets.Single(s => s.Column == "azure_resource_id").Value);
        Assert.DoesNotContain("azure_resource_id", Edit.BuildEditFunctionParameters(51, Stamp, plan.Sets)
            .Select(p => p.Value).OfType<string[]>().SelectMany(a => a));
    }

    [Theory]
    [InlineData(SqlId, "orders-sql.database.windows.net")]
    [InlineData(InstanceId, "orders-mi.ab12cd.database.windows.net")]
    public void Edit_ASqlServerEntry_TakesTheIdOfItsAzureSqlService(string id, string host)
    {
        var row = PgRow(host: host) with { Engine = "sqlserver", Port = 0 };

        var (plan, error) = Plan(row, JsonSerializer.Serialize(new { azure_resource_id = id }), AzureSubscriptionAllowlist.From([Sub]));

        Assert.Null(error);
        Assert.Contains("azure_resource_id", plan!.ChangedFields);
    }

    [Fact]
    public void Edit_AnIdThatDoesNotMatchTheHost_IsRefused_AndANullRemovesAStoredOne()
    {
        var (_, mismatch) = Plan(PgRow(), JsonSerializer.Serialize(new { azure_resource_id = Id.Replace("orders-db", "other-db", StringComparison.Ordinal) }), AzureSubscriptionAllowlist.From([Sub]));
        Assert.Equal(AzureResourceSettings.NameMustMatchHostMessage, mismatch);

        var (removal, error) = Plan(PgRow(Id), "{\"azure_resource_id\":null}", AzureSubscriptionAllowlist.Empty);
        Assert.Null(error);
        Assert.Contains("azure_resource_id", removal!.ChangedFields);
        Assert.Null(removal.Sets.Single(s => s.Column == "azure_resource_id").Value);

        var (kept, keptError) = Plan(PgRow(Id), "{\"monthly_cost_usd\":11}", AzureSubscriptionAllowlist.Empty);
        Assert.Null(keptError);
        Assert.DoesNotContain("azure_resource_id", kept!.ChangedFields);
        Assert.False(kept.Reconnects);

        var (stranded, strandedError) = Plan(PgRow(Id), "{\"host\":\"elsewhere.postgres.database.azure.com\"}", AzureSubscriptionAllowlist.From([Sub]));
        Assert.Null(stranded);
        Assert.Equal(AzureResourceSettings.NameMustMatchHostMessage, strandedError);
    }

    [Fact]
    public void Add_TakesTheId_AndRefusesAnUnlistedSubscription()
    {
        var entry = JsonSerializer.Serialize(new[] { new { host = Host, engine = "postgres", auth = "sql", username = "monitor", password = "pw-1", azure_resource_id = Id } });

        var (listed, invalidListed, _) = Edit.ParseRequest(entry, TestKeyRings.Healthy.Status, false, AwsRoleAllowlist.Empty, AzureSubscriptionAllowlist.From([Sub]));
        Assert.Empty(invalidListed);
        Assert.Equal(Id, listed.Single().ProbeConfig.AzureResourceId);

        var (_, refused, _) = Edit.ParseRequest(entry, TestKeyRings.Healthy.Status, false, AwsRoleAllowlist.Empty, AzureSubscriptionAllowlist.From([OtherSub]));
        Assert.Single(refused);
        Assert.Contains(AzureResourceSettings.SubscriptionNotAllowedMessage, JsonSerializer.Serialize(refused), StringComparison.Ordinal);
    }

    [Fact]
    public void TheConfigBlock_RefusesALiteralSecret_AndAServicePrincipalMissingAField()
    {
        Assert.Empty(AzureMonitorConfig.Validate(new AzureMonitorConfig()));
        Assert.Empty(AzureMonitorConfig.Validate(new AzureMonitorConfig { Credential = "managedIdentity", ClientId = Sub }));

        var literal = AzureMonitorConfig.Validate(new AzureMonitorConfig
        {
            Credential = "servicePrincipal", TenantId = Sub, ClientId = OtherSub, Secret = "hunter2-literal",
        });
        Assert.Equal([AzureMonitorConfig.LiteralSecretRefusal], literal);
        Assert.DoesNotContain("hunter2", string.Join(' ', literal), StringComparison.Ordinal);

        Assert.Empty(AzureMonitorConfig.Validate(new AzureMonitorConfig
        {
            Credential = "servicePrincipal", TenantId = Sub, ClientId = OtherSub, Secret = "env:DARLING_AZURE_SECRET",
        }));
        Assert.NotEmpty(AzureMonitorConfig.Validate(new AzureMonitorConfig { Credential = "servicePrincipal", TenantId = Sub }));
        Assert.NotEmpty(AzureMonitorConfig.Validate(new AzureMonitorConfig { Credential = "kerberos" }));
        Assert.NotEmpty(AzureMonitorConfig.Validate(new AzureMonitorConfig { AllowedAzureSubscriptions = ["nope"] }));
    }

    [Fact]
    public void AFileServer_WithAnIdThatDoesNotFitItsHost_FailsConfigValidation_AndListsItsOwnSubscription()
    {
        var config = new DarlingConfig();
        config.Servers.Add(new MonitoredServer
        {
            Host = Host, Name = "orders", Engine = "postgres", Auth = "sql", Username = "monitor", Password = "x", AzureResourceId = Id,
        });
        Assert.DoesNotContain(config.Validate(), p => p.Contains("Azure", StringComparison.Ordinal));
        Assert.True(AzureSubscriptionAllowlist.FromConfig(config).IsAllowed(Id));

        config.Servers[0].Host = "orders-db.example.test";
        Assert.Contains(config.Validate(), p => p.Contains(AzureResourceSettings.HostNotAzureMessage, StringComparison.Ordinal));
    }
}
