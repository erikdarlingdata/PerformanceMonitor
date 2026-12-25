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

/// <summary>#13213: the rules for a server's Google resource name, the project list, and what add_servers and edit_server accept.</summary>
public sealed class GoogleResourceNameTests
{
    private const string CloudSql = "projects/orders-prod/instances/orders-db";
    private const string AlloyDb = "projects/orders-prod/locations/us-central1/clusters/orders/instances/orders-primary";
    private static readonly GoogleProjectAllowlist Listed = GoogleProjectAllowlist.From(["orders-prod"]);
    private static readonly GoogleProjectAllowlist OtherListed = GoogleProjectAllowlist.From(["other-prod"]);
    private static readonly DateTime Stamp = new(2026, 12, 5, 12, 0, 0, 123, DateTimeKind.Unspecified);

    private static Edit.ServerEditRow Row(string? google = null, string? kind = null, string engine = "postgres") => new(
        ServerId: 51, Name: "orders", Host: "192.0.2.10", Port: 5432, Database: null, ReadOnlyIntent: false, Engine: engine,
        Auth: "sql", Username: "monitor", EncryptMode: "Mandatory", TrustServerCertificate: false,
        MultiSubnetFailover: false, MonthlyCostUsd: 10m, ModifiedAt: Stamp, GoogleResourceName: google, EngineKind: kind);

    private static (Edit.ServerEditPlan? Plan, string? Error) Plan(Edit.ServerEditRow row, string json, GoogleProjectAllowlist list)
    {
        var (changes, error) = Edit.ParseEditChanges(json);
        Assert.Null(error);
        return Edit.PlanEdit(row, changes!, TestKeyRings.Healthy.Status, AwsRoleAllowlist.Empty, AzureSubscriptionAllowlist.Empty, list);
    }

    private static string Set(string name) => JsonSerializer.Serialize(new { google_resource_name = name });

    [Theory]
    [InlineData(CloudSql, true, null)]
    [InlineData(AlloyDb, true, null)]
    [InlineData("projects/example.com:orders-prod/instances/orders-db", true, null)]
    [InlineData(CloudSql, false, null)]
    [InlineData(AlloyDb, false, GoogleResourceSettings.AlloyDbNeedsPostgresMessage)]
    [InlineData("projects/123456789012/instances/orders-db", true, GoogleResourceSettings.InvalidResourceNameMessage)]
    [InlineData("projects/Orders-Prod/instances/orders-db", true, GoogleResourceSettings.InvalidResourceNameMessage)]
    [InlineData("projects/orders-prod\n/instances/orders-db", true, GoogleResourceSettings.InvalidResourceNameMessage)]
    [InlineData("projects/orders-prod/instances/or\u212Aers-db", true, GoogleResourceSettings.InvalidResourceNameMessage)]
    [InlineData("projects/orders-prod/clusters/orders/instances/orders-db", true, GoogleResourceSettings.InvalidResourceNameMessage)]
    public void TheRules_AcceptAndRefuse(string name, bool postgres, string? expected) =>
        Assert.Equal(expected, GoogleResourceSettings.Validate(name, postgres));

    [Fact]
    public void TheList_HoldsTheFilesProjectsAndThoseOfItsOwnServers()
    {
        var config = new DarlingConfig();
        config.GoogleCloud.AllowedProjects = ["other-prod", "123456"];
        config.Servers.Add(new MonitoredServer { Host = "192.0.2.10", Engine = "postgres", GoogleResourceName = CloudSql });
        var list = GoogleProjectAllowlist.FromConfig(config);
        Assert.Equal(2, list.Count);
        Assert.True(list.IsAllowed(AlloyDb));
        Assert.False(OtherListed.IsAllowed(CloudSql));
        Assert.False(GoogleProjectAllowlist.Empty.IsAllowed(CloudSql));
    }

    [Fact]
    public void Edit_ANewNameNeedsAListedProject_AndAStoredOneIsKeptOrRemovedWithoutAList()
    {
        Assert.Equal(GoogleResourceSettings.NoProjectListMessage, Plan(Row(), Set(CloudSql), GoogleProjectAllowlist.Empty).Error);
        Assert.Equal(GoogleResourceSettings.ProjectNotAllowedMessage, Plan(Row(), Set(CloudSql), OtherListed).Error);
        Assert.Equal(GoogleResourceSettings.AlloyDbNeedsPostgresMessage, Plan(Row(engine: "sqlserver"), Set(AlloyDb), Listed).Error);
        var (sqlServer, sqlServerError) = Plan(Row(engine: "sqlserver"), Set(CloudSql), Listed);
        Assert.Null(sqlServerError);
        Assert.Equal(CloudSql, sqlServer!.Sets.Single(s => s.Column == "google_resource_name").Value);

        var (plan, error) = Plan(Row(), Set(CloudSql), Listed);
        Assert.Null(error);
        Assert.Contains("google_resource_name", plan!.ChangedFields);
        Assert.True(plan.Reconnects);
        Assert.False(plan.NeedsProbe);
        Assert.Equal(CloudSql, plan.Sets.Single(s => s.Column == "google_resource_name").Value);
        Assert.DoesNotContain("google_resource_name", Edit.BuildEditFunctionParameters(51, Stamp, plan.Sets)
            .Select(p => p.Value).OfType<string[]>().SelectMany(a => a));

        var (kept, keptError) = Plan(Row(CloudSql), "{\"monthly_cost_usd\":11}", GoogleProjectAllowlist.Empty);
        Assert.Null(keptError);
        Assert.DoesNotContain("google_resource_name", kept!.ChangedFields);

        var (removal, removalError) = Plan(Row(CloudSql), "{\"google_resource_name\":null}", GoogleProjectAllowlist.Empty);
        Assert.Null(removalError);
        Assert.Null(removal!.Sets.Single(s => s.Column == "google_resource_name").Value);
    }

    [Theory]
    [InlineData("cloudsql-postgres", CloudSql, true)]
    [InlineData("cloudsql-postgres", AlloyDb, false)]
    [InlineData("alloydb-postgres", AlloyDb, true)]
    [InlineData("alloydb-postgres", CloudSql, false)]
    [InlineData(null, AlloyDb, true)]
    public void Edit_ANameOfTheOtherGoogleService_IsRefusedOnceTheServiceIsKnown(string? kind, string name, bool accepted) =>
        Assert.Equal(accepted ? null : GoogleResourceSettings.WrongServiceMessage, Plan(Row(kind: kind), Set(name), Listed).Error);

    [Fact]
    public void Add_TakesTheName_AndRefusesAnUnlistedProject()
    {
        var entry = JsonSerializer.Serialize(new[] { new { host = "192.0.2.10", engine = "postgres", auth = "sql", username = "monitor", password = "pw-1", google_resource_name = CloudSql } });

        var (added, invalid, _) = Edit.ParseRequest(entry, TestKeyRings.Healthy.Status, googleProjectAllowlist: Listed);
        Assert.Empty(invalid);
        Assert.Equal(CloudSql, added.Single().ProbeConfig.GoogleResourceName);

        foreach (var list in new[] { OtherListed, GoogleProjectAllowlist.Empty })
        {
            var (none, refused, _) = Edit.ParseRequest(entry, TestKeyRings.Healthy.Status, googleProjectAllowlist: list);
            Assert.Empty(none);
            Assert.Single(refused);
        }
    }
}
