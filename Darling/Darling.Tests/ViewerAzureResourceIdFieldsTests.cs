/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The desktop viewer's per-server Azure resource id (#12299): the dialog turns its box into the value to store, or the shared
/// sentence. The store round trip is in <c>ViewerAwsRoleUpsertLiveTests</c>.
/// </summary>
public sealed class ViewerAzureResourceIdFieldsTests
{
    private const string Host = "pgtest.postgres.database.azure.com";
    private const string Id = "/subscriptions/11111111-2222-3333-4444-555555555555/resourceGroups/rg1/providers/Microsoft.DBforPostgreSQL/flexibleServers/pgtest";

    [Fact]
    public void Resolve_ABlankBox_IsNotSet_OnAnyEngine()
    {
        Assert.Equal((null, null), AddServerDialog.ResolveAzureResourceId("  ", true, Host));
        Assert.Equal((null, null), AddServerDialog.ResolveAzureResourceId("", true, "plain.example.test"));
    }

    [Fact]
    public void Resolve_AnId_GoesThroughTheSharedChecks_WithTheirFixedSentences()
    {
        Assert.Equal((Id, null), AddServerDialog.ResolveAzureResourceId($"  {Id} ", true, Host));
        Assert.Equal(AzureResourceSettings.InvalidResourceIdMessage, AddServerDialog.ResolveAzureResourceId("not-an-id", true, Host).Error);
        Assert.Equal(AzureResourceSettings.HostNotAzureMessage, AddServerDialog.ResolveAzureResourceId(Id, true, "plain.example.test").Error);
        Assert.Equal(AzureResourceSettings.NameMustMatchHostMessage, AddServerDialog.ResolveAzureResourceId(Id, true, "other.postgres.database.azure.com").Error);
        Assert.Equal(AzureResourceSettings.NeedsPostgresMessage, AddServerDialog.ResolveAzureResourceId(Id, false, Host).Error);
    }
}
