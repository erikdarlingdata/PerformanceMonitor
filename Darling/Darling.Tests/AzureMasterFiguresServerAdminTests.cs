/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Service.Mcp;
using Xunit;
using Core = PerformanceMonitor.Darling.Service.Mcp.DarlingMcpServerAdminTools;

namespace Darling.Tests;

/// <summary>#13667: adding or editing an Azure SQL Database server without a database name says that its figures are those of <c>master</c>.</summary>
public sealed class AzureMasterFiguresServerAdminTests
{
    private sealed class Store(Core.ServerEditRow row) : Core.IServerEditStore
    {
        public Task<Core.ServerEditRow?> ReadRowAsync(int serverId, CancellationToken cancellationToken) => Task.FromResult<Core.ServerEditRow?>(row);

        public Task<List<string>> LoadOtherStorageKeysAsync(int serverId, CancellationToken cancellationToken) => Task.FromResult(new List<string>());

        public Task<Core.ServerEditWrite> WriteAsync(
            int serverId, DateTime expectedModifiedAt, IReadOnlyList<Core.EditColumnValue> sets, string? newStorageKey, string? actualStorageKey, Core.HeldCheck? heldCheck, CancellationToken cancellationToken) =>
            Task.FromResult(new Core.ServerEditWrite(Core.ServerEditWriteKind.Written, expectedModifiedAt.AddSeconds(1)));
    }

    [Theory]
    [InlineData(5, null, true)]
    [InlineData(5, "Sales", false)]
    [InlineData(3, null, false)]
    public async Task AddingAndEditing_SayIt_ForAServerTestedAsAzureWithoutADatabase(int edition, string? database, bool noted)
    {
        var ct = TestContext.Current.CancellationToken;
        Core.ServerProbe probe = (_, _) => Task.FromResult(new ConnectionProbeResult(true, 12, edition, null, edition == 5, false, false, false, null));

        var entry = new JsonObject { ["host"] = "added-host", ["auth"] = "SQL", ["username"] = "monitor", ["password"] = "Synth-Pw-5a1c" };
        if (database is not null) entry["database"] = database;
        var answer = await Core.AddServersAsync(new AddServerUnreadKeysTests.AcceptingDefinitions(), new JsonArray(entry).ToJsonString(), probe, ct, ring: TestKeyRings.Healthy);
        var added = JsonNode.Parse(answer)!["results"]![0]!;
        Assert.Equal("added", (string?)added["status"]);
        Assert.Equal(noted, ((string?)added["detail"])!.Contains(AzureMasterFigures.Detail, StringComparison.Ordinal));

        var row = new Core.ServerEditRow(
            ServerId: 42, Name: "edited", Host: "edited-host", Port: 0, Database: database, ReadOnlyIntent: false, Engine: "sqlserver",
            Auth: "integrated", Username: null, EncryptMode: "Mandatory", TrustServerCertificate: false,
            MultiSubnetFailover: false, MonthlyCostUsd: 0m, ModifiedAt: new DateTime(2026, 1, 2, 3, 4, 5));
        var edited = JsonNode.Parse(await Core.EditServerCoreAsync(new Store(row), 42, "{\"multi_subnet_failover\":true}", probe, TestKeyRings.Healthy, null, ct))!;
        Assert.True((string?)edited["status"] == "updated", edited.ToJsonString());
        Assert.Equal(noted, ((string?)edited["note"])!.Contains(AzureMasterFigures.Detail, StringComparison.Ordinal));
    }
}
