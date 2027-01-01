/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.IO;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>#14531: a darling.json that still has the force-plan bot's retired review settings loads. In the owned-secrets
/// collection because <see cref="DarlingConfig.Load"/> replaces the process-wide owned set.</summary>
[Collection("darling-owned-secrets")]
public sealed class ForcePlanBotRetiredSettingsTests : IDisposable
{
    private readonly DarlingOwnedSet _ownedBefore = DarlingOwnedSecrets.Current;
    private readonly string _path = Path.Combine(Path.GetTempPath(), $"darling-14531-{Guid.NewGuid():N}.json");

    public void Dispose()
    {
        DarlingOwnedSecrets.Set(_ownedBefore);
        File.Delete(_path);
    }

    [Fact]
    public void AFileWithTheRetiredReviewSettings_Loads_AndKeepsTheSettingsBesideThem()
    {
        File.WriteAllText(_path, """
            {
              "postgres": { "managed": true },
              "servers": [ { "name": "one", "host": "sql-one" } ],
              "forcePlanBot": {
                "enabled": true,
                "dryRun": false,
                "minRegressionFactor": 3.5,
                "queryCooldownHours": 12,
                "maxActionsPerServerPerDay": 7,
                "failedForceThreshold": 4,
                "firstReviewMinutes": 60,
                "finalReviewMinutes": 1440,
                "minReviewExecutions": 25,
                "observationWindowMinutes": 30,
                "netBenefitRatio": 0.75,
                "failedForceCooldownHours": 200
              }
            }
            """);

        var config = DarlingConfig.Load(_path);

        Assert.Empty(config.Validate());
        Assert.Empty(config.UnknownNetworkKeys);
        var settings = config.ForcePlanBot.ToSettings();
        Assert.True(settings.Enabled);
        Assert.False(settings.DryRun);
        Assert.Equal(3.5, settings.MinRegressionFactor);
        Assert.Equal(12, settings.QueryCooldownHours);
        Assert.Equal(7, settings.MaxActionsPerServerPerDay);
        Assert.Equal(4, settings.FailedForceThreshold);
        Assert.Equal(200, settings.FailedForceCooldownHours);
    }
}
