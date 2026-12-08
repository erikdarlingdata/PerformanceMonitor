using System;
using System.Collections.Generic;
using PerformanceMonitor.Collectors;
using PerformanceMonitor.Darling.Service;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #10999: Lite captures server_config hourly, but Darling does not. Its hourly capture is a separate change (change-only
/// writes), so a store with no schedule row for server_config still runs it at connect and on the daily recapture. The shared
/// catalog entry is what a Darling store follows, so this fails when that entry moves to an hourly value.
/// </summary>
public sealed class ServerConfigStaysDailyTests
{
    [Fact]
    public void AStoreWithNoScheduleRow_RunsServerConfigAtConnectAndOnTheDailyRecapture()
    {
        var effective = StoreConfigProvider.ResolveSchedule("server_config", serverId: 1, overrides: Array.Empty<ScheduleOverride>());

        Assert.True(effective.Enabled);
        Assert.Equal(0, effective.FrequencyMinutes);
        Assert.Equal(CollectorScheduleDefaults.OnLoadRecaptureMinutes,
            CollectorScheduleDefaults.EffectiveRecurringIntervalMinutes(effective.FrequencyMinutes));
    }
}
