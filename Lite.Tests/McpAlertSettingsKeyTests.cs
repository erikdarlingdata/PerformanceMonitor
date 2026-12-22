/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using PerformanceMonitor.Notifications;
using PerformanceMonitorLite;
using PerformanceMonitorLite.Mcp;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// Pins the key names Lite's <c>get_alert_settings</c> emits, because three of them were RENAMED to match
/// Darling (#1840 review) and a rename with nothing holding it is a rename that comes back. Darling's side
/// has had <c>DarlingMcpAlertToolsTests</c> asserting its shape all along; this is Lite's missing half.
///
/// <para>The old spellings are asserted ABSENT as well as the new ones present. Presence alone would pass
/// just as happily if someone re-added the old key beside the new one, which is the likelier accident than
/// deleting the new one — and for an MCP client, two keys meaning the same thing is its own bug.</para>
///
/// <para>Runtime rather than source-parsing: the payload is an anonymous type handed to
/// <c>JsonSerializer</c> with the SHARED <c>McpHelpers.JsonOptions</c>, and what that turns a C# identifier
/// into is that object's business, not this file's — it carries no naming policy today, and the day it
/// acquires one every key here changes without a line of this payload being touched. Only serializing it
/// actually proves what a client receives.</para>
///
/// <para>#1965: because it is runtime, <see cref="Settings"/> reads whatever the App.Alert* statics hold at
/// that instant, so this class shares the "app-alert-statics" collection with the classes that write them —
/// <c>LiteAlertForwardingTests</c> (direct writes) and <c>AlertSettingsCredentialLoadTests</c> (via
/// App.LoadAlertSettings). xUnit runs separate classes in parallel, and a foreign write of
/// <c>CpuAlertMode.Total</c> landing between this class's set and its assert failed the SqlOnly case. The
/// <c>finally</c> restore below could not help: the window is before the assert, not after it.</para>
/// </summary>
[Collection("app-alert-statics")]
public sealed class McpAlertSettingsKeyTests
{
    private static JsonElement Settings()
    {
        /* Static, parameterless, and reads App's static settings - no WPF Application instance needed, and
           the SMTP password probe is internally guarded, so an absent credential store returns null rather
           than faulting the call. */
        var json = McpAlertTools.GetAlertSettings().GetAwaiter().GetResult();
        return JsonDocument.Parse(json).RootElement;
    }

    private static IReadOnlyList<string> KeysOf(JsonElement element) =>
        element.EnumerateObject().Select(p => p.Name).ToList();

    /// <summary>
    /// #1911: the value half of the same alignment. Lite reports <c>cpu.mode</c> in Darling's vocabulary, so
    /// the enum name must never reach the wire — <c>App.AlertCpuMode.ToString()</c> would emit
    /// <c>"Total"</c>/<c>"SqlOnly"</c>, which Darling's <c>update_alert_settings</c> rejects outright.
    /// </summary>
    [Theory]
    [InlineData(CpuAlertMode.Total, "total")]
    [InlineData(CpuAlertMode.SqlOnly, "sql")]
    public void GetAlertSettings_CpuMode_UsesDarlingsLowercaseVocabulary(CpuAlertMode mode, string expected)
    {
        var original = App.AlertCpuMode;
        try
        {
            App.AlertCpuMode = mode;
            var cpu = Settings().GetProperty("cpu");

            Assert.Contains("mode", KeysOf(cpu));
            Assert.Equal(expected, cpu.GetProperty("mode").GetString());

            /* The enum names, asserted absent: emitting one is the specific regression this guards. */
            Assert.NotEqual("Total", cpu.GetProperty("mode").GetString());
            Assert.NotEqual("SqlOnly", cpu.GetProperty("mode").GetString());
        }
        finally
        {
            App.AlertCpuMode = original;
        }
    }

    /// <summary>
    /// #2426: <c>ag.disconnect_refire_minutes</c> carries Lite's own live value. The value assertion is what tells a
    /// real knob from a constant placeholder.
    /// </summary>
    [Fact]
    public void GetAlertSettings_ReportsAgDisconnectRefire_WithLitesOwnValue()
    {
        var original = App.AgDisconnectRefireMinutes;
        try
        {
            App.AgDisconnectRefireMinutes = 17;

            var ag = Settings().GetProperty("ag");
            Assert.Contains("disconnect_refire_minutes", KeysOf(ag));
            Assert.Equal(17, ag.GetProperty("disconnect_refire_minutes").GetInt32());
        }
        finally
        {
            App.AgDisconnectRefireMinutes = original;
        }
    }

    /// <summary>
    /// The value half for <c>delivery.mode</c>. <see cref="AlertNotificationMode"/> is the shared enum both apps run on,
    /// and Darling's store holds literally these two names.
    /// </summary>
    [Theory]
    [InlineData(AlertNotificationMode.Summary, "Summary")]
    [InlineData(AlertNotificationMode.PerEvent, "PerEvent")]
    public void GetAlertSettings_DeliveryMode_IsDarlingsAcceptedVocabulary(AlertNotificationMode mode, string expected)
    {
        var original = App.AlertDeliveryMode;
        try
        {
            App.AlertDeliveryMode = mode;

            Assert.Equal(expected, Settings().GetProperty("delivery").GetProperty("mode").GetString());
        }
        finally
        {
            App.AlertDeliveryMode = original;
        }
    }

    [Fact]
    public void GetAlertSettings_TopLevelMasterSwitch_IsAlertsEnabled()
    {
        var keys = KeysOf(Settings());

        /* alerts_enabled is Darling's name for the master switch. The old notifications_enabled did not
           merely differ - Darling uses that name for the ANALYSIS section's own toggle, so the same key
           meant two things depending on which app answered. */
        Assert.Contains("alerts_enabled", keys);
        Assert.DoesNotContain("notifications_enabled", keys);
    }

    [Fact]
    public void GetAlertSettings_BlockingKeys_MatchDarlingsSpelling()
    {
        var keys = KeysOf(Settings().GetProperty("blocking"));

        Assert.Contains("count_threshold", keys);
        Assert.Contains("wait_threshold_seconds", keys);

        /* threshold_seconds was the #1839 bug (a COUNT under a seconds name); threshold_count was the
           short-lived fix that #1840's review replaced with Darling's existing spelling. */
        Assert.DoesNotContain("threshold_count", keys);
        Assert.DoesNotContain("threshold_seconds", keys);
    }

    [Fact]
    public void GetAlertSettings_DeadlockThreshold_IsCountThreshold()
    {
        var keys = KeysOf(Settings().GetProperty("deadlocks"));

        Assert.Contains("count_threshold", keys);
        Assert.DoesNotContain("threshold", keys);
    }

    [Fact]
    public void GetAlertSettings_ShapeSurvives_SoAClientCanStillFindTheRest()
    {
        var root = Settings();

        /* The keys NOT renamed, pinned so a future edit to the payload cannot quietly drop one while the
           three assertions above stay green. */
        Assert.Contains("notify_connection_changes", KeysOf(root));
        Assert.Contains("threshold_percent", KeysOf(root.GetProperty("cpu")));
        Assert.Contains("enabled", KeysOf(root.GetProperty("cpu")));
        Assert.Contains("password_configured", KeysOf(root.GetProperty("smtp")));
    }
}
