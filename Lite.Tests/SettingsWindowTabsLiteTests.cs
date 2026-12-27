/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text.Json.Nodes;
using System.Windows;
using System.Windows.Controls;
using Darling.Tests;
using PerformanceMonitorLite;
using PerformanceMonitorLite.Services;
using PerformanceMonitorLite.Windows;
using Xunit;

namespace Lite.Tests;

/// <summary>
/// #5846: Lite's Settings window, split into tabs like the Darling Viewer's. These build the real window (on a throwaway
/// config folder) and check what an operator meets: every control on a tab, a value on a hidden tab still saved, a Save
/// with an invalid value opening the tab that holds it, and the window reopening on the last tab. #5881: in the
/// <c>app-alert-statics</c> collection, because the window reads and writes the process-wide <c>App</c> alert statics, and
/// <c>LiteAlertForwardingTests</c> (same collection) rewrites <c>App.AlertCooldownMinutes</c> while this class's apply runs.
/// </summary>
[Collection("app-alert-statics")]
[InMemoryCredentials]
public sealed class SettingsWindowTabsLiteTests : IDisposable
{
    private readonly string _configDir = Path.Combine(Path.GetTempPath(), $"lite-settings-tabs-{Guid.NewGuid():N}");
    private readonly string _savedTab = App.SettingsWindowTab;
    private readonly int _savedCooldown = App.AlertCooldownMinutes;

    public SettingsWindowTabsLiteTests() => Directory.CreateDirectory(_configDir);

    public void Dispose()
    {
        App.SettingsWindowTab = _savedTab;
        App.AlertCooldownMinutes = _savedCooldown;
        try
        {
            Directory.Delete(_configDir, recursive: true);
        }
        catch (IOException)
        {
            /* A temp folder left behind is harmless. */
        }
    }

    /// <summary>The window, with the tab write kept off the real settings.json: each write lands in <paramref name="writes"/>.
    /// #6175: the remembered tab (<see cref="App.SettingsWindowTab"/>) is process-wide, and a window another class closes
    /// (ClippedTextTests walks to the last tab and closes one) writes it. So it is set here, inside the body that holds the
    /// shared STA thread, never before the body is queued: set outside, it could be overwritten while this test waited its
    /// turn. <paramref name="remembered"/> is the tab the window should find (none by default); null leaves it as it is.</summary>
    private SettingsWindow NewWindow(List<string>? writes = null, string? remembered = "")
    {
        if (remembered is not null)
        {
            App.SettingsWindowTab = remembered;
        }

        var window = new SettingsWindow(new ScheduleManager(_configDir), new ServerManager(_configDir));
        window.PersistSelectedTab = name => writes?.Add(name);
        return window;
    }

    [Fact]
    public void EveryNamedControlSitsOnATab_OnlyTheTabStripAndTheFooterAreWindowWide()
    {
        StaTestThread.Run(() =>
        {
            var window = NewWindow();
            /* The fields XAML generates for x:Name: a FrameworkElement whose Name is the field's own name. */
            var named = typeof(SettingsWindow)
                .GetFields(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)
                .Where(f => typeof(FrameworkElement).IsAssignableFrom(f.FieldType))
                .Select(f => (f.Name, Element: f.GetValue(window) as FrameworkElement))
                .Where(x => x.Element is not null && x.Element.Name == x.Name)
                .ToList();
            Assert.NotEmpty(named);

            var offTab = named
                .Where(x => SettingsWindow.TabOf(x.Element) is null)
                .Select(x => x.Name)
                .OrderBy(n => n, StringComparer.Ordinal);
            Assert.Equal(new[] { "FooterButtons", "SaveButton", "SettingsTabs" }, offTab);

            var tabs = window.SettingsTabs.Items.OfType<TabItem>().ToList();
            Assert.All(named.Select(x => SettingsWindow.TabOf(x.Element)).OfType<TabItem>(),
                tab => Assert.Contains(tab, tabs));
        });
    }

    /// <summary>App statics the alert Save neither sets nor writes: other writers own them. Every other settable static is an alert
    /// setting and must come back from the file, so a new one is covered without a change here.</summary>
    private static bool SavedElsewhere(string name) =>
        name is nameof(App.AnalyzerConfig) or nameof(App.DefaultTimeRangeHours) or nameof(App.DefaultTimeRangeId)
            or nameof(App.AutoRefreshEnabled) or nameof(App.AutoRefreshIntervalSeconds) or nameof(App.AccuracyRatioDivergenceLimit)
            or nameof(App.AnalysisTimeoutSeconds) or nameof(App.ConnectionTimeoutSeconds) or nameof(App.XeRingBufferMaxEvents)
            or nameof(App.CsvSeparator) or nameof(App.TimeDisplayMode) or nameof(App.ColorTheme)
            or nameof(App.AlertDetailWindowWidth) or nameof(App.AlertDetailWindowHeight) or nameof(App.OverviewSortMode)
            or nameof(App.SettingsWindowTab) or nameof(App.CollapsedFleetGroups) or nameof(App.CheckForUpdatesOnStartup)
        || new[] { "Smtp", "TeamsWebhook", "TeamsProxy", "SlackWebhook", "SlackProxy", "GenericWebhook", "GenericSigning", "PagerDuty" }
            .Any(prefix => name.StartsWith(prefix, StringComparison.Ordinal));

    private static object OtherThan(PropertyInfo setting, object? current) => current switch
    {
        bool value => !value,
        int value => value + 1,
        long value => value + 1,
        double value => value - 0.5,   // the severity box holds one decimal
        Enum value => Enum.GetValues(value.GetType()).Cast<object>().First(other => !other.Equals(value)),
        List<string> => new List<string> { setting.Name == nameof(App.AlertExcludedVolumes) ? "T:\\" : "kept_" + setting.Name },
        string when setting.Name == nameof(App.MuteRuleDefaultExpiration) => "7 days",
        _ => throw new InvalidOperationException($"App.{setting.Name}: give this setting type a second value here."),
    };

    /// <summary>#1840: the Save copies each control into an <c>App</c> static and then writes the statics to settings.json. A static
    /// it sets and does not write applies for the session and reverts at the next launch. Every alert setting is given a value that is
    /// not its current one, saved through the window, loaded over the old values and compared.</summary>
    [Fact]
    public void EveryAlertSetting_SavedThroughTheWindow_LoadsBackFromTheFile()
    {
        StaTestThread.Run(() =>
        {
            var all = typeof(App)
                .GetProperties(BindingFlags.Static | BindingFlags.Public | BindingFlags.DeclaredOnly)
                .Where(p => p.GetSetMethod() is not null)
                .ToList();
            var before = all.ToDictionary(p => p, p => p.GetValue(null));
            var alertSettings = all.Where(p => !SavedElsewhere(p.Name)).ToList();
            var chosen = alertSettings.ToDictionary(p => p, p => OtherThan(p, before[p]));
            try
            {
                foreach (var (setting, value) in chosen)
                {
                    setting.SetValue(null, value);
                }

                var window = NewWindow();
                var root = new JsonObject();
                var errors = new SettingsValidationErrors();
                window.ApplyAlertSettings(root, errors);
                Assert.Equal(0, errors.Count);
                File.WriteAllText(Path.Combine(_configDir, "settings.json"), root.ToJsonString());

                foreach (var setting in alertSettings)
                {
                    setting.SetValue(null, before[setting]);
                }

                App.LoadAlertSettings(_configDir, key => "stored:" + key, (key, url) => Assert.Fail($"LoadAlertSettings wrote credential '{key}'."));

                var reverted = alertSettings
                    .Where(p => Show(p.GetValue(null)) != Show(chosen[p]))
                    .Select(p => $"{p.Name}: saved {Show(chosen[p])}, loaded {Show(p.GetValue(null))}")
                    .ToList();
                Assert.Empty(reverted);
            }
            finally
            {
                foreach (var (setting, value) in before)
                {
                    setting.SetValue(null, value);
                }
            }
        });

        static string Show(object? value) => value is List<string> list ? string.Join(", ", list) : Convert.ToString(value) ?? "";
    }

    /// <summary>#12944: each number box, with a value it accepts, one it refuses, words from its error and the setting it writes.</summary>
    private static readonly (string Box, string Good, string Bad, string Label, string Setting)[] NumberBoxes =
    {
        ("ConnectionRefireMinutesBox", "7", "1441", "Re-alert while a problem lasts", "ConnectionRefireMinutes"),
        ("AgLagAlertSecondsBox", "301", "86401", "secondary is behind", "AgLagAlertSeconds"),
        ("AgRedoQueueAlertKbBox", "11", "abc", "Redo queue", "AgRedoQueueAlertKb"),
        ("AgDisconnectRefireMinutesBox", "9", "-1", "replica is still disconnected", "AgDisconnectRefireMinutes"),
        ("AlertCpuThresholdBox", "91", "101", "CPU above", "AlertCpuThreshold"),
        ("AlertBlockingThresholdBox", "4", "0", "Blocking events", "AlertBlockingThreshold"),
        ("AlertBlockingWaitSecondsBox", "31", "-1", "Long blocking wait", "AlertBlockingWaitSecondsThreshold"),
        ("AlertDeadlockThresholdBox", "3", "0", "Deadlocks", "AlertDeadlockThreshold"),
        ("AlertLongRunningQueryThresholdBox", "41", "0", "queries over", "AlertLongRunningQueryThresholdMinutes"),
        ("AlertLongRunningQueryMaxResultsBox", "12", "1001", "return up to", "AlertLongRunningQueryMaxResults"),
        ("AlertTempDbSpaceThresholdBox", "81", "101", "tempdb space usage", "AlertTempDbSpaceThresholdPercent"),
        ("AlertTempDbLogSpaceThresholdBox", "82", "0", "tempdb log used", "AlertTempDbLogSpaceThresholdPercent"),
        ("AlertLowDiskThresholdPercentBox", "13", "101", "Volume free space under (%)", "AlertLowDiskThresholdPercent"),
        ("AlertLowDiskThresholdGbBox", "14", "-1", "Volume free space under (GB)", "AlertLowDiskThresholdGb"),
        ("AlertPvsThresholdPercentBox", "42", "101", "% of database", "AlertPvsThresholdPercent"),
        ("AlertPvsFloorGbBox", "19", "-1", "(PVS) at least", "AlertPvsFloorGb"),
        ("AlertFileGrowthRiseMbBox", "2048", "-1", "growing over", "AlertFileGrowthRiseMb"),
        ("AlertFileGrowthVolumePercentBox", "61", "101", "of its volume", "AlertFileGrowthVolumePercent"),
        ("AlertFileGrowthLookbackMinutesBox", "62", "4", "growth averaged over", "AlertFileGrowthLookbackMinutes"),
        ("AlertLongRunningJobMultiplierBox", "4", "1", "Agent jobs running over", "AlertLongRunningJobMultiplier"),
        ("AlertLongRunningJobMaxMinutesBox", "63", "10081", "Job limit", "AlertLongRunningJobMaxMinutes"),
        ("AlertFailedJobLookbackBox", "64", "1441", "Agent job failed", "AlertFailedJobLookbackMinutes"),
    };

    [Fact]
    public void AnExclusionListPast256Entries_IsNamed_AndKeepsTheStoredList()
    {
        StaTestThread.Run(() =>
        {
            var before = typeof(App)
                .GetProperties(BindingFlags.Static | BindingFlags.Public | BindingFlags.DeclaredOnly)
                .Where(p => p.GetSetMethod() is not null)
                .ToDictionary(p => p, p => p.GetValue(null));
            try
            {
                var window = NewWindow();
                var logins = (TextBox)window.FindName("AlertLrqExcludedLoginsBox");
                var prefixes = (TextBox)window.FindName("AlertLrqExcludedProgramNamePrefixesBox");
                logins.Text = prefixes.Text = "kept";
                var clean = new SettingsValidationErrors();
                window.ApplyAlertSettings(new JsonObject(), clean);
                Assert.Empty(clean.Messages);

                logins.Text = prefixes.Text = string.Join("\n", Enumerable.Range(0, 257).Select(i => "n" + i));
                var errors = new SettingsValidationErrors();
                window.ApplyAlertSettings(new JsonObject(), errors);
                Assert.Equal(2, errors.Count);
                Assert.Contains(logins, errors.Sources);
                Assert.Contains(prefixes, errors.Sources);
                Assert.Equal(new[] { "kept" }, App.AlertLongRunningQueryExcludedLogins);
                Assert.Equal(new[] { "kept" }, App.AlertLongRunningQueryExcludedProgramNamePrefixes);
            }
            finally
            {
                foreach (var (setting, value) in before)
                {
                    setting.SetValue(null, value);
                }
            }
        });
    }

    /// <summary>The four exclusion lists, set to <paramref name="prefix"/> plus a name for each. The volume is a drive of its own letter.</summary>
    private static void SetLists(string prefix, string volume)
    {
        App.AlertLongRunningQueryExcludedProgramNamePrefixes = new List<string> { prefix + "_program" };
        App.AlertLongRunningQueryExcludedLogins = new List<string> { prefix + "_login" };
        App.AlertExcludedDatabases = new List<string> { prefix + "_database" };
        App.AlertExcludedVolumes = new List<string> { volume };
    }

    private void WithAppStaticsRestored(Action<SettingsWindow> body) => StaTestThread.Run(() =>
    {
        var before = typeof(App)
            .GetProperties(BindingFlags.Static | BindingFlags.Public | BindingFlags.DeclaredOnly)
            .Where(p => p.GetSetMethod() is not null)
            .ToDictionary(p => p, p => p.GetValue(null));
        try
        {
            SetLists("opened", "O:\\");
            body(NewWindow());
        }
        finally
        {
            foreach (var (setting, value) in before)
            {
                setting.SetValue(null, value);
            }
        }
    });

    private static void Apply(SettingsWindow window)
    {
        var errors = new SettingsValidationErrors();
        window.ApplyAlertSettings(new JsonObject(), errors);
        Assert.Empty(errors.Messages);
    }

    [Fact]
    public void AListChangedWhileTheWindowIsOpen_StaysWhenItsBoxWasNotEdited() => WithAppStaticsRestored(window =>
    {
        SetLists("tool", "T:\\");

        Apply(window);

        Assert.Equal(new[] { "tool_program" }, App.AlertLongRunningQueryExcludedProgramNamePrefixes);
        Assert.Equal(new[] { "tool_login" }, App.AlertLongRunningQueryExcludedLogins);
        Assert.Equal(new[] { "tool_database" }, App.AlertExcludedDatabases);
        Assert.Equal(new[] { "T:\\" }, App.AlertExcludedVolumes);
    });

    [Fact]
    public void AnEditedListBox_WinsOverAChangeMadeMeanwhile_AndTheOtherListsKeepTheirs() => WithAppStaticsRestored(window =>
    {
        SetLists("tool", "T:\\");
        ((TextBox)window.FindName("AlertExcludedDatabasesBox")).Text = "edited_database";

        Apply(window);

        Assert.Equal(new[] { "edited_database" }, App.AlertExcludedDatabases);
        Assert.Equal(new[] { "tool_login" }, App.AlertLongRunningQueryExcludedLogins);
    });

    [Fact]
    public void AnAppliedListEdit_IsNotAppliedAgainOverALaterChange() => WithAppStaticsRestored(window =>
    {
        ((TextBox)window.FindName("AlertLrqExcludedLoginsBox")).Text = "edited_login";
        ((TextBox)window.FindName("AlertExcludedVolumesBox")).Text = "E:\\";
        Apply(window);
        window.SettingsWritten();
        Assert.Equal(new[] { "edited_login" }, App.AlertLongRunningQueryExcludedLogins);

        SetLists("tool", "T:\\");
        Apply(window);

        Assert.Equal(new[] { "tool_login" }, App.AlertLongRunningQueryExcludedLogins);
        Assert.Equal(new[] { "T:\\" }, App.AlertExcludedVolumes);
    });

    [Fact]
    public void ARefusedNumberBox_IsNamed_AndKeepsTheStoredValue()
    {
        StaTestThread.Run(() =>
        {
            var before = typeof(App)
                .GetProperties(BindingFlags.Static | BindingFlags.Public | BindingFlags.DeclaredOnly)
                .Where(p => p.GetSetMethod() is not null)
                .ToDictionary(p => p, p => p.GetValue(null));
            try
            {
                var window = NewWindow();
                TextBox Box(string name) => (TextBox)window.FindName(name);
                foreach (var box in NumberBoxes)
                {
                    Box(box.Box).Text = box.Good;
                }

                var clean = new SettingsValidationErrors();
                window.ApplyAlertSettings(new JsonObject(), clean);
                Assert.Empty(clean.Messages);

                var wrong = new List<string>();
                foreach (var box in NumberBoxes)
                {
                    var setting = typeof(App).GetProperty(box.Setting)!;
                    Box(box.Box).Text = box.Bad;
                    var errors = new SettingsValidationErrors();
                    window.ApplyAlertSettings(new JsonObject(), errors);
                    var kept = Convert.ToString(setting.GetValue(null), System.Globalization.CultureInfo.InvariantCulture);
                    if (errors.Count != 1 || !errors.Messages.Single().Contains(box.Label, StringComparison.Ordinal)
                        || !ReferenceEquals(errors.Sources.Single(), Box(box.Box)) || kept != box.Good)
                    {
                        wrong.Add($"{box.Box}={box.Bad}: kept {kept}; {string.Join(" / ", errors.Messages)}");
                    }

                    Box(box.Box).Text = box.Good;
                }

                Assert.Empty(wrong);
            }
            finally
            {
                foreach (var (setting, value) in before)
                {
                    setting.SetValue(null, value);
                }
            }
        });
    }

    [Fact]
    public void AValueOnATabThatIsNotShowing_IsStillSaved()
    {
        StaTestThread.Run(() =>
        {
            var window = NewWindow();
            window.SettingsTabs.SelectedItem = window.CollectionTab;
            Assert.Same(window.DeliveryTab, SettingsWindow.TabOf(window.AlertCooldownBox));

            window.AlertCooldownBox.Text = "7";
            var root = new JsonObject();
            var errors = new SettingsValidationErrors();
            window.ApplyAlertSettings(root, errors);

            Assert.Equal(0, errors.Count);
            Assert.Equal(7, root["alert_cooldown_minutes"]!.GetValue<int>());
        });
    }

    /// <summary>#5736: the Settings save is the only writer of the marker that makes a saved off readable. Unchecking the alert and
    /// applying must put the switch AND the marker in the saved root, and that root must load with the alert still off. Without
    /// the marker, the loader ignores the switch and Lite could never turn the alert off.</summary>
    [Fact]
    public void UncheckingTheClientTimeoutsAlert_SavesTheSwitchBesideItsMarker_AndTheFileLoadsOff()
    {
        StaTestThread.Run(() =>
        {
            var before = App.AlertClientTimeoutsEnabled;
            var dir = Path.Combine(Path.GetTempPath(), $"lite-ct-save-{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            try
            {
                var window = NewWindow();
                window.AlertClientTimeoutsCheckBox.IsChecked = false;
                var root = new JsonObject();
                var errors = new SettingsValidationErrors();
                window.ApplyAlertSettings(root, errors);

                Assert.Equal(0, errors.Count);
                Assert.False(root["alert_client_timeouts_enabled"]!.GetValue<bool>());
                Assert.True(root["alert_client_timeouts_on_by_default_applied"]!.GetValue<bool>());

                File.WriteAllText(Path.Combine(dir, "settings.json"), root.ToJsonString());
                App.AlertClientTimeoutsEnabled = true;
                App.LoadAlertSettings(dir, key => "stored:" + key, (key, url) => Assert.Fail($"LoadAlertSettings wrote credential '{key}'."));
                Assert.False(App.AlertClientTimeoutsEnabled);
            }
            finally
            {
                App.AlertClientTimeoutsEnabled = before;
                Directory.Delete(dir, true);
            }
        });
    }

    /// <summary>#8881: the TempDB Log Space switch and bar in the window reach the saved root, the process-wide statics and the engine's settings,
    /// and the saved file loads back the same. Before the window carried them, the alert could only be changed by editing settings.json.</summary>
    [Fact]
    public void TheTempDbLogSpaceSwitchAndBar_InTheWindow_ReachTheSavedFile_AndTheEngineSettings()
    {
        StaTestThread.Run(() =>
        {
            var (enabledBefore, percentBefore) = (App.AlertTempDbLogSpaceEnabled, App.AlertTempDbLogSpaceThresholdPercent);
            var dir = Path.Combine(Path.GetTempPath(), $"lite-tdl-save-{Guid.NewGuid():N}");
            Directory.CreateDirectory(dir);
            try
            {
                var window = NewWindow();
                window.AlertTempDbLogSpaceCheckBox.IsChecked = false;
                window.AlertTempDbLogSpaceThresholdBox.Text = "65";
                var root = new JsonObject();
                var errors = new SettingsValidationErrors();
                window.ApplyAlertSettings(root, errors);

                Assert.Equal(0, errors.Count);
                Assert.False(root["alert_tempdb_log_space_enabled"]!.GetValue<bool>());
                Assert.Equal(65, root["alert_tempdb_log_space_threshold_percent"]!.GetValue<int>());
                var engine = new PerformanceMonitorLite.Services.AppAlertEngineSettings();
                Assert.False(engine.TempDbLogSpaceEnabled);
                Assert.Equal(65, engine.TempDbLogSpaceThresholdPercent);

                File.WriteAllText(Path.Combine(dir, "settings.json"), root.ToJsonString());
                App.AlertTempDbLogSpaceEnabled = true;
                App.AlertTempDbLogSpaceThresholdPercent = 80;
                App.LoadAlertSettings(dir, key => "stored:" + key, (key, url) => Assert.Fail($"LoadAlertSettings wrote credential '{key}'."));
                Assert.False(App.AlertTempDbLogSpaceEnabled);
                Assert.Equal(65, App.AlertTempDbLogSpaceThresholdPercent);
            }
            finally
            {
                App.AlertTempDbLogSpaceEnabled = enabledBefore;
                App.AlertTempDbLogSpaceThresholdPercent = percentBefore;
                Directory.Delete(dir, true);
            }
        });
    }

    /// <summary>#5881: the cooldown saved is the one in the box, not whatever the process-wide static holds at the
    /// root write. A second thread rewrites the static the whole time the window applies; the root must still carry the
    /// typed value on every pass.</summary>
    [Fact]
    public void TheSavedCooldown_IsTheBoxValue_WhileAnotherThreadRewritesTheStatic()
    {
        StaTestThread.Run(() =>
        {
            var window = NewWindow();
            window.AlertCooldownBox.Text = "7";
            using var stop = new System.Threading.ManualResetEventSlim();
            var hammer = new System.Threading.Thread(() =>
            {
                while (!stop.IsSet)
                    App.AlertCooldownMinutes = 9;
            });
            hammer.Start();
            try
            {
                for (var i = 0; i < 300; i++)
                {
                    var root = new JsonObject();
                    var errors = new SettingsValidationErrors();
                    window.ApplyAlertSettings(root, errors);
                    Assert.Equal(0, errors.Count);
                    Assert.Equal(7, root["alert_cooldown_minutes"]!.GetValue<int>());
                }
            }
            finally
            {
                stop.Set();
                hammer.Join();
            }
        });
    }

    /// <summary>#12646: a stored severity with three decimals is still that value after the window is filled and saved.</summary>
    [Fact]
    public void ASeverityWithThreeDecimals_SurvivesFillingTheWindowAndSaving()
    {
        StaTestThread.Run(() =>
        {
            var before = App.AnalysisNotifySeverity;
            try
            {
                App.AnalysisNotifySeverity = 1.125;
                var window = NewWindow();
                var root = new JsonObject();
                var errors = new SettingsValidationErrors();
                window.ApplyAlertSettings(root, errors);

                Assert.Equal(0, errors.Count);
                Assert.Equal(1.125, App.AnalysisNotifySeverity);
                Assert.Equal(1.125, root["analysis_notify_severity"]!.GetValue<double>());
            }
            finally
            {
                App.AnalysisNotifySeverity = before;
            }
        });
    }

    /// <summary>Runs <paramref name="body"/> with known live SMTP values, no login, and puts the statics back.</summary>
    private void WithLiveSmtp(Action<SettingsWindow> body)
    {
        StaTestThread.Run(() =>
        {
            var before = typeof(App)
                .GetProperties(BindingFlags.Static | BindingFlags.Public | BindingFlags.DeclaredOnly)
                .Where(p => p.GetSetMethod() is not null && p.Name.StartsWith("Smtp", StringComparison.Ordinal))
                .ToDictionary(p => p, p => p.GetValue(null));
            try
            {
                App.SmtpEnabled = true;
                App.SmtpServer = "live.example.invalid";
                App.SmtpPort = 2525;
                App.SmtpUseSsl = true;
                App.SmtpUsername = "";
                App.SmtpFromAddress = "live@example.invalid";
                App.SmtpRecipients = "ops@example.invalid";
                var window = NewWindow();
                /* Empty, so a Save in the test never writes to Credential Manager. */
                window.SmtpPasswordBox.Password = "";
                body(window);
            }
            finally
            {
                foreach (var (setting, value) in before)
                {
                    setting.SetValue(null, value);
                }
            }
        });
    }

    private static void TypeOtherSmtpValues(SettingsWindow window)
    {
        window.SmtpServerBox.Text = "typed.example.invalid";
        window.SmtpPortBox.Text = "2626";
        window.SmtpSslCheckBox.IsChecked = false;
        window.SmtpUsernameBox.Text = "typed-user";
        window.SmtpFromBox.Text = "typed@example.invalid";
        window.SmtpRecipientsBox.Text = "typed-ops@example.invalid";
    }

    private const string LiveSmtp = "live.example.invalid|2525|True||live@example.invalid|ops@example.invalid";
    private const string TypedSmtp = "typed.example.invalid|2626|False|typed-user|typed@example.invalid|typed-ops@example.invalid";

    private static string Smtp(PerformanceMonitor.Notifications.IAlertSettings s) =>
        string.Join("|", s.SmtpServer, s.SmtpPort, s.SmtpUseSsl, s.SmtpUsername, s.SmtpFromAddress, s.SmtpRecipients);

    [Fact]
    public void ASaveDuringARunningTestEmail_KeepsTheSavedValuesLive()
    {
        WithLiveSmtp(window =>
        {
            TypeOtherSmtpValues(window);
            window.SmtpPasswordBox.Password = "typed-value";
            var held = new System.Threading.Tasks.TaskCompletionSource<string?>();
            var test = window.SendTestEmailFromBoxesAsync(_ => held.Task);
            Assert.False(test.IsCompleted);
            window.SmtpPasswordBox.Password = "";

            var root = new JsonObject();
            window.ApplySmtpSettings(root, new SettingsValidationErrors());
            held.SetResult(null);
            var frame = new System.Windows.Threading.DispatcherFrame();
            _ = test.ContinueWith(_ => frame.Continue = false, System.Threading.Tasks.TaskScheduler.Default);
            System.Windows.Threading.Dispatcher.PushFrame(frame);

            Assert.True(test.IsCompletedSuccessfully);
            Assert.True(window.TestEmailButton.IsEnabled);
            Assert.Equal("typed.example.invalid", root["smtp_server"]!.GetValue<string>());
            Assert.Equal(TypedSmtp, Smtp(new AppAlertSettings()));
        });
    }

    [Fact]
    public void AnAlertDuringARunningTestEmail_ReadsTheLiveValues_AndTheTestTheTypedOnes()
    {
        WithLiveSmtp(window =>
        {
            TypeOtherSmtpValues(window);
            window.SmtpPasswordBox.Password = "typed-value";
            var (alert, tested, typedPasswordUsed) = ("", "", false);
            _ = window.SendTestEmailFromBoxesAsync(settings =>
            {
                alert = Smtp(new AppAlertSettings());
                tested = Smtp(settings);
                typedPasswordUsed = settings.GetSmtpPassword() == "typed-value";
                window.SmtpEnabledCheckBox.IsChecked = false;
                return System.Threading.Tasks.Task.FromResult<string?>(null);
            });

            Assert.Equal(LiveSmtp, alert);
            Assert.Equal(TypedSmtp, tested);
            Assert.True(typedPasswordUsed, "the test email did not use the password in the box");
            Assert.False(window.TestEmailButton.IsEnabled, "email was switched off during the send");
        });
    }

    /// <summary>A test email and a Save ask for the password when the mail server, port, SSL setting or login changed.
    /// <paramref name="typed"/> null leaves the box as the window filled it.</summary>
    [Theory]
    [InlineData("live.example.invalid", "2525", true, "ops", null, "saved-value")]
    [InlineData("LIVE.example.invalid", "2525", true, "ops", "", "saved-value")]
    [InlineData("other.example.invalid", "2525", true, "ops", null, null)]
    [InlineData("other.example.invalid", "2525", true, "ops", "", null)]
    [InlineData("live.example.invalid", "2626", true, "ops", null, null)]
    [InlineData("live.example.invalid", "2525", false, "ops", null, null)]
    [InlineData("live.example.invalid", "2525", true, "other", null, null)]
    [InlineData("other.example.invalid", "2525", true, "ops", "typed-value", "typed-value")]
    [InlineData("other.example.invalid", "2525", true, "ops", "saved-value", "saved-value")]
    [InlineData("other.example.invalid", "2525", true, "", null, "")]
    public void TheSavedPassword_IsUsedOnlyWithTheSavedServerAndLogin(string server, string port, bool ssl, string login, string? typed, string? sentWith)
    {
        WithLiveSmtp(window =>
        {
            Assert.Null(App.SaveSmtpPassword("saved-value"));
            App.SmtpUsername = "ops";
            window = NewWindow();
            if (typed is not null)
            {
                window.SmtpPasswordBox.Clear();
                window.SmtpPasswordBox.Password = typed;
            }

            window.SmtpServerBox.Text = server;
            window.SmtpPortBox.Text = port;
            window.SmtpSslCheckBox.IsChecked = ssl;
            window.SmtpUsernameBox.Text = login;

            var sends = new List<string?>();
            _ = window.SendTestEmailFromBoxesAsync(settings =>
            {
                sends.Add(settings.GetSmtpPassword() ?? "");
                return System.Threading.Tasks.Task.FromResult<string?>(null);
            });

            Assert.Equal(sentWith is null ? [] : new string?[] { sentWith }, sends);
            Assert.Equal(sentWith is null, window.SmtpStatusText.Text.Length > 0);

            var root = new JsonObject();
            var errors = new SettingsValidationErrors();
            window.ApplySmtpSettings(root, errors);
            var live = new AppAlertSettings();
            if (sentWith is null)
            {
                Assert.Same(window.SmtpPasswordBox, Assert.Single(errors.Sources));
                Assert.Equal(("live.example.invalid", 2525, true, "ops"), (live.SmtpServer, live.SmtpPort, live.SmtpUseSsl, live.SmtpUsername));
            }
            else
            {
                Assert.Empty(errors.Messages);
                Assert.Equal((server, int.Parse(port, System.Globalization.CultureInfo.InvariantCulture), ssl, login), (live.SmtpServer, live.SmtpPort, live.SmtpUseSsl, live.SmtpUsername));
            }

            Assert.Equal(live.SmtpServer, root["smtp_server"]!.GetValue<string>());
        });
    }

    /// <summary>A password the credential store refuses leaves the saved server, login and password in use together.</summary>
    [Fact]
    public void ASaveWhosePasswordIsNotStored_KeepsTheWholeMailAccount()
    {
        WithLiveSmtp(window =>
        {
            Assert.Null(App.SaveSmtpPassword("saved-value"));
            App.SmtpUsername = "ops";
            window = NewWindow();
            window.SmtpServerBox.Text = "other.example.invalid";
            window.SmtpPasswordBox.Password = new string('x', PerformanceMonitor.Common.CredentialStore.MaxSecretLength + 1);

            var root = new JsonObject();
            window.ApplySmtpSettings(root, new SettingsValidationErrors());

            Assert.Equal("live.example.invalid", App.SmtpServer);
            Assert.Equal("live.example.invalid", root["smtp_server"]!.GetValue<string>());
            Assert.Equal("saved-value", App.GetSmtpPassword());

            window.SmtpPasswordBox.Password = "typed-value";
            window.ApplySmtpSettings(root, new SettingsValidationErrors());
            Assert.Equal("other.example.invalid", root["smtp_server"]!.GetValue<string>());
            Assert.Equal("typed-value", App.GetSmtpPassword());
        });
    }

    /// <summary>A save that does not reach the settings file puts the server, login and password back, and the typed password still counts for the next one.</summary>
    [Fact]
    public void ASaveThatIsNotWritten_PutsTheWholeMailAccountBack()
    {
        WithLiveSmtp(window =>
        {
            Assert.Null(App.SaveSmtpPassword("saved-value"));
            App.SmtpUsername = "ops";
            window = NewWindow();
            window.SmtpServerBox.Text = "other.example.invalid";
            window.SmtpUsernameBox.Text = "other";
            window.SmtpPasswordBox.Password = "typed-value";
            window.ApplySmtpSettings(new JsonObject(), new SettingsValidationErrors());
            Assert.Equal(("other.example.invalid", "other", "typed-value"), (App.SmtpServer, App.SmtpUsername, App.GetSmtpPassword()));

            window.RestoreSmtpAccount();
            Assert.Equal(("live.example.invalid", "ops", "saved-value"), (App.SmtpServer, App.SmtpUsername, App.GetSmtpPassword()));

            var errors = new SettingsValidationErrors();
            window.ApplySmtpSettings(new JsonObject(), errors);
            Assert.Empty(errors.Messages);
            Assert.Equal(("other.example.invalid", "other", "typed-value"), (App.SmtpServer, App.SmtpUsername, App.GetSmtpPassword()));
        });
    }

    /// <summary>After a save that reached the file, a later save that fails keeps that account. While email is off, a changed server asks for no password.</summary>
    [Fact]
    public void AFailedSaveAfterAWrittenOne_KeepsTheWrittenMailAccount()
    {
        WithLiveSmtp(window =>
        {
            Assert.Null(App.SaveSmtpPassword("saved-value"));
            App.SmtpUsername = "ops";
            window = NewWindow();
            window.SmtpServerBox.Text = "other.example.invalid";
            window.SmtpPasswordBox.Password = "typed-value";
            window.ApplySmtpSettings(new JsonObject(), new SettingsValidationErrors());
            window.SettingsWritten();

            window.RestoreSmtpAccount();
            Assert.Equal(("other.example.invalid", "typed-value"), (App.SmtpServer, App.GetSmtpPassword()));

            window.SmtpServerBox.Text = "third.example.invalid";
            window.SmtpEnabledCheckBox.IsChecked = false;
            var whileOff = new SettingsValidationErrors();
            window.ApplySmtpSettings(new JsonObject(), whileOff);
            Assert.Empty(whileOff.Messages);
            Assert.Equal("other.example.invalid", App.SmtpServer);
        });
    }

    [Fact]
    public void ASaveWithAWrongSmtpPort_NamesTheBox_AndKeepsTheStoredPort_ButNotWhileEmailIsOff()
    {
        WithLiveSmtp(window =>
        {
            window.SmtpServerBox.Text = "typed.example.invalid";
            window.SmtpPortBox.Text = "2525x";
            var root = new JsonObject();
            var errors = new SettingsValidationErrors();
            window.ApplySmtpSettings(root, errors);
            Assert.Same(window.SmtpPortBox, Assert.Single(errors.Sources));
            Assert.Equal(2525, root["smtp_port"]!.GetValue<int>());
            Assert.Equal("typed.example.invalid", root["smtp_server"]!.GetValue<string>());

            window.SmtpEnabledCheckBox.IsChecked = false;
            var whileOff = new SettingsValidationErrors();
            window.ApplySmtpSettings(root, whileOff);
            Assert.Empty(whileOff.Messages);
        });
    }

    [Theory]
    [InlineData("abc")]
    [InlineData("")]
    [InlineData("0")]
    [InlineData("65536")]
    public void ATestEmailWithAPortThatIsNone_IsNotSent_AndTheWindowSaysSo(string port)
    {
        WithLiveSmtp(window =>
        {
            window.SmtpPortBox.Text = port;
            var sends = 0;
            _ = window.SendTestEmailFromBoxesAsync(_ =>
            {
                sends++;
                return System.Threading.Tasks.Task.FromResult<string?>(null);
            });

            Assert.Equal(0, sends);
            Assert.NotEqual("", window.SmtpStatusText.Text);
            Assert.Equal(LiveSmtp, Smtp(new AppAlertSettings()));
        });
    }

    [Fact]
    public void SaveValidation_OpensTheFirstTabHoldingAnInvalidValue_InTabOrder()
    {
        StaTestThread.Run(() =>
        {
            var window = NewWindow();
            window.SettingsTabs.SelectedItem = window.ApplicationTab;

            window.AnalysisIntervalBox.Text = "1";
            window.AlertPerEventMaxBox.Text = "0";
            var errors = new SettingsValidationErrors();
            window.ApplyAlertSettings(new JsonObject(), errors);

            Assert.Equal(2, errors.Count);
            Assert.Same(window.DeliveryTab, window.SelectFirstTabWithError(errors));
            Assert.Same(window.DeliveryTab, window.SettingsTabs.SelectedItem);

            /* A Save collects from several writers (the MCP port is checked before the alert fields): an Access error
               found first still loses to a Delivery error found later, because Delivery sits further left. */
            window.SettingsTabs.SelectedItem = window.ApplicationTab;
            var acrossWriters = new SettingsValidationErrors();
            acrossWriters.Add("MCP port", window.McpPortTextBox);
            acrossWriters.Add("Tray notification cooldown", window.AlertCooldownBox);
            Assert.Same(window.DeliveryTab, window.SelectFirstTabWithError(acrossWriters));
        });
    }

    [Fact]
    public void SaveValidation_AnErrorOnAHiddenTabSelectsIt_AndNoErrorLeavesTheSelectionAlone()
    {
        StaTestThread.Run(() =>
        {
            var window = NewWindow();
            window.SettingsTabs.SelectedItem = window.CollectionTab;

            var clean = new SettingsValidationErrors();
            window.ApplyAlertSettings(new JsonObject(), clean);
            Assert.Equal(0, clean.Count);
            Assert.Null(window.SelectFirstTabWithError(clean));
            Assert.Same(window.CollectionTab, window.SettingsTabs.SelectedItem);

            window.AnalysisNotifyCooldownBox.Text = "1";
            var errors = new SettingsValidationErrors();
            window.ApplyAlertSettings(new JsonObject(), errors);
            Assert.Same(window.AnalysisTab, window.SelectFirstTabWithError(errors));
            Assert.Same(window.AnalysisTab, window.SettingsTabs.SelectedItem);
        });
    }

    [Fact]
    public void TheWindowReopensOnTheLastTab_AndWritesItOnlyOnAChange()
    {
        StaTestThread.Run(() =>
        {
            var writes = new List<string>();
            var first = NewWindow(writes);
            first.SettingsTabs.SelectedItem = first.AccessTab;
            first.RememberSelectedTab();
            first.RememberSelectedTab();

            Assert.Equal(new[] { "AccessTab" }, writes);
            Assert.Equal("AccessTab", App.SettingsWindowTab);
            var second = NewWindow(remembered: null);
            Assert.Same(second.AccessTab, second.SettingsTabs.SelectedItem);
        });
    }

    [Fact]
    public void ATabNameNoTabHasAnyMore_OpensTheFirstTab()
    {
        StaTestThread.Run(() =>
        {
            var window = NewWindow(remembered: "NoSuchTab");
            /* Nothing selected yet (the tab strip takes its first tab when it shows) or the first tab: never another. */
            Assert.True(window.SettingsTabs.SelectedIndex <= 0, $"opened on tab {window.SettingsTabs.SelectedIndex}");
        });
    }

    /// <summary>#13617: a list typed into a box stays an edit until the file holds it. After that a change made elsewhere stays.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void ATypedList_IsTakenAgainByTheNextSave_UntilTheFileWasWritten(bool written)
    {
        StaTestThread.Run(() =>
        {
            var before = typeof(App)
                .GetProperties(BindingFlags.Static | BindingFlags.Public | BindingFlags.DeclaredOnly)
                .Where(p => p.GetSetMethod() is not null)
                .ToDictionary(p => p, p => p.GetValue(null));
            try
            {
                var window = NewWindow();
                string[] names = ["AlertExcludedDatabasesBox", "AlertExcludedVolumesBox", "AlertLrqExcludedLoginsBox", "AlertLrqExcludedProgramNamePrefixesBox"];
                foreach (var name in names)
                {
                    ((TextBox)window.FindName(name)).Text = "typed";
                }

                window.ApplyAlertSettings(new JsonObject(), new SettingsValidationErrors());
                if (written)
                {
                    window.SettingsWritten();
                }

                App.AlertExcludedDatabases = ["elsewhere"];
                App.AlertExcludedVolumes = ["elsewhere"];
                App.AlertLongRunningQueryExcludedLogins = ["elsewhere"];
                App.AlertLongRunningQueryExcludedProgramNamePrefixes = ["elsewhere"];
                window.ApplyAlertSettings(new JsonObject(), new SettingsValidationErrors());

                string[] expected = [written ? "elsewhere" : "typed"];
                Assert.Equal(expected, App.AlertExcludedDatabases);
                Assert.Equal(expected, App.AlertExcludedVolumes);
                Assert.Equal(expected, App.AlertLongRunningQueryExcludedLogins);
                Assert.Equal(expected, App.AlertLongRunningQueryExcludedProgramNamePrefixes);
            }
            finally
            {
                foreach (var (setting, value) in before)
                {
                    setting.SetValue(null, value);
                }
            }
        });
    }

    [Fact]
    public void AnExclusionWithAComma_SurvivesASave()
    {
        StaTestThread.Run(() =>
        {
            var before = typeof(App)
                .GetProperties(BindingFlags.Static | BindingFlags.Public | BindingFlags.DeclaredOnly)
                .Where(p => p.GetSetMethod() is not null)
                .ToDictionary(p => p, p => p.GetValue(null));
            try
            {
                var window = NewWindow();
                var logins = (TextBox)window.FindName("AlertLrqExcludedLoginsBox");
                var prefixes = (TextBox)window.FindName("AlertLrqExcludedProgramNamePrefixesBox");
                logins.Text = "svc, etl";
                prefixes.Text = "ETL, Nightly\r\nLoader";
                window.ApplyAlertSettings(new JsonObject(), new SettingsValidationErrors());
                Assert.Equal(new[] { "svc, etl" }, App.AlertLongRunningQueryExcludedLogins);
                Assert.Equal(new[] { "ETL, Nightly", "Loader" }, App.AlertLongRunningQueryExcludedProgramNamePrefixes);

                var reopened = NewWindow();
                reopened.ApplyAlertSettings(new JsonObject(), new SettingsValidationErrors());
                Assert.Equal(new[] { "svc, etl" }, App.AlertLongRunningQueryExcludedLogins);
                Assert.Equal(new[] { "ETL, Nightly", "Loader" }, App.AlertLongRunningQueryExcludedProgramNamePrefixes);
            }
            finally
            {
                foreach (var (setting, value) in before)
                {
                    setting.SetValue(null, value);
                }
            }
        });
    }
}
