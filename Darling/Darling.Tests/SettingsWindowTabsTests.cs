/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Windows;
using System.Windows.Controls;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #5846: the Darling Viewer's Settings window, split into tabs. These build the real window (disconnected, on a
/// throwaway viewer-settings file) and check what an operator meets: every control on a tab, each tab saying its
/// scope, a Save with an invalid value opening the tab that holds it, and the window reopening on the last tab.
/// </summary>
public sealed class SettingsWindowTabsTests : IDisposable
{
    private readonly string _settingsFile =
        Path.Combine(Path.GetTempPath(), $"darling-settings-tabs-{Guid.NewGuid():N}.json");

    public void Dispose()
    {
        if (File.Exists(_settingsFile))
        {
            File.Delete(_settingsFile);
        }
    }

    private SettingsWindow NewWindow() =>
        new(new ViewerPreferences(), new ViewerAppSettingsStore(_settingsFile), dataService: null);

    [Fact]
    public void EveryNamedControlSitsOnATab_OnlyTheBannerAndTheTabStripAreWindowWide()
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
            Assert.Equal(new[] { "SaveButton", "SettingsReadOnlyBanner", "SettingsScopeText", "SettingsTabs" }, offTab);

            /* And every tab a control sits on is one the tab strip shows. */
            var tabs = window.SettingsTabs.Items.OfType<TabItem>().ToList();
            Assert.All(named.Select(x => SettingsWindow.TabOf(x.Element)).OfType<TabItem>(),
                tab => Assert.Contains(tab, tabs));
        });
    }

    [Fact]
    public void ASaveWithAWrongSmtpPort_NamesTheBox_ButNotWhileEmailIsOff()
    {
        StaTestThread.Run(() =>
        {
            var window = NewWindow();
            window.SmtpEnabledCheckBox.IsChecked = true;
            window.SmtpPortBox.Text = "25255555";
            var errors = new SettingsValidationErrors();
            window.BuildNotificationRowFromControls(errors);
            Assert.Same(window.SmtpPortBox, Assert.Single(errors.Sources));

            window.SmtpEnabledCheckBox.IsChecked = false;
            var whileOff = new SettingsValidationErrors();
            window.BuildNotificationRowFromControls(whileOff);
            Assert.Empty(whileOff.Messages);
        });
    }

    [Theory]
    [InlineData("abc")]
    [InlineData("")]
    [InlineData("0")]
    public void ATestEmailWithAPortThatIsNone_IsNotSent_AndTheWindowSaysSo(string port)
    {
        StaTestThread.Run(() =>
        {
            var window = NewWindow();
            window.SmtpEnabledCheckBox.IsChecked = true;
            window.SmtpPortBox.Text = port;
            var sends = 0;
            _ = window.SendTestEmailFromBoxesAsync(_ =>
            {
                sends++;
                return System.Threading.Tasks.Task.FromResult<string?>(null);
            });

            Assert.Equal(0, sends);
            Assert.NotEqual("", window.SmtpStatusText.Text);
        });
    }

    [Fact]
    public void TheHeaderGivesTheScope_AndTheTabsThatDifferOpenWithTheirOwn()
    {
        StaTestThread.Run(() =>
        {
            var window = NewWindow();
            Assert.False(string.IsNullOrWhiteSpace(window.SettingsScopeText.Text));
            var scopeStyle = (Style)window.FindResource("ScopeLineStyle");
            var own = window.SettingsTabs.Items.OfType<TabItem>()
                .Where(t => t.Header is "Muting & triage" or "Access" or "Viewer").ToList();
            Assert.Equal(3, own.Count);
            Assert.All(own, tab =>
            {
                var panel = Assert.IsType<StackPanel>(Assert.IsType<ScrollViewer>(tab.Content).Content);
                var first = Assert.IsType<TextBlock>(panel.Children[0]);
                Assert.Same(scopeStyle, first.Style);
                Assert.False(string.IsNullOrWhiteSpace(first.Text), $"{tab.Header}: the scope line is empty");
            });
        });
    }

    [Fact]
    public void SaveValidation_OpensTheFirstTabHoldingAnInvalidValue_InTabOrder()
    {
        StaTestThread.Run(() =>
        {
            var window = NewWindow();
            window.SettingsTabs.SelectedItem = window.ViewerTab;

            /* Save checks the analysis interval before the per-event cap, but Delivery sits left of Analysis &
               reports: the operator is taken to the leftmost tab with a problem. */
            window.AnalysisIntervalBox.Text = "1";
            window.AlertPerEventMaxBox.Text = "0";
            var errors = new SettingsValidationErrors();
            window.BuildAlertRowFromControls(errors);

            Assert.Equal(2, errors.Count);
            Assert.Same(window.DeliveryTab, window.SelectFirstTabWithError(errors));
            Assert.Same(window.DeliveryTab, window.SettingsTabs.SelectedItem);
        });
    }

    /// <summary>#12805: the two Identity Capacity bars are edited here, and a critical bar below the warning bar is refused.</summary>
    [Fact]
    public void TheIdentityBars_AreSaved_AndACriticalBelowTheWarningIsRefused()
    {
        StaTestThread.Run(() =>
        {
            var window = NewWindow();
            window.AlertIdentityCapacityWarningBox.Text = "65";
            window.AlertIdentityCapacityCriticalBox.Text = "88";
            var clean = new SettingsValidationErrors();
            var row = window.BuildAlertRowFromControls(clean);
            Assert.Equal(0, clean.Count);
            Assert.Equal(65, row.IdentityCapacityWarningPercent);
            Assert.Equal(88, row.IdentityCapacityCriticalPercent);

            window.AlertIdentityCapacityCriticalBox.Text = "60";
            var errors = new SettingsValidationErrors();
            window.BuildAlertRowFromControls(errors);
            Assert.Equal(1, errors.Count);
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
            window.BuildAlertRowFromControls(clean);
            Assert.Equal(0, clean.Count);
            Assert.Null(window.SelectFirstTabWithError(clean));
            Assert.Same(window.CollectionTab, window.SettingsTabs.SelectedItem);

            window.FleetSweepIntervalBox.Text = "0";
            var errors = new SettingsValidationErrors();
            window.BuildAlertRowFromControls(errors);
            Assert.Same(window.AnalysisReportsTab, window.SelectFirstTabWithError(errors));
            Assert.Same(window.AnalysisReportsTab, window.SettingsTabs.SelectedItem);
        });
    }

    /// <summary>#12646: Save writes what the boxes parse to, so a box filled with a rounded number overwrites the stored
    /// value even when nobody touched it. Every double setting is given three decimals by reflection, so a setting added
    /// later is covered without a change here.</summary>
    [Fact]
    public void FillingTheWindowAndBuildingTheRowBack_KeepsEveryDecimalOfEveryDoubleSetting()
    {
        StaTestThread.Run(() =>
        {
            var doubles = typeof(AlertSettingsRow)
                .GetProperties(BindingFlags.Public | BindingFlags.Instance)
                .Where(p => p.PropertyType == typeof(double) && p.CanWrite)
                .ToList();
            Assert.NotEmpty(doubles);

            var stored = AlertSettingsRow.Defaults();
            foreach (var property in doubles)
            {
                /* Just above the default stays inside the allowed range. A default of 0 means off, and the floor of
                   those settings is 1. */
                var value = (double)property.GetValue(stored)!;
                property.SetValue(stored, value == 0 ? 1.125 : value + 0.125);
            }

            var window = NewWindow();
            window.SeedAlertControlsFrom(stored);
            var errors = new SettingsValidationErrors();
            var built = window.BuildAlertRowFromControls(errors);

            Assert.Equal(0, errors.Count);
            Assert.Equal(
                doubles.Select(p => (p.Name, Value: (double)p.GetValue(stored)!)),
                doubles.Select(p => (p.Name, Value: (double)p.GetValue(built)!)));
        });
    }

    /// <summary>#12944: each number box, with a value it accepts, one it refuses, words from its error and the setting it writes.</summary>
    private static readonly (string Box, string Good, string Bad, string Label, string Setting)[] NumberBoxes =
    {
        ("ConnectionRefireMinutesBox", "7", "1441", "Re-alert while a problem lasts", "ConnectionRefireMinutes"),
        ("AgLagAlertSecondsBox", "301", "86401", "secondary is behind", "AgLagAlertSeconds"),
        ("AgRedoQueueAlertKbBox", "11", "abc", "Redo queue", "AgRedoQueueAlertKb"),
        ("AgDisconnectRefireMinutesBox", "9", "-1", "replica is still disconnected", "AgDisconnectRefireMinutes"),
        ("AlertCpuThresholdBox", "91", "101", "CPU above", "CpuThresholdPercent"),
        ("AlertBlockingThresholdBox", "4", "0", "Blocking events", "BlockingCountThreshold"),
        ("AlertBlockingWaitSecondsBox", "31", "-1", "Long blocking wait", "BlockingWaitSecondsThreshold"),
        ("AlertDeadlockThresholdBox", "3", "0", "Deadlocks", "DeadlockCountThreshold"),
        ("AlertPgDeadlockThresholdBox", "5", "0", "PostgreSQL deadlocks", "PgDeadlockCountThreshold"),
        ("AlertPgBlockingThresholdBox", "6", "0", "PostgreSQL blocking roots", "PgBlockingCountThreshold"),
        ("AlertPoisonWaitThresholdBox", "501", "0", "Poison waits", "PoisonWaitThresholdMs"),
        ("AlertLongRunningQueryThresholdBox", "41", "0", "queries over", "LongRunningQueryThresholdMinutes"),
        ("AlertLongRunningQueryMaxResultsBox", "12", "1001", "return up to", "LongRunningQueryMaxResults"),
        ("AlertTempDbSpaceThresholdBox", "81", "101", "tempdb space usage", "TempDbSpaceThresholdPercent"),
        ("AlertTempDbLogSpaceThresholdBox", "82", "0", "tempdb log used", "TempDbLogSpaceThresholdPercent"),
        ("AlertLowDiskThresholdPercentBox", "13", "101", "Volume free space under (%)", "LowDiskThresholdPercent"),
        ("AlertLowDiskThresholdGbBox", "14", "-1", "Volume free space under (GB)", "LowDiskThresholdGb"),
        ("AlertDiskCriticalPercentBox", "4", "101", "CRITICAL at (% free)", "DiskCriticalFreePercent"),
        ("AlertDiskCriticalGbBox", "5", "-1", "CRITICAL at (GB free)", "DiskCriticalFreeGb"),
        ("AlertSelfDiskWarnPercentBox", "15", "101", "store volume under (% free)", "SelfDiskFreeWarnPercent"),
        ("AlertSelfDiskWarnGbBox", "16", "-1", "store volume under (GB)", "SelfDiskFreeWarnGb"),
        ("AlertSelfStoreGrowthFloorGbBox", "17", "-1", "store grew over", "SelfStoreGrowthFloorGb"),
        ("AlertSelfStoreGrowthObjectFloorGbBox", "18", "-1", "one object over", "SelfStoreGrowthObjectFloorGb"),
        ("AlertCollectionStaleMinutesBox", "45", "4", "Collection quiet", "CollectionStaleMinutes"),
        ("AlertCollectionFailureThresholdBox", "12", "1001", "straight failures", "CollectionFailureThreshold"),
        ("AlertStoreJobCadenceWarnPercentBox", "60", "4", "background job", "StoreJobCadenceWarnPercent"),
        ("AlertRetentionHoldWarnRatioBox", "3", "101", "Retention held past", "RetentionHoldWarnRatio"),
        ("AlertRetentionHoldCriticalRatioBox", "4", "101", "Retention held critical", "RetentionHoldCriticalRatio"),
        ("BandDeadlockWarnPerHourBox", "7", "0.5", "Deadlocks warn at", "DeadlockWarnPerHour"),
        ("BandDeadlockCriticalPerHourBox", "8", "1001", "Deadlocks critical at", "DeadlockCriticalPerHour"),
        ("AlertPvsThresholdPercentBox", "42", "101", "% of database", "PvsThresholdPercent"),
        ("AlertPvsFloorGbBox", "19", "-1", "(PVS) at least", "PvsFloorGb"),
        ("AlertFileGrowthRiseMbBox", "2048", "-1", "growing over", "FileGrowthRiseMb"),
        ("AlertFileGrowthVolumePercentBox", "61", "101", "of its volume", "FileGrowthVolumePercent"),
        ("AlertFileGrowthLookbackMinutesBox", "62", "4", "growth averaged over", "FileGrowthLookbackMinutes"),
        ("AlertLongRunningJobMultiplierBox", "4", "1", "Agent jobs running over", "LongRunningJobMultiplier"),
        ("AlertLongRunningJobMaxMinutesBox", "63", "10081", "Job limit", "LongRunningJobMaxMinutes"),
        ("AlertFailedJobLookbackBox", "64", "1441", "Agent job failed", "FailedJobLookbackMinutes"),
    };

    [Fact]
    public void AnExclusionListPast256Entries_IsNamedAndStopsTheSave()
    {
        StaTestThread.Run(() =>
        {
            var window = NewWindow();
            window.SeedAlertControlsFrom(AlertSettingsRow.Defaults());
            foreach (var name in new[] { "AlertLrqExcludedProgramNamePrefixesBox", "AlertLrqExcludedLoginsBox" })
            {
                var box = (TextBox)window.FindName(name);
                foreach (var (count, refused) in new[] { (256, 0), (257, 1) })
                {
                    box.Text = string.Join("\n", Enumerable.Range(0, count).Select(i => "n" + i));
                    var errors = new SettingsValidationErrors();
                    window.BuildAlertRowFromControls(errors);
                    Assert.Equal(refused, errors.Count);
                    Assert.All(errors.Sources, source => Assert.Same(box, source));
                }

                box.Text = "";
            }
        });
    }

    [Fact]
    public void ARefusedNumberBox_IsNamedAndStopsTheSave_AndAnAcceptedOneReachesItsColumn()
    {
        StaTestThread.Run(() =>
        {
            var window = NewWindow();
            window.SeedAlertControlsFrom(AlertSettingsRow.Defaults());
            TextBox Box(string name) => (TextBox)window.FindName(name);
            foreach (var box in NumberBoxes)
            {
                Box(box.Box).Text = box.Good;
            }

            var clean = new SettingsValidationErrors();
            var built = window.BuildAlertRowFromControls(clean);
            Assert.Empty(clean.Messages);
            Assert.All(NumberBoxes, box => Assert.Equal(
                double.Parse(box.Good, CultureInfo.InvariantCulture),
                Convert.ToDouble(typeof(AlertSettingsRow).GetProperty(box.Setting)!.GetValue(built), CultureInfo.InvariantCulture)));

            var wrong = new List<string>();
            foreach (var box in NumberBoxes)
            {
                Box(box.Box).Text = box.Bad;
                var errors = new SettingsValidationErrors();
                window.BuildAlertRowFromControls(errors);
                if (errors.Count != 1 || !errors.Messages.Single().Contains(box.Label, StringComparison.Ordinal)
                    || !ReferenceEquals(errors.Sources.Single(), Box(box.Box)))
                {
                    wrong.Add($"{box.Box}={box.Bad}: {string.Join(" / ", errors.Messages)}");
                }

                Box(box.Box).Text = box.Good;
            }

            Assert.Empty(wrong);
        });
    }

    [Fact]
    public void TheWindowReopensOnTheLastTab_KeptInTheViewersOwnSettings()
    {
        StaTestThread.Run(() =>
        {
            var first = NewWindow();
            first.SettingsTabs.SelectedItem = first.AccessTab;
            first.RememberSelectedTab();

            Assert.Equal("AccessTab", new ViewerAppSettingsStore(_settingsFile).Load().SettingsWindowTab);
            var second = NewWindow();
            Assert.Same(second.AccessTab, second.SettingsTabs.SelectedItem);
        });
    }

    [Fact]
    public void ATabNameNoTabHasAnyMore_OpensTheFirstTab()
    {
        var store = new ViewerAppSettingsStore(_settingsFile);
        var settings = store.Load();
        settings.SettingsWindowTab = "NoSuchTab";
        Assert.True(store.Save(settings));

        StaTestThread.Run(() =>
        {
            var window = NewWindow();
            /* Nothing selected yet (the tab strip takes its first tab when it shows) or the first tab: never another. */
            Assert.True(window.SettingsTabs.SelectedIndex <= 0, $"opened on tab {window.SettingsTabs.SelectedIndex}");
        });
    }

    [Fact]
    public void AnExclusionWithAComma_SurvivesASave_AndATypedLineIsOneEntry()
    {
        StaTestThread.Run(() =>
        {
            var window = NewWindow();
            var stored = AlertSettingsRow.Defaults();
            stored.LongRunningQueryExcludedProgramNamePrefixes = new List<string> { "ETL, Nightly", "Loader" };
            stored.LongRunningQueryExcludedLogins = new List<string> { "svc, etl" };
            window.SeedAlertControlsFrom(stored);

            var saved = window.BuildAlertRowFromControls(new SettingsValidationErrors());
            Assert.Equal(new[] { "ETL, Nightly", "Loader" }, saved.LongRunningQueryExcludedProgramNamePrefixes);
            Assert.Equal(new[] { "svc, etl" }, saved.LongRunningQueryExcludedLogins);

            ((TextBox)window.FindName("AlertLrqExcludedLoginsBox")).Text = "a, b\r\nc";
            saved = window.BuildAlertRowFromControls(new SettingsValidationErrors());
            Assert.Equal(new[] { "a, b", "c" }, saved.LongRunningQueryExcludedLogins);
        });
    }
}
