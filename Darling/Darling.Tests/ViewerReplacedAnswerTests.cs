/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Threading;
using PerformanceMonitor.Common;
using PerformanceMonitor.Darling.Storage;
using PerformanceMonitor.Darling.Viewer;
using Xunit;

namespace Darling.Tests;

/// <summary>#13634: a read that ends after a newer one, or after a change that started later, draws nothing and says nothing.</summary>
[Collection("application-theme")]
public sealed class ViewerReplacedAnswerTests
{
    private static void WithTheme(Func<ViewerDataService, Task> body) => StaTestThread.Run(async () =>
    {
        var app = Application.Current ?? new Application { ShutdownMode = ShutdownMode.OnExplicitShutdown };
        var theme = new ResourceDictionary { Source = new Uri("pack://application:,,,/PerformanceMonitor.Darling.Viewer;component/Themes/DarkTheme.xaml") };
        app.Resources.MergedDictionaries.Add(theme);
        try
        {
            await using var data = new ViewerDataService("Host=127.0.0.1;Port=1;Username=u;Database=d");
            await body(data);
        }
        finally
        {
            app.Resources.MergedDictionaries.Remove(theme);
        }
    });

    private static async Task Idle() => await Dispatcher.Yield(DispatcherPriority.ApplicationIdle);

    private static Func<Task<T>> Held<T>(List<TaskCompletionSource<T>> reads) => () =>
    {
        reads.Add(new());
        return reads[^1].Task;
    };

    private static AgentChangesRead Changes(int count) =>
        new(true, Enumerable.Range(1, count).Select(n => new AgentChangeRow(n, DateTime.UtcNow, null, 7, "agent:a", "why",
            "{\"kind\":\"mute\",\"tool\":\"t\"}", AgentChangeResult.Done, null, null, null, null)).ToList(), []);

    private static IReadOnlyList<ProposalViewRow> Proposals(int count) =>
        ProposalViewRow.ReadList("{\"proposals\":[" + string.Join(",", Enumerable.Range(1, count).Select(n =>
            "{\"proposal_id\":\"" + new Guid(n, 0, 0, new byte[8]) + "\",\"tool\":\"kill_session\",\"state\":\"pending\"}")) + "]}");

    /// <summary>#14157: the three lists tell two servers with one name apart by the address. A removed server keeps its own text.</summary>
    [Fact]
    public void AgentChanges_ASharedServerName_CarriesTheAddress() => WithTheme(async data =>
    {
        data.SharedNames = SharedServerNames.Of([(1, "Sales Reporting", "sql-a.example.com"), (2, "Sales Reporting", "sql-b.example.com"), (3, "Billing", "sql-c.example.com")]);
        (int Id, string? Name)[] servers = [(1, "Sales Reporting"), (2, "Sales Reporting"), (3, "Billing"), (9, null)];
        var changes = servers.Select(s => new AgentChangeRow(s.Id, DateTime.UtcNow, null, s.Id, "agent:a", "why",
            "{\"kind\":\"mute\",\"tool\":\"t\"}", AgentChangeResult.Done, null, null, null, null) { ServerName = s.Name }).ToList();
        var refusals = servers.Select(s => new AgentRefusalRow(s.Id, DateTime.UtcNow, null, s.Id, "agent:a", "code", "tool", s.Name)).ToList();
        var proposals = ProposalViewRow.ReadList("{\"proposals\":[" + string.Join(",", servers.Take(3).Select(s =>
            "{\"proposal_id\":\"" + new Guid(s.Id, 0, 0, new byte[8]) + "\",\"tool\":\"kill_session\",\"state\":\"pending\",\"server_id\":" + s.Id + ",\"server_name\":\"" + s.Name + "\"}")) + "]}");
        var tab = new AgentChangesTab
        {
            ReadChanges = () => Task.FromResult(new AgentChangesRead(true, changes, refusals)),
            ReadProposals = () => Task.FromResult<IReadOnlyList<ProposalViewRow>?>(proposals),
        };
        tab.Initialize(data, readOnly: false, "alice");
        await tab.LoadAsync();

        string[] expected = ["Sales Reporting (sql-a.example.com)", "Sales Reporting (sql-b.example.com)", "Billing"];
        Assert.Equal([.. expected, "Server 9 (removed)"], tab.ChangesGrid.Items.Cast<AgentChangeViewRow>().Select(r => r.Server));
        Assert.Equal([.. expected, "Server 9 (removed)"], tab.RefusalsGrid.Items.Cast<AgentRefusalViewRow>().Select(r => r.Server));
        Assert.Equal(expected, tab.ProposalsGrid.Items.Cast<ProposalViewRow>().Select(r => r.Server));
    });

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void AgentChanges_AnOlderReadOrItsFailure_LeavesTheNewerLists(bool olderFails) => WithTheme(async data =>
    {
        var changes = new List<TaskCompletionSource<AgentChangesRead>>();
        var proposals = new List<TaskCompletionSource<IReadOnlyList<ProposalViewRow>?>>();
        var said = 0;
        var tab = new AgentChangesTab { ReadChanges = Held(changes), ReadProposals = Held(proposals) };
        tab.Initialize(data, readOnly: false, "alice");
        tab.Status += _ => said++;

        void EndOlder<T>(TaskCompletionSource<T> read, T answer)
        {
            if (olderFails)
            {
                read.SetException(new InvalidOperationException("held read"));
            }
            else
            {
                read.SetResult(answer);
            }
        }

        var olderProposals = tab.LoadProposalsAsync();
        var older = tab.LoadAsync();
        var newer = tab.LoadAsync();
        changes[1].SetResult(Changes(2));
        await Idle();
        proposals[1].SetResult(Proposals(2));
        await newer;

        EndOlder(changes[0], Changes(1));
        await Idle();
        /* A load that reads the proposals again here gets the current list, so only the held reads are older. */
        foreach (var later in proposals.Skip(2))
        {
            later.SetResult(Proposals(2));
        }

        await older;
        EndOlder(proposals[0], Proposals(1));
        await olderProposals;

        Assert.Equal((2, 2, 0), (tab.ChangesGrid.Items.Count, tab.ProposalsGrid.Items.Count, said));
    });

    /// <summary>The opening read of the key ends while the key is made, or after the key was read again.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void ASigningKeyMadeWhileTheOpeningReadRuns_IsShownAsSaved(bool endsDuringTheWrite) => WithTheme(async data =>
    {
        var reads = new List<TaskCompletionSource<ViewerSigningKeyState?>>();
        var hold = Held(reads);
        var made = new TaskCompletionSource<string?>();
        var dialog = new NotificationRouteEditDialog(null, new NotificationRouteRow { RouteId = 7, MetricMatch = "High CPU" }, data)
        {
            MakeSigningKey = _ => made.Task,
            ReadSigningState = _ => hold(),
        };
        StaTestThread.ShowOffScreen(dialog);
        await Idle();

        typeof(NotificationRouteEditDialog).GetMethod("SigningKeyButton_Click", BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(dialog, [dialog, new RoutedEventArgs()]);
        if (endsDuringTheWrite)
        {
            reads[0].SetResult(null);
            await Idle();
        }

        var canMakeAnother = dialog.SigningKeyButton.IsEnabled;
        made.SetResult("new-key");
        await Idle();
        reads[1].SetResult(new ViewerSigningKeyState("sealed", "", null, "", ""));
        await Idle();
        if (!endsDuringTheWrite)
        {
            reads[0].SetResult(null);
            await Idle();
        }

        var saved = dialog.SigningKeyRemoveButton.IsEnabled;
        dialog.Close();
        Assert.Equal((false, true), (canMakeAnother, saved));
    });

    /// <summary>While a second key is made, the first one cannot be removed: the two could finish in either order.</summary>
    [Fact]
    public void AKeyCannotBeRemoved_WhileANewOneIsMade() => WithTheme(async data =>
    {
        var made = new TaskCompletionSource<string?>();
        var dialog = new NotificationRouteEditDialog(null, new NotificationRouteRow { RouteId = 7, MetricMatch = "High CPU" }, data)
        {
            MakeSigningKey = _ => made.Task,
            ReadSigningState = _ => Task.FromResult<ViewerSigningKeyState?>(new ViewerSigningKeyState("sealed", "", null, "", "")),
            ConfirmRotation = () => true,
        };
        StaTestThread.ShowOffScreen(dialog);
        await Idle();
        var before = dialog.SigningKeyRemoveButton.IsEnabled;

        typeof(NotificationRouteEditDialog).GetMethod("SigningKeyButton_Click", BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(dialog, [dialog, new RoutedEventArgs()]);
        var during = dialog.SigningKeyRemoveButton.IsEnabled;
        made.SetResult("new-key");
        await Idle();
        var after = dialog.SigningKeyRemoveButton.IsEnabled;
        dialog.Close();
        Assert.Equal((true, false, true), (before, during, after));
    });
}
