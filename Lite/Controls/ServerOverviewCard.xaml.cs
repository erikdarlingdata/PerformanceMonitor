/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor Lite.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Windows.Automation.Peers;
using System.Windows.Controls;

namespace PerformanceMonitorLite.Controls;

/// <summary>
/// #8162: one server's card on the Overview, bound to a <see cref="Services.ServerSummaryItem"/>. Its name and group peer live on
/// the <see cref="OverviewCardBorder"/> inside, so this wrapper has no automation peer of its own.
/// </summary>
public partial class ServerOverviewCard : UserControl
{
    public ServerOverviewCard()
    {
        InitializeComponent();
    }

    protected override AutomationPeer? OnCreateAutomationPeer() => null;
}
