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
/// The Overview server card's outer border. A plain <see cref="Border"/> has no automation peer, so the card's
/// <c>AutomationProperties.Name</c> is never exposed to a screen reader or UI test. This border adds a named-group peer and
/// nothing else.
/// </summary>
public class OverviewCardBorder : Border
{
    protected override AutomationPeer OnCreateAutomationPeer() => new OverviewCardAutomationPeer(this);

    private sealed class OverviewCardAutomationPeer : FrameworkElementAutomationPeer
    {
        public OverviewCardAutomationPeer(OverviewCardBorder owner) : base(owner)
        {
        }

        protected override AutomationControlType GetAutomationControlTypeCore() => AutomationControlType.Group;

        protected override string GetClassNameCore() => nameof(OverviewCardBorder);
    }
}
