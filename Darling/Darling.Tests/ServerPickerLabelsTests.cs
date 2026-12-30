/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using PerformanceMonitor.Common;
using Xunit;

namespace Darling.Tests;

/// <summary>#14110: two servers with one display name get their addresses in a server picker, and every other server keeps its name.</summary>
public sealed class ServerPickerLabelsTests
{
    [Fact]
    public void ASharedName_GetsTheAddress_AndEveryLabelIsDifferent()
    {
        Assert.Equal(
            ["Prod (host-a)", "Prod (host-b)", "Test", "box", "db.example.net:one", "db.example.net:two"],
            ServerPickerLabels.Of(
            [
                ("Prod", "host-a"), ("Prod", "host-b"), ("Test", "host-c"), ("box", "box"),
                ("db.example.net", "db.example.net:one"), ("db.example.net", "db.example.net:two"),
            ]));

        /* A name that somebody typed can equal another server's name with its address. */
        Assert.Equal(
            ["Prod (host-a) (host-a)", "Prod (host-b)", "Prod (host-a) (host-c)"],
            ServerPickerLabels.Of([("Prod", "host-a"), ("Prod", "host-b"), ("Prod (host-a)", "host-c")]));
        Assert.Equal(["Prod", "prod (host-b)"], ServerPickerLabels.Of([("Prod", ""), ("prod", "host-b")]));
    }
}
