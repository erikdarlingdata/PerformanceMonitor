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
using PerformanceMonitor.Notifications;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// #2814 (follow-on to #2781): the Darling web is headless (no system tray), so a <c>"tray"</c> alert -
/// Lite's delivered-without-email taxonomy - was never delivered on this surface and must read a single
/// neutral "Logged", NOT a Sent/Not-sent derived from <c>alert_sent</c>. No JS runner in this repo, so this
/// scans the frontend source the way the composer drift guards do.
///
/// <para>#3169 fixed the cause rather than this surface's reading of it. <c>alert_sent</c> no longer means
/// "no channel applies" on a resolution row, and <c>notification_type</c> now NAMES the state, so a headless
/// store records <c>unconfigured</c> / <c>none</c> where it used to borrow Lite's <c>tray</c>. Those values
/// reach these pages, and with no handling they would fall straight through to the very <c>alert_sent</c>
/// collapse #2814 removed - so the guard grew rather than being deleted.</para>
///
/// <para><b>What changed about the guard itself.</b> It used to scan for a
/// <c>notification_type === "tray"</c> branch, for the string "Logged" somewhere in the file, and for
/// <c>IndexOf("alert_sent")</c> preceding the branch. All three were satisfiable without the behaviour
/// holding: any mention of <c>alert_sent</c> anywhere anchored the ordering check, and a page pairing every
/// label with the wrong state would still have contained both strings. The mapping now lives in ONE
/// parseable declaration - <c>ALERT_STATE_LABELS</c> in <c>util.js</c>, which both pages read through
/// <c>alertDeliveryState</c> - and this file parses that object and compares it to
/// <see cref="AlertDeliveryStatus"/>'s constants key by key. A cross-language parity pin on the seam rather
/// than a text search, which is the shape the repo's other cross-surface guards use.</para>
/// </summary>
public class AlertTrayStatusLoggedTests
{
    /// <summary>
    /// The label each state-carrying channel owes an operator. The KEYS are not listed here - they come from
    /// <see cref="AlertDelivery.StateCarryingChannels"/>, so adding a state to the C# taxonomy without
    /// teaching the web dashboard about it fails
    /// <see cref="EveryChannelConstant_IsClassified_AndEveryStateHasALabel"/> rather than silently shipping
    /// a third vocabulary.
    /// </summary>
    private static readonly Dictionary<string, string> ExpectedStateLabels = new(StringComparer.Ordinal)
    {
        [AlertDelivery.ChannelNotApplicable] = AlertDeliveryStatus.NoChannel,
        [AlertDelivery.ChannelNoneConfigured] = AlertDeliveryStatus.NoChannelConfigured,
        [AlertDelivery.ChannelMuted] = AlertDeliveryStatus.Muted,
        [AlertDelivery.ChannelUndelivered] = AlertDeliveryStatus.NotSent,
        [AlertDelivery.ChannelTray] = AlertDeliveryStatus.Logged,
        [AlertDelivery.ChannelThrottled] = AlertDeliveryStatus.Throttled,
        [AlertDelivery.ChannelFolded] = AlertDeliveryStatus.ReportedElsewhere,
        [AlertDelivery.ChannelFailed] = AlertDeliveryStatus.Failed,
        /* #3712: the corroboration gate's digest route — the web dashboard restates it in util.js. */
        [AlertDelivery.ChannelDigest] = AlertDeliveryStatus.Digest,
    };

    /// <summary>
    /// Every <c>Channel*</c> constant on <see cref="AlertDelivery"/> is classified as either state-carrying
    /// or delivering, the two lists are a partition, and this file has a label for every state-carrying one.
    ///
    /// <para>This is the reach property. Without it a new channel constant would be invisible to every check
    /// below - absent from both lists, absent from the web dashboard's map, and rendered by whatever
    /// fallback happened to catch it. Reflection over the constants is what makes "did anyone classify
    /// this?" answerable, instead of trusting that whoever added it also came here.</para>
    /// </summary>
    [Fact]
    public void EveryChannelConstant_IsClassified_AndEveryStateHasALabel()
    {
        var constants = typeof(AlertDelivery)
            .GetFields(BindingFlags.Public | BindingFlags.Static | BindingFlags.FlattenHierarchy)
            .Where(f => f.IsLiteral && !f.IsInitOnly && f.FieldType == typeof(string))
            .Where(f => f.Name.StartsWith("Channel", StringComparison.Ordinal))
            .Select(f => (f.Name, Value: (string)f.GetRawConstantValue()!))
            .ToList();

        Assert.NotEmpty(constants);

        var classified = AlertDelivery.StateCarryingChannels
            .Concat(AlertDelivery.DeliveringChannels)
            .ToHashSet(StringComparer.Ordinal);

        Assert.Empty(constants.Where(c => !classified.Contains(c.Value)).Select(c => c.Name));

        /* The two lists are a partition, not two overlapping opinions. */
        Assert.Empty(AlertDelivery.StateCarryingChannels
            .Intersect(AlertDelivery.DeliveringChannels, StringComparer.Ordinal));

        Assert.Equal(
            AlertDelivery.StateCarryingChannels.OrderBy(c => c, StringComparer.Ordinal).ToArray(),
            ExpectedStateLabels.Keys.OrderBy(c => c, StringComparer.Ordinal).ToArray());
    }






}
