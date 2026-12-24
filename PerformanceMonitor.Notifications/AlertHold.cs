// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

namespace PerformanceMonitor.Notifications;

/// <summary>
/// An evaluator's decision to hold a fire back from paging (#7086): recorded as a digest row
/// (<see cref="AlertDelivery.RoutedToDigest"/>), with nothing sent or toasted. A muted fire wins over a held one.
/// A held fire stamps no page cooldown and records no escalation tier, so a real page for the same key can follow
/// at once. Standing-fire reads leave digest rows out.
/// </summary>
/// <param name="Reason">One sentence on why it was held, stored as the routing reason and shown as the web
/// status tooltip.</param>
public sealed record AlertHold(string Reason)
{
    /// <summary>The routing record a held fire's history row carries: route <c>digest</c> and the hold's reason.</summary>
    public AlertRoutingDto ToRouting() => new(FindingRouting.DigestText, Reason);
}
