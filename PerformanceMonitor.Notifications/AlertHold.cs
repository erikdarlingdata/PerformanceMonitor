// Copyright (c) 2026 Erik Darling, Darling Data LLC
//
// Licensed under the MIT License. See LICENSE file in the project root for full license information.

namespace PerformanceMonitor.Notifications;

/// <summary>
/// An evaluator's decision to hold one fire back from paging (#7086): the fire is recorded as a digest row
/// (<see cref="AlertDelivery.RoutedToDigest"/>) and nothing is sent, opened for a webhook or toasted. Carried on
/// <c>AlertOutcome.Hold</c>. The history row carries <see cref="AlertContext.Routing"/> <c>("digest", Reason)</c>.
/// A muted fire wins over a held one. The family stamps no page cooldown and records no escalation tier for a
/// held fire, so a real page for the same key right after goes out at once. The standing-fire reads leave
/// digest rows out.
/// </summary>
/// <param name="Reason">One sentence saying why the fire was held, stored as the routing reason and shown as the
/// status tooltip on the web.</param>
public sealed record AlertHold(string Reason)
{
    /// <summary>The routing record a held fire's history row carries: route <c>digest</c> and the hold's reason.</summary>
    public AlertRoutingDto ToRouting() => new(FindingRouting.DigestText, Reason);
}
