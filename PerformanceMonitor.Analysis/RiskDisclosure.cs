/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System.Collections.Generic;

namespace PerformanceMonitor.Analysis;

/// <summary>
/// One acknowledge-each-risk disclosure line: a checkbox the operator must tick in the in-app confirm dialog, a disclosure
/// bullet on the read-only surfaces (email, webhook, MCP) since nobody consents through an email. The text is fixed, reviewed
/// prose. The only variable parts are a validated database identifier and numeric monitoring figures.
/// </summary>
public sealed record RiskItem(string Text);

/// <summary>
/// The two-sided, informed-consent risk content for a destructive remediation. "Risks of changing" are fixed per-fix-type prose
/// plus a validated identifier. "Risks of not changing" are fixed framing filled with this server's collected monitoring
/// figures, and when the contention is writer/writer it says RCSI will not resolve it. Shared by every surface, and only the
/// in-app dialog enforces the checkbox gate.
/// </summary>
public sealed record RiskDisclosure(
    IReadOnlyList<RiskItem> RisksOfChanging,
    IReadOnlyList<RiskItem> RisksOfNotChanging);
