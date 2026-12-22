/*
 * Copyright (c) 2026 Erik Darling, Darling Data LLC
 *
 * This file is part of the SQL Server Performance Monitor.
 *
 * Licensed under the MIT License. See LICENSE file in the project root for full license information.
 */

using System;

namespace PerformanceMonitor.Darling.Viewer;

/// <summary>
/// Which seat this viewer is connected with, as one status-bar field (#2479).
///
/// <para>The viewer learns its seat once at connect (<c>has_table_privilege</c>), and shows it so an operator does not
/// find out when a write is refused. A local seat takes <c>postgres.connectAs</c> (default <c>admin</c>, read-write), a
/// seat over the LAN takes <c>postgres.network.role</c> (default <c>viewer</c>, read-only), so read-only is the expected
/// state for a remote desktop.</para>
///
/// <para>Unreachable is its own state, not a read-only verdict. <c>DetectReadOnlyAsync</c> fails safe to read-only for
/// an unexpected response but raises <see cref="ViewerStoreUnreachableException"/> when the store cannot be reached
/// (#2117), and a "read-only" line for a down service would send an operator to fix a role that is fine.</para>
/// </summary>
internal enum ViewerSeatState
{
    /// <summary>Not probed yet. The field's initial value, and where a schema-skew refusal leaves it —
    /// the store answered, but the seat question was never asked, so nothing is claimed about it.</summary>
    Unknown,

    /// <summary>The store could not be reached, so there is no seat to report. Never collapsed into
    /// <see cref="ReadOnly"/>: see the type remarks.</summary>
    Unreachable,

    /// <summary>The probe said this connection cannot write the operator-config tables — either the
    /// restricted role, or a response that could not be read as a yes (the V8 fail-safe).</summary>
    ReadOnly,

    /// <summary>The probe said this connection can write the operator-config tables.</summary>
    ReadWrite,
}

/// <summary>The status-bar text and tooltip for a <see cref="ViewerSeatState"/>. Pure, so the wording is
/// pinned by tests rather than by reading a XAML file.</summary>
internal static class ViewerSeatIndicator
{
    /// <summary>
    /// The status-bar field. Prefixed "Seat:" to match the other four fields ("Collectors:", "Database:",
    /// "Collection:", "Servers:"), which is what makes it findable without a legend.
    /// </summary>
    public static string Text(ViewerSeatState state) => state switch
    {
        ViewerSeatState.ReadOnly => "Access: read-only",
        ViewerSeatState.ReadWrite => "Access: read-write",
        ViewerSeatState.Unreachable => "Access: not connected",
        _ => "Access: --",
    };

    /// <summary>
    /// The tooltip. <paramref name="storeIsOnThisMachine"/> orders the two defaults by which is likelier to have decided this
    /// seat and never claims which did, since a non-loopback host does not prove a remote seat. The wording says the role
    /// arrived in the connection string and names both defaults.
    /// </summary>
    public static string ToolTip(ViewerSeatState state, bool storeIsOnThisMachine) => state switch
    {
        ViewerSeatState.ReadOnly => ReadOnlyToolTip(storeIsOnThisMachine),
        ViewerSeatState.ReadWrite => ReadWriteToolTip,
        ViewerSeatState.Unreachable => UnreachableToolTip,
        _ => UnknownToolTip,
    };

    internal const string LocalDefaultSentence =
        "A viewer on the service host, on the bundled store, connects as postgres.connectAs. It defaults to \"admin\", which is read-write.";

    internal const string NetworkDefaultSentence =
        "A viewer reached over the LAN connects as postgres.network.role, which defaults to \"viewer\", read-only.";

    /* Said in full on the read-only tooltip because it is the actual #2400 question. The refusals say it
       per-dialog already; a reader who has not tripped one yet has no way to know a "write" here is a row
       in the MONITORING store rather than something aimed at their SQL Server. */
    internal const string NothingIsWrittenSentence =
        "Nothing is ever written to a monitored SQL Server. The actions a read-only viewer cannot take "
        + "(Refresh on Current Active Queries, Get Actual Plan, Purge Now, Generate now, dismissing an "
        + "alert, editing mute rules, adding a server) work by enqueueing a request for the service in the "
        + "MONITORING store, and that row is the write a read-only viewer cannot make.";

    private static string ReadOnlyToolTip(bool storeIsOnThisMachine)
    {
        /* Order by likelihood, claim neither. The likelier default goes first so the sentence that
           explains THIS seat is the one the reader hits first. */
        var defaults = storeIsOnThisMachine
            ? LocalDefaultSentence + " " + NetworkDefaultSentence
            : NetworkDefaultSentence + " " + LocalDefaultSentence;

        var where = storeIsOnThisMachine
            ? "The store is on this machine."
            : "The store is not on this machine, so the role came from the connection string the service handed out.";

        return "This viewer is connected with a read-only role, so write affordances are hidden or disabled."
            + Environment.NewLine + Environment.NewLine
            + where + " " + defaults
            + " The two defaults are deliberately opposite: the local viewer is the operator's, the remote "
            + "viewer is a laptop, so a remote viewer being read-only is the expected default, not a fault."
            + Environment.NewLine + Environment.NewLine
            + NothingIsWrittenSentence
            + Environment.NewLine + Environment.NewLine
            + "To change it: " + ViewerReadOnlyException.HowToConnectAsAdmin;
    }

    /* static readonly rather than const so the paragraph breaks come from Environment.NewLine, exactly as
       the read-only tooltip's do. A const cannot call it, and two tooltips breaking lines two different
       ways is the kind of drift nobody notices until a test pins one of them. */
    internal static readonly string ReadWriteToolTip =
        "This viewer is connected with a read-write role, so it can enqueue requests for the service "
        + "(Refresh on Current Active Queries, Get Actual Plan, Purge Now, adding a server, editing mute "
        + "rules) by writing to the MONITORING store."
        + Environment.NewLine + Environment.NewLine
        + "Nothing is ever written to a monitored SQL Server. The service reads those under the same "
        + "least-privilege login the collectors use."
        + Environment.NewLine + Environment.NewLine
        + LocalDefaultSentence + " " + NetworkDefaultSentence;

    /* Deliberately says nothing about the seat. The probe never ran, so there is no verdict to report,
       and the full-window message already carries the diagnosis and the connection details. */
    internal const string UnreachableToolTip =
        "The Darling store could not be reached, so this viewer has not probed what access it has. This is "
        + "NOT read-only access: it is no connection at all. See the message on the main panel for the "
        + "store address it tried and why it failed.";

    internal const string UnknownToolTip =
        "This viewer has not probed what access it has yet.";
}
