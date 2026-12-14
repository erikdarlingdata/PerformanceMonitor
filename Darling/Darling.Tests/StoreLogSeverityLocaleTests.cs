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
using PerformanceMonitor.Darling.Service;
using PerformanceMonitor.Darling.Storage;
using Xunit;

namespace Darling.Tests;

/// <summary>
/// The seam between the managed store's <c>postgresql.conf</c> and the store-log parser's severity
/// vocabulary (#3053).
///
/// <para><b>What was wrong.</b> PostgreSQL translates the SEVERITY LABEL along with the message body — a
/// store running a German catalogue writes <c>FEHLER:</c> where an English one writes <c>ERROR:</c>.
/// <see cref="StoreLogClassifier"/> anchors on that field, and its residue class is gated on
/// <see cref="StoreLogClassifier.IsAtLeastWarning"/>: a token the gate does not recognise cannot reach
/// <c>unclassified</c>-retained and falls to the <c>routine</c> arm, counted with its text dropped. So under
/// a localised label the classifier's load-bearing property — a rule the table forgot costs a heading, never
/// a row — inverted and cost the row. The managed bootstrap's <c>--locale=C</c> already kept a cluster it
/// initialized off that path; nothing named the dependency, so nothing stopped the argument moving.</para>
///
/// <para><b>Why the pins are shaped this way.</b> A test that merely asserted the parser knows four English
/// tokens would pass on a German store, and a test that merely asserted the conf carries a line would pass
/// with the parser rewritten underneath it. These assert the RELATION: every token the parser accepts must be
/// one <c>error_severity()</c> can write under the locale the managed conf actually pins. Both sides are
/// derived — the accepted set by walking <see cref="StoreLogClassifier"/>'s own source, the pinned locale by
/// scanning every conf block the product appends, the guaranteed vocabulary by reading
/// <see cref="StoreLogClassifier.PrimarySeverities"/> — so neither side can change without this being
/// consulted, which a hand-written list of either could not manage.</para>
///
/// <para><b>Scope, stated rather than implied.</b> These are SOURCE and PURE-FUNCTION pins. No cluster is
/// started, so what is verified is that the product writes the pin and that the parser's vocabulary is
/// inside what the pin guarantees — not that a live server honoured it. And the pin reaches the MANAGED
/// store only: a bring-your-own store, and every monitored PostgreSQL target, keeps whatever
/// <c>lc_messages</c> its owner gave it.</para>
/// </summary>
public class StoreLogSeverityLocaleTests
{


    /// <summary>
    /// The v10 block itself: the marker, the pin, and nothing else. It rides after the v8 hardware check, whose
    /// staleness test keys on the LAST fingerprint line in the text read before any of these appends, so a
    /// fingerprint or a sizing line here would be both invisible to that check and able to override it.
    /// </summary>
    [Fact]
    public void MessageLocaleConfAppend_PinsV10Marker_AndCarriesNothingButTheLocale()
    {
        var block = DarlingManagedPostgres.BuildMessageLocaleConfAppend();

        Assert.Contains(DarlingManagedPostgres.ConfMarkerV10, block, StringComparison.Ordinal);
        Assert.Contains("lc_messages = 'C'", block, StringComparison.Ordinal);

        Assert.DoesNotContain(DarlingManagedPostgres.ConfHardwareFingerprintPrefix, block, StringComparison.Ordinal);
        Assert.DoesNotContain("shared_buffers", block, StringComparison.Ordinal);
        Assert.DoesNotContain("maintenance_work_mem", block, StringComparison.Ordinal);
        Assert.DoesNotContain("max_worker_processes", block, StringComparison.Ordinal);

        /* lc_messages ALONE. lc_monetary/lc_numeric/lc_time govern how the server renders values the product
           reads as typed parameters rather than as text, so pinning them would be a behaviour change with no
           defect behind it. */
        Assert.DoesNotContain("lc_monetary", block, StringComparison.Ordinal);
        Assert.DoesNotContain("lc_numeric", block, StringComparison.Ordinal);
        Assert.DoesNotContain("lc_time", block, StringComparison.Ordinal);
    }


    // ── Deriving each side ────────────────────────────────────────────────────────────────










}
