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


    /// <summary>Every <c>ConfMarkerV*</c> constant the class declares, by name and value.</summary>
    private static (string Name, string Value)[] DeclaredConfMarkers() =>
        typeof(DarlingManagedPostgres)
            .GetFields(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static)
            .Where(f => f.IsLiteral
                        && f.FieldType == typeof(string)
                        && f.Name.StartsWith("ConfMarker", StringComparison.Ordinal))
            .Select(f => (f.Name, Value: (string)f.GetRawConstantValue()!))
            .OrderBy(m => m.Name, StringComparer.Ordinal)
            .ToArray();

    /// <summary>
    /// Every conf block the product can append, with the factory that produced it — discovered by reflection
    /// over the <c>Build*ConfAppend</c> methods rather than listed, so a setting pinned from a future block is
    /// still found and a block that stops existing is not silently skipped. The arguments are placeholders:
    /// these factories are pure, and nothing read out of the text here depends on a size or a port.
    /// </summary>
    private static (string Name, string Block)[] ConfFactoryBlocks()
    {
        var factories = typeof(DarlingManagedPostgres)
            .GetMethods(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static)
            .Where(m => m.Name.StartsWith("Build", StringComparison.Ordinal)
                        && m.Name.EndsWith("ConfAppend", StringComparison.Ordinal)
                        && m.ReturnType == typeof(string))
            .OrderBy(m => m.Name, StringComparer.Ordinal)
            .ToArray();

        var blocks = new List<(string Name, string Block)>(factories.Length);

        foreach (var factory in factories)
        {
            var arguments = factory.GetParameters().Select(p => Placeholder(factory, p)).ToArray();
            blocks.Add((factory.Name, (string)factory.Invoke(null, arguments)!));
        }

        return blocks.ToArray();
    }


    /// <summary>A stand-in value for a conf factory's parameter, or a failure naming the signature this scan
    /// cannot fill — never a skip, which would drop the block from the scan without saying so.</summary>
    private static object? Placeholder(MethodInfo factory, ParameterInfo parameter)
    {
        if (parameter.ParameterType == typeof(int))
        {
            return 32;
        }

        if (parameter.ParameterType == typeof(long))
        {
            return 16L * 1024 * 1024 * 1024;
        }

        /* #3899: the v13 block restates the effective shared_preload_libraries list it is handed; v1's value is
           the one a real heal hands it on a fresh cluster. Keyed on the name, so a different string parameter
           still fails loudly here rather than being fed a value that means nothing to it. */
        if (parameter.ParameterType == typeof(string) && parameter.Name == "effectivePreloadList")
        {
            return "timescaledb";
        }

        /* #5459: BuildWalSizingConfAppend restates the max_wal_size already in force so a restart near a WAL size
           step does not rewrite the file. A fresh store has no file in force, and that is the path the block's text
           comes from, so null is the right stand-in. Keyed on type and name, so a different long? parameter still
           fails loudly here. */
        if (parameter.ParameterType == typeof(long?) && parameter.Name == "inForceMaxWalSizeMb")
        {
            return null;
        }

        Assert.Fail(
            $"{factory.Name} takes a {parameter.ParameterType.Name} parameter '{parameter.Name}' this scan cannot "
            + "supply, so its block would go unscanned. Extend the placeholders rather than excluding the block.");

        return null!;
    }





}
