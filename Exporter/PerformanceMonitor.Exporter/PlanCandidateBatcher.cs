namespace PerformanceMonitor.Exporter;

/// <summary>
/// Batches the state-store checks of `query_snapshots` plan candidates. A candidate is a plan key the run meets for the
/// first time. Each state-store filter builds a temp table and anti-joins it against every `plan_keys` row of the store,
/// a cost per call that does not depend on the batch size (about 10 ms with a million-plus keys in the state), so one call per key cost
/// tens of seconds for a few thousand keys. The batcher holds candidates until their plan text reaches <see cref="DefaultFlushBytes"/>, then runs ONE
/// plan-key filter and ONE feature-digest filter for the whole batch and writes the survivors. The result is the same as
/// checking each key alone: a candidate is written when its key is unknown to the state and not pending, and its
/// features are parsed when its digest is neither pending nor known; nothing in a run changes the state, so the order of
/// the checks does not matter.
///
/// Memory: the plan text of the held candidates, counted as .NET holds it (UTF-16, two bytes a char), at most
/// <c>flushBytes</c> plus the one plan that crossed the line. <see cref="Candidate.PlanBytes"/> stays the UTF-8 size that
/// the plan_shape row records.
/// </summary>
internal sealed class PlanCandidateBatcher
{
    /// <summary>Managed bytes of plan text (UTF-16: chars x 2) held before a flush. A Query Store plan reaches 3.6 MB (7.2 MB as a string), so the held text is at most 32 MB plus one plan.</summary>
    public const long DefaultFlushBytes = 32L * 1024 * 1024;

    /// <summary>One first-in-run plan key with the row data the plan_shape row needs.</summary>
    internal readonly record struct Candidate(
        string? ServerName, string QueryPlanHash, DateTime CollectionTime, string DigestHex, string PlanText, long PlanBytes);

    private readonly bool _ignoreState;
    private readonly HashSet<(string?, string)> _pendingPlanKeys;
    private readonly HashSet<(string, int)> _pendingFeatureDigests;
    private readonly int _featureVersion;
    private readonly Func<IReadOnlyCollection<(string?, string)>, HashSet<(string?, string)>> _unknownPlanKeys;
    private readonly Func<IReadOnlyCollection<string>, HashSet<string>> _unknownDigests;
    private readonly Action<Candidate> _writePlan;
    private readonly Action<Candidate> _parseFeatures;
    private readonly long _flushBytes;
    private readonly List<Candidate> _held = [];
    private long _heldBytes;

    /// <param name="ignoreState">With `--ignore-state` every candidate is written and parsed, and the state store is never asked.</param>
    /// <param name="pendingPlanKeys">Keys the core phase of this run wrote and has not recorded; they count as exported.</param>
    /// <param name="pendingFeatureDigests">Digests the core phase of this run parsed and has not recorded.</param>
    /// <param name="featureVersion">The feature version a digest is checked at.</param>
    /// <param name="unknownPlanKeys">The state store's plan-key filter: the keys NOT recorded as exported.</param>
    /// <param name="unknownDigests">The state store's feature-digest filter: the digests NOT recorded at <paramref name="featureVersion"/>.</param>
    /// <param name="writePlan">Writes the plan_shape row, in candidate order.</param>
    /// <param name="parseFeatures">Parses a plan's features and writes their rows, in candidate order.</param>
    /// <param name="flushBytes">Managed bytes of plan text (chars x 2) that trigger a flush.</param>
    public PlanCandidateBatcher(
        bool ignoreState,
        HashSet<(string?, string)> pendingPlanKeys,
        HashSet<(string, int)> pendingFeatureDigests,
        int featureVersion,
        Func<IReadOnlyCollection<(string?, string)>, HashSet<(string?, string)>> unknownPlanKeys,
        Func<IReadOnlyCollection<string>, HashSet<string>> unknownDigests,
        Action<Candidate> writePlan,
        Action<Candidate> parseFeatures,
        long flushBytes)
    {
        _ignoreState = ignoreState;
        _pendingPlanKeys = pendingPlanKeys;
        _pendingFeatureDigests = pendingFeatureDigests;
        _featureVersion = featureVersion;
        _unknownPlanKeys = unknownPlanKeys;
        _unknownDigests = unknownDigests;
        _writePlan = writePlan;
        _parseFeatures = parseFeatures;
        _flushBytes = flushBytes;
    }

    /// <summary>
    /// Takes one first-in-run candidate. A key the core phase of this run already wrote is dropped here, without a
    /// state-store call. The caller must pass each key once (it dedupes with its own seen-keys set).
    /// </summary>
    public void Add(Candidate candidate)
    {
        if (!_ignoreState && _pendingPlanKeys.Contains((candidate.ServerName, candidate.QueryPlanHash)))
        {
            return;
        }

        _held.Add(candidate);
        _heldBytes += candidate.PlanText.Length * 2L;
        if (_heldBytes >= _flushBytes)
        {
            Flush();
        }
    }

    /// <summary>Checks every held candidate with one plan-key call and one digest call, writes the survivors, and empties the batch.</summary>
    public void Flush()
    {
        if (_held.Count == 0)
        {
            return;
        }

        List<Candidate> toWrite;
        HashSet<string>? unknownDigests = null;
        if (_ignoreState)
        {
            toWrite = _held;
        }
        else
        {
            var unknownKeys = _unknownPlanKeys(_held.Select(c => (c.ServerName, c.QueryPlanHash)).ToList());
            toWrite = _held.Where(c => unknownKeys.Contains((c.ServerName, c.QueryPlanHash))).ToList();

            var digestsToCheck = toWrite
                .Where(c => !_pendingFeatureDigests.Contains((c.DigestHex, _featureVersion)))
                .Select(c => c.DigestHex)
                .Distinct(StringComparer.Ordinal)
                .ToList();
            unknownDigests = digestsToCheck.Count == 0 ? [] : _unknownDigests(digestsToCheck);
        }

        foreach (var candidate in toWrite)
        {
            _writePlan(candidate);
            if (_ignoreState ||
                (!_pendingFeatureDigests.Contains((candidate.DigestHex, _featureVersion)) && unknownDigests!.Contains(candidate.DigestHex)))
            {
                _parseFeatures(candidate);
            }
        }

        _held.Clear();
        _heldBytes = 0;
    }
}
