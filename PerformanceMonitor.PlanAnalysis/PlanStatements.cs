using System.Collections.Generic;

namespace PerformanceMonitor.PlanAnalysis;

/// <summary>
/// Walks every statement in a plan, including those nested in a stored procedure or UDF body (#4514).
/// For an <c>EXEC &lt;procedure&gt;</c> plan every real statement lives in
/// <see cref="PlanStatement.StoredProcPlan"/> or <see cref="PlanStatement.UdfPlans"/>, because the EXEC
/// statement carries no query plan of its own. Walking <c>batch.Statements</c> alone misses them.
/// </summary>
public static class PlanStatements
{
    /// <summary>
    /// Every statement in the plan, outermost first, each nested body following the statement
    /// that owns it.
    /// </summary>
    public static IEnumerable<PlanStatement> EnumerateAll(ParsedPlan plan)
    {
        foreach (var batch in plan.Batches)
        {
            foreach (var statement in EnumerateAll(batch.Statements))
                yield return statement;
        }
    }

    /// <summary>
    /// <paramref name="statements"/> and everything nested beneath them. Defined over
    /// <see cref="EnumerateAllWithContainer(IReadOnlyList{PlanStatement})"/> so both enumerations are the
    /// same walk in the same order (#4535, mirroring erikdarlingdata/PerformanceStudio dev (85492a1)).
    /// </summary>
    public static IEnumerable<PlanStatement> EnumerateAll(IReadOnlyList<PlanStatement> statements)
    {
        foreach (var entry in EnumerateAllWithContainer(statements))
            yield return entry.Statement;
    }

    /// <summary>
    /// Every statement in the plan with the name of the module whose body it came from, for consumers that
    /// show statements to a person (#4535). Ported from erikdarlingdata/PerformanceStudio dev (85492a1).
    /// </summary>
    public static IEnumerable<StatementWithContainer> EnumerateAllWithContainer(ParsedPlan plan)
    {
        foreach (var batch in plan.Batches)
        {
            foreach (var entry in EnumerateAllWithContainer(batch.Statements))
                yield return entry;
        }
    }

    /// <summary>
    /// <paramref name="statements"/> and everything nested beneath them, each paired with its module path
    /// (null for the outer batch). An explicit stack, not recursion: procedure bodies nest, and unbounded
    /// recursion over caller-supplied plan XML is what #4512's depth guard bounds.
    /// Ported from erikdarlingdata/PerformanceStudio dev (85492a1).
    /// </summary>
    public static IEnumerable<StatementWithContainer> EnumerateAllWithContainer(IReadOnlyList<PlanStatement> statements)
    {
        var pending = new Stack<StatementWithContainer>();
        for (var i = statements.Count - 1; i >= 0; i--)
            pending.Push(new StatementWithContainer(statements[i], ContainerPath: null));

        while (pending.TryPop(out var entry))
        {
            yield return entry;

            /* Pushed in reverse so the bodies come back out in source order, and pushed AFTER
               the statement is yielded so a body follows the EXEC that owns it rather than
               preceding it. */
            var statement = entry.Statement;
            for (var i = statement.UdfPlans.Count - 1; i >= 0; i--)
                PushAll(statement.UdfPlans[i], entry.ContainerPath, pending);

            if (statement.StoredProcPlan is not null)
                PushAll(statement.StoredProcPlan, entry.ContainerPath, pending);
        }
    }

    private static void PushAll(FunctionPlanInfo body, string? outerPath, Stack<StatementWithContainer> pending)
    {
        var path = AppendModule(outerPath, body.ProcName);
        for (var i = body.Statements.Count - 1; i >= 0; i--)
            pending.Push(new StatementWithContainer(body.Statements[i], path));
    }

    /// <summary>
    /// Chains module names for nesting ("dbo.Outer &gt; dbo.Inner"). An unnamed module adds nothing to the
    /// path, so its statements inherit the enclosing path.
    /// </summary>
    private static string? AppendModule(string? outerPath, string? procName)
    {
        if (string.IsNullOrEmpty(procName))
            return outerPath;
        return outerPath is null ? procName : outerPath + " > " + procName;
    }
}

/// <summary>
/// One statement from <see cref="PlanStatements.EnumerateAllWithContainer(ParsedPlan)"/> and its
/// proc/UDF module path: null in the outer batch, "dbo.Proc", or "dbo.Outer &gt; dbo.Inner" when nested.
/// </summary>
public readonly record struct StatementWithContainer(PlanStatement Statement, string? ContainerPath);
