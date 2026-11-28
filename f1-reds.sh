run() {
  name="$1"; file="$2"; expr="$3"
  sed -i "$expr" "$file"
  if git diff --quiet -- "$file"; then echo "[FAIL] REVERT $name did not change anything"; return; fi
  dotnet build Lite.Tests/Lite.Tests.csproj -c Debug --nologo > b.log 2>&1
  (cd Lite.Tests/bin/Debug/net10.0-windows && ./Lite.Tests.exe -class "*QueryStoreIntervalNewestTests*" > t.log 2>&1; echo "[FAIL] REVERT $name: $(grep Total: t.log | cut -c1-90)"; grep "\[FAIL\]" t.log | head -6)
  git checkout -- "$file"
}
run plainmark Lite/Services/RemoteCollectorService.DefinitionRunner.cs 's/QueryStoreIntervalNewest.MarkNotReadyIfReady(duckConnection);/;/'
run deferral Lite/Database/QueryStoreIntervalNewest.cs 's/TextDimensionWriter.WritePlan.Plain)/TextDimensionWriter.WritePlan.Dimension \&\& false)/'
run hasrows Lite/Database/DuckDbInitializer.cs 's/ \&\& !await TableHasRowsAsync(connection, "query_store_stats"))/)/'
run heldcatch Lite/Database/DuckDbInitializer.cs 's/when (existingVersion > 0 \&\& existingVersion < 89)/when (false)/'
run ghost Lite/Services/RemoteCollectorService.QueryStoreBackfill.cs 's/if (removedRegular > removedPending)/if (false)/'
