run() {
  name="$1"; file="$2"; expr="$3"
  sed -i "$expr" "$file"
  if git diff --quiet -- "$file"; then echo "[FAIL] REVERT $name did not change anything"; return; fi
  dotnet build Lite.Tests/Lite.Tests.csproj -c Debug --nologo > b.log 2>&1
  grep -E "error [A-Z]+[0-9]+" b.log | sort -u | head -3 | sed "s/^/[FAIL] build /" | cut -c1-300
  (cd Lite.Tests/bin/Debug/net10.0-windows && ./Lite.Tests.exe -class "*QueryStoreIntervalNewestTests*" > t.log 2>&1; echo "[FAIL] REVERT $name: $(grep Total: t.log | cut -c1-90)"; grep -A6 "APlainWrite.*FAIL" t.log | sed "s/^/[FAIL] /" | cut -c1-200; grep "\[FAIL\]" t.log | head -6; git status --short | sed "s/^/[FAIL] status /")
  git checkout -- "$file"
}
run plainmark Lite/Services/RemoteCollectorService.DefinitionRunner.cs "s/QueryStoreIntervalNewest.MarkNotReadyIfReady(duckConnection);/;/"
run heldcatch Lite/Database/DuckDbInitializer.cs 's/when (existingVersion > 0 \&\& existingVersion < 89)/when (false)/'
run ghost Lite/Services/RemoteCollectorService.QueryStoreBackfill.cs 's/if (removedRegular > removedPending)/if (false)/'
