dotnet build Darling/Darling.Tests/Darling.Tests.csproj -c Debug --nologo -v q > b.log 2>&1
echo "KEEP: build $(grep -E '(Warning|Error)[(]s[)]' b.log | paste -sd ' ')"
cd Darling/Darling.Tests/bin/Debug/net10.0-windows
rm -f "$TEMP/stray-statics.log"
args=""
for c in ViewerAutoRefreshTickDuringLoadTests ViewerFirstOpenSlowLoadTests ViewerServerTabFirstRefreshTests ViewerServerTabMainTabChangeTests ViewerSlowLoadPhasesTests ViewerSubTabPickCancelTests ViewerCardButtonTests ViewerChartTextRefreshTests ViewerPostgresDisplayZoneTests ViewerMinWindowChromeTests ViewerSubTabStripFitTests ViewerManageServersTests ViewerServerClockTests ViewerTimeStaticsCollectionTests ViewerFleetScreenWalkFixesTests ViewerStoreHealthRefreshTests ViewerOfflineCardTests ViewerDrillDownTests ViewerHistoryWindowTests ViewerSmallLayoutDefectsTests ViewerStatusBarFitTests ViewerSnapshotStripCollectedTests ViewerWave3Tests ViewerSmallDefects8576Tests; do args="$args -class *.$c"; done
./Darling.Tests.exe $args > run.log 2>&1
grep -E "Total:|\[FAIL\]" run.log | head -20 | sed 's/^/KEEP: /'
echo "KEEP: strays $(wc -l < "$TEMP/stray-statics.log")"
cut -c1-700 "$TEMP/stray-statics.log" | head -40 | sed 's/^/KEEP: /'
