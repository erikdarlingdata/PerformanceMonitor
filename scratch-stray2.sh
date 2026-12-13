dotnet build Darling/Darling.Tests/Darling.Tests.csproj -c Debug --nologo -v q > b.log 2>&1
grep -q " 0 Error" b.log || exit 3
cd Darling/Darling.Tests/bin/Debug/net10.0-windows
rm -f "$TEMP/stray-statics.log"
for i in 1 2 3; do
./Darling.Tests.exe -class "*.ViewerServerTabMainTabChangeTests" -class "*.ViewerServerClockTests" > run$i.log 2>&1
grep -E "Total:" run$i.log | sed 's/^/KEEP: /'
done
grep -A14 "TheActiveTabRefresh_CalledWithNoSync.*\[FAIL\]" run1.log | head -24 | cut -c1-260 | sed 's/^/KEEP: /'
echo "KEEP: strays $(wc -l < "$TEMP/stray-statics.log" 2>/dev/null)"
