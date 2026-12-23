#!/bin/bash
# usage: cd <run folder> && bash ~/runs/stats.sh /mnt/gluster/ds   (NFS: /srv/nfs/ds)
grep "EXITING WITH STATUS" taxi.dag.dagman.out
condor_history -constraint "Iwd == \"$PWD\" && DAGNodeName =!= undefined" \
  -af DAGNodeName LastRemoteHost JobStartDate CompletionDate RemoteWallClockTime MemoryUsage > job_stats.txt
echo "jobs: $(wc -l < job_stats.txt)"
awk '{p=substr($1,1,3)} p=="S1_"||p=="S2_"{if(!(p in s)||$3<s[p])s[p]=$3; if($4>e[p])e[p]=$4}
  $1=="COMBINE"||$1=="MERGE"{rt+=$4-$3} $1=="MERGE"{me=$4}
  END{printf "workflow %d s  active %d s  S1 span %d s  S2 span %d s\n", me-s["S1_"], e["S1_"]-s["S1_"]+e["S2_"]-s["S2_"]+rt, e["S1_"]-s["S1_"], e["S2_"]-s["S2_"]}' job_stats.txt
awk '{sub(/.*@/,"",$2); print substr($1,1,3), $2}' job_stats.txt | sort | uniq -c
diff ~/runs/integration2/results_copy/did_summary.csv "$1/results/did_summary.csv" && echo IDENTICAL
cp -r "$1/results" results_copy
