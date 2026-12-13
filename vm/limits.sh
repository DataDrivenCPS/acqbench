#!/bin/bash
# Print the resource limits this box runs under, as the kernel enforces them
# (cgroup v2 files), rather than what /proc/cpuinfo or free(1) claim: those
# describe the host, not the box.
cg=/sys/fs/cgroup

human() { if [[ $1 == max ]]; then echo unlimited; else numfmt --to=iec-i --suffix=B "$1"; fi; }
row() { printf '%-16s %s\n' "$1" "$2"; }

read -r quota period < "$cg/cpu.max"
if [[ $quota == max ]]; then
  cpus=unlimited
else
  cpus="$(awk -v q="$quota" -v p="$period" 'BEGIN { printf "%.2f", q / p }') CPUs"
fi

row "CPU quota"     "$cpus"
row "CPUs usable"   "$(cat "$cg/cpuset.cpus.effective" 2>/dev/null || echo '?') (nproc $(nproc))"
row "memory limit"  "$(human "$(cat "$cg/memory.max")")"
row "swap limit"    "$(human "$(cat "$cg/memory.swap.max" 2>/dev/null || echo max)")"
row "memory in use" "$(human "$(cat "$cg/memory.current")")"
row "/dev/shm"      "$(df --output=size -h /dev/shm | tail -n 1 | tr -d ' ')"
row "OOM kills"     "$(awk '$1 == "oom_kill" { print $2 }' "$cg/memory.events")"
