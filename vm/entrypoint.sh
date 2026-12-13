#!/bin/bash
# Runs as root under tini. Prepares cgroups for nested containers, starts the
# inner Docker engine, then runs the command (by default: sleep forever, so the
# box stays up like a VM and you work in it with `vm/benchvm shell`).
set -uo pipefail

cg=/sys/fs/cgroup
if [[ -w $cg/cgroup.subtree_control ]]; then
  # cgroup v2 forbids processes in a cgroup that hands controllers down to
  # children. Move everything already here into a child "init" group, then
  # delegate every controller so the inner dockerd can create cgroups for its
  # containers *below* this one, inside the same CPU and memory budget.
  # (The same steps the official docker:dind image takes.) The files at the
  # top of $cg (memory.current, cpu.stat) still count the whole box.
  mkdir -p "$cg/init"
  xargs -rn1 < "$cg/cgroup.procs" > "$cg/init/cgroup.procs" 2>/dev/null || true
  sed -e 's/ / +/g' -e 's/^/+/' < "$cg/cgroup.controllers" > "$cg/cgroup.subtree_control" \
    || echo "benchvm: could not delegate cgroup controllers; inner containers may fail to start" >&2
fi

# A restarted container keeps its filesystem, including pid files from the
# previous run, and dockerd refuses to start if its pid file names a live pid.
rm -f /var/run/docker.pid /var/run/docker/containerd/containerd.pid

dockerd > /var/log/dockerd.log 2>&1 &
for _ in $(seq 120); do
  docker info > /dev/null 2>&1 && break
  sleep 0.5
done
if ! docker info > /dev/null 2>&1; then
  # Keep the box up anyway: the DuckDB backend does not need Docker.
  echo "benchvm: inner dockerd did not come up; see /var/log/dockerd.log" >&2
  tail -n 20 /var/log/dockerd.log >&2
fi

exec "$@"
