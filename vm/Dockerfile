# syntax=docker/dockerfile:1
#
# acqbench-vm: a VM-like box for running the benchmark suite under a fixed CPU
# and memory budget. The budget is not part of the image: Docker applies limits
# when a container starts, so vm/benchvm sets them at `up` (default 4 CPUs,
# 8 GiB) and can change them on the running box with `resize`.
#
# Mirrors the cloud-vm the earlier remote runs used: Ubuntu 24.04, system
# Python 3.12, user vmuser, workspace at ~/NAWI. It also carries its own Docker
# engine, so the containers it starts (the Timescale service, main's app
# containers) run inside the same budget instead of beside it on the host.

ARG UV_VERSION=0.13.13
FROM ghcr.io/astral-sh/uv:${UV_VERSION} AS uv

FROM ubuntu:24.04

ARG USERNAME=vmuser
# Match the host user so files written into the bind-mounted workspace stay
# owned by you, and git does not flag the checkout as dubious ownership.
ARG UID=1000
ARG GID=1000

ENV DEBIAN_FRONTEND=noninteractive \
    LANG=C.UTF-8 \
    LC_ALL=C.UTF-8 \
    TZ=UTC

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates curl git gnupg less openssh-client rsync sudo tini vim-tiny \
      build-essential pkg-config \
      python3 python3-dev python3-venv \
      procps psmisc htop sysstat time jq iproute2 \
      docker.io docker-buildx docker-compose-v2 iptables \
 && rm -rf /var/lib/apt/lists/*

COPY --from=uv /uv /uvx /usr/local/bin/

# ubuntu:24.04 ships a user "ubuntu" at UID 1000; it would collide with vmuser.
RUN userdel -r ubuntu 2>/dev/null || true \
 && (getent group ${GID} >/dev/null || groupadd -g ${GID} ${USERNAME}) \
 && useradd -m -u ${UID} -g ${GID} -G docker,sudo -s /bin/bash ${USERNAME} \
 && echo "${USERNAME} ALL=(ALL) NOPASSWD:ALL" > /etc/sudoers.d/${USERNAME} \
 && chmod 0440 /etc/sudoers.d/${USERNAME} \
 && install -d -o ${UID} -g ${GID} /home/${USERNAME}/.cache

COPY --chmod=0755 entrypoint.sh /usr/local/bin/benchvm-entrypoint
COPY --chmod=0755 limits.sh /usr/local/bin/benchvm-limits

# The harness venv lives outside the bind-mounted repo: a venv points at its
# interpreter by absolute path, so one built here would be broken on the host.
# UV_LINK_MODE=copy because the uv cache and the venvs sit on different volumes.
ENV BENCHVM=1 \
    ACQBENCH_VENV=/home/${USERNAME}/.venv-acqbench \
    UV_LINK_MODE=copy \
    PATH=/home/${USERNAME}/.venv-acqbench/bin:$PATH

WORKDIR /home/${USERNAME}

# tini -g forwards SIGTERM to the whole process group, so `docker stop` reaches
# the inner dockerd and it shuts its own containers down cleanly.
ENTRYPOINT ["/usr/bin/tini", "-g", "--", "/usr/local/bin/benchvm-entrypoint"]
CMD ["sleep", "infinity"]
