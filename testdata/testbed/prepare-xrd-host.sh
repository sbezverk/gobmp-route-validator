#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2026 Serguei Bezverkhi

set -euo pipefail

# XRd needs higher host kernel limits than a default Ubuntu install provides.
# Run this after boot, before starting the Docker Compose testbed. Module
# loading is done on the host so it uses the host's modprobe and module tree.

bridge_nf_sysctl=/proc/sys/net/bridge/bridge-nf-call-iptables
if [[ ! -e "${bridge_nf_sysctl}" ]]; then
  if ! command -v modprobe >/dev/null 2>&1; then
    echo "ERROR: modprobe is not installed on the host; install kmod and retry" >&2
    exit 1
  fi
  if ! sudo modprobe br_netfilter; then
    echo "ERROR: failed to load br_netfilter for kernel $(uname -r)" >&2
    exit 1
  fi
fi

if [[ ! -e "${bridge_nf_sysctl}" ]]; then
  echo "ERROR: br_netfilter is unavailable for kernel $(uname -r); check that the host kernel module is installed" >&2
  exit 1
fi

sudo sysctl -w net.bridge.bridge-nf-call-iptables=0
sudo sysctl -w net.bridge.bridge-nf-call-ip6tables=0
sudo sysctl -w fs.inotify.max_user_instances=65536
sudo sysctl -w fs.inotify.max_user_watches=65536
sudo sysctl -w net.ipv4.udp_mem="1124736 10000000 67108864"
sudo sysctl -w net.core.netdev_max_backlog=300000
sudo sysctl -w net.core.optmem_max=67108864
sudo sysctl -w net.core.rmem_default=67108864
sudo sysctl -w net.core.rmem_max=67108864
sudo sysctl -w net.core.wmem_default=67108864
sudo sysctl -w net.core.wmem_max=67108864
