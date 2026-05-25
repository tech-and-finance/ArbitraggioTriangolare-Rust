#!/usr/bin/env bash
# Kernel tuning per HFT-style WebSocket loop su EC2 Linux.
# Effettiva fino al reboot — per persistenza, replicare in /etc/sysctl.d/99-arb.conf
# e /etc/network/if-pre-up.d/.
#
# Run as root: `sudo bash kernel-tuning.sh`
# Reference: README.md sezione "Kernel tuning".

set -e

echo "=== Kernel tuning ArbitraggioTriangolare-Rust ==="

# 1. TCP low-latency mode (disabilita Nagle implicito per mantenere small WS frames freschi)
sysctl -w net.ipv4.tcp_low_latency=1

# 2. Receive buffer size — Binance WS può burst >1MB durante volatility spike
sysctl -w net.core.rmem_max=16777216
sysctl -w net.core.rmem_default=16777216

# 3. Send buffer per outbound REST orders
sysctl -w net.core.wmem_max=16777216

# 4. TCP congestion control: BBR è migliore per long-fat-network (Tokyo→Binance ms-low)
# Solo se kernel supporta (>=4.9, già su Ubuntu 20.04+).
if grep -q bbr /proc/sys/net/ipv4/tcp_available_congestion_control 2>/dev/null; then
    sysctl -w net.ipv4.tcp_congestion_control=bbr
    echo "TCP congestion control: BBR enabled"
else
    echo "TCP BBR not available — keeping default"
fi

# 5. Disable interrupt coalescing on primary NIC (lower latency, slightly higher CPU)
NIC=$(ip route | awk '/default/ {print $5; exit}')
if [ -n "$NIC" ]; then
    if ethtool -C "$NIC" rx-usecs 0 tx-usecs 0 2>/dev/null; then
        echo "Interrupt coalescing disabled on $NIC"
    else
        echo "ethtool -C not supported on $NIC (vNIC?), skip"
    fi
else
    echo "Could not detect default NIC — skip ethtool"
fi

# 6. Transparent Huge Pages → madvise (mimalloc allocator works best with this)
if [ -w /sys/kernel/mm/transparent_hugepage/enabled ]; then
    echo madvise > /sys/kernel/mm/transparent_hugepage/enabled
    echo "THP set to madvise"
fi

# 7. CPU governor → performance (no DVFS frequency scaling on CPU bound thread)
for cpu in /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor; do
    [ -w "$cpu" ] && echo performance > "$cpu" 2>/dev/null || true
done
echo "CPU governor set to performance (where supported)"

echo "=== Tuning applied (effective until reboot) ==="
echo
echo "Per persistenza, salvare in /etc/sysctl.d/99-arbitraggio.conf:"
echo "  net.ipv4.tcp_low_latency=1"
echo "  net.core.rmem_max=16777216"
echo "  net.core.wmem_max=16777216"
echo "  net.ipv4.tcp_congestion_control=bbr"
