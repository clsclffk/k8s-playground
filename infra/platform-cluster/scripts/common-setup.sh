
#!/bin/bash
set -euo pipefail

# 호스트 이름을 실행 인자로 받음
NODE_NAME="${1:?호스트 이름을 입력하세요}"

# VM 시각이 동기화되어도 영향을 받지 않도록 부팅 후 경과 시간(1/100초)을 사용
log_step() {
    local now elapsed
    read -r now _ < /proc/uptime
    elapsed=$((10#${now/./} - 10#${step_start/./}))
    printf '[TIME] [%s] %s: %d.%02ds\n' "$NODE_NAME" "$1" "$((elapsed / 100))" "$((elapsed % 100))"
    step_start=$now
}

read -r step_start _ < /proc/uptime

# 호스트네임 설정
sudo hostnamectl set-hostname "$NODE_NAME"
log_step "Set hostname"

# Swap 비활성화
sudo swapoff -a
sudo sed -i.bak '/^[^#].*[[:space:]]swap[[:space:]]/s/^/#/' /etc/fstab
log_step "Disable swap"

# Golden Image에 사전 구성된 커널 설정 적용
sudo sysctl --system
log_step "Configure IPv4 forwarding"

# containerd 설정 적용
sudo systemctl enable containerd
log_step "Enable containerd"

sudo systemctl restart containerd
log_step "Restart containerd"

# kubelet 활성화
sudo systemctl enable kubelet
log_step "Enable kubelet"

# 설치 및 설정 확인
hostname
sysctl net.ipv4.ip_forward
containerd --version
grep SystemdCgroup /etc/containerd/config.toml
systemctl is-active containerd
kubeadm version
kubelet --version
kubectl version --client
log_step "Verify installation and configuration"

echo "Common setup completed: $NODE_NAME"
