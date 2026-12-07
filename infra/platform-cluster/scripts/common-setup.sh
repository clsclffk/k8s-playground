#!/bin/bash
set -euo pipefail

# 호스트 이름을 실행 인자로 받음
NODE_NAME="${1:?호스트 이름을 입력하세요}"
K8S_VERSION="v1.36"

# 호스트네임 설정
sudo hostnamectl set-hostname "$NODE_NAME"

# Swap 비활성화
sudo swapoff -a
sudo sed -i.bak '/^[^#].*[[:space:]]swap[[:space:]]/s/^/#/' /etc/fstab

# IPv4 Forwarding 활성화
echo "net.ipv4.ip_forward = 1" | sudo tee /etc/sysctl.d/k8s.conf
sudo sysctl --system

# containerd 설치
sudo apt update
sudo apt install -y containerd

# containerd 설정 디렉터리 생성
sudo mkdir -p /etc/containerd

# 기존 설정 파일 백업 및 기본 설정 생성
if [ -f /etc/containerd/config.toml ]; then
    sudo cp /etc/containerd/config.toml /etc/containerd/config.toml.bak
else
    containerd config default | sudo tee /etc/containerd/config.toml > /dev/null
fi

# cgroup 드라이버를 systemd 방식으로 설정
sudo sed -i 's/SystemdCgroup = false/SystemdCgroup = true/g' /etc/containerd/config.toml

# containerd 설정 적용
sudo systemctl enable containerd
sudo systemctl restart containerd

# Kubernetes 설치에 필요한 패키지 설치
sudo apt install -y apt-transport-https ca-certificates curl gpg

# Kubernetes GPG 키 등록
sudo mkdir -p /etc/apt/keyrings

curl -fsSL "https://pkgs.k8s.io/core:/stable:/${K8S_VERSION}/deb/Release.key" \
    | sudo gpg --batch --yes --dearmor \
    -o /etc/apt/keyrings/kubernetes-apt-keyring.gpg

# Kubernetes 공식 패키지 저장소 등록
echo "deb [signed-by=/etc/apt/keyrings/kubernetes-apt-keyring.gpg] https://pkgs.k8s.io/core:/stable:/${K8S_VERSION}/deb/ /" \
    | sudo tee /etc/apt/sources.list.d/kubernetes.list

# Kubernetes 구성 요소 설치
sudo apt update
sudo apt install -y kubelet kubeadm kubectl

# 자동 버전 업데이트 방지
sudo apt-mark hold kubelet kubeadm kubectl
sudo systemctl enable kubelet

# 설치 및 설정 확인
hostname
sysctl net.ipv4.ip_forward
containerd --version
grep SystemdCgroup /etc/containerd/config.toml
systemctl is-active containerd
kubeadm version
kubelet --version
kubectl version --client

echo "Common setup completed: $NODE_NAME"