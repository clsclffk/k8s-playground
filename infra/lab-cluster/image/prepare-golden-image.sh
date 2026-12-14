
#!/bin/bash
set -euo pipefail

export DEBIAN_FRONTEND=noninteractive
K8S_VERSION="v1.36"

# IPv4 Forwarding 설정
echo "net.ipv4.ip_forward = 1" > /etc/sysctl.d/k8s.conf

# containerd 설치
apt update
apt install -y containerd

# containerd 설정
mkdir -p /etc/containerd
containerd config default > /etc/containerd/config.toml
sed -i 's/SystemdCgroup = false/SystemdCgroup = true/g' \
    /etc/containerd/config.toml

# Kubernetes 설치에 필요한 패키지 설치
apt install -y apt-transport-https ca-certificates curl gpg

# Kubernetes GPG 키 등록
mkdir -p /etc/apt/keyrings

curl -fsSL "https://pkgs.k8s.io/core:/stable:/${K8S_VERSION}/deb/Release.key" \
    | gpg --batch --yes --dearmor \
    -o /etc/apt/keyrings/kubernetes-apt-keyring.gpg

# Kubernetes 패키지 저장소 등록
echo "deb [signed-by=/etc/apt/keyrings/kubernetes-apt-keyring.gpg] https://pkgs.k8s.io/core:/stable:/${K8S_VERSION}/deb/ /" \
    > /etc/apt/sources.list.d/kubernetes.list

# Kubernetes 구성 요소 설치
apt update
apt install -y kubelet kubeadm kubectl

# 패키지 버전 고정
apt-mark hold kubelet kubeadm kubectl

# 패키지 캐시 정리
apt clean
rm -rf /var/lib/apt/lists/*

# 설치 확인
containerd --version
kubeadm version
kubelet --version
kubectl version --client

echo "Golden Image preparation completed"
