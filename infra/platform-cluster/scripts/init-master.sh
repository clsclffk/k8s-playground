#!/bin/bash
set -euo pipefail

MASTER_IP="${1:?Master 사설 IP를 입력하세요}"
POD_CIDR="192.168.0.0/16"
CALICO_VERSION="v3.33.1"
CALICO_URL="https://raw.githubusercontent.com/projectcalico/calico/${CALICO_VERSION}/manifests"

# Kubernetes Control Plane 초기화
sudo kubeadm init \
    --apiserver-advertise-address="$MASTER_IP" \
    --pod-network-cidr="$POD_CIDR"

# kubeconfig 설정
mkdir -p "$HOME/.kube"
sudo cp /etc/kubernetes/admin.conf "$HOME/.kube/config"
sudo chown "$(id -u):$(id -g)" "$HOME/.kube/config"
chmod 600 "$HOME/.kube/config"

# Calico CRD 등록
kubectl create -f "${CALICO_URL}/v1_crd_projectcalico_org.yaml"

# Tigera Operator 설치
kubectl create -f "${CALICO_URL}/tigera-operator.yaml"

# Installation CRD 등록 완료 확인
kubectl wait --for=condition=Established \
    crd/installations.operator.tigera.io \
    crd/apiservers.operator.tigera.io \
    --timeout=120s

# Calico 설정 적용
# 서버 자원 절약을 위해 Goldmane, Whisker 제외
kubectl apply -f - <<EOF
apiVersion: operator.tigera.io/v1
kind: Installation
metadata:
  name: default
spec:
  calicoNetwork:
    ipPools:
      - name: default-ipv4-ippool
        blockSize: 26
        cidr: ${POD_CIDR}
        encapsulation: VXLANCrossSubnet
        natOutgoing: Enabled
        nodeSelector: all()
---
apiVersion: operator.tigera.io/v1
kind: APIServer
metadata:
  name: default
spec: {}
EOF

# Master Node Ready 상태 확인
kubectl wait --for=condition=Ready \
    node/k8s-master --timeout=600s

# 클러스터 상태 확인
kubectl get nodes -o wide
kubectl get pods -A
kubectl get tigerastatus

echo "Master setup completed"

# Worker Node 연결 명령어 생성
sudo kubeadm token create --print-join-command