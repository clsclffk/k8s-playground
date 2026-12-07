#!/bin/bash
set -euo pipefail

MASTER_IP="${1:?Master 사설 IP를 입력하세요}"
TOKEN="${2:?클러스터 연결 토큰을 입력하세요}"
CA_HASH="${3:?CA 인증서 해시값을 입력하세요}"

# Worker Node를 Kubernetes 클러스터에 연결
sudo kubeadm join "${MASTER_IP}:6443" \
    --token "$TOKEN" \
    --discovery-token-ca-cert-hash "$CA_HASH"

echo "Worker setup completed: $(hostname)"