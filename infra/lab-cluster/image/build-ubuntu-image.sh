#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

# Ubuntu 원본 이미지 다운로드 (없는 경우)
if [ ! -f noble-server-cloudimg-amd64.img ]; then
    wget https://cloud-images.ubuntu.com/noble/current/noble-server-cloudimg-amd64.img
fi

# 원본 이미지 복사
cp noble-server-cloudimg-amd64.img ubuntu-k8s-v2.qcow2

# 가상 디스크를 20GiB로 확장
qemu-img resize ubuntu-k8s-v2.qcow2 20G

# 디스크 정보 확인
qemu-img info ubuntu-k8s-v2.qcow2

# Docker 이미지 빌드
docker build -t clsclffk/playground-ubuntu:0.2 .
