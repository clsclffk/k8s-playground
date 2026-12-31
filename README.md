# K8s Playground

브라우저에서 바로 사용할 수 있는 Kubernetes 실습 플랫폼입니다.
CKA를 준비하면서 매번 실습 환경을 직접 구축하는 번거로움을 줄이기 위해 만들었습니다.

![K8s Playground](./docs/images/playground.png)

## Overview

- 사용자별 독립적인 Kubernetes 클러스터 제공
- KubeVirt 기반 Master, Worker VM 자동 생성
- 웹 브라우저를 통한 터미널 접속
- 비정상 실습 환경 감지 및 자동 복구
- 실습 종료 또는 시간 만료 시 리소스 자동 회수

## Architecture

## Tech Stack

| Category | Technologies |
|---|---|
| Infrastructure | AWS EC2, Ubuntu |
| Orchestration | Kubernetes, KubeVirt, Docker |
| Backend | Python, FastAPI |
| Database | PostgreSQL |
| Network | Calico, WebSocket, SSH |
| Frontend | JavaScript, xterm.js |

## Lab Lifecycle

환경 요청 → 환경 할당 → 터미널 연결 → 실습 → 리소스 회수

## Engineering Decisions

### Provisioning Optimization

사용자 요청마다 Kubernetes를 설치하면서 실습 환경을 준비하는 데 약 294초가 걸렸습니다.

필요한 패키지를 미리 설치한 Golden Image로 생성 시간을 줄였고, Warm Pool을 도입해 준비된 환경을 바로 할당하도록 개선했습니다.

| Strategy | Latency |
|---|---:|
| On-demand Provisioning | 293.82s |
| Golden Image | 127.87s |
| Warm Pool Allocation | 0.047s |

※ Warm Pool의 측정값은 준비된 환경이 있을 때의 할당 시간입니다.

### Session Management

같은 브라우저에서 여러 탭을 열어도 실습 환경이 중복으로 할당되지 않도록 쿠키와 PostgreSQL을 사용했습니다.

### Health Check & Recovery

VM이 Running 상태여도 내부 Kubernetes 클러스터가 동작하지 않는 문제가 있었습니다.

VM의 상태와 내부 클러스터의 정상 동작 여부를 함께 확인하고, 비정상 환경은 자동으로 재생성하도록 개선했습니다.

## Troubleshooting

## Directory Structure

## How to Run