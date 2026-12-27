# syntax=docker/dockerfile:1
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOME=/home/playground

RUN groupadd --gid 10001 playground \
    && useradd --uid 10001 --gid 10001 --create-home --shell /usr/sbin/nologin playground

WORKDIR /app/backend
COPY backend/requirements.txt ./
RUN python -m pip install --no-cache-dir -r requirements.txt

COPY infra/lab-cluster/kubevirt/network-policy.yaml /app/infra/lab-cluster/kubevirt/
# LabManager supplies the runtime public key. Keep the original out of image layers.
RUN --mount=type=bind,source=infra/lab-cluster/kubevirt/lab-vms.yaml,target=/tmp/lab-vms.yaml \
    sed '/^[[:space:]]*- ssh-ed25519 /d' /tmp/lab-vms.yaml > /app/infra/lab-cluster/kubevirt/lab-vms.yaml
COPY infra/lab-cluster/calico/ /app/infra/lab-cluster/calico/
COPY infra/platform-cluster/scripts/common-setup.sh /app/infra/platform-cluster/scripts/
COPY frontend/ /app/frontend/
COPY backend/*.py ./

USER 10001:10001
EXPOSE 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000", "--ws-ping-interval", "10", "--ws-ping-timeout", "60"]
