"""
사용자별 Kubernetes 실습 환경 생성 및 관리

- Namespace 및 VM 2대 생성
- SSH로 각 VM에 접속해 Kubernetes 클러스터 구축
- 실습 환경 상태 확인 및 삭제
"""

import ipaddress
import json
import os
import re
import shlex
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Lock, Timer

import paramiko
import yaml
from kubernetes import client, config
from kubernetes.client.exceptions import ApiException


class WarmPoolHealth:
    VALID_SECONDS = 25

    def __init__(self):
        self.lock = Lock()
        self.reset()

    def reset(self):
        with self.lock:
            self.key = None
            self.valid_until = 0
            self.failures = 0

    def record(self, key, healthy):
        with self.lock:
            if key != self.key:
                self.key = key
                self.failures = 0
            if healthy:
                self.valid_until = time.monotonic() + self.VALID_SECONDS
                self.failures = 0
            else:
                self.valid_until = 0
                self.failures += 1
            return self.failures

    def is_valid(self, key):
        with self.lock:
            return self.key == key and time.monotonic() < self.valid_until


# 할당 요청과 백그라운드 검사가 같은 프로세스에서 결과를 공유
warm_pool_health = WarmPoolHealth()


# 사용자별 k8s 환경 구축에 필요한 속성, 메서드 정의
class LabManager:
    GROUP = "kubevirt.io"
    VERSION = "v1"

    MASTER_NAME = "practice-master"
    WORKER_NAME = "practice-worker"
    CREATION_TIMEOUT = timedelta(minutes=10)
    FIRST_CONNECTION_TIMEOUT = timedelta(minutes=10)
    MASTER_UID_ANNOTATION = "k8s-playground.io/master-vmi-uid"
    WORKER_UID_ANNOTATION = "k8s-playground.io/worker-vmi-uid"
    PHASE_ANNOTATION = "k8s-playground.io/phase"
    CREATING_ANNOTATION = "k8s-playground.io/creating"
    CONNECT_BY_ANNOTATION = "k8s-playground.io/connect-by"
    LAB_TTL = timedelta(minutes=60)
    EXPIRY_ANNOTATION = "k8s-playground.io/expires-at"

    POD_CIDR = "10.244.0.0/16"
    SERVICE_CIDR = "172.20.0.0/16"

    CALICO_VERSION = "v3.33.1"
    CALICO_URL = (
        "https://raw.githubusercontent.com/projectcalico/"
        f"calico/{CALICO_VERSION}/manifests"
    )

    def __init__(self, ssh_key_path="~/.ssh/playground-vm-key", trust_new_hosts=True):
        # 기존 클러스터에서 Namespace, NetworkPolicy, VM을 관리하기 위한 준비
        if os.getenv("KUBERNETES_SERVICE_HOST"):
            config.load_incluster_config()
        else:
            config.load_kube_config()

        self.core_api = client.CoreV1Api()
        self.networking_api = client.NetworkingV1Api()
        self.custom_api = client.CustomObjectsApi()

        # 설정 파일과 설치 스크립트 위치 설정
        self.project_root = Path(__file__).resolve().parent.parent
        self.infra_root = self.project_root / "infra"
        self.lab_root = self.infra_root / "lab-cluster"

        # 생성된 VM에 SSH로 접속하기 위한 개인키와 공개키 경로 설정
        self.ssh_key_path = Path(ssh_key_path).expanduser()
        self.ssh_public_key_path = Path(str(self.ssh_key_path) + ".pub")

        # 처음 접속하는 서버를 자동으로 신뢰할지 설정
        self.trust_new_hosts = trust_new_hosts

    # ========================================
    # Namespace 관리
    # ========================================

    def create_namespace(self, namespace: str):
        body = client.V1Namespace(
            metadata=client.V1ObjectMeta(
                name=namespace,
                labels={"managed-by": "lab-manager"},
                annotations={self.PHASE_ANNOTATION: "creating"},
            )
        )

        self.core_api.create_namespace(body=body)
        print(f"Namespace created: {namespace}")

    # 사용자 할당 대기 중에는 실습 및 최초 연결 제한 시간을 적용하지 않음
    def mark_lab_ready(self, namespace: str, vmi_uids):
        annotations = {
            **vmi_uids,
            self.PHASE_ANNOTATION: "ready",
            self.CREATING_ANNOTATION: None,
            self.EXPIRY_ANNOTATION: None,
            self.CONNECT_BY_ANNOTATION: None,
        }
        self.core_api.patch_namespace(
            name=namespace, body={"metadata": {"annotations": annotations}}
        )

    def record_lab_expiry(self, namespace: str, *, resource_version=None, vmi_uids=None):
        assigned_at = datetime.now(timezone.utc)
        annotations = {
            self.CREATING_ANNOTATION: None,
            self.PHASE_ANNOTATION: "active",
            self.EXPIRY_ANNOTATION: (assigned_at + self.LAB_TTL)
            .isoformat()
            .replace("+00:00", "Z"),
            self.CONNECT_BY_ANNOTATION: (assigned_at + self.FIRST_CONNECTION_TIMEOUT)
            .isoformat()
            .replace("+00:00", "Z"),
        }
        if vmi_uids:
            annotations.update(vmi_uids)
        metadata = {"annotations": annotations}
        if resource_version is not None:
            metadata["resourceVersion"] = resource_version
        updated = self.core_api.patch_namespace(name=namespace, body={"metadata": metadata})
        return updated.metadata.uid

    def mark_connected(self, namespace: str, *, resource_version=None):
        metadata = {"annotations": {self.CONNECT_BY_ANNOTATION: None}}
        if resource_version:
            metadata["resourceVersion"] = resource_version
        self.core_api.patch_namespace(
            name=namespace,
            body={"metadata": metadata},
        )

    def list_lab_metadata(self):
        response = self.core_api.list_namespace(label_selector="managed-by=lab-manager")

        return [ns.metadata for ns in response.items]

    def list_namespaces(self):
        return [metadata.name for metadata in self.list_lab_metadata()]

    def get_lab_metadata(self, namespace: str):
        try:
            ns = self.core_api.read_namespace(namespace)
        except ApiException as e:
            if e.status == 404:
                return None
            raise

        return ns.metadata

    def get_lab_phase(self, namespace: str):
        metadata = self.get_lab_metadata(namespace)
        return self.lab_phase_from_metadata(metadata) if metadata else None

    def lab_phase_from_metadata(self, metadata):
        if (metadata.labels or {}).get("managed-by") != "lab-manager":
            return None
        if metadata.deletion_timestamp:
            return "deleting"

        annotations = metadata.annotations or {}
        phase = annotations.get(self.PHASE_ANNOTATION)
        if phase is not None:
            return phase if phase in ("creating", "ready", "active") else None

        # 기존 Namespace는 생성 중 표시가 없으면 이미 할당된 환경으로 처리
        if annotations.get(self.CREATING_ANNOTATION) == "true":
            return "creating"
        return "active"

    # 사용자 실습 종료 시 Namespace를 삭제하여 VM 및 관련 리소스 정리
    def delete_namespace(self, namespace: str, *, resource_version=None, uid=None):
        try:
            ns = self.core_api.read_namespace(namespace)

            # 실습용 Namespace만 삭제하도록 라벨 확인
            labels = ns.metadata.labels or {}

            if labels.get("managed-by") != "lab-manager":
                raise ValueError("Not a managed lab namespace")
            if uid and ns.metadata.uid != uid:
                return
            if ns.metadata.deletion_timestamp:
                return

            self.core_api.delete_namespace(
                name=namespace,
                body=client.V1DeleteOptions(
                    preconditions=client.V1Preconditions(
                        uid=ns.metadata.uid, resource_version=resource_version
                    )
                ),
            )

            print(f"Namespace deletion requested: {namespace}")

        except ApiException as e:
            if e.status != 404:
                raise

    # ========================================
    # NetworkPolicy 관리
    # ========================================

    def create_network_policy(self, namespace: str):
        path = self.lab_root / "kubevirt" / "network-policy.yaml"

        with path.open(encoding="utf-8") as f:
            body = yaml.safe_load(f)

        body["metadata"]["namespace"] = namespace

        self.networking_api.create_namespaced_network_policy(
            namespace=namespace, body=body
        )

        print(f"NetworkPolicy created: {namespace}")

    # ========================================
    # KubeVirt VM 관리
    # ========================================

    def create_vms(self, namespace: str):
        path = self.lab_root / "kubevirt" / "lab-vms.yaml"

        public_key = self.ssh_public_key_path.read_text().strip()

        with path.open(encoding="utf-8") as f:
            vm_list = list(yaml.safe_load_all(f))

        for vm in vm_list:
            if vm is None:
                continue

            # 사용자별 Namespace 설정
            vm["metadata"]["namespace"] = namespace

            # SSH 공개키 동적 주입
            volumes = vm["spec"]["template"]["spec"]["volumes"]

            for volume in volumes:
                cloud_init = volume.get("cloudInitNoCloud")

                if cloud_init is None:
                    continue

                cloud_config = yaml.safe_load(cloud_init["userData"])

                cloud_config["ssh_authorized_keys"] = [public_key]

                cloud_init["userData"] = "#cloud-config\n" + yaml.safe_dump(
                    cloud_config
                )

            # 사용자별 Namespace에 실습용 VM 생성
            self.custom_api.create_namespaced_custom_object(
                group=self.GROUP,
                version=self.VERSION,
                namespace=namespace,
                plural="virtualmachines",
                body=vm,
            )

            print(f"VM created: {vm['metadata']['name']}")

    # 생성된 VM의 실행 상태 및 IP 주소 정보 조회
    def get_vm_status(self, namespace: str, vm_name: str):
        try:
            vmi = self.custom_api.get_namespaced_custom_object(
                group=self.GROUP,
                version=self.VERSION,
                namespace=namespace,
                plural="virtualmachineinstances",
                name=vm_name,
            )

            status = vmi.get("status", {})

            return {
                "name": vm_name,
                "uid": vmi.get("metadata", {}).get("uid"),
                "phase": status.get("phase"),
                "interfaces": status.get("interfaces", []),
            }

        except ApiException as e:
            if e.status == 404:
                return {"name": vm_name, "phase": "Pending", "interfaces": []}
            raise

    # 실행 중인 VM의 IPv4 주소 확인
    def _running_vm_ip(self, status):
        if status["phase"] != "Running":
            return None

        for interface in status["interfaces"] or []:
            ip = interface.get("ipAddress")
            if ip:
                try:
                    if ipaddress.ip_address(ip).version == 4:
                        return ip
                except ValueError:
                    continue
        return None

    # vm의 IP 주소 할당될 때까지 대기
    def wait_for_vm(self, namespace: str, vm_name: str, timeout=300, *, with_uid=False):

        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            status = self.get_vm_status(namespace, vm_name)

            if status["phase"] == "Failed":
                raise RuntimeError(f"VM failed: {vm_name}")

            ip = self._running_vm_ip(status)
            if ip:
                print(f"VM running: {vm_name}, {ip}")
                if with_uid:
                    if not status.get("uid"):
                        raise RuntimeError(f"Missing VMI UID: {vm_name}")
                    return ip, status["uid"]
                return ip

            time.sleep(5)

        raise TimeoutError(f"VM startup timeout: {vm_name}")

    # ========================================
    # SSH 연결 및 원격 명령어 실행
    # ========================================

    # vm에 SSH 접속 시도
    def connect_ssh(self, ip: str, timeout=300):
        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            ssh = paramiko.SSHClient()

            if self.trust_new_hosts:
                ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            else:
                ssh.load_system_host_keys()
                ssh.set_missing_host_key_policy(paramiko.RejectPolicy())

            try:
                ssh.connect(
                    hostname=ip,
                    username="ubuntu",
                    key_filename=str(self.ssh_key_path),
                    look_for_keys=False,
                    allow_agent=False,
                    timeout=min(5, timeout),
                    banner_timeout=min(10, timeout),
                    auth_timeout=min(10, timeout),
                )

                print(f"SSH connected: {ip}")
                return ssh

            except (paramiko.SSHException, OSError):
                ssh.close()
                time.sleep(max(0, min(5, deadline - time.monotonic())))

        raise TimeoutError(f"SSH connection timeout: {ip}")

    # ssh로 접속한 VM에서 명령어 실행
    def run_command(self, ssh, command: str, timeout=600):
        transport = ssh.get_transport()
        channel = transport.open_session()
        channel.exec_command(command)

        stdout = bytearray()
        stderr = bytearray()

        deadline = time.monotonic() + timeout

        try:
            while True:
                if channel.recv_ready():
                    stdout.extend(channel.recv(65536))

                if channel.recv_stderr_ready():
                    stderr.extend(channel.recv_stderr(65536))

                if (
                    channel.exit_status_ready()
                    and not channel.recv_ready()
                    and not channel.recv_stderr_ready()
                ):
                    break

                if time.monotonic() >= deadline:
                    raise TimeoutError("Remote command timeout")

                time.sleep(0.1)

            exit_code = channel.recv_exit_status()

            output = stdout.decode(errors="replace").strip()
            error = stderr.decode(errors="replace").strip()

            if exit_code != 0:
                # 오류 메시지에 포함될 수 있는 kubeadm 토큰 마스킹
                token_pattern = r"\b[a-z0-9]{6}\.[a-z0-9]{16}\b"
                output = re.sub(token_pattern, "[REDACTED]", output)
                error = re.sub(token_pattern, "[REDACTED]", error)
                raise RuntimeError(
                    f"Remote command failed ({exit_code})\n"
                    f"stdout: {output}\n"
                    f"stderr: {error}"
                )

            return output

        finally:
            channel.close()

    def upload_file(self, ssh, local_path, remote_path):
        with ssh.open_sftp() as sftp:
            sftp.put(str(local_path), remote_path)

    # ========================================
    # 실습 VM 공통 환경 구축
    # ========================================

    def setup_node(self, ssh, node_name: str):
        script_path = (
            self.infra_root / "platform-cluster" / "scripts" / "common-setup.sh"
        )

        def log_duration(step, start):
            elapsed = time.perf_counter() - start
            print(f"[TIME] [{node_name}] {step}: {elapsed:.2f}s")

        # cloud-init 초기 설정 완료 확인
        start = time.perf_counter()
        self.run_command(ssh, "cloud-init status --wait --long", timeout=300)
        log_duration("cloud-init wait", start)

        # 기존 공통 설치 스크립트 전송
        start = time.perf_counter()
        self.upload_file(ssh, script_path, "/home/ubuntu/common-setup.sh")
        log_duration("common-setup.sh upload", start)

        # containerd, kubeadm, kubelet, kubectl 설치
        start = time.perf_counter()
        output = self.run_command(
            ssh,
            f"bash /home/ubuntu/common-setup.sh {shlex.quote(node_name)}",
            timeout=900,
        )

        log_duration("common-setup.sh execution", start)
        for line in output.splitlines():
            if line.startswith(f"[TIME] [{node_name}] "):
                print(line)

        print(f"Node setup completed: {node_name}")

    # ========================================
    # 실습용 Master 초기화
    # ========================================

    def init_master(self, ssh, master_ip: str):
        ipaddress.IPv4Address(master_ip)

        # Kubernetes Control Plane 초기화
        self.run_command(
            ssh,
            f"sudo kubeadm init "
            f"--apiserver-advertise-address={master_ip} "
            f"--pod-network-cidr={self.POD_CIDR} "
            f"--service-cidr={self.SERVICE_CIDR}",
            timeout=900,
        )

        # kubeconfig 설정
        self.run_command(
            ssh,
            'mkdir -p "$HOME/.kube" && '
            'sudo cp /etc/kubernetes/admin.conf "$HOME/.kube/config" && '
            'sudo chown $(id -u):$(id -g) "$HOME/.kube/config" && '
            'chmod 600 "$HOME/.kube/config"',
        )

        print("Lab master initialized")

    # ========================================
    # 실습용 Calico 설치
    # ========================================

    def install_calico(self, ssh):
        # Calico CRD 및 Operator 설치
        self.run_command(
            ssh, f"kubectl create -f {self.CALICO_URL}/v1_crd_projectcalico_org.yaml"
        )

        self.run_command(
            ssh, f"kubectl create -f {self.CALICO_URL}/tigera-operator.yaml"
        )

        self.run_command(
            ssh,
            "kubectl wait --for=condition=Established "
            "crd/installations.operator.tigera.io "
            "--timeout=120s",
            timeout=150,
        )

        # 실습용 Calico 설정 파일 전송 및 적용
        self.upload_file(
            ssh,
            self.lab_root / "calico" / "custom-resources.yaml",
            "/home/ubuntu/custom-resources.yaml",
        )

        self.run_command(ssh, "kubectl apply -f /home/ubuntu/custom-resources.yaml")

        # Calico FelixConfiguration CRD 등록 대기
        self.run_command(
            ssh,
            "kubectl wait --for=condition=Established "
            "crd/felixconfigurations.crd.projectcalico.org "
            "--timeout=300s",
            timeout=330,
        )

        # 기존 클러스터의 Calico와 충돌하지 않도록 실습용 VXLAN 포트를 4790으로 변경
        self.upload_file(
            ssh,
            self.lab_root / "calico" / "vxlan-port.yaml",
            "/home/ubuntu/vxlan-port.yaml",
        )

        # VXLAN 포트를 변경할 수 있도록 Calico 설정이 생성될 때까지 대기
        self.run_command(
            ssh,
            "timeout 300 bash -c "
            + shlex.quote(
                "until kubectl get felixconfiguration default "
                ">/dev/null 2>&1; do sleep 5; done"
            ),
            timeout=330,
        )

        self.run_command(
            ssh,
            "kubectl patch felixconfiguration default "
            "--type merge "
            """-p '{"spec":{"vxlanPort":4790}}'""",
        )

        # Master Node Ready 확인
        self.run_command(
            ssh,
            f"kubectl wait --for=condition=Ready "
            f"node/{self.MASTER_NAME} --timeout=600s",
            timeout=630,
        )

        print("Lab Calico installed")

    # ========================================
    # 실습용 Worker 합류
    # ========================================

    def join_worker(self, master_ssh, worker_ssh):
        # Worker VM이 클러스터에 합류할 수 있도록 Master VM에서 임시 인증 토큰 발급
        join_command = self.run_command(
            master_ssh, "sudo kubeadm token create --ttl 15m --print-join-command"
        )

        args = shlex.split(join_command)

        if args[:2] != ["kubeadm", "join"]:
            raise RuntimeError("Invalid kubeadm join command")

        token = args[args.index("--token") + 1]
        token_id = token.split(".")[0]

        try:
            # Worker에서 클러스터 합류
            self.run_command(worker_ssh, "sudo " + shlex.join(args), timeout=600)

            # Master에서 Worker Ready 확인
            self.run_command(
                master_ssh,
                f"kubectl wait --for=condition=Ready "
                f"node/{self.WORKER_NAME} --timeout=600s",
                timeout=630,
            )

        finally:
            # 사용한 토큰 삭제
            try:
                self.run_command(
                    master_ssh, f"sudo kubeadm token delete {shlex.quote(token_id)}"
                )
            except Exception:
                print("Warning: join token cleanup failed")

        print("Lab worker joined")

    # ========================================
    # 실습 환경 할당 및 생성
    # ========================================

    def check_vmi_uids(self, metadata, status):
        """두 VMI를 모두 확인한 경우에만 일치 여부를 반환"""
        master_uid = status["master"].get("uid")
        worker_uid = status["worker"].get("uid")
        if not master_uid or not worker_uid:
            return None

        annotations = metadata.annotations or {}
        return (
            annotations.get(self.MASTER_UID_ANNOTATION) == master_uid
            and annotations.get(self.WORKER_UID_ANNOTATION) == worker_uid
        )

    def health_key(self, metadata, status):
        return (metadata.uid, status["master"]["uid"], status["worker"]["uid"])

    def check_cluster_health(self, master_ip: str):
        ssh = self.connect_ssh(master_ip, timeout=4)
        # 채널 열기와 명령 요청 응답 대기도 제한
        timer = Timer(5, ssh.close)
        timer.start()
        try:
            output = self.run_command(ssh, "kubectl get nodes -o json", timeout=5)
        finally:
            timer.cancel()
            ssh.close()

        ready = {
            node["metadata"]["name"]
            for node in json.loads(output)["items"]
            if any(
                condition.get("type") == "Ready" and condition.get("status") == "True"
                for condition in node.get("status", {}).get("conditions", [])
            )
        }
        return {self.MASTER_NAME, self.WORKER_NAME} <= ready

    # 사전 생성된 실습 환경을 사용자에게 할당
    def allocate_lab(self):
        start = time.perf_counter()
        try:
            for metadata in self.list_lab_metadata():
                if self.lab_phase_from_metadata(metadata) != "ready":
                    continue
                if not metadata.resource_version:
                    continue

                # 두 VM의 IP를 먼저 확인하여 접속할 수 없는 환경은 할당하지 않음
                namespace = metadata.name
                status = self.get_lab_status(namespace)
                if not self.check_vmi_uids(metadata, status):
                    continue
                master_ip = self._running_vm_ip(status["master"])
                worker_ip = self._running_vm_ip(status["worker"])
                if not master_ip or not worker_ip:
                    continue

                if not warm_pool_health.is_valid(self.health_key(metadata, status)):
                    continue

                # ready 조회 시점과 동일한 버전일 때만 상태와 시간 제한을 함께 변경
                try:
                    uid = self.record_lab_expiry(
                        namespace, resource_version=metadata.resource_version
                    )
                except ApiException as e:
                    # 다른 요청이 먼저 할당했거나 Namespace가 삭제된 경우
                    if e.status in (404, 409):
                        return None
                    raise

                return {
                    "namespace": namespace,
                    "namespace_uid": uid,
                    "master_ip": master_ip,
                    "worker_ip": worker_ip,
                    "status": "ready",
                }
            return None
        finally:
            elapsed = time.perf_counter() - start
            print(f"[TIME] Lab allocation: {elapsed:.3f}s")

    def create_lab(self, namespace: str, *, prewarm: bool = False):
        total_start = time.perf_counter()

        # 단계별 소요 시간 출력
        def log_duration(step, start):
            elapsed = time.perf_counter() - start
            print(f"[TIME] {step}: {elapsed:.2f}s")

        if not re.fullmatch(r"lab-[a-z0-9]([a-z0-9-]{0,57}[a-z0-9])?", namespace):
            raise ValueError("Use a valid lab-* namespace")

        if not self.ssh_key_path.is_file():
            raise FileNotFoundError("SSH private key not found")

        if not self.ssh_public_key_path.is_file():
            raise FileNotFoundError("SSH public key not found")

        master_ssh = None
        worker_ssh = None

        # Namespace 생성
        start = time.perf_counter()
        self.create_namespace(namespace)
        log_duration("Namespace creation", start)

        try:
            # 1. 네트워크 격리 정책 적용
            start = time.perf_counter()
            self.create_network_policy(namespace)
            log_duration("NetworkPolicy creation", start)

            # 2. 실습용 VM 생성
            start = time.perf_counter()
            self.create_vms(namespace)
            log_duration("VM creation request", start)

            # 3. VM 실행 상태 및 IP 확인
            start = time.perf_counter()
            master_ip, master_uid = self.wait_for_vm(
                namespace, self.MASTER_NAME, with_uid=True
            )
            worker_ip, worker_uid = self.wait_for_vm(
                namespace, self.WORKER_NAME, with_uid=True
            )
            log_duration("VM startup", start)

            # 4. SSH 접속
            start = time.perf_counter()
            master_ssh = self.connect_ssh(master_ip)
            worker_ssh = self.connect_ssh(worker_ip)
            log_duration("SSH connection", start)

            # 5-1. Master VM 공통 환경 구축
            start = time.perf_counter()
            self.setup_node(master_ssh, self.MASTER_NAME)
            log_duration("Master node setup", start)

            # 5-2. Worker VM 공통 환경 구축
            start = time.perf_counter()
            self.setup_node(worker_ssh, self.WORKER_NAME)
            log_duration("Worker node setup", start)

            # 6. 실습용 Master 초기화
            start = time.perf_counter()
            self.init_master(master_ssh, master_ip)
            log_duration("Master initialization", start)

            # 7. 실습용 Calico 설치
            start = time.perf_counter()
            self.install_calico(master_ssh)
            log_duration("Calico installation", start)

            # 8. Worker 합류
            start = time.perf_counter()
            self.join_worker(master_ssh, worker_ssh)
            log_duration("Worker join", start)

            # 9. 최종 Kubernetes 상태 확인
            start = time.perf_counter()
            self.run_command(
                master_ssh,
                "kubectl wait --for=condition=Ready nodes --all --timeout=300s",
                timeout=330,
            )

            nodes = self.run_command(master_ssh, "kubectl get nodes -o wide")
            log_duration("Node Ready check", start)

            # SSH로 구성한 인스턴스의 UID를 상태 전환과 함께 저장
            vmi_uids = {
                self.MASTER_UID_ANNOTATION: master_uid,
                self.WORKER_UID_ANNOTATION: worker_uid,
            }
            # 사전 생성한 환경은 사용자 할당 전까지 ready 상태로 대기
            if prewarm:
                self.mark_lab_ready(namespace, vmi_uids)
            else:
                uid = self.record_lab_expiry(namespace, vmi_uids=vmi_uids)
            print(nodes)
            print(f"Lab environment ready: {namespace}")

            # 전체 실습 환경 생성 시간
            log_duration("Total lab creation", total_start)

            return {
                "namespace": namespace,
                "namespace_uid": None if prewarm else uid,
                "master_ip": master_ip,
                "worker_ip": worker_ip,
                "status": "ready",
            }

        except Exception:
            # 구축 도중 실패하면 생성된 실습 환경 정리
            try:
                self.delete_namespace(namespace)
            except Exception:
                print("Warning: lab cleanup failed")

            raise

        finally:
            if master_ssh:
                master_ssh.close()

            if worker_ssh:
                worker_ssh.close()

    # ========================================
    # 실습 환경 조회 및 삭제
    # ========================================

    def get_lab_status(self, namespace: str):
        return {
            "namespace": namespace,
            "master": self.get_vm_status(namespace, self.MASTER_NAME),
            "worker": self.get_vm_status(namespace, self.WORKER_NAME),
        }

    def delete_lab(self, namespace: str, *, resource_version=None, uid=None):
        self.delete_namespace(namespace, resource_version=resource_version, uid=uid)
