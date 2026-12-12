"""
사용자별 Kubernetes 실습 환경 생성 및 관리

- Namespace 및 VM 2대 생성
- SSH로 각 VM에 접속해 Kubernetes 클러스터 구축
- 실습 환경 상태 확인 및 삭제
"""

import ipaddress
import re
import shlex
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import paramiko
import yaml
from kubernetes import client, config
from kubernetes.client.exceptions import ApiException


# 사용자별 k8s 환경 구축에 필요한 속성, 메서드 정의
class LabManager:
    GROUP = "kubevirt.io"
    VERSION = "v1"

    MASTER_NAME = "practice-master"
    WORKER_NAME = "practice-worker"
    CREATION_TIMEOUT = timedelta(minutes=10)
    FIRST_CONNECTION_TIMEOUT = timedelta(minutes=10)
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
                annotations={
                    self.CREATING_ANNOTATION: "true"
                },  # 실습 환경 생성 중임을 표시
            )
        )

        self.core_api.create_namespace(body=body)
        print(f"Namespace created: {namespace}")

    def record_lab_expiry(self, namespace: str):
        ready_at = datetime.now(timezone.utc)
        annotations = {
            self.CREATING_ANNOTATION: None,
            self.EXPIRY_ANNOTATION: (ready_at + self.LAB_TTL)
            .isoformat()
            .replace("+00:00", "Z"),
            self.CONNECT_BY_ANNOTATION: (ready_at + self.FIRST_CONNECTION_TIMEOUT)
            .isoformat()
            .replace("+00:00", "Z"),
        }
        self.core_api.patch_namespace(
            name=namespace, body={"metadata": {"annotations": annotations}}
        )

    def mark_connected(self, namespace: str):
        self.core_api.patch_namespace(
            name=namespace,
            body={"metadata": {"annotations": {self.CONNECT_BY_ANNOTATION: None}}},
        )

    def list_lab_metadata(self):
        response = self.core_api.list_namespace(label_selector="managed-by=lab-manager")

        return [ns.metadata for ns in response.items]

    def list_namespaces(self):
        return [metadata.name for metadata in self.list_lab_metadata()]

    def get_lab_phase(self, namespace: str):
        try:
            ns = self.core_api.read_namespace(namespace)
        except ApiException as e:
            if e.status == 404:
                return None
            raise

        if (ns.metadata.labels or {}).get("managed-by") != "lab-manager":
            return None
        if ns.metadata.deletion_timestamp:
            return "deleting"
        if (ns.metadata.annotations or {}).get(self.CREATING_ANNOTATION) == "true":
            return "creating"
        return "active"

    # 사용자 실습 종료 시 Namespace를 삭제하여 VM 및 관련 리소스 정리
    def delete_namespace(self, namespace: str, *, resource_version=None):
        try:
            ns = self.core_api.read_namespace(namespace)

            # 실습용 Namespace만 삭제하도록 라벨 확인
            labels = ns.metadata.labels or {}

            if labels.get("managed-by") != "lab-manager":
                raise ValueError("Not a managed lab namespace")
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
                "phase": status.get("phase"),
                "interfaces": status.get("interfaces", []),
            }

        except ApiException as e:
            if e.status == 404:
                return {"name": vm_name, "phase": "Pending", "interfaces": []}
            raise

    # vm의 IP 주소 할당될 때까지 대기
    def wait_for_vm(self, namespace: str, vm_name: str, timeout=300):

        deadline = time.monotonic() + timeout

        while time.monotonic() < deadline:
            status = self.get_vm_status(namespace, vm_name)

            if status["phase"] == "Failed":
                raise RuntimeError(f"VM failed: {vm_name}")

            if status["phase"] == "Running":
                for interface in status["interfaces"]:
                    ip = interface.get("ipAddress")

                    if ip:
                        try:
                            address = ipaddress.ip_address(ip)
                            if address.version == 4:
                                print(f"VM running: {vm_name}, {ip}")
                                return ip
                        except ValueError:
                            continue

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
                    timeout=5,
                    banner_timeout=10,
                    auth_timeout=10,
                )

                print(f"SSH connected: {ip}")
                return ssh

            except (paramiko.SSHException, OSError):
                ssh.close()
                time.sleep(5)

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

        # cloud-init 초기 설정 완료 확인
        self.run_command(ssh, "cloud-init status --wait --long", timeout=300)

        # 기존 공통 설치 스크립트 전송
        self.upload_file(ssh, script_path, "/home/ubuntu/common-setup.sh")

        # containerd, kubeadm, kubelet, kubectl 설치
        self.run_command(
            ssh,
            f"bash /home/ubuntu/common-setup.sh {shlex.quote(node_name)}",
            timeout=900,
        )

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
    # 실습 환경 전체 생성
    # ========================================

    def create_lab(self, namespace: str):
        if not re.fullmatch(r"lab-[a-z0-9]([a-z0-9-]{0,57}[a-z0-9])?", namespace):
            raise ValueError("Use a valid lab-* namespace")

        if not self.ssh_key_path.is_file():
            raise FileNotFoundError("SSH private key not found")

        if not self.ssh_public_key_path.is_file():
            raise FileNotFoundError("SSH public key not found")

        master_ssh = None
        worker_ssh = None

        # 새 Namespace 생성 실패 시 기존 환경을 건드리지 않음
        self.create_namespace(namespace)

        try:
            # 1. 네트워크 격리 정책 적용
            self.create_network_policy(namespace)

            # 2. 실습용 VM 생성
            self.create_vms(namespace)

            # 3. VM 실행 상태 및 IP 확인
            master_ip = self.wait_for_vm(namespace, self.MASTER_NAME)

            worker_ip = self.wait_for_vm(namespace, self.WORKER_NAME)

            # 4. SSH 접속
            master_ssh = self.connect_ssh(master_ip)
            worker_ssh = self.connect_ssh(worker_ip)

            # 5. 두 VM의 공통 환경 구축
            self.setup_node(master_ssh, self.MASTER_NAME)
            self.setup_node(worker_ssh, self.WORKER_NAME)

            # 6. 실습용 Master 초기화
            self.init_master(master_ssh, master_ip)

            # 7. 실습용 Calico 설치
            self.install_calico(master_ssh)

            # 8. Worker 합류
            self.join_worker(master_ssh, worker_ssh)

            # 9. 최종 Kubernetes 상태 확인
            self.run_command(
                master_ssh,
                "kubectl wait --for=condition=Ready nodes --all --timeout=300s",
                timeout=330,
            )

            nodes = self.run_command(master_ssh, "kubectl get nodes -o wide")

            self.record_lab_expiry(namespace)
            print(nodes)
            print(f"Lab environment ready: {namespace}")

            return {
                "namespace": namespace,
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

    def delete_lab(self, namespace: str, *, resource_version=None):
        self.delete_namespace(namespace, resource_version=resource_version)
