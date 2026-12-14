"""Warm Pool 실습 환경 할당 및 동시 요청 테스트"""

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from threading import Barrier, Lock
from unittest import TestCase
from unittest.mock import Mock, patch

from fastapi import HTTPException
from kubernetes.client import V1Namespace, V1ObjectMeta
from kubernetes.client.exceptions import ApiException

import main
import warm_pool
from lab_manager import LabManager


class AllocationTests(TestCase):
    def setUp(self):
        self.manager = LabManager.__new__(LabManager)
        self.api = self.manager.core_api = Mock()
        self.manager.custom_api = Mock()
        self.manager.create_lab = Mock()
        self.enterContext(patch.object(main, "LabManager", return_value=self.manager))
        self.enterContext(patch.object(warm_pool, "WARM_POOL_ENABLED", True))

        self.metadata = V1ObjectMeta(
            name="lab-warm-pool",
            labels={"managed-by": "lab-manager"},
            annotations={LabManager.PHASE_ANNOTATION: "ready"},
            resource_version="42",
        )
        self.api.list_namespace.return_value.items = [V1Namespace(metadata=self.metadata)]

        def get_vm(*, name, **kwargs):
            ip = "10.0.0.1" if name == LabManager.MASTER_NAME else "10.0.0.2"
            return {"status": {"phase": "Running", "interfaces": [{"ipAddress": ip}]}}

        self.vm = self.manager.custom_api.get_namespaced_custom_object
        self.vm.side_effect = get_vm

    def tearDown(self):
        self.manager.create_lab.assert_not_called()

    def test_allocate_with_deadlines(self):
        with patch("lab_manager.datetime") as clock:
            clock.now.return_value = datetime(2026, 1, 1, tzinfo=timezone.utc)
            result = main.create_lab()

        self.assertEqual(result, {
            "namespace": "lab-warm-pool",
            "master_ip": "10.0.0.1",
            "worker_ip": "10.0.0.2",
            "status": "ready",
        })
        self.api.patch_namespace.assert_called_once_with(
            name="lab-warm-pool",
            body={"metadata": {
                "resourceVersion": "42",
                "annotations": {
                    LabManager.PHASE_ANNOTATION: "active",
                    LabManager.CREATING_ANNOTATION: None,
                    LabManager.EXPIRY_ANNOTATION: "2026-01-01T01:00:00Z",
                    LabManager.CONNECT_BY_ANNOTATION: "2026-01-01T00:10:00Z",
                },
            }},
        )

    def assert_unavailable(self):
        with self.assertRaises(HTTPException) as error:
            main.create_lab()
        self.assertEqual(error.exception.status_code, 503)

    def test_no_ready_lab(self):
        for phase in ("creating", "active"):
            self.metadata.annotations[LabManager.PHASE_ANNOTATION] = phase
            self.assert_unavailable()
        self.metadata.annotations[LabManager.PHASE_ANNOTATION] = "ready"
        self.metadata.deletion_timestamp = datetime.now(timezone.utc)
        self.assert_unavailable()
        self.api.list_namespace.return_value.items = []
        self.assert_unavailable()
        self.vm.assert_not_called()
        self.api.patch_namespace.assert_not_called()

    def test_missing_version(self):
        self.metadata.resource_version = None
        self.assert_unavailable()
        self.api.patch_namespace.assert_not_called()

    def test_missing_vm_keeps_ready(self):
        self.vm.side_effect = ApiException(status=404)
        self.assert_unavailable()
        self.api.patch_namespace.assert_not_called()

    def test_deleted_before_patch(self):
        self.api.patch_namespace.side_effect = ApiException(status=404)
        self.assert_unavailable()

    def test_concurrent_allocation(self):
        # 두 요청이 동일한 버전으로 변경을 시도하도록 대기
        barrier = Barrier(2, timeout=3)
        lock = Lock()
        version = "42"

        def update(*, name, body):
            nonlocal version
            barrier.wait()
            with lock:
                if body["metadata"]["resourceVersion"] != version:
                    raise ApiException(status=409)
                version = "43"

        def request():
            try:
                return main.create_lab()["namespace"]
            except HTTPException as error:
                return error.status_code

        self.api.patch_namespace.side_effect = update
        with ThreadPoolExecutor(max_workers=2) as executor:
            requests = [executor.submit(request) for _ in range(2)]
            results = [future.result() for future in requests]
        self.assertCountEqual(results, ["lab-warm-pool", 503])
