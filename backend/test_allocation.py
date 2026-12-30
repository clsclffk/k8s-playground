"""Warm Pool 실습 환경 할당 및 동시 요청 테스트"""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from threading import Barrier, Lock
from unittest import TestCase
from unittest.mock import Mock, patch

from uuid import uuid4

from fastapi import HTTPException
from kubernetes.client import V1Namespace, V1ObjectMeta
from kubernetes.client.exceptions import ApiException

import main
import warm_pool
from lab_manager import LabManager


class AllocationTests(TestCase):
    def setUp(self):
        self.sessions = self.enterContext(patch.object(main, "session_manager"))
        self.sessions.reserve_session.return_value = True
        self.sessions.activate_session.return_value = True
        self.browser_id = uuid4()
        self.request = Mock(cookies={"browser_id": str(self.browser_id)})
        self.manager = LabManager.__new__(LabManager)
        self.api = self.manager.core_api = Mock()
        self.manager.custom_api = Mock()
        self.manager.create_lab = Mock()
        self.enterContext(patch.object(main, "LabManager", return_value=self.manager))
        self.enterContext(patch.object(warm_pool, "WARM_POOL_ENABLED", True))

        self.metadata = V1ObjectMeta(
            name="lab-warm-pool", uid="uid1",
            labels={"managed-by": "lab-manager"},
            annotations={
                LabManager.PHASE_ANNOTATION: "ready",
                LabManager.MASTER_UID_ANNOTATION: LabManager.MASTER_NAME,
                LabManager.WORKER_UID_ANNOTATION: LabManager.WORKER_NAME,
            },
            resource_version="42",
        )
        ns = V1Namespace(metadata=self.metadata)
        self.api.list_namespace.return_value.items = [ns]
        self.api.patch_namespace.return_value = ns
        self.api.read_namespace.return_value = ns

        def get_vm(*, name, **kwargs):
            ip = "10.0.0.1" if name == LabManager.MASTER_NAME else "10.0.0.2"
            return {
                "metadata": {"uid": name},
                "status": {"phase": "Running", "interfaces": [{"ipAddress": ip}]},
            }

        self.vm = self.manager.custom_api.get_namespaced_custom_object
        self.vm.side_effect = get_vm
        self.manager.check_cluster_health = Mock(return_value=True)
        self.addCleanup(warm_pool.warm_pool_health.reset)
        warm_pool.warm_pool_health.record(
            (self.metadata.uid, LabManager.MASTER_NAME, LabManager.WORKER_NAME), True
        )

    def test_failed_health_blocks_allocation_and_recycles_after_three_failures(self):
        self.manager.check_cluster_health.return_value = False
        with self.assertLogs("warm_pool", level="WARNING"):
            for _ in range(2):
                self.scan_pool()
                self.assert_unavailable()
                self.api.delete_namespace.assert_not_called()
            self.scan_pool()
        self.api.delete_namespace.assert_called_once()

    def tearDown(self):
        self.manager.create_lab.assert_not_called()

    def test_allocate_with_deadlines(self):
        with patch("lab_manager.datetime") as clock:
            clock.now.return_value = datetime(2026, 1, 1, tzinfo=timezone.utc)
            result = main.create_lab(self.request)

        self.sessions.reserve_session.assert_called_once_with(self.browser_id)
        self.sessions.activate_session.assert_called_once_with(self.browser_id, "lab-warm-pool", "uid1")
        self.sessions.release_session.assert_not_called()
        self.assertEqual(result, {
            "namespace": "lab-warm-pool.uid1",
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

    def test_invalid_cookie(self):
        for cookies in ({}, {"browser_id": "invalid"}):
            with self.assertRaises(HTTPException) as error:
                main.create_lab(Mock(cookies=cookies))
            self.assertEqual(error.exception.status_code, 400)
        self.sessions.reserve_session.assert_not_called()
        main.LabManager.assert_not_called()

    def test_duplicate(self):
        self.sessions.reserve_session.return_value = False
        with self.assertRaises(HTTPException) as error:
            main.create_lab(self.request)
        self.assertEqual(error.exception.status_code, 409)
        main.LabManager.assert_not_called()
        self.sessions.release_session.assert_not_called()

    def test_reservation_error(self):
        self.sessions.reserve_session.side_effect = RuntimeError()
        with self.assertLogs("main"), self.assertRaises(HTTPException) as error:
            main.create_lab(self.request)
        self.assertEqual(error.exception.status_code, 500)
        self.sessions.release_session.assert_not_called()

    def test_activation_failed(self):
        self.sessions.activate_session.return_value = False
        with self.assertRaises(HTTPException) as error:
            main.create_lab(self.request)
        self.assertEqual(error.exception.status_code, 500)
        self.sessions.release_session.assert_called_once_with(self.browser_id)

        self.assertEqual(self.api.delete_namespace.call_args.kwargs["body"].preconditions.uid, "uid1")

    def test_activation_exception_after_reuse(self):
        self.sessions.activate_session.side_effect = RuntimeError()
        self.api.read_namespace.return_value = V1Namespace(
            metadata=V1ObjectMeta(uid="uid2", labels={"managed-by": "lab-manager"})
        )
        with self.assertLogs("main"), self.assertRaises(HTTPException) as error:
            main.create_lab(self.request)
        self.assertEqual(error.exception.status_code, 500)
        self.api.delete_namespace.assert_not_called()
        self.sessions.release_session.assert_called_once_with(self.browser_id)

    def test_release_error_preserves_unavailable(self):
        self.api.list_namespace.return_value.items = []
        self.sessions.release_session.side_effect = RuntimeError()
        with self.assertLogs("main"):
            self.assert_unavailable()

    def assert_unavailable(self):
        with self.assertRaises(HTTPException) as error:
            main.create_lab(self.request)
        self.assertEqual(error.exception.status_code, 503)
        self.assertEqual(error.exception.detail, "No ready lab available")
        self.sessions.release_session.assert_called_with(self.browser_id)
        self.sessions.activate_session.assert_not_called()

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

    def scan_pool(self):
        with patch.object(warm_pool, "LabManager", return_value=self.manager):
            asyncio.run(warm_pool.prepare_warm_pool())

    def test_stale_or_missing_uid_blocks_allocation_and_recycles(self):
        for key in (LabManager.MASTER_UID_ANNOTATION, LabManager.WORKER_UID_ANNOTATION):
            for value in ("old", None):
                with self.subTest(key=key, value=value):
                    original = self.metadata.annotations.pop(key)
                    if value:
                        self.metadata.annotations[key] = value
                    self.assert_unavailable()
                    self.api.patch_namespace.assert_not_called()
                    self.scan_pool()
                    self.api.delete_namespace.assert_called_once()
                    conditions = self.api.delete_namespace.call_args.kwargs["body"].preconditions
                    self.assertEqual((conditions.uid, conditions.resource_version), ("uid1", "42"))
                    self.api.delete_namespace.reset_mock()
                    self.metadata.annotations[key] = original

    def test_scan_keeps_active_creating_and_matching_ready(self):
        for phase in ("active", "creating"):
            self.metadata.annotations[LabManager.PHASE_ANNOTATION] = phase
            self.scan_pool()
        self.vm.assert_not_called()
        self.metadata.annotations[LabManager.PHASE_ANNOTATION] = "ready"
        self.scan_pool()
        self.assertEqual(self.vm.call_count, 2)
        self.api.delete_namespace.assert_not_called()

    def test_scan_retries_incomplete_lookup_even_with_missing_annotation(self):
        del self.metadata.annotations[LabManager.MASTER_UID_ANNOTATION]
        self.vm.side_effect = [{"metadata": {"uid": "new"}}, ApiException(status=404)]
        self.scan_pool()
        self.vm.side_effect = ApiException(status=503)
        with self.assertLogs("warm_pool", level="ERROR"):
            self.scan_pool()
        self.api.delete_namespace.assert_not_called()

    def test_scan_conflict_does_not_retry_unconditional_delete(self):
        del self.metadata.annotations[LabManager.WORKER_UID_ANNOTATION]
        self.api.delete_namespace.side_effect = ApiException(status=409)
        with self.assertLogs("warm_pool", level="ERROR"):
            self.scan_pool()
        self.metadata.annotations[LabManager.PHASE_ANNOTATION] = "active"
        self.scan_pool()
        self.api.delete_namespace.assert_called_once()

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
                return V1Namespace(metadata=self.metadata)

        def request():
            try:
                return main.create_lab(Mock(cookies={"browser_id": str(uuid4())}))["namespace"]
            except HTTPException as error:
                return error.status_code

        self.api.patch_namespace.side_effect = update
        with ThreadPoolExecutor(max_workers=2) as executor:
            requests = [executor.submit(request) for _ in range(2)]
            results = [future.result() for future in requests]
        self.assertCountEqual(results, ["lab-warm-pool.uid1", 503])
