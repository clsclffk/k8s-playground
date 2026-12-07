from pprint import pprint

from lab_manager import LabManager


def main():
    # 테스트용 신규 VM의 SSH 호스트 키 허용
    manager = LabManager(trust_new_hosts=True)

    namespace = "lab-test"
    created = False

    try:
        # 실습 환경 생성
        print("\n=== Creating lab ===")
        result = manager.create_lab(namespace)
        created = True
        pprint(result)

        # 실습 환경 상태 조회
        print("\n=== Checking lab status ===")
        pprint(manager.get_lab_status(namespace))

        # 실습 환경 목록 조회
        print("\n=== Listing labs ===")
        pprint(manager.list_namespaces())

        # 직접 실습 환경을 확인할 수 있도록 유지
        input("\nPress Enter to delete the lab...")

    finally:
        if created:
            # 실습 환경 삭제
            print("\n=== Deleting lab ===")
            manager.delete_lab(namespace)


if __name__ == "__main__":
    main()
