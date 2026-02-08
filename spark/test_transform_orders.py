#!/usr/bin/env python3
"""
Spark Job 단독 테스트 스크립트
================================

DAG 없이 transform_orders.py를 직접 실행합니다.

사용법:
    # Poetry 환경에서 실행
    cd /home/pc/dev/fin/ecommerce-pipeline
    poetry run python spark/test_transform_orders.py

    # 또는 직접 Python으로 실행
    GOOGLE_APPLICATION_CREDENTIALS=/path/to/cred.json python spark/test_transform_orders.py
"""

import os
import sys
from pathlib import Path

# Add jobs directory to path
sys.path.insert(0, str(Path(__file__).parent / 'jobs'))

def test_transform_orders():
    """Transform orders job을 단독으로 실행"""

    # 1. Credential 설정 확인
    cred_path = os.getenv('GOOGLE_APPLICATION_CREDENTIALS')
    if not cred_path:
        print("⚠️  GOOGLE_APPLICATION_CREDENTIALS not set")
        cred_path = str(Path(__file__).parent.parent / 'cred' / 'ecommerse-sa.json')
        print(f"Using default: {cred_path}")
        os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = cred_path

    if not Path(cred_path).exists():
        print(f"❌ Credential file not found: {cred_path}")
        print("\n해결 방법:")
        print("1. 환경 변수 설정:")
        print("   export GOOGLE_APPLICATION_CREDENTIALS=/path/to/your-credentials.json")
        print("2. 또는 cred/ecommerse-sa.json 파일을 생성")
        sys.exit(1)

    print(f"✅ Using credentials: {cred_path}")
    print("")

    # 2. Import and run the job
    try:
        from jobs.transform_orders import main

        print("=" * 60)
        print("Starting Spark Job Test")
        print("=" * 60)
        print("")

        # Run the job
        main()

        print("")
        print("=" * 60)
        print("✅ Test completed successfully!")
        print("=" * 60)

    except Exception as e:
        print("")
        print("=" * 60)
        print(f"❌ Test failed: {e}")
        print("=" * 60)
        import traceback
        traceback.print_exc()
        sys.exit(1)

if __name__ == "__main__":
    test_transform_orders()
