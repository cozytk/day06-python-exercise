"""
Day 06: Kafka 기초 실습
========================
이 실습에서는 Kafka의 핵심 개념을 코드로 이해합니다.
- 토픽 설정 이해
- Producer 설정 이해
- Consumer 설정 이해
- 메시지 키/값 구조

주의: 실제 Kafka 연결 없이 개념 이해를 위한 실습입니다.
"""

from dataclasses import dataclass
from typing import Dict, List, Optional, Any
from enum import Enum
import hashlib
import json


# ============================================================
# Part 1: Kafka 토픽 설정
# ============================================================

class CleanupPolicy(Enum):
    """토픽 정리 정책"""
    DELETE = "delete"    # 오래된 메시지 삭제
    COMPACT = "compact"  # 키 기반 최신값만 유지


@dataclass
class TopicConfig:
    """Kafka 토픽 설정 클래스"""
    name: str
    partitions: int
    replication_factor: int
    retention_ms: Optional[int] = None  # 메시지 보관 기간 (밀리초)
    cleanup_policy: CleanupPolicy = CleanupPolicy.DELETE


def create_topic_config(
    name: str,
    partitions: int,
    replication_factor: int,
    retention_hours: Optional[int] = None,
    use_compaction: bool = False
) -> TopicConfig:
    """
    토픽 설정을 생성합니다.

    Args:
        name: 토픽 이름
        partitions: 파티션 수
        replication_factor: 복제 계수
        retention_hours: 메시지 보관 기간 (시간 단위, None이면 기본값)
        use_compaction: 압축 정책 사용 여부

    Returns:
        TopicConfig 객체
    """
    # retention_hours를 밀리초로 변환 (1시간 = 3600000ms)
    retention_ms = retention_hours * 3600000 if retention_hours else None

    # use_compaction에 따라 cleanup_policy 결정
    cleanup_policy = CleanupPolicy.COMPACT if use_compaction else CleanupPolicy.DELETE

    return TopicConfig(
        name=name,
        partitions=partitions,
        replication_factor=replication_factor,
        retention_ms=retention_ms,
        cleanup_policy=cleanup_policy
    )


def validate_topic_config(config: TopicConfig, broker_count: int) -> Dict[str, Any]:
    """
    토픽 설정의 유효성을 검사합니다.

    Args:
        config: 검사할 토픽 설정
        broker_count: 클러스터의 브로커 수

    Returns:
        {
            "valid": bool,
            "errors": List[str],
            "warnings": List[str]
        }
    """
    errors = []
    warnings = []

    # 토픽 이름 검증 (빈 문자열이면 안됨)
    if not config.name:
        errors.append("토픽 이름은 비어있을 수 없습니다")

    # 파티션 수 검증 (1 이상이어야 함)
    if config.partitions < 1:
        errors.append("파티션 수는 1 이상이어야 합니다")

    # 복제 계수 검증 (브로커 수보다 클 수 없음)
    if config.replication_factor > broker_count:
        errors.append(f"복제 계수({config.replication_factor})가 브로커 수({broker_count})보다 큽니다")

    # 복제 계수 권장사항 (1이면 경고)
    if config.replication_factor == 1:
        warnings.append("복제 계수가 1이면 데이터 손실 위험이 있습니다")

    return {
        "valid": len(errors) == 0,
        "errors": errors,
        "warnings": warnings
    }


# ============================================================
# Part 2: 파티션 할당 시뮬레이션
# ============================================================

def calculate_partition(key: str, num_partitions: int) -> int:
    """
    키를 기반으로 파티션 번호를 계산합니다.
    Kafka의 기본 파티셔너와 유사한 방식으로 구현합니다.

    Args:
        key: 메시지 키
        num_partitions: 총 파티션 수

    Returns:
        파티션 번호 (0부터 시작)
    """
    # 키의 해시값 계산
    hash_hex = hashlib.md5(key.encode()).hexdigest()
    hash_int = int(hash_hex, 16)

    # 파티션 수로 나눈 나머지 반환
    return hash_int % num_partitions


def simulate_message_distribution(
    messages: List[Dict[str, str]],
    num_partitions: int
) -> Dict[int, List[Dict[str, str]]]:
    """
    메시지들이 파티션에 어떻게 분배되는지 시뮬레이션합니다.

    Args:
        messages: [{"key": "...", "value": "..."}] 형태의 메시지 리스트
        num_partitions: 파티션 수

    Returns:
        {partition_number: [messages...]} 형태의 딕셔너리
    """
    # 각 파티션별 메시지 리스트 초기화
    distribution = {i: [] for i in range(num_partitions)}

    # 각 메시지의 키로 파티션 계산
    for message in messages:
        partition = calculate_partition(message["key"], num_partitions)
        distribution[partition].append(message)

    return distribution


# ============================================================
# Part 3: Producer 설정
# ============================================================

class AcksMode(Enum):
    """Producer의 acks 설정"""
    NONE = "0"       # 응답 대기 안함 (가장 빠름, 위험)
    LEADER = "1"     # 리더만 확인 (기본값)
    ALL = "all"      # 모든 ISR 확인 (가장 안전)


@dataclass
class ProducerConfig:
    """Kafka Producer 설정"""
    bootstrap_servers: List[str]
    acks: AcksMode = AcksMode.LEADER
    batch_size: int = 16384          # 배치 크기 (bytes)
    linger_ms: int = 0               # 배치 대기 시간 (ms)
    compression_type: str = "none"   # 압축 방식
    retries: int = 0                 # 재시도 횟수


def create_producer_config(
    servers: List[str],
    reliability: str = "balanced",
    enable_batching: bool = False
) -> ProducerConfig:
    """
    사용 목적에 맞는 Producer 설정을 생성합니다.

    Args:
        servers: 브로커 서버 목록
        reliability: "fast" (빠름), "balanced" (균형), "safe" (안전)
        enable_batching: 배칭 활성화 여부

    Returns:
        ProducerConfig 객체
    """
    # TODO: reliability에 따른 acks 설정
    # "fast" -> NONE, "balanced" -> LEADER, "safe" -> ALL
    if reliability == "fast":
        acks = None  # TODO
        retries = None  # TODO: 0
    elif reliability == "safe":
        acks = None  # TODO
        retries = None  # TODO: 3
    else:  # balanced
        acks = None  # TODO
        retries = None  # TODO: 1

    # TODO: enable_batching에 따른 설정
    # True면 linger_ms=100, False면 linger_ms=0
    linger_ms = None  # TODO

    return ProducerConfig(
        bootstrap_servers=servers,
        acks=acks,
        linger_ms=linger_ms,
        retries=retries
    )


# ============================================================
# Part 4: Consumer 설정
# ============================================================

class AutoOffsetReset(Enum):
    """Consumer 시작 위치"""
    EARLIEST = "earliest"  # 처음부터
    LATEST = "latest"      # 최신부터


@dataclass
class ConsumerConfig:
    """Kafka Consumer 설정"""
    bootstrap_servers: List[str]
    group_id: str
    auto_offset_reset: AutoOffsetReset = AutoOffsetReset.LATEST
    enable_auto_commit: bool = True
    auto_commit_interval_ms: int = 5000
    max_poll_records: int = 500


def create_consumer_config(
    servers: List[str],
    group_id: str,
    read_from_beginning: bool = False,
    manual_commit: bool = False
) -> ConsumerConfig:
    """
    Consumer 설정을 생성합니다.

    Args:
        servers: 브로커 서버 목록
        group_id: Consumer Group ID
        read_from_beginning: 처음부터 읽을지 여부
        manual_commit: 수동 커밋 사용 여부

    Returns:
        ConsumerConfig 객체
    """
    # TODO: read_from_beginning에 따라 auto_offset_reset 설정
    # True면 EARLIEST, False면 LATEST
    auto_offset_reset = None  # TODO

    # TODO: manual_commit에 따라 enable_auto_commit 설정
    # manual_commit이 True면 auto_commit은 False
    enable_auto_commit = None  # TODO

    return ConsumerConfig(
        bootstrap_servers=servers,
        group_id=group_id,
        auto_offset_reset=auto_offset_reset,
        enable_auto_commit=enable_auto_commit
    )


# ============================================================
# Part 5: Consumer Group과 파티션 할당
# ============================================================

def assign_partitions_to_consumers(
    partitions: List[int],
    consumers: List[str]
) -> Dict[str, List[int]]:
    """
    파티션을 Consumer들에게 할당합니다 (Range 방식 시뮬레이션).

    Range 할당 방식:
    - 파티션을 정렬하고 Consumer를 정렬
    - 각 Consumer에게 연속된 파티션을 할당

    Args:
        partitions: 파티션 번호 리스트 (예: [0, 1, 2, 3, 4, 5])
        consumers: Consumer ID 리스트 (예: ["c1", "c2", "c3"])

    Returns:
        {consumer_id: [assigned_partitions]} 형태

    예시:
        partitions=[0,1,2,3,4,5], consumers=["c1","c2","c3"]
        → {"c1": [0,1], "c2": [2,3], "c3": [4,5]}
    """
    if not consumers:
        return {}

    # TODO: 파티션과 컨슈머 정렬
    sorted_partitions = None  # TODO
    sorted_consumers = None  # TODO

    # TODO: 각 컨슈머에게 할당할 파티션 수 계산
    # 힌트: 파티션 수 / 컨슈머 수 (몫과 나머지 활용)
    num_partitions = len(sorted_partitions)
    num_consumers = len(sorted_consumers)
    partitions_per_consumer = None  # TODO: 기본 할당량
    extra_partitions = None  # TODO: 나머지 (앞쪽 컨슈머에 1개씩 추가 할당)

    # TODO: 각 컨슈머에게 파티션 할당
    assignment = {}
    partition_index = 0

    for i, consumer in enumerate(sorted_consumers):
        # 앞쪽 컨슈머들은 extra 파티션을 1개씩 더 받음
        count = partitions_per_consumer + (1 if i < extra_partitions else 0)
        # TODO: consumer에게 partition_index부터 count개 할당
        assignment[consumer] = None  # TODO
        partition_index += count

    return assignment


def calculate_consumer_lag(
    current_offsets: Dict[int, int],
    end_offsets: Dict[int, int]
) -> Dict[str, Any]:
    """
    Consumer의 LAG을 계산합니다.

    Args:
        current_offsets: {partition: current_offset} - 현재 처리 위치
        end_offsets: {partition: end_offset} - 파티션 끝 위치

    Returns:
        {
            "partitions": {partition: lag},
            "total_lag": int,
            "status": "healthy" | "warning" | "critical"
        }
    """
    # TODO: 각 파티션별 LAG 계산
    partition_lags = {}
    for partition in current_offsets:
        # LAG = end_offset - current_offset
        lag = None  # TODO
        partition_lags[partition] = lag

    # TODO: 전체 LAG 계산
    total_lag = None  # TODO: 모든 파티션 LAG 합계

    # TODO: 상태 판단
    # total_lag == 0: "healthy"
    # total_lag < 1000: "warning"
    # total_lag >= 1000: "critical"
    status = None  # TODO

    return {
        "partitions": partition_lags,
        "total_lag": total_lag,
        "status": status
    }


# ============================================================
# Part 6: 메시지 직렬화/역직렬화
# ============================================================

def serialize_message(key: Any, value: Any) -> Dict[str, bytes]:
    """
    메시지를 바이트로 직렬화합니다.

    Args:
        key: 메시지 키 (문자열 또는 None)
        value: 메시지 값 (딕셔너리)

    Returns:
        {"key": bytes or None, "value": bytes}
    """
    # TODO: key 직렬화 (문자열 -> bytes, None은 그대로)
    # 힌트: key.encode('utf-8') if key else None
    serialized_key = None  # TODO

    # TODO: value 직렬화 (딕셔너리 -> JSON -> bytes)
    # 힌트: json.dumps(value).encode('utf-8')
    serialized_value = None  # TODO

    return {
        "key": serialized_key,
        "value": serialized_value
    }


def deserialize_message(key: Optional[bytes], value: bytes) -> Dict[str, Any]:
    """
    바이트 메시지를 역직렬화합니다.

    Args:
        key: 직렬화된 키 (bytes 또는 None)
        value: 직렬화된 값 (bytes)

    Returns:
        {"key": str or None, "value": dict}
    """
    # TODO: key 역직렬화 (bytes -> 문자열, None은 그대로)
    # 힌트: key.decode('utf-8') if key else None
    deserialized_key = None  # TODO

    # TODO: value 역직렬화 (bytes -> JSON -> 딕셔너리)
    # 힌트: json.loads(value.decode('utf-8'))
    deserialized_value = None  # TODO

    return {
        "key": deserialized_key,
        "value": deserialized_value
    }


# ============================================================
# 실행 예시 (테스트용)
# ============================================================

if __name__ == "__main__":
    print("=" * 60)
    print("Kafka 기초 실습")
    print("=" * 60)

    # Part 1: 토픽 설정
    print("\n[Part 1] 토픽 설정 테스트")
    config = create_topic_config(
        name="user-events",
        partitions=3,
        replication_factor=2,
        retention_hours=24,
        use_compaction=False
    )
    print(f"토픽: {config.name}")
    print(f"파티션: {config.partitions}")
    print(f"복제계수: {config.replication_factor}")
    print(f"보관기간: {config.retention_ms}ms")

    # Part 2: 파티션 할당
    print("\n[Part 2] 파티션 분배 테스트")
    messages = [
        {"key": "user001", "value": "login"},
        {"key": "user002", "value": "purchase"},
        {"key": "user001", "value": "logout"},
        {"key": "user003", "value": "signup"},
    ]
    distribution = simulate_message_distribution(messages, 3)
    for partition, msgs in distribution.items():
        print(f"파티션 {partition}: {len(msgs)}개 메시지")

    # Part 5: Consumer Group
    print("\n[Part 5] 파티션 할당 테스트")
    assignment = assign_partitions_to_consumers(
        partitions=[0, 1, 2, 3, 4, 5],
        consumers=["consumer-1", "consumer-2", "consumer-3"]
    )
    for consumer, parts in assignment.items():
        print(f"{consumer}: 파티션 {parts}")

    print("\n" + "=" * 60)
    print("실습 완료! pytest로 테스트를 실행하세요.")
    print("=" * 60)
