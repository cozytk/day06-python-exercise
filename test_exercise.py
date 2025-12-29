"""
Day 06: Kafka 기초 실습 테스트
"""

import pytest
from exercise import (
    TopicConfig,
    CleanupPolicy,
    AcksMode,
    AutoOffsetReset,
    ProducerConfig,
    ConsumerConfig,
    create_topic_config,
    validate_topic_config,
    calculate_partition,
    simulate_message_distribution,
    create_producer_config,
    create_consumer_config,
    assign_partitions_to_consumers,
    calculate_consumer_lag,
    serialize_message,
    deserialize_message,
)


class TestTopicConfig:
    """Part 1: 토픽 설정 테스트"""

    def test_create_topic_config_basic(self):
        """기본 토픽 설정 생성"""
        config = create_topic_config(
            name="test-topic",
            partitions=3,
            replication_factor=2
        )

        assert config.name == "test-topic"
        assert config.partitions == 3
        assert config.replication_factor == 2
        assert config.retention_ms is None
        assert config.cleanup_policy == CleanupPolicy.DELETE

    def test_create_topic_config_with_retention(self):
        """보관 기간 설정"""
        config = create_topic_config(
            name="logs",
            partitions=5,
            replication_factor=1,
            retention_hours=24
        )

        # 24시간 = 24 * 60 * 60 * 1000 = 86400000ms
        assert config.retention_ms == 86400000

    def test_create_topic_config_with_compaction(self):
        """압축 정책 설정"""
        config = create_topic_config(
            name="user-state",
            partitions=3,
            replication_factor=2,
            use_compaction=True
        )

        assert config.cleanup_policy == CleanupPolicy.COMPACT

    def test_validate_topic_config_valid(self):
        """유효한 설정 검증"""
        config = TopicConfig(
            name="valid-topic",
            partitions=3,
            replication_factor=2
        )

        result = validate_topic_config(config, broker_count=3)

        assert result["valid"] is True
        assert len(result["errors"]) == 0

    def test_validate_topic_config_empty_name(self):
        """빈 토픽 이름 에러"""
        config = TopicConfig(
            name="",
            partitions=3,
            replication_factor=1
        )

        result = validate_topic_config(config, broker_count=3)

        assert result["valid"] is False
        assert any("비어있을 수 없습니다" in e for e in result["errors"])

    def test_validate_topic_config_invalid_partitions(self):
        """잘못된 파티션 수"""
        config = TopicConfig(
            name="test",
            partitions=0,
            replication_factor=1
        )

        result = validate_topic_config(config, broker_count=3)

        assert result["valid"] is False
        assert any("1 이상" in e for e in result["errors"])

    def test_validate_topic_config_replication_exceeds_brokers(self):
        """브로커 수보다 큰 복제 계수"""
        config = TopicConfig(
            name="test",
            partitions=3,
            replication_factor=5
        )

        result = validate_topic_config(config, broker_count=3)

        assert result["valid"] is False
        assert any("브로커 수" in e for e in result["errors"])

    def test_validate_topic_config_warning_single_replica(self):
        """단일 복제본 경고"""
        config = TopicConfig(
            name="test",
            partitions=3,
            replication_factor=1
        )

        result = validate_topic_config(config, broker_count=3)

        assert result["valid"] is True
        assert any("데이터 손실" in w for w in result["warnings"])


class TestPartitionAssignment:
    """Part 2: 파티션 할당 테스트"""

    def test_calculate_partition_consistency(self):
        """같은 키는 항상 같은 파티션"""
        key = "user123"
        num_partitions = 10

        results = [calculate_partition(key, num_partitions) for _ in range(100)]

        assert all(r == results[0] for r in results)

    def test_calculate_partition_different_keys(self):
        """다른 키는 다른 파티션 가능성"""
        keys = ["user1", "user2", "user3", "user4", "user5"]
        num_partitions = 3

        partitions = set(calculate_partition(k, num_partitions) for k in keys)

        # 최소 2개 이상의 다른 파티션에 분배
        assert len(partitions) >= 2

    def test_calculate_partition_in_range(self):
        """파티션 번호는 유효 범위 내"""
        for i in range(100):
            partition = calculate_partition(f"key{i}", 5)
            assert 0 <= partition < 5

    def test_simulate_message_distribution(self):
        """메시지 분배 시뮬레이션"""
        messages = [
            {"key": "user1", "value": "event1"},
            {"key": "user2", "value": "event2"},
            {"key": "user1", "value": "event3"},
            {"key": "user3", "value": "event4"},
        ]

        distribution = simulate_message_distribution(messages, 3)

        # 3개 파티션 모두 존재
        assert all(p in distribution for p in range(3))

        # 총 메시지 수 확인
        total = sum(len(msgs) for msgs in distribution.values())
        assert total == 4

        # 같은 키의 메시지는 같은 파티션
        user1_partitions = set()
        for partition, msgs in distribution.items():
            for msg in msgs:
                if msg["key"] == "user1":
                    user1_partitions.add(partition)

        assert len(user1_partitions) == 1


class TestProducerConfig:
    """Part 3: Producer 설정 테스트"""

    def test_create_producer_config_fast(self):
        """빠른 모드 설정"""
        config = create_producer_config(
            servers=["localhost:9092"],
            reliability="fast"
        )

        assert config.acks == AcksMode.NONE
        assert config.retries == 0

    def test_create_producer_config_balanced(self):
        """균형 모드 설정"""
        config = create_producer_config(
            servers=["localhost:9092"],
            reliability="balanced"
        )

        assert config.acks == AcksMode.LEADER
        assert config.retries == 1

    def test_create_producer_config_safe(self):
        """안전 모드 설정"""
        config = create_producer_config(
            servers=["localhost:9092"],
            reliability="safe"
        )

        assert config.acks == AcksMode.ALL
        assert config.retries == 3

    def test_create_producer_config_batching(self):
        """배칭 활성화"""
        config = create_producer_config(
            servers=["localhost:9092"],
            enable_batching=True
        )

        assert config.linger_ms == 100

    def test_create_producer_config_no_batching(self):
        """배칭 비활성화"""
        config = create_producer_config(
            servers=["localhost:9092"],
            enable_batching=False
        )

        assert config.linger_ms == 0


class TestConsumerConfig:
    """Part 4: Consumer 설정 테스트"""

    def test_create_consumer_config_default(self):
        """기본 설정"""
        config = create_consumer_config(
            servers=["localhost:9092"],
            group_id="my-group"
        )

        assert config.group_id == "my-group"
        assert config.auto_offset_reset == AutoOffsetReset.LATEST
        assert config.enable_auto_commit is True

    def test_create_consumer_config_from_beginning(self):
        """처음부터 읽기"""
        config = create_consumer_config(
            servers=["localhost:9092"],
            group_id="my-group",
            read_from_beginning=True
        )

        assert config.auto_offset_reset == AutoOffsetReset.EARLIEST

    def test_create_consumer_config_manual_commit(self):
        """수동 커밋"""
        config = create_consumer_config(
            servers=["localhost:9092"],
            group_id="my-group",
            manual_commit=True
        )

        assert config.enable_auto_commit is False


class TestConsumerGroup:
    """Part 5: Consumer Group 테스트"""

    def test_assign_partitions_equal_distribution(self):
        """균등 분배 (6파티션, 3컨슈머)"""
        assignment = assign_partitions_to_consumers(
            partitions=[0, 1, 2, 3, 4, 5],
            consumers=["c1", "c2", "c3"]
        )

        # 각 컨슈머가 2개씩 할당
        assert len(assignment["c1"]) == 2
        assert len(assignment["c2"]) == 2
        assert len(assignment["c3"]) == 2

        # 모든 파티션이 할당됨
        all_partitions = []
        for parts in assignment.values():
            all_partitions.extend(parts)
        assert sorted(all_partitions) == [0, 1, 2, 3, 4, 5]

    def test_assign_partitions_unequal_distribution(self):
        """불균등 분배 (5파티션, 3컨슈머)"""
        assignment = assign_partitions_to_consumers(
            partitions=[0, 1, 2, 3, 4],
            consumers=["c1", "c2", "c3"]
        )

        # 총 5개 파티션을 3명이 나눔 (2, 2, 1)
        counts = [len(parts) for parts in assignment.values()]
        assert sum(counts) == 5
        assert 2 in counts
        assert 1 in counts

    def test_assign_partitions_empty_consumers(self):
        """컨슈머가 없는 경우"""
        assignment = assign_partitions_to_consumers(
            partitions=[0, 1, 2],
            consumers=[]
        )

        assert assignment == {}

    def test_assign_partitions_more_consumers_than_partitions(self):
        """파티션보다 컨슈머가 많은 경우"""
        assignment = assign_partitions_to_consumers(
            partitions=[0, 1],
            consumers=["c1", "c2", "c3", "c4"]
        )

        # 일부 컨슈머는 파티션을 받지 못함
        non_empty = [c for c, p in assignment.items() if len(p) > 0]
        assert len(non_empty) == 2

    def test_calculate_consumer_lag_healthy(self):
        """LAG 없음 (healthy)"""
        result = calculate_consumer_lag(
            current_offsets={0: 100, 1: 200, 2: 150},
            end_offsets={0: 100, 1: 200, 2: 150}
        )

        assert result["total_lag"] == 0
        assert result["status"] == "healthy"

    def test_calculate_consumer_lag_warning(self):
        """LAG 존재 (warning)"""
        result = calculate_consumer_lag(
            current_offsets={0: 90, 1: 190, 2: 140},
            end_offsets={0: 100, 1: 200, 2: 150}
        )

        assert result["total_lag"] == 30
        assert result["partitions"][0] == 10
        assert result["status"] == "warning"

    def test_calculate_consumer_lag_critical(self):
        """큰 LAG (critical)"""
        result = calculate_consumer_lag(
            current_offsets={0: 0, 1: 0},
            end_offsets={0: 1000, 1: 500}
        )

        assert result["total_lag"] == 1500
        assert result["status"] == "critical"


class TestSerialization:
    """Part 6: 직렬화 테스트"""

    def test_serialize_message_with_key(self):
        """키가 있는 메시지 직렬화"""
        result = serialize_message(
            key="user123",
            value={"event": "login", "timestamp": 12345}
        )

        assert result["key"] == b"user123"
        assert b"login" in result["value"]
        assert b"timestamp" in result["value"]

    def test_serialize_message_without_key(self):
        """키가 없는 메시지 직렬화"""
        result = serialize_message(
            key=None,
            value={"data": "test"}
        )

        assert result["key"] is None
        assert b"test" in result["value"]

    def test_deserialize_message_with_key(self):
        """키가 있는 메시지 역직렬화"""
        result = deserialize_message(
            key=b"user123",
            value=b'{"event": "login"}'
        )

        assert result["key"] == "user123"
        assert result["value"]["event"] == "login"

    def test_deserialize_message_without_key(self):
        """키가 없는 메시지 역직렬화"""
        result = deserialize_message(
            key=None,
            value=b'{"data": "test"}'
        )

        assert result["key"] is None
        assert result["value"]["data"] == "test"

    def test_serialize_deserialize_roundtrip(self):
        """직렬화-역직렬화 왕복"""
        original_key = "my-key"
        original_value = {"name": "John", "age": 30}

        serialized = serialize_message(original_key, original_value)
        deserialized = deserialize_message(
            serialized["key"],
            serialized["value"]
        )

        assert deserialized["key"] == original_key
        assert deserialized["value"] == original_value


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
