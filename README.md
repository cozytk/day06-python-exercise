# Day 06 실습: Kafka 기초 개념

## 🎯 이 실습을 완료하면?

이 실습을 통해 다음 역량을 갖추게 됩니다:

| 배우는 것 | 실무 활용 |
|----------|----------|
| 토픽 설정 (파티션, 복제, 보관정책) | Kafka 토픽 설계 |
| 파티션 할당 알고리즘 | 메시지 순서 보장 이해 |
| Producer 설정 (acks, 배치) | 메시지 전송 신뢰성 |
| Consumer 설정 (offset, commit) | 메시지 처리 보장 |
| Consumer Group과 LAG | 모니터링 및 장애 대응 |
| 메시지 직렬화/역직렬화 | 데이터 포맷 설계 |

> 💡 **실제 Kafka 연결 없이** 개념을 코드로 이해하는 실습입니다!

---

## 📚 사전 준비

Day01~Day05 실습을 완료했다면 Git과 Docker가 이미 설치되어 있습니다.

```bash
# 확인
git --version
docker --version
```

> ⚠️ **중요**: Docker Desktop이 **실행 중**이어야 합니다!

---

## 🚀 Step by Step 실습 가이드

### Step 1: 저장소 Fork & Clone

```bash
# YOUR_USERNAME을 본인의 GitHub 사용자명으로 변경
git clone https://github.com/YOUR_USERNAME/day06-python-exercise.git
cd day06-python-exercise
```

### Step 2: 현재 상태 확인

```bash
docker compose run --rm test
```

31개 테스트가 모두 **FAILED**로 나오는 것이 정상입니다!

### Step 3: 단계별 구현하기

| 순서 | 함수명 | 테스트 명령어 |
|------|--------|-------------|
| **Part 1: 토픽 설정** | | |
| 1 | `create_topic_config` | `docker compose run --rm test pytest test_exercise.py::TestTopicConfig::test_create_topic_config_basic -v` |
| 2 | `validate_topic_config` | `docker compose run --rm test pytest test_exercise.py::TestTopicConfig::test_validate_topic_config_valid -v` |
| **Part 2: 파티션 할당** | | |
| 3 | `calculate_partition` | `docker compose run --rm test pytest test_exercise.py::TestPartitionAssignment::test_calculate_partition_consistency -v` |
| 4 | `simulate_message_distribution` | `docker compose run --rm test pytest test_exercise.py::TestPartitionAssignment::test_simulate_message_distribution -v` |
| **Part 3: Producer 설정** | | |
| 5 | `create_producer_config` | `docker compose run --rm test pytest test_exercise.py::TestProducerConfig -v` |
| **Part 4: Consumer 설정** | | |
| 6 | `create_consumer_config` | `docker compose run --rm test pytest test_exercise.py::TestConsumerConfig -v` |
| **Part 5: Consumer Group** | | |
| 7 | `assign_partitions_to_consumers` | `docker compose run --rm test pytest test_exercise.py::TestConsumerGroup::test_assign_partitions_equal_distribution -v` |
| 8 | `calculate_consumer_lag` | `docker compose run --rm test pytest test_exercise.py::TestConsumerGroup::test_calculate_consumer_lag_healthy -v` |
| **Part 6: 직렬화** | | |
| 9 | `serialize_message` | `docker compose run --rm test pytest test_exercise.py::TestSerialization::test_serialize_message_with_key -v` |
| 10 | `deserialize_message` | `docker compose run --rm test pytest test_exercise.py::TestSerialization::test_deserialize_message_with_key -v` |

### Step 4: 전체 테스트 통과 확인

```bash
docker compose run --rm test
```

**31 passed**가 나오면 성공!

### Step 5: GitHub에 Push

```bash
git add .
git commit -m "feat: 모든 함수 구현 완료"
git push origin main
```

---

## 💡 막혔을 때는?

각 단계별로 정답이 포함된 브랜치가 준비되어 있습니다:

| 브랜치 | 포함된 함수 |
|--------|-----------|
| `base` | 빈칸 상태 (시작점) |
| `step-1` | Part 1-2: 토픽 설정 + 파티션 할당 |
| `step-2` | + Part 3-4: Producer + Consumer 설정 |
| `step-3` | + Part 5: Consumer Group |
| `step-4` | + Part 6: 직렬화 (완성) |
| `main` | 모든 함수 완성 |

### 정답 확인 방법

```bash
# step-1에서 추가된 코드 확인
git diff base step-1 -- exercise.py
```

---

## 📝 Kafka 개념 힌트

### 토픽 설정
```python
# 보관 기간: 시간 → 밀리초 변환
retention_ms = retention_hours * 3600000 if retention_hours else None

# 정리 정책
cleanup_policy = CleanupPolicy.COMPACT if use_compaction else CleanupPolicy.DELETE
```

### 파티션 할당
```python
# 키 기반 파티션 계산 (Kafka 기본 파티셔너와 유사)
hash_hex = hashlib.md5(key.encode()).hexdigest()
partition = int(hash_hex, 16) % num_partitions
```

### Producer 신뢰성 설정
```python
# acks 설정에 따른 신뢰성
"fast"     → AcksMode.NONE   (가장 빠름, 유실 가능)
"balanced" → AcksMode.LEADER (기본값)
"safe"     → AcksMode.ALL    (가장 안전, 느림)
```

### Consumer LAG 계산
```python
# LAG = 아직 처리하지 않은 메시지 수
lag = end_offset - current_offset
# 상태: 0이면 healthy, 1000 미만이면 warning, 1000 이상이면 critical
```

---

## 🐳 Docker 명령어 모음

| 명령어 | 설명 |
|--------|------|
| `docker compose run --rm test` | 전체 테스트 실행 |
| `docker compose run --rm test pytest test_exercise.py::TestTopicConfig -v` | 특정 테스트 클래스만 실행 |
| `docker compose run --rm shell` | Python 대화형 셸 (디버깅용) |

---

## ⚠️ 자주 발생하는 오류

### "TypeError: unsupported operand type(s)"

**원인**: retention_hours가 None인데 연산 시도

**해결**: 조건문으로 None 체크
```python
retention_ms = retention_hours * 3600000 if retention_hours else None
```

### "KeyError: 'key'"

**원인**: 딕셔너리에서 키 접근 오류

**해결**: message["key"]로 정확하게 접근

### "AssertionError: 파티션 범위 초과"

**원인**: 모듈러 연산 결과가 범위를 벗어남

**해결**: `hash_int % num_partitions` 사용

---

## 📁 파일 구조

```
day06-python-exercise/
├── README.md              # 이 파일 (실습 가이드)
├── exercise.py            # 🎯 빈칸 채우기 대상
├── test_exercise.py       # 테스트 코드 (수정 금지)
├── requirements.txt       # Python 패키지 목록
├── Dockerfile             # Docker 이미지 설정
├── docker-compose.yml     # Docker 서비스 설정
└── .github/workflows/test.yml
```

---

## 🎉 실습 완료 체크리스트

- [ ] 모든 31개 테스트 통과
- [ ] GitHub에 Push 완료
- [ ] GitHub Actions에서 ✅ 확인

**Day 06 완료! Kafka의 핵심 개념을 이해했습니다!** 🚀
