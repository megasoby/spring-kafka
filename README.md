# 🚀 Spring Kafka Platform with KRaft

완전히 동작하는 Kafka 메시지 플랫폼 (Docker + KRaft Mode + Spring Boot)

## 📋 목차
- [프로젝트 개요](#프로젝트-개요)
- [기술 스택](#기술-스택)
- [시작하기](#시작하기)
- [API 사용법](#api-사용법)
- [테스트](#테스트)
- [아키텍처](#아키텍처)

---

## 프로젝트 개요

이 프로젝트는 **Apache Kafka 4.1+** (KRaft 모드)를 사용한 완전한 메시징 플랫폼입니다.
- ✅ **Zookeeper 불필요** (KRaft 모드 사용)
- ✅ **Producer/Consumer** 구현
- ✅ **REST API** 제공
- ✅ **Kafka UI** 포함 (웹 기반 관리)
- ✅ **Docker Compose** 기반 간편 설치

---

## 기술 스택

### Backend
- **Java 17**
- **Spring Boot 3.2.0**
- **Spring Kafka**
- **Lombok**
- **Maven**

### Infrastructure
- **Apache Kafka 4.1+** (KRaft Mode)
- **Docker & Docker Compose**
- **Kafka UI** (Provectus)

---

## 시작하기

### 1️⃣ 사전 요구사항

- Java 17 이상
- Docker & Docker Compose
- Maven 3.6+

### 2️⃣ Kafka 실행 (Docker)

```bash
# Kafka 컨테이너 시작
docker-compose up -d

# 로그 확인
docker-compose logs -f kafka

# 상태 확인
docker-compose ps
```

**접속 정보:**
- Kafka Broker: `localhost:9092`
- Kafka UI: `http://localhost:8090`

### 3️⃣ Spring Boot 애플리케이션 실행

```bash
# 의존성 설치 및 빌드
mvn clean install

# 애플리케이션 실행
mvn spring-boot:run
```

**애플리케이션 접속:**
- REST API: `http://localhost:8082`
- Health Check: `http://localhost:8082/api/kafka/health`

---

## API 사용법

### 🔹 Health Check

```bash
curl http://localhost:8082/api/kafka/health
```

**응답:**
```
Kafka Producer/Consumer is running!
```

### 🔹 메시지 전송 (비동기)

```bash
curl -X POST http://localhost:8082/api/kafka/send \
  -H "Content-Type: application/json" \
  -d '{
    "content": "안녕하세요, Kafka 테스트입니다!",
    "sender": "송그랜트",
    "type": "GREETING"
  }'
```

**응답:**
```
Message sent successfully: 550e8400-e29b-41d4-a716-446655440000
```

### 🔹 메시지 전송 (동기)

```bash
curl -X POST http://localhost:8082/api/kafka/send-sync \
  -H "Content-Type: application/json" \
  -d '{
    "content": "동기 방식 메시지 전송",
    "sender": "웬즈데이",
    "type": "NOTIFICATION"
  }'
```

### 🔹 여러 메시지 연속 전송 (테스트용)

```bash
for i in {1..10}; do
  curl -X POST http://localhost:8082/api/kafka/send \
    -H "Content-Type: application/json" \
    -d "{
      \"content\": \"테스트 메시지 $i\",
      \"sender\": \"송그랜트\",
      \"type\": \"TEST\"
    }"
  echo ""
done
```

---

## 테스트

### 1️⃣ Kafka 동작 확인

Kafka UI로 접속: `http://localhost:8090`

확인 사항:
- ✅ Broker 상태
- ✅ Topic 목록 (`message-topic`, `notification-topic`)
- ✅ 메시지 전송/수신 내역

### 2️⃣ Consumer 로그 확인

Spring Boot 애플리케이션 콘솔에서 다음과 같은 로그 확인:

```
==================== MESSAGE CONSUMED ====================
Partition: 0
Offset: 42
Message ID: 550e8400-e29b-41d4-a716-446655440000
Content: 안녕하세요, Kafka 테스트입니다!
Sender: 송그랜트
Type: GREETING
Timestamp: 2025-12-12T10:30:45.123
==========================================================
```

### 3️⃣ 직접 Kafka CLI 테스트 (옵션)

```bash
# Kafka 컨테이너 접속
docker exec -it kafka bash

# Topic 목록 조회
kafka-topics.sh --bootstrap-server localhost:9092 --list

# Topic 상세 정보
kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic message-topic

# Consumer로 메시지 확인
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic message-topic --from-beginning
```

---

## 아키텍처

### 📐 시스템 구성도

```
┌─────────────────┐
│   Client/User   │
└────────┬────────┘
         │ HTTP Request
         ▼
┌─────────────────────┐
│  Spring Boot App    │
│  (Port: 8081)       │
│                     │
│  ┌───────────────┐  │
│  │ REST API      │  │
│  │ Controller    │  │
│  └───────┬───────┘  │
│          │          │
│  ┌───────▼───────┐  │
│  │   Producer    │  │
│  └───────┬───────┘  │
└──────────┼──────────┘
           │
           ▼
┌─────────────────────┐
│   Kafka Broker      │
│   (KRaft Mode)      │
│   Port: 9092        │
└──────────┬──────────┘
           │
           ▼
┌─────────────────────┐
│   Spring Boot App   │
│                     │
│  ┌───────────────┐  │
│  │   Consumer    │  │
│  └───────┬───────┘  │
│          │          │
│  ┌───────▼───────┐  │
│  │  Business     │  │
│  │  Logic        │  │
│  └───────────────┘  │
└─────────────────────┘
```

### 🔧 주요 컴포넌트

#### 1. **KafkaMessageProducer**
- 메시지를 Kafka 토픽으로 전송
- 비동기/동기 전송 지원
- 전송 결과 로깅

#### 2. **KafkaMessageConsumer**
- Kafka 토픽에서 메시지 수신
- 병렬 처리 (3개 스레드)
- 수동 커밋 (Manual Acknowledgment)
- 에러 핸들링

#### 3. **KafkaController**
- REST API 엔드포인트 제공
- 메시지 전송 요청 처리

#### 4. **Configuration**
- `KafkaTopicConfig`: 토픽 자동 생성
- `KafkaConsumerConfig`: Consumer 상세 설정

---

## 설정 정보

### application.yml

```yaml
spring:
  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: StringSerializer
      value-serializer: JsonSerializer
      acks: all
    consumer:
      group-id: spring-kafka-group
      auto-offset-reset: earliest
      enable-auto-commit: false

server:
  port: 8082

kafka:
  topics:
    message-topic: message-topic
    notification-topic: notification-topic
```

---

## 문제 해결

### ❌ Kafka 연결 실패

```bash
# Kafka 컨테이너 상태 확인
docker-compose ps

# Kafka 로그 확인
docker-compose logs kafka

# Kafka 재시작
docker-compose restart kafka
```

### ❌ 포트 충돌

- Kafka: 9092, 9093
- Kafka UI: 8090
- Spring Boot: 8082

포트가 사용 중이면 `docker-compose.yml` 또는 `application.yml`에서 변경

### ❌ 메시지 수신 안됨

1. Consumer Group 확인
2. Topic 파티션 상태 확인
3. 애플리케이션 로그 확인

---

## 정리

```bash
# Kafka 중지
docker-compose down

# 볼륨까지 완전 삭제 (데이터 초기화)
docker-compose down -v
```

---

## 📝 라이센스

MIT License

---

## 👨‍💻 만든 이

**송그랜트 & 웬즈데이**

궁금한 점이나 문제가 있으면 언제든 연락주세요! 🚀

