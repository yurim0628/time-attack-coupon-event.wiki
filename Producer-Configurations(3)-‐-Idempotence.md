## 1. Kafka 버전 0.11 이전의 문제점

### **1-1. 정상 요청 (Good Request)**

- Producer가 Kafka로 메시지를 보냅니다.
- Kafka는 데이터를 수신한 후 로그에 Commit하고, ACK를 Producer에게 보냅니다.
- 데이터는 정확히 한 번 Commit되고 Producer도 ACK를 받아 "정상적으로 전송되었다."고 인식합니다.

![image](https://github.com/user-attachments/assets/b93ed67f-67a2-4e35-82fe-6b716260de16)

### **1-2. 중복 요청 (Duplicate Request)**

1. Producer가 Kafka로 메시지를 보내고 Kafka는 데이터를 Commit한 뒤 ACK를 보냅니다.
2. 하지만 네트워크 오류로 ACK가 Producer에게 도달하지 않습니다.
3. Producer는 메시지가 도달하지 않았다고 판단해 Retry 실행합니다.
4. Kafka는 재요청을 받아 동일한 데이터를 다시 Commit합니다.
5. Kafka는 중복 데이터를 Commit하고, Producer는 메시지를 한 번만 보냈다고 인식하게 됩니다.

## **2. Idempotent Producer**

### **2-1. Idempotent Request**

- Producer가 Kafka로 데이터를 보냅니다.
- Kafka는 데이터를 커밋하지만, ACK가 네트워크 오류로 인해 Producer에게 도달하지 않습니다.
- Producer는 ACK를 받지 못했으므로 데이터를 재전송(Retry)합니다.
- Kafka 버전 0.11 이상에서는 Retry 요청에 Produce Request ID가 포함됩니다.
    - 이 Produce Request ID는 각 메시지를 고유하게 식별하는 ID입니다.

![image](https://github.com/user-attachments/assets/909ae610-373d-4c8c-8843-678111b35ed1)

### **2-2. 중복 요청 감지**

- Kafka는 요청에 포함된 Produce Request ID를 기반으로, 해당 메시지가 이미 커밋되었는지 확인합니다.
- Kafka가 중복 요청임을 감지하면, 데이터를 중복으로 커밋하지 않고 ACK를 다시 전송합니다.
- Producer는 ACK를 받고, 메시지가 정상적으로 전송되었다고 인식합니다.

### 2-3. 결과

- Producer 관점: 메시지는 한 번만 전송된 것처럼 보이고, ACK를 한 번만 받으므로 메시지가 중복되지 않았다고 인식합니다.
- Kafka 관점: Produce Request ID를 활용해 중복 요청을 감지하고 중복 메시지를 방지합니다. 메시지가 한 번만 커밋되도록 보장합니다.

## 3. 설정

### **3-1. Idempotent Producer의 주요 설정**

1. `retries = Integer.MAX_VALUE`
    - Producer가 무한정 재시도할 수 있다는 의미입니다.
    - 메시지가 실패하더라도 계속해서 재시도하여 데이터 손실을 방지합니다.
2. `max.inflight.requests`
    - Kafka 버전에 따라 달라집니다.
        - Kafka 0.11 ~ 1.1 이하: `max.inflight.requests = 1`
            - 동시에 처리 가능한 요청을 1개로 제한하여, 메시지가 순서대로 커밋되도록 보장합니다.
        - Kafka 1.1 이상: `max.inflight.requests = 5`
            - 성능을 높이기 위해 동시에 최대 5개의 요청을 처리할 수 있도록 설정됩니다.
3. `acks=all`
    - 메시지가 Kafka 브로커의 모든 레플리카에 복제되었을 때만 ACK(확인 응답)가 반환됩니다.
    - 이 설정은 데이터 손실을 방지하기 위해 반드시 필요합니다.

### 3-2. 설정 방법

```java
producerProperties.put("enable.idempotence", true);
```