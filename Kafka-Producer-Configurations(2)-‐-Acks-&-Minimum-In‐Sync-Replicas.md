## **1. Acks 옵션**
### **1-1. a**cks=0 (No Acks)
![image](https://github.com/user-attachments/assets/91317737-5de0-43c2-8470-7f5577a1b86a)
- Producer는 데이터를 전송한 후 브로커로부터 확인을 요청하지 않습니다.
- 브로커가 오프라인 상태이거나 예외가 발생해도 데이터 손실이 발생할 수 있습니다.
- 데이터 손실을 허용할 수 있는 경우(예: Metrics Collection, Log Collection)에 적합합니다.

### 1-2. acks=1 (Leader Acks)
![image](https://github.com/user-attachments/assets/49062c7d-d7e0-47d6-a999-99309c926f04)
- Producer는 리더 브로커로부터의 확인만 요청합니다.
- 리더 브로커가 데이터를 수신한 시점에 응답을 반환하며, 레플리카에 데이터가 복제되지 않아도 완료로 간주합니다.
- 리더 브로커가 오프라인이 되거나 복제가 완료되지 않은 경우 데이터 손실 가능성이 존재합니다.

### 1-3. Acks = All & Minimum In-Sync Replicas (Replicas Acks)
![image](https://github.com/user-attachments/assets/4710edcf-0014-4d78-8c9a-0f83fe419466)
![image](https://github.com/user-attachments/assets/a2db22e4-02ae-42d5-a133-2a160f73b1e4)
* `acks=all` 설정은 리더와 모든 ISR(In-Sync Replica) 브로커의 확인을 요청하여 데이터를 잃지 않도록 보장합니다.
  * 이 설정은 안정성을 위해 필수적이며, 레이턴시는 증가하지만 데이터 무결성을 보장합니다.
  * 모든 ISR이 Acknowledgement를 완료하지 못하면 예외가 발생합니다.

* `min.insync.replicas`는 데이터를 성공적으로 기록하기 위해 최소 몇 개의 ISR 브로커가 확인해야 하는지 설정하는 옵션입니다.
  * 예를 들어, `min.insync.replicas=2`로 설정된 경우, 리더를 포함한 최소 2개의 ISR 브로커에서 확인이 이루어져야 메시지를 저장할 수 있습니다.
  * 만약 ISR의 수가 설정값보다 작아지면, `NOT_ENOUGH_REPLICAS` 예외가 발생하며 메시지 쓰기가 중단됩니다.

* `min.insync.replicas`는 `replication.factor`와 밀접한 관련이 있습니다.
  * `replication.factor=3`로 설정된 경우, 각 토픽은 3개의 브로커에 복제되어 데이터 손실을 방지하고 브로커 장애 시 가용성을 보장합니다.
  * `replication.factor=3`, `min.insync.replicas=2`, `acks=all`로 설정하면 브로커 중 1개가 장애를 일으키더라도 데이터 안정성이 유지됩니다.
  * 그러나 ISR의 수가 `min.insync.replicas`보다 적다면 데이터 기록이 거부됩니다.

* 이를 통해 장애 상황에서도 데이터 안정성과 무결성을 효과적으로 관리할 수 있습니다.

## 2. 적용

### 2-1. 테스트를 위한 설정값
- Bokers: `kafka_1:9092`, `kafka_2:9093`, `kafka_3:9094`
- Replication: `KAFKA_DEFAULT_REPLICATION_FACTOR: 3` 
- Minimum ISR: `KAFKA_MIN_INSYNC_REPLICAS: 2` 
- Acks: `acks=all` 

### **2-2. 리더 브로커 중지**

리더 브로커를 중지하여 장애 상황을 시뮬레이션하고, Kafka 클러스터에서 다른 브로커가 새로운 리더로 승격되는지 확인하는 과정입니다.

1. 리더 브로커 중지
  - 리더 역할을 수행 중인 Kafka 브로커(`kafka_1`)를 중지합니다. 
  - 이때 `docker stop kafka_1` 명령어를 사용하여 `kafka_1` 브로커를 종료시킵니다. 
  - 중지된 브로커는 더 이상 메시지를 처리하지 않으며, Kafka 클러스터에서 해당 브로커의 역할은 멈추게 됩니다.

    ```bash
    > docker stop kafka_1
    ```

2. 다른 브로커에서 토픽 상태 조회
- 리더 브로커가 중지된 상태에서, `kafka_2` 브로커에서 `TimeAttackCouponIssue` 토픽의 상태를 조회합니다. 
- 이 명령어는 Kafka의 `kafka-topics.sh` 스크립트를 사용하여 `TimeAttackCouponIssue` 토픽에 대한 세부 정보를 조회합니다.
    
    ```bash
    > docker exec -it kafka_2 bash
    > kafka-topics.sh --describe --topic TimeAttackCouponIssue --bootstrap-server kafka_2:9093
    ```
    
    ```
    Topic: TimeAttackCouponIssue
        TopicId: P1JvKDk8TrquYsYgz5NhvA
        PartitionCount: 1
        ReplicationFactor: 3
        Configs:
        Topic: TimeAttackCouponIssue
            Partition: 0
            Leader: 3
            Replicas: 1,3,2
            Isr: 3,2
            Elr: N/A
            LastKnownElr: N/A
    ```
    
    - Leader: `Leader: 3` - 현재 `kafka_3`가 새로운 리더로 승격되었습니다.
    - Replicas: `Replicas: 1,3,2` - 각 파티션에 대한 복제 브로커는 `kafka_1`, `kafka_3`, `kafka_2`입니다.
    - ISR: `Isr: 3,2` - 현재 In-Sync Replica 목록은 `kafka_3`와 `kafka_2`입니다. `kafka_1`은 현재 ISR 목록에 포함되지 않으며, 이는 브로커 장애로 인해 ISR에서 제외된 상태를 의미합니다.

### **2-3. 중단된 브로커 복구 및 확인**

리더 역할을 하던 브로커가 복구된 후, 클러스터에서 리더가 다시 변경되었는지 확인하는 과정입니다.

1. 중단된 브로커 복구
- 장애가 발생한 후, 중지된 `kafka_1` 브로커를 다시 시작합니다. 
- 이를 통해 Kafka 클러스터에서 다시 브로커가 활성화되고, 리더 선출에 영향을 미칩니다.
    
    ```bash
    > docker start kafka_1
    ```
    
2. 브로커 복구 후 리더 확인
- `kafka_1`이 다시 시작된 후, `kafka_1` 브로커에서 `TimeAttackCouponIssue` 토픽에 대한 정보를 조회합니다. 
- 이 명령어는 `kafka_1` 브로커에 접속하여, 새로운 리더가 선택되었는지 확인합니다.
    
    ```bash
    > docker exec -it kafka_1 bash
    > kafka-topics.sh --describe --topic TimeAttackCouponIssue --bootstrap-server kafka_1:9092
    ```
    
    ```
    Topic: TimeAttackCouponIssue
        TopicId: 1b9myb7oSH2T8QOyheKK2g
        PartitionCount: 1
        ReplicationFactor: 3
        Configs:
        Topic: TimeAttackCouponIssue
            Partition: 0
            Leader: 3
            Replicas: 3,1,2
            Isr: 3,1,2
            Elr: N/A
            LastKnownElr: N/A
    ```
    
    - Leader: `Leader: 3` - 여전히 `kafka_3`가 리더로 남아 있습니다. 즉, `kafka_1`이 복구되었지만 리더는 변경되지 않았습니다.
    - Replicas: `Replicas: 3,1,2` - 복제 브로커 목록은 `kafka_3`, `kafka_1`, `kafka_2` 순서로 변경되었습니다. 복제 상태가 정상적으로 복구되었습니다.
    - ISR: `Isr: 3,1,2` - 새로운 In-Sync Replica 목록에는 `kafka_3`, `kafka_1`, `kafka_2`가 포함되어 있으며, 이제 모든 브로커가 ISR에 포함됩니다.

### **2-4. 장애 발생 후 애플리케이션의 정상 동작 확인**

리더 브로커가 장애를 겪은 상황에서도 애플리케이션은 정상적으로 동작했으며, Kafka의 높은 가용성을 보장하는 설정 덕분에 서비스에 영향을 주지 않았습니다. 장애 발생 시 애플리케이션이 지속적으로 메시지를 처리할 수 있는지 확인하는 과정에서, 실제로 애플리케이션은 장애 발생 후에도 문제가 없이 동작하였습니다.

1. 애플리케이션에서 Kafka 메시지 처리
리더 브로커가 중지되고, 새로운 리더가 승격된 후에도 애플리케이션은 기존의 Kafka 클러스터 설정을 사용하여 메시지를 계속해서 처리할 수 있었습니다. `acks=all` 및 `min.insync.replicas=2` 설정 덕분에 최소 2개의 ISR에서 데이터 확인이 이루어지면 메시지 전송이 정상적으로 완료되었고, 리더 브로커의 장애로 인해 발생할 수 있는 메시지 손실을 방지할 수 있었습니다.
2. 애플리케이션 로그 및 동작 확인
장애가 발생한 리더 브로커를 제외한 나머지 브로커들이 정상적으로 메시지를 처리하였고, 메시지가 큐에 누락되거나 지연되는 현상이 발생하지 않았습니다. 애플리케이션에서 장애 발생 시 예외나 오류 없이 메시지를 처리하고 있는 것을 확인하였습니다.

결과적으로, 리더 브로커의 장애에도 불구하고 애플리케이션은 **문제 없이 정상적으로 동작**하며, 서비스 중단 없이 Kafka 클러스터 내에서 데이터 처리 및 메시지 전송이 이루어졌습니다.
