## 1. Acks 옵션
### 1-1. acks=0 (No Acks)
![image](https://github.com/user-attachments/assets/91317737-5de0-43c2-8470-7f5577a1b86a)

- 프로듀서는 데이터를 브로커로 보내기만 하고 성공 여부에 대한 확인 응답(Acknowledgment)을 기다리지 않습니다. 
- 브로커가 다운되었을 때 데이터가 손실될 가능성이 있습니다. 
- 데이터를 브로커로 보냈지만 브로커가 해당 데이터를 처리하지 못했다는 사실을 프로듀서가 알지 못하기 때문입니다.

이 설정은 다음과 같은 경우에 유용합니다.
- 메트릭 수집 (Metrics Collection): 많은 양의 메트릭 데이터를 전송하는 경우, 간혹 한두 개의 메트릭이 손실되어도 큰 문제가 되지 않을 때 적합합니다.
- 로그 수집 (Log Collection): 로그 데이터를 수집할 때, 일부 로그 손실이 허용 가능한 경우에도 사용할 수 있습니다.

결론적으로 
- 확인 응답을 기다리는 시간을 없애므로, 지연 시간(Latency)을 줄이고 데이터 처리 속도(Throughput)를 높이는 데 도움이 됩니다. 
- 성능이 최우선인 상황에서는 적합한 설정이 될 수 있지만, 데이터 신뢰성이나 무결성이 중요한 경우에는 부적합할 수 있습니다.

### 1-2. acks=1 (Leader Acks)

![image](https://github.com/user-attachments/assets/49062c7d-d7e0-47d6-a999-99309c926f04)

동작 방식은 다음과 같습니다.
1. 프로듀서가 데이터를 브로커에 전송하고, 브로커는 데이터를 리더에게 전달합니다. 
2. 이 과정에서 데이터 쓰기 작업이 완료된 후 응답이 프로듀서에게 전달됩니다. 
3. 프로듀서는 이 응답을 통해 브로커가 데이터를 성공적으로 처리했다고 인식합니다.

하지만 문제는 다음과 같습니다.
- 리더가 복제본으로 데이터를 복제하기 전에 다운되면 데이터 손실이 발생할 수 있습니다. 
- 이는 Kafka에서 `acks=1`이 기본값으로 설정되어 있기 때문에 자주 발생하는 문제 중 하나입니다. 
- 많은 사용자가 이를 알지 못하고 기본값을 그대로 사용하면서 데이터 손실이 일어나는 경우가 종종 있습니다. 

### 1-3. Acks = All & Minimum In-Sync Replicas (Replicas Acks)
![image](https://github.com/user-attachments/assets/4710edcf-0014-4d78-8c9a-0f83fe419466)

주요 구성 요소에 대해서 설명하겠습니다.
- 브로커 101, 브로커 102, 브로커 103이 있고 이들은 모두 파티션 0을 가지고 있습니다.  
- 브로커 101은 리더 역할을 수행하며, 브로커 102와 브로커 103은 복제 역할을 수행합니다.
- 각 파티션의 데이터는 동일하며 복제 과정을 통해 동기화됩니다.

동작 방식에 대해서 설명하겠습니다.
1. 프로듀서가 데이터를 브로커 리더(101)로 보냅니다.
2. 리더는 데이터를 받고, 데이터를 받았다고 프로듀서에게 응답하지 않고 기다립니다.
3. 리더는 데이터를 모든 복제본(102와 103)으로 전송하여 복제 작업을 시작합니다.
4. 각 복제본은 데이터를 받고 리더에게 데이터를 받았다고 확인 응답을 보냅니다.
5. 리더는 모든 복제본의 응답을 받은 후, 최종적으로 프로듀서에게 모두 완료되었다고 응답합니다.

`min.insync.replicas`는 기본적으로 `acks=all`과 함께 사용되어야 합니다. `min.insync.replicas`의 가장 일반적인 설정은 다음과 같습니다.

```
min.insync.replicas=2
```

- 최소 두 개의 브로커가 데이터를 받았음을 응답해야 합니다.(이 때 리더를 포함한 동기화된 복제본이 모두 대상에 해당합니다.)
- **`replication.factor=3`**, **`min.insync.replicas=2`**, **`acks=all`** 설정을 사용할 경우, 한 개의 브로커가 다운되는 상황만 허용할 수 있습니다. 
- 두 개 이상의 브로커가 다운되면 프로듀서는 데이터를 전송하는 과정에서 예외를 받게 됩니다. 

아래 그림을 통해 설명하겠습니다.

![image](https://github.com/user-attachments/assets/a2db22e4-02ae-42d5-a133-2a160f73b1e4)

- `min.insync.replicas=2`로 설정된 상황에서 동기화된 복제본이 필요한 상태입니다. 
- 이제 브로커 102와 103이 다운되었다고 가정하면, 현재 브로커 101 하나만 온라인 상태에 있습니다. 
- 복제 계수(`replication.factor`)는 3으로 설정되었지만, 동작 중인 브로커는 하나뿐입니다.

아래에서 과정을 자세하게 설명하겠습니다.
1. 프로듀서가 데이터를 리더(브로커 101)에게 전송합니다.
2. 리더는 데이터를 복제하려 하지만, 복제본인 브로커 102와 103이 다운되었으므로 복제 작업이 진행되지 않습니다.
3. 현재 동기화된 복제본(`insync replicas`)의 수는 1입니다. 이는 설정값인 `min.insync.replicas=2`를 충족하지 못합니다.
4. 브로커 101은 프로듀서에게 `Exception: NotEnoughReplicas`라는 오류를 반환합니다. 이는 클러스터에서 데이터를 안전하게 기록할 수 없다는 것을 의미합니다.
5. 이후, 프로듀서는 쓰기가 성공할 때까지 재시도를 수행해야 합니다.

### 최대 안전성과 가용성을 위한 설정
- `min.insync.replicas=2` 
- `acks=all`
- `replication.factor`는 최소 3 이상

## 2. 적용

### 2-1. 테스트를 위한 설정값
- Bokers: `kafka_1:9092`, `kafka_2:9093`, `kafka_3:9094`
- Replication: `KAFKA_DEFAULT_REPLICATION_FACTOR: 3` 
- Minimum ISR: `KAFKA_MIN_INSYNC_REPLICAS: 2` 
- Acks: `acks=all` 

### 2-2. 리더 브로커 중지

리더 역할을 수행 중인 `kafka_1` 브로커를 중지하여 장애 상황을 시뮬레이션합니다. 먼저 `docker stop kafka_1` 명령어를 사용하여 `kafka_1` 브로커를 종료시킵니다. 이후 `kafka_1`은 더 이상 메시지를 처리하지 않으며, Kafka 클러스터에서 해당 브로커의 역할이 멈추게 됩니다.

```bash
docker stop kafka_1
```

다음으로, `kafka_2` 브로커에서 `TimeAttackCouponIssue` 토픽의 상태를 조회합니다. `docker exec -it kafka_2 bash` 명령어로 `kafka_2`에 접속한 후, `kafka-topics.sh --describe` 명령어를 사용하여 `TimeAttackCouponIssue` 토픽에 대한 정보를 확인합니다.

```bash
docker exec -it kafka_2 bash
kafka-topics.sh --describe --topic TimeAttackCouponIssue --bootstrap-server kafka_2:9093
```

```
[2024-11-27 13:45:42,532] WARN [AdminClient clientId=adminclient-1] The DescribeTopicPartitions API is not supported, using Metadata API to describe topics. (org.apache.kafka.clients.admin.KafkaAdminClient)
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

- Leader: `kafka_3`가 리더로 승격되었습니다.
- Replicas: `kafka_1`, `kafka_3`, `kafka_2`가 복제 브로커로 구성되어 있습니다.
- ISR (In-Sync Replicas): 현재 ISR 목록에는 `kafka_3`와 `kafka_2`만 포함되어 있으며, `kafka_1`은 장애로 인해 ISR에서 제외되었습니다.

### 2-3. 중단된 브로커 복구 및 확인

리더 역할을 하던 `kafka_1` 브로커를 복구하여, Kafka 클러스터에서 리더가 다시 변경될 수 있는지 확인합니다. `docker start kafka_1` 명령어로 `kafka_1` 브로커를 다시 시작합니다.

```bash
docker start kafka_1
```

`kafka_1`이 다시 시작된 후, `kafka_1` 브로커에 접속하여 `TimeAttackCouponIssue` 토픽의 상태를 확인합니다. `docker exec -it kafka_1 bash` 명령어로 `kafka_1`에 접속한 후, `kafka-topics.sh --describe` 명령어를 사용하여 정보를 조회합니다.

```bash
docker exec -it kafka_1 bash
kafka-topics.sh --describe --topic TimeAttackCouponIssue --bootstrap-server kafka_1:9092
```

```
[2024-11-27 14:01:31,055] WARN [AdminClient clientId=adminclient-1] The DescribeTopicPartitions API is not supported, using Metadata API to describe topics. (org.apache.kafka.clients.admin.KafkaAdminClient)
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

- Leader: `kafka_3`가 리더로 계속 유지되고 있습니다. `kafka_1`이 복구되었지만 리더는 변경되지 않았습니다.
- Replicas: 복제 브로커 목록이 `kafka_3`, `kafka_1`, `kafka_2`로 변경되었습니다.
- ISR (In-Sync Replicas): ISR 목록에 `kafka_3`, `kafka_1`, `kafka_2`가 모두 포함되어 있으며, 이제 모든 브로커가 정상적으로 ISR에 포함되고 데이터 일관성이 유지됩니다.

### 2-4. 장애 발생 후 애플리케이션의 정상 동작 확인
리더 브로커가 장애를 겪은 상황에서도 애플리케이션은 정상적으로 동작했으며, Kafka의 높은 가용성을 보장하는 설정 덕분에 서비스에 영향을 주지 않았습니다. 장애 발생 시 애플리케이션이 지속적으로 메시지를 처리할 수 있는지 확인하는 과정에서, 실제로 애플리케이션은 장애 발생 후에도 문제가 없이 동작하였습니다.

1. 애플리케이션에서 Kafka 메시지 처리
리더 브로커가 중지되고, 새로운 리더가 승격된 후에도 애플리케이션은 기존의 Kafka 클러스터 설정을 사용하여 메시지를 계속해서 처리할 수 있었습니다. `acks=all` 및 `min.insync.replicas=2` 설정 덕분에 최소 2개의 ISR에서 데이터 확인이 이루어지면 메시지 전송이 정상적으로 완료되었고, 리더 브로커의 장애로 인해 발생할 수 있는 메시지 손실을 방지할 수 있었습니다.
2. 애플리케이션 로그 및 동작 확인
장애가 발생한 리더 브로커를 제외한 나머지 브로커들이 정상적으로 메시지를 처리하였고, 메시지가 큐에 누락되거나 지연되는 현상이 발생하지 않았습니다. 애플리케이션에서 장애 발생 시 예외나 오류 없이 메시지를 처리하고 있는 것을 확인하였습니다.

결과적으로, 리더 브로커의 장애에도 불구하고 애플리케이션은 문제 없이 정상적으로 동작하며, 서비스 중단 없이 Kafka 클러스터 내에서 데이터 처리 및 메시지 전송이 이루어졌습니다.
