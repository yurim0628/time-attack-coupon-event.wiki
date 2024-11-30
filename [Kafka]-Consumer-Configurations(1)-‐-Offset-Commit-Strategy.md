## 1. Kafka의 메시지 처리 흐름

### 1-1. 컨슈머 그룹과 파티션의 매핑

Kafka에서 컨슈머는 컨슈머 그룹으로 동작하며, 특정 토픽의 파티션에서 메시지를 읽습니다. 각 컨슈머는 컨슈머 그룹 내에서 고유하게 파티션을 담당하며, 리밸런싱이 발생하면 파티션의 담당 컨슈머가 재할당됩니다. 이를 통해 동일한 컨슈머 그룹 내 컨슈머들은 서로 중복되지 않게 메시지를 처리할 수 있습니다.

### 1-2. 메시지 읽기 (poll)

컨슈머는 `poll()` 메서드를 호출하여 자신이 담당하는 파티션으로부터 메시지를 가져옵니다. 가져온 메시지는 컨슈머의 애플리케이션 로직을 통해 처리됩니다. 이 과정에서 컨슈머는 지정된 시간 내에 메시지를 지속적으로 폴링해야 하며, 그렇지 않으면 리밸런싱이 트리거될 수 있습니다.

### 1-3. 오프셋 커밋

메시지 처리가 끝난 후, 컨슈머는 자신이 마지막으로 처리한 위치(오프셋)를 Kafka의 내부 토픽인 `__consumer_offsets`에 저장합니다. 이를 커밋이라 부르며, 커밋된 오프셋은 컨슈머가 다시 시작하거나 리밸런싱될 때 메시지를 중복 없이 처리할 수 있도록 기준점 역할을 합니다. 커밋된 오프셋은 다음에 읽을 메시지의 시작점을 나타내며, 이를 통해 메시지 처리가 안정적이고 신뢰성 있게 이루어집니다.

## 2. 오프셋 커밋 전략

### 2-1. Auto Commit

- `auto.enable.commit=true`로 설정된 경우, Kafka는 메시지의 오프셋을 주기적으로 자동 커밋합니다. 
- 이때, 오프셋 커밋은 `auto.commit.interval.ms`로 지정된 간격에 따라 수행되며, 기본값은 5000ms(5초)입니다. 
- 하지만 이 커밋은 지연성을 가지고 있어, 특정 시점에서 이미 처리된 메시지의 오프셋이 즉시 기록되지 않을 수 있습니다. 
- 따라서 컨슈머가 비정상적으로 종료되면 아직 커밋되지 않은 메시지는 다시 읽히게 되어 중복 처리가 발생할 가능성이 있습니다.

#### 2-1-1. 중복 처리 발생 시나리오

> 1. 컨슈머가 `poll()` 메서드를 호출하여 메시지를 가져옵니다.
> 2. 컨슈머가 가져온 메시지의 처리를 완료했지만, `auto.commit.interval.ms` 시간이 지나기 전에 컨슈머가 종료되거나 예기치 않은 장애가 발생하면 문제가 생깁니다.
> 3. Kafka는 컨슈머 그룹에서 마지막으로 커밋된 오프셋부터 다시 메시지를 제공하기 때문에, 처리된 메시지가 커밋되지 않은 경우 동일한 메시지를 다시 제공하게 됩니다.

#### 2-1-2. 예제 상황

> 1. `auto.commit.interval.ms=5000`으로 설정돼 있고, 마지막 커밋된 오프셋은 `offset=10`입니다.
> 2. 컨슈머가 `poll()`을 호출하여 오프셋 `11`에서 `15`까지 메시지를 가져왔습니다.
> 3. 컨슈머가 이 메시지를 처리했지만, 5초가 지나기 전에 컨슈머 프로세스가 비정상적으로 종료되었습니다.
> 4. 이후, Kafka는 컨슈머가 커밋된 오프셋 `10`부터 메시지를 다시 전달합니다.
> 5. 이로 인해 `offset=11`부터 다시 메시지를 처리하게 되어 중복 처리가 발생합니다.

### 2-2. Manual Commit

- Manual Commit은 `enable.auto.commit=false`로 설정된 경우, 오프셋 커밋을 애플리케이션이 직접 제어하는 방식입니다. 
- 이는 동기 방식(commitSync)과 비동기 방식(commitAsync)으로 나뉩니다.

#### 2-2-1. 동기 오프셋 커밋 (commitSync)

- 동기 커밋은 `commitSync()` 메서드를 호출하여 오프셋을 브로커에 커밋합니다. 
- 이 과정에서 커밋이 성공할 때까지 블로킹이 발생하며, 실패 시 재시도를 통해 안정성을 보장합니다. 
- 만약 일정 횟수 동안 재시도가 실패하면 `CommitFailedException`이 발생합니다.

동기 커밋의 주요 장점은 커밋 성공 여부를 보장하며, 장애 상황에서도 데이터 손실 가능성을 최소화한다는 점입니다. 그러나 블로킹으로 인해 수행 시간이 느려질 수 있다는 단점이 있습니다.

#### 2-2-2. 비동기 오프셋 커밋 (commitAsync)

- 비동기 커밋은 `commitAsync()` 메서드를 호출하여 오프셋 커밋을 요청하지만, 성공 여부를 기다리지 않고 메시지 처리를 계속 진행합니다. 
- 실패 시 재시도를 하지 않으며, 오류는 콜백(OffsetCommitCallback)을 통해 처리됩니다.

비동기 커밋의 주요 장점은 동기 커밋보다 빠르며, 애플리케이션의 처리 속도와 병렬성을 유지할 수 있다는 점입니다. 그러나 장애 상황에서는 실패한 커밋에 대해 재시도가 이루어지지 않아 중복 처리가 발생할 가능성이 있습니다.

## 3. auto.offset.reset

`auto.offset.reset`은 컨슈머 그룹이 특정 토픽의 파티션별 오프셋 정보를 가지고 있지 않을 때, 컨슈머가 어떤 위치에서 메시지를 읽기 시작할지를 결정하는 설정입니다.

#### 3-1-1. __consumer_offsets에 오프셋이 저장된 경우
  - 설정값이 `earliest` 또는 `latest`인 경우 모두 마지막으로 커밋된 오프셋 이후의 메시지를 읽습니다.

#### 3-1-2. __consumer_offsets에 오프셋이 저장되어 있지 않은 경우
  - 설정값이 `earliest`인 경우, 파티션의 처음 오프셋(0번 오프셋)부터 메시지를 읽습니다.  
  - 설정값이 `latest`인 경우, 마지막 오프셋 이후부터 메시지를 읽습니다. 
  - `auto.offset.reset=latest`로 설정된 경우 메시지 유실 위험 가능성이 존재합니다.

#### 3-1-3. 데이터 유실 발생 시나리오 
> - Kafka 토픽의 파티션 개수를 증설하거나 컨슈머가 처음 시작하는 경우, 새 파티션의 가장 최근 오프셋 이후의 데이터만 읽습니다.
> - 이로 인해 새 파티션에 쌓여 있던 이전 데이터는 처리되지 않고 유실될 수 있습니다.

#### 2-1-2. 예제 상황

> 1. 초기 상태: 파티션 2개에 컨슈머 2개가 연동 중이며, 각각 파티션 0과 1을 처리합니다.
> 2. 파티션 증설: 파티션 3개로 증설, 새 파티션(파티션 2)에 오프셋 0, 1, 2의 메시지가 들어옵니다.
> 3. 리밸런싱: `metadata.max.age.ms` 이후 리밸런싱이 발생하고 컨슈머가 파티션 2를 할당받습니다.
> 4. 데이터 유실: 컨슈머는 `auto.offset.reset=latest` 설정에 따라 오프셋 2 이후의 메시지만 처리하고, 오프셋 0과 1은 유실됩니다.

### 4. Spring Kafka의 AcksMode와 Acknowledge 동작 방식

Spring Kafka에서 메시지 처리 후 오프셋 커밋 시점은 `AcksMode` 설정에 따라 달라집니다. 

주요 옵션은 `MANUAL`과 `MANUAL_IMMEDIATE`이며, 각각의 동작 방식과 특징은 다음과 같습니다.

- `MANUAL`은 `Acknowledgement.acknowledge()` 메서드를 호출하면 커밋이 예약되고, 실제 커밋은 다음 `poll()` 호출 시점에 이루어집니다. 이는 커밋을 배치 단위로 처리하여 성능 최적화를 도모할 수 있지만, 지연이 발생할 수 있습니다. 

- `MANUAL_IMMEDIATE`는 `acknowledge()` 호출 즉시 동기적으로 커밋을 수행합니다. 이 방식은 메시지 처리 후 바로 오프셋을 기록해 데이터 손실 위험을 줄이지만, 동기 처리로 인해 성능에 약간의 영향을 줄 수 있습니다. 

옵션 선택은 운영 환경에 따라 달라지며, `MANUAL`은 성능 최적화가 중요한 경우 적합하고, `MANUAL_IMMEDIATE`는 신뢰성이 더 중요한 상황에 적합합니다. 

## 5. 적용

### **5.1. 설정**
```
spring:
 kafka:
    listener:
      ack-mode: manual_immediate
    consumer:
      enable-auto-commit: false
      auto-offset-reset: earliest
```

> 1. **`ack-mode: manual_immediate`**
>     - 메시지 처리가 완료되면 즉시 오프셋을 커밋합니다.
>     - 커밋은 동기적으로 수행되어 메시지 손실이나 중복 처리 위험을 최소화합니다.
> 2. **`enable-auto-commit: false`**
>     - 오프셋 자동 커밋을 비활성화하여, 오프셋 커밋을 애플리케이션 코드에서 직접 제어합니다.
> 3. **`auto-offset-reset: earliest`**
>     - 컨슈머 그룹이 처음 시작하거나 오프셋 정보가 없는 경우, 파티션의 처음 오프셋(0번 오프셋)부터 메시지를 읽습니다.

### **5.2. 적용된 메시지 처리 흐름**

> 1. 컨슈머가 Kafka의 `TimeAttackCouponIssue` 토픽의 메시지를 수신하고 파티션을 할당받습니다.
> 2. `poll()` 메서드로 메시지를 읽고 `CouponIssue` 객체로 역직렬화합니다.
> 3. `saveCouponIssue()` 메서드로 메시지를 처리하고 성공 시 `acknowledge()` 호출합니다.
> 4. `acknowledge()` 호출로 오프셋을 Kafka에 즉시 커밋합니다.
> 5. 비정상 종료 시 커밋되지 않은 메시지는 다시 처리하며, 리밸런싱 시 처음 오프셋부터 읽습니다. 

```java
@Service
@RequiredArgsConstructor
public class CouponIssueConsumer {

    private final CouponIssueRepository couponIssueRepository;

    @KafkaListener(
            topics = "TimeAttackCouponIssue",
            groupId = "Coupon-TimeAttackCouponIssue"
    )
    public void consume(CouponIssue couponIssue, Acknowledgment acknowledgment) {
        saveCouponIssue(couponIssue);
        acknowledgment.acknowledge();
    }

    private void saveCouponIssue(CouponIssue couponIssue) {
        couponIssueRepository.save(couponIssue);
    }
}
```
