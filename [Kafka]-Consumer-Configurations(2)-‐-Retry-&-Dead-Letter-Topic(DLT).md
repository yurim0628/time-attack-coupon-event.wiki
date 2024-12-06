## 1. Retry 및 Dead Letter Topic (DLT)

### 1.1. Retry (재시도)

**Retry**는 메시지 처리 중 실패가 발생했을 때, 지정된 횟수만큼 자동으로 재시도를 시도하는 메커니즘입니다. 이 기능은 메시지 처리의 일시적인 오류를 복구하고 안정성을 높이기 위해 사용됩니다. 예를 들어, 네트워크 문제나 임시적인 데이터베이스 장애로 인한 오류를 자동으로 처리할 수 있습니다.

Spring Kafka에서는 `@RetryableTopic` 어노테이션과 `RetryTopicConfiguration`을 사용하여 Kafka 메시지에 대한 재시도 설정을 구성할 수 있습니다. 재시도 시에는 **백오프(Backoff)** 정책을 설정하여 각 재시도 간의 지연 시간을 조정할 수 있습니다.

#### 1.1.1. 주요 기능

- **최대 재시도 횟수**: 재시도할 최대 횟수를 설정하여, 무한 재시도를 방지하고 실패 조건을 명확히 설정합니다.
- **백오프(Backoff)**: 재시도 간의 지연 시간을 설정하는 정책입니다. 일반적으로 **고정 백오프**, **지수 백오프**, **랜덤 백오프** 등을 사용할 수 있습니다.
- **동적 구성**: Spring Kafka에서는 재시도 정책을 동적으로 구성할 수 있습니다. 예를 들어, `@RetryableTopic` 어노테이션을 사용하여 메서드 단위로 재시도를 설정하거나, `RetryTopicConfiguration`을 사용하여 보다 세밀한 재시도 정책을 설정할 수 있습니다.

#### 1.1.2. `@RetryableTopic` 어노테이션

`@RetryableTopic` 어노테이션을 사용하면 각 메시지 리스너 메서드에 대해 재시도 정책을 정의할 수 있습니다. 예를 들어, `attempts` 속성으로 최대 재시도 횟수를 설정하고, `backoff` 속성으로 백오프 정책을 설정할 수 있습니다.

```java
@RetryableTopic(attempts = 5, 
                backoff = @Backoff(delay = 1000, multiplier = 2, maxDelay = 5000))
@KafkaListener(topics = "my-annotated-topic")
public void processMessage(MyPojo message) {
    // 메시지 처리 로직
}
```

위 예시에서 `attempts = 5`는 최대 5번까지 재시도를 시도하며, `@Backoff(delay = 1000, multiplier = 2, maxDelay = 5000)`는 초기 지연 1초를 시작으로 지연 시간이 두 배씩 증가하며, 최대 지연 시간은 5초로 설정됩니다.

#### 1.1.3. `RetryTopicConfiguration`

`RetryTopicConfiguration`은 Kafka 템플릿을 기반으로 재시도 정책을 설정하는 데 사용됩니다. 이를 통해 Kafka의 재시도 동작을 더욱 세밀하게 설정할 수 있으며, 예를 들어 **커스텀 백오프 정책**을 적용하거나 **재시도 횟수**를 설정할 수 있습니다.

```java
@Bean
public RetryTopicConfiguration myRetryTopic(KafkaTemplate<String, MyPojo> template) {
    return RetryTopicConfigurationBuilder
            .newInstance()
            .fixedBackOff(3_000)  // 3초 간격으로 재시도
            .maxAttempts(4)       // 최대 4번까지 재시도
            .create(template);
}
```

위 예시에서 `fixedBackOff(3_000)`은 3초 간격으로 재시도를 시도하고, `maxAttempts(4)`는 최대 4번까지 재시도를 설정합니다.

### 1.2. Dead Letter Topic (DLT) 전략

Dead Letter Topic(DLT)는 메시지 처리 실패 시 해당 메시지를 별도의 Kafka 토픽으로 전송하여, 이후 문제를 추적하거나 재처리할 수 있도록 하는 메커니즘입니다. DLT는 메시지 처리의 실패 원인을 분석하고, 처리할 수 없는 메시지들을 분리하여 추가적인 조치를 취할 수 있게 도와줍니다.

#### 1.2.1. DLT 처리 방법

DLT를 처리하는 방법에는 몇 가지 전략이 있습니다. 실패한 메시지들을 처리하는 방법으로는 다음과 같은 선택지를 제공합니다.

- **기본 로그 방법**: 실패한 메시지에 대해 기본적인 로그를 기록합니다.
- **사용자 지정 DLT 처리 방법**: 사용자가 정의한 메서드를 통해 DLT를 처리합니다.
- **DLT 없음**: DLT를 사용하지 않고 실패한 메시지를 별도로 처리하지 않습니다.

`@DltHandler` 어노테이션을 사용하여 DLT 처리를 위한 메서드를 지정할 수 있습니다. 이를 통해 재시도에 실패한 메시지가 어떻게 처리될지를 정의할 수 있습니다.

#### 1.2.2. @DltHandler 어노테이션 사용

`@DltHandler` 어노테이션을 사용하면, 특정 메서드를 DLT 처리 메서드로 지정할 수 있습니다. 이 메서드는 `@RetryableTopic` 어노테이션을 사용하는 메서드와 같은 클래스 내에서 사용될 수 있습니다.

```java
@RetryableTopic
@KafkaListener(topics = "my-annotated-topic")
public void processMessage(MyPojo message) {
    // 메시지 처리 로직
}

@DltHandler
public void processDltMessage(MyPojo message) {
    // 메시지 처리 실패 시 DLT에 대한 후속 처리
    // 예: 메시지 persistence, 모니터링 시스템에 기록, 알림 등
}
```

위의 코드 예시에서 `processMessage`는 재시도 가능 메시지를 처리하고, `processDltMessage`는 재시도에 실패한 메시지를 처리하는 DLT 핸들러로 사용됩니다.

#### 1.2.3. DLT 처리 메서드 커스터마이징

`RetryTopicConfigurationBuilder.dltHandlerMethod()` 메서드를 사용하여 DLT 처리 메서드를 지정할 수도 있습니다. 이를 통해 빈 이름과 메서드 이름을 인자로 전달하여 DLT 처리 방법을 커스터마이징할 수 있습니다.

```java
@Bean
public RetryTopicConfiguration myRetryTopic(KafkaTemplate<Integer, MyPojo> template) {
    return RetryTopicConfigurationBuilder
            .newInstance()
            .dltHandlerMethod("myCustomDltProcessor", "processDltMessage")
            .create(template);
}

@Component
public class MyCustomDltProcessor {

    private final MyDependency myDependency;

    public MyCustomDltProcessor(MyDependency myDependency) {
        this.myDependency = myDependency;
    }

    public void processDltMessage(MyPojo message) {
        // 실패한 메시지 처리 로직
        // 예: 메시지 persistence, 알림 발송, 기타 로깅 등
    }
}
```

위의 예제에서는 `myCustomDltProcessor` 빈에서 `processDltMessage` 메서드를 호출하여, DLT 메시지를 처리하는 커스텀 로직을 정의하고 있습니다.


## 2. @RetryableTopic + @DltHandler 방식

`@RetryableTopic + @DltHandler` 방식은 Spring Kafka에서 어노테이션을 사용하여 재시도 및 DLT를 설정하는 방법입니다.

### 2.1. @RetryableTopic 어노테이션

`@RetryableTopic` 어노테이션은 특정 메시지가 실패했을 때, 지정된 횟수만큼 자동으로 재시도를 수행하게 합니다. 이 어노테이션을 사용하여 각 메시지 처리 메서드에 대한 재시도 정책을 설정할 수 있습니다.

```java
@RetryableTopic(
    attempts = "3",  // 재시도 횟수
    backoff = @Backoff(delay = 5000, maxDelay = 10000, multiplier = 2)  // 백오프 설정
)
public void processMessage(String message) {
    // 메시지 처리 로직
}
```

위의 예시에서 `@RetryableTopic`은 메시지가 실패했을 때 최대 3번까지 재시도하며, 각 재시도 간에 5초의 지연 후, 최대 10초까지 지연 시간이 늘어나는 지수 백오프를 사용하도록 설정됩니다.

### 2.2. @DltHandler 어노테이션

`@DltHandler` 어노테이션은 DLT로 전송된 메시지를 처리하는 메서드를 지정하는 데 사용됩니다. 재시도 정책이 실패한 메시지가 DLT로 전송되면, 이 어노테이션이 지정된 메서드가 호출됩니다.

```java
@DltHandler
public void handleDltMessage(String message) {
    // DLT로 전송된 메시지 처리 로직
}
```

위의 예시에서는 `handleDltMessage` 메서드가 DLT에 전송된 메시지를 처리하는 로직을 포함합니다. 메시지가 재시도 후에도 처리되지 않으면, 이 메서드가 호출됩니다.

### 2.3. @RetryableTopic + @DltHandler 방식 요약

- **장점**
  - 코드 기반으로 간단하게 재시도 및 DLT 정책을 설정할 수 있습니다.
  - `@RetryableTopic`과 `@DltHandler`를 통해 재시도와 DLT 처리 로직을 메서드 단위로 명확하게 구분할 수 있습니다.

- **단점**
  - 대규모 시스템에서는 많은 메서드에 어노테이션을 적용해야 하므로 관리가 복잡해질 수 있습니다.
  - 설정이 코드에 직접 결합되기 때문에, 변경 시 코드 수정을 필요로 합니다.

## 3. RetryTopicConfiguration + RetryTopicConfigurationBuilder.dltHandlerMethod() 방식

`RetryTopicConfiguration + RetryTopicConfigurationBuilder.dltHandlerMethod()` 방식은 설정 클래스를 통해 재시도 및 DLT 정책을 설정하는 방법입니다. 이 방식은 좀 더 세밀하고 유연한 설정이 가능합니다.

### 3.1. RetryTopicConfiguration 설정

`RetryTopicConfiguration`을 사용하면 재시도 및 DLT 정책을 코드 외부에서 설정할 수 있습니다. 이를 통해 설정을 일관성 있게 관리할 수 있습니다.

```java
@Bean
public RetryTopicConfiguration retryTopicConfiguration() {
    return RetryTopicConfigurationBuilder
        .newInstance()
        .maxAttempts(3)  // 최대 재시도 횟수
        .backoff(Backoff.fixed(5000))  // 고정 백오프
        .dltHandlerMethod(this::handleDltMessage)  // DLT 핸들러 메서드 지정
        .build();
}
```

### 3.2. DLT 핸들러 메서드 지정

`RetryTopicConfigurationBuilder.dltHandlerMethod()`를 사용하여 DLT로 전송된 메시지를 처리하는 메서드를 지정할 수 있습니다. 이 메서드는 실패한 메시지를 DLT로 전송한 후 호출됩니다.

```java
public void handleDltMessage(String message) {
    // DLT로 전송된 메시지 처리 로직
}
```

### 3.3. RetryTopicConfiguration 방식 요약

- **장점**
  - 재시도 및 DLT 정책을 코드 외부의 설정 클래스에서 관리할 수 있어, 설정 변경이 용이하고 코드와의 결합도를 낮출 수 있습니다.
  - 복잡한 재시도 정책이나 여러 DLT 핸들러 메서드를 유연하게 관리할 수 있습니다.

- **단점**
  - 설정 클래스에 대한 이해와 관리가 필요하므로, 어노테이션 기반 방식에 비해 직관적이지 않을 수 있습니다.
  - 설정이 코드 외부에 있으므로, 잘못된 설정으로 인해 디버깅이 어려울 수 있습니다.


## 4. 적용

### 4.1. `KafkaRetryConfig` 클래스

이 클래스는 `RetryTopicConfiguration`을 설정하는 역할을 합니다. `RetryTopicConfiguration`을 통해 재시도 관련 설정을 하고, 실패한 메시지가 **DLT**로 전달되었을 때 처리할 방법을 정의합니다.

#### 4.1.1. `retryTopicConfiguration` 메서드

```java
@Bean
public RetryTopicConfiguration retryTopicConfiguration(KafkaTemplate<String, CouponIssue> kafkaTemplate) {
    return RetryTopicConfigurationBuilder
            .newInstance()
            .fixedBackOff(FIXED_BACKOFF_INTERVAL_MS)  // 고정된 백오프 시간 (1초)
            .maxAttempts(MAX_RETRY_ATTEMPTS)  // 최대 재시도 횟수 (3번)
            .dltHandlerMethod(new EndpointHandlerMethod(
                    DltMessageHandler.class,
                    "handleDltMessage"  // DLT 메시지를 처리할 메서드 지정
            ))
            .create(kafkaTemplate);  // KafkaTemplate을 기반으로 RetryTopicConfiguration 생성
}
```

- **백오프 설정**: `fixedBackOff(FIXED_BACKOFF_INTERVAL_MS)`는 재시도 간의 지연 시간을 1초로 고정합니다. 
- **최대 재시도 횟수**: `maxAttempts(MAX_RETRY_ATTEMPTS)`는 메시지가 실패했을 때 최대 3번까지 재시도하도록 설정합니다.
- **DLT 처리 메서드**: `dltHandlerMethod`는 실패한 메시지를 처리할 메서드를 설정합니다. 여기서는 `DltMessageHandler` 클래스의 `handleDltMessage` 메서드를 사용합니다.

이 설정은 Kafka에 메시지를 보낼 때, 실패 시 재시도와 DLT 처리를 자동으로 관리하게 됩니다.

### 4.2 `CouponIssueConsumer` 클래스

이 클래스는 Kafka 메시지를 수신하고 처리하는 역할을 합니다. 실패한 메시지를 처리할 때 DLT로 메시지를 보내게 됩니다.

#### 4.2.1 `CouponIssueConsumer` 메서드 예시

```java
@Slf4j
@Service
@RequiredArgsConstructor
public class CouponIssueConsumer {

    private final CouponIssueRepository couponIssueRepository;

    @KafkaListener(topics = "coupon_issue_topic", groupId = "coupon_group")
    public void processCouponIssue(CouponIssue couponIssue, Acknowledgment acknowledgment) {
        try {
            // 쿠폰 발급 처리 로직
            couponIssueRepository.issueCoupon(couponIssue);
            acknowledgment.acknowledge();  // 메시지 처리 완료 후 커밋
        } catch (Exception e) {
            // 예외 처리: 재시도 로직이 작동하도록 예외를 던집니다.
            log.error("Coupon issue processing failed for message: {}", couponIssue, e);
            throw e;  // 예외를 던져 Spring Kafka가 재시도를 시도하게 만듭니다.
        }
    }
}
```

- **KafkaListener**: `coupon_issue_topic`이라는 Kafka 토픽에서 메시지를 수신합니다.
- **쿠폰 발급 처리**: `couponIssueRepository.issueCoupon(couponIssue)`는 실제 쿠폰 발급 로직을 처리합니다.
- **예외 처리 및 재시도**: 예외가 발생하면 Spring Kafka는 설정된 `RetryTopicConfiguration`에 따라 메시지를 재시도하고, 실패가 계속되면 DLT로 메시지를 전송합니다.

### 4.3. `DltMessageHandler` 클래스

이 클래스는 DLT에 도달한 메시지를 처리하는 역할을 합니다. 메시지가 재시도한 끝에 처리되지 않으면 DLT로 이동하고, 여기서 메시지를 처리하거나 로그를 남길 수 있습니다.

#### 4.3.1. `DltMessageHandler` 예시

```java
@Slf4j
@Component
public class DltMessageHandler {

    public void handleDltMessage(CouponIssue couponIssue) {
        // DLT 메시지 처리 로직 (예: DB에 실패 기록, 알림 전송 등)
        log.error("Message failed after retries and moved to DLT: {}", couponIssue);
        // 실패한 메시지에 대한 추가적인 처리 로직을 구현합니다.
    }
}
```

- **`handleDltMessage` 메서드**: 이 메서드는 DLT로 이동한 메시지를 처리합니다. 예를 들어, 실패한 메시지에 대한 로그를 남기거나, 알림을 보내는 등의 후처리를 할 수 있습니다.

### 4.4. DLT 흐름 정리

1. `CouponIssueConsumer` 클래스에서 메시지를 처리하면서 예외가 발생하면, Spring Kafka는 재시도를 시도합니다.
2. 재시도 횟수가 초과하면, 메시지는 DLT로 이동합니다.
3. `DltMessageHandler` 클래스의 `handleDltMessage` 메서드가 호출되어, DLT 메시지를 처리합니다.

이렇게 **Spring Kafka**의 `Retry`와 `DLT` 기능을 활용하면, 실패한 메시지를 자동으로 재시도하고, 처리하지 못한 메시지는 DLT로 보내어 후속 처리를 할 수 있습니다. 이를 통해 시스템의 안정성과 메시지 처리의 신뢰성을 높일 수 있습니다.

### 4.5 로그 분석

```
Hibernate: insert into coupon_issues (coupon_id,status,user_id) values (?,?,?)
2024-12-06T20:37:48.029961262Z 2024-12-06T20:37:48.028Z  WARN 1 --- [coupon-kafka] [ntainer#0-0-C-1] o.h.engine.jdbc.spi.SqlExceptionHelper   : SQL Error: 1146, SQLState: 42S02
2024-12-06T20:37:48.030008470Z 2024-12-06T20:37:48.029Z ERROR 1 --- [coupon-kafka] [ntainer#0-0-C-1] o.h.engine.jdbc.spi.SqlExceptionHelper   : Table 'sparta.coupon_issues' doesn't exist
```
- 재시도 시나리오를 확인하려는 목적으로 coupon_issue 테이블을 삭제한 후 쿠폰 발급을 위한 INSERT 문을 날렸습니다.
- coupon_issues 테이블이 존재하지 않기 때문에 Hibernate가 데이터를 삽입할 수 없다는 오류를 보여주고 있습니다. 


```
2024-12-06T20:37:48.070Z  INFO 1 --- [coupon-kafka] [ntainer#0-0-C-1] o.a.k.clients.producer.ProducerConfig    : ProducerConfig values: 
...
```
- 총 세 번 재처리를 시도한 후 그 후에도 실패하면 DLT에 메시지를 발행하는 것을 볼 수 있었습니다.

```
2024-12-06T20:37:57.953Z  INFO 1 --- [coupon-kafka] [ner#0-dlt-0-C-1] o.e.c.service.DltMessageHandler          : Starting DLT Message Processing. Consumer Record: [ ... ]
...
2024-12-06T20:37:57.957Z  INFO 1 --- [coupon-kafka] [ner#0-dlt-0-C-1] o.e.c.service.DltMessageHandler          : Completed DLT Message Processing. CouponIssue Sent: [CouponIssue(couponId=6, userId=50765)]
2024-12-06T20:41:34.737392255Z 
```
- 그 후 DltMessageHandler가 DLT에 발행된 토픽을 처리하는 것을 볼 수 있었습니다. 