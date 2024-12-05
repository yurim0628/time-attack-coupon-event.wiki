## 1. Retry 및 Dead Letter Topic(DLT)

### 1.1. Retry
- 메시지를 처리하는 동안 예외가 발생했을 때, 설정된 간격과 횟수만큼 재처리(재시도)하는 기능입니다.  
- Kafka에서는 기본적으로 Spring Kafka의 `RetryTopicConfigurationBuilder`를 사용하여 재시도 정책을 간편하게 설정할 수 있습니다.

### 1.2 DLT
- Retry를 통해서도 처리할 수 없는 메시지를 안전하게 별도의 토픽으로 저장하여 관리할 수 있도록 돕는 Kafka의 특수 토픽입니다.

## 2. 요구사항 정의

### 시스템 요구사항
1. Kafka 메시지 컨슈머 구현: 메시지를 소비하고 데이터베이스에 저장.
2. Retry 설정: 실패 시 3회 재시도 후 DLT로 메시지 전송.
3. DLT 메시지 관리: DLT로 이동한 메시지를 재처리하거나 저장.
4. 예외 처리: 메시지 처리 중 발생하는 다양한 예외 관리.

## 3. 시스템 구성

### 3.1 RetryTopicConfiguration 설정

Retry 및 DLT 처리를 위한 `RetryTopicConfigurationBuilder`를 사용합니다.

```java
@Configuration
public class KafkaRetryConfig {

    private static final long FIXED_BACKOFF_INTERVAL_MS = 1000L; 
    private static final int MAX_RETRY_ATTEMPTS = 3; 

    @Bean
    public RetryTopicConfiguration retryTopicConfiguration(KafkaTemplate<String, CouponIssue> kafkaTemplate) {
        return RetryTopicConfigurationBuilder
                .newInstance()
                .fixedBackOff(FIXED_BACKOFF_INTERVAL_MS) 
                .maxAttempts(MAX_RETRY_ATTEMPTS) 
                .dltHandlerMethod(new EndpointHandlerMethod(
                        DltMessageHandler.class, "handleDltMessage"
                )) 
                .create(kafkaTemplate); 
    }
}
```

### 3.2 Kafka 메시지 컨슈머 구현

Kafka에서 메시지를 소비하고 데이터베이스에 저장하는 컨슈머를 작성합니다.

```java
@Slf4j
@Service
@RequiredArgsConstructor
public class CouponIssueConsumer {

    private final CouponIssueRepository couponIssueRepository;

    @KafkaListener(
            topics = "TimeAttackCouponIssue", 
            groupId = "Coupon-TimeAttackCouponIssue" 
    )
    public void listener(CouponIssue couponIssue, Acknowledgment acknowledgment) {
        try {
            saveCouponIssue(couponIssue);
            acknowledgment.acknowledge();
            log.info("Message processed successfully: [{}]", couponIssue);
        } catch (Exception e) {
            log.error("Failed to process message: [{}], Reason: {}", couponIssue, e.getMessage(), e);
            throw new RuntimeException("Message processing failed", e);
        }
    }

    private void saveCouponIssue(CouponIssue couponIssue) {
        couponIssueRepository.save(couponIssue); 
        log.info("Saved CouponIssue to DB: [{}]", couponIssue);
    }
}
```

### 3.3 DLT 메시지 핸들러

Retry 후에도 실패한 메시지는 DLT로 이동하며, 이 메시지를 처리하는 로직을 작성합니다.

```java
@Service
@Slf4j
public class DltMessageHandler {

    private static final String ORIGINAL_TOPIC = "TimeAttackCouponIssue";
    private final KafkaTemplate<String, CouponIssue> kafkaTemplate;

    public DltMessageHandler(KafkaTemplate<String, CouponIssue> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void handleDltMessage(ConsumerRecord<String, CouponIssue> record,
                                 @Header(RECEIVED_TOPIC) String topic) {
        log.error("Received message in DLT. Topic: [{}], Value: [{}]", topic, record.value());
        try {
            kafkaTemplate.send(ORIGINAL_TOPIC, record.value()); 
            log.info("Message successfully reprocessed and sent to original topic. Value: [{}]", record.value());
        } catch (Exception e) {
            log.error("Failed to reprocess message. Value: [{}], Reason: {}", record.value(), e.getMessage(), e);
            saveFailedMessage(record);
        }
    }

    private void saveFailedMessage(ConsumerRecord<String, CouponIssue> record) {
        log.warn("Saving failed DLT message for future analysis. Value: [{}]", record.value());
        // 파일 또는 데이터베이스에 메시지 저장 로직
    }
}
```

## 4. 테스트 시나리오

> 1. 성공적인 메시지 처리: Kafka에서 메시지를 읽어와 DB에 정상적으로 저장.
> 2. 예외 발생 시 재시도: 메시지 처리 중 예외 발생. `RetryTopicConfiguration`에 설정된 간격(1초)과 횟수(3번)에 따라 재시도.
> 3. DLT로 이동: 재시도 실패 시 DLT로 메시지 전송.
> 4. DLT 메시지 재처리: DLT 메시지를 원본 토픽으로 재전송하거나 별도로 저장.