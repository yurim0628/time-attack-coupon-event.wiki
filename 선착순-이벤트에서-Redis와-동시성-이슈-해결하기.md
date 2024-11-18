## **선착순 이벤트 요구사항**
1. 이벤트 기간 동안 매일 특정 시간에 오픈하며, 총 지급 수량을 한정한다.
    - 이벤트는 매일 특정 시간에 오픈되고, 하루에 한정된 수량의 쿠폰만 지급됨.
    - 즉, 하루 동안 발급할 수 있는 쿠폰 수량이 고정되어 있으며, 이 한도를 넘어서면 쿠폰 발급이 중단 됨.
2. 쿠폰 지급 수량은 당일 정해진 양을 초과해서는 안 된다.
    - 지급 가능한 쿠폰 수량은 제한되어 있으며, 초과 지급이 발생하면 안 됨.
    - 따라서, 실시간으로 지급된 쿠폰 수량을 추적해야 하며, 이를 초과하지 않도록 제한을 두는 시스템이 필요함.
3. 쿠폰은 1인당 1장만 지급한다.
    - 사용자는 한 번만 쿠폰을 받을 수 있으며, 중복 지급은 허용되지 않음.
    - 따라서, 쿠폰을 발급받은 사용자를 추적해야 하고, 이미 쿠폰을 발급받은 사용자가 다시 요청할 경우 이를 방지해야 함.

## 기술적 의사결정
- 동시성 이슈를 해결하고 위 요구사항을 충족하기 위해 Redis를 활용하기로 결정
- Redis는 단일 스레드로 동작하여 **원자적인 연산**을 제공함으로써 동시성 문제를 효과적으로 처리할 수 있음.
- 여러 사용자가 동시에 쿠폰을 요청하는 상황에서도 정확한 수량 관리와 중복 방지가 가능.
- 또한 다양한 데이터 타입과 명령어를 지원해 모든 요구사항을 충족할 수 있을 것이라 판단.

## 1. INCR 커맨드를 활용한 지급 재고 관리
1. INCR 커맨드의 역할
   - INCR 커맨드는 Redis에서 특정 키의 값을 1씩 증가시키는 명령어이다.
   - 이 명령어의 시간 복잡도는 O(1)로, 매우 빠르게 동작하여 지급 재고 수량을 효율적으로 증가시킬 수 있다.
2. 재고 관리 프로세스
   - KEY 정보 설정: 쿠폰 정책 ID와 일자별 ID를 기반으로 키를 생성한다.
   - 초기 지급 개수 설정: Redis에서 키를 설정할 때, 최초 지급 개수를 0으로 설정한다.
   ```
   redis> SET coupon:time-attack:1:date-time:1:issued:count 0
   ```
3. 지급 개수 조회 및 검증
    - 지급 개수를 조회하여 현재 지급된 쿠폰 수량을 확인한다.
    - 지급 가능 여부를 확인하여, 전체 지급 수량을 초과하지 않도록 조건을 설정한다.
    ```java
    if (지급 개수 < 전체 지급 개수) {
       INCR coupon:time-attack:1:date-time:1:issued:count 
       // 실제 사용자 쿠폰 지급 처리 (RDB INSERT)
    }
    ```
4. 중복 지급 문제
    - INCR 커맨드는 지급 수량을 카운트하는 데 유용하지만, 실제로 쿠폰을 지급받은 사용자 정보를 저장하는 데에는 한계가 있다.
    - 중복 지급 방지를 위해, 누가 이미 쿠폰을 받았는지에 대한 정보를 별도로 Redis 또는 데이터베이스에 저장해야 한다.

## 2. SET 자료형을 통한 지급 재고 관리
1. SET 자료형의 사용 이유
    - 쿠폰을 1인당 1장만 지급해야 하는 요구사항을 충족하기 위해 Redis의 SET 자료형을 선택한다.
    - SET 자료형은 중복 값을 자동으로 제거하여, 사용자의 고유 ID를 저장함으로써 이미 쿠폰을 수령한 사용자를 추적할 수 있다.
    - 정렬된 집합(Sorted SET)은 필요하지 않으므로 일반 SET을 사용하는 것이 더 적합하다.
2. KEY 및 VALUE 정보
    - KEY 정보: 쿠폰 정책 ID와 일자별 ID를 조합하여 생성한다.
    - VALUE 정보: 사용자 PK ID를 VALUE로 사용하여, 각 사용자가 쿠폰을 수령했는지 확인한다.
3. 지급 개수 확인 및 처리
    - 지급 수량 확인: SCARD 명령어를 사용하여 SET의 크기를 확인하고, 현재 지급된 쿠폰 수량을 체크한다.
    ```
   redis> SCARD coupon:time-attack:1:date-time:1:issued:users
   ```
    - 지급 가능 여부 확인: 현재 지급 개수가 총 지급 가능 개수보다 적으면, SADD 명령어로 사용자 ID를 SET에 추가하여 쿠폰 지급을 처리한다.
   ``` java
   if (지급 개수 < 전체 지급 개수) {
    SADD coupon:time-attack:1:date-time:1:issued:users 1; 
    // 실제 사용자 쿠폰 지급 처리 (RDB INSERT)
   }
   ```
4. 동시성 이슈 발생
    - SCARD와 SADD를 사용한 이 방식에서는 여러 요청이 동시에 발생할 경우, 동시성 문제로 인해 쿠폰이 초과 지급되는 문제가 발생할 수 있다.
    - 예를 들어, 동시에 여러 사용자가 쿠폰을 요청할 때, SADD가 호출되기 전에 다른 요청이 이미 같은 사용자 ID를 추가하여 중복 지급이 발생할 수 있다.

## 3. SET 자료형 + Redis Transaction 을 통한 지급 재고 관리
1. Redis 트랜잭션의 개념
   - Redis는 MULTI, EXEC 등의 키워드를 제공하여 여러 커맨드를 하나의 트랜잭션으로 묶어서 처리할 수 있다.
   - 트랜잭션 내의 모든 커맨드는 순차적으로 실행되며, 단일 커맨드가 실패할 경우 전체 트랜잭션이 실행되지 않는다.
   - 단, Redis 트랜잭션은 Rollback 기능이 없기 때문에, 오류 발생 시 별도의 롤백 로직을 구현해야 한다.
   - Cluster Redis 환경에서는 트랜잭션이 지원되지 않으며, Standalone Redis에서만 지원된다.
2. KEY 및 VALUE 정보
   - KEY 정보: 쿠폰 정책 ID와 일자별 ID를 조합하여 생성한다.
   - VALUE 정보: 사용자 PK ID를 VALUE로 사용하여, 각 사용자가 쿠폰을 수령했는지 확인한다.
3. 트랜잭션 처리 과정
   - 트랜잭션 시작: MULTI 명령어로 트랜잭션을 시작한다.
    
    ```
    redis> MULTI
    ```

   - 실시간 지급 수량 확인: SCARD 명령어를 사용하여 현재 지급된 사용자 수를 확인한다.
    
    ```
    redis> SCARD coupon:time-attack:1:date-time:1:issued:users
    ```

   - 쿠폰 지급 처리: SADD 명령어를 사용하여 쿠폰을 지급한다. 사용자 ID를 SET에 추가하며, 이미 존재하는 경우 중복되지 않는다.
    
    ```
    redis> SADD coupon:time-attack:1:date-time:1:issued:users 1
    ```  

   - 트랜잭션 실행: EXEC 명령어로 트랜잭션을 실행하여 모든 커맨드를 순차적으로 처리한다.
    
    ```
    redis> EXEC
    ```
4. 결과 처리
   - 트랜잭션 처리 후, 쿠폰 지급 가능 상태와 이미 지급받은 사용자인지 확인할 수 있다.
   - 사용자에게 쿠폰 지급 가능 여부를 판단하는 데 도움이 된다.
5. 트러블 슈팅
   - `SCARD` 명령어로 쿠폰을 발급받은 사용자 수를 가져올 때 `null` 값이 반환되는 문제가 발생
   - Redis는 `MULTI`로 트랜잭션을 시작하고, `EXEC`로 트랜잭션을 실행함. 큐에 쌓인 명령어들이 순차적으로 실행
   -  트랜잭션 내에서 `GET`을 호출하면 트랜잭션이 끝날 때까지 값이 유효하지 않아서 `null`이 반환
   - 트랜잭션 외부에서 값을 조회할 수 있지만, 이 방법은 동시성 문제를 해결할 수 없음

## 4. SET 자료형 + Lua Script를 통한 지급 재고 관리
``` java
  public Long checkCouponIssueAvailability(String couponIssueRequestKey, String maxQuantity, String userId) {
        String script =
                "local max_quantity = tonumber(ARGV[1]) " +
                        "local user_id = ARGV[2] " +
                        "local issued_count = redis.call('SCARD', KEYS[1]) " +
                        "if issued_count >= max_quantity then " +
                        "    return 1 " +
                        "end " +
                        "if redis.call('SISMEMBER', KEYS[1], user_id) == 1 then " +
                        "    return 2 " +
                        "end " +
                        "redis.call('SADD', KEYS[1], user_id) " +
                        "return 0";

        return redisTemplate.execute(
                new DefaultRedisScript<>(script, Long.class),
                singletonList(couponIssueRequestKey),
                maxQuantity, userId
        );
    }
```