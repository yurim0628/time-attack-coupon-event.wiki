# 마스터 및 슬레이브 인스턴스 실행하기

## 마스터 및 슬레이브 인스턴스 설정하기

레디스 프로세스를 설정하기 위해 다음과 같은 명령어를 사용해 각 인스턴스에 맞는 설정 파일을 작성할 수 있습니다.

```xml
$ nano /opt/homebrew/etc/redis_<port_number>.conf
```

```xml
# Redis가 사용할 포트 번호를 설정
port <port_number>

# Redis를 백그라운드 프로세스로 실행하도록 설정
daemonize yes

# Redis가 출력하는 로그의 저장 경로를 지정
logfile /opt/homebrew/etc/logs/redis_<port_number>.log
```

- 마스터 역할과 슬레이브 역할을 수행할 레디스 프로세스가 실행될 포트를 각각 지정해줍니다.
    - 해당 예제에서 마스터 프로세스는 6380 포트에서,
    - 슬레이브 프로세스는 6381 포트에서 실행되도록 설정했습니다.

## 슬레이브 인스턴스 추가 설정하기

센티널 프로세스를 실행하기 전 마스터와 복제본 노드 가 복제 연결이 된 상태로 만들어줍니다.

복제본 설정 파일에 다음과 같은 커맨드를 추가해 복제 연결을 시작할 수 있습니다.

```xml
# 데이터 복제 관련 설정
replicaof 127.0.0.1 6380
```

- 복제본 노드는 마스터 노드의 데이터를 실시간으로 복제하여 데이터 일관성을 유지합니다.
- 마스터 노드의 쓰기 작업은 즉시 복제본 노드로 전파되어 데이터 무결성과 동기화를 유지합니다.
- 마스터 노드에 장애가 발생하면 복제본 노드 중 하나가 자동으로 새로운 마스터로 승격됩니다.

## 마스터 및 슬레이브 프로세스 실행

```xml
 redis-server /opt/homebrew/etc/redis_<port_number>.conf
```

# 센티널 인스턴스 실행하기

## 센티널 인스턴스 설정하기

센티널 프로세스를 설정하기 위해 각 인스턴스별 설정 파일을 작성합니다.

```xml
$ nano /opt/homebrew/etc/sentinel_<port_number>.conf
```

```xml
# Sentinel이 사용할 포트 번호를 설정
port <port_number>

# Sentinel을 백그라운드 프로세스로 실행하도록 설정
daemonize yes

# Sentinel의 작업 디렉터리를 지정
dir "/opt/homebrew/etc"

# Sentinel 로그 파일 경로를 지정
logfile "logs/sentinel_<port_number>.log"

# Sentinel이 모니터링할 Master 서버 설정
sentinel monitor my-master 127.0.0.1 6380 2

# Master 서버가 다운됐다고 간주할 시간(밀리초)
sentinel down-after-milliseconds my-master 3000
```

- 센티널 프로세스가 실행될 포트를 지정합니다.
    - 해당 예제에서는 5000 포트, 5001 포트, 5002 포트를 사용한다고 지정했습니다.
- 센티널이 모니터링할 마스터의 이름과 아이피 주소와 포트 번호를 지정합니다.
- 센티널 인스턴스가 마스터 장애를 판단하기 위해 필요한 최소 합의 노드 수에 해당하는 값(Quorum)을 지정합니다.
    - 일반적으로 센티널 인스턴스가 3개일 때 쿼럼은 2로 설정합니다.
    - 이 경우 최소 2개 이상의 센티널 인스턴스가 마스터 비정상 상태에 동의한다면 페일오버 프로세스를 시작합니다.

## 센티널 프로세스 실행

이제 이 sentinel.conf 파일을 이용해 센티널 인스턴스를 시작해보겠습니다.

센티널 인스턴스를 실행시킬 모든 서버에 해당 파일을 작성한 뒤, 각각 인스턴스를 시작시켜야 합니다.

다음과 같은 두 가지 방법을 이용해 실행시킬 수 있습니다.

```xml
# redis-sentinel을 이용하는 방법
redis-sentinel /opt/homebrew/etc/sentinel_<port_number>.conf

# redis-server를 이용하는 방법
redis-server /opt/homebrew/etc/sentinel_<port_number>.conf --sentinel
```

레디스 프로세스에 접근할 때와 같이 레디스 커맨드라인 클라이언트인 redis-cli를 이용해 센티널 인스턴스에 직접 접근할 수 있습니다.

센티널을 5000포트에서 실행시켰다면, 다음과 같은 방법으로 센티널에 접근할 수 있습니다.

```xml
$ redis-cli -p 5000
```

이제 다음과 같은 커맨드를 이용하면 센티널이 모니터링하고 있는 마스터와 복제본 노드의 정보를 확인할 수 있습니다.

복제본을 함께 모니터링하고 있는 다른 센티널 인스턴스에 대한 정보를 확인할 수 있습니다.

```xml
127.0.0.1:5000> SNETINEL master <master-name>
```

```xml
1) "name"
2) "my-master"
3) "ip"
4) "127.0.0.1"
5) "port"
6) "6380"
7) "runid"
8) "47e3cdfe514cc3d09ffd0992426af3bcfd274aad"
9) "flags"
10) "master"
11) "link-pending-commands"
12) "0"
13) "link-refcount"
14) "1"
15) "last-ping-sent"
16) "0"
17) "last-ok-ping-reply"
18) "820"
19) "last-ping-reply"
20) "820"
21) "down-after-milliseconds"
22) "3000"
23) "info-refresh"
24) "7422"
25) "role-reported"
26) "master"
27) "role-reported-time"
28) "1081377"
29) "config-epoch"
30) "0"
31) "num-slaves"
32) "1"
33) "num-other-sentinels"
34) "2"
35) "quorum"
36) "2"
37) "failover-timeout"
38) "10000"
39) "parallel-syncs"
40) "1"

```

- num-other-sentinels 값은 마스터를 모니터링하고 있는 다른 센티널의 정보를 나타냅니다.
    - 마스터를 모니터링하고 있는 다른 센티널 노드가 2대 더 존재한다는 것을 센티널이 인지하고 있음을 의미합니다.
- flags 값은 마스터의 상태를 나타냅니다.
    - 마스터의 상태가 정상적이지 않다고 판단되면 해당 값이 s_down 또는 o_down으로 변경됩니다.
- num-slaves 값은 현재 마스터에 연결된 복재본의 개수를 나타냅니다.
    - 마스터에 연결된 복제본이 1개 존재한다는 것을 센티널이 인지하고 있음을 의미합니다.

다음과 같은 커맨드를 이용하면 마스터에 연결된 복제본의 자세한 정보를 확인할 수 있습니다.

```xml
127.0.0.1:5000> SENTINEL replicas <master-name>
```

```xml
1)  "name"                  
2)  "127.0.0.1:6381"        
3)  "ip"                    
4)  "127.0.0.1"             
5)  "port"                  
6)  "6381"                  
7)  "runid"                 
8)  "0b0edd04baf69468f837351201835b3789d6acad"
9)  "flags"                
10) "slave"                
11) "link-pending-commands" 
12) "0"                    
13) "link-refcount"         
14) "1"                    
15) "last-ping-sent"        
16) "0"                    
17) "last-ok-ping-reply"    
18) "828"                  
19) "last-ping-reply"       
20) "828"                  
21) "down-after-milliseconds"
22) "3000"                 
23) "info-refresh"          
24) "8252"                 
25) "role-reported"         
26) "slave"                
27) "role-reported-time"    
28) "1272996"              
29) "master-link-down-time" 
30) "0"                    
31) "master-link-status"    
32) "ok"                   
33) "master-host"           
34) "127.0.0.1"            
35) "master-port"           
36) "6380"                 
37) "slave-priority"        
38) "100"                  
39) "slave-repl-offset"     
40) "237862"               
41) "replica-announced"     
42) "1"                    
```

# 서비스 구성하기

```java
@Configuration
public class RedisConfig {

    private static final String MASTER_NAME = "my-master";
    private static final String SENTINEL_HOST = "localhost";
    private static final int SENTINEL_PORT_1 = 5000;
    private static final int SENTINEL_PORT_2 = 5001;
    private static final int SENTINEL_PORT_3 = 5002;

    @Bean
    public RedisConnectionFactory redisConnectionFactory() {
        RedisSentinelConfiguration redisSentinelConfiguration = new RedisSentinelConfiguration()
                .master(MASTER_NAME)
                .sentinel(SENTINEL_HOST, SENTINEL_PORT_1)
                .sentinel(SENTINEL_HOST, SENTINEL_PORT_2)
                .sentinel(SENTINEL_HOST, SENTINEL_PORT_3);
        return new LettuceConnectionFactory(redisSentinelConfiguration);
    }

    @Bean
    public RedisTemplate<String, String> redisTemplate() {
        RedisTemplate<String, String> redisTemplate = new RedisTemplate<>();
        redisTemplate.setKeySerializer(new StringRedisSerializer());
        redisTemplate.setValueSerializer(new StringRedisSerializer());
        redisTemplate.setConnectionFactory(redisConnectionFactory());
        return redisTemplate;
    }
}
```

- 단일 레디스 서버 구성에서는 클라이언트가 직접 레디스 서버의 아이피 주소와 포트를 알고 있어야 합니다.
- 클라이언트는 레디스 서버에 직접 연결하고, 레디스 서버가 다운되면 수동으로 다른 서버로 연결을 변경해야 합니다.
- 센티널 구성에서는 클라이언트가 레디스 센티널 서버에 연결하여 마스터 노드의 정보를 동적으로 가져옵니다.
- 센티널 서버는 마스터의 상태를 모니터링하고 장애가 발생하면 자동으로 복제본을 새로운 마스터로 승격시킵니다.

# 페일오버 테스트

두 가지 방법을 이용해 페일오버를 발생시킬 수 있습니다.

## 커맨드를 이용한 페일오버 발생(수동 페일오버)

```xml
127.0.0.1:5000> SENTINEL FAILOVER <master-name>
```

- 센티널에 직접 접속한 뒤 해당 커맨드를 사용하면 다른 센티널의 동의를 구하지 않고도 페일오버를 바로 발생시킬 수 있습니다.
- 실제 마스터의 상태가 정상이었을 때도 이 커맨드를 사용하면 마스터와 복제본 간 롤 체인지가 발생합니다.

## 마스터 동작을 중지시켜 페일오버 발생(자동 페일오버)

직접 마스터 노드에 장애를 발생시킨 뒤 페일오버가 잘 발생하는 지 확인함으로써,

마스터의 상태가 정상이 아닐 경우 센티너에서 이를 인지하는 지 확인할 수 있습니다.

```xml
$ redis-cli -p 6780 shutdown
```

- 센티널은 주기적으로 마스터 노드에 PING 을 보내 응답이 정상적으로 돌아오는지 확인함으로써 마스터 인스턴스의 상태를 파악합니다.
- 앞서 센티널 설정 파일에 지정한 down-after-milliseconds 시간 동안 마스터에서 응답이 오지 않으면 페일오버를 트리거합니다.

위 커맨드를 이용해서 마스터의 동작을 강제로 중지시킨 뒤 로그를 확인해 페일오버 모니터링을 해보겠습니다.

### 슬레이브 (6381 포트) 로그 분석

```xml

# 설정한 3초 간 반복적으로 마스터로 연결을 시도하다 페일오버 수행
# 37935:S > 37935:M 변경
37935:S 20 Nov 2024 17:05:14.604 * Connection with master lost.
37935:S 20 Nov 2024 17:05:14.605 * Caching the disconnected master state.
37935:S 20 Nov 2024 17:05:14.605 * Reconnecting to MASTER 127.0.0.1:6380
37935:S 20 Nov 2024 17:05:14.605 * MASTER <-> REPLICA sync started
37935:S 20 Nov 2024 17:05:14.606 # Error condition on socket for SYNC: Connection refused
37935:S 20 Nov 2024 17:05:15.501 * Connecting to MASTER 127.0.0.1:6380
37935:S 20 Nov 2024 17:05:15.502 * MASTER <-> REPLICA sync started
37935:S 20 Nov 2024 17:05:15.502 # Error condition on socket for SYNC: Connection refused
37935:S 20 Nov 2024 17:05:16.514 * Connecting to MASTER 127.0.0.1:6380
37935:S 20 Nov 2024 17:05:16.515 * MASTER <-> REPLICA sync started
37935:S 20 Nov 2024 17:05:16.516 # Error condition on socket for SYNC: Connection refused
37935:S 20 Nov 2024 17:05:17.527 * Connecting to MASTER 127.0.0.1:6380
37935:S 20 Nov 2024 17:05:17.528 * MASTER <-> REPLICA sync started
37935:S 20 Nov 2024 17:05:17.528 # Error condition on socket for SYNC: Connection refused

# 페일오버 수행
37935:M 20 Nov 2024 17:05:17.903 * Discarding previously cached master state.
37935:M 20 Nov 2024 17:05:17.903 * Setting secondary replication ID to 960800b320b24098a347422d03af71d42a79b536, valid up to offset: 277016. New replication ID is a4f912f2bd3e27cb586a2bb87a88b8c27f9c430e
37935:M 20 Nov 2024 17:05:17.904 * MASTER MODE enabled (user request from 'id=7 addr=127.0.0.1:54128 laddr=127.0.0.1:6381 fd=11 name=sentinel-5eb832f7-cmd age=1464 idle=0 flags=x db=0 sub=0 psub=0 ssub=0 multi=4 qbuf=188 qbuf-free=16702 argv-mem=4 multi-mem=169 rbs=2048 rbp=1024 obl=45 oll=0 omem=0 tot-mem=20021 events=r cmd=exec user=default redir=-1 resp=2 lib-name= lib-ver=')
37935:M 20 Nov 2024 17:05:17.911 * CONFIG REWRITE executed with success.
```

1. **장애 감지 및 연결 재시도**
    - 슬레이브는 마스터(6380)와의 연결이 끊겼음을 감지하고 3초 동안 지속적으로 연결을 재시도합니다.
    - `Error condition on socket for SYNC: Connection refused` 메시지가 나타나며, 마스터가 응답하지 않는 상태임을 확인할 수 있습니다.
2. **승격(failover) 과정**
    - 센티널이 장애를 감지하고 승격 작업을 수행합니다.
    - 슬레이브(6381)가 새로운 마스터로 승격되었으며, 기존 마스터 상태를 삭제하고 새로운 설정을 반영합니다.
    - 로그에서 `37935:S` → `37935:M`으로 변경된 것을 확인할 수 있습니다.

### 센티널 (5000, 5001, 5002 포트) 로그 분석

```xml

37995:X 20 Nov 2024 16:40:50.513 # WARNING: The TCP backlog setting of 511 cannot be enforced because kern.ipc.somaxconn is set to the lower value of 128.
37995:X 20 Nov 2024 16:40:50.529 * Sentinel new configuration saved on disk
37995:X 20 Nov 2024 16:40:50.529 * Sentinel ID is bf7691772542a81d9269d5a72e86da4c9eedafcb
37995:X 20 Nov 2024 16:40:50.529 # +monitor master my-master 127.0.0.1 6380 quorum 2
37995:X 20 Nov 2024 16:40:50.530 * +slave slave 127.0.0.1:6381 127.0.0.1 6381 @ my-master 127.0.0.1 6380
37995:X 20 Nov 2024 16:40:50.536 * Sentinel new configuration saved on disk
37995:X 20 Nov 2024 16:40:55.945 * +sentinel sentinel 5eb832f7c6540bf6c357fc01421d05351da7c8ac 127.0.0.1 5001 @ my-master 127.0.0.1 6380
37995:X 20 Nov 2024 16:40:55.954 * Sentinel new configuration saved on disk
37995:X 20 Nov 2024 16:43:39.746 * +sentinel sentinel ee2a73d31fd943d37bd818ec4b787649d05d6f27 127.0.0.1 5002 @ my-master 127.0.0.1 6380
37995:X 20 Nov 2024 16:43:39.758 * Sentinel new configuration saved on disk
37995:X 20 Nov 2024 17:05:17.622 # +sdown master my-master 127.0.0.1 6380
37995:X 20 Nov 2024 17:05:17.708 * Sentinel new configuration saved on disk
37995:X 20 Nov 2024 17:05:17.709 # +new-epoch 1
37995:X 20 Nov 2024 17:05:17.719 * Sentinel new configuration saved on disk
37995:X 20 Nov 2024 17:05:17.720 # +vote-for-leader 5eb832f7c6540bf6c357fc01421d05351da7c8ac 1
37995:X 20 Nov 2024 17:05:18.769 # +odown master my-master 127.0.0.1 6380 #quorum 3/2
37995:X 20 Nov 2024 17:05:18.770 * Next failover delay: I will not start a failover before Wed Nov 20 17:05:38 2024
37995:X 20 Nov 2024 17:05:18.808 # +config-update-from sentinel 5eb832f7c6540bf6c357fc01421d05351da7c8ac 127.0.0.1 5001 @ my-master 127.0.0.1 6380
37995:X 20 Nov 2024 17:05:18.808 # +switch-master my-master 127.0.0.1 6380 127.0.0.1 6381
37995:X 20 Nov 2024 17:05:18.809 * +slave slave 127.0.0.1:6380 127.0.0.1 6380 @ my-master 127.0.0.1 6381
37995:X 20 Nov 2024 17:05:18.816 * Sentinel new configuration saved on disk
37995:X 20 Nov 2024 17:05:21.848 # +sdown slave 127.0.0.1:6380 127.0.0.1 6380 @ my-master 127.0.0.1 6381
```

1. **센티널 초기 설정**
    - 센티널이 마스터와 슬레이브(6380, 6381)를 모니터링하도록 설정됩니다.
    - 로그에서 `+monitor`, `+slave`, `+sentinel` 메시지를 통해 모니터링 상태를 확인할 수 있습니다.
2. **장애 감지**
    - `+sdown master my-master` 메시지를 통해 센티널이 마스터(6380)의 장애를 감지합니다.
    - 설정된 쿼럼(Quorum) 값(3개 중 2개)에 도달했음을 확인하는 `#quorum 3/2` 메시지가 나타납니다.
3. **새로운 마스터로 전환**
    - 센티널이 투표를 통해 새로운 마스터를 선정하고 전환합니다.
    - 로그에서 `+switch-master my-master 127.0.0.1 6380 127.0.0.1 6381` 메시지가 나타나며, 6381이 새로운 마스터로 승격되었음을 알 수 있습니다.
    - 기존 마스터(6380)는 슬레이브로 재설정됩니다. `+slave slave 127.0.0.1:6380` 메시지로 확인됩니다.
4. **장애 처리 완료**
    - 새로운 마스터가 설정되고 모든 센티널 인스턴스가 업데이트된 구성을 저장합니다.
    - `Sentinel new configuration saved on disk` 메시지를 통해 설정 저장이 완료되었음을 알 수 있습니다.

### 서비스 로그 분석

```
io.netty.channel.AbstractChannel$AnnotatedConnectException: Connection refused: /127.0.0.1:6380

```

- 기존 마스터 `6380`에 대한 연결이 거부되었습니다. 이로 인해 애플리케이션에서 `Connection refused` 예외가 발생했습니다.

```
Reconnecting, last destination was 127.0.0.1/<unresolved>:6380
Trying to get a Redis Sentinel connection for one of: [redis://localhost:5000, redis://localhost:5001, redis://localhost:5002]
Resolved Master my-master SocketAddress 127.0.0.1:6381
```

- Sentinel이 `my-master` 마스터 ID를 기준으로 새로운 마스터를 찾아 연결했습니다.
- 새로운 마스터는 **`6381`** 포트의 Redis 인스턴스로 전환된 상태입니다.

```
Connecting to Redis at localhost/<unresolved>:5000: Success
```

- Sentinel이 새로운 마스터(`6381`)에 대한 정보를 클라이언트에게 제공했고, 클라이언트가 해당 마스터에 성공적으로 연결되었습니다.