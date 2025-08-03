<h1><strong>🫧</strong> 개요</h1>
<p>기존에는 쿠폰 발급 실패 시 최종적으로 DLT(Dead Letter Topic)에 메시지가 도달하면 해당 시점의 에러 로그만 확인하는 방식이었습니다. 하지만 운영 환경에서는 단순한 에러 로그뿐만 아니라, 요청이 들어온 시점부터 어떤 흐름을 따라 실패에 이르렀는지를 파악하는 것이 훨씬 중요하다고 판단했습니다. 이에 따라, 각 요청의 전체 흐름을 Trace ID 기반으로 추적할 수 있도록 시스템을 개선해 관찰 가능성(Observability) 수준을 크게 향상시켰습니다.</p>
<p>또한 쿠폰 발급이 실패해 DLT로 메시지가 도착했을 경우, 단순 로그 확인에 그치지 않고 운영 알림을 자동으로 전송하도록 구성하여 대응력을 높였습니다. 더 나아가, 에러 원인이 해결된 이후에는 DLT에 남아있던 메시지를 재처리하여 정상 흐름으로 복구하는 작업도 수행했습니다. 이로써 장애가 발생한 시점뿐만 아니라 그 이후의 복구 과정까지도 전체적으로 관리할 수 있게 되었고, 운영 안정성과 가시성을 함께 확보할 수 있었습니다.</p>
<p>본문에 들어가기 앞서, 먼저 사용한 기술과 다룬 문제에 대해 간단히 표로 정리하고 넘어가겠습니다.</p>

범주 | 기술 | 역할 및 설명
-- | -- | --
분산 추적 생성 | Micrometer Tracing | Trace ID / Span ID 자동 생성 및 전파
트레이스 수집/저장 | Grafana Tempo | Zipkin 포맷 Trace 수집, 저장, 시각화
로그 수집/분석 | Grafana Loki | Trace ID 기반 전체 로그 흐름 검색
  | Promtail | 로그 수집 에이전트, 애플리케이션 로그를 Loki로 전송
지표 수집/시각화 | Prometheus | 애플리케이션 및 Tempo 지표 수집
  | Grafana | Trace, 로그, 지표를 통합한 대시보드 제공
에러 처리 | Kafka + DLT (Dead Letter Topic) | 실패 메시지 분리 저장, Trace ID 포함 처리 흐름 추적
실시간 알림 | Grafana Alerting | Loki 기반 알림 트리거링


<h1><strong>🫧 Micrometer Tracing</strong></h1>
<p>분산 시스템 환경에서 요청의 흐름을 추적하기 위해 Trace ID 및 Span ID 기반의 트레이스 컨텍스트(Trace Context)를 생성 및 전파하는 라이브러리입니다. 이전에는 Spring Cloud Sleuth가 이러한 기능을 담당했지만, 이후 Micrometer Tracing으로 통합되어 관리되고 있습니다.</p>
<p>각 요청에 대해 고유한 Trace ID를 생성하고, 개별 서비스 단위의 작업을 Span으로 정의하여 계층 구조의 추적 정보를 구성합니다. 이 트레이스 컨텍스트는 HTTP 헤더 등의 메커니즘을 통해 서비스 간에 전파되며, 로그 프레임워크와 연동해 로그마다 해당 요청의 Trace ID 및  Span ID를 자동으로 주입합니다.</p>
<pre><code>Trace ID: abc123

└── Span A (Gateway)
    └── Span B (Service A)
        ├── Span C (Service B)
        └── Span D (DB)
</code></pre>
<p>이러한 구조는 로그를 수평적으로 나열하는 것이 아니라, 논리적인 호출 트리로 엮어주는 역할을 하며, 특정 요청에 대응하는 로그 흐름을 다각도에서 분석할 수 있도록 합니다. 따라서 개발자는 서비스 간 호출 관계 및 지연 구간, 예외 발생 지점을 정밀하게 식별할 수 있으며, 장애 분석 및 성능 병목 파악에 있어 강력한 관찰 가능성(Observability)을 제공합니다.</p>
<blockquote>
<p>[참고] Span은 시작 시각과 종료 시각(또는 지속 시간) 정보도 포함</p>
</blockquote>
<h3>Micrometer Tracing 구현체</h3>
<p>Micrometer Tracing 자체는 추상화 계층이며, 실제 구현은 Brave나 OpenTelemetry(OTEL)와 같은 추적 라이브러리를 통해 이루어집니다.  즉, Micrometer Tracing이 중심에서 트레이싱 로직을 통합적으로 다루고, 실제 동작은 Brave나 OTEL 같은 구현체가 수행하는 구조입니다. 이 정보들은 Zipkin, Tempo, Jaeger 같은 추적 시스템으로 전송되어 시각화 및 분석이 가능하게 됩니다.</p>
<p><code>build.gradle</code></p>
<pre><code class="language-jsx">
dependencies {
  // Micrometer Tracing과 Brave 라이브러리를 연결해주는 브리지 구현체
  implementation 'io.micrometer:micrometer-tracing-bridge-brave'
  // Micrometer Tracing과 OpenTelemetry(OTEL)를 연결해주는 브리지 구현체
  implementation 'io.micrometer:micrometer-tracing-bridge-otel'
}
</code></pre>
<p>OTEL은 여러 시스템에서 분산 추적과 모니터링을 쉽게 할 수 있도록 만든 오픈소스 프로젝트로, 다양한 환경과 도구와 호환성이 뛰어나 널리 사용됩니다.</p>
<p>저는 이미 Zipkin과의 연동 경험이 있어, Zipkin과 호환되는 Brave를 사용해 빠르게 분산 추적을 구현했습니다.</p>
<p>의존성 설정 후, 서비스 간 호출 관계와 요청 흐름을 정확하게 연결하고 분석할 수 있도록 아래와 같이 설정했습니다.</p>
<p><code>application.yml</code></p>
<pre><code class="language-yaml">management:
  tracing:
    enabled: true               # 분산 추적 기능 활성화
    sampling:
      probability: 1.0          # 모든 요청에 대해 추적 수행
    propagation:
      consume: B3               # 들어오는 요청의 B3 헤더를 읽음
      produce: B3_MULTI         # 다음 서비스로 B3 멀티 헤더 형식으로 전파
</code></pre>
<p>로그를 통해 요청의 흐름(Trace)을 쉽게 추적할 수 있도록 아래와 같이 패턴을 설정하고, Micrometer Tracing이 내부적으로 MDC(Mapped Diagnostic Context)에 Trace ID와 Span ID 값을 넣도록 합니다.</p>
<p><code>application.yml</code></p>
<pre><code class="language-yaml">logging:
  file:
    name: /var/log/user/app.log
  pattern:
    level: &quot;%5p [%X{traceId},%X{spanId}]&quot;
</code></pre>
<pre><code>INFO [3ffdaab09a6e1c2e,1a2f8b4e67f3f123] 쿠폰 발급 요청 처리 시작
</code></pre>
<p>이렇게 하나의 요청이 남긴 모든 로그를 Trace ID로 묶어서 추적할 수 있게 되며, 요청의 시작부터 실패까지의 흐름을 정확히 파악할 수 있습니다. 특히 분산 시스템에서 여러 서비스 간 호출이 있을 때, 이 추적 정보는 디버깅과 장애 분석에 핵심적인 단서가 됩니다.</p>
<h1><strong>🫧 Grafana Tempo</strong></h1>
<p><img src="https://github.com/user-attachments/assets/23b91a68-572e-4e08-a3b6-2669c10ce7f8" alt="image.png"></p>
<p>Grafana에서 제공하는 분산 추적 시스템으로 Brave, OpenTelemetry(OTEL)와 같은 라이브러리가 생성한 <strong>트레이스 컨텍스트</strong>를 <code>Zipkin</code> 또는 <code>OTLP(OpenTelemetry Protocol)</code> 형식으로 수신해 저장합니다.</p>
<p>수집된 추적 정보는 <strong>Grafana 대시보드와 연동되어 시각화되며</strong>, 이를 통해 요청의 흐름을 <strong>가독성 좋게 확인하고</strong>, <strong>특정 요청의 처리 시간</strong>, <strong>각 서비스별 지연 시간, 병목 지점</strong>을 직관적으로 분석할 수 있습니다.</p>
<p><img src="https://github.com/user-attachments/assets/6ff9dda1-8bf2-4849-b47c-57656cc564a8" alt="image.png"></p>
<p><strong>특히 Grafana Loki와 Grafana Tempo를 연동하여, 특정 로그 항목에서 해당 요청의 분산 추적 화면으로 직접 연결되도록 구성했습니다.</strong> 이를 통해 로그(Log)와 추적(Trace)을 하나의 흐름으로 연결해 파악할 수 있게 되었으며, 전반적인 관찰 가능성(Observability)을 크게 향상시켰습니다.</p>
<p><code>application.yml</code></p>
<pre><code class="language-yaml">management:
  zipkin:
    tracing:
      # Zipkin 프로토콜을 이용해 분산 추적 데이터를 전송할 서버 주소
      endpoint: &quot;&lt;http://tempo:9411/api/v2/spans&gt;&quot;

</code></pre>
<p><code>tempo.yml</code></p>
<pre><code class="language-yaml">server:
  # Tempo가 HTTP 요청을 수신할 포트 번호 (3200번 포트로 설정)
  http_listen_port: 3200

distributor:
  receivers:
    zipkin:
      # Zipkin 프로토콜로 전송되는 추적 데이터를 받기 위한 수신 주소와 포트
      # 모든 네트워크 인터페이스(0.0.0.0)에서 9411 포트로 수신 대기
      endpoint: &quot;0.0.0.0:9411&quot;
</code></pre>
<p>저는 Zipkin과 연동되는 Brave를 사용해 분산 추적을 구현했기 때문에, 생성된 트레이스 데이터를 Tempo로 전송하려면 Tempo가 Zipkin 프로토콜로 전송된 트레이스 데이터를 수신할 수 있도록 설정했습니다.</p>
<h1><strong>🫧 Grafana Alerting</strong></h1>
<p>쿠폰 발급 실패로 메시지가 DLT(Dead Letter Topic)에 도착했을 때, 운영자가 즉시 인지할 수 있도록 자동 알림을 설정하기 위해 Grafana Alerting을 활용했습니다.</p>
<p>Grafana Alerting은 모니터링 지표나 로그, 이벤트 조건을 기반으로 알림을 생성해 지정된 채널(이메일, Slack, PagerDuty 등)로 전달합니다.</p>
<p>이를 통해 DLT에 메시지가 쌓이는 상황을 빠르게 감지하고, 신속한 대응이 가능하도록 운영 알림 체계를 구축했습니다.</p>
<p><img src="https://github.com/user-attachments/assets/43b65b43-c5a0-4631-ba31-3b3175169e6e" alt="image.png"></p>
<h1><strong>🫧 DLT 메시지 재처리</strong></h1>
<p>분산 추적 시스템을 활용해 에러 발생 원인을 정확히 파악한 뒤, 문제를 해결한 후, 쿠폰 발급에 실패한 사용자들을 위해 DLT(Dead Letter Topic)에 쌓인 메시지를 본래 쿠폰 발급 토픽으로 재전송했습니다.</p>
<p>먼저, 수동으로 DLT 토픽에 쌓인 메시지를 직접 확인했습니다.</p>
<p><img src="https://github.com/user-attachments/assets/e4b663af-7046-4688-a018-fe5130c6e2c1" alt="image.png"></p>
<p>그 후, 해당 메시지들을 본래 쿠폰 발급 토픽으로 재전송했습니다.</p>
<p><img src="https://github.com/user-attachments/assets/e96c93f5-b559-435d-b1fd-5367f5de52ed" alt="image.png"></p>
<p>재전송 후 로그를 확인한 결과, 쿠폰이 정상적으로 발급된 것을 확인할 수 있었습니다.</p>
<pre><code class="language-yaml">INFO  Hibernate                               - insert into coupon_issues (coupon_id, status, user_id) values (?, ?, ?)
INFO  [688edfc330539fad93526ae28d3bf474] CouponIssueConsumer - 쿠폰 발급 성공. User ID: [54085]

INFO  Hibernate                               - insert into coupon_issues (coupon_id, status, user_id) values (?, ?, ?)
INFO  [688edfc3789348eb26c493eccfe038bb] CouponIssueConsumer - 쿠폰 발급 성공. User ID: [54086]

INFO  Hibernate                               - insert into coupon_issues (coupon_id, status, user_id) values (?, ?, ?)
INFO  [688edfc387ddcd4266b8abe2e10815ad] CouponIssueConsumer - 쿠폰 발급 성공. User ID: [54087]
</code></pre>
<!-- notionvc: 3c7fee31-d04e-4a2e-ba8f-c4c7a7ced4e7 -->