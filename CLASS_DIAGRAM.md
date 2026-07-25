# sstack-server — Class Diagram

UML static-structure model of the **Binary Diameter → Kafka signaling gateway**
(`binary:sstack-server 1-0_RC11`, Spring Boot 3.5 / Java 17).
22 classes across six layers. Package root: `binary.stack`.

> The diagram below is [Mermaid](https://mermaid.js.org/). It renders automatically on
> GitHub/GitLab, in VS Code (with a Mermaid extension), IntelliJ, Obsidian, and Typora.

---

## 1. Class diagram (Mermaid)

```mermaid
classDiagram
    direction TB

    %% ---------- Bootstrap ----------
    class StackApplication {
        <<SpringBootApplication, CommandLineRunner>>
        -transportSocket : TransportSocket
        -config : StackConfig
        +main(args) void
        +run(args) void
    }

    %% ---------- Config ----------
    class StackConfig {
        <<Service, Data>>
        +static objectMapper : ObjectMapper
        -socketPort : int
        -supportedAppId : int
        -convAlgo : String
        -originHost/Ip/Realm : String
        -primaryHost/secondaryHost : String
        -kafkaProduceTopic/ConsumerTopic : String
        -socketThreads : int = 10
        -consumerThreads : int = 15
        -subsIdType : int
        -routeToSecondaryHost : int
        +getters/setters()
    }
    class RedisDsConfig {
        <<Component, Data>>
        -cacheProvider : String = REDISSON
        -cacheStoreMode : String
        -sessionToSubsCacheName : String
        -cacheSize/ttl/maxIdle : int
        -redisYmlPath : String
    }

    %% ---------- Transport ----------
    class TransportSocket {
        <<Service>>
        -diameterServer : DiameterServer
        -config : StackConfig
        +initSocket() void
    }
    class DiameterServer {
        <<Service>>
        -reqHandler : ExecutorService
        -messageSender : MessageSender
        -stackDS : SStackDatastore
        +handleClient(socket) void
        ~handleMessage(msg, socket) void
        -readFully(in, buf, len) int
        -isCER(msg) boolean
        -isDWR(msg) boolean
        +encodeCEA(hh, ee) byte[]
        +encodeDWA(hh, ee) byte[]
        -encodeAVP(code, val) byte[]
    }

    %% ---------- Messaging ----------
    class MessageSender {
        <<interface>>
        +sendMessage(Map) void
    }
    class KafkaMessageSender {
        <<Service, ConditionalOnProperty=Kafka>>
        -kafkaTemplate : KafkaTemplate
        -totalPartitions : Integer
        +sendMessage(Map) void
        +sendMessage(sid, msg, topic, key, parts) void
        ~createRecord(...) ProducerRecord
    }
    class GrpcMessageSender {
        <<Service, ConditionalOnProperty=Grpc>>
        -channel : ManagedChannel
        -stub : grpcServiceStub
        +sendMessage(Map) void
        +sendRequest(msg) void
    }
    class KafkaConsumer {
        <<Service>>
        -executorService : ExecutorService
        +onMessage(record, headers) void
    }
    class KafkaConsumerConfig {
        <<Configuration>>
        +consumerFactory() ConsumerFactory
        +kafkaListenerContainerFactory() Factory
    }
    class KafkaExecutorRunnable {
        <<Runnable, NOT a Spring bean>>
        -message : String
        -sTime : long
        +run() void
        ~buildHeader(...) ByteBuffer
        +hexStringToByteArray(s) byte[]
        +base64ToByteArray(s) byte[]
    }
    class GrpcService {
        <<Service, =Grpc, dormant>>
        -grpcServer : Server
        +startGrpcServer() void
        +stopGrpcServer() void
    }
    class GrpcServiceImpl {
        <<Service, =Grpc, dormant>>
        -executorService : ExecutorService
        +sendGrpcUniRequest(req, observer) void
    }
    class grpcServiceImplBase {
        <<generated, gRPC>>
    }

    %% ---------- Persistence ----------
    class SStackDatastore {
        <<interface>>
        +mapSessionWithSubscriber(sid, subId) boolean
        +attachSessionToSubscriber(subId, sid) boolean
        +detachSessionFromSubscriber(sid, subId) boolean
        +removeSession(sid) boolean
        +fetchSubscriptionIdOfSession(sid) String
    }
    class SStackDsRedisImpl {
        <<Service, =true>>
        -static sessionToSubscriberCache : LocalCacheImpl
        -static subsSessionListCache : LocalCacheImpl
        -redisDsConfig : RedisDsConfig
        -initLocalCacheDS(cache, name) boolean
    }
    class NoOpDataStore {
        <<Service, =false>>
        +all ops return false/null
    }
    class SessionModel {
        <<POJO>>
        +sessionId : String
        +startTimeEpocSec : long
    }

    %% ---------- Utility / shared state ----------
    class StackUtil {
        <<Service>>
        +decodeHeader(bytes) List~Integer~
        +extractAVPData(bytes, code) List
        +static extractData(avp) List
        +byteArrytoInt(b) int
    }
    class GenericUtil {
        <<Service, Component>>
        +stats : Stats
        -REGISTRY : MeterRegistry
        +publishRequestEvent(appId, cmd, flag) void
        +publishResponseEvent(appId, cmd, rc, rtt, flag) void
    }
    class StackContext {
        <<static holder>>
        +static config : StackConfig
        +static stackUtil : StackUtil
        +static genericUtil : GenericUtil
        +static kafkaListenerEndpointRegistry
        +createContext(ctx) void
        +extractDigits(n, key) Integer
    }
    class SocketUtil {
        <<Service, shared registry>>
        +static socketMap : Map
        +static config : StackConfig
        +static CCR/CCA/RAR counters (dead)
    }
    class MetricTags {
        <<constants>>
        +static String[] GX/GY/SY/RX/RC tags
    }
    class KafkaOnlineOffline {
        <<Service>>
        -config : StackConfig
        +swicthKafka() void
    }

    %% ---------- Relationships ----------
    MessageSender <|.. KafkaMessageSender : implements
    MessageSender <|.. GrpcMessageSender : implements
    SStackDatastore <|.. SStackDsRedisImpl : implements
    SStackDatastore <|.. NoOpDataStore : implements
    grpcServiceImplBase <|-- GrpcServiceImpl : extends

    StackApplication --> TransportSocket
    StackApplication --> KafkaOnlineOffline
    StackApplication ..> StackContext : createContext()
    TransportSocket --> DiameterServer
    DiameterServer --> MessageSender
    DiameterServer --> SStackDatastore
    DiameterServer --> StackUtil
    DiameterServer --> GenericUtil
    DiameterServer ..> SocketUtil : writes socketMap (on CER)

    KafkaConsumerConfig ..> KafkaConsumer : configures container
    KafkaConsumer ..> KafkaExecutorRunnable : creates
    KafkaExecutorRunnable ..> SocketUtil : reads socketMap → write peer
    KafkaExecutorRunnable --> StackContext : static bridge
    KafkaExecutorRunnable --> StackUtil
    KafkaExecutorRunnable --> GenericUtil

    GrpcService --> GrpcServiceImpl
    GrpcServiceImpl ..> KafkaExecutorRunnable : creates

    SStackDsRedisImpl --> RedisDsConfig
    SStackDsRedisImpl ..> SessionModel
    GenericUtil --> MetricTags
    StackContext ..> StackConfig
    KafkaOnlineOffline ..> SocketUtil : polls (500ms)
    KafkaOnlineOffline --> StackContext
```

> **Ubiquitous dependency (omitted from the graph for clarity):** almost every
> `@Service` injects **`StackConfig`** via `@Autowired`. It's drawn only from
> `StackContext` above; assume a `--> StackConfig` edge from every service.

---

## 2. Relationship notation

| Arrow | UML meaning | In this codebase |
|-------|-------------|------------------|
| `<|..` | Realization | class **implements** an interface |
| `<|--` | Generalization | class **extends** a superclass |
| `-->`  | Association | field / `@Autowired` **dependency** |
| `..>`  | Dependency | **creates** (`new`) or **reads/writes shared static state** |

---

## 3. Classes by layer

### L0 · Bootstrap
| Class | Stereotype | Responsibility |
|-------|-----------|----------------|
| `StackApplication` | `@SpringBootApplication`, `CommandLineRunner` | `main()`; after context is up: `StackContext.createContext()`, optional watchdog, then `initSocket()` (blocks) |

### L1 · Config
| Class | Stereotype | Responsibility |
|-------|-----------|----------------|
| `StackConfig` | `@Service("stackConfig")`, `@Data` | All `@Value` tunables; also holds the **static `ObjectMapper`** |
| `RedisDsConfig` | `@Component`, `@Data` | Cache/Redis parameters for the datastore |

### L2 · Transport
| Class | Stereotype | Responsibility |
|-------|-----------|----------------|
| `TransportSocket` | `@Service` | `ServerSocket` accept loop; one async task per connection |
| `DiameterServer` | `@Service` | Frames messages; handles **CER→CEA**, **DWR→DWA**, and the **relay** path; registers sockets |

### L3 · Messaging
| Class | Stereotype | Responsibility |
|-------|-----------|----------------|
| `MessageSender` | `interface` | Outbound abstraction |
| `KafkaMessageSender` | `@Service` `=Kafka` **(default)** | Publishes JSON envelope to `STACK_GW_PUSH`; manual partitioning |
| `GrpcMessageSender` | `@Service` `=Grpc` | Alternate outbound over gRPC (dormant) |
| `KafkaConsumer` | `@Service` | `@KafkaListener` on `STACK_GW_POP`; offloads to executor |
| `KafkaConsumerConfig` | `@Configuration` | Consumer factory + listener container beans |
| `KafkaExecutorRunnable` | `Runnable` (not a bean) | Decodes answer, routes back to the correct socket with failover |
| `GrpcService` | `@Service` `=Grpc` | Starts/stops the gRPC server (dormant) |
| `GrpcServiceImpl` | `@Service` `=Grpc` | Server side of proto → feeds `KafkaExecutorRunnable` (dormant) |

### L4 · Persistence
| Class | Stereotype | Responsibility |
|-------|-----------|----------------|
| `SStackDatastore` | `interface` | Session ↔ subscriber mapping contract |
| `SStackDsRedisImpl` | `@Service` `=true` | Redis/local hybrid cache (`tmt-cache`) |
| `NoOpDataStore` | `@Service` `=false` | No-op impl for stateless mode |
| `SessionModel` | POJO | `sessionId` + `startTimeEpocSec` |

### L5 · Utility & shared state
| Class | Stereotype | Responsibility |
|-------|-----------|----------------|
| `StackUtil` | `@Service` | Diameter header + AVP decode (incl. grouped AVP 443) |
| `GenericUtil` | `@Service`, `@Component` | Prometheus metrics per interface/command/T-bit |
| `StackContext` | static holder | Bean → **static bridge** for the non-bean runnables |
| `SocketUtil` | `@Service` | **`static socketMap`** (client IP → Socket) + dead peg counters |
| `MetricTags` | constants | Metric tag `String[]`s for GX/GY/SY/RX/RC |
| `KafkaOnlineOffline` | `@Service` | Watchdog: pause/resume consumer based on connected peers |

---

## 4. Notes & caveats

- **Conditional beans** — exactly one impl of each interface loads per profile:
  `MessageSender` → `KafkaMessageSender` (`stack.messagesender=Kafka`);
  `SStackDatastore` → `SStackDsRedisImpl` **or** `NoOpDataStore` (`stack.datastore.enabled`).
  `stack.datastore.enabled` **must** be set or the context fails (no matching bean for `DiameterServer.stackDS`).
- **Static bridge** — `KafkaExecutorRunnable` is `new`-ed per Kafka message (not autowired), so it reaches
  config/util/metrics through the `static` fields populated by `StackContext.createContext()`.
- **Dead code** — `KafkaExecutorRunnable.buildHeader()` and all `SocketUtil` peg-counters
  (`incrNwCCR`, `incrPushCCR`, …) are defined but never called; only `SocketUtil.socketMap` is live.
- **Byte-transparent relay** — the response path writes the backend's decoded bytes verbatim;
  only the CER/CEA handshake pins the stack to an interface (currently **Gy**, app-id 4).

*Generated from `src/main/java/binary/stack/**`.*
