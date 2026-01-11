# tRPC-Cpp 框架深度分析

> 基于 tRPC-Cpp v1.0.0 版本分析

## 一、架构设计

### 1.1 整体架构图

```mermaid
graph TB
    subgraph CALL["调用层 Call Layer"]
        S["Service 服务实体"]
        SP["ServiceProxy 服务代理"]
        RPC["RPC Interface 同步异步单向流式"]
    end
    
    subgraph COMM["通信层 Communication Layer"]
        CO["Codec 编解码"]
        SER["Serialization 序列化"]
        CP["Compression 压缩"]
        TR["Transport 传输层"]
    end
    
    subgraph RUNTIME["运行层 Runtime Layer"]
        TM["Thread Model 线程模型"]
        IOM["IO Model IO模型"]
        FB["Fiber M:N 协程模型"]
        RE["Reactor 网络IO"]
        AIO["AsyncIO 磁盘IO"]
    end
    
    subgraph PLUGIN["插件层 Plugin Layer"]
        NM["Naming 服务发现"]
        CFG["Config 配置中心"]
        MT["Metrics 监控"]
        LOG["Logging 日志"]
        TC["Tracing 调用链"]
    end
    
    S --> CO
    SP --> CO
    RPC --> S
    RPC --> SP
    CO --> SER
    CO --> CP
    SER --> TR
    CP --> TR
    TR --> TM
    TR --> IOM
    TM --> FB
    IOM --> RE
    IOM --> AIO
    
    S -.-> NM
    SP -.-> NM
    S -.-> MT
    S -.-> LOG
    S -.-> TC
    
    style S fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style SP fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style RPC fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style CO fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style SER fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style CP fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style TR fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style TM fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style IOM fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style FB fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style RE fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style AIO fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style NM fill:#f5e1ff,stroke:#333,stroke-width:2px,color:#000
    style CFG fill:#f5e1ff,stroke:#333,stroke-width:2px,color:#000
    style MT fill:#f5e1ff,stroke:#333,stroke-width:2px,color:#000
    style LOG fill:#f5e1ff,stroke:#333,stroke-width:2px,color:#000
    style TC fill:#f5e1ff,stroke:#333,stroke-width:2px,color:#000
```

### 1.2 核心分层设计

| **层级** | **模块** | **职责** | **关键实现** |
|:--------:|:--------:|:--------:|:------------|
| **调用层** | Service/ServiceProxy | 封装服务和代理实体 | 同步/异步/单向/流式调用 |
| **通信层** | Codec/Transport | 数据传输和协议编解码 | TCP/UDP/Unix Socket/SSL |
| **运行层** | Runtime | 任务调度和IO处理 | Fiber M:N/Merge/Separate |
| **插件层** | Plugin | 服务治理能力扩展 | Naming/Config/Metrics/Tracing |

### 1.3 目录结构

| **目录** | **功能描述** |
|:--------:|:------------|
| `trpc/server/` | 服务端实现，支持多Service启动、注册、平滑退出 |
| `trpc/client/` | 客户端实现，RPC调用、服务发现、负载均衡、熔断 |
| `trpc/codec/` | 编解码接口，支持扩展协议、序列化、压缩 |
| `trpc/transport/` | 网络传输，TCP/UDP/SSL/Unix Socket |
| `trpc/runtime/` | 运行环境，线程模型和IO模型封装 |
| `trpc/filter/` | 拦截器定义，tracing/metrics/logreplay |
| `trpc/naming/` | 服务发现、注册、负载均衡、熔断 |
| `trpc/config/` | 配置读取，本地/远程配置中心 |
| `trpc/metrics/` | 监控上报，counter/gauge/多维上报 |
| `trpc/stream/` | 流式RPC实现 |

## 二、功能特性

### 2.1 运行时模型（Runtime）

```mermaid
graph LR
    subgraph FIBER["Fiber M:N 协程"]
        F1["Worker Thread 1"]
        F2["Worker Thread 2"]
        F3["Worker Thread N"]
        FQ["Global Queue"]
        FC1((Fiber1))
        FC2((Fiber2))
        FC3((Fiber3))
        FC4((Fiber4))
    end
    
    subgraph MERGE["IO/Handle 合并"]
        M1["Worker 1 IO+Handle"]
        M2["Worker 2 IO+Handle"]
        M3["Worker N IO+Handle"]
        MR1[Reactor]
        MR2[Reactor]
        MR3[Reactor]
    end
    
    subgraph SEPARATE["IO/Handle 分离"]
        SI1["IO Thread 1"]
        SI2["IO Thread 2"]
        SH1["Handle Thread 1"]
        SH2["Handle Thread 2"]
        SQ["Task Queue"]
    end
    
    FQ --> F1
    FQ --> F2
    FQ --> F3
    FC1 -.-> FQ
    FC2 -.-> FQ
    FC3 -.-> FQ
    FC4 -.-> FQ
    
    M1 --> MR1
    M2 --> MR2
    M3 --> MR3
    
    SI1 --> SQ
    SI2 --> SQ
    SQ --> SH1
    SQ --> SH2
    
    style F1 fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style F2 fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style F3 fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style FQ fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style M1 fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style M2 fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style M3 fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style SI1 fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style SI2 fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style SH1 fill:#f5e1ff,stroke:#333,stroke-width:2px,color:#000
    style SH2 fill:#f5e1ff,stroke:#333,stroke-width:2px,color:#000
    style SQ fill:#e8e1ff,stroke:#333,stroke-width:2px,color:#000
```

| **Runtime类型** | **编程方式** | **优点** | **缺点** | **适用场景** |
|:-------------:|:-----------:|:--------|:--------|:-----------|
| **Fiber M:N** | 协程同步编程 | 方便编写复杂业务代码；多核并行化；低长尾延时 | 协程调度开销；高QPS/连接数场景性能下降 | CPU密集型、长尾延时敏感（推荐/搜索/广告） |
| **IO/Handle合并** | Future异步编程 | 不跨线程处理；平均延时低 | 无法多核并行；不适合阻塞/重CPU场景 | IO密集型、高QPS（接入层网关） |
| **IO/Handle分离** | Future异步编程 | 通用性强；允许部分阻塞 | 跨线程调度延时；Cache Miss | 通用场景，无极致性能要求 |

### 2.2 Fiber 协程特性

| **特性** | **描述** |
|:-------:|:--------|
| **多调度组** | 支持NUMA架构，不同CPU Node运行不同调度组，减少跨Node交互 |
| **任务窃取** | 支持调度组间Fiber窃取，分为Node内窃取和跨Node窃取 |
| **双版本调度器** | v1全局队列(通用)；v2全局+本地队列(CPU密集型优化) |
| **有界无锁队列** | 性能平稳，无内存分配延迟 |
| **同步原语** | FiberMutex/FiberLatch/FiberConditionVariable等 |
| **Pthread互操作** | 与原生线程良好兼容 |

### 2.3 插件化设计

```mermaid
graph TB
    subgraph INTERFACE["框架设计层"]
        IF1["Naming Interface"]
        IF2["Config Interface"]
        IF3["Metrics Interface"]
        IF4["Logging Interface"]
        IF5["Tracing Interface"]
    end
    
    subgraph IMPL["插件实现层"]
        P1["Polaris 北极星"]
        P2["etcd 配置中心"]
        P3["Prometheus 监控"]
        P4["CLS 日志"]
        P5["Jaeger 调用链"]
    end
    
    subgraph USER["用户使用层"]
        U["业务服务 按需引入插件"]
    end
    
    IF1 --> P1
    IF2 --> P2
    IF3 --> P3
    IF4 --> P4
    IF5 --> P5
    
    P1 --> U
    P2 --> U
    P3 --> U
    P4 --> U
    P5 --> U
    
    style IF1 fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style IF2 fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style IF3 fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style IF4 fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style IF5 fill:#f5e1ff,stroke:#333,stroke-width:2px,color:#000
    style P1 fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style P2 fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style P3 fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style P4 fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style P5 fill:#f5e1ff,stroke:#333,stroke-width:2px,color:#000
    style U fill:#ffd7d7,stroke:#333,stroke-width:2px,color:#000
```

### 2.4 拦截器（Filter）机制

**AOP面向切面编程**，通过埋点在请求处理流程中插入Filter链：

| **服务端埋点** | **说明** |
|:------------:|:--------|
| `SERVER_POST_RECV_MSG` | 收到请求并解码后，未反序列化 |
| `SERVER_PRE_RPC_INVOKE` | 请求反序列化完成，进入RPC处理前 |
| `SERVER_POST_RPC_INVOKE` | RPC处理完成，响应未序列化 |
| `SERVER_PRE_SEND_MSG` | 响应序列化完成，即将发送 |

| **客户端埋点** | **说明** |
|:------------:|:--------|
| `CLIENT_PRE_RPC_INVOKE` | 调用RPC接口后立即执行，请求未序列化 |
| `CLIENT_PRE_SEND_MSG` | 请求序列化完成，即将编码发送 |
| `CLIENT_POST_RECV_MSG` | 收到响应并解码，未反序列化 |
| `CLIENT_POST_RPC_INVOKE` | 响应反序列化完成，RPC调用结束 |

### 2.5 核心功能特性表

| **类别** | **特性** | **详细描述** |
|:-------:|:-------:|:-----------|
| **服务端** | 网络传输 | TCP/UDP/SSL/Unix Domain Socket |
| **服务端** | 开发方式 | RPC/Streaming-RPC/Non-RPC |
| **客户端** | 网络传输 | TCP/UDP/SSL |
| **客户端** | 连接方式 | 长连接(复用/连接池/Pipeline)/短连接 |
| **客户端** | 调用方式 | 同步/异步/单向/流式 |
| **序列化** | 格式支持 | Protobuf/FlatBuffers/JSON/NoOp(文本/二进制) |
| **压缩** | 算法支持 | Gzip/Zlib/Snappy/LZ4 |
| **服务治理** | 名字服务 | Polaris北极星 |
| **服务治理** | 配置中心 | etcd |
| **服务治理** | 监控 | Prometheus |
| **服务治理** | 调用链 | Jaeger/OpenTelemetry |
| **工具** | 管理接口 | Admin/TVar/RPCZ |

## 三、性能特点

### 3.1 性能测试环境

| **配置项** | **详情** |
|:--------:|:--------|
| **机器配置** | 腾讯云标准型SA2 CVM，AMD EPYC™ Rome 2.6GHz，8核16G |
| **内核版本** | Linux VM-0-13-centos 3.10.0 |
| **网络环境** | IDC内网，ping平均延迟 0.2ms |
| **编译选项** | GCC8 + O2优化 + tcmalloc(gperftools-2.9.1) |
| **测试协议** | tRPC协议，请求body 10Byte，100连接 |

### 3.2 纯服务端模式性能

> 调用链：Client --> Server(被测服务)

| **Runtime模式** | **QPS(万)** | **AVG延时(ms)** | **P90延时(ms)** | **P99延时(ms)** | **P999延时(ms)** |
|:-------------:|:-----------:|:-------------:|:-------------:|:-------------:|:--------------:|
| **Fiber(8线程)** | 50.8 | 3.36 | 4.69 | 8.36 | 13.47 |
| **合并模式(8线程)** | **57.8** | **1.46** | 3.00 | 9.72 | 17.72 |

**结论**：合并模式平均延时更低、QPS更高，因请求处理不跨线程，Cache Miss更少。

### 3.3 中转调用模式性能

> 调用链：Client --> ProxyServer(被测服务) --> Server

| **Runtime模式** | **QPS(万)** | **AVG延时(ms)** | **P90延时(ms)** | **P99延时(ms)** | **P999延时(ms)** |
|:-------------:|:-----------:|:-------------:|:-------------:|:-------------:|:--------------:|
| **Fiber(8线程)** | 20.7 | 3.57 | 4.95 | **6.33** | **7.67** |
| **合并模式(8线程)** | 20.7 | **2.12** | 5.69 | 9.18 | 11.71 |

**结论**：QPS相当，但Fiber模式长尾延时更好(P99: 6.33ms vs 9.18ms)，因网络IO和业务处理可多核并行化。

### 3.4 长尾请求抗干扰测试

> 固定QPS 1w/s，1%请求存在5ms长尾延时

| **Runtime模式** | **AVG(正常/长尾)** | **P99(正常/长尾)** | **P999(正常/长尾)** | **AVG上升率** | **P99上升率** |
|:-------------:|:----------------:|:---------------:|:----------------:|:------------:|:-----------:|
| **Fiber(8线程)** | 0.40/0.47 | 1.31/1.82 | 1.97/3.41 | **17.5%↑** | **38.9%↑** |
| **合并模式(8线程)** | 0.39/0.62 | 1.23/5.86 | 1.92/7.80 | 59.0%↑ | 376.4%↑ |

**结论**：Fiber模式受长尾请求影响小，抗干扰能力强；合并模式因单线程排队处理，影响显著。

### 3.5 性能优化技术

```mermaid
graph LR
    subgraph CPU["CPU优化"]
        C1["多线程任务调度"]
        C2["FD并发写优化"]
        C3["协程调度器v1/v2"]
    end
    
    subgraph MEM["内存优化"]
        M1["内存池"]
        M2["对象池"]
        M3["零拷贝传输"]
    end
    
    subgraph IO["IO优化"]
        I1["Reactor网络IO"]
        I2["AsyncIO磁盘IO"]
        I3["连接复用Pipeline"]
    end
    
    subgraph ARCH["架构优化"]
        A1["NUMA感知调度"]
        A2["调度组任务窃取"]
        A3["Cache友好设计"]
    end
    
    style C1 fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style C2 fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style C3 fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style M1 fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style M2 fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style M3 fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style I1 fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style I2 fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style I3 fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style A1 fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style A2 fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style A3 fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
```

| **优化类别** | **技术手段** | **效果** |
|:----------:|:----------:|:--------|
| **CPU** | 无锁任务调度、FD并发写 | 减少锁竞争，提升吞吐 |
| **内存** | 内存池、对象池、零拷贝 | 减少内存分配开销 |
| **IO** | Reactor/AsyncIO(io-uring) | 高效IO多路复用 |
| **架构** | NUMA感知、任务窃取 | 减少跨Node访问，负载均衡 |

### 3.6 网络协议支持

| **协议特性** | **支持状态** | **说明** |
|:----------:|:----------:|:--------|
| **IPv4** | ✅ 支持 | 默认协议栈 |
| **IPv6** | ✅ 支持 | 完整支持，配置`is_ipv6`或使用`[::1]:port`格式 |
| **RDMA** | ❌ 不支持 | 当前版本未实现RDMA传输 |
| **TCP** | ✅ 支持 | 主要传输协议 |
| **UDP** | ✅ 支持 | 支持UDP传输 |
| **Unix Socket** | ✅ 支持 | 进程间通信 |
| **SSL/TLS** | ✅ 支持 | 加密传输 |

## 四、时序图

### 4.1 服务端请求处理时序图

```mermaid
sequenceDiagram
    participant C as Client
    participant T as ServerTransport
    participant R as Reactor
    participant CO as Codec
    participant F as FilterChain
    participant S as Service
    participant H as RPC Handler

    C->>T: **1. 建立连接请求**
    T->>T: **2. Accept连接**
    T->>R: **3. 分发连接到Reactor**
    
    Note over R: Fiber模式: 选择调度组<br/>非Fiber模式: 选择IO线程

    loop 请求处理循环
        C->>R: **4. 发送请求数据**
        R->>CO: **5. 解码请求**
        CO->>CO: **6. 反序列化/解压缩**
        CO->>S: **7. 创建ServerContext<br/>包装成msg**
        
        S->>F: **8. SERVER_POST_RECV_MSG埋点**
        F->>F: **9. SERVER_PRE_RPC_INVOKE埋点**
        F->>H: **10. 调用注册的RPC处理函数**
        H-->>F: **11. 返回处理结果**
        F->>F: **12. SERVER_POST_RPC_INVOKE埋点**
        F->>F: **13. SERVER_PRE_SEND_MSG埋点**
        
        F->>CO: **14. 序列化/压缩响应**
        CO->>R: **15. 编码响应**
        R-->>C: **16. 发送响应**
    end

    rect rgb(230, 240, 255)
    Note over C,H: **关键点：Filter链支持中断退出，埋点配对执行**
    end
```

### 4.2 客户端调用时序图

```mermaid
sequenceDiagram
    participant U as UserCode
    participant P as ServiceProxy
    participant F as FilterChain
    participant N as Naming/Selector
    participant CO as Codec
    participant T as ClientTransport
    participant S as Server

    U->>P: **1. 调用RPC接口<br/>SayHello(ctx, req, rsp)**
    P->>P: **2. 填充ClientContext**
    
    P->>F: **3. CLIENT_PRE_RPC_INVOKE埋点**
    
    P->>N: **4. 服务发现**
    N->>N: **5. 负载均衡选择节点**
    N-->>P: **6. 返回目标IP:Port**
    
    P->>CO: **7. 序列化请求**
    CO->>CO: **8. 压缩/编码**
    
    F->>F: **9. CLIENT_PRE_SEND_MSG埋点**
    
    P->>T: **10. 获取/创建连接**
    T->>S: **11. 发送请求**
    
    S-->>T: **12. 接收响应**
    T-->>P: **13. 返回响应数据**
    
    F->>F: **14. CLIENT_POST_RECV_MSG埋点**
    
    P->>CO: **15. 解码响应**
    CO->>CO: **16. 解压缩/反序列化**
    
    F->>F: **17. CLIENT_POST_RPC_INVOKE埋点**
    
    P-->>U: **18. 返回Status和响应**

    rect rgb(255, 250, 220)
    Note over U,S: **连接模式：长连接(复用/连接池/Pipeline)/短连接**
    end
```

### 4.3 Fiber协程调度时序图

```mermaid
sequenceDiagram
    participant M as MainThread
    participant SG as SchedulingGroup
    participant Q as GlobalQueue
    participant W1 as FiberWorker1
    participant W2 as FiberWorker2
    participant TW as TimerWorker

    M->>SG: **1. 初始化调度组**
    SG->>Q: **2. 创建全局队列**
    SG->>W1: **3. 启动Worker线程1**
    SG->>W2: **4. 启动Worker线程2**
    SG->>TW: **5. 启动Timer线程**

    par 创建Fiber任务
        M->>Q: **6a. 生产Fiber任务A**
        M->>Q: **6b. 生产Fiber任务B**
    end

    W1->>Q: **7. 尝试获取任务**
    Q-->>W1: **8. 返回Fiber A**
    W1->>W1: **9. 执行Fiber A**

    W2->>Q: **10. 尝试获取任务**
    Q-->>W2: **11. 返回Fiber B**
    W2->>W2: **12. 执行Fiber B**

    Note over W1: Fiber A遇到IO等待

    W1->>Q: **13. Fiber A挂起<br/>尝试获取新任务**
    
    TW->>TW: **14. 定时器到期**
    TW->>Q: **15. 唤醒等待的Fiber**

    W1->>Q: **16. 获取被唤醒的Fiber**
    W1->>W1: **17. 继续执行Fiber A**

    rect rgb(240, 255, 240)
    Note over M,TW: **v2调度器：支持本地队列+全局队列，减少竞争**
    end
```

### 4.4 服务启动与退出时序图

```mermaid
sequenceDiagram
    participant U as UserCode
    participant A as TrpcApp
    participant R as Runtime
    participant T as TrpcServer
    participant S as Service
    participant N as NamingService

    rect rgb(230, 255, 230)
    Note over U,N: **启动流程**
    end

    U->>A: **1. 继承TrpcApp并实例化**
    A->>A: **2. 读取框架配置文件**
    A->>R: **3. 初始化Runtime<br/>线程模型/IO模型**
    A->>T: **4. 初始化TrpcServer/TrpcClient**
    A->>A: **5. 初始化插件**
    
    A->>U: **6. 调用Initialize()**
    U->>S: **7. 创建Service实例**
    U->>T: **8. RegisterService()**
    T->>N: **9. 服务注册到名字服务**
    T->>T: **10. 开始监听网络请求**

    rect rgb(255, 230, 230)
    Note over U,N: **退出流程**
    end

    U->>A: **11. 收到退出信号**
    A->>N: **12. 反注册所有Service**
    A->>T: **13. 禁用监听socket可读事件**
    A->>T: **14. 禁用已连接socket可读事件**
    A->>T: **15. 等待请求处理完成<br/>默认最多5秒**
    A->>T: **16. 关闭网络连接**
    A->>U: **17. 调用Destroy()**
    A->>A: **18. 停止插件**
    A->>R: **19. 停止Runtime**
    A->>A: **20. 释放资源**
```

## 五、函数调用链

### 5.1 服务端请求处理调用链

```text
ServerTransport::HandleMessage() - trpc/transport/server/server_transport.cc
├── Connection收到数据后触发回调
├── ServiceAdapter::HandleMessage()/HandleFiberMessage() - trpc/server/service_adapter.cc:272/347
│   ├── ServiceAdapter::CreateSTransportReqMsg() - trpc/server/service_adapter.cc:217
│   │   ├── MakeRefCounted<ServerContext>() - 创建上下文
│   │   ├── ServerCodec::ZeroCopyDecode() - trpc/codec/server_codec.h
│   │   │   └── 解码请求头部信息
│   │   ├── ServiceAdapter::ChooseService() - trpc/server/service_adapter.cc:257
│   │   │   └── 根据服务名选择Service实例
│   │   └── Service::FillServerContext() - 填充上下文信息
│   │
│   ├── RunServerFilters(SERVER_PRE_SCHED_RECV_MSG) - 调度前埋点
│   │
│   ├── MsgTaskHandler执行（调度到Worker线程/Fiber）
│   │   ├── RunServerFilters(SERVER_POST_SCHED_RECV_MSG) - 调度后埋点
│   │   │
│   │   └── Service::HandleTransportMessage() - trpc/server/service.h:57
│   │       └── ServiceImpl::HandleTransportMessage() - trpc/server/service_impl.cc:27
│   │           ├── 检查解码状态
│   │           ├── RunMessageServerFilters(SERVER_POST_RECV_MSG) - trpc/filter/server_filter_controller.cc
│   │           ├── ServiceImpl::CheckTimeoutBeforeProcess() - trpc/server/service_impl.cc:139
│   │           │   └── 检查队列等待是否超时
│   │           │
│   │           ├── ServiceImpl::Dispatch() - trpc/server/rpc/rpc_service_impl.cc
│   │           │   ├── 根据func_name查找RpcServiceMethod
│   │           │   │   └── GetUnaryRpcMethodHandler() - trpc/server/service_impl.cc:102
│   │           │   │
│   │           │   ├── RunMessageServerFilters(SERVER_PRE_RPC_INVOKE) - RPC调用前埋点
│   │           │   │
│   │           │   ├── RpcMethodHandler::Execute() - trpc/server/rpc/unary_rpc_method_handler.h:68
│   │           │   │   ├── Serialization::Deserialize() - 反序列化请求
│   │           │   │   ├── 调用用户注册的RPC处理函数
│   │           │   │   └── Serialization::Serialize() - 序列化响应
│   │           │   │
│   │           │   └── RunMessageServerFilters(SERVER_POST_RPC_INVOKE) - RPC调用后埋点
│   │           │
│   │           ├── ServerContext::CheckHandleTimeout() - 检查处理是否超时
│   │           │
│   │           ├── RunMessageServerFilters(SERVER_PRE_SEND_MSG) - 发送前埋点
│   │           │
│   │           └── ServiceImpl::ConstructUnaryResponse() - trpc/server/service_impl.cc:164
│   │               └── ServerCodec::ZeroCopyEncode() - 编码响应
│   │
│   └── ServerTransport::SendMsg() - 发送响应
│       └── RunIoFilters(SERVER_POST_IO_SEND_MSG) - IO发送后埋点
```

### 5.2 客户端调用链

```text
ServiceProxy::UnaryInvoke() - trpc/client/service_proxy.h:48
├── ServiceProxy::FillClientContext() - trpc/client/service_proxy.h:128
│   └── 填充超时、压缩、序列化等配置
│
├── ServiceProxy::CheckTimeout() - trpc/client/service_proxy.h:125
│   └── 检查请求是否已超时
│
├── FilterController::RunMessageClientFilters(CLIENT_PRE_RPC_INVOKE) - trpc/filter/client_filter_controller.cc
│
├── ServiceProxy::SelectTarget() - trpc/client/service_proxy.h:131
│   ├── Selector::Select() - trpc/naming/selector.h
│   │   ├── 服务发现获取节点列表
│   │   └── LoadBalance::Select() - 负载均衡选择节点
│   └── CircuitBreaker::Check() - 熔断检查
│
├── ClientCodec::ZeroCopyEncode() - trpc/codec/client_codec.h
│   ├── Serialization::Serialize() - 序列化请求
│   └── Compressor::Compress() - 压缩（如果配置）
│
├── FilterController::RunMessageClientFilters(CLIENT_PRE_SEND_MSG) - 发送前埋点
│
├── ServiceProxy::UnaryTransportInvoke() - trpc/client/service_proxy.h:93
│   ├── ClientTransport::SendRecv() - trpc/transport/client/client_transport.h
│   │   ├── 连接管理：获取/创建连接
│   │   │   ├── 连接复用模式：复用现有连接
│   │   │   └── 连接池模式：从池中获取空闲连接
│   │   ├── 发送请求数据
│   │   └── 等待接收响应（同步/异步）
│   │
│   └── FilterController::RunIoFilters(CLIENT_POST_IO_SEND_MSG) - IO发送后埋点
│
├── FilterController::RunMessageClientFilters(CLIENT_POST_RECV_MSG) - 收到响应后埋点
│
├── ClientCodec::ZeroCopyDecode() - trpc/codec/client_codec.h
│   ├── Compressor::Decompress() - 解压缩（如果需要）
│   └── Serialization::Deserialize() - 反序列化响应
│
├── FilterController::RunMessageClientFilters(CLIENT_POST_RPC_INVOKE) - RPC调用后埋点
│
└── 返回Status和响应给调用方
```

### 5.3 Fiber协程调度调用链

```text
StartFiberDetached() / Fiber::Start() - trpc/coroutine/fiber.h
├── FiberEntity创建 - trpc/runtime/iomodel/reactor/fiber/fiber_entity.h
│   ├── 分配协程栈空间（默认128KB）
│   ├── 设置start_proc（用户回调函数）
│   └── 初始化调度状态
│
├── SchedulingGroup::ReadyFiber() - trpc/runtime/threadmodel/fiber/scheduling_group.cc
│   ├── v1调度器：添加到全局队列
│   │   └── RunQueue::Push() - 无锁队列入队
│   │
│   └── v2调度器：优先本地队列
│       ├── 如果是当前Worker创建：LocalQueue::Push()
│       └── 否则：GlobalQueue::Push()
│
├── 唤醒等待线程
│   ├── 检查是否有轮询线程
│   └── WakeUpOneWorker() - 唤醒睡眠的Worker
│
└── FiberWorker执行循环 - trpc/runtime/threadmodel/fiber/fiber_worker.cc
    ├── GetFiber() - 获取待执行Fiber
    │   ├── v1：从全局队列获取
    │   │   └── RunQueue::Pop()
    │   │
    │   └── v2：优先本地，支持窃取
    │       ├── LocalQueue::Pop() - 本地队列优先
    │       ├── GlobalQueue::Pop() - 全局队列
    │       └── StealFromOthers() - 其他Worker窃取
    │
    ├── FiberEntity::Resume() - 恢复Fiber执行
    │   ├── 保存当前上下文
    │   ├── 切换到Fiber栈
    │   └── 跳转到start_proc执行
    │
    ├── Fiber执行用户代码
    │   ├── 遇到IO等待：FiberEntity::Yield()
    │   │   ├── 保存Fiber上下文
    │   │   └── 切换回Worker主循环
    │   │
    │   └── IO就绪后：SchedulingGroup::ReadyFiber()
    │       └── 重新加入调度队列
    │
    └── Fiber执行完成
        ├── 设置state = Finished
        └── 释放FiberEntity资源
```

### 5.4 关键数据结构

| **结构** | **文件位置** | **作用** |
|:-------:|:----------:|:--------|
| `TrpcServer` | trpc/server/trpc_server.h | 服务端主类，管理所有Service |
| `ServiceAdapter` | trpc/server/service_adapter.h | 服务适配器，连接Transport和Service |
| `Service` | trpc/server/service.h | 服务基类，处理请求 |
| `ServiceImpl` | trpc/server/service_impl.h | Service实现，包含Dispatch逻辑 |
| `ServiceProxy` | trpc/client/service_proxy.h | 客户端代理，封装RPC调用 |
| `ServerContext` | trpc/server/server_context.h | 服务端请求上下文 |
| `ClientContext` | trpc/client/client_context.h | 客户端调用上下文 |
| `FiberEntity` | trpc/runtime/.../fiber_entity.h | Fiber实体，包含协程栈和状态 |
| `SchedulingGroup` | trpc/runtime/.../scheduling_group.h | Fiber调度组 |
| `FilterController` | trpc/filter/filter_controller.h | 拦截器控制器 |

## 六、支持的网络协议

### 6.1 协议支持总览

```mermaid
graph LR
    subgraph TRANS["传输层协议"]
        TCP["TCP IPv4/IPv6"]
        UDP["UDP IPv4/IPv6"]
        UNIX["Unix Domain Socket"]
        SSL["SSL/TLS"]
    end
    
    subgraph APP["应用层协议"]
        TRPC["tRPC协议"]
        HTTP["HTTP/1.1"]
        HTTPS["HTTPS"]
        HTTP2["HTTP/2"]
        GRPC["gRPC"]
        REDIS["Redis"]
    end
    
    subgraph SER["序列化协议"]
        PB["Protobuf"]
        FB["FlatBuffers"]
        JSON["JSON"]
        NOOP["NoOp Text/Binary"]
    end
    
    subgraph COMP["压缩算法"]
        GZIP["Gzip"]
        ZLIB["Zlib"]
        SNAPPY["Snappy"]
        LZ4["LZ4"]
    end
    
    style TCP fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style UDP fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style UNIX fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style SSL fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style TRPC fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style HTTP fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style HTTPS fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style HTTP2 fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style GRPC fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style REDIS fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style PB fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style FB fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style JSON fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style NOOP fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style GZIP fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style ZLIB fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style SNAPPY fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style LZ4 fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
```

> **注意**：tRPC-Cpp **支持IPv6**，**不支持RDMA**传输

### 6.2 协议详细对比

| **协议类型** | **协议名** | **服务端** | **客户端** | **流式** | **特点** |
|:----------:|:--------:|:--------:|:--------:|:------:|:--------|
| **RPC** | tRPC | ✅ | ✅ | ✅ | 默认协议，功能最丰富，支持附件分发 |
| **RPC** | gRPC | ✅ | ✅ | ✅ | 兼容gRPC生态，基于HTTP/2 |
| **HTTP** | HTTP/1.1 | ✅ | ✅ | ❌ | RESTful API，标准HTTP服务 |
| **HTTP** | HTTPS | ✅ | ✅ | ❌ | 加密传输 |
| **HTTP** | HTTP RPC | ✅ | ✅ | ❌ | HTTP协议访问RPC服务 |
| **存储** | Redis | ❌ | ✅ | ❌ | Redis客户端协议 |

### 6.3 tRPC协议特性

tRPC协议是框架默认推荐协议，具有以下特性：

| **特性** | **描述** |
|:-------:|:--------|
| **高性能** | 针对性能优化，支持连接复用 |
| **流式传输** | 支持Client/Server/双向流式RPC |
| **附件分发** | 支持Attachment二进制数据传输 |
| **透传信息** | 支持TransInfo透传业务元数据 |
| **超时控制** | 支持全链路超时传递 |
| **压缩** | 支持多种压缩算法 |
| **IDL定义** | 基于Protobuf IDL定义接口 |

### 6.4 HTTP协议服务类型

| **服务类型** | **定义方式** | **路由方式** | **适用场景** |
|:----------:|:----------:|:----------:|:-----------|
| **HTTP标准服务** | 代码定义HttpHandler | URL路由注册 | RESTful API服务 |
| **HTTP RPC服务** | Proto文件定义 | 自动路由 | HTTP协议访问tRPC服务 |

**HTTP标准服务路由示例**：

```cpp
void SetHttpRoutes(::trpc::http::HttpRoutes& r) {
  auto handler = std::make_shared<FooHandler>();
  r.Add(::trpc::http::MethodType::GET, ::trpc::http::Path("/foo"), handler);
  r.Add(::trpc::http::MethodType::POST, ::trpc::http::Path("/foo"), handler);
}
```

### 6.5 gRPC协议支持

| **特性** | **支持状态** |
|:-------:|:-----------|
| Unary RPC | ✅ 完全支持 |
| Server Streaming | ✅ 支持 |
| Client Streaming | ✅ 支持 |
| Bidirectional Streaming | ✅ 支持 |
| 与tRPC协议切换 | ✅ 仅需修改配置`protocol: grpc` |

### 6.6 序列化与压缩

| **序列化方式** | **文件位置** | **特点** |
|:-----------:|:----------:|:--------|
| Protobuf | trpc/serialization/pb/ | 默认，高效二进制格式 |
| FlatBuffers | trpc/serialization/flatbuffers/ | 零拷贝，游戏常用 |
| JSON | trpc/serialization/json/ | 可读性好，调试方便 |
| NoOp | trpc/serialization/noop/ | 透传原始数据 |

| **压缩算法** | **特点** | **适用场景** |
|:----------:|:--------|:-----------|
| Gzip | 压缩率高 | 文本数据 |
| Zlib | 通用性强 | 通用场景 |
| Snappy | 速度快 | 实时性要求高 |
| LZ4 | 超高速 | 大数据量场景 |

### 6.7 协议扩展机制

tRPC-Cpp支持通过Codec插件扩展自定义协议：

```text
自定义协议扩展步骤：
1. 继承 ServerCodec/ClientCodec 基类
2. 实现 ZeroCopyCheck() - 协议完整性检查
3. 实现 ZeroCopyDecode() - 解码请求/响应
4. 实现 ZeroCopyEncode() - 编码请求/响应
5. 注册到 ServerCodecFactory/ClientCodecFactory
6. 配置 protocol: your_custom_protocol
```

## 七、与Kitex/gRPC对比分析

### 7.1 框架基本信息

| **维度** | **tRPC-Cpp** | **Kitex** | **gRPC** |
|:-------:|:-----------:|:--------:|:-------:|
| **开发公司** | 腾讯 | 字节跳动 | Google |
| **开源时间** | 2023年 | 2021年 | 2015年 |
| **编程语言** | C++ | Go | 多语言(C++/Java/Go等) |
| **定位** | 高性能RPC框架 | Go微服务RPC框架 | 通用RPC框架 |
| **协议设计** | 自研tRPC协议 | Thrift/Protobuf | HTTP/2 + Protobuf |

### 7.2 架构设计对比

```mermaid
graph TB
    subgraph TRPC["tRPC-Cpp 架构"]
        TC1["多Runtime支持"]
        TC2["插件化设计"]
        TC3["零拷贝优化"]
        TC4["NUMA感知调度"]
    end
    
    subgraph KITEX["Kitex 架构"]
        KT1["Netpoll网络库"]
        KT2["Thrift/Protobuf双支持"]
        KT3["自研序列化"]
        KT4["服务治理集成"]
    end
    
    subgraph GRPC["gRPC 架构"]
        GR1["HTTP/2多路复用"]
        GR2["Protobuf序列化"]
        GR3["跨语言支持"]
        GR4["Interceptor拦截器"]
    end
    
    style TC1 fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style TC2 fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style TC3 fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style TC4 fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style KT1 fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style KT2 fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style KT3 fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style KT4 fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style GR1 fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style GR2 fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style GR3 fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style GR4 fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
```

### 7.3 特性对比

| **特性** | **tRPC-Cpp** | **Kitex** | **gRPC** |
|:-------:|:-----------:|:--------:|:-------:|
| **协程支持** | ✅ M:N Fiber协程 | ✅ Go原生协程 | ❌ 线程模型 |
| **线程模型** | ✅ 3种可选(Fiber/Merge/Separate) | ✅ Go runtime | ❌ 固定线程池 |
| **零拷贝** | ✅ 支持 | ✅ 支持 | ⚠️ 部分支持 |
| **流式RPC** | ✅ 支持 | ✅ 支持 | ✅ 支持 |
| **自定义协议** | ✅ Codec插件 | ✅ 支持 | ⚠️ 有限支持 |
| **服务发现** | ✅ 插件化 | ✅ 内置 | ⚠️ 需外部实现 |
| **负载均衡** | ✅ 多策略 | ✅ 多策略 | ⚠️ 简单策略 |
| **熔断限流** | ✅ 支持 | ✅ 支持 | ❌ 需外部实现 |
| **链路追踪** | ✅ 插件支持 | ✅ 支持 | ✅ OpenTelemetry |
| **NUMA优化** | ✅ 支持 | ❌ Go层面无感知 | ❌ 不支持 |

### 7.4 tRPC-Cpp相对优势

| **优势维度** | **详细描述** |
|:----------:|:-----------|
| **C++极致性能** | 原生C++实现，无GC开销，适合延时敏感场景 |
| **多Runtime灵活性** | 3种线程模型可选，适配不同业务场景(IO密集/CPU密集/通用) |
| **Fiber M:N协程** | 用户态协程调度，同步编程风格，低长尾延时 |
| **NUMA架构优化** | 支持NUMA感知调度，减少跨Node内存访问 |
| **零拷贝设计** | 端到端零拷贝，减少内存拷贝开销 |
| **插件化架构** | 高度可扩展，协议/序列化/服务治理均可插件化 |
| **腾讯生态** | 与腾讯云服务治理体系深度集成 |

### 7.5 tRPC-Cpp相对劣势

| **劣势维度** | **详细描述** |
|:----------:|:-----------|
| **开源生态** | 相比gRPC，社区规模较小，第三方集成较少 |
| **跨语言支持** | 主要支持C++，跨语言生态不如gRPC丰富 |
| **学习曲线** | C++本身复杂度高，入门门槛较高 |
| **编译时间** | C++编译耗时较长，开发迭代效率受影响 |

### 7.6 适用场景对比

| **场景** | **推荐框架** | **原因** |
|:-------:|:----------:|:--------|
| **高性能网关** | tRPC-Cpp(Merge模式) | Cache友好，低延时，高QPS |
| **推荐/搜索服务** | tRPC-Cpp(Fiber模式) | 低长尾延时，多核并行 |
| **存储服务** | tRPC-Cpp(Merge模式+AsyncIO) | 支持io-uring，高效磁盘IO |
| **Go微服务** | Kitex | Go原生，开发效率高 |
| **跨语言服务** | gRPC | 多语言支持，生态丰富 |
| **云原生服务** | gRPC | K8s生态集成好 |

### 7.7 性能对比参考

> 注：以下数据为典型场景参考，实际性能受环境影响

| **指标** | **tRPC-Cpp** | **Kitex** | **gRPC** |
|:-------:|:-----------:|:--------:|:-------:|
| **QPS(单机8核)** | 50-60万(合并模式) | 40-50万 | 30-40万 |
| **平均延时** | <2ms | 2-3ms | 3-5ms |
| **P99延时** | <10ms | 10-15ms | 15-20ms |
| **内存占用** | 低(无GC) | 中(Go GC) | 中 |
| **CPU利用率** | 高效 | 高效 | 一般 |

### 7.8 选型建议

```mermaid
graph TD
    A["选型决策"] --> B{"语言限制?"}
    B -->|必须Go| C["Kitex"]
    B -->|必须跨语言| D["gRPC"]
    B -->|C++可接受| E{"性能要求?"}
    
    E -->|极致性能| F["tRPC-Cpp"]
    E -->|一般性能| G{"生态需求?"}
    
    G -->|腾讯云| F
    G -->|云原生K8s| D
    G -->|字节生态| C
    
    style A fill:#fff3e1,stroke:#333,stroke-width:2px,color:#000
    style B fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style C fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style D fill:#e1ffe1,stroke:#333,stroke-width:2px,color:#000
    style E fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
    style F fill:#ffe1e1,stroke:#333,stroke-width:2px,color:#000
    style G fill:#e1f5ff,stroke:#333,stroke-width:2px,color:#000
```

## 八、总结

### 8.1 tRPC-Cpp核心优势

1. **多Runtime架构**：Fiber/Merge/Separate三种模式，灵活适配不同业务场景
2. **Fiber M:N协程**：用户态协程调度，同步编程风格，低长尾延时
3. **极致性能**：零拷贝、内存池、NUMA优化，C++原生性能
4. **插件化设计**：协议、序列化、服务治理高度可扩展
5. **完善的服务治理**：服务发现、负载均衡、熔断限流、链路追踪

### 8.2 适用场景

| **场景类型** | **推荐Runtime** | **特点** |
|:----------:|:--------------:|:--------|
| 高QPS网关 | Merge | 低延时，高吞吐 |
| 推荐/搜索 | Fiber | 低长尾延时，多核并行 |
| 通用服务 | Separate | 通用，允许阻塞 |
| 存储服务 | Merge + AsyncIO | 高效磁盘IO |

### 8.3 核心数据指标

| **指标** | **Fiber模式** | **Merge模式** |
|:-------:|:------------:|:------------:|
| QPS(纯服务端) | 50.8万 | 57.8万 |
| 平均延时 | 3.36ms | 1.46ms |
| P99延时 | 8.36ms | 9.72ms |
| 长尾抗干扰 | 强(17.5%↑) | 弱(59%↑) |

---

*文档生成时间：2026年1月*
*基于 tRPC-Cpp v1.0.0 版本*


