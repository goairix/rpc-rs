# rpc-rs

rpc-rs 为基于 tonic 的 Rust gRPC 服务提供注册、发现和负载均衡。服务端挂载从业务 proto 生成的服务，客户端用同一套强类型接口调用实例。部署时可以使用静态服务目录，也可以用 etcd 跟踪实例的上线和下线。支持 unary 和三种流式 RPC，错误使用标准 gRPC 状态码。

[快速开始](#快速开始) · [集成到项目](#集成到项目) · [注册服务](#注册服务) · [发现并调用服务](#发现并调用服务) · [静态映射表示例](#静态映射表示例) · [可观测性](#可观测性) · [接入指南](docs/integration.md) · [示例](examples/greeter/README.md) · [参与贡献](#参与贡献)

## 特性

- **服务发现**　从静态 JSON 或 etcd 按服务名解析实例，也可实现 `Registry` 和 `Resolver` 接入自己的注册中心。
- **负载均衡**　在可用连接间轮询，支持加权轮询和优先使用首个可用实例。更新权重时复用已有连接。
- **调用治理**　支持服务端限流，以及客户端按方法启用的重试和熔断。幂等 unary 调用的所有重试共享同一个截止时间。
- **运维与观测**　提供标准健康检查、可选的 gRPC 反射、tracing 日志和 OpenTelemetry 指标。

## 安装

在应用项目中通过 Git 添加依赖。

```sh
cargo add rpc-rs --git https://github.com/goairix/rpc-rs.git
```

etcd 和静态服务目录均为内置后端。应用在创建服务端或客户端时按配置选择，同一进程可以为不同服务使用不同后端。

## 快速开始

准备支持 2024 edition 的 Rust 工具链和 Protocol Buffers 编译器 `protoc`。在仓库根目录打开两个终端，运行自带的 Greeter 示例。它从静态目录读取本机地址，无需启动注册中心。

**终端 1** 启动服务端，监听 `127.0.0.1:45051`。

```sh
cargo run --locked -p greeter-example --bin server
```

**终端 2** 按服务名 `example.v1.Greeter` 发起调用。

```sh
cargo run --locked -p greeter-example --bin client -- Ada
```

客户端输出 `Hello, Ada! (Rust)`。在服务端终端按 Ctrl-C 即可优雅退出。[服务端源码](examples/greeter/rust/src/bin/server.rs) · [客户端源码](examples/greeter/rust/src/bin/client.rs) · [服务目录](examples/greeter/services.json)

## 集成到项目

下面以应用包 `greeter-app` 为例。假设已经按上面的安装命令添加 `rpc-rs`，并安装了 `protoc`。在应用目录添加生成业务代码所需的依赖。

```sh
cargo add tonic@0.14 tonic-prost@0.14 prost@0.14
cargo add tokio@1 --features macros,rt-multi-thread,net,signal,time
cargo add --build tonic-prost-build@0.14
```

将 [greeter.proto](examples/greeter/proto/greeter.proto) 保存到应用的 `proto/greeter.proto`。其中的 `package example.v1` 和 `service Greeter` 决定了默认注册名 `example.v1.Greeter`。在应用根目录创建 `build.rs`，让 Cargo 编译协议。

```rust
fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_prost_build::compile_protos("proto/greeter.proto")?;
    Ok(())
}
```

在 `src/lib.rs` 导出生成代码，供服务端和客户端共用。

```rust
pub mod pb {
    tonic::include_proto!("example.v1");
}
```

### 注册服务

下面使用 etcd 动态注册。先准备一个监听 `127.0.0.1:2379` 的 etcd v3 实例。将以下代码保存到 `src/bin/server.rs`。如果应用包名不同，请将 `greeter_app` 改成对应的 crate 名称。

```rust
use greeter_app::pb::{greeter_server::{Greeter, GreeterServer}, HelloReply, HelloRequest};
use rpc_rs::{naming::etcd::{EtcdConfig, EtcdRegistry}, server::RpcServer};
use std::sync::Arc;
use tokio::net::TcpListener;
use tonic::{Request, Response, Status};

struct Greetings;

#[tonic::async_trait]
impl Greeter for Greetings {
    async fn say_hello(&self, request: Request<HelloRequest>) -> Result<Response<HelloReply>, Status> {
        let name = request.into_inner().name;
        Ok(Response::new(HelloReply { greeting: format!("Hello, {name}!") }))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let listener = TcpListener::bind("127.0.0.1:45051").await?;
    let registry = Arc::new(EtcdRegistry::connect(EtcdConfig::default()).await?);
    let server = RpcServer::default()
        .add_service(GreeterServer::new(Greetings), Default::default())
        .start(listener, Some(registry.clone()));

    let result = server.until(async { let _ = tokio::signal::ctrl_c().await; }).await;
    registry.close().await?;
    result
}
```

在第一个终端运行 `cargo run --bin server`。启动时，框架将 `example.v1.Greeter` 和监听地址注册到 etcd，并维护实例租约。按 Ctrl-C 后服务端撤销注册。跨机器部署时，请通过 `RegistrationOptions::address` 填写客户端可达的通告地址。

### 发现并调用服务

将以下代码保存到 `src/bin/client.rs`。客户端使用与服务端相同的 etcd 地址和 namespace，通过服务名创建 `Discovery`。`discovery.service()` 可直接传给生成的 `GreeterClient`。

```rust
use greeter_app::pb::{greeter_client::GreeterClient, HelloRequest};
use rpc_rs::{discovery::Discovery, naming::etcd::EtcdConfig};
use std::time::Duration;
use tokio::time::{sleep, timeout};
use tonic::Request;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let resolver = EtcdConfig::default();
    let mut discovery = Discovery::connect(&resolver, "example.v1.Greeter", Default::default()).await?;
    let mut client = GreeterClient::new(discovery.service());

    let result = timeout(Duration::from_secs(5), async {
        // 首次建连是异步的，给等待实例和完成本次调用设一个总时限。
        while discovery.ready_count() == 0 {
            sleep(Duration::from_millis(20)).await;
        }
        let mut request = Request::new(HelloRequest { name: "Ada".into() });
        request.set_timeout(Duration::from_secs(2));
        client.say_hello(request).await
    }).await;

    discovery.close().await;
    println!("{}", result??.into_inner().greeting);
    Ok(())
}
```

在第二个终端运行 `cargo run --bin client`，预期输出 `Hello, Ada!`。在长期运行的应用中，应复用 `Discovery` 和生成的客户端，在应用退出时调用 `close().await`。

### 静态映射表示例

沿用上面 `greeter-app` 的依赖、proto、`build.rs` 和 `src/lib.rs`，即可用静态目录运行同一个 RPC。服务端和客户端直接接收 JSON 字符串，无需启动 etcd。

**1. 配置服务地址**

将下面的常量添加到应用的 `src/lib.rs`，供两个程序共用。实际项目中也可以将配置中心或环境变量返回的 `String` 通过 `StaticRegistry::from_json(&json)?` 传入。`service_name` 对应 proto 的全限定服务名，同名服务可以有多条不同地址的记录。

```rust
pub const SERVICES_JSON: &str = r#"{
  "instances": [
    { "service_name": "example.v1.Greeter", "ip": "127.0.0.1", "port": 45052 }
  ]
}"#;
```

**2. 服务端注册**

将以下代码保存为 `src/bin/static_server.rs`。启动时，`RpcServer` 用服务名和通告地址向 `StaticRegistry` 注册。静态目录会校验传入的配置中是否已有这条记录，匹配后才开始提供服务。

```rust
use greeter_app::pb::{greeter_server::{Greeter, GreeterServer}, HelloReply, HelloRequest};
use rpc_rs::{naming::static_registry::StaticRegistry, server::RpcServer};
use std::sync::Arc;
use tokio::net::TcpListener;
use tonic::{Request, Response, Status};

struct Greetings;

#[tonic::async_trait]
impl Greeter for Greetings {
    async fn say_hello(
        &self,
        request: Request<HelloRequest>,
    ) -> Result<Response<HelloReply>, Status> {
        let name = request.into_inner().name;
        Ok(Response::new(HelloReply { greeting: format!("Hello, {name}!") }))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let directory = Arc::new(StaticRegistry::from_json(greeter_app::SERVICES_JSON)?);
    let listener = TcpListener::bind("127.0.0.1:45052").await?;
    let server = RpcServer::default()
        .add_service(GreeterServer::new(Greetings), Default::default())
        .start(listener, Some(directory));

    server.until(async { let _ = tokio::signal::ctrl_c().await; }).await
}
```

这里直接通告监听地址。跨机器部署时，配置中的 `ip` 和 `port` 应填写客户端可达的地址。若服务监听 `0.0.0.0`，请在 `add_service` 的第二个参数中将 `RegistrationOptions::address` 设为与配置匹配的通告地址。

**3. 客户端发现并调用**

将以下代码保存为 `src/bin/static_client.rs`。客户端把目录和服务名交给 `Discovery`，由它选择已连接的实例。业务代码通过生成的 `GreeterClient` 调用 `say_hello`。

```rust
use greeter_app::pb::{greeter_client::GreeterClient, HelloRequest};
use rpc_rs::{discovery::Discovery, naming::static_registry::StaticRegistry};
use std::time::Duration;
use tokio::time::{sleep, timeout};
use tonic::Request;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let directory = StaticRegistry::from_json(greeter_app::SERVICES_JSON)?;
    let mut discovery =
        Discovery::connect(&directory, "example.v1.Greeter", Default::default()).await?;
    let mut client = GreeterClient::new(discovery.service());

    let result = timeout(Duration::from_secs(5), async {
        // 目录加载后异步建连，等待首个实例就绪再发起调用。
        while discovery.ready_count() == 0 {
            sleep(Duration::from_millis(20)).await;
        }
        let mut request = Request::new(HelloRequest { name: "Ada".into() });
        request.set_timeout(Duration::from_secs(2));
        client.say_hello(request).await
    }).await;

    discovery.close().await;
    println!("{}", result??.into_inner().greeting);
    Ok(())
}
```

在应用根目录打开两个终端，依次运行以下命令。

```sh
# 终端 1
cargo run --bin static_server

# 终端 2
cargo run --bin static_client
```

客户端应输出 `Hello, Ada!`。在第一个终端按 Ctrl-C 可优雅停机。

## 可观测性

服务端通过 `tracing` 记录每次 RPC 的完成事件，通过 OpenTelemetry 统计请求数和耗时。两者都由应用接入。下面沿用静态 Greeter 示例，将日志和指标输出到终端，便于本地验证。同一套配置也适用于使用 etcd 的服务端。[运行仓库中的可观测性示例](examples/greeter/README.md#观察请求日志和指标)

在应用的 `Cargo.toml` 的 `[dependencies]` 中添加以下依赖。

```toml
tracing-subscriber = { version = "0.3", features = ["env-filter"] }
opentelemetry = { version = "0.31", default-features = false, features = ["metrics"] }
opentelemetry_sdk = { version = "0.31", default-features = false, features = ["metrics"] }
opentelemetry-stdout = { version = "0.31", default-features = false, features = ["metrics"] }
```

在上面的 `src/bin/static_server.rs` 中补充以下导入，并替换 `main`。应用若已初始化 tracing subscriber，沿用现有 subscriber 和日志过滤配置即可。已有指标导出器的应用可直接把自己的 `Meter` 传给 `with_meter`。

```rust
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use rpc_rs::governance::GovernanceLayer;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .try_init()?;

    let directory = Arc::new(StaticRegistry::from_json(greeter_app::SERVICES_JSON)?);
    let listener = TcpListener::bind("127.0.0.1:45052").await?;
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(opentelemetry_stdout::MetricExporter::default())
        .build();
    let governance = GovernanceLayer::default()
        .with_meter(&provider.meter("greeter-app"), "greeter")
        .with_business_codes(vec![tonic::Code::InvalidArgument]);

    let server = RpcServer::default()
        .with_governance(governance)
        .add_service(GreeterServer::new(Greetings), Default::default())
        .start(listener, Some(directory));

    let result = server.until(async { let _ = tokio::signal::ctrl_c().await; }).await;
    // 等在途 RPC 结束后，再导出最后一批指标并关闭 provider。
    provider.shutdown()?;
    result
}
```

**验证一次调用**。在应用根目录的两个终端中分别运行以下命令。

```sh
# 终端 1
RUST_LOG=rpc_governance=debug cargo run --bin static_server

# 终端 2
cargo run --bin static_client
```

客户端输出 `Hello, Ada!` 后，服务端应出现一条 `rpc request completed` 日志，字段包括 `method="/example.v1.Greeter/SayHello"`、`status="OK"` 和 `duration_seconds`。成功调用记为 DEBUG，`with_business_codes` 中的错误记为 INFO，内置健康服务对可选的 `Health/Watch` 返回 `UNIMPLEMENTED` 时默认记为 DEBUG，其余失败记为 ERROR。这个配置只调整日志级别，客户端仍会收到原始 gRPC 状态码。

等待周期导出，或在服务端按 Ctrl-C 触发最后一次导出。在终端输出中查找以下指标，并按业务方法区分健康检查等其他流量。

| 指标 | 属性 | 含义 |
| --- | --- | --- |
| `greeter_rpc_requests_total` | `method`、`status` | 每次 RPC 结束时计数加一。 |
| `greeter_rpc_request_duration_seconds` | `method` | 每次 RPC 的耗时直方图，单位为秒。流式 RPC 在结束时记录一次。 |

`greeter` 是传给 `with_meter` 的指标名前缀。生产环境可以在应用侧为 provider 配置 OTLP 指标导出器，将同一组指标发送到 OpenTelemetry Collector。

## 参与贡献

欢迎提交 Issue 和 Pull Request。报告问题时请附上 Rust 版本、复现步骤和预期行为。提交改动前可在仓库根目录运行以下检查。

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
```

## 许可证

本项目采用 [MIT 许可证](LICENSE)。
