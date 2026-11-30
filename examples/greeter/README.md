# Greeter 跨语言示例

Rust 和 Go 各自实现一个服务端与一个客户端，共用 [greeter.proto](proto/greeter.proto) 中的 `example.v1.Greeter/SayHello`。回复末尾的语言名来自服务端。Rust 客户端默认从[静态服务目录](services.json)按名称发现实例，Go 客户端直连同一地址。

从**仓库根目录**运行以下命令。Rust 端需要 Cargo 和 `protoc`，Go 端需要 Go 1.25 或更高版本。示例使用本机端口 `45051`，一次启动一个服务端即可。

## Rust 服务端，Go 客户端

在第一个终端启动服务端。

```sh
cargo run --locked -p greeter-example --bin server
```

在第二个终端发起调用，预期输出 `Hello, Ada! (Rust)`。

```sh
(cd examples/greeter/go && GOWORK=off go run ./cmd/client Ada)
```

## Go 服务端，Rust 客户端

按 Ctrl-C 停止上一个服务端，再在第一个终端启动 Go 服务。

```sh
(cd examples/greeter/go && GOWORK=off go run ./cmd/server)
```

在第二个终端按服务名调用，预期输出 `Hello, Ada! (Go)`。

```sh
cargo run --locked -p greeter-example --bin client -- Ada
```

两个客户端都可以传入空字符串 `""` 验证服务端返回的标准状态码 `INVALID_ARGUMENT`。

## 观察请求日志和指标

在仓库根目录用两个终端运行示例。先启动 [Rust 服务端](rust/src/bin/server.rs)，开启 RPC 完成日志。

```sh
RUST_LOG=rpc_governance=debug cargo run --locked -p greeter-example --bin server
```

在第二个终端分别发送有效名字和空名字。

```sh
cargo run --locked -p greeter-example --bin client -- Ada
cargo run --locked -p greeter-example --bin client -- ""
```

服务端会为 `/example.v1.Greeter/SayHello` 输出两条完成事件。成功请求记为 DEBUG，状态为 `OK`。空名字返回 `INVALID_ARGUMENT`，按示例配置的业务错误记为 INFO，日志中的状态为 `InvalidArgument`。

客户端首次建连时还会探测 `/grpc.health.v1.Health/Watch`。内置健康服务支持 `Check`，对可选的 `Watch` 返回 `UNIMPLEMENTED`。发现层收到这份响应即可确认连接可用，服务端默认将它记为 DEBUG。

在服务端按 Ctrl-C 可立即看到最后一批指标。在标准输出中找到 `greeter_rpc_requests_total`，按上述方法名筛选后，两种状态应各计一次。`greeter_rpc_request_duration_seconds` 按方法记录耗时，单位为秒。静态目录和 etcd 模式共用这一套观测配置。

## 运行时选择发现后端

在仓库根目录编译一次 Rust 示例。

```sh
cargo build --locked -p greeter-example --bins
```

默认的[目录 JSON](services.json) 已编入示例程序。要使用自己的服务映射表，在两个终端分别设置环境变量，应用会将其内容直接传给 `StaticRegistry::from_json`。

```sh
export GREETER_SERVICES_JSON='{"instances":[{"service_name":"example.v1.Greeter","ip":"127.0.0.1","port":45051}]}'
```

在两个终端分别运行 `./target/debug/server` 和 `./target/debug/client Ada`。要切换到 etcd，先停止示例服务，再在两个终端使用同一 etcd v3 地址运行原来的二进制文件。

```sh
# 终端 1
GREETER_ETCD_ENDPOINT=http://127.0.0.1:2379 ./target/debug/server
```

```sh
# 终端 2
GREETER_ETCD_ENDPOINT=http://127.0.0.1:2379 ./target/debug/client Ada
```

`GREETER_ETCD_ENDPOINT` 是这个示例的配置项。服务端据此创建 `Registry`，客户端独立选择 `Resolver`。两个终端都使用 etcd 时，客户端能发现服务端租约下的 Greeter 实例。

## 修改协议

Rust 桩由 [build.rs](rust/build.rs) 在构建时生成。Go 桩随示例提交，修改 proto 后，安装 `protoc-gen-go` 和 `protoc-gen-go-grpc` 并重新生成。

```sh
cd examples/greeter
protoc -I proto --go_out=go --go_opt=module=example.org/greeter \
  --go-grpc_out=go --go-grpc_opt=module=example.org/greeter proto/greeter.proto
```
