# Kratos v3 + GORM Gen 模板

这个脚手架基于 [Kratos 官方模板](https://github.com/go-kratos/kratos-layout)，带一个可直接运行的 Greeter 服务，同时提供 Wire、MySQL 连接配置和 GORM Gen 生成入口。

## 创建和启动

在 WSL 中执行，把最后的 `my-service` 换成你的项目名。

```bash
kratos new --repo https://github.com/muouren17/Kratos-Gen-Layout.git --branch main my-service
cd my-service
kratos run
```

项目要求 Go 1.25.7 或更高版本。WSL 上安装 Go 1.24 时，可以通过 `GOTOOLCHAIN=auto` 自动选择工具链。Greeter 可以在配置 MySQL 之前运行，默认 HTTP 端口为 8000，gRPC 端口为 9000。

另开一个终端验证 HTTP 接口。

```bash
curl http://127.0.0.1:8000/helloworld/Alice
# {"message":"Hello, Alice"}
```

## 参考 Greeter 添加服务

1. 在 `api/helloworld/v1/greeter.proto` 查看 RPC 和 HTTP 路由的定义。在自己的 `api/<业务>/v1/` 定义接口后运行 `make api`。
2. 参考 `internal/service/greeter.go` 实现 RPC，参考 `internal/biz/greeter.go` 编写业务逻辑。
3. 在 `internal/server/` 注册 HTTP 和 gRPC 服务，将新构造函数加入相应的 Wire `ProviderSet`，然后运行 `make generate`。

## 接入业务数据

1. 在 `internal/data/model/` 添加自己的 GORM 模型，并在 `models.go` 的 `Models` 中登记模型值。
2. 在项目根目录运行 `make gen-db`，生成 `internal/data/query/` 下的类型安全查询。生成器读取 Go 模型，这一步无需连接数据库。
3. 接入数据库时，在仓储构造函数中使用 `*data.Data`，通过 `query.Use(d.DB)` 创建查询入口。向 Wire 加入 `data.ProviderSet`，把 `bc.GetData()` 传入注入函数，并接收初始化错误与清理函数。配置 `KRATOS_DATABASE_SOURCE` 并执行你自己的建表或迁移 SQL。

```bash
export KRATOS_DATABASE_SOURCE='app:your-password@tcp(127.0.0.1:3306)/app?timeout=5s&charset=utf8mb4&parseTime=true'
```

## 生成代码

- `make api` 从 `api/` 下的 `.proto` 生成接口绑定和 OpenAPI。
- `make config` 生成配置类型。
- `make gen-db` 更新 GORM Gen 查询。
- `make generate` 更新 Wire。
- `make all` 执行全部生成步骤。首次使用 Buf 时可以先运行 `make init`。
