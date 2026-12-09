# Data

`data.NewData` 从配置打开 MySQL 连接，返回共享的 `*gorm.DB` 和清理函数。仓储可以用 `query.Use(d.DB)` 创建生成查询的入口。

把模型放在 `model/` 并登记到 `model.Models` 后，在项目根目录运行 `make gen-db`。生成器读取 Go 模型，数据库连接由接入仓储的应用在运行时初始化。
