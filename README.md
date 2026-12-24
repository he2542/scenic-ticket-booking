# scenic-ticket-booking

热门景区预约与限量票务高并发后端专项项目（FastAPI + MySQL 8.4 + Redis 7 + 异步削峰与压测对照）。

## 适用边界

本项目用于本地高并发专项实验，MySQL 和 Redis 的宿主机端口默认仅绑定 `127.0.0.1`。
压测时由调用方直接传入 `user_id`，接口不含登录鉴权。

## 核心架构分层

单向分层依赖（由 AST 静态测试强制守卫）：

```text
routes -> schemas / services -> repositories -> db
                  \-> core <-/
```

## 快速启动

```bash
cp .env.example .env
uv sync
uv run uvicorn app.main:app --reload
```

启动后访问：
- 健康检查：`http://127.0.0.1:8000/health`
- 接口文档：`http://127.0.0.1:8000/docs`
