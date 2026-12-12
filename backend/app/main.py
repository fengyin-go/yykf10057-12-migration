"""数据校验规则引擎 后端服务入口。

启动：uvicorn app.main:app --host 127.0.0.1 --port 8000
健康检查：GET /api/health
"""
from __future__ import annotations

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from app.dispatch_feature import router as feature_router
from app.intake import router as intake_router
from app.config import settings
from app import ledger_migration
from app.routers import ROUTERS
from app.store import store

app = FastAPI(title="数据校验规则引擎", version="1.0.0")

# 若上次切换在回执生效前中断，先重放已确认的修改并完成切换，再接收流量。
store.startup()

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.allowed_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/api/health")
def health() -> dict[str, object]:
    """健康检查：确认服务已经监听、示例数据已经就绪。"""
    return {"ok": True, "app": settings.app_name, "modules": len(store.module_names())}


@app.get("/api/overview")
def overview() -> dict[str, object]:
    """运营概览：把各业务模块的待处理量汇总成看板卡片。"""
    return store.overview()


@app.get("/api/ledger/migration")
def ledger_migration_status() -> dict[str, object]:
    """台账迁移进度与已经生效的切换回执；回执未生效前 receipt 为空。"""
    return ledger_migration.status(store.path)


@app.get("/api/ledger/migration/verify")
def ledger_migration_verify() -> dict[str, object]:
    """只读复核：重新比对旧库与逐条记录表。"""
    try:
        return {"ok": True, **ledger_migration.verify(store.path)}
    except ledger_migration.MigrationError as error:
        return {"ok": False, "message": str(error)}


# 资源路由含 /api/{module}，必须放在 health / overview 之后注册，
# 否则固定路径会被动态路径抢先匹配。
app.include_router(feature_router)
app.include_router(intake_router)
for module in ROUTERS:
    app.include_router(module.router)
