import asyncio
import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.core.config import Settings, get_settings
from app.core.exceptions import AppError
from app.repositories.booking_repo import BookingRepository
from app.repositories.booking_stream_repo import BookingStreamRepository
from app.repositories.cache_gateway import CacheGateway, create_cache_gateway
from app.repositories.database import DatabaseGateway, create_database_gateway
from app.repositories.session_cache_repo import SessionCacheRepository
from app.repositories.session_repo import SessionRepository
from app.repositories.stock_lua_repo import StockLuaRepository
from app.routes.bookings import router as bookings_router
from app.routes.bookings_v2 import router as bookings_v2_router
from app.routes.health import router as health_router
from app.routes.sessions import router as sessions_router
from app.routes.sessions_v2 import router as sessions_v2_router
from app.schemas.common import ErrorResponse
from app.services.booking_service import close_expired_orders
from app.services.booking_v2_service import BookingV2Service
from app.services.session_cache_service import SessionCacheService

logger = logging.getLogger(__name__)


async def _sweep_orders(
    repo: BookingRepository,
    settings: Settings,
    stock_lua_repo: StockLuaRepository | None,
    cache_repo: SessionCacheRepository | None,
) -> None:
    while True:
        try:
            closed = await close_expired_orders(
                repo,
                limit=settings.order_sweep_batch_size,
                stock_lua_repo=stock_lua_repo,
                cache_repo=cache_repo,
            )
            if closed >= settings.order_sweep_batch_size:
                await asyncio.sleep(0)
                continue
        except Exception:
            logger.exception("超时关单失败，下轮重试")
        await asyncio.sleep(settings.order_sweep_interval_seconds)


def error_response(
    status: int, code: str, message: str, headers: dict[str, str] | None = None
) -> JSONResponse:
    body = ErrorResponse(code=code, message=message)
    return JSONResponse(status_code=status, content=body.model_dump(), headers=headers)


def create_app(
    settings: Settings | None = None,
    db_gateway: DatabaseGateway | None = None,
    cache_gateway: CacheGateway | None = None,
) -> FastAPI:
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        gateway = db_gateway if db_gateway is not None else create_database_gateway(settings)
        app.state.db_gateway = gateway
        app.state.booking_repo = BookingRepository(gateway) if gateway else None
        app.state.session_repo = SessionRepository(gateway) if gateway is not None else None
        sweep_task = None
        cache = cache_gateway
        try:
            if cache is None:
                cache = create_cache_gateway(settings)
            app.state.cache_gateway = cache
            cache_repo = SessionCacheRepository(cache) if cache is not None else None
            app.state.session_cache_repo = cache_repo
            app.state.stock_lua_repo = None
            app.state.booking_stream_repo = None
            app.state.booking_v2_service = None
            if cache is not None:
                stock = StockLuaRepository(cache)
                stream = BookingStreamRepository(
                    cache,
                    settings.booking_stream_key,
                    settings.booking_dlq_stream_key,
                    settings.booking_stream_group,
                    claim_idle_ms=settings.booking_stream_claim_idle_ms,
                )
                app.state.stock_lua_repo = stock
                app.state.booking_stream_repo = stream
                app.state.booking_v2_service = BookingV2Service(
                    app.state.session_repo, stock, stream, cache_repo, settings
                )
            app.state.session_cache_service = SessionCacheService(
                app.state.session_repo, cache_repo, settings
            )
            if settings.order_sweep_enabled and app.state.booking_repo is not None:
                sweep_task = asyncio.create_task(
                    _sweep_orders(
                        app.state.booking_repo, settings, app.state.stock_lua_repo, cache_repo
                    )
                )
            yield
        finally:
            if sweep_task is not None:
                sweep_task.cancel()
                with suppress(asyncio.CancelledError):
                    await sweep_task
            try:
                if cache is not None:
                    await cache.aclose()
            finally:
                if gateway is not None:
                    await gateway.dispose()

    app = FastAPI(title=settings.app_name, lifespan=lifespan)
    app.state.settings = settings

    @app.exception_handler(AppError)
    async def handle_app_error(request: Request, exc: AppError) -> JSONResponse:
        return error_response(exc.status_code, exc.code, exc.message)

    @app.exception_handler(RequestValidationError)
    async def handle_validation(request: Request, exc: RequestValidationError) -> JSONResponse:
        return error_response(422, "VALIDATION_ERROR", "请求参数校验失败")

    @app.exception_handler(StarletteHTTPException)
    async def handle_http_error(request: Request, exc: StarletteHTTPException) -> JSONResponse:
        return error_response(exc.status_code, "HTTP_ERROR", str(exc.detail), exc.headers)

    @app.exception_handler(Exception)
    async def handle_unexpected(request: Request, exc: Exception) -> JSONResponse:
        return error_response(500, "INTERNAL_ERROR", "服务器内部错误")

    app.include_router(health_router)
    app.include_router(sessions_router)
    app.include_router(bookings_router)
    app.include_router(sessions_v2_router)
    app.include_router(bookings_v2_router)
    return app


app = create_app()
