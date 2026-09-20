from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI

from erp.api.customers import router as customer_router
from erp.api.inventory import router as inventory_router
from erp.api.orders import router as order_router
from erp.api.products import router as product_router
from erp.database import close_db, init_db


@asynccontextmanager
async def lifespan(app: FastAPI):
    await init_db()
    try:
        yield
    finally:
        await close_db()


app = FastAPI(title="ERP API", version="0.1.0", lifespan=lifespan)

app.include_router(customer_router, prefix="/api/v1")
app.include_router(product_router, prefix="/api/v1")
app.include_router(inventory_router, prefix="/api/v1")
app.include_router(order_router, prefix="/api/v1")


@app.get("/health")
async def health():
    return {"status": "ok"}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("main:app", host="0.0.0.0", port=8080, reload=True)
