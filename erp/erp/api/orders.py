from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession

from erp.crud import order as crud_order
from erp.database import get_session
from erp.schemas.order import OrderCreate, OrderResponse, OrderUpdate

router = APIRouter(prefix="/orders", tags=["orders"])


@router.post("", response_model=OrderResponse)
async def create_order(data: OrderCreate, session: AsyncSession = Depends(get_session)):
    try:
        return await crud_order.create(session, data)
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))


@router.get("", response_model=list[OrderResponse])
async def list_orders(
    status: str | None = Query(None),
    customer_id: int | None = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    session: AsyncSession = Depends(get_session),
):
    return await crud_order.list_all(
        session, status=status, customer_id=customer_id, limit=limit, offset=offset
    )


@router.get("/stats")
async def order_stats(session: AsyncSession = Depends(get_session)):
    return await crud_order.get_stats(session)


@router.get("/{order_id}", response_model=OrderResponse)
async def get_order(order_id: int, session: AsyncSession = Depends(get_session)):
    obj = await crud_order.get_by_id(session, order_id)
    if not obj:
        raise HTTPException(status_code=404, detail="Order not found")
    return obj


@router.put("/{order_id}", response_model=OrderResponse)
async def update_order(order_id: int, data: OrderUpdate, session: AsyncSession = Depends(get_session)):
    obj = await crud_order.update(session, order_id, data)
    if not obj:
        raise HTTPException(status_code=404, detail="Order not found")
    return obj


@router.delete("/{order_id}")
async def delete_order(order_id: int, session: AsyncSession = Depends(get_session)):
    ok = await crud_order.delete(session, order_id)
    if not ok:
        raise HTTPException(status_code=404, detail="Order not found")
    return {"message": "Order deleted"}
