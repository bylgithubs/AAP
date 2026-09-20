from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession

from erp.crud import inventory as crud_inventory
from erp.database import get_session
from erp.schemas.inventory import InventoryAdjust, InventoryCreate, InventoryResponse, InventoryUpdate

router = APIRouter(prefix="/inventory", tags=["inventory"])


@router.post("", response_model=InventoryResponse)
async def create_inventory(data: InventoryCreate, session: AsyncSession = Depends(get_session)):
    existing = await crud_inventory.get_by_product(session, data.product_id)
    if existing:
        raise HTTPException(status_code=400, detail="Inventory entry already exists for this product")
    return await crud_inventory.create(session, data)


@router.get("", response_model=list[InventoryResponse])
async def list_inventory(
    warehouse: str | None = Query(None),
    session: AsyncSession = Depends(get_session),
):
    return await crud_inventory.list_all(session, warehouse=warehouse)


@router.get("/product/{product_id}", response_model=InventoryResponse)
async def get_inventory_by_product(product_id: int, session: AsyncSession = Depends(get_session)):
    obj = await crud_inventory.get_by_product(session, product_id)
    if not obj:
        raise HTTPException(status_code=404, detail="Inventory not found")
    return obj


@router.put("/product/{product_id}", response_model=InventoryResponse)
async def update_inventory(
    product_id: int,
    data: InventoryUpdate,
    session: AsyncSession = Depends(get_session),
):
    obj = await crud_inventory.update(session, product_id, data)
    if not obj:
        raise HTTPException(status_code=404, detail="Inventory not found")
    return obj


@router.post("/product/{product_id}/adjust", response_model=InventoryResponse)
async def adjust_inventory(
    product_id: int,
    data: InventoryAdjust,
    session: AsyncSession = Depends(get_session),
):
    obj = await crud_inventory.adjust(session, product_id, data.delta)
    if not obj:
        raise HTTPException(status_code=404, detail="Inventory not found")
    return obj
