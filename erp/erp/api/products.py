from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession

from erp.crud import product as crud_product
from erp.database import get_session
from erp.schemas.product import ProductCreate, ProductResponse, ProductUpdate

router = APIRouter(prefix="/products", tags=["products"])


@router.post("", response_model=ProductResponse)
async def create_product(data: ProductCreate, session: AsyncSession = Depends(get_session)):
    existing = await crud_product.get_by_sku(session, data.sku)
    if existing:
        raise HTTPException(status_code=400, detail="SKU already exists")
    return await crud_product.create(session, data)


@router.get("", response_model=list[ProductResponse])
async def list_products(
    category: str | None = Query(None),
    keyword: str | None = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    session: AsyncSession = Depends(get_session),
):
    return await crud_product.list_all(session, category=category, keyword=keyword, limit=limit, offset=offset)


@router.get("/{product_id}", response_model=ProductResponse)
async def get_product(product_id: int, session: AsyncSession = Depends(get_session)):
    obj = await crud_product.get_by_id(session, product_id)
    if not obj:
        raise HTTPException(status_code=404, detail="Product not found")
    return obj


@router.put("/{product_id}", response_model=ProductResponse)
async def update_product(product_id: int, data: ProductUpdate, session: AsyncSession = Depends(get_session)):
    obj = await crud_product.update(session, product_id, data)
    if not obj:
        raise HTTPException(status_code=404, detail="Product not found")
    return obj


@router.delete("/{product_id}")
async def delete_product(product_id: int, session: AsyncSession = Depends(get_session)):
    ok = await crud_product.delete(session, product_id)
    if not ok:
        raise HTTPException(status_code=404, detail="Product not found")
    return {"message": "Product deleted"}
