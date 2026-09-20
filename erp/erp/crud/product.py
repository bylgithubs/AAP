from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from erp.models.product import Product
from erp.schemas.product import ProductCreate, ProductUpdate


async def create(session: AsyncSession, data: ProductCreate) -> Product:
    obj = Product(**data.model_dump())
    session.add(obj)
    await session.commit()
    await session.refresh(obj)
    return obj


async def get_by_id(session: AsyncSession, product_id: int) -> Product | None:
    return await session.get(Product, product_id)


async def get_by_sku(session: AsyncSession, sku: str) -> Product | None:
    result = await session.execute(select(Product).where(Product.sku == sku))
    return result.scalar_one_or_none()


async def list_all(
    session: AsyncSession,
    category: str | None = None,
    keyword: str | None = None,
    limit: int = 100,
    offset: int = 0,
) -> list[Product]:
    stmt = select(Product)
    if category:
        stmt = stmt.where(Product.category == category)
    if keyword:
        stmt = stmt.where(Product.name.ilike(f"%{keyword}%"))
    stmt = stmt.order_by(Product.id).limit(limit).offset(offset)
    result = await session.execute(stmt)
    return list(result.scalars().all())


async def update(session: AsyncSession, product_id: int, data: ProductUpdate) -> Product | None:
    obj = await get_by_id(session, product_id)
    if not obj:
        return None
    for key, value in data.model_dump(exclude_unset=True).items():
        setattr(obj, key, value)
    await session.commit()
    await session.refresh(obj)
    return obj


async def delete(session: AsyncSession, product_id: int) -> bool:
    obj = await get_by_id(session, product_id)
    if not obj:
        return False
    await session.delete(obj)
    await session.commit()
    return True
