from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from erp.models.inventory import Inventory
from erp.schemas.inventory import InventoryCreate, InventoryUpdate


async def create(session: AsyncSession, data: InventoryCreate) -> Inventory:
    obj = Inventory(**data.model_dump())
    session.add(obj)
    await session.commit()
    await session.refresh(obj)
    return obj


async def get_by_product(session: AsyncSession, product_id: int) -> Inventory | None:
    result = await session.execute(select(Inventory).where(Inventory.product_id == product_id))
    return result.scalar_one_or_none()


async def list_all(session: AsyncSession, warehouse: str | None = None) -> list[Inventory]:
    stmt = select(Inventory)
    if warehouse:
        stmt = stmt.where(Inventory.warehouse == warehouse)
    result = await session.execute(stmt)
    return list(result.scalars().all())


async def update(session: AsyncSession, product_id: int, data: InventoryUpdate) -> Inventory | None:
    obj = await get_by_product(session, product_id)
    if not obj:
        return None
    for key, value in data.model_dump(exclude_unset=True).items():
        setattr(obj, key, value)
    await session.commit()
    await session.refresh(obj)
    return obj


async def adjust(session: AsyncSession, product_id: int, delta: int) -> Inventory | None:
    obj = await get_by_product(session, product_id)
    if not obj:
        return None
    obj.quantity += delta
    await session.commit()
    await session.refresh(obj)
    return obj
