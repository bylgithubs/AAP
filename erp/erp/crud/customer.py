from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from erp.models.customer import Customer
from erp.schemas.customer import CustomerCreate, CustomerUpdate


async def create(session: AsyncSession, data: CustomerCreate) -> Customer:
    obj = Customer(**data.model_dump())
    session.add(obj)
    await session.commit()
    await session.refresh(obj)
    return obj


async def get_by_id(session: AsyncSession, customer_id: int) -> Customer | None:
    return await session.get(Customer, customer_id)


async def get_by_email(session: AsyncSession, email: str) -> Customer | None:
    result = await session.execute(select(Customer).where(Customer.email == email))
    return result.scalar_one_or_none()


async def list_all(
    session: AsyncSession,
    level: str | None = None,
    keyword: str | None = None,
    limit: int = 100,
    offset: int = 0,
) -> list[Customer]:
    stmt = select(Customer)
    if level:
        stmt = stmt.where(Customer.level == level)
    if keyword:
        stmt = stmt.where(Customer.name.ilike(f"%{keyword}%"))
    stmt = stmt.order_by(Customer.id).limit(limit).offset(offset)
    result = await session.execute(stmt)
    return list(result.scalars().all())


async def update(session: AsyncSession, customer_id: int, data: CustomerUpdate) -> Customer | None:
    obj = await get_by_id(session, customer_id)
    if not obj:
        return None
    for key, value in data.model_dump(exclude_unset=True).items():
        setattr(obj, key, value)
    await session.commit()
    await session.refresh(obj)
    return obj


async def delete(session: AsyncSession, customer_id: int) -> bool:
    obj = await get_by_id(session, customer_id)
    if not obj:
        return False
    await session.delete(obj)
    await session.commit()
    return True
