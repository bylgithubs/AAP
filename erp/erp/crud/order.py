from __future__ import annotations

from datetime import datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from erp.models.customer import Customer
from erp.models.inventory import Inventory
from erp.models.order import Order
from erp.models.product import Product
from erp.schemas.order import OrderCreate, OrderUpdate


async def _generate_order_no() -> str:
    return f"ORD-{datetime.utcnow().strftime('%Y%m%d%H%M%S%f')[:-3]}"


async def create(session: AsyncSession, data: OrderCreate) -> Order:
    customer = await session.get(Customer, data.customer_id)
    if not customer:
        raise ValueError(f"Customer {data.customer_id} not found")

    product = await session.get(Product, data.product_id)
    if not product:
        raise ValueError(f"Product {data.product_id} not found")

    inventory = await session.execute(
        select(Inventory).where(Inventory.product_id == data.product_id)
    )
    inv = inventory.scalar_one_or_none()
    if inv and inv.quantity < data.quantity:
        raise ValueError(f"Insufficient stock for product {product.sku}: available={inv.quantity}, requested={data.quantity}")

    order_no = await _generate_order_no()
    obj = Order(
        order_no=order_no,
        customer_id=data.customer_id,
        product_id=data.product_id,
        quantity=data.quantity,
        unit_price=product.price,
        total_amount=product.price * data.quantity,
        remark=data.remark,
    )
    session.add(obj)

    if inv:
        inv.quantity -= data.quantity

    await session.commit()
    await session.refresh(obj)
    return obj


async def get_by_id(session: AsyncSession, order_id: int) -> Order | None:
    return await session.get(Order, order_id)


async def get_by_order_no(session: AsyncSession, order_no: str) -> Order | None:
    result = await session.execute(select(Order).where(Order.order_no == order_no))
    return result.scalar_one_or_none()


async def list_all(
    session: AsyncSession,
    status: str | None = None,
    customer_id: int | None = None,
    limit: int = 100,
    offset: int = 0,
) -> list[Order]:
    stmt = select(Order)
    if status:
        stmt = stmt.where(Order.status == status)
    if customer_id:
        stmt = stmt.where(Order.customer_id == customer_id)
    stmt = stmt.order_by(Order.id.desc()).limit(limit).offset(offset)
    result = await session.execute(stmt)
    return list(result.scalars().all())


async def update(session: AsyncSession, order_id: int, data: OrderUpdate) -> Order | None:
    obj = await get_by_id(session, order_id)
    if not obj:
        return None
    for key, value in data.model_dump(exclude_unset=True).items():
        setattr(obj, key, value)
    await session.commit()
    await session.refresh(obj)
    return obj


async def delete(session: AsyncSession, order_id: int) -> bool:
    obj = await get_by_id(session, order_id)
    if not obj:
        return False
    await session.delete(obj)
    await session.commit()
    return True


async def get_stats(session: AsyncSession) -> dict:
    result = await session.execute(select(Order))
    orders = list(result.scalars().all())
    total = len(orders)
    total_amount = sum(o.total_amount for o in orders)
    by_status: dict[str, int] = {}
    for o in orders:
        by_status[o.status] = by_status.get(o.status, 0) + 1
    return {
        "total_orders": total,
        "total_amount": round(total_amount, 2),
        "by_status": by_status,
    }
