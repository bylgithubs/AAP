from __future__ import annotations

import asyncio
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from mcp.server.fastmcp import FastMCP
from sqlalchemy import select, func

from erp.config import MCP_HOST, MCP_PORT
from erp.crud import customer as crud_customer
from erp.crud import inventory as crud_inventory
from erp.crud import order as crud_order
from erp.crud import product as crud_product
from erp.database import async_session_maker, init_db
from erp.models.customer import Customer
from erp.models.inventory import Inventory
from erp.models.order import Order
from erp.models.product import Product


mcp = FastMCP(
    "ERP Server",
    instructions="简化 ERP 系统 MCP 服务，提供客户、商品、库存、订单的增删改查及统计功能",
    host=MCP_HOST,
    port=MCP_PORT,
)


def _to_dict(obj) -> dict:
    if obj is None:
        return {}
    result = {}
    for col in obj.__table__.columns:
        val = getattr(obj, col.name)
        if hasattr(val, "isoformat"):
            val = val.isoformat()
        result[col.name] = val
    return result


def _list_to_dicts(objs) -> list[dict]:
    return [_to_dict(o) for o in objs]


async def _get_session():
    async with async_session_maker() as session:
        return session


# =============================================================================
# Customers
# =============================================================================


@mcp.tool()
async def list_customers(level: str | None = None, keyword: str | None = None, limit: int = 50) -> list[dict]:
    """查询客户列表，支持按等级(level: normal/vip/enterprise)和名称关键字(keyword)过滤。

    Args:
        level: 客户等级，可选值 normal/vip/enterprise
        keyword: 客户名称关键字模糊搜索
        limit: 返回数量上限，默认50
    """
    async with async_session_maker() as session:
        customers = await crud_customer.list_all(session, level=level, keyword=keyword, limit=limit)
        return _list_to_dicts(customers)


@mcp.tool()
async def get_customer(customer_id: int) -> dict:
    """根据ID查询单个客户信息。

    Args:
        customer_id: 客户ID
    """
    async with async_session_maker() as session:
        customer = await crud_customer.get_by_id(session, customer_id)
        if not customer:
            return {"error": f"Customer {customer_id} not found"}
        return _to_dict(customer)


@mcp.tool()
async def create_customer(name: str, email: str, phone: str | None = None, address: str | None = None, level: str = "normal") -> dict:
    """创建新客户。

    Args:
        name: 客户姓名
        email: 客户邮箱（唯一）
        phone: 联系电话
        address: 联系地址
        level: 客户等级，默认normal，可选 vip/enterprise
    """
    from erp.schemas.customer import CustomerCreate

    async with async_session_maker() as session:
        try:
            obj = await crud_customer.create(session, CustomerCreate(
                name=name, email=email, phone=phone, address=address, level=level,
            ))
            return _to_dict(obj)
        except Exception as e:
            return {"error": str(e)}


@mcp.tool()
async def update_customer(customer_id: int, name: str | None = None, email: str | None = None,
                           phone: str | None = None, address: str | None = None, level: str | None = None) -> dict:
    """更新客户信息，只传需要修改的字段。

    Args:
        customer_id: 客户ID
        name: 客户姓名
        email: 客户邮箱
        phone: 联系电话
        address: 联系地址
        level: 客户等级
    """
    from erp.schemas.customer import CustomerUpdate

    updates = {k: v for k, v in locals().items() if v is not None and k != "customer_id"}
    if not updates:
        return {"error": "No fields to update"}

    async with async_session_maker() as session:
        obj = await crud_customer.update(session, customer_id, CustomerUpdate(**updates))
        if not obj:
            return {"error": f"Customer {customer_id} not found"}
        return _to_dict(obj)


@mcp.tool()
async def delete_customer(customer_id: int) -> dict:
    """删除指定客户。

    Args:
        customer_id: 客户ID
    """
    async with async_session_maker() as session:
        ok = await crud_customer.delete(session, customer_id)
        return {"success": ok, "message": f"Customer {customer_id} deleted" if ok else f"Customer {customer_id} not found"}


# =============================================================================
# Products
# =============================================================================


@mcp.tool()
async def list_products(category: str | None = None, keyword: str | None = None, limit: int = 50) -> list[dict]:
    """查询商品列表，支持按分类(category)和名称关键字(keyword)过滤。

    Args:
        category: 商品分类，如 电子产品/家具/办公用品/生活用品
        keyword: 商品名称关键字模糊搜索
        limit: 返回数量上限，默认50
    """
    async with async_session_maker() as session:
        products = await crud_product.list_all(session, category=category, keyword=keyword, limit=limit)
        return _list_to_dicts(products)


@mcp.tool()
async def get_product(product_id: int) -> dict:
    """根据ID查询单个商品信息。

    Args:
        product_id: 商品ID
    """
    async with async_session_maker() as session:
        product = await crud_product.get_by_id(session, product_id)
        if not product:
            return {"error": f"Product {product_id} not found"}
        return _to_dict(product)


@mcp.tool()
async def create_product(sku: str, name: str, category: str, price: float, description: str | None = None) -> dict:
    """创建新商品。

    Args:
        sku: 商品SKU编号（唯一）
        name: 商品名称
        category: 商品分类
        price: 商品价格
        description: 商品描述
    """
    from erp.schemas.product import ProductCreate

    async with async_session_maker() as session:
        try:
            obj = await crud_product.create(session, ProductCreate(
                sku=sku, name=name, category=category, price=price, description=description,
            ))
            return _to_dict(obj)
        except Exception as e:
            return {"error": str(e)}


@mcp.tool()
async def update_product(product_id: int, sku: str | None = None, name: str | None = None,
                          category: str | None = None, price: float | None = None,
                          description: str | None = None) -> dict:
    """更新商品信息，只传需要修改的字段。

    Args:
        product_id: 商品ID
        sku: SKU编号
        name: 商品名称
        category: 商品分类
        price: 商品价格
        description: 商品描述
    """
    from erp.schemas.product import ProductUpdate

    updates = {k: v for k, v in locals().items() if v is not None and k != "product_id"}
    if not updates:
        return {"error": "No fields to update"}

    async with async_session_maker() as session:
        obj = await crud_product.update(session, product_id, ProductUpdate(**updates))
        if not obj:
            return {"error": f"Product {product_id} not found"}
        return _to_dict(obj)


@mcp.tool()
async def delete_product(product_id: int) -> dict:
    """删除指定商品。

    Args:
        product_id: 商品ID
    """
    async with async_session_maker() as session:
        ok = await crud_product.delete(session, product_id)
        return {"success": ok, "message": f"Product {product_id} deleted" if ok else f"Product {product_id} not found"}


# =============================================================================
# Inventory
# =============================================================================


@mcp.tool()
async def list_inventory(warehouse: str | None = None) -> list[dict]:
    """查询库存列表。

    Args:
        warehouse: 仓库名称过滤，默认main
    """
    async with async_session_maker() as session:
        items = await crud_inventory.list_all(session, warehouse=warehouse)
        return _list_to_dicts(items)


@mcp.tool()
async def get_inventory(product_id: int) -> dict:
    """查询指定商品的库存数量。

    Args:
        product_id: 商品ID
    """
    async with async_session_maker() as session:
        inv = await crud_inventory.get_by_product(session, product_id)
        if not inv:
            return {"error": f"No inventory for product {product_id}"}
        return _to_dict(inv)


@mcp.tool()
async def adjust_inventory(product_id: int, delta: int) -> dict:
    """调整库存数量（增加或减少）。

    Args:
        product_id: 商品ID
        delta: 变动量，正数增加，负数减少
    """
    async with async_session_maker() as session:
        obj = await crud_inventory.adjust(session, product_id, delta)
        if not obj:
            return {"error": f"No inventory for product {product_id}"}
        return _to_dict(obj)


# =============================================================================
# Orders
# =============================================================================


@mcp.tool()
async def list_orders(status: str | None = None, customer_id: int | None = None, limit: int = 50) -> list[dict]:
    """查询订单列表，支持按状态(status: pending/paid/shipped/completed/cancelled)和客户ID过滤。

    Args:
        status: 订单状态
        customer_id: 客户ID
        limit: 返回数量上限，默认50
    """
    async with async_session_maker() as session:
        orders = await crud_order.list_all(session, status=status, customer_id=customer_id, limit=limit)
        return _list_to_dicts(orders)


@mcp.tool()
async def get_order(order_id: int) -> dict:
    """根据ID查询订单详情。

    Args:
        order_id: 订单ID
    """
    async with async_session_maker() as session:
        order = await crud_order.get_by_id(session, order_id)
        if not order:
            return {"error": f"Order {order_id} not found"}
        return _to_dict(order)


@mcp.tool()
async def create_order(customer_id: int, product_id: int, quantity: int, remark: str | None = None) -> dict:
    """创建订单（会自动扣减库存、计算金额）。

    Args:
        customer_id: 客户ID
        product_id: 商品ID
        quantity: 购买数量
        remark: 备注
    """
    from erp.schemas.order import OrderCreate

    async with async_session_maker() as session:
        try:
            obj = await crud_order.create(session, OrderCreate(
                customer_id=customer_id, product_id=product_id,
                quantity=quantity, remark=remark,
            ))
            return _to_dict(obj)
        except ValueError as e:
            return {"error": str(e)}


@mcp.tool()
async def update_order(order_id: int, status: str | None = None, quantity: int | None = None,
                        remark: str | None = None) -> dict:
    """更新订单信息，只传需要修改的字段。

    Args:
        order_id: 订单ID
        status: 订单状态 (pending/paid/shipped/completed/cancelled)
        quantity: 购买数量
        remark: 备注
    """
    from erp.schemas.order import OrderUpdate

    updates = {k: v for k, v in locals().items() if v is not None and k != "order_id"}
    if not updates:
        return {"error": "No fields to update"}

    async with async_session_maker() as session:
        obj = await crud_order.update(session, order_id, OrderUpdate(**updates))
        if not obj:
            return {"error": f"Order {order_id} not found"}
        return _to_dict(obj)


@mcp.tool()
async def delete_order(order_id: int) -> dict:
    """删除指定订单。

    Args:
        order_id: 订单ID
    """
    async with async_session_maker() as session:
        ok = await crud_order.delete(session, order_id)
        return {"success": ok, "message": f"Order {order_id} deleted" if ok else f"Order {order_id} not found"}


# =============================================================================
# Statistics
# =============================================================================


@mcp.tool()
async def get_order_stats() -> dict:
    """获取订单统计数据（总订单数、总金额、按状态分组统计）。"""
    async with async_session_maker() as session:
        return await crud_order.get_stats(session)


@mcp.tool()
async def get_inventory_stats() -> dict:
    """获取库存统计（商品数量、库存总量、低库存预警数）。"""
    async with async_session_maker() as session:
        from sqlalchemy import select, func

        total_products = (await session.execute(select(func.count()).select_from(Product))).scalar() or 0
        total_inventory = (await session.execute(select(func.sum(Inventory.quantity)))).scalar() or 0
        low_stock = (await session.execute(
            select(func.count()).select_from(Inventory).where(Inventory.quantity < 100)
        )).scalar() or 0
        return {
            "total_products": total_products,
            "total_inventory": total_inventory,
            "low_stock_products": low_stock,
        }


@mcp.tool()
async def get_customer_stats() -> dict:
    """获取客户统计（客户总数、按等级分组）。"""
    async with async_session_maker() as session:
        total = (await session.execute(select(func.count()).select_from(Customer))).scalar() or 0

        result = await session.execute(
            select(Customer.level, func.count(Customer.id)).group_by(Customer.level)
        )
        by_level = {row[0]: row[1] for row in result.all()}

        return {
            "total_customers": total,
            "by_level": by_level,
        }


async def init() -> None:
    await init_db()


if __name__ == "__main__":
    asyncio.run(init())
    print(f"ERP MCP Server starting on http://{MCP_HOST}:{MCP_PORT}/mcp ...")
    mcp.run(transport="streamable-http")
