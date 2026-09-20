from __future__ import annotations

import asyncio

from erp.crud import customer as crud_customer
from erp.crud import inventory as crud_inventory
from erp.crud import order as crud_order
from erp.crud import product as crud_product
from erp.database import async_session_maker, init_db
from erp.schemas.customer import CustomerCreate
from erp.schemas.inventory import InventoryCreate
from erp.schemas.order import OrderCreate
from erp.schemas.product import ProductCreate


async def seed() -> None:
    await init_db()

    async with async_session_maker() as session:
        from sqlalchemy import select, func
        from erp.models.customer import Customer

        result = await session.execute(select(func.count()).select_from(Customer))
        count = result.scalar() or 0
        if count > 0:
            print("Database already has data, skipping seed.")
            return

        print("Seeding customers...")
        customers = []
        for i, name in enumerate([
            "张三", "李四", "王五", "赵六", "钱七", "孙八", "周九", "吴十",
        ], start=1):
            level = "vip" if i <= 3 else ("enterprise" if i == 4 else "normal")
            c = await crud_customer.create(session, CustomerCreate(
                name=name,
                email=f"customer{i}@example.com",
                phone=f"138000000{i:02d}",
                address=f"北京市朝阳区某某路{i}号",
                level=level,
            ))
            customers.append(c)

        print("Seeding products...")
        products = []
        product_data = [
            ("SKU-001", "无线蓝牙耳机", "电子产品", 299.0, "高品质入耳式蓝牙耳机"),
            ("SKU-002", "智能手表", "电子产品", 899.0, "多功能智能手表"),
            ("SKU-003", "机械键盘", "电子产品", 459.0, "RGB背光机械键盘"),
            ("SKU-004", "办公椅", "家具", 1299.0, "人体工学办公椅"),
            ("SKU-005", "实木书桌", "家具", 1999.0, "北欧风格实木书桌"),
            ("SKU-006", "A4打印纸", "办公用品", 25.0, "500张A4打印纸"),
            ("SKU-007", "签字笔套装", "办公用品", 39.0, "10支装签字笔"),
            ("SKU-008", "便携水杯", "生活用品", 69.0, "500ml不锈钢保温杯"),
            ("SKU-009", "运动背包", "生活用品", 199.0, "大容量户外背包"),
            ("SKU-010", "无线鼠标", "电子产品", 159.0, "静音无线鼠标"),
        ]
        for sku, name, category, price, desc in product_data:
            p = await crud_product.create(session, ProductCreate(
                sku=sku, name=name, category=category, price=price, description=desc,
            ))
            products.append(p)

        print("Seeding inventory...")
        for p in products:
            qty = 500 + (p.id * 37) % 2000
            await crud_inventory.create(session, InventoryCreate(
                product_id=p.id, quantity=qty, warehouse="main",
            ))

        print("Seeding orders...")
        import random
        statuses = ["completed", "completed", "shipped", "pending", "cancelled"]
        for _ in range(30):
            c = random.choice(customers)
            p = random.choice(products)
            qty = random.randint(1, 10)
            try:
                order = await crud_order.create(session, OrderCreate(
                    customer_id=c.id, product_id=p.id, quantity=qty,
                    remark=f"测试订单 - {random.choice(['急件', '普通', '赠品'])}",
                ))
                if random.random() < 0.7:
                    from erp.schemas.order import OrderUpdate
                    await crud_order.update(session, order.id, OrderUpdate(status=random.choice(statuses)))
            except ValueError:
                pass

    print("Seed data completed!")


if __name__ == "__main__":
    asyncio.run(seed())
