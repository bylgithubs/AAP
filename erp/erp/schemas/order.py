from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel


class OrderBase(BaseModel):
    customer_id: int
    product_id: int
    quantity: int
    remark: str | None = None


class OrderCreate(OrderBase):
    pass


class OrderUpdate(BaseModel):
    status: str | None = None
    quantity: int | None = None
    remark: str | None = None


class OrderResponse(BaseModel):
    id: int
    order_no: str
    customer_id: int
    product_id: int
    quantity: int
    unit_price: float
    total_amount: float
    status: str
    remark: str | None = None
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}
