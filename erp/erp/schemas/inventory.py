from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel


class InventoryBase(BaseModel):
    product_id: int
    quantity: int = 0
    warehouse: str = "main"


class InventoryCreate(InventoryBase):
    pass


class InventoryUpdate(BaseModel):
    quantity: int | None = None
    warehouse: str | None = None


class InventoryAdjust(BaseModel):
    delta: int = 0


class InventoryResponse(InventoryBase):
    id: int
    updated_at: datetime

    model_config = {"from_attributes": True}
