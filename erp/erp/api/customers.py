from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession

from erp.crud import customer as crud_customer
from erp.database import get_session
from erp.schemas.customer import CustomerCreate, CustomerResponse, CustomerUpdate

router = APIRouter(prefix="/customers", tags=["customers"])


@router.post("", response_model=CustomerResponse)
async def create_customer(data: CustomerCreate, session: AsyncSession = Depends(get_session)):
    existing = await crud_customer.get_by_email(session, data.email)
    if existing:
        raise HTTPException(status_code=400, detail="Email already registered")
    return await crud_customer.create(session, data)


@router.get("", response_model=list[CustomerResponse])
async def list_customers(
    level: str | None = Query(None),
    keyword: str | None = Query(None),
    limit: int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    session: AsyncSession = Depends(get_session),
):
    return await crud_customer.list_all(session, level=level, keyword=keyword, limit=limit, offset=offset)


@router.get("/{customer_id}", response_model=CustomerResponse)
async def get_customer(customer_id: int, session: AsyncSession = Depends(get_session)):
    obj = await crud_customer.get_by_id(session, customer_id)
    if not obj:
        raise HTTPException(status_code=404, detail="Customer not found")
    return obj


@router.put("/{customer_id}", response_model=CustomerResponse)
async def update_customer(customer_id: int, data: CustomerUpdate, session: AsyncSession = Depends(get_session)):
    obj = await crud_customer.update(session, customer_id, data)
    if not obj:
        raise HTTPException(status_code=404, detail="Customer not found")
    return obj


@router.delete("/{customer_id}")
async def delete_customer(customer_id: int, session: AsyncSession = Depends(get_session)):
    ok = await crud_customer.delete(session, customer_id)
    if not ok:
        raise HTTPException(status_code=404, detail="Customer not found")
    return {"message": "Customer deleted"}
