from pydantic import BaseModel, EmailStr

class Order(BaseModel):
    product_id: str
    quantity: int
    user_email: EmailStr
