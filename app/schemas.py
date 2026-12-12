from typing import Literal

from pydantic import BaseModel, Field


class CreatePaymentRequest(BaseModel):
    amount_cents: int = Field(ge=50, le=99_999_999, description="Integer cents. Amounts ending in 02 are declined.")
    currency: Literal["USD"] = "USD"
    merchant_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_\-]+$")
    capture: bool = Field(default=True, description="False = authorize only; capture later.")
