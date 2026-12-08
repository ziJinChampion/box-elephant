from pydantic import BaseModel, Field, field_validator

from box_elephant.tenancy.security import PASSWORD_MAX, PASSWORD_MIN, normalize_email


class Credentials(BaseModel):
    email: str
    password: str = Field(min_length=PASSWORD_MIN, max_length=PASSWORD_MAX)

    @field_validator("email")
    @classmethod
    def _normalize(cls, v: str) -> str:
        v = normalize_email(v)
        if "@" not in v:
            raise ValueError("email must contain @")
        return v
