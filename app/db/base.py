from sqlalchemy.orm import DeclarativeBase

class Base(DeclarativeBase):
    """
    SQLAlchemy 2.0 宣告式基底類別 (Declarative Base Class)。
    所有 ORM Models 都將繼承此類別以進行物件關係映射。
    """
    pass
