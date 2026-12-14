from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.note import Note


class NoteRepository:
    def __init__(self, db: Session):
        self.db = db

    def create(
        self,
        user_id: int,
        title: str,
        content: str | None = None,
        category_id: int | None = None,
    ) -> Note:
        note = Note(
            user_id=user_id,
            title=title,
            content=content,
            category_id=category_id,
        )
        self.db.add(note)
        self.db.commit()
        self.db.refresh(note)
        return note

    def get_by_id(self, note_id: int) -> Note | None:
        return self.db.get(Note, note_id)

    def list(
        self,
        user_id: int | None = None,
        category_id: int | None = None,
    ) -> list[Note]:
        stmt = select(Note)
        if user_id is not None:
            stmt = stmt.where(Note.user_id == user_id)
        if category_id is not None:
            stmt = stmt.where(Note.category_id == category_id)
        return list(self.db.scalars(stmt).all())

    def update(self, note: Note, data: dict) -> Note:
        for field, value in data.items():
            setattr(note, field, value)
        self.db.commit()
        self.db.refresh(note)
        return note

    def delete(self, note: Note) -> None:
        self.db.delete(note)
        self.db.commit()