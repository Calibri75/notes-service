from datetime import datetime
from typing import Optional

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models.reminder import Reminder


class ReminderRepository:
    def __init__(self, db: Session) -> None:
        self.db = db

    def create(
        self,
        note_id: int,
        remind_at: datetime,
        status: str = "pending",
    ) -> Reminder:
        reminder = Reminder(
            note_id=note_id,
            remind_at=remind_at,
            status=status,
        )
        self.db.add(reminder)
        self.db.commit()
        self.db.refresh(reminder)
        return reminder

    def get_by_id(self, reminder_id: int) -> Optional[Reminder]:
        stmt = select(Reminder).where(Reminder.id == reminder_id)
        return self.db.scalar(stmt)

    def list_by_note(self, note_id: int) -> list[Reminder]:
        stmt = (
            select(Reminder)
            .where(Reminder.note_id == note_id)
            .order_by(Reminder.remind_at.asc(), Reminder.id.asc())
        )
        return list(self.db.scalars(stmt).all())

    def update_status(
        self,
        reminder: Reminder,
        status: str,
        completed_at: Optional[datetime] = None,
    ) -> Reminder:
        reminder.status = status
        reminder.completed_at = completed_at
        self.db.commit()
        self.db.refresh(reminder)
        return reminder