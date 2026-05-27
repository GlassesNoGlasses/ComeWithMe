
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import Enum
from typing import Any
from uuid import uuid4

# Message Components
@dataclass
class Message():
    ''' Base message object for message queues. '''
    id: str
    data: Any
    scheduled_at: datetime
    processing_date: datetime | None = None
    creation_date: datetime = field(default_factory=datetime.now)
    ttl: timedelta = timedelta(seconds=30)
    retry_count: int = 0
    max_retries: int = 3


class Priority(Enum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"

class PriorityMessage(Message):
    priority: Priority


# Message Record Components
class DeliveryStatus(Enum):
    QUEUED = "queued"
    SENT = "sent"
    FAILED = "failed"
    COMPLETED = "completed"

@dataclass
class MessageRecord():
    id: str
    message_id: str
    status: DeliveryStatus

class RecordManager(ABC):
    ''' Manages the records of messages in a message queue. '''

    @abstractmethod
    def get_record(self, record_id: str) -> MessageRecord | None:
        ''' Fetches a record based on provided record_id. '''
        pass

    @abstractmethod
    def get_record_by_message(self, message_id: str) -> MessageRecord | None:
        ''' Fetches a record based on provided message_id. '''
        pass

    @abstractmethod
    def create_record(self, message_id: str, status: DeliveryStatus = DeliveryStatus.QUEUED, **kwargs) -> None:
        ''' Creates a new message record in record manager. '''
        pass

    @abstractmethod
    def request_message_record_update(self, message_id: str, **kwargs) -> None:
        ''' Callable request by message queues and consumers to request update of a message record. 
            Auth tokens to be used in `**kwargs` as implemented. Status of messages set with
            `status` keyword passed in `**kwargs`
            
            :raises PermissionError: if unauthorized access. 
            :raises KeyError: if invalid message_id provided. '''
        pass

    @abstractmethod
    def _update_status_queued(self, record_id: str) -> None:
        '''  Updates a record status to "QUEUED". '''
        pass

    @abstractmethod
    def _update_status_sent(self, record_id: str) -> None:
        '''  Updates a record status to "SENT". '''
        pass

    @abstractmethod
    def _update_status_failed(self, record_id: str) -> None:
        '''  Updates a record status to "FAILED". '''
        pass

    @abstractmethod
    def _update_status_completed(self, record_id: str) -> None:
        '''  Updates a record status to "COMPLETED". '''
        pass

    def _generate_record_id(self) -> str:
        return str(uuid4())

class SimpleRecordManager(RecordManager):
    ''' A simple record manager with 2 dictionaries.
        Attributes:
            records (dict[str, MessageRecord]): matches a record_id to a MessageRecord.
            messages (dict[str, str]): matches a message_id to a record_id.
    '''

    def __init__(self):
        self.records: dict[str, MessageRecord] = {}
        self.messages: dict[str, str] = {}
    
    def get_record(self, record_id):
        return self.records.get(record_id)
    
    def get_record_by_message(self, message_id):
        return self.records.get(self.messages.get(message_id))

    def create_record(self, message_id, status):
        if not message_id:
            raise ValueError(f"Error: Invalid message_id given {message_id}")
        elif message_id in self.messages:
            return
        
        record_id = self._generate_record_id()
        self.records[record_id] = MessageRecord(id=record_id, message_id=message_id, status=status)
        self.messages[message_id] = record_id
    
    def request_message_record_update(self, message_id, **kwargs):
        record_id = self.messages.get(message_id)

        if not record_id:
            raise KeyError(f"Error: message_id {message_id} could not be found in records.")
        
        new_status = kwargs.get("status")
        match new_status:
            case DeliveryStatus.QUEUED:
                self._update_status_queued(record_id)
            case DeliveryStatus.SENT:
                self._update_status_sent(record_id)
            case DeliveryStatus.FAILED:
                self._update_status_failed(record_id)
            case DeliveryStatus.COMPLETED:
                self._update_status_completed(record_id)
            case _:
                print(f"RM: No valid delivery status change found {new_status}")
    
    def _update_status_queued(self, record_id):
        record = self.get_record(record_id)

        if record:
            record.status = DeliveryStatus.QUEUED

    def _update_status_sent(self, record_id):
        record = self.get_record(record_id)

        if record:
            record.status = DeliveryStatus.SENT

    def _update_status_failed(self, record_id):
        record = self.get_record(record_id)

        if record:
            record.status = DeliveryStatus.FAILED

    def _update_status_completed(self, record_id):
        record = self.get_record(record_id)

        if record:
            record.status = DeliveryStatus.COMPLETED
