
from abc import ABC, abstractmethod
from uuid import uuid4
from message import Message, RecordManager, DeliveryStatus
from time import sleep
from random import randrange

class Consumer(ABC):
    ''' An abstract Consumer class for a message queue. '''

    def __init__(self, rm: RecordManager):
        self.id: str = str(uuid4())
        self.rm: RecordManager = rm
        self.is_available: bool = True # if consumer is available
    
    @abstractmethod
    def process_message(self, message: Message) -> None:
        ''' Processes a message from a message queue. '''
        pass

    @abstractmethod
    def on_message_complete(self, message_id: str) -> None:
        ''' Callback function on message completed processing. '''
        pass
    
    @abstractmethod
    def on_message_failed(self, message_id: str) -> None:
        ''' Callback function on message failure in processing. '''
        pass

class SimpleConsumer(Consumer):
    ''' A simple Consumer class implementation for a message queue. '''

    def __init__(self, record_manager):
        super().__init__(record_manager)
    
    def process_message(self, message):
        if not message:
            return
        
        self.is_available = False

        print(f"Consumer {self.id}: Processing message {message.id}")
        sleep(randrange(1, 5))

        print(f"Consumer {self.id}: Finished processing message {message.id}")

        if randrange(1, 100) < 20:
            self.on_message_failed(message.id)
        else:
            self.on_message_complete(message.id)

        self.is_available = True
        return

    def on_message_complete(self, message_id):
        self.rm.request_message_record_update(message_id=message_id, status=DeliveryStatus.COMPLETED)
        return
    
    def on_message_failed(self, message_id):
        self.rm.request_message_record_update(message_id=message_id,status=DeliveryStatus.FAILED)
        return
