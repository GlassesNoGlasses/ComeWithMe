
from threading import Lock, Timer
from uuid import uuid4
from datetime import datetime
from typing import Any
from message import Message, RecordManager, DeliveryStatus
from consumer import Consumer
from heapq import heappop, heappush
from abc import ABC, abstractmethod

# Main Queue class
class BaseQueue():
    ''' Base queue structure for a message queue. '''

    def __init__(self, capacity: int = 100):
        ''' Initializes the message queue. 
        
            :param int (optional) capacity: max number of messages in main queue up to `capacity`. Defaults 100.
        '''
        self.capacity = max(capacity, 100)
        self.queue = []
        self.dlqueue = []
        self.enqueue_lock: Lock = Lock()
        self.dequeue_lock: Lock = Lock()
        self.tot_messages = 0
    
    def enqueue(self, message: Message):
        ''' Enqueues the message into the message queue. Messages are pushed by earliest
           "scheduled_at" field. 

           :raises OverflowError: if queue surpasses capacity.'''
        if self._get_queue_length() >= self.capacity:
            raise OverflowError(f"Error: Capacity {self.capacity} exceeded.")
        
        heappush(self.queue, (message.scheduled_at, self.tot_messages, message))
        self.tot_messages += 1

    def dequeue(self) -> Message | None:
        ''' Dequeues a message from the message queue if not empty.'''

        if self._get_queue_length() > 0:
            return heappop(self.queue)[2]
    
    def enqueue_dlq(self, message: Message) -> None:
        ''' Enqueues a message into the dead letter queue. '''
        self.dlqueue.append(message)
    
    def dequeue_dlq(self) -> Message | None:
        ''' Dequeues a message from the dead letter queue if present. Returns None else.'''
        if self._get_dlq_length() > 0:
            return self.dlqueue.pop(0)

    def _get_queue_length(self) -> int:
        return len(self.queue)

    def _get_dlq_length(self) -> int:
        return len(self.dlqueue)
    

# Message Queue Systems
class MQueue(ABC): 
    ''' Abstract message queue class system. '''

    def __init__(self, record_manager: RecordManager, consumers: list[Consumer]):
        self.rm: RecordManager = record_manager 
        self.consumers: list[Consumer] = consumers
    
    @abstractmethod
    def create_message(self, scheduled_at: datetime, data: Any, **kwargs) -> bool:
        ''' Creates a new message that is added to the queue. Returns False if a message could not be created. '''
        pass

    @abstractmethod
    def add_message(self, message: Message) -> None:
        ''' Adds a message to a message queue class `BaseQueue()`. A record is created on each call. '''
        pass

    @abstractmethod
    def fan_out_messages(self, n: int = 1):
        ''' Fans out n messages from the message queue to consumer(s). '''
        pass

    @abstractmethod
    def ack(self, message_id: str) -> None:
        ''' Acknowledges a message has been processed in the queue by a consumer. '''
        pass

    @abstractmethod
    def nack(self, message_id: str) -> None:
        ''' Acknowledges a message has failed to be processed by a consumer. '''
        pass

    def _generate_message_id(self) -> str:
        ''' Generates a new message id for a message.'''
        return str(uuid4())


class SimpleMQueue(MQueue):
    ''' A simple message queue system. Uses locks for enqueue and dequeue.
        Messages are fanned out to N consumers in a round-robin fashion. '''

    def __init__(self, rm: RecordManager, consumers: list[Consumer]):
        super().__init__(rm, consumers)
        self.queue = BaseQueue()
        self.processing_queue: dict[str, Message] = {} # messages in process
        self.processing_queue_lock: Lock = Lock()
        self.n = len(consumers)
        self.next_consumer = 0

        # processing queue checker thread
        self._ttl_thread = Timer(6, self._ttl_checker)
        self._ttl_thread.daemon = True
        self._ttl_thread.start()
    
    def create_message(self, scheduled_at, data):
        if not data or not scheduled_at:
            return False
        
        message_id = self._generate_message_id()
        self.rm.create_record(message_id, status=DeliveryStatus.QUEUED)
        message = Message(id=message_id, data=data, scheduled_at=scheduled_at)
        self.add_message(message)
        return True
    
    def add_message(self, message):
        try:
            with self.queue.enqueue_lock:
                self.queue.enqueue(message)
        except OverflowError as e:
            print(e)
    
    def fan_out_messages(self, n) -> int:
        ''' Fans out n messages in a round-robin fashion. If a consumer is not available,
            the next consumer is attempted. Returns total number of successful messages sent. '''
        if n <= 0:
            return
        
        tot_messages = min(self.queue._get_queue_length(), n)
        count = 0
        
        for _ in range(self.n):
            if count >= tot_messages:
                break
    
            self.next_consumer = (self.next_consumer + 1) % self.n
            consumer = self.consumers[self.next_consumer]
            if not consumer.is_available:
                continue

            message = self.queue.dequeue()
            if not message:
                continue

            message.processing_date = datetime.now()
            with self.processing_queue_lock:
                self.processing_queue[message.id] = message
            self.rm.request_message_record_update(message_id=message.id, status=DeliveryStatus.SENT)
            consumer.process_message(message)
            count += 1
        
        return count

    def ack(self, message_id):
        self.rm.request_message_record_update(message_id=message_id, status=DeliveryStatus.COMPLETED)
        with self.processing_queue_lock:
            del self.processing_queue[message_id]

        return
    
    def nack(self, message_id):
        with self.processing_queue_lock:
            message = self.processing_queue[message_id]
            message.retry_count += 1
            del self.processing_queue[message_id]
        self._retry_message(message)

        return
    
    def _ttl_checker(self):
        ''' Periodically checks the processing queue for messages passed TTL, defaults every 6 seconds.
            Verifies either `COMPLETED` or `FAILED` status of a message in record manager, calling `ack`
            and `nack`, respectively. 
            
            :raises LookupError: if a message does not have a valid message record.
        '''
        for m_id, message in list(self.processing_queue.items()):
            message_record = self.rm.get_record_by_message(m_id)
            if not message_record:
                raise LookupError(f"Error: Could not find message record for id {m_id}")
            
            print(message_record.status)

            if message_record.status == DeliveryStatus.FAILED or (datetime.now() - message.processing_date) > message.ttl:
                self.nack(m_id)
            elif message_record.status == DeliveryStatus.COMPLETED:
                self.ack(m_id)
        
        # reschedule timer again
        self._ttl_thread = Timer(6, self._ttl_checker)
        self._ttl_thread.daemon = True
        self._ttl_thread.start()
        return
    
    def _retry_message(self, message: Message) -> None:
        ''' Retries sending a message that has failed (i.e. `nack`) by requeueing the message.
            If max retries exceeded, message is sent to dead letter queue, and delivery status is updated to
            "FAILED". '''
        if message.retry_count >= message.max_retries:
            self.queue.enqueue_dlq(message)
            self.rm.request_message_record_update(message_id=message.id, status=DeliveryStatus.FAILED)
            return
        
        self.add_message(message)
        self.fan_out_messages(n=1)
        return
        