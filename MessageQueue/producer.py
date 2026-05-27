
from abc import ABC, abstractmethod
from mqueue import MQueue
from uuid import uuid4
from threading import Timer
from datetime import datetime, timedelta
from random import randint, randbytes

class Producer(ABC):
    ''' An abstract Producer class for a message queue. '''

    def __init__(self, m_queue: MQueue):
        self.id: str = str(uuid4())
        self.mqueue: MQueue = m_queue
    
    @abstractmethod
    def create_message(self, **kwargs) -> bool:
        ''' Attempts to create a new message for a message queue. Returns False if message could not be created. '''
        pass

class SimpleProducer(Producer):
    ''' A simple producer for our simple systems. Creates a new message every `time` seconds. Defaults to 10. '''

    def __init__(self, m_queue: MQueue, time: int = 10):
        super().__init__(m_queue)
        self._interval = time
        self.produce_thread = Timer(time, self.create_message)
        self.produce_thread.start()
    
    def create_message(self):
        scheduled_at = datetime.now() + timedelta(seconds=randint(1, 59))
        data = randbytes(randint(1, 100))
        result = self.mqueue.create_message(scheduled_at, data)

        # fix 2: reschedule
        self.produce_thread = Timer(self._interval, self.create_message)
        self.produce_thread.start()
        return result
            

