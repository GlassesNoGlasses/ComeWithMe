
import socketserver
from client import CRequest
from abc import ABC, abstractmethod


class Server(ABC):
    ''' Abstract base class for servers. Defines the interface for handling
        requests. '''
    
    def __init__(self, name: str, capacity: int):
        self.name = name
        self.capacity = capacity
        self.current_load = 0
    
    @abstractmethod
    def handle_request(self, request: CRequest) -> socketserver.BaseRequestHandler:
        ''' Handles a client request to connect. Returns a request handler to manage the connection. '''
        pass
