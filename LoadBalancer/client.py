
import socket
from abc import ABC, abstractmethod

class CRequest:
    ''' Class representing a client request. Contains any necessary information
        about the request, such as the request type, payload, etc. '''
    
    def __init__(self, request_type: str, payload: dict):
        self.request_type = request_type
        self.payload = payload

class Client(ABC):
    ''' Abstract base class for clients. Defines the interface for sending
        requests to a load balancer. '''
    
    @abstractmethod
    def send_request(self, request: CRequest) -> socket.socket:
        ''' Sends a request to the load balancer and returns the response. '''
        pass
