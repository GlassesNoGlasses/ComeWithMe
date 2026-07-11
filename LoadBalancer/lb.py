
from server import Server
from client import Client, CRequest
from abc import ABC, abstractmethod

class LoadBalancer(ABC):
    ''' Abstract base class for load balancers. Defines the interface for
        distributing requests among multiple servers. '''
    
    @abstractmethod
    def get_next_server(self) -> Server | None:
        ''' Returns the next server to handle a request. Returns None if no servers are available. '''
        pass

    @abstractmethod
    def add_server(self, server: Server):
        ''' Adds a new server to the load balancer. '''
        pass

    @abstractmethod
    def remove_server(self, server: Server):
        ''' Removes a server from the load balancer. '''
        pass

    @abstractmethod
    def connect(self, client: Client, request: CRequest):
        ''' Connects a client to a server to handle the request. '''
        pass

