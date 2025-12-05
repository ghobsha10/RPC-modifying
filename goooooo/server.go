package main

import (
	"fmt"
	"log"
	"net"
	"net/rpc"
	"sync"
)

// Client represents a connected chat client
type Client struct {
	ID      string
	Updates chan string
}

// ChatServer manages all connected clients and broadcasts
type ChatServer struct {
	clients map[string]*Client
	mu      sync.Mutex
}

// MessageArgs contains the sender's ID and message text
type MessageArgs struct {
	ID   string
	Text string
}

// JoinArgs contains the joining client's ID
type JoinArgs struct {
	ID string
}

// JoinReply returns the update channel for the client
type JoinReply struct {
	Success bool
}

// UpdateArgs is used to poll for new messages
type UpdateArgs struct {
	ID string
}

// UpdateReply contains new messages for the client
type UpdateReply struct {
	Message string
	HasData bool
}

// Join registers a new client
func (s *ChatServer) Join(args *JoinArgs, reply *JoinReply) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Create new client
	client := &Client{
		ID:      args.ID,
		Updates: make(chan string, 100), // Buffered channel
	}
	s.clients[args.ID] = client

	// Notify all other clients
	joinMsg := fmt.Sprintf("User [%s] joined", args.ID)
	for id, c := range s.clients {
		if id != args.ID {
			select {
			case c.Updates <- joinMsg:
			default:
				log.Printf("Failed to send join notification to %s", id)
			}
		}
	}

	reply.Success = true
	log.Printf("Client %s joined. Total clients: %d", args.ID, len(s.clients))
	return nil
}

// SendMessage broadcasts a message to all clients except sender
func (s *ChatServer) SendMessage(args *MessageArgs, reply *string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	message := fmt.Sprintf("%s: %s", args.ID, args.Text)
	
	// Broadcast to all clients except sender (no self-echo)
	for id, client := range s.clients {
		if id != args.ID {
			select {
			case client.Updates <- message:
			default:
				log.Printf("Failed to send message to %s (channel full)", id)
			}
		}
	}

	*reply = "Broadcast complete"
	return nil
}

// GetUpdate returns the next available update for a client (non-blocking)
func (s *ChatServer) GetUpdate(args *UpdateArgs, reply *UpdateReply) error {
	s.mu.Lock()
	client, exists := s.clients[args.ID]
	s.mu.Unlock()

	if !exists {
		reply.HasData = false
		return fmt.Errorf("client %s not found", args.ID)
	}

	// Non-blocking receive
	select {
	case msg := <-client.Updates:
		reply.Message = msg
		reply.HasData = true
	default:
		reply.HasData = false
	}

	return nil
}

// Leave removes a client from the server
func (s *ChatServer) Leave(args *JoinArgs, reply *string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if client, exists := s.clients[args.ID]; exists {
		close(client.Updates)
		delete(s.clients, args.ID)

		// Notify others
		leaveMsg := fmt.Sprintf("User [%s] left", args.ID)
		for _, c := range s.clients {
			select {
			case c.Updates <- leaveMsg:
			default:
			}
		}

		log.Printf("Client %s left. Total clients: %d", args.ID, len(s.clients))
	}

	*reply = "Left successfully"
	return nil
}

func main() {
	server := &ChatServer{
		clients: make(map[string]*Client),
	}

	err := rpc.Register(server)
	if err != nil {
		log.Fatal("Error registering server:", err)
	}

	listener, err := net.Listen("tcp", ":1234")
	if err != nil {
		log.Fatal("Error starting server:", err)
	}
	defer listener.Close()

	fmt.Println("Real-time chat server running on port 1234...")

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Println("Connection error:", err)
			continue
		}
		go rpc.ServeConn(conn)
	}
}
