package main

import (
	"fmt"
	"log"
	"net"
	"net/rpc"
	"os"
	"sync"
	"time"
)

// Metadata service acts like Zookeeper - tracks cluster state
type MetadataService struct {
	primaryID   int
	primaryPort int
	subscribers map[string]time.Time // track client subscriptions
	mu          sync.RWMutex
	lastUpdate  time.Time
}

// RPC argument and reply types
type RegisterPrimaryArgs struct {
	NodeID   int
	NodePort int
}

type RegisterPrimaryReply struct {
	Success bool
}

type GetPrimaryArgs struct {
	ClientID string // unique client identifier
}

type GetPrimaryReply struct {
	PrimaryID   int
	PrimaryPort int
	LastUpdate  time.Time
}

type SubscribeArgs struct {
	ClientID string
}

type SubscribeReply struct {
	Success     bool
	PrimaryID   int
	PrimaryPort int
}

// RegisterPrimary - called by nodes after election to register as new primary
func (m *MetadataService) RegisterPrimary(args *RegisterPrimaryArgs, reply *RegisterPrimaryReply) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	oldPrimary := m.primaryID
	m.primaryID = args.NodeID
	m.primaryPort = args.NodePort
	m.lastUpdate = time.Now()

	log.Printf("Metadata: Primary registered - Node %d (port %d) [was Node %d]",
		args.NodeID, args.NodePort, oldPrimary)

	reply.Success = true
	return nil
}

// GetPrimary - returns current primary info
func (m *MetadataService) GetPrimary(args *GetPrimaryArgs, reply *GetPrimaryReply) error {
	m.mu.RLock()
	defer m.mu.RUnlock()

	// Update subscriber timestamp
	if args.ClientID != "" {
		m.subscribers[args.ClientID] = time.Now()
	}

	reply.PrimaryID = m.primaryID
	reply.PrimaryPort = m.primaryPort
	reply.LastUpdate = m.lastUpdate

	log.Printf("Metadata: Primary info requested by %s - Node %d (port %d)",
		args.ClientID, m.primaryID, m.primaryPort)

	return nil
}

// Subscribe - clients register to get primary updates
func (m *MetadataService) Subscribe(args *SubscribeArgs, reply *SubscribeReply) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.subscribers[args.ClientID] = time.Now()

	reply.Success = true
	reply.PrimaryID = m.primaryID
	reply.PrimaryPort = m.primaryPort

	log.Printf("Metadata: Client %s subscribed to primary updates", args.ClientID)

	return nil
}

func main() {
	fmt.Println("FastDB Metadata Service (Zookeeper-like)")
	fmt.Println("========================================")

	// Setup logging
	logFile, err := os.OpenFile("metadata.log", os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
	if err != nil {
		log.Fatal("Failed to open log file:", err)
	}
	defer logFile.Close()
	log.SetOutput(logFile)

	service := &MetadataService{
		primaryID:   1,    // default to node 1
		primaryPort: 8001, // default port
		subscribers: make(map[string]time.Time),
		lastUpdate:  time.Now(),
	}

	err = rpc.Register(service)
	if err != nil {
		log.Fatal("Failed to register RPC service:", err)
	}

	listener, err := net.Listen("tcp", ":9000")
	if err != nil {
		log.Fatal("Failed to listen on port 9000:", err)
	}
	defer listener.Close()

	fmt.Printf("Metadata service listening on port 9000\n")
	log.Printf("Metadata service started on port 9000")

	// Cleanup routine for stale subscribers
	go func() {
		for {
			time.Sleep(30 * time.Second)
			service.mu.Lock()
			now := time.Now()
			for clientID, lastSeen := range service.subscribers {
				if now.Sub(lastSeen) > 60*time.Second {
					delete(service.subscribers, clientID)
					log.Printf("Metadata: Removed stale subscriber %s", clientID)
				}
			}
			service.mu.Unlock()
		}
	}()

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("Error accepting connection: %v", err)
			continue
		}

		log.Printf("Metadata: Accepted connection from %s", conn.RemoteAddr())
		go rpc.ServeConn(conn)
	}
}
