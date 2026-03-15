package main

import (
	"fmt"
	"log"
	"net"
	"net/rpc"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/marcelloh/fastdb"
)

// RPC argument and reply types
type SetArgs struct {
	Bucket string
	Key    string
	Value  []byte
}

type GetArgs struct {
	Bucket string
	Key    string
}

type GetReply struct {
	Value []byte
	Found bool
}

type DelArgs struct {
	Bucket string
	Key    string
}

type DelReply struct {
	Deleted bool
}

type InfoReply struct {
	Info string
}

type PrimaryInfoReply struct {
	PrimaryID   int
	PrimaryPort int
	IsPrimary   bool
}

// ReplicationArgs for replicating operations to backup nodes
type ReplicationArgs struct {
	Operation string
	Bucket    string
	Key       string
	Value     []byte
}

// Metadata service RPC types
type RegisterPrimaryArgs struct {
	NodeID   int
	NodePort int
}

type RegisterPrimaryReply struct {
	Success bool
}

// Election RPC types
type ElectionMessage struct {
	CandidateID int
	MessageType string // "election", "elected", "coordinator"
}

type ElectionReply struct {
	Success bool
}

// Node represents a cluster node
type Node struct {
	ID        int
	Address   string
	Port      int
	IsPrimary bool
}

// Election timeouts
const (
	ElectionTimeout   = 12 * time.Second // Long enough to detect failure reliably
	HeartbeatInterval = 3 * time.Second  // Stable heartbeat interval
)

// DBService wraps the fastdb.DB for RPC
type DBService struct {
	db            *fastdb.DB
	nodeID        int
	port          int
	isPrimary     bool
	backups       []Node
	allNodes      []Node
	currentLeader int
	inElection    bool
	lastHeartbeat time.Time
	electionTimer *time.Timer
	mu            sync.RWMutex
}

// RPC methods with proper signatures
func (s *DBService) Set(args *SetArgs, reply *bool) error {
	log.Printf("Node %d: Set called - Bucket: %s, Key: %s", s.nodeID, args.Bucket, args.Key)

	s.mu.RLock()
	isPrimary := s.isPrimary
	s.mu.RUnlock()

	// Only primary can handle writes
	if !isPrimary {
		log.Printf("Node %d: Rejecting Set - not primary", s.nodeID)
		*reply = false
		return fmt.Errorf("not primary")
	}

	// If this is primary, replicate to backups first
	s.replicateToBackups("set", args.Bucket, args.Key, args.Value)

	err := s.db.Set(args.Bucket, args.Key, args.Value)
	*reply = (err == nil)
	return err
}

func (s *DBService) Get(args *GetArgs, reply *GetReply) error {
	log.Printf("Node %d: Get called - Bucket: %s, Key: %s", s.nodeID, args.Bucket, args.Key)
	value, found := s.db.Get(args.Bucket, args.Key)
	reply.Value = value
	reply.Found = found
	return nil
}

func (s *DBService) Del(args *DelArgs, reply *DelReply) error {
	log.Printf("Node %d: Del called - Bucket: %s, Key: %s", s.nodeID, args.Bucket, args.Key)

	s.mu.RLock()
	isPrimary := s.isPrimary
	s.mu.RUnlock()

	// Only primary can handle writes
	if !isPrimary {
		log.Printf("Node %d: Rejecting Del - not primary", s.nodeID)
		reply.Deleted = false
		return fmt.Errorf("not primary")
	}

	// If this is primary, replicate to backups first
	s.replicateToBackups("del", args.Bucket, args.Key, nil)

	deleted, err := s.db.Del(args.Bucket, args.Key)
	reply.Deleted = deleted
	return err
}

func (s *DBService) Info(args *struct{}, reply *InfoReply) error {
	nodeType := "Backup"
	if s.isPrimary {
		nodeType = "Primary"
	}
	reply.Info = fmt.Sprintf("Node %d (%s): %s", s.nodeID, nodeType, s.db.Info())
	return nil
}

// WhoIsPrimary returns information about the current primary node
func (s *DBService) WhoIsPrimary(args *struct{}, reply *PrimaryInfoReply) error {
	s.mu.RLock()
	defer s.mu.RUnlock()

	reply.IsPrimary = s.isPrimary
	reply.PrimaryID = s.currentLeader

	// Find primary port from allNodes
	for _, node := range s.allNodes {
		if node.ID == s.currentLeader {
			reply.PrimaryPort = node.Port
			break
		}
	}

	log.Printf("Node %d: WhoIsPrimary called - Primary is node %d on port %d", s.nodeID, reply.PrimaryID, reply.PrimaryPort)
	return nil
}

// Replicate operation handles replication from primary to this backup
func (s *DBService) Replicate(args *ReplicationArgs, reply *bool) error {
	log.Printf("Node %d: Replication - %s %s:%s", s.nodeID, args.Operation, args.Bucket, args.Key)

	var err error
	switch args.Operation {
	case "set":
		err = s.db.Set(args.Bucket, args.Key, args.Value)
	case "del":
		_, err = s.db.Del(args.Bucket, args.Key)
	}

	*reply = (err == nil)
	return err
}

// replicateToBackups sends operation to all backup nodes
func (s *DBService) replicateToBackups(operation string, bucket string, key string, value []byte) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	args := &ReplicationArgs{
		Operation: operation,
		Bucket:    bucket,
		Key:       key,
		Value:     value,
	}

	for _, backup := range s.backups {
		go func(node Node) {
			client, err := rpc.Dial("tcp", fmt.Sprintf("%s:%d", node.Address, node.Port))
			if err != nil {
				log.Printf("Failed to connect to backup node %d: %v", node.ID, err)
				return
			}
			defer client.Close()

			var reply bool
			err = client.Call("DBService.Replicate", args, &reply)
			if err != nil {
				log.Printf("Failed to replicate to node %d: %v", node.ID, err)
			} else {
				log.Printf("Successfully replicated %s to node %d", operation, node.ID)
			}
		}(backup)
	}
}

// Ring Election methods
func (s *DBService) HandleElection(args *ElectionMessage, reply *ElectionReply) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	log.Printf("Node %d: Received %s message from node %d", s.nodeID, args.MessageType, args.CandidateID)

	switch args.MessageType {
	case "election":
		if args.CandidateID > s.nodeID {
			// Forward the message to next node in ring
			log.Printf("Node %d: Forwarding election message from %d", s.nodeID, args.CandidateID)
			go s.forwardElectionMessage(args)
		} else if args.CandidateID < s.nodeID {
			// Start our own election with our higher ID
			log.Printf("Node %d: Starting own election (higher ID than %d)", s.nodeID, args.CandidateID)
			go s.startRingElection()
		} else {
			// Message came back to us - we won!
			log.Printf("Node %d: Won election! Becoming coordinator", s.nodeID)
			s.becomeCoordinator()
		}

	case "coordinator":
		// Accept new coordinator
		s.currentLeader = args.CandidateID
		s.isPrimary = (args.CandidateID == s.nodeID)
		s.inElection = false
		s.lastHeartbeat = time.Now()
		s.resetElectionTimer()

		if s.isPrimary {
			log.Printf("Node %d: I am the new coordinator!", s.nodeID)
			s.updateBackupNodes()
			go s.sendHeartbeats()
		} else {
			log.Printf("Node %d: Acknowledged node %d as coordinator", s.nodeID, args.CandidateID)
			// Forward coordinator message
			go s.forwardCoordinatorMessage(args)
		}
	}

	reply.Success = true
	return nil
}

func (s *DBService) Heartbeat(args *ElectionMessage, reply *ElectionReply) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	log.Printf("Node %d: Received heartbeat from node %d", s.nodeID, args.CandidateID)
	s.lastHeartbeat = time.Now()
	s.resetElectionTimer()

	reply.Success = true
	return nil
}

// Ring Election helper methods
func (s *DBService) startRingElection() {
	s.mu.Lock()
	if s.inElection {
		s.mu.Unlock()
		return
	}
	s.inElection = true
	s.mu.Unlock()

	log.Printf("Node %d: Starting ring election", s.nodeID)

	// Send election message to next node in ring
	electionMsg := &ElectionMessage{
		CandidateID: s.nodeID,
		MessageType: "election",
	}

	go s.forwardElectionMessage(electionMsg)
}

func (s *DBService) forwardElectionMessage(msg *ElectionMessage) {
	nextNode := s.getNextNode()
	if nextNode == nil {
		log.Printf("Node %d: No next node found for election", s.nodeID)
		return
	}

	client, err := rpc.Dial("tcp", fmt.Sprintf("%s:%d", nextNode.Address, nextNode.Port))
	if err != nil {
		log.Printf("Node %d: Failed to connect to next node %d: %v", s.nodeID, nextNode.ID, err)
		// Try to find another node or become coordinator if we're the only one
		s.becomeCoordinator()
		return
	}
	defer client.Close()

	reply := &ElectionReply{}
	err = client.Call("DBService.HandleElection", msg, reply)
	if err != nil {
		log.Printf("Node %d: Failed to send election message to %d: %v", s.nodeID, nextNode.ID, err)
	}
}

func (s *DBService) forwardCoordinatorMessage(msg *ElectionMessage) {
	nextNode := s.getNextNode()
	if nextNode == nil {
		return
	}

	// Don't forward if next node is the coordinator
	if nextNode.ID == msg.CandidateID {
		return
	}

	client, err := rpc.Dial("tcp", fmt.Sprintf("%s:%d", nextNode.Address, nextNode.Port))
	if err != nil {
		log.Printf("Node %d: Failed to connect to next node %d for coordinator message: %v", s.nodeID, nextNode.ID, err)
		return
	}
	defer client.Close()

	reply := &ElectionReply{}
	client.Call("DBService.HandleElection", msg, reply)
}

func (s *DBService) getNextNode() *Node {
	// Find next node in ring (by ID order)
	var nextNode *Node
	for _, node := range s.allNodes {
		if node.ID > s.nodeID {
			if nextNode == nil || node.ID < nextNode.ID {
				nextNode = &node
			}
		}
	}

	// If no higher ID found, wrap around to lowest ID
	if nextNode == nil {
		for _, node := range s.allNodes {
			if node.ID != s.nodeID {
				if nextNode == nil || node.ID < nextNode.ID {
					nextNode = &node
				}
			}
		}
	}

	return nextNode
}

func (s *DBService) becomeCoordinator() {
	s.isPrimary = true
	s.currentLeader = s.nodeID
	s.inElection = false
	log.Printf("Node %d: Became COORDINATOR", s.nodeID)

	// Register with metadata service
	go s.registerWithMetadata()

	// Update backup nodes list
	s.updateBackupNodes()

	// Send coordinator message around the ring
	coordinatorMsg := &ElectionMessage{
		CandidateID: s.nodeID,
		MessageType: "coordinator",
	}

	go s.forwardCoordinatorMessage(coordinatorMsg)

	// Start sending heartbeats
	go s.sendHeartbeats()
}

func (s *DBService) updateBackupNodes() {
	s.backups = []Node{}
	for _, node := range s.allNodes {
		if node.ID != s.nodeID {
			s.backups = append(s.backups, node)
		}
	}
}

func (s *DBService) registerWithMetadata() {
	client, err := rpc.Dial("tcp", "localhost:9000")
	if err != nil {
		log.Printf("Node %d: Failed to connect to metadata service: %v", s.nodeID, err)
		return
	}
	defer client.Close()

	args := &RegisterPrimaryArgs{
		NodeID:   s.nodeID,
		NodePort: s.port,
	}
	reply := &RegisterPrimaryReply{}

	err = client.Call("MetadataService.RegisterPrimary", args, reply)
	if err != nil {
		log.Printf("Node %d: Failed to register with metadata service: %v", s.nodeID, err)
	} else {
		log.Printf("Node %d: Successfully registered as primary with metadata service", s.nodeID)
	}
}

func (s *DBService) sendHeartbeats() {
	log.Printf("Node %d: Starting heartbeat loop - sending every %v", s.nodeID, HeartbeatInterval)
	for s.isPrimary {
		for _, node := range s.allNodes {
			if node.ID != s.nodeID {
				go func(n Node) {
					client, err := rpc.Dial("tcp", fmt.Sprintf("%s:%d", n.Address, n.Port))
					if err != nil {
						log.Printf("Node %d: Failed to send heartbeat to Node %d: %v", s.nodeID, n.ID, err)
						return
					}
					defer client.Close()

					args := &ElectionMessage{
						CandidateID: s.nodeID,
						MessageType: "heartbeat",
					}
					reply := &ElectionReply{}
					err = client.Call("DBService.Heartbeat", args, reply)
					if err != nil {
						log.Printf("Node %d: Heartbeat call to Node %d failed: %v", s.nodeID, n.ID, err)
					} else {
						log.Printf("Node %d: Heartbeat sent successfully to Node %d", s.nodeID, n.ID)
					}
				}(node)
			}
		}
		time.Sleep(HeartbeatInterval)
	}
	log.Printf("Node %d: Stopped sending heartbeats (no longer primary)", s.nodeID)
}

func (s *DBService) resetElectionTimer() {
	if s.electionTimer != nil {
		s.electionTimer.Stop()
	}

	s.electionTimer = time.AfterFunc(ElectionTimeout, func() {
		s.mu.RLock()
		isPrimary := s.isPrimary
		inElection := s.inElection
		lastHeartbeat := s.lastHeartbeat
		nodeID := s.nodeID
		s.mu.RUnlock()

		timeSinceLastHeartbeat := time.Since(lastHeartbeat)
		log.Printf("Node %d: ELECTION TIMEOUT TRIGGERED - isPrimary=%v, inElection=%v, lastHeartbeat=%v ago",
			nodeID, isPrimary, inElection, timeSinceLastHeartbeat)

		if !isPrimary && !inElection {
			if timeSinceLastHeartbeat > HeartbeatInterval*2 {
				log.Printf("Node %d: *** STARTING RING ELECTION *** - no heartbeat for %v", nodeID, timeSinceLastHeartbeat)
				s.startRingElection()
			} else {
				log.Printf("Node %d: Recent heartbeat detected (%v ago), resetting timer", nodeID, timeSinceLastHeartbeat)
				s.resetElectionTimer()
			}
		} else {
			log.Printf("Node %d: Ignoring election timeout - isPrimary=%v, inElection=%v", nodeID, isPrimary, inElection)
		}
	})

	log.Printf("Node %d: Election timer reset - will trigger in %v", s.nodeID, ElectionTimeout)
}

func main() {
	if len(os.Args) != 4 {
		fmt.Println("Usage: go run server.go <node_id> <port> <is_primary>")
		fmt.Println("Example: go run server.go 1 8001 true")
		os.Exit(1)
	}

	nodeID, err := strconv.Atoi(os.Args[1])
	if err != nil {
		log.Fatal("Invalid node ID:", err)
	}

	port, err := strconv.Atoi(os.Args[2])
	if err != nil {
		log.Fatal("Invalid port:", err)
	}

	isPrimary, err := strconv.ParseBool(os.Args[3])
	if err != nil {
		log.Fatal("Invalid primary flag:", err)
	}

	// Setup logging to file
	logFile, err := os.OpenFile(fmt.Sprintf("node%d.log", nodeID), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0666)
	if err != nil {
		log.Fatal("Failed to open log file:", err)
	}
	defer logFile.Close()
	log.SetOutput(logFile)

	// Open database - use file for primary, memory for backups for simplicity
	var dbPath string
	if isPrimary {
		dbPath = fmt.Sprintf("node%d.db", nodeID)
	} else {
		dbPath = ":memory:"
	}

	db, err := fastdb.Open(dbPath, 1000)
	if err != nil {
		log.Fatal("Failed to open database:", err)
	}
	defer db.Close()

	// Create service with cluster configuration
	service := &DBService{
		db:            db,
		nodeID:        nodeID,
		port:          port,
		isPrimary:     isPrimary,
		backups:       []Node{},
		allNodes:      []Node{},
		currentLeader: -1,
		inElection:    false,
		lastHeartbeat: time.Now(),
	}

	// Configure cluster topology (3 nodes)
	service.allNodes = []Node{
		{ID: 1, Address: "localhost", Port: 8001},
		{ID: 2, Address: "localhost", Port: 8002},
		{ID: 3, Address: "localhost", Port: 8003},
	}

	if isPrimary {
		// Primary knows about backup nodes
		service.currentLeader = nodeID
		service.updateBackupNodes()
		log.Printf("Node %d: Starting as PRIMARY on port %d", nodeID, port)
	} else {
		log.Printf("Node %d: Starting as BACKUP on port %d", nodeID, port)
	}

	err = rpc.Register(service)
	if err != nil {
		log.Fatal("Failed to register RPC service:", err)
	}

	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		log.Fatal("Failed to listen on port:", err)
	}
	defer listener.Close()

	nodeType := "BACKUP"
	if isPrimary {
		nodeType = "PRIMARY"
	}

	fmt.Printf("FastDB Node %d (%s) listening on port %d\n", nodeID, nodeType, port)
	log.Printf("Node %d: Server started successfully on port %d", nodeID, port)

	// Wait for other nodes to start, then begin ring election process
	time.Sleep(10 * time.Second)

	if isPrimary {
		log.Printf("Node %d: Starting as PRIMARY - will send heartbeats", nodeID)
		service.currentLeader = nodeID
		go service.sendHeartbeats()
		// Register with metadata service
		go service.registerWithMetadata()
	} else {
		log.Printf("Node %d: Starting as BACKUP - will monitor for primary failure", nodeID)
		// Initialize lastHeartbeat to current time
		service.lastHeartbeat = time.Now()
		// Start election timer
		service.resetElectionTimer()
		log.Printf("Node %d: Election timer started - will timeout in %v if no heartbeat", nodeID, ElectionTimeout)
	}

	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("Node %d: Error accepting connection: %v", nodeID, err)
			continue
		}

		log.Printf("Node %d: Accepted connection from %s", nodeID, conn.RemoteAddr())
		go rpc.ServeConn(conn)
	}
}
