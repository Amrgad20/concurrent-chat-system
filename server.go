package main

import (
	"fmt"
	"sync"
)

// --- Request/response types sent to the server's event loop. ---
//
// The UI (main.go) never touches server state directly. It only ever
// sends a request struct down a channel and waits for a response on a
// reply channel embedded in that struct. This is what the assignment
// means by "use goroutines and channels for all communication between
// clients and the server": the server loop is the single owner of the
// client map, and everyone else talks to it via channels.

type joinRequest struct {
	name string
	resp chan joinResponse
}

type joinResponse struct {
	client *Client
	err    error
}

type leaveRequest struct {
	name string
	resp chan error
}

type messageRequest struct {
	from string
	text string
}

type listRequest struct {
	resp chan []string
}

// Server holds all shared chat state and processes every event
// (join, leave, message, list) from a single goroutine via select,
// so there is never a data race on the client map from that loop.
// sync.Mutex additionally guards the map because broadcastExcept and
// snapshotUsers read/write it too, and because it's good practice to
// protect shared state directly rather than relying only on "only one
// goroutine touches this" conventions.
type Server struct {
	mu      sync.Mutex
	clients map[string]*Client

	joinCh  chan joinRequest
	leaveCh chan leaveRequest
	msgCh   chan messageRequest
	listCh  chan listRequest
	doneCh  chan struct{}

	wg *sync.WaitGroup // tracks every client Listen goroutine, for clean shutdown
}

func NewServer() *Server {
	return &Server{
		clients: make(map[string]*Client),
		joinCh:  make(chan joinRequest),
		leaveCh: make(chan leaveRequest),
		msgCh:   make(chan messageRequest),
		listCh:  make(chan listRequest),
		doneCh:  make(chan struct{}),
		wg:      &sync.WaitGroup{},
	}
}

// Run is the server's event loop. It must be started in its own
// goroutine (go server.Run()) before any of the public methods below
// are called, since those methods send on unbuffered channels that
// only this loop receives from.
func (s *Server) Run() {
	for {
		select {
		case req := <-s.joinCh:
			s.handleJoin(req)
		case req := <-s.leaveCh:
			s.handleLeave(req)
		case req := <-s.msgCh:
			s.handleMessage(req)
		case req := <-s.listCh:
			req.resp <- s.snapshotUsers()
		case <-s.doneCh:
			s.shutdown()
			return
		}
	}
}

func (s *Server) handleJoin(req joinRequest) {
	s.mu.Lock()
	if _, exists := s.clients[req.name]; exists {
		s.mu.Unlock()
		req.resp <- joinResponse{nil, fmt.Errorf("username %q is already taken", req.name)}
		return
	}
	c := newClient(req.name)
	s.clients[req.name] = c
	s.mu.Unlock()

	s.wg.Add(1)
	go c.Listen(s.wg)

	req.resp <- joinResponse{c, nil}
	s.broadcastExcept(req.name, fmt.Sprintf("User %s joined the chat.", req.name))
}

func (s *Server) handleLeave(req leaveRequest) {
	s.mu.Lock()
	c, exists := s.clients[req.name]
	if !exists {
		s.mu.Unlock()
		req.resp <- fmt.Errorf("user %q not found", req.name)
		return
	}
	delete(s.clients, req.name)
	s.mu.Unlock()

	close(c.quit)
	req.resp <- nil
	s.broadcastExcept(req.name, fmt.Sprintf("User %s left the chat.", req.name))
}

func (s *Server) handleMessage(req messageRequest) {
	s.broadcastExcept(req.from, fmt.Sprintf("%s: %s", req.from, req.text))
}

// broadcastExcept delivers text to every connected client except the
// named one. Sends use select/default so one full inbox can never
// block the server's main loop (which would freeze the whole chat).
func (s *Server) broadcastExcept(except, text string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for name, c := range s.clients {
		if name == except {
			continue
		}
		select {
		case c.Inbox <- text:
		default:
			// Inbox full: drop rather than block the server loop.
		}
	}
}

func (s *Server) snapshotUsers() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	users := make([]string, 0, len(s.clients))
	for name := range s.clients {
		users = append(users, name)
	}
	return users
}

// shutdown disconnects every remaining client and waits for all
// Listen goroutines to exit before returning, so Run() only returns
// once nothing is left running.
func (s *Server) shutdown() {
	s.mu.Lock()
	for _, c := range s.clients {
		close(c.quit)
	}
	s.clients = make(map[string]*Client)
	s.mu.Unlock()
	s.wg.Wait()
}

// --- Public API used by the UI in main.go. ---

func (s *Server) Join(name string) (*Client, error) {
	resp := make(chan joinResponse)
	s.joinCh <- joinRequest{name: name, resp: resp}
	r := <-resp
	return r.client, r.err
}

func (s *Server) Leave(name string) error {
	resp := make(chan error)
	s.leaveCh <- leaveRequest{name: name, resp: resp}
	return <-resp
}

func (s *Server) SendMessage(from, text string) {
	s.msgCh <- messageRequest{from: from, text: text}
}

func (s *Server) ListUsers() []string {
	resp := make(chan []string)
	s.listCh <- listRequest{resp: resp}
	return <-resp
}

// Shutdown tells Run() to stop. Call it only once, and don't call any
// other Server method after calling this — the event loop will have
// exited and those channel sends would block forever.
func (s *Server) Shutdown() {
	close(s.doneCh)
}
