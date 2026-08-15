package main

import (
	"fmt"
	"sync"
)

// Client represents a single connected chat user.
//
// Each Client owns an Inbox channel that only the server writes to and
// only this client's own goroutine reads from. That is the "mailbox"
// pattern: instead of clients reaching into shared state, the server
// pushes messages to each client individually over a channel.
type Client struct {
	Name  string
	Inbox chan string   // messages destined for this client
	quit  chan struct{} // closed by the server to tell this client to stop
}

// newClient builds a Client with a buffered inbox so a slow reader
// doesn't immediately block the server when a message is delivered.
func newClient(name string) *Client {
	return &Client{
		Name:  name,
		Inbox: make(chan string, 32),
		quit:  make(chan struct{}),
	}
}

// Listen runs in its own goroutine for the lifetime of the client.
// It blocks on select, waiting for either an incoming message to print
// or a shutdown signal on quit. This is the "listens for incoming
// messages independently" requirement: every connected user has this
// goroutine running concurrently with everyone else's.
func (c *Client) Listen(wg *sync.WaitGroup) {
	defer wg.Done()
	for {
		select {
		case msg, ok := <-c.Inbox:
			if !ok {
				return
			}
			// \n before and a fresh "> " after so the message doesn't
			// mangle whatever prompt the user was looking at.
			fmt.Printf("\n%s\n> ", msg)
		case <-c.quit:
			return
		}
	}
}
