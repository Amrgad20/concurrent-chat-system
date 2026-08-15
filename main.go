package main

import (
	"bufio"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"syscall"
)

func main() {
	server := NewServer()
	go server.Run()

	// shutdownOnce makes sure we only ever run the shutdown sequence once,
	// whether it's triggered by menu option 6 or by Ctrl+C.
	var shutdownOnce sync.Once
	doShutdown := func() {
		shutdownOnce.Do(func() {
			fmt.Println("\nDisconnecting all users and shutting down...")
			for _, u := range server.ListUsers() {
				_ = server.Leave(u)
			}
			server.Shutdown()
		})
	}

	// Handle Ctrl+C / SIGTERM: shut down cleanly instead of just dying.
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		doShutdown()
		os.Exit(0)
	}()

	reader := bufio.NewReader(os.Stdin)
	var activeUser string

	printMenu()
	for {
		fmt.Print("\n> ")
		line, err := reader.ReadString('\n')
		if err != nil {
			// e.g. stdin closed (EOF) - shut down instead of spinning.
			doShutdown()
			return
		}
		choice := strings.TrimSpace(line)

		switch choice {
		case "1": // Create a new user
			fmt.Print("Enter new username: ")
			name := readLine(reader)
			if name == "" {
				fmt.Println("Username cannot be empty.")
				continue
			}
			if _, err := server.Join(name); err != nil {
				fmt.Println("Error:", err)
				continue
			}
			fmt.Printf("User %q created and connected.\n", name)
			if activeUser == "" {
				activeUser = name
				fmt.Printf("Acting as %q.\n", activeUser)
			}

		case "2": // List connected users
			users := server.ListUsers()
			sort.Strings(users)
			if len(users) == 0 {
				fmt.Println("No connected users.")
				continue
			}
			fmt.Println("Connected users:")
			for _, u := range users {
				marker := ""
				if u == activeUser {
					marker = "  (active)"
				}
				fmt.Printf("  - %s%s\n", u, marker)
			}

		case "3": // Select which user to act as
			users := server.ListUsers()
			if len(users) == 0 {
				fmt.Println("No connected users to select.")
				continue
			}
			fmt.Print("Enter username to act as: ")
			name := readLine(reader)
			found := false
			for _, u := range users {
				if u == name {
					found = true
					break
				}
			}
			if !found {
				fmt.Println("No such connected user.")
				continue
			}
			activeUser = name
			fmt.Printf("Now acting as %q.\n", activeUser)

		case "4": // Send a message as the selected user
			if activeUser == "" {
				fmt.Println("Select a user first (option 3).")
				continue
			}
			fmt.Print("Message: ")
			text := readLine(reader)
			if text == "" {
				continue
			}
			server.SendMessage(activeUser, text)

		case "5": // Remove a user
			fmt.Print("Enter username to remove: ")
			name := readLine(reader)
			if name == "" {
				continue
			}
			if err := server.Leave(name); err != nil {
				fmt.Println("Error:", err)
				continue
			}
			fmt.Printf("User %q removed.\n", name)
			if name == activeUser {
				activeUser = ""
			}

		case "6": // Exit
			doShutdown()
			fmt.Println("Goodbye.")
			return

		default:
			printMenu()
		}
	}
}

func readLine(r *bufio.Reader) string {
	line, _ := r.ReadString('\n')
	return strings.TrimSpace(line)
}

func printMenu() {
	fmt.Println(`
===== Concurrent Chat System =====
1. Create a new user
2. List connected users
3. Select which user to act as
4. Send a message as the selected user
5. Remove a user
6. Exit
===================================`)
}
