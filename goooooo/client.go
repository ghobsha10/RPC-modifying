package main

import (
	"bufio"
	"fmt"
	"log"
	"net/rpc"
	"os"
	"strings"
	"time"
)

// Structs matching server
type MessageArgs struct {
	ID   string
	Text string
}

type JoinArgs struct {
	ID string
}

type JoinReply struct {
	Success bool
}

type UpdateArgs struct {
	ID string
}

type UpdateReply struct {
	Message string
	HasData bool
}

func main() {
	client, err := rpc.Dial("tcp", "localhost:1234")
	if err != nil {
		log.Fatal("Connection error:", err)
	}
	defer client.Close()

	// Get user ID
	reader := bufio.NewReader(os.Stdin)
	fmt.Print("Enter your name: ")
	nameInput, _ := reader.ReadString('\n')
	userID := strings.TrimSpace(nameInput)
	if userID == "" {
		userID = fmt.Sprintf("user-%d", time.Now().Unix()%1000)
	}

	// Join the chat
	var joinReply JoinReply
	err = client.Call("ChatServer.Join", &JoinArgs{ID: userID}, &joinReply)
	if err != nil {
		log.Fatal("Failed to join:", err)
	}

	fmt.Printf("\n=== Connected as [%s] ===\n", userID)
	fmt.Println("Type your message and press Enter. Type 'exit' to quit.\n")

	// Channel to signal when to exit
	done := make(chan bool)

	// Goroutine 1: Receive messages from server (real-time updates)
	go func() {
		for {
			select {
			case <-done:
				return
			default:
				var update UpdateReply
				err := client.Call("ChatServer.GetUpdate", &UpdateArgs{ID: userID}, &update)
				if err != nil {
					log.Println("Error getting update:", err)
					time.Sleep(100 * time.Millisecond)
					continue
				}

				if update.HasData {
					// Clear current line and print the message
					fmt.Printf("\r\033[K%s\n", update.Message)
					fmt.Print("You: ")
				}

				// Small delay to avoid hammering the server
				time.Sleep(50 * time.Millisecond)
			}
		}
	}()

	// Goroutine 2: Send messages from user input
	go func() {
		for {
			fmt.Print("You: ")
			text, _ := reader.ReadString('\n')
			text = strings.TrimSpace(text)

			if text == "exit" {
				// Notify server we're leaving
				var reply string
				client.Call("ChatServer.Leave", &JoinArgs{ID: userID}, &reply)
				fmt.Println("\nGoodbye!")
				done <- true
				return
			}

			if text == "" {
				continue
			}

			var reply string
			err = client.Call("ChatServer.SendMessage", &MessageArgs{ID: userID, Text: text}, &reply)
			if err != nil {
				log.Println("Error sending message:", err)
			}
		}
	}()

	// Wait for exit signal
	<-done
}
