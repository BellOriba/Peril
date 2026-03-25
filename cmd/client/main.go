package main

import (
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/BellOriba/Peril/internal/gamelogic"
	"github.com/BellOriba/Peril/internal/pubsub"
	"github.com/BellOriba/Peril/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	const rabbitConnString = "amqp://guest:guest@localhost:5672/"

	fmt.Println("Starting Peril client...")

	conn, err := amqp.Dial(rabbitConnString)
	if err != nil {
		log.Fatalf("Error connecting to RabbitMQ: %v", err)
	}
	defer conn.Close()

	username, err := gamelogic.ClientWelcome()
	if err != nil {
		log.Fatalf("Error getting username: %v", err)
	}

	gs := gamelogic.NewGameState(username)

	err = pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilDirect, 
		routing.PauseKey+"."+username,
		routing.PauseKey,
		pubsub.SimpleQueueTransient,
		handlerPause(gs),
	)
	if err != nil {
		log.Fatalf("unable to subscribe: %v", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("unable to open channel: %v", err)
	}

	err = pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilTopic,
		routing.ArmyMovesPrefix+"."+username,
		routing.ArmyMovesPrefix+".*",
		pubsub.SimpleQueueTransient,
		handleMove(gs, ch),
	)
	if err != nil {
		log.Fatalf("unable to subscribe: %v", err)
	}

	err = pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilTopic,
		routing.WarRecognitionsPrefix,
		routing.WarRecognitionsPrefix+".*",
		pubsub.SimpleQueueDurable,
		handleWar(gs, conn),
	)
	if err != nil {
		log.Fatalf("unable to subscribe: %v", err)
	}

	for {
		words := gamelogic.GetInput()
		if len(words) == 0 {
			continue
		}

		switch words[0] {
		case "spawn":
			err = gs.CommandSpawn(words)
			if err != nil {
				log.Printf("could not use spawn: %v", err)
				continue
			}
		case "move":
			move, err := gs.CommandMove(words)
			if err != nil {
				log.Printf("could not use move: %v", err)
				continue
			}

			pubCh, err := conn.Channel()
			if err != nil {
				log.Printf("could not open channel for publishing: %v", err)
				continue
			}

			err = pubsub.PublishJSON(
				pubCh,
				routing.ExchangePerilTopic,
				routing.ArmyMovesPrefix+"."+username,
				move,
			)
			if err != nil {
				log.Printf("could not publish move: %v", err)
				pubCh.Close()
				continue
			}

			pubCh.Close()
			fmt.Println("You have moved your pieces!")
		case "status":
			gs.CommandStatus()
		case "help":
			gamelogic.PrintClientHelp()
		case "spam":
			if len(words) < 2 {
				log.Println("the spam command requires a second word")
				continue
			}
			two_word := words[1]
			input, err := strconv.Atoi(two_word)
			if err != nil {
				log.Printf("error reading number: %s", err)
				continue
			}
			pubCh, err := conn.Channel()
			if err != nil {
				log.Printf("error opening a channel: %v", err)
				continue
			}

			for range input {
				spam := gamelogic.GetMaliciousLog()
				err = pubsub.PublishGob(
					pubCh,
					routing.ExchangePerilTopic, 
					routing.GameLogSlug+"."+username,
					routing.GameLog{
						CurrentTime: time.Now(),
						Message: spam,
						Username: username,
					},
				)
				if err != nil {
					log.Printf("error publishing game logs: %v", err)
					continue
				}
			}
		case "quit":
			gamelogic.PrintQuit()
			return
		default:
			fmt.Println("command not allowed.")
		}
	}
}
