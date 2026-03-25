package main

import (
	"fmt"
	"log"

	"github.com/BellOriba/Peril/internal/gamelogic"
	"github.com/BellOriba/Peril/internal/pubsub"
	"github.com/BellOriba/Peril/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	const rabbitConnString = "amqp://guest:guest@localhost:5672/"

	conn, err := amqp.Dial(rabbitConnString)
	if err != nil {
		log.Fatalf("Error connecting to RabbitMQ: %v", err)
	}
	defer conn.Close()
	fmt.Println("Connection to RabbitMQ Server successful")

	publishCh, err := conn.Channel()
	if err != nil {
		log.Fatalf("could not create pause channel: %v", err)
	}

	err = pubsub.SubscribeGob(
		conn,
		routing.ExchangePerilTopic,
		routing.GameLogSlug,
		routing.GameLogSlug+".*",
		pubsub.SimpleQueueDurable,
		func(gl routing.GameLog) pubsub.AcknowledgeType {
			defer fmt.Print("> ")
			err := gamelogic.WriteLog(gl)
			if err != nil {
				log.Printf("error writing log: %v", err)
				return pubsub.AcknowledgeNackRequeue
			}
			return pubsub.AcknowledgeAck
		},
	)

	gamelogic.PrintServerHelp()

	for {
		inputS := gamelogic.GetInput()
		if len(inputS) == 0 {
			continue
		}

		switch inputS[0] {
		case "pause":
			log.Print("Sending pause message...\n")

			err = pubsub.PublishJSON(
				publishCh,
				routing.ExchangePerilDirect,
				routing.PauseKey,
				routing.PlayingState{
					IsPaused: true,
				},
			)
			if err != nil {
				log.Printf("could not send pause message: %v", err)
				continue
			}
		case "resume":
			log.Print("Sending resume message...\n")

			err = pubsub.PublishJSON(
				publishCh,
				routing.ExchangePerilDirect,
				routing.PauseKey,
				routing.PlayingState{
					IsPaused: false,
				},
			)
			if err != nil {
				log.Printf("could not send resume message: %v", err)
				continue
			}
		case "quit":
			log.Print("Exiting...\n")
			return
		default:
			log.Print("command not recognized.\n")
		}
	}
}
