package main

import (
	"fmt"
	"log"

	"github.com/BellOriba/Peril/internal/gamelogic"
	"github.com/BellOriba/Peril/internal/pubsub"
	"github.com/BellOriba/Peril/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func handleMove(gs *gamelogic.GameState, ch *amqp.Channel) func(gamelogic.ArmyMove) pubsub.AcknowledgeType {
	return func(move gamelogic.ArmyMove) pubsub.AcknowledgeType {
		defer fmt.Print("> ")
		out := gs.HandleMove(move)
		switch out {
		case gamelogic.MoveOutComeSafe:
			return pubsub.AcknowledgeAck
		case gamelogic.MoveOutcomeMakeWar:
			err := pubsub.PublishJSON(
				ch,
				routing.ExchangePerilTopic,
				routing.WarRecognitionsPrefix+"."+gs.Player.Username,
				gamelogic.RecognitionOfWar{
					Attacker: move.Player,
					Defender: gs.GetPlayerSnap(),
				},
			)
			if err != nil {
				log.Printf("error publishing make war move: %v", err)
				return pubsub.AcknowledgeNackRequeue
			}

			return pubsub.AcknowledgeAck
		case gamelogic.MoveOutcomeSamePlayer:
			return pubsub.AcknowledgeNackDiscard
		default:
			return pubsub.AcknowledgeNackDiscard
		}
		
	}
}
