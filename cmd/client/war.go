package main

import (
	"fmt"
	"log"
	"time"

	"github.com/BellOriba/Peril/internal/gamelogic"
	"github.com/BellOriba/Peril/internal/pubsub"
	"github.com/BellOriba/Peril/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func handleWar(gs *gamelogic.GameState, conn *amqp.Connection) func(gamelogic.RecognitionOfWar) pubsub.AcknowledgeType {
	return func(rw gamelogic.RecognitionOfWar) pubsub.AcknowledgeType {
		defer fmt.Print("> ")
		out, winner, loser := gs.HandleWar(rw)

		var message string

		switch out {
		case gamelogic.WarOutcomeNotInvolved:
			return pubsub.AcknowledgeNackRequeue
		case gamelogic.WarOutcomeNoUnits:
			return pubsub.AcknowledgeNackDiscard
		case gamelogic.WarOutcomeOpponentWon:
			message = fmt.Sprintf("%s won a war against %s", winner, loser)
		case gamelogic.WarOutcomeYouWon:
			message = fmt.Sprintf("%s won a war against %s", winner, loser)
		case gamelogic.WarOutcomeDraw:
			message = fmt.Sprintf("A war between %s and %s resulted in a draw", winner, loser)
		default:
			log.Print("invalid outcome")
			return pubsub.AcknowledgeNackDiscard
		}

		err := pubsub.PublishGameLogs(conn, gs.Player.Username, routing.GameLog{
			CurrentTime: time.Now(),
			Message: message,
			Username: gs.Player.Username,
		})
		if err != nil {
			return pubsub.AcknowledgeNackRequeue
		}

		return pubsub.AcknowledgeAck
	}
}
