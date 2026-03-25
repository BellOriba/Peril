package main

import (
	"fmt"

	"github.com/BellOriba/Peril/internal/gamelogic"
	"github.com/BellOriba/Peril/internal/pubsub"
	"github.com/BellOriba/Peril/internal/routing"
)

func handlerPause(gs *gamelogic.GameState) func(routing.PlayingState) pubsub.AcknowledgeType {
	return func(ps routing.PlayingState) pubsub.AcknowledgeType {
		defer fmt.Print("> ")
		gs.HandlePause(ps)
		return pubsub.AcknowledgeAck
	}
}

