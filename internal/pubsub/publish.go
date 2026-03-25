package pubsub

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"

	"github.com/BellOriba/Peril/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func PublishJSON[T any](ch *amqp.Channel, exchange, key string, val T) error {
	dat, err := json.Marshal(val)
	if err != nil {
		return err
	}

	return ch.PublishWithContext(context.Background(), exchange, key, false, false, amqp.Publishing{
		ContentType: "application/json",
		Body: dat,
	})
}

func PublishGob[T any](ch *amqp.Channel, exchange, key string, val T) error {
	var dat bytes.Buffer
	encoder := gob.NewEncoder(&dat)

	err := encoder.Encode(&val)
	if err != nil {
		return err
	}

	return ch.PublishWithContext(context.Background(), exchange, key, false, false, amqp.Publishing{
		ContentType: "application/gob",
		Body: dat.Bytes(),
	})
}

func PublishGameLogs(conn *amqp.Connection, username string, msg routing.GameLog) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()

	routingKey := routing.GameLogSlug+"."+username
	return PublishGob(ch, routing.ExchangePerilTopic, routingKey, msg)
}

