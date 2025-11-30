package mq

import "github.com/capillariesio/capillaries-mq-redelivery/pkg/model"

type MqProducer interface {
	Open() error
	Close() error
	Send(msg *model.Message) error
}
