package mq

import "github.com/capillariesio/capillaries-mq-redelivery/pkg/model"

type AcknowledgerCmd int

const (
	AcknowledgerCmdAck AcknowledgerCmd = iota
	AcknowledgerCmdRetry
)

type AknowledgerToken struct {
	MsgId string
	Cmd   AcknowledgerCmd
}

type MqAsyncConsumer interface {
	Start(listenerChannel chan *model.Message, acknowledgerChannel chan AknowledgerToken) error
	Shutdown(listenerChannel chan *model.Message, acknowledgerChannel chan AknowledgerToken, threadPoolSemaphore chan int)
	DecrementActiveProcessors()
}
