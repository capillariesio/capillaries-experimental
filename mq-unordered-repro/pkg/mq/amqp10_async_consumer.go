package mq

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	amqp10 "github.com/Azure/go-amqp"
	"github.com/capillariesio/capillaries-mq-redelivery/pkg/model"
)

type RetryMethodType string

const (
	RetryMethodRelease RetryMethodType = "release"
	RetryMethodReject  RetryMethodType = "reject"
	RetryMethodUnknown RetryMethodType = "unknown"
)

func StringToRetryMethod(s string) (RetryMethodType, error) {
	switch s {
	case string(RetryMethodReject):
		return RetryMethodReject, nil
	case string(RetryMethodRelease):
		return RetryMethodRelease, nil
	default:
		return RetryMethodUnknown, fmt.Errorf("unknown ack method '%s'", s)
	}
}

const Amqp10ListenerOpenTimeout time.Duration = 2000
const Amqp10ListenerReceiveTimeout time.Duration = 2000
const Amqp10ListenerAckTimeout time.Duration = 2000
const Amqp10ListenerCloseTimeout time.Duration = 2000
const Amqp10ListenerReconnectTimeout time.Duration = 2000
const Amqp10ListenerTotalTimeout time.Duration = Amqp10ListenerOpenTimeout + Amqp10ListenerReceiveTimeout + Amqp10ListenerAckTimeout + Amqp10ListenerCloseTimeout + Amqp10ListenerReconnectTimeout + 1000

const Amqp10AcknowledgerOpenTimeout time.Duration = 2000
const Amqp10AcknowledgerAckTimeout time.Duration = 2000
const Amqp10AcknowledgerCloseTimeout time.Duration = 2000
const Amqp10AcknowledgerReconnectTimeout time.Duration = 2000
const Amqp10AcknowledgerTotalTimeout time.Duration = Amqp10AcknowledgerOpenTimeout + Amqp10AcknowledgerAckTimeout + Amqp10AcknowledgerCloseTimeout + Amqp10AcknowledgerReconnectTimeout + 1000

const Amqp10FullListenerChannelTimeout time.Duration = 50

// The idea behind this async consumer is to Receive AMQP messages with one go-amqp receiver (we call it listener),
// and Ack/Retry AMQP messages with another go-amqp receiver (we call it acknoledger). This way,
// we do not need to introduce any multi-thread protection for the Open/Close code.
// It uses amqpMessagesInHandlingMutex for protecting the helper map, which is cheap.
// To work properly, and gracefully close async consumer, the caller should do this:
// asyncConsumer.Start(listenerChannel, acknowledgerChannel)
// ... caller reads messages from listenerChannel, passes them to processors that write to acknowledgerChannel
// asyncConsumer.StopListener()
// close(listenerChannel)
// waitForAllProcessorsToCompleteSoTheyDoNotWriteToAcknowledgerChannel
// asyncConsumer.StopAcknowledger()
// close(acknowledgerChannel)
// The size of listenerChannel is 1 because we want zero prefetch
// The size of acknowledgerChannel is between 1 and any reasonale value
type Amqp10AsyncConsumer struct {
	brokerUrl                   string
	address                     string
	ackMethod                   RetryMethodType
	maxProcessors               int
	activeProcessors            atomic.Int32
	listener                    Amqp10Consumer
	acknowledger                Amqp10Consumer
	listenerStopping            bool
	acknowledgerStopping        bool
	amqpMessagesInHandling      map[string]*amqp10.Message
	amqpMessagesInHandlingMutex sync.RWMutex
}

func NewAmqp10Consumer(brokerUrl string, address string, ackMethod RetryMethodType, maxProcessors int) *Amqp10AsyncConsumer {
	return &Amqp10AsyncConsumer{
		brokerUrl:                   brokerUrl,
		address:                     address,
		ackMethod:                   ackMethod,
		maxProcessors:               maxProcessors,
		listener:                    Amqp10Consumer{},
		acknowledger:                Amqp10Consumer{},
		listenerStopping:            false,
		acknowledgerStopping:        false,
		amqpMessagesInHandling:      map[string]*amqp10.Message{},
		amqpMessagesInHandlingMutex: sync.RWMutex{},
	}
}

func (dc *Amqp10AsyncConsumer) listenerReceive(listenerChannel chan *model.Message) {
	issueErr := dc.listener.receiver.IssueCredit(1)
	if issueErr != nil {
		fmt.Printf("cannot issue credit to listener before receive: %s\n", issueErr.Error())
		// We cannot proceed without topping-up the credit, so reconnect
		closeCtx, closeCancel := context.WithTimeout(context.Background(), Amqp10ListenerCloseTimeout*time.Millisecond)
		if err := dc.listener.closeInternal(closeCtx); err != nil {
			fmt.Printf("cannot properly close after failed issueCredit before receive: %s\n", err.Error())
		}
		closeCancel()
	} else {
		recCtx, recCancel := context.WithTimeout(context.Background(), Amqp10ListenerReceiveTimeout*time.Millisecond)
		// Fun fact: go-amqp receiver.Receive() with no credit returns context.DeadlineExceeded, not amqp:link:transfer-limit-exceeded or resource-limit-exceeded.
		amqpMsg, recErr := dc.listener.receiver.Receive(recCtx, nil)
		recCancel()
		if recErr == nil {
			var wfmodelMsg model.Message
			if err := json.Unmarshal(slices.Concat(amqpMsg.Data...), &wfmodelMsg); err != nil {
				fmt.Printf("cannot unmarshal wfmodelMessage, will ack this mq message: %s, %v\n", err.Error(), amqpMsg)
				ackCtx, ackCancel := context.WithTimeout(context.Background(), Amqp10ListenerAckTimeout*time.Millisecond)
				if err = dc.listener.receiver.AcceptMessage(ackCtx, amqpMsg); err != nil {
					fmt.Printf("cannot ack unmarshaled mq message, will abandon it: %s\n", err.Error())
				}
				ackCancel()
			} else {
				dc.amqpMessagesInHandlingMutex.Lock()
				dc.amqpMessagesInHandling[wfmodelMsg.Id] = amqpMsg
				dc.amqpMessagesInHandlingMutex.Unlock()
				// WARNING: make sure the caller does not close listenerChannel before listenerWorker() completes
				wfmodelMsg.Ts = time.Now().UnixMilli()
				listenerChannel <- &wfmodelMsg
				dc.activeProcessors.Add(1)
			}

		} else {
			if recErr != context.DeadlineExceeded {
				connError := &amqp10.ConnError{}
				sessionError := &amqp10.SessionError{}
				linkError := &amqp10.LinkError{}
				if errors.As(recErr, &connError) || errors.As(recErr, &sessionError) || errors.As(recErr, &linkError) {
					// Connectivity error or RabbitMQ complaining about queue not found (linkError)
					fmt.Printf("cannot receive, connectivity error: %s\n", recErr.Error())
				} else {
					fmt.Printf("cannot receive, unknown error: %s\n", recErr.Error())
				}
				closeCtx, closeCancel := context.WithTimeout(context.Background(), Amqp10ListenerCloseTimeout*time.Millisecond)
				if err := dc.listener.closeInternal(closeCtx); err != nil {
					fmt.Printf("cannot properly close after failed receive: %s\n", err.Error())
				}
				closeCancel()
			}
			time.Sleep(Amqp10FullListenerChannelTimeout * time.Millisecond)
		}
	}
}

func (dc *Amqp10AsyncConsumer) listenerWorker(listenerChannel chan *model.Message) {
	for !dc.listenerStopping {
		// Do not claim until at least one procesor is ready, otherwise we risk a msg sitting
		// in the channel without sending heartbits, so by the time a processor start handling it,
		// CapiMQ already may consider it dead
		if int(dc.activeProcessors.Load()) == dc.maxProcessors {
			time.Sleep(Amqp10FullListenerChannelTimeout * time.Millisecond)
			continue
		}
		if !dc.listener.isOpen() {
			openCtx, openCancel := context.WithTimeout(context.Background(), Amqp10ListenerOpenTimeout*time.Millisecond)
			// To achieve zero prefetch (to avoid a scenario when some instances are busy only retrying and other instances are working hard on relevant batches),
			// we set link credit to -1 and perform manual flow via IssueCredit(1)
			openErr := dc.listener.openInternal(openCtx, dc.brokerUrl, dc.address, -1)
			openCancel()
			if openErr != nil {
				fmt.Printf("cannot reconnect to %s, address %s, credit %d: %s\n", dc.brokerUrl, dc.address, -1, openErr.Error())
				time.Sleep(Amqp10ListenerReconnectTimeout * time.Millisecond)
			}
		}

		if dc.listener.isOpen() {
			dc.listenerReceive(listenerChannel)
		}
	}

	// Do not call closeInternal here, Shutdown will cleanup
	// closeInternal() will close the underlying link in dc.listener, which, apparently, is referenced by amqpMessages, so an attempt to ack/retry
	// an amqpMessage with link closed will throw an error

	// Signal that listener is done
	dc.listener.done <- true
}

func (dc *Amqp10AsyncConsumer) acknowledgerAckRetry(token AknowledgerToken) {
	dc.amqpMessagesInHandlingMutex.RLock()
	amqpMsg, ok := dc.amqpMessagesInHandling[token.MsgId]
	dc.amqpMessagesInHandlingMutex.RUnlock()
	if ok {
		ackCtx, ackCancel := context.WithTimeout(context.Background(), Amqp10AcknowledgerAckTimeout*time.Millisecond)
		var ackError error
		switch token.Cmd {
		case AcknowledgerCmdAck:
			dc.amqpMessagesInHandlingMutex.Lock()
			delete(dc.amqpMessagesInHandling, token.MsgId)
			dc.amqpMessagesInHandlingMutex.Unlock()
			if ackError = dc.acknowledger.receiver.AcceptMessage(ackCtx, amqpMsg); ackError != nil {
				fmt.Printf("cannot ack, expect duplicate processing for %s: %s\n", token.MsgId, ackError.Error())
			}
		case AcknowledgerCmdRetry:
			// ActiveMQ Artemis:
			// - Reject makes Artemis put the msg to DLQ without honoring redelivery-delay or discard it (if no DLQ configured) regardless of other settings
			// - Release works
			// For troubleshooting, whatch for Artemis warnings:
			// - AMQ222149: Sending message ... to Dead Letter Address DLQ from ...
			// - AMQ222150: Sending message ... to Dead Letter Address, but there is no Dead Letter Address configured for queue ... so dropping it
			// ActiveMQ classic:
			// - Reject works
			// - Release does not trigger configured redeliveryPlugin (see ./test/docker/activemq/classic/activemq.xml)
			// RabbitMQ 4:
			// - Reject works, see some details About Release/Reject at https://www.rabbitmq.com/docs/amqp
			// - Release does not trigger the dead letter queue process configured in docker-compose.yml
			dc.amqpMessagesInHandlingMutex.Lock()
			delete(dc.amqpMessagesInHandling, token.MsgId)
			dc.amqpMessagesInHandlingMutex.Unlock()
			switch dc.ackMethod {
			case RetryMethodReject:
				if ackError = dc.acknowledger.receiver.RejectMessage(ackCtx, amqpMsg, &amqp10.Error{Condition: amqp10.ErrCondInternalError, Description: "none"}); ackError != nil {
					fmt.Printf("cannot retry(reject), expect some daemon instance to perform DeleteDataAndUniqueIndexesByBatchIdx for %s: %s\n", token.MsgId, ackError.Error())
				}
			case RetryMethodRelease:
				if ackError = dc.acknowledger.receiver.ReleaseMessage(ackCtx, amqpMsg); ackError != nil {
					fmt.Printf("cannot retry(release), expect some daemon instance to perform DeleteDataAndUniqueIndexesByBatchIdx for %s: %s\n", token.MsgId, ackError.Error())
				}
			default:
				fmt.Printf("invalid retry_method configuration: %s\n", dc.ackMethod)
			}
		default:
			fmt.Printf("unexpected acknowledger cmd %d\n", token.Cmd)
		}
		ackCancel()

		if ackError != nil {
			connError := &amqp10.ConnError{}
			sessionError := &amqp10.SessionError{}
			linkError := &amqp10.LinkError{}
			if errors.As(ackError, &connError) || errors.As(ackError, &sessionError) || errors.As(ackError, &linkError) {
				// Biz as usual, do not bother logging here, open() call above will log an error if any
				closeCtx, closeCancel := context.WithTimeout(context.Background(), Amqp10AcknowledgerCloseTimeout*time.Millisecond)
				if err := dc.acknowledger.closeInternal(closeCtx); err != nil {
					fmt.Printf("cannot properly close after failed ack/release: %s\n", err.Error())
				}
				closeCancel()
			} else if ackError != context.DeadlineExceeded {
				fmt.Printf("cannot ack/retry, unknown error, will not reconnect: %s\n", ackError.Error())
			}
		}
	} else {
		fmt.Printf("aknowledger cannot find message: %s\n", token.MsgId)
	}
}

func (dc *Amqp10AsyncConsumer) acknowledgerWorker(acknowledgerChannel chan AknowledgerToken) {
	for !dc.acknowledgerStopping {
		timeoutChannel := make(chan bool, 1)
		go func() {
			time.Sleep(1 * time.Second)
			timeoutChannel <- true
		}()
		select {
		// WARNING: make sure the caller does not close acknowledgerChannel before acknowledgerWorker() completes
		case token := <-acknowledgerChannel:
			if !dc.acknowledger.isOpen() {
				openCtx, openCancel := context.WithTimeout(context.Background(), Amqp10AcknowledgerOpenTimeout*time.Millisecond)
				if err := dc.acknowledger.openInternal(openCtx, dc.brokerUrl, dc.address, -1); err != nil {
					fmt.Printf("cannot reconnect to %s, address %s: %s\n", dc.brokerUrl, dc.address, err.Error())
					time.Sleep(Amqp10AcknowledgerReconnectTimeout * time.Millisecond)
				}
				openCancel()
			}
			if dc.acknowledger.isOpen() {
				dc.acknowledgerAckRetry(token)
			}
		case <-timeoutChannel:
			// Biz as usual, check for acknowledgerStopping and select again if still in the loop
		}

	}

	// Drain aknowledger channel
	for len(acknowledgerChannel) > 0 {
		<-acknowledgerChannel
	}

	// Do not call closeInternal here, Shutdown will cleanup

	// Signal that Acknowledger is done
	dc.acknowledger.done <- true
}

func (dc *Amqp10AsyncConsumer) Start(listenerChannel chan *model.Message, acknowledgerChannel chan AknowledgerToken) error {
	go dc.listenerWorker(listenerChannel)

	go dc.acknowledgerWorker(acknowledgerChannel)

	return nil
}

func (dc *Amqp10AsyncConsumer) stopListener() error {
	dc.listenerStopping = true

	timeoutChannel := make(chan bool, 1)
	go func() {
		time.Sleep(Amqp10ListenerTotalTimeout * time.Second)
		timeoutChannel <- true
	}()
	select {
	case <-dc.listener.done:
		// Happy path, the caller can close the listener channel
		return nil
	case <-timeoutChannel:
		return errors.New("cannot stop Listener gracefully, caller closing Listener channel may result in panic")
	}
}

func (dc *Amqp10AsyncConsumer) closeListener() error {
	if dc.listener.isOpen() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), Amqp10ListenerCloseTimeout*time.Millisecond)
		err := dc.listener.closeInternal(closeCtx)
		closeCancel()
		return err
	}
	return nil
}

func (dc *Amqp10AsyncConsumer) stopAcknowledger() error {
	dc.acknowledgerStopping = true

	timeoutChannel := make(chan bool, 1)
	go func() {
		time.Sleep(Amqp10AcknowledgerTotalTimeout * time.Second)
		timeoutChannel <- true
	}()
	select {
	case <-dc.acknowledger.done:
		// Happy path, the caller can close the Acknowledger channel
		return nil
	case <-timeoutChannel:
		return errors.New("cannot stop Acknowledger gracefully, caller closing Acknowledger channel may result in panic")
	}
}

func (dc *Amqp10AsyncConsumer) closeAcknowledger() error {
	if dc.acknowledger.isOpen() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), Amqp10AcknowledgerCloseTimeout*time.Millisecond)
		err := dc.acknowledger.closeInternal(closeCtx)
		closeCancel()
		return err
	}
	return nil
}

func (dc *Amqp10AsyncConsumer) DecrementActiveProcessors() {
	dc.activeProcessors.Add(-1)
}

func (dc *Amqp10AsyncConsumer) Shutdown(listenerChannel chan *model.Message, acknowledgerChannel chan AknowledgerToken, threadPoolSemaphore chan int) {
	if err := dc.stopListener(); err != nil {
		fmt.Printf("cannot stop listener gracefully, brace for impact: %s\n", err.Error())
	}
	// This can make listenerWorker panic if there was an error above
	close(listenerChannel)

	fmt.Printf("started waiting for all workers to complete (%d items)\n", len(threadPoolSemaphore))
	for len(threadPoolSemaphore) > 0 {
		fmt.Printf("still waiting for all workers to complete (%d items left)...\n", len(threadPoolSemaphore))
		time.Sleep(1000 * time.Millisecond)
	}
	fmt.Printf("all workers complete\n")

	// Now it is safe to close
	dc.closeListener()

	if err := dc.stopAcknowledger(); err != nil {
		fmt.Printf("cannot stop acknowledger gracefully, brace for impact: %s\n", err.Error())
	}
	// Now it is safe to close
	dc.closeAcknowledger()

	// This can make acknowledgerWorker panic if there was an error above
	close(acknowledgerChannel)

}
