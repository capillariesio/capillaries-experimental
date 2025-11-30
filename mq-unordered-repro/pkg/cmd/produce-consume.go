package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/capillariesio/capillaries-mq-redelivery/pkg/model"
	"github.com/capillariesio/capillaries-mq-redelivery/pkg/mq"
)

// Stage 0: msgs 0-99
// Stage 1: msgs 100-199
const totalStages = 5
const stageSize = 1000

type MqTypeCmd string

const MqTypeRabbitmq MqTypeCmd = "rabbitmq"
const MqTypeActivemqClassic MqTypeCmd = "classic"
const MqTypeActivemqArtemis MqTypeCmd = "artemis"

func usage() {
	fmt.Printf("argument required: <%s|%s|%s>", MqTypeRabbitmq, MqTypeActivemqClassic, MqTypeActivemqArtemis)
}

func cleanUp(mqUrl string, mqAddress string) {
	fmt.Printf("cleaning up...\n")

	cleanConsumer := mq.Amqp10Consumer{}
	openCtx, openCancel := context.WithTimeout(context.Background(), mq.Amqp10ListenerOpenTimeout*time.Millisecond)
	openErr := cleanConsumer.Open(openCtx, mqUrl, mqAddress)
	openCancel()
	if openErr != nil {
		fmt.Printf("cannot open cleanup listener: %s\n", openErr.Error())
		os.Exit(1)
	}

	msgCount := 0
	for {
		receiveCtx, receiveCancel := context.WithTimeout(context.Background(), mq.Amqp10ListenerReceiveTimeout*time.Millisecond)
		amqpMessage, receiveErr := cleanConsumer.Receiver().Receive(receiveCtx, nil)
		receiveCancel()
		if receiveErr != nil {
			if errors.Is(receiveErr, context.DeadlineExceeded) {
				fmt.Printf("finished cleaning, %d msgs\n", msgCount)
				break
			} else {
				fmt.Printf("cannot cleanup/receive: %s\n", receiveErr.Error())
				os.Exit(1)
			}
		} else {
			acceptCtx, acceptCancel := context.WithTimeout(context.Background(), mq.Amqp10AcknowledgerAckTimeout*time.Millisecond)
			acceptErr := cleanConsumer.Receiver().AcceptMessage(acceptCtx, amqpMessage)
			acceptCancel()
			if acceptErr != nil {
				fmt.Printf("cannot cleanup/accept: %s\n", acceptErr.Error())
				os.Exit(1)
			}
			msgCount++
		}
	}

	closeCtx, closeCancel := context.WithTimeout(context.Background(), mq.Amqp10ListenerCloseTimeout*time.Millisecond)
	closeErr := cleanConsumer.Receiver().Close(closeCtx)
	closeCancel()
	if closeErr != nil {
		fmt.Printf("cannot cleanup/close: %s\n", closeErr.Error())
		os.Exit(1)
	}

}

func produceTestMessages(mqUrl string, mqAddress string) {
	msgs := make([]*model.Message, totalStages*stageSize)
	for msgIdx := 0; msgIdx < len(msgs); msgIdx++ {
		msgs[msgIdx] = &model.Message{
			Id: fmt.Sprintf("%06d", msgIdx),
		}
	}

	mqProducer := mq.NewAmqp10Producer(mqUrl, mqAddress)

	err := mqProducer.Open()
	if err != nil {
		fmt.Printf("cannot open mq: %s\n", err.Error())
		os.Exit(1)
	}
	defer mqProducer.Close()

	for msgIdx := 0; msgIdx < len(msgs); msgIdx++ {
		errSend := mqProducer.Send(msgs[msgIdx])
		if errSend != nil {
			fmt.Printf("failed to send next message %d: %s\n", msgIdx, errSend.Error())
			os.Exit(1)
		}
	}

	if closeErr := mqProducer.Close(); closeErr != nil {
		fmt.Printf("failed to close producer: %s\n", closeErr.Error())
		os.Exit(1)
	}
}

func main() {
	if len(os.Args) <= 1 {
		usage()
		os.Exit(0)
	}

	var mqUrl string
	var mqAddress string
	var mqRetryMethod mq.RetryMethodType

	switch os.Args[1] {
	case string(MqTypeRabbitmq):
		mqUrl = "amqp://guest:guest@127.0.0.1:5672"
		mqAddress = "/queues/capidaemon"
		mqRetryMethod = mq.RetryMethodReject
	case string(MqTypeActivemqClassic):
		mqUrl = "amqp://guest:guest@127.0.0.1:5672"
		mqAddress = "capillaries"
		mqRetryMethod = "reject"
	case string(MqTypeActivemqArtemis):
		mqUrl = "amqp://artemis:artemis@127.0.0.1:5672"
		mqAddress = "capillaries"
		mqRetryMethod = "release"
	default:
		usage()
		os.Exit(1)
	}

	cleanUp(mqUrl, mqAddress)

	produceTestMessages(mqUrl, mqAddress)

	fmt.Printf("sent messages, now consuming...\n")

	const threadPoolSize = 12

	asyncConsumer := mq.NewAmqp10Consumer(mqUrl, mqAddress, mqRetryMethod, threadPoolSize)

	// This is essentially a buffer of size one, and we do not want msgs to spend time in the buffer (remember: no prefetch!), so make it minimal
	listenerChannel := make(chan *model.Message, 1)
	// [1, any_reasonable_value], make it > 1 so processors do not get stuck when sending (many) heartbeats
	acknowledgerChannel := make(chan mq.AknowledgerToken, threadPoolSize)
	var sem = make(chan int, threadPoolSize)

	if err := asyncConsumer.Start(listenerChannel, acknowledgerChannel); err != nil {
		log.Fatalf("%s", err.Error())
	}

	stageMessagesTs := make([][][]int64, totalStages)
	for stageIdx := range totalStages {
		stageMessagesTs[stageIdx] = make([][]int64, stageSize)
		for msgIdx := range stageSize {
			stageMessagesTs[stageIdx][msgIdx] = make([]int64, 0)
		}
	}

	stageComplete := make([]bool, totalStages)

	stageAcksTs := make([][]int64, totalStages)
	for stageIdx := range totalStages {
		stageAcksTs[stageIdx] = make([]int64, stageSize)
	}

	stageMutex := sync.RWMutex{}

	keepRunning := true
	for keepRunning {
		select {
		case wfmodelMsg := <-listenerChannel:

			if wfmodelMsg == nil {
				// This is a signal to stop listening
				continue
			}
			// Lock one slot in the semaphore
			sem <- 1

			// threadPoolSize goroutines run simultaneously
			go func(wfmodelMsg *model.Message, acknowledgerChannel chan mq.AknowledgerToken) {
				msgIdx, err := strconv.Atoi(wfmodelMsg.Id)
				if err != nil {
					fmt.Printf("cannot convert to int %s\n", wfmodelMsg.Id)
				} else {
					stageIdx := msgIdx / stageSize
					msgIdxWithinStage := msgIdx - stageIdx*stageSize

					// We are interested in this scenario:
					// - this stage in progress and previous in progress
					// - second previous (if exists) is complete
					if stageIdx > 0 && !stageComplete[stageIdx-1] && (stageIdx == 1 || stageIdx >= 2 && stageComplete[stageIdx-2]) {

						// Previous stage is not complete yet, retry

						stageMutex.Lock()
						// Update hit statistics
						stageMessagesTs[stageIdx][msgIdxWithinStage] = append(stageMessagesTs[stageIdx][msgIdxWithinStage], wfmodelMsg.Ts)
						// Check for the unwanted msg loop while previous stage is not complete
						if stageIdx > 0 && !stageComplete[stageIdx-1] && len(stageMessagesTs[stageIdx][msgIdxWithinStage]) > 2 {

							// Count msgs from previous stage that are not acked yet'acks := 0
							acks := 0
							for prevStageMsgIdx := range stageSize {
								if stageAcksTs[stageIdx-1][prevStageMsgIdx] > 0 {
									acks++
								}
							}

							// Assume thread pool is busy processing the last msgs from the previous stage
							if acks < stageSize-threadPoolSize {
								previousTs := stageMessagesTs[stageIdx][msgIdxWithinStage][len(stageMessagesTs[stageIdx][msgIdxWithinStage])-2]
								secondPreviousTs := stageMessagesTs[stageIdx][msgIdxWithinStage][len(stageMessagesTs[stageIdx][msgIdxWithinStage])-3]
								// If between these two timestamps there was not a single hit from the previous stage, something is wrong
								hitFound := false
								for prevStageMsgIdx := range stageSize {
									prevStageMsgHits := stageMessagesTs[stageIdx-1][prevStageMsgIdx]
									for _, hitTs := range prevStageMsgHits {
										if hitTs > secondPreviousTs && hitTs < wfmodelMsg.Ts {
											hitFound = true
											break
										}
									}
									if hitFound {
										break
									}
								}
								if !hitFound {
									fmt.Printf("repro: within 3 receivals at %s , %s, %s of msg %d of stage %d, there was not a single hit from previous stage %d, acks for previous stage so far: only %d out of %d\n",
										time.UnixMilli(secondPreviousTs).Format("15:04:05.000"), time.UnixMilli(previousTs).Format("15:04:05.000"), time.UnixMilli(wfmodelMsg.Ts).Format("15:04:05.000"), msgIdx, stageIdx, stageIdx-1, acks, stageSize)
									keepRunning = false
								}
							}
						}
						stageMutex.Unlock()

						asyncConsumer.DecrementActiveProcessors()
						acknowledgerChannel <- mq.AknowledgerToken{MsgId: wfmodelMsg.Id, Cmd: mq.AcknowledgerCmdRetry}

					} else {

						// Imitate processing and ack
						time.Sleep(time.Duration(15000) * time.Millisecond)

						stageMutex.Lock()
						// Update hit statistics
						stageMessagesTs[stageIdx][msgIdxWithinStage] = append(stageMessagesTs[stageIdx][msgIdxWithinStage], wfmodelMsg.Ts)
						// Update Ack statistics, if a stage is complete, mark it
						stageAcksTs[stageIdx][msgIdxWithinStage] = wfmodelMsg.Ts
						if !stageComplete[stageIdx] {
							isStageComplete := true
							for i := range stageSize {
								if stageAcksTs[stageIdx][i] == 0 {
									isStageComplete = false
									break
								}
							}
							if isStageComplete {
								stageComplete[stageIdx] = true
								fmt.Printf("stage %d complete\n", stageIdx)
							}
						}
						stageMutex.Unlock()

						asyncConsumer.DecrementActiveProcessors()
						acknowledgerChannel <- mq.AknowledgerToken{MsgId: wfmodelMsg.Id, Cmd: mq.AcknowledgerCmdAck}

						// Check if all stages are complete and quit if needed
						isQuit := true
						for i := range totalStages {
							if !stageComplete[i] {
								isQuit = false
								break
							}
						}

						if isQuit {
							fmt.Printf("all stages complete, no repro\n")
							keepRunning = false
							// Signal to stop
							listenerChannel <- nil
						}
					}
				}

				// Unlock semaphore slot
				<-sem

			}(wfmodelMsg, acknowledgerChannel)
		}
	}

	asyncConsumer.Shutdown(listenerChannel, acknowledgerChannel, sem)
	os.Exit(0)
}
