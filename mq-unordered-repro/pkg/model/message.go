package model

// Sample message
type Message struct {
	Ts int64  // Used internally by consumer, indicates time when the consumer received it from mq
	Id string // Integer id
}
