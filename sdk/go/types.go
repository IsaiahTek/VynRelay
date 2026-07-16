package vynrelay

// PacketOp defines the operation type of a VynRelay packet
type PacketOp string

const (
	OpConnect PacketOp = "CONNECT"
	OpConnAck PacketOp = "CONNACK"
	OpPub     PacketOp = "PUB"
	OpSub     PacketOp = "SUB"
	OpUnsub   PacketOp = "UNSUB"
	OpAck     PacketOp = "ACK"
	OpPing    PacketOp = "PING"
	OpPong    PacketOp = "PONG"
	OpReplay  PacketOp = "REPLAY"
	OpError   PacketOp = "ERROR"
	OpAuth    PacketOp = "AUTH"
)

// Packet represents a message over the VynRelay WebSocket
type Packet struct {
	ID        string      `json:"id"`
	Op        PacketOp    `json:"op"`
	Topic     string      `json:"topic,omitempty"`
	Payload   interface{} `json:"payload,omitempty"`
	Timestamp int64       `json:"timestamp"`
	Ack       bool        `json:"ack,omitempty"`
}

// SubscriptionCallback is the handler signature for incoming topic messages
type SubscriptionCallback func(payload interface{}, topic string)

// ClientOptions configures the VynRelay Go client
type ClientOptions struct {
	URL                  string
	Username             string // Identity hint for initial handshake
	AutoReconnect        bool
	ReconnectIntervalMs  int
	MaxReconnectAttempts int
	AutoSync             bool
	TokenProvider        func() (string, error)
}
