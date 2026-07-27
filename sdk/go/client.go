package vynrelay

import (
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type Client struct {
	mu                   sync.RWMutex
	options              ClientOptions
	conn                 *websocket.Conn
	isConnected          bool
	isIntentionallyClosed bool
	reconnectAttempts    int
	subscriptions        map[string]map[uintptr]SubscriptionCallback
	messageQueue         []Packet
	processedMessageIds  map[string]struct{}
	processedIdsList     []string
	clientID             string
}

func NewClient(opts ClientOptions) *Client {
	if opts.ReconnectIntervalMs == 0 {
		opts.ReconnectIntervalMs = 1000
	}
	if opts.MaxReconnectAttempts == 0 {
		opts.MaxReconnectAttempts = 10
	}
	c := &Client{
		options:             opts,
		subscriptions:       make(map[string]map[uintptr]SubscriptionCallback),
		messageQueue:        make([]Packet, 0),
		processedMessageIds: make(map[string]struct{}),
		processedIdsList:    make([]string, 0),
	}
	return c
}

func (c *Client) Connect() error {
	c.mu.Lock()
	if c.conn != nil {
		c.conn.Close()
	}
	c.isConnected = false
	c.isIntentionallyClosed = false
	c.mu.Unlock()

	wsURL := c.options.URL
	if c.options.Username != "" {
		u, err := url.Parse(wsURL)
		if err == nil {
			q := u.Query()
			q.Set("x-username", c.options.Username)
			u.RawQuery = q.Encode()
			wsURL = u.String()
		}
	}

	log.Printf("VynRelay: Connecting to %s (WS)...", wsURL)
	dialer := websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
	}

	conn, _, err := dialer.Dial(wsURL, http.Header{})
	if err != nil {
		log.Printf("VynRelay: WebSocket Error: %v", err)
		c.handleDisconnect()
		return err
	}

	c.mu.Lock()
	c.conn = conn
	c.isConnected = true
	c.reconnectAttempts = 0
	c.mu.Unlock()

	log.Println("VynRelay: Connected (WS)")

	if err := c.authenticate(); err != nil {
		log.Printf("VynRelay: Auth error: %v", err)
	}

	// Give the server time to process OpAuth and set isAuthenticated = true before we send OpSub
	time.Sleep(100 * time.Millisecond)

	if c.options.AutoSync {
		c.syncState()
	}
	c.flushQueue()

	go c.readPump()
	go c.pingRoutine(conn)
	return nil
}

func (c *Client) pingRoutine(conn *websocket.Conn) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		<-ticker.C
		c.mu.Lock()
		if !c.isConnected || c.conn != conn {
			c.mu.Unlock()
			return
		}
		err := c.conn.WriteMessage(websocket.PingMessage, nil)
		c.mu.Unlock()
		if err != nil {
			return
		}
	}
}

func (c *Client) readPump() {
	defer c.handleDisconnect()

	c.mu.RLock()
	conn := c.conn
	c.mu.RUnlock()

	if conn == nil {
		return
	}

	for {
		_, message, err := conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Printf("VynRelay: error reading: %v", err)
			}
			break
		}
		c.handleMessage(message)
	}
}

func (c *Client) handleDisconnect() {
	c.mu.Lock()
	if c.conn != nil {
		c.conn.Close()
		c.conn = nil
	}
	wasConnected := c.isConnected
	c.isConnected = false
	intentionallyClosed := c.isIntentionallyClosed
	c.mu.Unlock()

	if wasConnected && !intentionallyClosed {
		log.Println("VynRelay: Disconnected (WS)")
	}

	if c.options.AutoReconnect && !intentionallyClosed {
		c.reconnect()
	}
}

func (c *Client) reconnect() {
	c.mu.Lock()
	c.reconnectAttempts++
	attempts := c.reconnectAttempts
	c.mu.Unlock()

	if attempts >= c.options.MaxReconnectAttempts {
		log.Println("VynRelay: Max reconnect attempts reached. Giving up.")
		return
	}

	delayMs := float64(c.options.ReconnectIntervalMs) * math.Pow(2, float64(attempts))
	if delayMs > 30000 {
		delayMs = 30000
	}

	log.Printf("VynRelay: Reconnecting in %.0fms... (Attempt %d)", delayMs, attempts)
	time.Sleep(time.Duration(delayMs) * time.Millisecond)

	c.Connect()
}

func (c *Client) authenticate() error {
	var token string
	var err error
	if c.options.TokenProvider != nil {
		token, err = c.options.TokenProvider()
		if err != nil {
			return err
		}
	}

	if token != "" {
		c.sendPacket(Packet{
			ID:        c.generateID(),
			Op:        OpAuth,
			Payload:   map[string]string{"token": token},
			Timestamp: time.Now().UnixMilli(),
		})
	}
	return nil
}

func (c *Client) syncState() {
	c.mu.RLock()
	topics := make([]string, 0, len(c.subscriptions))
	for topic := range c.subscriptions {
		topics = append(topics, topic)
	}
	c.mu.RUnlock()

	for _, topic := range topics {
		c.sendPacket(Packet{
			ID:        c.generateID(),
			Op:        OpSub,
			Topic:     topic,
			Timestamp: time.Now().UnixMilli(),
		})
	}
}

func (c *Client) handleMessage(data []byte) {
	var packet Packet
	if err := json.Unmarshal(data, &packet); err != nil {
		log.Printf("VynRelay: Failed to parse message: %v", err)
		return
	}

	c.mu.Lock()
	if _, exists := c.processedMessageIds[packet.ID]; exists {
		c.mu.Unlock()
		return
	}
	c.processedMessageIds[packet.ID] = struct{}{}
	c.processedIdsList = append(c.processedIdsList, packet.ID)
	if len(c.processedIdsList) > 1000 {
		delete(c.processedMessageIds, c.processedIdsList[0])
		c.processedIdsList = c.processedIdsList[1:]
	}
	c.mu.Unlock()

	switch packet.Op {
	case OpConnAck:
		if payload, ok := packet.Payload.(map[string]interface{}); ok {
			if cid, ok := payload["clientId"].(string); ok {
				c.mu.Lock()
				c.clientID = cid
				c.mu.Unlock()
				log.Printf("VynRelay: Registered with ClientID %s", cid)
			}
		}
	case OpPub:
		c.notifySubscribers(packet.Topic, packet.Payload)
		if packet.Ack {
			c.sendPacket(Packet{
				ID:        packet.ID,
				Op:        OpAck,
				Timestamp: time.Now().UnixMilli(),
			})
		}
	case OpError:
		log.Printf("VynRelay: Server Error: %v", packet.Payload)
	}
}

func (c *Client) notifySubscribers(topic string, payload interface{}) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	// Exact match
	if handlers, ok := c.subscriptions[topic]; ok {
		for _, cb := range handlers {
			cb(payload, topic)
		}
	}
}

func (c *Client) Subscribe(topic string, cb SubscriptionCallback) {
	c.mu.Lock()
	isNew := false
	if _, exists := c.subscriptions[topic]; !exists {
		c.subscriptions[topic] = make(map[uintptr]SubscriptionCallback)
		isNew = true
	}
	c.subscriptions[topic][uintptr(len(c.subscriptions[topic]))] = cb
	c.mu.Unlock()

	if isNew {
		c.sendPacket(Packet{
			ID:        c.generateID(),
			Op:        OpSub,
			Topic:     topic,
			Timestamp: time.Now().UnixMilli(),
		})
	}
}

func (c *Client) Publish(topic string, payload interface{}, ack bool) {
	packet := Packet{
		ID:        c.generateID(),
		Op:        OpPub,
		Topic:     topic,
		Payload:   payload,
		Timestamp: time.Now().UnixMilli(),
		Ack:       ack,
	}
	c.sendPacket(packet)
}

func (c *Client) sendPacket(packet Packet) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.isConnected && c.conn != nil {
		data, _ := json.Marshal(packet)
		c.conn.WriteMessage(websocket.TextMessage, data)
	} else if !c.isIntentionallyClosed {
		c.messageQueue = append(c.messageQueue, packet)
	}
}

func (c *Client) flushQueue() {
	c.mu.Lock()
	queue := c.messageQueue
	c.messageQueue = make([]Packet, 0)
	c.mu.Unlock()

	for _, p := range queue {
		c.sendPacket(p)
	}
}

func (c *Client) Disconnect() {
	c.mu.Lock()
	c.isIntentionallyClosed = true
	c.options.AutoReconnect = false
	if c.conn != nil {
		c.conn.Close()
	}
	c.mu.Unlock()
}

func (c *Client) generateID() string {
	b := make([]byte, 8)
	rand.Read(b)
	return fmt.Sprintf("%x", b)
}

func (c *Client) IsConnected() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.isConnected
}
