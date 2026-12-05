package hysteria2

import E "github.com/sagernet/sing/common/exceptions"

func (c *Client) loopMessages(conn *clientQUICConnection) {
	for {
		message, err := conn.quicConn.ReceiveDatagram(c.ctx)
		if err != nil {
			conn.closeWithError(E.Cause(err, "receive message"))
			return
		}
		// Handled here, in the order they came (podkop-engine), as the server does. A
		// goroutine for each datagram let them pass one another on a system with two
		// processors or more: of the echoes of 2000 numbered packets a second through
		// the client, up to half came after one sent later (an OpenWrt VM with 2 CPUs:
		// 9030 of 18896 through Hysteria2, 9210 of 18848 through TUIC, none through
		// Shadowsocks), which a QUIC connection inside takes for loss when it is more
		// than three packets. Nothing here waits: a session whose queue is full drops
		// the packet.
		hErr := c.handleMessage(conn, message)
		if hErr != nil {
			conn.closeWithError(E.Cause(hErr, "handle message"))
			return
		}
	}
}

func (c *Client) handleMessage(conn *clientQUICConnection, data []byte) error {
	message := allocMessage()
	err := decodeUDPMessage(message, data)
	if err != nil {
		message.releaseMessage()
		return E.Cause(err, "decode UDP message")
	}
	conn.handleUDPMessage(message)
	return nil
}

func (c *clientQUICConnection) handleUDPMessage(message *udpMessage) {
	c.access.RLock()
	udpConn, loaded := c.udpConnMap[message.sessionID]
	c.access.RUnlock()
	if !loaded {
		message.releaseMessage()
		return
	}
	select {
	case <-udpConn.ctx.Done():
		message.releaseMessage()
		return
	default:
	}
	udpConn.inputPacket(message)
}
