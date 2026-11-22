package protocol

const (
	MsgPing             uint8 = 0x01
	MsgPong             uint8 = 0x02
	MsgFindNodeRequest  uint8 = 0x03
	MsgFindNodeResponse uint8 = 0x04

	// Новые типы для этапа 3 (DHT Storage)
	MsgStoreRequest      uint8 = 0x05
	MsgStoreResponse     uint8 = 0x06
	MsgFindValueRequest  uint8 = 0x07
	MsgFindValueResponse uint8 = 0x08

	MsgTunnelBuildRequest     uint8 = 0x10
	MsgTunnelBuildResponse    uint8 = 0x11
	MsgTunnelData             uint8 = 0x12
	MsgTunnelAck              uint8 = 0x13
	MsgTunnelClose            uint8 = 0x14
	MsgTunnelRegister         uint8 = 0x15
	MsgTunnelRegisterResponse uint8 = 0x16

	MsgError uint8 = 0x7F
)
