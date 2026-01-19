package kinesis

type PacketMessage struct {
	DeviceID   int64  `json:"device_id"`
	PayloadID  string `json:"payload_id"`
	CreatedAt  string `json:"created_at"`
	Payload    string `json:"payload"`
	Vendor     string `json:"vendor,omitempty"`
}
