package kinesis

import (
	"encoding/json"
	"fmt"
)

func DecodeRecord(data []byte) (*PacketMessage, error) {
	var msg PacketMessage
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("invalid json: %w", err)
	}

	// Basic hard validation (you'll thank yourself later)
	if msg.DeviceID == 0 {
		return nil, fmt.Errorf("invalid record: missing device_id")
	}
	if msg.Payload == "" {
		return nil, fmt.Errorf("invalid record: missing payload")
	}
	return &msg, nil
}
