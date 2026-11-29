package messaging

const EventReceivedType = "event.received"
const DeliveryMessageType = "notification.deliver"

type EventMessage struct {
	Version       int    `json:"version"`
	EventID       string `json:"event_id"`
	ApplicationID string `json:"application_id"`
	EventType     string `json:"event_type"`
	RecipientID   string `json:"recipient_id"`
}

type DeliveryMessage struct {
	Version        int    `json:"version"`
	NotificationID string `json:"notification_id"`
	RecipientID    string `json:"recipient_id"`
	Channel        string `json:"channel"`
}
