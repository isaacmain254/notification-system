package messaging

const EventReceivedType = "event.received"
const DeliveryMessageType = "notification.deliver"
const DeliveryRetryType = "notification.retry"
const DeadLetterMessageType = "notification.dead"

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
	Generation     int32  `json:"generation,omitempty"`
	Attempt        int32  `json:"attempt,omitempty"`
	Failure        string `json:"failure,omitempty"`
}
