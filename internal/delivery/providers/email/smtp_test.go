package email

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/isaacmain254/notification-system/internal/config"
	"github.com/isaacmain254/notification-system/internal/delivery"
)

func TestSMTPProviderSendsHTMLMessage(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	messageBody := make(chan string, 1)
	serverErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		defer conn.Close()
		reader := bufio.NewReader(conn)
		write := func(v string) error { _, err := fmt.Fprint(conn, v+"\r\n"); return err }
		if err := write("220 localhost ESMTP"); err != nil {
			serverErr <- err
			return
		}
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				serverErr <- err
				return
			}
			command := strings.TrimSpace(line)
			switch {
			case strings.HasPrefix(command, "EHLO"), strings.HasPrefix(command, "HELO"):
				if err := write("250-localhost"); err != nil {
					serverErr <- err
					return
				}
				if err := write("250 OK"); err != nil {
					serverErr <- err
					return
				}
			case strings.HasPrefix(command, "MAIL FROM"), strings.HasPrefix(command, "RCPT TO"):
				if err := write("250 OK"); err != nil {
					serverErr <- err
					return
				}
			case command == "DATA":
				if err := write("354 End data with <CR><LF>.<CR><LF>"); err != nil {
					serverErr <- err
					return
				}
				var body strings.Builder
				for {
					part, err := reader.ReadString('\n')
					if err != nil {
						serverErr <- err
						return
					}
					if strings.TrimSpace(part) == "." {
						break
					}
					body.WriteString(part)
				}
				messageBody <- body.String()
				if err := write("250 queued"); err != nil {
					serverErr <- err
					return
				}
			case command == "QUIT":
				_ = write("221 bye")
				return
			default:
				if err := write("250 OK"); err != nil {
					serverErr <- err
					return
				}
			}
		}
	}()
	port := listener.Addr().(*net.TCPAddr).Port
	provider := NewSMTPProvider(config.SMTPConfig{Host: "127.0.0.1", Port: port, From: "notifications@example.test", TLSMode: "none"})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	messageID, err := provider.Send(ctx, delivery.EmailMessage{NotificationID: "notification-1", To: "person@example.test", Subject: "Order ready", HTML: "<b>Hello</b>"})
	if err != nil {
		t.Fatal(err)
	}
	if messageID != "<notification-1@notification-system>" {
		t.Fatalf("message ID = %q", messageID)
	}
	select {
	case body := <-messageBody:
		if !strings.Contains(body, "Content-Type: text/html") || !strings.Contains(body, "<b>Hello</b>") {
			t.Fatalf("SMTP body = %q", body)
		}
	case err := <-serverErr:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal("SMTP server did not receive message")
	}
}

func TestSMTPProviderRejectsHeaderInjection(t *testing.T) {
	provider := NewSMTPProvider(config.SMTPConfig{Host: "localhost", Port: 25, From: "from@example.test", TLSMode: "none"})
	if _, err := provider.Send(context.Background(), delivery.EmailMessage{To: "to@example.test", Subject: "hello\r\nBcc: bad@example.test"}); err == nil {
		t.Fatal("header injection subject accepted")
	}
}
