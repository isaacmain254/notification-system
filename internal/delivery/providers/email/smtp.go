package email

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/mail"
	"net/smtp"
	"strings"
	"time"

	"github.com/isaacmain254/notification-system/internal/config"
	"github.com/isaacmain254/notification-system/internal/delivery"
)

type SMTPProvider struct{ config config.SMTPConfig }

func NewSMTPProvider(cfg config.SMTPConfig) *SMTPProvider { return &SMTPProvider{config: cfg} }

func (*SMTPProvider) Name() string { return "smtp" }

func (p *SMTPProvider) Send(ctx context.Context, message delivery.EmailMessage) (string, error) {
	if strings.ContainsAny(message.NotificationID, "<>\r\n@ ") || message.NotificationID == "" {
		return "", fmt.Errorf("invalid notification ID")
	}
	from, err := mailbox(p.config.From)
	if err != nil {
		return "", fmt.Errorf("invalid SMTP sender: %w", err)
	}
	to, err := mailbox(message.To)
	if err != nil {
		return "", fmt.Errorf("invalid recipient address: %w", err)
	}
	if strings.ContainsAny(message.Subject, "\r\n") {
		return "", fmt.Errorf("email subject contains a line break")
	}
	if strings.ContainsAny(p.config.Host, "\r\n") {
		return "", fmt.Errorf("invalid SMTP host")
	}

	address := net.JoinHostPort(p.config.Host, fmt.Sprintf("%d", p.config.Port))
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return "", fmt.Errorf("connect to SMTP server: %w", err)
	}
	defer conn.Close()
	rawConn := conn
	finished := make(chan struct{})
	defer close(finished)
	go func() {
		select {
		case <-ctx.Done():
			_ = rawConn.Close()
		case <-finished:
		}
	}()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	if p.config.TLSMode == "implicit" {
		tlsConn := tls.Client(conn, &tls.Config{MinVersion: tls.VersionTLS12, ServerName: p.config.Host})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			return "", fmt.Errorf("start implicit TLS: %w", err)
		}
		conn = tlsConn
	}
	client, err := smtp.NewClient(conn, p.config.Host)
	if err != nil {
		return "", fmt.Errorf("start SMTP session: %w", err)
	}
	defer client.Close()
	if p.config.TLSMode == "starttls" {
		ok, _ := client.Extension("STARTTLS")
		if !ok {
			return "", fmt.Errorf("SMTP server does not support STARTTLS")
		}
		if err := client.StartTLS(&tls.Config{MinVersion: tls.VersionTLS12, ServerName: p.config.Host}); err != nil {
			return "", fmt.Errorf("start SMTP TLS: %w", err)
		}
	}
	if p.config.Username != "" {
		auth := smtp.PlainAuth("", p.config.Username, p.config.Password, p.config.Host)
		if err := client.Auth(auth); err != nil {
			return "", fmt.Errorf("authenticate with SMTP server: %w", err)
		}
	}
	if err := client.Mail(from); err != nil {
		return "", fmt.Errorf("set SMTP sender: %w", err)
	}
	if err := client.Rcpt(to); err != nil {
		return "", fmt.Errorf("set SMTP recipient: %w", err)
	}
	w, err := client.Data()
	if err != nil {
		return "", fmt.Errorf("begin SMTP message: %w", err)
	}
	messageID := "<" + message.NotificationID + "@notification-system>"
	content := "From: " + from + "\r\nTo: " + to + "\r\nSubject: " + message.Subject + "\r\n" +
		"Message-ID: " + messageID + "\r\nMIME-Version: 1.0\r\n" +
		"Content-Type: text/html; charset=UTF-8\r\nContent-Transfer-Encoding: 8bit\r\n\r\n" + message.HTML
	if _, err := io.WriteString(w, content); err != nil {
		_ = w.Close()
		return "", fmt.Errorf("write SMTP message: %w", err)
	}
	if err := w.Close(); err != nil {
		return "", fmt.Errorf("finish SMTP message: %w", err)
	}
	if err := client.Quit(); err != nil {
		return "", fmt.Errorf("close SMTP session: %w", err)
	}
	return messageID, nil
}

func mailbox(value string) (string, error) {
	if strings.ContainsAny(value, "\r\n") {
		return "", fmt.Errorf("mailbox contains a line break")
	}
	parsed, err := mail.ParseAddress(value)
	if err != nil || parsed.Address == "" {
		return "", fmt.Errorf("invalid mailbox")
	}
	return parsed.Address, nil
}
