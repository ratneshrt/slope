package main

import (
	"log"
	"os"
	"regexp"
)

var diagnostics = log.New(os.Stderr, "slope: ", log.LstdFlags)
var requesterID = regexp.MustCompile(`^[a-z][a-z0-9-]{1,23}$`)

// These categories are safe even when the adapter, socket, or saved state
// contains account identifiers or other sensitive data in an error message.
func stopReason(message string) string {
	switch message {
	case "WhatsApp logged this device out":
		return "logged_out"
	case "WhatsApp reported a temporary ban":
		return "temporary_ban"
	case "WhatsApp reported that the client is outdated":
		return "client_outdated"
	case "WhatsApp replaced this device's stream":
		return "stream_replaced"
	default:
		return "engine_halted"
	}
}

func logSend(from string, chars int, message string) {
	if !requesterID.MatchString(from) {
		from = "unknown"
	}
	result := "rejected"
	switch message {
	case "":
		result = "sent"
	case errMinute.Error():
		result = "limit_minute"
	case errDay.Error():
		result = "limit_day"
	case errFirst.Error():
		result = "limit_first_recipient"
	case errStopped.Error():
		result = "stopped"
	case errUnlinked.Error():
		result = "unlinked"
	case errNotConnected.Error():
		result = "not_connected"
	case errBusy.Error():
		result = "busy"
	case errUnknown.Error():
		result = "outcome_unknown"
	}
	diagnostics.Printf("send result=%s chars=%d requester=%s", result, chars, from)
}
