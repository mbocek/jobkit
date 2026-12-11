package jobkit

import (
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

var (
	ErrUnknownJob     = errors.New("jobkit: unknown job")
	ErrReasonRequired = errors.New("jobkit: a pause needs a reason")
	ErrReasonTooLong  = errors.New("jobkit: pause reason is too long")
	ErrReasonInvalid  = errors.New("jobkit: pause reason is not printable text")
	ErrActorInvalid   = errors.New("jobkit: who made the change is not printable text of at most 200 characters")
)

const (
	maxPauseReasonLen = 500
	maxActorLen       = 200
)

func normalizePauseReason(reason string) (string, error) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return "", ErrReasonRequired
	}
	if utf8.RuneCountInString(reason) > maxPauseReasonLen {
		return "", ErrReasonTooLong
	}
	if !printable(reason) {
		return "", ErrReasonInvalid
	}
	return reason, nil
}

func validateActor(by string) error {
	if !printable(by) || utf8.RuneCountInString(by) > maxActorLen {
		return ErrActorInvalid
	}
	return nil
}

// printable refuses invalid UTF-8 too, which Postgres would refuse later as a server error.
func printable(s string) bool {
	return utf8.ValidString(s) && !strings.ContainsFunc(s, unicode.IsControl)
}
