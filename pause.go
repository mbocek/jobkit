package jobs

import (
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"
)

var (
	ErrUnknownJob     = errors.New("jobs: unknown job")
	ErrReasonRequired = errors.New("jobs: a pause needs a reason")
	ErrReasonTooLong  = errors.New("jobs: pause reason is too long")
	ErrReasonInvalid  = errors.New("jobs: pause reason contains control characters")
)

const MaxPauseReasonLen = 500

func NormalizePauseReason(reason string) (string, error) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return "", ErrReasonRequired
	}
	if utf8.RuneCountInString(reason) > MaxPauseReasonLen {
		return "", ErrReasonTooLong
	}
	if strings.ContainsFunc(reason, unicode.IsControl) {
		return "", ErrReasonInvalid
	}
	return reason, nil
}
