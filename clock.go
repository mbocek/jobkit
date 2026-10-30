package jobs

import "time"

type Clock interface {
	Now() time.Time
	After(d time.Duration) <-chan time.Time
}

func SystemClock() Clock { return systemClock{} }

type systemClock struct{}

func (systemClock) Now() time.Time                         { return time.Now() }
func (systemClock) After(d time.Duration) <-chan time.Time { return time.After(d) }
