package pgleader

// The integration tests drive one elector directly, with timings short enough to watch a failover.

type (
	Elector = elector
	Option  = option
)

var (
	NewElector         = newElector
	WithRetry          = withRetry
	WithRenewInterval  = withRenewInterval
	WithLeaseTTL       = withLeaseTTL
	WithWindDownBudget = withWindDownBudget
	WithHooks          = withHooks
)

func NewWithOptions(cfg Config, opts ...Option) *Provider {
	return &Provider{cfg: cfg, opts: opts}
}
