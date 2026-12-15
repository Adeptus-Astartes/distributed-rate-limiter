package resilience

type Policy string

const (
	FailOpen   Policy = "open"
	FailClosed Policy = "closed"
	FailLocal  Policy = "local"
)

func (p Policy) Valid() bool {
	switch p {
	case FailOpen, FailClosed, FailLocal:
		return true
	}
	return false
}
