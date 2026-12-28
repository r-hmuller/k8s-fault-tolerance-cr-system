package config

import "net/http"

// RequestData is a self-contained copy of an HTTP request. The live
// *http.Request and http.ResponseWriter are only valid while their handler
// is running, so anything that outlives the handler (recovery queue,
// reprocess buffer) must hold this copy instead.
type RequestData struct {
	Method string
	Path   string
	Query  string
	Header http.Header
	Body   []byte
	// OriginalApplyOrder preserves the backend's recorded X-Apply-Order across
	// replay re-registration so a subsequent mid-replay crash retains order.
	OriginalApplyOrder uint64
}

// ApplyOrderHeader is the response header through which the backend reports
// the order in which it applied a request (the "determinant" of that request).
//
// Contract: a decimal uint64 taken from ONE counter per backend instance, at
// the point where the request's effect is applied (inside the critical section
// that serializes writes), strictly increasing, starting at 1. The counter must
// live in the backend's checkpointed state, so a restore rewinds it together
// with the data. Absent, 0 or unparsable means "unknown". See README.
const ApplyOrderHeader = "X-Apply-Order"

// Result is the outcome of forwarding a request to the application,
// delivered back to the waiting handler through a channel.
type Result struct {
	Status int
	Header http.Header
	Body   []byte
	// ApplyOrder is the backend's apply order for this request (0 = unknown).
	ApplyOrder uint64
}
