package constants

var Headers = struct {
	SERVICE string
	KEY     string
	TRACEID string
}{
	SERVICE: "x-zoop-service",
	KEY:     "x-zoop-key",
	TRACEID: "x-zoop-trace-id",
}
