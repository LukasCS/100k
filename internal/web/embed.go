// Package web holds the dashboard page.
package web

import _ "embed"

// Page is the live graph page. The same file, saved next to a recording.json,
// plays a recorded run back without a server.
//
//go:embed index.html
var Page []byte
