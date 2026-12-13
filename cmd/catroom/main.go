// Stripped go2rtc for the cat room / sun desk Aqara cameras on VM 189.
// Only the modules in use: API (HA ingress only), RTSP server, HomeKit source
// (+ motion events, see internal/homekit/events.go) and SRTP.
// No tunnels, cloud sources, exec or ffmpeg.
package main

import (
	"github.com/AlexxIT/go2rtc/internal/api"
	"github.com/AlexxIT/go2rtc/internal/api/ws"
	"github.com/AlexxIT/go2rtc/internal/app"
	"github.com/AlexxIT/go2rtc/internal/homekit"
	"github.com/AlexxIT/go2rtc/internal/rtsp"
	"github.com/AlexxIT/go2rtc/internal/srtp"
	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/shell"
)

func main() {
	app.Version = "1.10.0-catroom-motion"

	app.Init()     // config and logs
	api.Init()     // API before all others
	ws.Init()      // WS API endpoint
	streams.Init() // streams
	rtsp.Init()    // RTSP server
	homekit.Init() // HomeKit source + motion events
	srtp.Init()    // SRTP for HomeKit

	shell.RunUntilSignal()
}
