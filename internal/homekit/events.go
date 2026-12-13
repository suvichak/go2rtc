package homekit

// Motion events from paired HomeKit cameras (suvichak fork, branch motion-events).
//
// For each stream listed under homekit_events.streams, go2rtc keeps one HomeKit
// session open to the camera, subscribes to its MotionDetected characteristic
// and keeps the latest value in memory. Read it with
//
//	GET /api/homekit/events          all watched streams
//	GET /api/homekit/events?id=NAME  one stream
//
// go2rtc makes no outbound connections for this other than to the camera itself.
// If the camera stops answering, go2rtc reconnects, and finds the camera's new
// address through mDNS (same device_id) if it changed.

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/AlexxIT/go2rtc/internal/api"
	"github.com/AlexxIT/go2rtc/internal/app"
	"github.com/AlexxIT/go2rtc/pkg/hap"
)

type eventState struct {
	Connected bool   `json:"connected"`
	Motion    bool   `json:"motion"`
	Changed   int64  `json:"changed,omitempty"` // unix time of the last motion change
	Seen      int64  `json:"seen,omitempty"`    // unix time of the last value from the camera
	Address   string `json:"address,omitempty"` // camera host:port in use
	Error     string `json:"error,omitempty"`
}

var (
	eventsMu sync.Mutex
	events   = map[string]*eventState{}
)

const (
	typeMotionService = "85" // HAP Motion Sensor service
	typeMotionChar    = "22" // HAP MotionDetected characteristic

	eventsPoll    = 30 * time.Second // re-read the value; also keeps the session alive
	eventsTimeout = 90 * time.Second // no data for this long = session is dead
)

func initEvents() {
	var cfg struct {
		Mod struct {
			Streams []string `yaml:"streams"`
		} `yaml:"homekit_events"`
	}
	app.LoadConfig(&cfg)

	api.HandleFunc("api/homekit/events", apiEvents)

	if len(cfg.Mod.Streams) == 0 {
		return
	}

	urls := findHomeKitURLs()
	for _, id := range cfg.Mod.Streams {
		u := urls[id]
		if u == nil {
			log.Warn().Msgf("[homekit] events: stream %s has no homekit source", id)
			continue
		}
		eventsMu.Lock()
		events[id] = &eventState{}
		eventsMu.Unlock()
		go watchEvents(id, u.String())
	}
}

func apiEvents(w http.ResponseWriter, r *http.Request) {
	eventsMu.Lock()
	defer eventsMu.Unlock()

	if id := r.URL.Query().Get("id"); id != "" {
		if s := events[id]; s != nil {
			api.ResponseJSON(w, s)
		} else {
			http.Error(w, "stream not watched", http.StatusNotFound)
		}
		return
	}
	api.ResponseJSON(w, events)
}

func watchEvents(id, rawURL string) {
	delay := 5 * time.Second
	for {
		start := time.Now()
		err := runEvents(id, rawURL)
		if err == nil {
			err = errors.New("session closed")
		}
		setEvent(id, func(s *eventState) {
			s.Connected = false
			s.Error = err.Error()
		})
		log.Warn().Err(err).Msgf("[homekit] events: %s disconnected", id)

		if time.Since(start) > 2*time.Minute {
			delay = 5 * time.Second // it was working; retry soon
		}
		time.Sleep(delay)
		if delay < time.Minute {
			delay *= 2
		}

		if newURL := rediscover(rawURL); newURL != "" && newURL != rawURL {
			log.Info().Msgf("[homekit] events: %s camera moved to %s", id, hostOf(newURL))
			rawURL = newURL
		}
	}
}

func runEvents(id, rawURL string) error {
	rawURL = withKnownAddress(rawURL)
	client, err := hap.Dial(rawURL)
	if err != nil {
		return err
	}
	defer client.Close()

	_ = client.Conn.SetReadDeadline(time.Now().Add(eventsTimeout))
	accs, err := client.GetAccessories()
	if err != nil {
		return err
	}

	var aid uint8
	var iid uint64
	for _, acc := range accs {
		for _, srv := range acc.Services {
			if shortType(srv.Type) != typeMotionService {
				continue
			}
			for _, char := range srv.Characters {
				if shortType(char.Type) == typeMotionChar {
					aid, iid = acc.AID, char.IID
				}
			}
		}
	}
	if iid == 0 {
		return errors.New("camera has no motion sensor")
	}

	client.OnEvent = func(res *http.Response) {
		var v hap.JSONCharacters
		if err := json.NewDecoder(res.Body).Decode(&v); err != nil {
			return
		}
		for _, char := range v.Value {
			if char.AID == aid && char.IID == iid {
				updateMotion(id, char.Value)
			}
		}
		_ = client.Conn.SetReadDeadline(time.Now().Add(eventsTimeout))
	}
	client.ListenEvents()

	body, err := json.Marshal(hap.JSONCharacters{
		Value: []hap.JSONCharacter{{AID: aid, IID: iid, Event: true}},
	})
	if err != nil {
		return err
	}
	res, err := client.Put(hap.PathCharacteristics, hap.MimeJSON, bytes.NewReader(body))
	if err != nil {
		return err
	}
	_, _ = io.ReadAll(res.Body)
	if res.StatusCode >= 300 {
		return fmt.Errorf("subscribe refused: %s", res.Status)
	}

	rememberAddress(rawURL)
	setEvent(id, func(s *eventState) {
		s.Connected = true
		s.Error = ""
		s.Address = hostOf(rawURL)
	})
	log.Info().Msgf("[homekit] events: %s subscribed to motion (aid=%d iid=%d)", id, aid, iid)

	query := fmt.Sprintf("%d.%d", aid, iid)
	for {
		_ = client.Conn.SetReadDeadline(time.Now().Add(eventsTimeout))
		chars, err := client.GetCharacters(query)
		if err != nil {
			return err
		}
		for _, char := range chars {
			updateMotion(id, char.Value)
		}
		time.Sleep(eventsPoll)
	}
}

func setEvent(id string, f func(s *eventState)) {
	eventsMu.Lock()
	if s := events[id]; s != nil {
		f(s)
	}
	eventsMu.Unlock()
}

func updateMotion(id string, value any) {
	var motion bool
	switch v := value.(type) {
	case bool:
		motion = v
	case float64:
		motion = v != 0
	default:
		return
	}

	now := time.Now().Unix()
	setEvent(id, func(s *eventState) {
		s.Seen = now
		if s.Changed == 0 || s.Motion != motion {
			s.Motion = motion
			s.Changed = now
			log.Debug().Msgf("[homekit] events: %s motion=%t", id, motion)
		}
	})
}

// rediscover looks the camera up again by device_id and returns rawURL with
// its current host:port, or "" if the camera was not found.
func rediscover(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ""
	}
	deviceID := u.Query().Get("device_id")
	if deviceID == "" {
		return ""
	}

	sources, err := discovery()
	if err != nil {
		return ""
	}
	for _, source := range sources {
		su, err := url.Parse(source.URL)
		if err != nil || !strings.EqualFold(su.Query().Get("device_id"), deviceID) {
			continue
		}
		u.Host = su.Host
		return u.String()
	}
	return ""
}

func hostOf(rawURL string) string {
	if u, err := url.Parse(rawURL); err == nil {
		return u.Host
	}
	return ""
}

// shortType turns "00000085-0000-1000-8000-0026BB765291" or "85" into "85".
func shortType(t string) string {
	t = strings.ToUpper(t)
	if i := strings.IndexByte(t, '-'); i >= 0 {
		t = t[:i]
	}
	return strings.TrimLeft(t, "0")
}

// Last known host:port per camera device_id, shared by the video source and the
// motion events, so a camera that restarted on another port is found once.
var (
	addrMu sync.Mutex
	addrs  = map[string]string{}
)

func deviceIDOf(rawURL string) (*url.URL, string) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, ""
	}
	return u, strings.ToUpper(u.Query().Get("device_id"))
}

func rememberAddress(rawURL string) {
	if u, id := deviceIDOf(rawURL); id != "" {
		addrMu.Lock()
		addrs[id] = u.Host
		addrMu.Unlock()
	}
}

func withKnownAddress(rawURL string) string {
	u, id := deviceIDOf(rawURL)
	if id == "" {
		return rawURL
	}
	addrMu.Lock()
	host := addrs[id]
	addrMu.Unlock()
	if host == "" || host == u.Host {
		return rawURL
	}
	u.Host = host
	return u.String()
}
