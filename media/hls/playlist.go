package hls

import (
	"strconv"
	"time"
)

// appendSeconds appends d in seconds with three decimals, as EXTINF and
// the part durations have it.
func appendSeconds(b []byte, d time.Duration) []byte {
	return strconv.AppendFloat(b, d.Seconds(), 'f', 3, 64)
}

// MediaPlaylist appends the media playlist (RFC 8216 section 4.4.3, with
// the Low-Latency HLS tags of draft-pantos-hls-rfc8216bis when PartDuration
// is set) to dst, and false when no segment is complete yet: a playlist
// without one would only send players back for another.
//
// EXT-X-TARGETDURATION is TargetDuration rounded up, raised to the rounded
// duration of any segment that came out longer (a keyframe interval longer
// than the target makes them so); it never goes down while the Muxer lives.
func (m *Muxer) MediaPlaylist(dst []byte) ([]byte, bool) {
	return m.mediaPlaylist(dst, "")
}

// appendQuery appends "?" and query to the URI b ends with, when query is
// not empty.
func appendQuery(b []byte, query string) []byte {
	if query == "" {
		return b
	}
	b = append(b, '?')
	return append(b, query...)
}

// mediaPlaylist is MediaPlaylist with query, when not empty, after the
// URI of every initialization section, segment and part the playlist
// names, so that a player requesting them sends it again: the Handler
// carries a playlist request's query, where tokens travel, to the requests
// it leads to.
func (m *Muxer) mediaPlaylist(dst []byte, query string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.segs) == 0 {
		return dst, false
	}
	ll := m.config.PartDuration > 0
	b := append(dst, "#EXTM3U\n#EXT-X-VERSION:"...)
	b = strconv.AppendInt(b, int64(m.config.Format.Version), 10)
	b = append(b, "\n#EXT-X-TARGETDURATION:"...)
	b = strconv.AppendInt(b, int64(m.target), 10)
	b = append(b, '\n')
	if ll {
		// PART-HOLD-BACK is three part targets, as the specification
		// recommends; it must be at least two.
		b = append(b, "#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,PART-HOLD-BACK="...)
		b = appendSeconds(b, 3*m.config.PartDuration)
		b = append(b, "\n#EXT-X-PART-INF:PART-TARGET="...)
		b = appendSeconds(b, m.config.PartDuration)
		b = append(b, '\n')
	}
	first := m.first()
	b = append(b, "#EXT-X-MEDIA-SEQUENCE:"...)
	b = strconv.AppendUint(b, m.segs[first].msn, 10)
	b = append(b, '\n')
	disc := m.discRemoved
	for _, s := range m.segs[:first] {
		if s.disc {
			disc++
		}
	}
	if disc > 0 {
		b = append(b, "#EXT-X-DISCONTINUITY-SEQUENCE:"...)
		b = strconv.AppendInt(b, int64(disc), 10)
		b = append(b, '\n')
	}
	partsFrom := m.partsFrom(first)
	mapped := -1
	var keyed *epochKey
	for i, s := range m.segs[first:] {
		b = m.appendSegmentHead(b, s, &mapped, &keyed, query)
		if first+i >= partsFrom {
			b = m.appendParts(b, s, query)
		}
		b = append(b, "#EXTINF:"...)
		b = appendSeconds(b, s.dur)
		b = append(b, ",\n"...)
		b = appendQuery(m.segName(b, s.msn), query)
		b = append(b, '\n')
	}
	f := m.frontier()
	if ll && f != nil && f.pubParts > 0 {
		// The open segment's tags go before its first part.
		b = m.appendSegmentHead(b, f, &mapped, &keyed, query)
		b = m.appendParts(b, f, query)
	}
	if m.ended {
		if m.settled() {
			b = append(b, "#EXT-X-ENDLIST\n"...)
		}
		return b, true
	}
	if ll {
		if f == nil || f.pubParts == 0 {
			// The hinted part begins the segment after those listed, and
			// its tags go before the hint, as they would before the part:
			// a player makes the segment to come of the hint (hls.js's
			// fragment hint), with the discontinuity sequence and the
			// initialization section in force there, and keeps what it
			// made of it once the segment is listed. Without them, after
			// new tracks, hls.js appends the new segment's parts after the
			// last initialization section. The key stays the one in force,
			// named again after a new EXT-X-MAP: a segment's key is named
			// once it is encrypted.
			next := segment{disc: m.discNext, init: m.initID, key: keyed}
			if f != nil {
				next.disc, next.init = f.disc, f.init
			}
			b = m.appendSegmentHead(b, &next, &mapped, &keyed, query)
		}
		msn, i := m.hinted()
		b = append(b, "#EXT-X-PRELOAD-HINT:TYPE=PART,URI=\""...)
		b = appendQuery(m.partName(b, msn, i), query)
		b = append(b, "\"\n"...)
	}
	return b, true
}

// partsFrom returns the index in segs of the first segment whose parts the
// playlist lists, len(segs) for none: those within three target durations
// of the end, which is all a player joining at PART-HOLD-BACK needs.
func (m *Muxer) partsFrom(first int) int {
	from := len(m.segs)
	if m.config.PartDuration <= 0 {
		return from
	}
	var tail time.Duration
	for from > first && tail < 3*time.Duration(m.target)*time.Second {
		from--
		tail += m.segs[from].dur
	}
	return from
}

// appendSegmentHead appends the tags before a segment: a discontinuity,
// EXT-X-MAP when its initialization section is not the one before it, and
// EXT-X-KEY when its key is not the one before it. Initialization sections
// stay clear: an EXT-X-MAP after a key has METHOD=NONE before it.
func (m *Muxer) appendSegmentHead(b []byte, s *segment, mapped *int, keyed **epochKey, query string) []byte {
	if s.disc {
		b = append(b, "#EXT-X-DISCONTINUITY\n"...)
	}
	if s.init != 0 && s.init != *mapped {
		if *keyed != nil {
			b = append(b, "#EXT-X-KEY:METHOD=NONE\n"...)
			*keyed = nil
		}
		b = append(b, "#EXT-X-MAP:URI=\""...)
		b = appendQuery(m.initName(b, s.init), query)
		b = append(b, "\"\n"...)
		*mapped = s.init
	}
	if s.key != *keyed {
		if s.key == nil {
			b = append(b, "#EXT-X-KEY:METHOD=NONE\n"...)
		} else {
			b = append(b, "#EXT-X-KEY:METHOD=AES-128,URI=\""...)
			b = append(b, s.key.uri...)
			b = append(b, "\"\n"...)
		}
		*keyed = s.key
	}
	return b
}

func (m *Muxer) appendParts(b []byte, s *segment, query string) []byte {
	for i, p := range s.parts[:s.pubParts] {
		b = append(b, "#EXT-X-PART:DURATION="...)
		b = appendSeconds(b, p.dur)
		b = append(b, ",URI=\""...)
		b = appendQuery(m.partName(b, s.msn, i), query)
		b = append(b, '"')
		if p.independent {
			b = append(b, ",INDEPENDENT=YES"...)
		}
		b = append(b, '\n')
	}
	return b
}

// MultivariantPlaylist appends a multivariant playlist (RFC 8216 section
// 4.4.4) of one variant, the media playlist at mediaURI, to dst, and false
// when no segment is complete yet. BANDWIDTH is the peak bit rate of the
// segments so far, CODECS those of the tracks carried and RESOLUTION the
// video's size, when known.
func (m *Muxer) MultivariantPlaylist(dst []byte, mediaURI string) ([]byte, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.segs) == 0 {
		return dst, false
	}
	b := append(dst, "#EXTM3U\n#EXT-X-VERSION:"...)
	b = strconv.AppendInt(b, int64(m.config.Format.Version), 10)
	b = append(b, "\n#EXT-X-STREAM-INF:BANDWIDTH="...)
	b = strconv.AppendInt(b, max(m.peak, 1), 10)
	if m.codecs != "" {
		b = append(b, ",CODECS=\""...)
		b = append(b, m.codecs...)
		b = append(b, '"')
	}
	if m.width > 0 && m.height > 0 {
		b = append(b, ",RESOLUTION="...)
		b = strconv.AppendInt(b, int64(m.width), 10)
		b = append(b, 'x')
		b = strconv.AppendInt(b, int64(m.height), 10)
	}
	b = append(b, '\n')
	b = append(b, mediaURI...)
	return append(b, '\n'), true
}
