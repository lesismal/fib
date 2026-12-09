package bittorrent

import (
	"errors"
	"fmt"

	"github.com/lesismal/fib/bittorrent/bencode"
	"github.com/lesismal/fib/bittorrent/dht"
)

// dhtStateVersion is the version of the DHT state Client.DHTState writes;
// a state of a newer one is refused.
const dhtStateVersion = 1

// ErrDHTState is the Err of the EventError that reports Config.DHTState
// that was not used: not valid, or of a newer version. The DHT nodes then
// bootstrap as without it, from Config.DHT.Routers.
var ErrDHTState = errors.New("bittorrent: DHT state not used")

// dhtStateBlob is a client's DHT state as it is bencoded: the state of
// each node, which bencodes as dht.State does, under a version.
type dhtStateBlob struct {
	Version int64  `bencode:"fib dht state"`
	V4      []byte `bencode:"v4,omitempty"`
	V6      []byte `bencode:"v6,omitempty"`
}

// DHTState returns the state of the client's DHT nodes, for
// Config.DHTState on the next start: the ID each node has, and the nodes
// of its routing table (dht.State), for the IPv4 and the IPv6 node, in a
// small, versioned bencoded dictionary. It is nil when the DHT is
// disabled.
//
// The state is the caller's to keep, as fast resume data is: save it while
// the client runs, or after Client.Close, and pass it to the next client.
// That client takes the IDs and bootstraps from the saved nodes in place
// of the routers, so a restart needs neither the routers nor the time
// their lookups take.
func (c *Client) DHTState() ([]byte, error) {
	var b dhtStateBlob
	b.Version = dhtStateVersion
	save := func(n *dht.Node) ([]byte, error) {
		if n == nil {
			return nil, nil
		}
		return n.State().MarshalBencode()
	}
	var err error
	if b.V4, err = save(c.dht4); err != nil {
		return nil, err
	}
	if b.V6, err = save(c.dht6); err != nil {
		return nil, err
	}
	if b.V4 == nil && b.V6 == nil {
		return nil, nil
	}
	return bencode.Marshal(&b)
}

// decodeDHTState decodes a state for the nodes: nil states when there is
// none, an error when it cannot be used.
func decodeDHTState(data []byte) (v4, v6 *dht.State, err error) {
	if len(data) == 0 {
		return nil, nil, nil
	}
	var b dhtStateBlob
	if err := bencode.Unmarshal(data, &b); err != nil {
		return nil, nil, err
	}
	switch {
	case b.Version <= 0:
		return nil, nil, errors.New("not DHT state")
	case b.Version > dhtStateVersion:
		return nil, nil, fmt.Errorf("version %d, newer than %d", b.Version, dhtStateVersion)
	}
	decode := func(family string, data []byte) (*dht.State, error) {
		if len(data) == 0 {
			return nil, nil
		}
		st := &dht.State{}
		if err := st.UnmarshalBencode(data); err != nil {
			return nil, fmt.Errorf("%s: %v", family, err)
		}
		return st, nil
	}
	if v4, err = decode("IPv4", b.V4); err != nil {
		return nil, nil, err
	}
	if v6, err = decode("IPv6", b.V6); err != nil {
		return nil, nil, err
	}
	return v4, v6, nil
}
