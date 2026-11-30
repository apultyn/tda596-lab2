package mr

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const (
	taskTimeout    = 10 * time.Second
	pollInterval   = 250 * time.Millisecond
	reportInterval = 400 * time.Millisecond
)

type attemptRef struct {
	Job     string
	Worker  string
	Kind    TaskType
	Task    int
	Attempt uint64
}

type taskPoll struct{ Job, Worker string }

type assignment struct {
	attemptRef
	Filename   string
	NReduce    int
	Partitions []mapLocation
}

type mapLocation struct {
	Worker  string
	Address string
	Attempt uint64
}

type attemptReport struct {
	attemptRef
	Stage    string
	Progress float64
	Address  string
	Outcome  string
}

type locationRequest struct {
	attemptRef
	Map      int
	Observed uint64
}

type locationReply struct {
	Active   bool
	Location *mapLocation
}

func newSessionID() (string, error) {
	var id [16]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(id[:]), nil
}

func validSessionID(id string) bool {
	decoded, err := hex.DecodeString(id)
	return err == nil && len(decoded) == 16
}

func peerAddress(address string) bool {
	host, port, err := net.SplitHostPort(address)
	number, portErr := strconv.Atoi(port)
	return err == nil && portErr == nil && host != "" && host != "0.0.0.0" && host != "::" && number > 0 && number <= 65535
}

func endpoint(address, path string, query url.Values) string {
	return (&url.URL{Scheme: "http", Host: address, Path: path, RawQuery: query.Encode()}).String()
}

func controlCall(ctx context.Context, client *http.Client, address, path string, args, reply interface{}) error {
	body, err := json.Marshal(args)
	if err != nil {
		return err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint(address, path, nil), bytes.NewReader(body))
	if err != nil {
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("%s returned %s", path, response.Status)
	}
	return json.NewDecoder(response.Body).Decode(reply)
}

func serveControl(mux *http.ServeMux, path string, handler func(io.Reader) (interface{}, error)) {
	mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		reply, err := handler(http.MaxBytesReader(w, r.Body, 16<<10))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(reply)
	})
}
