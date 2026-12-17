// Package kubetest is a fake Kubernetes API server for tests
// (docs/decisions/scaffold.md, decision 9). It answers, over HTTPS, only
// the calls this repository makes: get, create, update and delete objects,
// list and watch them by name and labels, and a pod's status. Like the
// real server, it refuses an update made from an old copy, keeps the
// resourceVersion of an update that changes nothing, keeps an object
// with finalizers until they are cleared, and starts a watch with every
// matching object. Unlike it, a delete takes effect at once, whatever its
// grace period, and an object whose labels change out of a watch's
// selector is not reported gone to that watch. Production code never
// imports it.
package kubetest

import (
	"bytes"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
)

// object is one stored object, as the JSON the API speaks.
type object = map[string]any

// kindOf gives the kind and API version of a resource this server keeps.
func kindOf(resource string) (kind, apiVersion string, known bool) {
	switch resource {
	case "namespaces":
		return "Namespace", "v1", true
	case "configmaps":
		return "ConfigMap", "v1", true
	case "pods":
		return "Pod", "v1", true
	case "services":
		return "Service", "v1", true
	case "leases":
		return "Lease", "coordination.k8s.io/v1", true
	}
	return "", "", false
}

// Server is a running fake API server. Its zero value is not usable;
// Start makes one.
type Server struct {
	http *httptest.Server

	lock sync.Mutex
	// version is the last resourceVersion given out: every change takes
	// the next one, across every resource, as in the real server.
	version int
	// objects holds each resource's objects by namespace/name.
	objects map[string]map[string]object
	// history keeps every change, so a watch from a version replays what
	// came after it.
	history []event
	// changed wakes the watches: it is closed and replaced at each change.
	changed chan struct{}
}

type event struct {
	resource string
	kind     string // ADDED, MODIFIED or DELETED
	version  int
	object   object
}

// Start starts a server on a free port of this machine.
func Start() *Server {
	s := &Server{objects: map[string]map[string]object{}, changed: make(chan struct{})}
	s.http = httptest.NewTLSServer(http.HandlerFunc(s.serve))
	return s
}

// Config reaches the server over TLS, trusting its certificate, with no
// credentials, and without client-go's limit of 5 requests a second,
// which would slow tests that set up many changes.
func (s *Server) Config() *rest.Config {
	authority := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.http.Certificate().Raw})
	return &rest.Config{Host: s.http.URL, QPS: -1, TLSClientConfig: rest.TLSClientConfig{CAData: authority}}
}

// Close stops the server and ends every watch.
func (s *Server) Close() { s.http.CloseClientConnections(); s.http.Close() }

// where is what a request's path names.
type where struct {
	resource, namespace, name string
	status                    bool
}

// parse reads /api/v1/[namespaces/NS/]RESOURCE[/NAME[/status]] and
// /apis/GROUP/VERSION/namespaces/NS/RESOURCE[/NAME].
func parse(path string) (where, bool) {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	switch {
	case len(parts) >= 2 && parts[0] == "api" && parts[1] == "v1":
		parts = parts[2:]
	case len(parts) >= 3 && parts[0] == "apis":
		parts = parts[3:]
	default:
		return where{}, false
	}
	var w where
	if len(parts) >= 3 && parts[0] == "namespaces" {
		w.namespace, parts = parts[1], parts[2:]
	}
	if len(parts) == 0 || len(parts) > 3 {
		return where{}, false
	}
	w.resource = parts[0]
	if len(parts) >= 2 {
		w.name = parts[1]
	}
	if len(parts) == 3 {
		w.status = parts[2] == "status"
		if !w.status {
			return where{}, false
		}
	}
	_, _, known := kindOf(w.resource)
	return w, known
}

func (s *Server) serve(writer http.ResponseWriter, request *http.Request) {
	w, ok := parse(request.URL.Path)
	switch {
	case !ok:
		fail(writer, http.StatusNotFound, "NotFound", "no such resource: "+request.URL.Path)
	case w.name == "" && request.Method == http.MethodGet && request.URL.Query().Get("watch") == "true":
		s.watch(writer, request, w)
	case w.name == "" && request.Method == http.MethodGet:
		s.list(writer, request, w)
	case w.name == "" && request.Method == http.MethodPost:
		s.create(writer, request, w)
	case w.name != "" && request.Method == http.MethodGet:
		s.get(writer, w)
	case w.name != "" && request.Method == http.MethodPut:
		s.update(writer, request, w)
	case w.name != "" && request.Method == http.MethodDelete:
		s.remove(writer, w)
	default:
		fail(writer, http.StatusMethodNotAllowed, "MethodNotAllowed", request.Method+" "+request.URL.Path)
	}
}

func (s *Server) get(writer http.ResponseWriter, w where) {
	s.lock.Lock()
	found, ok := s.objects[w.resource][key(w.namespace, w.name)]
	s.lock.Unlock()
	if !ok {
		fail(writer, http.StatusNotFound, "NotFound", w.resource+" "+w.name+" not found")
		return
	}
	reply(writer, http.StatusOK, found)
}

func (s *Server) list(writer http.ResponseWriter, request *http.Request, w where) {
	match, ok := selector(writer, request, w)
	if !ok {
		return
	}
	s.lock.Lock()
	items := s.matching(w.resource, match)
	version := s.version
	s.lock.Unlock()
	kind, apiVersion, _ := kindOf(w.resource)
	reply(writer, http.StatusOK, object{
		"kind": kind + "List", "apiVersion": apiVersion,
		"metadata": object{"resourceVersion": strconv.Itoa(version)},
		"items":    items,
	})
}

func (s *Server) create(writer http.ResponseWriter, request *http.Request, w where) {
	made, ok := decode(writer, request)
	if !ok {
		return
	}
	meta := metadata(made)
	w.name, _ = meta["name"].(string)
	s.lock.Lock()
	defer s.lock.Unlock()
	if _, exists := s.objects[w.resource][key(w.namespace, w.name)]; exists {
		fail(writer, http.StatusConflict, "AlreadyExists", w.resource+" "+w.name+" already exists")
		return
	}
	made["kind"], made["apiVersion"], _ = kindOf(w.resource)
	if w.namespace != "" {
		meta["namespace"] = w.namespace
	}
	meta["uid"] = "uid-" + strconv.Itoa(s.version+1)
	meta["creationTimestamp"] = time.Now().UTC().Format(time.RFC3339)
	s.store(w, made, "ADDED")
	reply(writer, http.StatusCreated, made)
}

func (s *Server) update(writer http.ResponseWriter, request *http.Request, w where) {
	sent, ok := decode(writer, request)
	if !ok {
		return
	}
	s.lock.Lock()
	defer s.lock.Unlock()
	stored, exists := s.objects[w.resource][key(w.namespace, w.name)]
	if !exists {
		fail(writer, http.StatusNotFound, "NotFound", w.resource+" "+w.name+" not found")
		return
	}
	// An update names the version it was made from; an older one than
	// stored is refused, which is the compare-and-swap the store relies on.
	if from, _ := metadata(sent)["resourceVersion"].(string); from != "" && from != metadata(stored)["resourceVersion"] {
		fail(writer, http.StatusConflict, "Conflict", w.resource+" "+w.name+" changed since it was read")
		return
	}
	// The status is changed only through /status, and the rest only
	// without it, as for a pod.
	next := sent
	if w.status {
		next = clone(stored)
		next["status"] = sent["status"]
	} else if status, has := stored["status"]; has {
		next["status"] = status
	}
	for _, field := range []string{"kind", "apiVersion"} {
		next[field] = stored[field]
	}
	meta, was := metadata(next), metadata(stored)
	for _, field := range []string{"namespace", "uid", "creationTimestamp", "deletionTimestamp"} {
		if value, has := was[field]; has {
			meta[field] = value
		}
	}
	if meta["deletionTimestamp"] != nil && len(finalizers(next)) == 0 {
		s.drop(w, next)
		reply(writer, http.StatusOK, next)
		return
	}
	// An update that changes nothing is no write, as on the real server:
	// the object keeps its resourceVersion and no watch hears of it.
	meta["resourceVersion"] = was["resourceVersion"]
	if reflect.DeepEqual(next, stored) {
		reply(writer, http.StatusOK, stored)
		return
	}
	s.store(w, next, "MODIFIED")
	reply(writer, http.StatusOK, next)
}

// remove deletes at once, as for a grace period of 0, unless finalizers
// keep the object: then it is only marked, until they are cleared.
func (s *Server) remove(writer http.ResponseWriter, w where) {
	s.lock.Lock()
	defer s.lock.Unlock()
	stored, exists := s.objects[w.resource][key(w.namespace, w.name)]
	if !exists {
		fail(writer, http.StatusNotFound, "NotFound", w.resource+" "+w.name+" not found")
		return
	}
	if len(finalizers(stored)) > 0 {
		marked := clone(stored)
		metadata(marked)["deletionTimestamp"] = time.Now().UTC().Format(time.RFC3339)
		s.store(w, marked, "MODIFIED")
		reply(writer, http.StatusOK, marked)
		return
	}
	s.drop(w, stored)
	reply(writer, http.StatusOK, object{"kind": "Status", "apiVersion": "v1", "metadata": object{}, "status": "Success"})
}

// store keeps an object at the next version and tells the watches. The
// caller holds the lock.
func (s *Server) store(w where, stored object, kind string) {
	s.version++
	metadata(stored)["resourceVersion"] = strconv.Itoa(s.version)
	if s.objects[w.resource] == nil {
		s.objects[w.resource] = map[string]object{}
	}
	s.objects[w.resource][key(w.namespace, w.name)] = stored
	s.tell(w.resource, kind, stored)
}

// drop deletes an object and tells the watches. The caller holds the lock.
func (s *Server) drop(w where, gone object) {
	s.version++
	gone = clone(gone)
	metadata(gone)["resourceVersion"] = strconv.Itoa(s.version)
	delete(s.objects[w.resource], key(w.namespace, w.name))
	s.tell(w.resource, "DELETED", gone)
}

func (s *Server) tell(resource, kind string, changed object) {
	s.history = append(s.history, event{resource: resource, kind: kind, version: s.version, object: clone(changed)})
	close(s.changed)
	s.changed = make(chan struct{})
}

// watch streams, one JSON event a line: every matching object and a
// bookmark first when asked to (as client-go's informers ask), else what
// changed after the version asked for; then each change, until the
// client goes or the server closes.
func (s *Server) watch(writer http.ResponseWriter, request *http.Request, w where) {
	match, ok := selector(writer, request, w)
	if !ok {
		return
	}
	query := request.URL.Query()
	from, _ := strconv.Atoi(query.Get("resourceVersion"))
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(http.StatusOK)
	flusher, _ := writer.(http.Flusher)
	send := func(kind string, sent object) {
		write(writer, object{"type": kind, "object": sent})
		flusher.Flush()
	}
	s.lock.Lock()
	seen := s.version
	if query.Get("sendInitialEvents") == "true" {
		for _, item := range s.matching(w.resource, match) {
			send("ADDED", item)
		}
		kind, apiVersion, _ := kindOf(w.resource)
		send("BOOKMARK", object{"kind": kind, "apiVersion": apiVersion, "metadata": object{
			"resourceVersion": strconv.Itoa(seen),
			"annotations":     object{"k8s.io/initial-events-end": "true"},
		}})
	} else {
		seen = from
	}
	for {
		for _, e := range s.history {
			if e.version > seen && e.resource == w.resource && match(e.object) {
				send(e.kind, e.object)
			}
		}
		seen = s.version
		wake := s.changed
		s.lock.Unlock()
		select {
		case <-request.Context().Done():
			return
		case <-wake:
		}
		s.lock.Lock()
	}
}

// matching lists, sorted by name, the objects of resource that match.
// The caller holds the lock.
func (s *Server) matching(resource string, match func(object) bool) []object {
	items := []object{}
	for _, item := range s.objects[resource] {
		if match(item) {
			items = append(items, item)
		}
	}
	slices.SortFunc(items, func(a, b object) int {
		return strings.Compare(key(metadata(a)["namespace"], metadata(a)["name"]), key(metadata(b)["namespace"], metadata(b)["name"]))
	})
	return items
}

// selector reads a request's namespace, labelSelector and fieldSelector
// (metadata.name and metadata.namespace) as one test of an object.
func selector(writer http.ResponseWriter, request *http.Request, w where) (func(object) bool, bool) {
	query := request.URL.Query()
	byLabels, err := labels.Parse(query.Get("labelSelector"))
	if err != nil {
		fail(writer, http.StatusBadRequest, "BadRequest", err.Error())
		return nil, false
	}
	byFields, err := fields.ParseSelector(query.Get("fieldSelector"))
	if err != nil {
		fail(writer, http.StatusBadRequest, "BadRequest", err.Error())
		return nil, false
	}
	return func(item object) bool {
		meta := metadata(item)
		namespace, _ := meta["namespace"].(string)
		name, _ := meta["name"].(string)
		set := labels.Set{}
		for label, value := range asObject(meta["labels"]) {
			set[label], _ = value.(string)
		}
		return (w.namespace == "" || namespace == w.namespace) && byLabels.Matches(set) &&
			byFields.Matches(fields.Set{"metadata.name": name, "metadata.namespace": namespace})
	}, true
}

// decode reads a request's object, sent as JSON or as Kubernetes'
// protobuf, which client-go sends by default, into the JSON form.
func decode(writer http.ResponseWriter, request *http.Request) (object, bool) {
	body, err := io.ReadAll(request.Body)
	var typed runtime.Object
	if err == nil {
		typed, _, err = scheme.Codecs.UniversalDeserializer().Decode(body, nil, nil)
	}
	if err != nil {
		fail(writer, http.StatusBadRequest, "BadRequest", err.Error())
		return nil, false
	}
	var data bytes.Buffer
	write(&data, typed)
	var sent object
	_ = json.Unmarshal(data.Bytes(), &sent)
	return sent, true
}

func reply(writer http.ResponseWriter, status int, sent object) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	write(writer, sent)
}

// write puts value as one line of JSON. It says whether that worked: a
// value read from JSON always encodes, and a client that went away ends
// its request, so no caller needs to act on a failure.
func write(to io.Writer, value any) (written bool) {
	return json.NewEncoder(to).Encode(value) == nil
}

// fail answers with a Status, the API's error, so client-go reads its
// reason as the real server's.
func fail(writer http.ResponseWriter, status int, reason, message string) {
	reply(writer, status, object{
		"kind": "Status", "apiVersion": "v1", "metadata": object{},
		"status": "Failure", "reason": reason, "message": message, "code": status,
	})
}

// metadata gives an object's metadata. Every object here has one: decode
// reads each through its Kubernetes type, whose JSON always holds it.
func metadata(item object) object {
	meta, _ := item["metadata"].(object)
	return meta
}

func finalizers(item object) []any {
	list, _ := metadata(item)["finalizers"].([]any)
	return list
}

func asObject(value any) object {
	found, _ := value.(object)
	return found
}

// key names an object by namespace/name.
func key(namespace, name any) string {
	ns, _ := namespace.(string)
	n, _ := name.(string)
	return ns + "/" + n
}

// clone copies an object through JSON, so no change shares its maps.
func clone(item object) object {
	var data bytes.Buffer
	write(&data, item)
	var copied object
	_ = json.Unmarshal(data.Bytes(), &copied)
	return copied
}
