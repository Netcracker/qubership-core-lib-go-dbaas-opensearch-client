package osdbaas

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/ioutil"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dbaasbase "github.com/netcracker/qubership-core-lib-go-dbaas-base-client/v3"
	"github.com/netcracker/qubership-core-lib-go-dbaas-base-client/v3/cache"
	basemodel "github.com/netcracker/qubership-core-lib-go-dbaas-base-client/v3/model"
	"github.com/netcracker/qubership-core-lib-go-dbaas-base-client/v3/model/rest"
	. "github.com/netcracker/qubership-core-lib-go-dbaas-base-client/v3/testutils"
	"github.com/netcracker/qubership-core-lib-go-dbaas-opensearch-client/v6/api/testdata"
	. "github.com/netcracker/qubership-core-lib-go-dbaas-opensearch-client/v6/model"
	"github.com/netcracker/qubership-core-lib-go/v3/context-propagation/baseproviders/tenant"
	"github.com/opensearch-project/opensearch-go/v5"
	"github.com/opensearch-project/opensearch-go/v5/opensearchapi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	opensearchPort  = "9200"
	opensearchImage = "opensearchproject/opensearch:2.11.1"

	adminPassword = "admin"
	wrongPassword = "admin123"

	statusCreated = 201
)

func TestKeepRequestsOnDbaasEndpoint(t *testing.T) {
	cfg := &opensearch.Config{}
	keepRequestsOnDbaasEndpoint(cfg)
	require.NotNil(t, cfg.DiscoverNodesOnStart)
	assert.False(t, *cfg.DiscoverNodesOnStart)
	assert.Negative(t, cfg.DiscoverNodesInterval)

	enabled := true
	explicit := &opensearch.Config{
		DiscoverNodesOnStart:  &enabled,
		DiscoverNodesInterval: time.Minute,
	}
	keepRequestsOnDbaasEndpoint(explicit)
	assert.True(t, *explicit.DiscoverNodesOnStart)
	assert.Equal(t, time.Minute, explicit.DiscoverNodesInterval)
}

type idleClosingTransport struct {
	closed chan struct{}
}

func (t *idleClosingTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusUnauthorized,
		Status:     "401 Unauthorized",
		Body:       io.NopCloser(strings.NewReader(`{}`)),
		Header:     make(http.Header),
		Request:    r,
	}, nil
}

func (t *idleClosingTransport) CloseIdleConnections() {
	select {
	case <-t.closed:
	default:
		close(t.closed)
	}
}

type passwordSource struct{}

func (passwordSource) GetOrCreateDb(context.Context, string, map[string]interface{}, rest.BaseDbParams) (*basemodel.LogicalDb, error) {
	return nil, errors.New("not used")
}

func (passwordSource) GetConnection(context.Context, string, map[string]interface{}, rest.BaseDbParams) (map[string]interface{}, error) {
	return map[string]interface{}{"password": "new-secret"}, nil
}

func TestClosePreviousOpensearchClient(t *testing.T) {
	closePreviousOpensearchClient(nil)

	orig := closeOpensearchClient
	t.Cleanup(func() { closeOpensearchClient = orig })
	closeOpensearchClient = func(*opensearchapi.Client) error {
		return errors.New("stop")
	}
	closePreviousOpensearchClient(&opensearchapi.Client{})
}

func TestGetClient_RestoresPreviousClientWhenRefreshFails(t *testing.T) {
	transport := &idleClosingTransport{closed: make(chan struct{})}
	cfg := &opensearch.Config{
		Addresses:    []string{"http://127.0.0.1:9"},
		DisableRetry: true,
		Transport:    transport,
	}
	previous, err := opensearchapi.NewClient(opensearchapi.Config{Client: *cfg})
	require.NoError(t, err)
	t.Cleanup(func() { _ = previous.Close() })

	staticClassifier := map[string]interface{}{"scope": "service"}
	classifierFn := func(ctx context.Context) map[string]interface{} { return staticClassifier }
	key := cache.NewKey(DB_TYPE, classifierFn(context.Background()))
	cached := &osCache{
		client:               previous,
		connectionProperties: map[string]interface{}{"resourcePrefix": "test"},
	}
	cfg.Addresses = []string{"http://["}
	impl := &OpensearchClientImpl{
		osClientImpl: &osClientImpl{
			dbaasClient: passwordSource{},
			opensearchCache: &cache.DbaaSCache{
				LogicalDbCache: map[cache.Key]interface{}{key: cached},
			},
			params:   DbParams{Classifier: classifierFn},
			osConfig: cfg,
		},
	}

	client, err := impl.GetClient(context.Background())
	require.Error(t, err)
	assert.Nil(t, client)
	assert.Same(t, previous, cached.client)
}

func TestGetClient_ClosesPreviousTransportAfterPasswordRefresh(t *testing.T) {
	closed := make(chan struct{})
	transport := &idleClosingTransport{closed: closed}
	cfg := &opensearch.Config{
		Addresses:    []string{"http://127.0.0.1:9"},
		DisableRetry: true,
		Transport:    transport,
	}
	previous, err := opensearchapi.NewClient(opensearchapi.Config{Client: *cfg})
	require.NoError(t, err)

	staticClassifier := map[string]interface{}{"scope": "service"}
	classifierFn := func(ctx context.Context) map[string]interface{} { return staticClassifier }
	key := cache.NewKey(DB_TYPE, classifierFn(context.Background()))
	cached := &osCache{
		client:               previous,
		connectionProperties: map[string]interface{}{"resourcePrefix": "test"},
	}
	impl := &OpensearchClientImpl{
		osClientImpl: &osClientImpl{
			dbaasClient: passwordSource{},
			opensearchCache: &cache.DbaaSCache{
				LogicalDbCache: map[cache.Key]interface{}{key: cached},
			},
			params:   DbParams{Classifier: classifierFn},
			osConfig: cfg,
		},
	}

	client, err := impl.GetClient(context.Background())
	require.NoError(t, err)
	require.NotSame(t, previous, client)
	t.Cleanup(func() { _ = client.Close() })
	assert.Equal(t, "new-secret", cfg.Password)

	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("previous transport was not stopped")
	}
}

type barrierTransport struct {
	trips atomic.Int32
	need  int32
	both  chan struct{}
	once  sync.Once
}

func (b *barrierTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if b.trips.Add(1) >= b.need {
		b.once.Do(func() { close(b.both) })
	}
	<-b.both
	return &http.Response{
		StatusCode: http.StatusUnauthorized,
		Status:     "401 Unauthorized",
		Body:       io.NopCloser(strings.NewReader(`{}`)),
		Header:     make(http.Header),
		Request:    r,
	}, nil
}

func (b *barrierTransport) CloseIdleConnections() {}

type gatingPassword struct {
	calls   atomic.Int32
	entered chan struct{}
	release chan struct{}
}

func (gatingPassword) GetOrCreateDb(context.Context, string, map[string]interface{}, rest.BaseDbParams) (*basemodel.LogicalDb, error) {
	return nil, errors.New("not used")
}

func (g *gatingPassword) GetConnection(context.Context, string, map[string]interface{}, rest.BaseDbParams) (map[string]interface{}, error) {
	if g.calls.Add(1) == 1 {
		close(g.entered)
		<-g.release
	}
	return map[string]interface{}{"password": "new-secret"}, nil
}

func TestGetClient_SerializesPasswordRefresh(t *testing.T) {
	disabled := false
	transport := &barrierTransport{need: 2, both: make(chan struct{})}
	cfg := &opensearch.Config{
		Addresses:             []string{"http://127.0.0.1:9"},
		DisableRetry:          true,
		Transport:             transport,
		DiscoverNodesOnStart:  &disabled,
		DiscoverNodesInterval: -1,
	}
	previous, err := opensearchapi.NewClient(opensearchapi.Config{Client: *cfg})
	require.NoError(t, err)
	t.Cleanup(func() { _ = previous.Close() })

	passwords := &gatingPassword{entered: make(chan struct{}), release: make(chan struct{})}
	staticClassifier := map[string]interface{}{"scope": "service"}
	classifierFn := func(ctx context.Context) map[string]interface{} { return staticClassifier }
	key := cache.NewKey(DB_TYPE, classifierFn(context.Background()))
	cached := &osCache{
		client:               previous,
		connectionProperties: map[string]interface{}{"resourcePrefix": "test"},
	}
	impl := &OpensearchClientImpl{
		osClientImpl: &osClientImpl{
			dbaasClient: passwords,
			opensearchCache: &cache.DbaaSCache{
				LogicalDbCache: map[cache.Key]interface{}{key: cached},
			},
			params:   DbParams{Classifier: classifierFn},
			osConfig: cfg,
		},
	}

	type result struct {
		client *opensearchapi.Client
		err    error
	}
	results := make(chan result, 2)
	for i := 0; i < 2; i++ {
		go func() {
			client, err := impl.GetClient(context.Background())
			results <- result{client, err}
		}()
	}

	<-passwords.entered
	deadline := time.Now().Add(150 * time.Millisecond)
	for time.Now().Before(deadline) {
		require.Equal(t, int32(1), passwords.calls.Load())
		time.Sleep(5 * time.Millisecond)
	}
	close(passwords.release)

	first := <-results
	second := <-results
	require.NoError(t, first.err)
	require.NoError(t, second.err)
	require.Same(t, first.client, second.client)
	require.Equal(t, int32(1), passwords.calls.Load())
	t.Cleanup(func() { _ = first.client.Close() })
}

func (suite *DatabaseTestSuite) TestOsClient_GetConnection_ConnectionError() {
	ctx := context.Background()

	AddHandler(Contains(createDatabaseV3), func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusOK)
		jsonString := osDbaasResponseHandler("localhost:65000", adminPassword)
		writer.Write(jsonString)
	})

	params := DbParams{Classifier: ServiceClassifier, BaseDbParams: rest.BaseDbParams{}}
	osClient := &osClientImpl{
		osConfig:        &opensearch.Config{},
		params:          params,
		opensearchCache: &cache.DbaaSCache{LogicalDbCache: make(map[cache.Key]interface{})},
		dbaasClient:     dbaasbase.NewDbaasClient(),
	}

	impl := &OpensearchClientImpl{
		osClientImpl: osClient,
	}

	transport, err := impl.GetClient(ctx)
	assert.NotNil(suite.T(), err)
	assert.Nil(suite.T(), transport)
}

func (suite *DatabaseTestSuite) TestOsClient_UpdatePrefix_ServiceClassifier() {
	classifier := ServiceClassifier(context.Background())

	prefix := "a-{tenantId}-test"
	updatedPrefix := updateNamePrefix(classifier, prefix)
	assert.Equal(suite.T(), "a-{tenantId}-test", updatedPrefix)
}

func (suite *DatabaseTestSuite) TestOsClient_UpdatePrefix_TenantClassifier() {
	ctx := context.WithValue(context.Background(), "Tenant-Context", tenant.NewTenantContextObject("123"))
	classifier := TenantClassifier(ctx)

	prefix := "a-{tenantId}-test"
	updatedPrefix := updateNamePrefix(classifier, prefix)
	assert.Equal(suite.T(), "a-123-test", updatedPrefix)
}

func (suite *DatabaseTestSuite) TestOsClient_GetConnection_NewClient() {
	suite.T().Skip()
	ctx := context.Background()
	commonIdentifier := "os-test-container-network"
	network := prepareNetwork(suite.T(), ctx, commonIdentifier)
	port, osContainer := prepareTestContainer(suite.T(), ctx, commonIdentifier)
	defer func() {
		err := osContainer.Terminate(ctx)
		if err != nil {
			suite.T().Fatal(err)
		}
		err = network.Remove(ctx)
		if err != nil {
			suite.T().Fatal(err)
		}
	}()
	addr, err := osContainer.PortEndpoint(ctx, port, "")
	if err != nil {
		suite.T().Fatal(err)
	}

	AddHandler(Contains(createDatabaseV3), func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusOK)
		jsonString := osDbaasResponseHandler(addr, adminPassword)
		writer.Write(jsonString)
	})

	params := DbParams{Classifier: ServiceClassifier, BaseDbParams: rest.BaseDbParams{}}
	config := opensearch.Config{}
	config.Transport = &http.Transport{
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: true,
		},
	}
	osClient := osClientImpl{
		osConfig:        &config,
		params:          params,
		opensearchCache: &cache.DbaaSCache{LogicalDbCache: make(map[cache.Key]interface{})},
		dbaasClient:     dbaasbase.NewDbaasClient(),
	}
	time.Sleep(3 * time.Second)
	impl := &OpensearchClientImpl{
		osClientImpl: &osClient,
	}

	// check that connection allows storing and getting info from db
	suite.checkConnectionIsWorking(impl, ctx)
}

func (suite *DatabaseTestSuite) TestOsClient_GetConnection_UpdatePassword() {
	suite.T().Skip()
	ctx := context.Background()
	commonIdentifier := "os-test-container-network"
	network := prepareNetwork(suite.T(), ctx, commonIdentifier)
	port, osContainer := prepareTestContainer(suite.T(), ctx, commonIdentifier)
	defer func() {
		err := osContainer.Terminate(ctx)
		if err != nil {
			suite.T().Fatal(err)
		}
		err = network.Remove(ctx)
		if err != nil {
			suite.T().Fatal(err)
		}
	}()
	addr, err := osContainer.PortEndpoint(ctx, port, "")
	if err != nil {
		suite.T().Fatal(err)
	}

	// create database with wrong password
	AddHandler(matches(createDatabaseV3), func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusOK)
		jsonString := osDbaasResponseHandler(addr, wrongPassword)
		writer.Write(jsonString)
	})
	// update right password
	AddHandler(matches(getDatabaseV3), func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusOK)
		jsonString := osDbaasResponseHandler(addr, adminPassword)
		writer.Write(jsonString)
	})
	AddHandler(matches(getDatabaseV3), func(writer http.ResponseWriter, request *http.Request) {
		writer.WriteHeader(http.StatusNotFound)
	})
	config := &opensearch.Config{}
	config.Transport = &http.Transport{
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: true,
		},
	}
	params := DbParams{Classifier: ServiceClassifier, BaseDbParams: rest.BaseDbParams{}}
	osClient := &osClientImpl{
		osConfig:        config,
		params:          params,
		opensearchCache: &cache.DbaaSCache{LogicalDbCache: make(map[cache.Key]interface{})},
		dbaasClient:     dbaasbase.NewDbaasClient(),
	}
	time.Sleep(3 * time.Second)
	impl := &OpensearchClientImpl{
		osClientImpl: osClient,
	}

	// check that connection allows storing and getting info from db
	suite.checkConnectionIsWorking(impl, ctx)
}

func matches(submatch string) func(string) bool {
	return func(path string) bool {
		return strings.EqualFold(path, submatch)
	}
}

func osDbaasResponseHandler(address string, password string) []byte {
	url := fmt.Sprintf("https://%s", address)
	connectionProperties := map[string]interface{}{
		"username":       "admin",
		"password":       password,
		"url":            url,
		"resourcePrefix": testPrefix,
	}
	dbResponse := basemodel.LogicalDb{
		Id:                   "123",
		ConnectionProperties: connectionProperties,
	}
	jsonResponse, _ := json.Marshal(dbResponse)
	return jsonResponse
}

func prepareTestContainer(t *testing.T, ctx context.Context, identifier string) (string, testcontainers.Container) {
	os.Setenv("TESTCONTAINERS_RYUK_DISABLED", "true")

	env := map[string]string{
		"discovery.type":               "single-node",
		"DISABLE_INSTALL_DEMO_CONFIG":  "true",
		"network.host":                 "0.0.0.0",
		"TESTCONTAINERS_RYUK_DISABLED": "true",
	}
	absPathAdmin, err := filepath.Abs("./testdata/admin.pem")
	absPathAdminKey, err := filepath.Abs("./testdata/admin-key.pem")
	absPathAdminRoot, err := filepath.Abs("./testdata/admin-root-ca.pem")
	absPathTransport, err := filepath.Abs("./testdata/transport-crt.pem")
	absPathTransportKey, err := filepath.Abs("./testdata/transport-key.pem")
	absPathTransportRoot, err := filepath.Abs("./testdata/transport-root-ca.pem")
	absPathCustomOs, err := filepath.Abs("./testdata/custom-opensearch.yml")
	port := opensearchPort
	req := testcontainers.ContainerRequest{
		Image:        opensearchImage,
		ExposedPorts: []string{port},
		Env:          env,
		Mounts: testcontainers.Mounts(
			testcontainers.BindMount(absPathAdmin, "/usr/share/opensearch/config/admin.pem"),
			testcontainers.BindMount(absPathAdminKey, "/usr/share/opensearch/config/admin-key.pem"),
			testcontainers.BindMount(absPathAdminRoot, "/usr/share/opensearch/config/admin-root-ca.pem"),
			testcontainers.BindMount(absPathTransport, "/usr/share/opensearch/config/transport-crt.pem"),
			testcontainers.BindMount(absPathTransportKey, "/usr/share/opensearch/config/transport-key.pem"),
			testcontainers.BindMount(absPathTransportRoot, "/usr/share/opensearch/config/transport-root-ca.pem"),
			testcontainers.BindMount(absPathCustomOs, "/usr/share/opensearch/config/opensearch.yml"),
		),
		Networks:    []string{identifier},
		NetworkMode: "bridge",
		WaitingFor:  wait.ForListeningPort(port).WithStartupTimeout(120 * time.Second),
	}
	osContainer, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: req,
		Started:          true,
	})
	if err != nil {
		t.Error(err)
	}

	os.Unsetenv("TESTCONTAINERS_RYUK_DISABLED")

	return port, osContainer
}

func prepareNetwork(t *testing.T, ctx context.Context, commonIdentifier string) testcontainers.Network {
	network, networkErr := testcontainers.GenericNetwork(ctx, testcontainers.GenericNetworkRequest{
		NetworkRequest: testcontainers.NetworkRequest{
			CheckDuplicate: false,
			Name:           commonIdentifier,
			Driver:         "bridge",
			SkipReaper:     true,
		},
	})
	if networkErr != nil {
		t.Error(networkErr)
	}
	return network
}

func (suite *DatabaseTestSuite) checkConnectionIsWorking(client OpensearchClient, ctx context.Context) {
	prefix, err := client.GetPrefix(ctx)
	assert.Nil(suite.T(), err)
	indexName := "database_test"
	docId := "1"
	document := suite.createSampleDocument()
	req := opensearchapi.CreateReq{
		Index: prefix + "_" + indexName,
		ID:    docId,
		Body:  document,
	}
	transport, err := client.GetClient(ctx)
	assert.Nil(suite.T(), err)
	createResponse, err := transport.Document.Create(ctx, req)
	rawResp := createResponse.Inspect().Response
	assert.Nil(suite.T(), err)
	assert.NotNil(suite.T(), createResponse)
	assert.Equal(suite.T(), statusCreated, rawResp.StatusCode)
	time.Sleep(time.Second)

	getReq := opensearchapi.GetReq{
		Index: prefix + "_" + indexName,
		ID:    docId,
	}
	getResponse, err := transport.Document.Get(ctx, getReq)
	assert.Nil(suite.T(), err)
	assert.NotNil(suite.T(), getResponse)
	getData, err := ioutil.ReadAll(getResponse.Inspect().Response.Body)
	assert.Nil(suite.T(), err)
	var getParsedBody testdata.GetResponse
	err = json.Unmarshal(getData, &getParsedBody)
	assert.Nil(suite.T(), err)
	assert.Equal(suite.T(), statusOk, getResponse.Inspect().Response.StatusCode)
	assert.True(suite.T(), getParsedBody.Found)

	deleteReq := opensearchapi.DeleteReq{
		Index: prefix + "_" + indexName,
		ID:    docId,
	}
	deleteResponse, err := transport.Document.Delete(ctx, deleteReq)
	assert.Nil(suite.T(), err)
	assert.NotNil(suite.T(), deleteResponse)
	assert.Equal(suite.T(), statusOk, deleteResponse.Inspect().Response.StatusCode)
}

func (suite *DatabaseTestSuite) createSampleDocument() *strings.Reader {
	return strings.NewReader(`{
        "title": "Moneyball",
        "director": "Bennett Miller",
        "year": 2011
    }`)
}

// TestGetClient_RespectsContextCancellation verifies that GetClient returns when
// the caller's context is cancelled, proving that the context is propagated all the
// way through the public API down to the blocking HTTP request inside isPasswordValid.
func (suite *DatabaseTestSuite) TestGetClient_RespectsContextCancellation() {
	done := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		<-done
	}))
	defer server.Close()
	defer close(done)

	cfg := opensearch.Config{Addresses: []string{server.URL}}
	osapiClient, err := opensearchapi.NewClient(opensearchapi.Config{Client: cfg})
	require.NoError(suite.T(), err)

	cached := &osCache{
		client:               osapiClient,
		connectionProperties: map[string]interface{}{"resourcePrefix": "test"},
	}

	staticClassifier := map[string]interface{}{"scope": "service"}
	classifierFn := func(ctx context.Context) map[string]interface{} { return staticClassifier }
	key := cache.NewKey(DB_TYPE, classifierFn(context.Background()))

	impl := &OpensearchClientImpl{
		osClientImpl: &osClientImpl{
			opensearchCache: &cache.DbaaSCache{
				LogicalDbCache: map[cache.Key]interface{}{key: cached},
			},
			params:   DbParams{Classifier: classifierFn},
			osConfig: &opensearch.Config{},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	resultCh := make(chan error, 1)
	go func() { _, err := impl.GetClient(ctx); resultCh <- err }()
	select {
	case <-resultCh:
	case <-time.After(2 * time.Second):
		suite.T().Fatal("Context timeout is not taken into account by GetClient")
	}
}
