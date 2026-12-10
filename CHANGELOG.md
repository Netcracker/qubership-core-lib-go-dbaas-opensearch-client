# Changelog

## v6

Module path is `github.com/netcracker/qubership-core-lib-go-dbaas-opensearch-client/v6`.
The major version was incremented because driver `github.com/opensearch-project/opensearch-go/v5` is incompatible with code base written against `github.com/opensearch-project/opensearch-go/v4`.

### Breaking

- Import this library as `/v6`. A require of `/v5` does not see this release.
- OpenSearch driver is `github.com/opensearch-project/opensearch-go/v5` v5.2.3. Import `opensearch` and `opensearchapi` from that module, not from `github.com/opensearch-project/opensearch-go/v4`. The driver's own list of breaking changes is [Migrating from v4 opensearchapi to v5](https://github.com/opensearch-project/opensearch-go/blob/v5.2.3/opensearchapi/UPGRADING_V4_TO_V5.md).
- `Database.GetOpensearchClient` takes `...*opensearch.Config` from driver v5.
- `OpensearchClient.GetClient` returns `*opensearchapi.Client` from driver v5. Callers of that client follow the v4 to v5 guide: `Document*` request types drop the `Document` prefix, `DocumentID` becomes `ID`, and a raw `io.Reader` body moves from `Body` to `BodyReader` when the operation has a typed body.

`NewClient`, `ServiceDatabase`, `TenantDatabase`, `GetOpensearchClient` and `GetClient` keep the same names and the same roles.

### Runtime

- Node discovery is off unless the config enables it. Driver v5 would replace the DBaaS URL with advertised node addresses.
- `GetClient` closes the previous transport after a password refresh.
- Concurrent `GetClient` calls refresh a password once per cached database, including calls from different clients that share that cache.
