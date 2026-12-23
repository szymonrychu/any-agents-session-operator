# any-agents-session-operator chart

The controller and the API, from one image, plus the CRDs.

Required values: `image.repository`, `namespaces`, an admin token, a database (or
`cnpg.enabled`) and object storage (`s3.endpoint` and `s3.bucket` with credentials; or
`objectBucket.enabled`; or `s3.bucketConfigMap` with credentials for an ObjectBucketClaim made
elsewhere). See `values.yaml`.

## Secrets

`adminToken`, `database.url`, `s3.accessKey`, `s3.secretKey`, `s3.ca`, `imagePullSecret` and each
`poolTokens[]` entry take one of two shapes, never both:

```yaml
value: "..."                               # the chart makes the Secret and hands it to the pods
secretFrom: {name: my-secret, value: key}  # an existing Secret; value is the key inside it
```

A changed plain value of the database URL, an S3 key or the S3 CA rolls the pods (a salted
checksum annotation; the salt is in its own Secret). Tokens are read on use and need no restart.
A referenced Secret cannot be tracked: after changing one the pods read only at start, restart the
Deployments.

Helm keeps plain values in the release Secret in the cluster: whoever may read Secrets of the
release namespace reads them.

## CRDs

They are templates, not `crds/`: Helm never upgrades what is in `crds/`. They carry
`helm.sh/resource-policy: keep`, so removing the release leaves them and every Session.
Delete them by hand. `files/crds` is a link to `config/crd`.

## Access

Roles and RoleBindings only in the listed namespaces. `poolTokens` must
name every pool token Secret: a pool token caller of `GET /v1/sessions`
makes the API read all of them.

What RBAC cannot express:

- The controller has no get, list or watch on Secrets, but `delete` covers every Secret of
  the namespace and returns the deleted object.
- Whoever may create Jobs can mount any Secret of the namespace. The controller therefore
  has to be trusted with all of them.
- `create` takes no resource names, so "only the Secrets it made" does not exist.
- An in-cluster MCP or egress host in a namespace that is in neither `namespaces` nor
  `serviceNamespaces` cannot be looked up.
