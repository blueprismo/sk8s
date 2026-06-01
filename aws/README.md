# sk8s AWS / EKS helpers

Small helpers for talking to **AWS EKS** using the official **AWS SDK for Go v2**. This package is a POC surface; it is expected to grow (e.g. Kubernetes client wiring) iteratively.

## Import

```go
import sk8saws "github.com/docker-hardened-images/sk8s/aws"
```

Using an import alias avoids confusion with the SDK's `github.com/aws/aws-sdk-go-v2/aws` package.

## Credentials and region

This section describes how **`LoadConfig`** obtains AWS **credentials** and **region**. It is written for operators and integrators who need predictable behavior across laptops, CI, and cloud runtimes.

`LoadConfig` is a thin wrapper around the AWS SDK for Go v2 function **`config.LoadDefaultConfig`**. That loader assembles an [`aws.Config`](https://docs.aws.amazon.com/sdk-for-go/) from the process environment, optional shared configuration files, and the standard default credential chain. In short, you configure the environment (or files) so the chain resolves to the right IAM principal.

Behavior below follows the AWS SDK for Go v2 and matches what most teams expect from the **AWS CLI** and other official tools. For the exact, version-specific implementation details, see the AWS documentation for [Configuring the AWS SDK for Go V2](https://docs.aws.amazon.com/sdk-for-go/).

### What `LoadConfig` returns

`LoadConfig(ctx, opts...)` returns `(aws.Config, error)`. That value holds resolved **credentials** (or a provider that refreshes them), **region**, and other client defaults. You pass it into `NewEKSClient` (or any other SDK service client). The same `ctx` is used while the loader runs (e.g. IMDS or file access); long-lived operations on the client use whatever context you pass to each API call.

Optional variadic arguments are forwarded as `LoadOptions`: use them for explicit overrides, for example `config.WithRegion("eu-west-1")` or `config.WithSharedConfigProfile("my-profile")` from `github.com/aws/aws-sdk-go-v2/config` if you import the SDK alongside this package.

### Credential resolution (default chain)

The SDK tries **credential sources** in a defined order until one succeeds. If none produce valid credentials, `LoadConfig` fails with an error (your process should surface that clearly).

Roughly, resolution includes:

1. **Environment variables** — For static or short-lived keys exported into the process:
   - `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, optional `AWS_SESSION_TOKEN`.
   - Common in CI/CD and local scripts when profiles are not used.

2. **Shared configuration and credentials files** — Typically `~/.aws/config` and `~/.aws/credentials` (paths can be overridden):
   - **`AWS_PROFILE`** selects a named profile.
   - Profiles can reference **IAM roles** (`role_arn` + `source_profile` or **web identity**), **AWS IAM Identity Center (SSO)**-backed logins, and assumed-role chains as defined by the AWS CLI/config spec.
   - For SSO and richer profiles, enabling shared config is required in environments where only access keys used to be read from credentials files—the SDK aligns with the [shared config and credentials](https://docs.aws.amazon.com/sdkref/latest/guide/file-format.html) model.

3. **Web identity token** — Used when the process runs with **OIDC / IRSA**-style variables (for example on **Amazon EKS**):
   - `AWS_ROLE_ARN` and `AWS_WEB_IDENTITY_TOKEN_FILE` (and related settings) allow exchange of a projected token for temporary role credentials without long-lived keys.

4. **Container credentials** — On **Amazon ECS** (and compatible environments), the task may expose credentials via the relative or absolute container credential URIs (`AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`, etc.).

5. **Amazon EC2 instance metadata** — On **EC2** (or similar), credentials can come from the **instance profile** attached to the instance (**IMDS**).

Higher-numbered sources are typical for **cloud-native** workloads; **(1)** and **(2)** are typical for **developers** and many **pipelines**. There is no separate code path in sk8s for “IAM role”: a role appears as the outcome of the chain (instance profile, assumed role profile, IRSA, etc.).

### Region resolution

Service clients need a **Region** (for example where the EKS control plane API lives). The resolved region is combined from, in practice:

- **`AWS_REGION`** — Preferred for explicit region in the environment.
- **`AWS_DEFAULT_REGION`** — Often honored as a fallback where region would otherwise be unset (align with your org's standard; many tools treat `AWS_REGION` as primary).
- **Shared config** — The `region` setting for the active **`AWS_PROFILE`** (or default profile) in `~/.aws/config`.

If **no region** can be determined, calls that require a region may fail at config load time or when you first invoke an API—**set `AWS_REGION` or a profile region**, or pass **`config.WithRegion("...")`** into `LoadConfig` so behavior is explicit.

**Note:** The EKS cluster's physical region and the **API region** you configure should match the region where the cluster exists as EKS is a regional service.

### Profiles, SSO, and CI

- **Local development:** Developers usually rely on `AWS_PROFILE` and `~/.aws/config` (including SSO login via `aws sso login`) so applications never embed secrets.
- **CI systems:** Pipelines often inject `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` (ideally from **OIDC federation** into the cloud provider, producing short-lived keys), or assume a role via tooling before the process starts.
- **Production on AWS:** Prefer **IRSA** (EKS), **task roles** (ECS), or **instance profiles** (EC2) so the chain never depends on static keys on disk.

### Security and operations

- **Do not commit** access keys or session tokens. Prefer environment or identity-based mechanisms.
- **`LoadConfig` does not log secrets**; the SDK does not print credentials. Still treat any debugging of `aws.Config` carefully in support channels.
- **IAM:** Grant least privilege. Helpers need appropriate `eks:*` actions (for example `eks:DescribeCluster` for a named cluster, `eks:ListClusters` to enumerate clusters in a region).

### References

- [Configuring the AWS SDK for Go V2](https://docs.aws.amazon.com/sdk-for-go/)
- [AWS SDKs and Tools — Credentials](https://docs.aws.amazon.com/sdkref/latest/guide/access.html)
- [Shared configuration and credentials files](https://docs.aws.amazon.com/sdkref/latest/guide/file-format.html)

## Current API

- `LoadConfig(ctx, opts...)` – SDK `aws.Config` via the default chain.
- `NewEKSClient(cfg)` – EKS API client.
- `(*EKSClient).DescribeCluster(ctx, name)` – minimal cluster metadata (status, version, endpoint, etc.).
- `(*EKSClient).ListClusters(ctx)` – all cluster names in the configured region (paginated, sorted).

## Optional tests (Layer 1 vs Layer 2)

| Layer | Test | Uses | Needs |
| --- | --- | --- | --- |
| **1** | `TestEKSClusterAccessible` | `DescribeCluster` via this package | AWS credentials, `EKS_CLUSTER_NAME`, resolved region (and optional `EKS_CLUSTER_REGION`) |
| **2** (future) | EBS CSI / Helm on live EKS | `client-go`, Helm, kubeconfig | `aws eks update-kubeconfig` (or future `RESTConfigForCluster`), in-cluster IRSA, image pull secrets, etc. |

Layer **1** only hits the **EKS AWS control-plane API**—no Kubernetes API, no `kubeconfig`. It is enough to validate **credentials + cluster name + region** before you invest in Layer **2**.

Layer **2** needs a **Kubernetes** `*rest.Config` (today: default kubeconfig after `aws eks update-kubeconfig`, or later something like **`RESTConfigForCluster(ctx, name)`** in this module). Existing Helm helpers that call **`GetCluster` + k3s** stay separate from EKS until wired.

### Layer 1 — run the opt-in test

From the repository root:

```bash
EKS_CLUSTER_NAME=helm-testing go test -tags=eks ./aws/... -count=1 -v
```

With an explicit region:

```bash
EKS_CLUSTER_REGION=eu-central-1 EKS_CLUSTER_NAME=helm-testing go test -tags=eks ./aws/... -count=1 -v
```

If `EKS_CLUSTER_NAME` is unset, the test **skips** so default `go test ./...` stays unchanged.

## Runnable examples

### list-clusters (`eu-central-1`)

Lists EKS cluster names in **`eu-central-1`** using your default credential chain. From the **repository root**:

```bash
go run ./aws/examples/list-clusters
```

Requires IAM permission **`eks:ListClusters`** for that account and region (and a resolved region; the program sets `eu-central-1` via `config.WithRegion`).

## Example

```go
ctx := context.Background()
cfg, err := sk8saws.LoadConfig(ctx)
if err != nil {
    return err
}
client := sk8saws.NewEKSClient(cfg)
summary, err := client.DescribeCluster(ctx, "my-cluster")
if err != nil {
    return err
}
_ = summary // Name, ARN, Status, Version, Endpoint, RegionHint
```
