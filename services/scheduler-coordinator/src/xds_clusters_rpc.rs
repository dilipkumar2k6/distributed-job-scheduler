//! Native Envoy v3 gRPC Delta-xDS & SotW CDS handler (`:18000`).
//!
//! **Invoked by**: Regional `envoy-shard-router` pods over persistent HTTP/2 gRPC
//! (`envoy.service.cluster.v3.ClusterDiscoveryService/{DeltaClusters,StreamClusters}`) to
//! discover active `scheduler-node` upstream HTTP/2 gRPC cluster endpoints (`:50051`).

use crate::coordinator::SchedulerCoordinator;
use crate::xds_server::XdsControlPlane;
use prost::Message;
use prost_types::{Any, Duration as ProtoDuration};
use proto_gen::envoy::service::cluster::v3::cluster_discovery_service_server::ClusterDiscoveryService;
use proto_gen::envoy::service::discovery::v3 as xds_pb;
use std::collections::{BTreeMap, HashMap};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};

const CDS_TYPE_URL: &str = "type.googleapis.com/envoy.config.cluster.v3.Cluster";
const HTTP_OPTS_TYPE_URL: &str =
    "type.googleapis.com/envoy.extensions.upstreams.http.v3.HttpProtocolOptions";

/// Builds one HTTP/2-enabled Envoy v3 `Cluster` protobuf `Any` for a `scheduler-node` endpoint.
fn encode_h2_cluster(name: &str, host: &str, port: u32) -> (String, Any) {
    let h2_opts = xds_pb::HttpProtocolOptions {
        explicit_http_config: Some(xds_pb::ExplicitHttpConfig {
            http2_protocol_options: Some(xds_pb::Http2ProtocolOptions {}),
        }),
    };
    let mut typed_opts = HashMap::new();
    typed_opts.insert(
        "envoy.extensions.upstreams.http.v3.HttpProtocolOptions".to_string(),
        Any {
            type_url: HTTP_OPTS_TYPE_URL.to_string(),
            value: h2_opts.encode_to_vec(),
        },
    );

    // Use STATIC (0) for literal IP endpoints (e.g. Kubernetes Pod IP) so Envoy connects
    // directly without DNS lookup, and STRICT_DNS (2) for DNS hostnames (e.g. `scheduler-node`).
    let cluster_type = if host.parse::<std::net::IpAddr>().is_ok() {
        0 // STATIC
    } else {
        2 // STRICT_DNS
    };

    let cluster = xds_pb::Cluster {
        name: name.to_string(),
        r#type: cluster_type,
        connect_timeout: Some(ProtoDuration {
            seconds: 1,
            nanos: 0,
        }),
        lb_policy: 0, // ROUND_ROBIN
        load_assignment: Some(xds_pb::ClusterLoadAssignment {
            cluster_name: name.to_string(),
            endpoints: vec![xds_pb::LocalityLbEndpoints {
                lb_endpoints: vec![xds_pb::LbEndpoint {
                    endpoint: Some(xds_pb::Endpoint {
                        address: Some(xds_pb::Address {
                            socket_address: Some(xds_pb::SocketAddress {
                                address: host.to_string(),
                                port_value: port,
                            }),
                        }),
                    }),
                }],
            }],
        }),
        typed_extension_protocol_options: typed_opts,
    };

    (
        name.to_string(),
        Any {
            type_url: CDS_TYPE_URL.to_string(),
            value: cluster.encode_to_vec(),
        },
    )
}

/// Builds the full list of active `scheduler-node` CDS clusters (plus fallback) as `(name, Any)`.
pub fn build_cds_resources(xds: &XdsControlPlane) -> (u64, Vec<(String, Any)>) {
    let snap = xds.snapshot();
    let mut owners: BTreeMap<String, String> = BTreeMap::new();
    for (_shard_id, r) in &snap.routes {
        owners
            .entry(r.owner_node_id.clone())
            .or_insert_with(|| r.grpc_endpoint.clone());
    }

    let mut resources = Vec::with_capacity(owners.len() + 1);
    for (owner_id, endpoint) in owners {
        let cluster_name = format!("shard_node_{}", owner_id.replace('-', "_"));
        let stripped = endpoint
            .trim_start_matches("http://")
            .trim_start_matches("https://");
        let (host, port) = stripped
            .rsplit_once(':')
            .map(|(h, p)| (h.to_string(), p.parse::<u32>().unwrap_or(50051)))
            .unwrap_or((stripped.to_string(), 50051));
        resources.push(encode_h2_cluster(&cluster_name, &host, port));
    }
    resources.push(encode_h2_cluster(
        "scheduler_node_fallback",
        "scheduler-node",
        50051,
    ));

    (snap.version, resources)
}

/// Tonic `ClusterDiscoveryService` server backed by `SchedulerCoordinator::xds`.
pub struct EnvoyCdsGrpcServer {
    pub coord: Arc<SchedulerCoordinator>,
}

type CdsStream = Pin<Box<dyn Stream<Item = Result<xds_pb::DiscoveryResponse, Status>> + Send>>;
type DeltaCdsStream =
    Pin<Box<dyn Stream<Item = Result<xds_pb::DeltaDiscoveryResponse, Status>> + Send>>;

#[tonic::async_trait]
impl ClusterDiscoveryService for EnvoyCdsGrpcServer {
    type StreamClustersStream = CdsStream;
    type DeltaClustersStream = DeltaCdsStream;

    async fn stream_clusters(
        &self,
        request: Request<Streaming<xds_pb::DiscoveryRequest>>,
    ) -> Result<Response<Self::StreamClustersStream>, Status> {
        let mut inbound = request.into_inner();
        let xds = self.coord.xds.clone();
        let (tx, rx) = mpsc::channel(16);

        tokio::spawn(async move {
            let mut last_pushed_version: Option<u64> = None;
            let mut poll = tokio::time::interval(Duration::from_millis(250));

            loop {
                tokio::select! {
                    msg = inbound.next() => {
                        match msg {
                            Some(Ok(_)) => {
                                if last_pushed_version.is_none() {
                                    let (ver, pairs) = build_cds_resources(&xds);
                                    let resp = xds_pb::DiscoveryResponse {
                                        version_info: ver.to_string(),
                                        resources: pairs.into_iter().map(|(_, a)| a).collect(),
                                        type_url: CDS_TYPE_URL.to_string(),
                                        nonce: format!("cds-{ver}"),
                                    };
                                    if tx.send(Ok(resp)).await.is_err() {
                                        break;
                                    }
                                    last_pushed_version = Some(ver);
                                }
                            }
                            _ => break,
                        }
                    }
                    _ = poll.tick() => {
                        let current_ver = xds.snapshot().version;
                        if last_pushed_version != Some(current_ver) {
                            let (ver, pairs) = build_cds_resources(&xds);
                            let resp = xds_pb::DiscoveryResponse {
                                version_info: ver.to_string(),
                                resources: pairs.into_iter().map(|(_, a)| a).collect(),
                                type_url: CDS_TYPE_URL.to_string(),
                                nonce: format!("cds-{ver}"),
                            };
                            if tx.send(Ok(resp)).await.is_err() {
                                break;
                            }
                            last_pushed_version = Some(ver);
                        }
                    }
                }
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn delta_clusters(
        &self,
        request: Request<Streaming<xds_pb::DeltaDiscoveryRequest>>,
    ) -> Result<Response<Self::DeltaClustersStream>, Status> {
        let mut inbound = request.into_inner();
        let xds = self.coord.xds.clone();
        let (tx, rx) = mpsc::channel(16);

        tokio::spawn(async move {
            let mut last_pushed_version: Option<u64> = None;
            let mut poll = tokio::time::interval(Duration::from_millis(250));

            loop {
                tokio::select! {
                    msg = inbound.next() => {
                        match msg {
                            Some(Ok(_)) => {
                                if last_pushed_version.is_none() {
                                    let (ver, pairs) = build_cds_resources(&xds);
                                    let resources = pairs
                                        .into_iter()
                                        .map(|(name, any)| xds_pb::Resource {
                                            name,
                                            version: ver.to_string(),
                                            resource: Some(any),
                                        })
                                        .collect();
                                    let resp = xds_pb::DeltaDiscoveryResponse {
                                        system_version_info: ver.to_string(),
                                        resources,
                                        type_url: CDS_TYPE_URL.to_string(),
                                        nonce: format!("delta-cds-{ver}"),
                                        removed_resources: Vec::new(),
                                    };
                                    if tx.send(Ok(resp)).await.is_err() {
                                        break;
                                    }
                                    last_pushed_version = Some(ver);
                                }
                            }
                            _ => break,
                        }
                    }
                    _ = poll.tick() => {
                        let current_ver = xds.snapshot().version;
                        if last_pushed_version != Some(current_ver) {
                            let (ver, pairs) = build_cds_resources(&xds);
                            let resources = pairs
                                .into_iter()
                                .map(|(name, any)| xds_pb::Resource {
                                    name,
                                    version: ver.to_string(),
                                    resource: Some(any),
                                })
                                .collect();
                            let resp = xds_pb::DeltaDiscoveryResponse {
                                system_version_info: ver.to_string(),
                                resources,
                                type_url: CDS_TYPE_URL.to_string(),
                                nonce: format!("delta-cds-{ver}"),
                                removed_resources: Vec::new(),
                            };
                            if tx.send(Ok(resp)).await.is_err() {
                                break;
                            }
                            last_pushed_version = Some(ver);
                        }
                    }
                }
            }
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}
