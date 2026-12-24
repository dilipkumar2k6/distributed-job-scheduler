//! Native Envoy v3 gRPC Delta-xDS & SotW RDS handler (`:18000`).
//!
//! **Invoked by**: Regional `envoy-shard-router` pods over persistent HTTP/2 gRPC
//! (`envoy.service.route.v3.RouteDiscoveryService/{DeltaRoutes,StreamRoutes}`) to push
//! `x-virtual-shard-id` -> `scheduler-node` routes and `x-shard-fencing-token` metadata.

use crate::coordinator::SchedulerCoordinator;
use crate::xds_server::XdsControlPlane;
use prost::Message;
use prost_types::{Any, Duration as ProtoDuration};
use proto_gen::envoy::service::discovery::v3 as xds_pb;
use proto_gen::envoy::service::route::v3::route_discovery_service_server::RouteDiscoveryService;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::{Request, Response, Status, Streaming};

const RDS_TYPE_URL: &str = "type.googleapis.com/envoy.config.route.v3.RouteConfiguration";

/// Builds the binary Protobuf `Any` encoding of Envoy v3 `RouteConfiguration`.
pub fn build_rds_any(xds: &XdsControlPlane) -> (u64, Any) {
    let snap = xds.snapshot();
    let mut routes = Vec::with_capacity(snap.routes.len() + 1);

    // Emit one exact-header match rule per virtual shard, injecting `x-shard-fencing-token`.
    for (shard_id, r) in &snap.routes {
        let cluster_name = format!("shard_node_{}", r.owner_node_id.replace('-', "_"));
        routes.push(xds_pb::Route {
            r#match: Some(xds_pb::RouteMatch {
                prefix: "/".to_string(),
                headers: vec![xds_pb::HeaderMatcher {
                    name: "x-virtual-shard-id".to_string(),
                    string_match: Some(xds_pb::StringMatcher {
                        exact: shard_id.to_string(),
                    }),
                }],
            }),
            route: Some(xds_pb::RouteAction {
                cluster: cluster_name,
                timeout: Some(ProtoDuration {
                    seconds: 5,
                    nanos: 0,
                }),
            }),
            request_headers_to_add: vec![xds_pb::HeaderValueOption {
                header: Some(xds_pb::HeaderValue {
                    key: "x-shard-fencing-token".to_string(),
                    value: r.fencing_token.to_string(),
                }),
                append_action: 2, // OVERWRITE_IF_EXISTS_OR_ADD
            }],
        });
    }

    // Fallback catch-all route to default scheduler-node cluster when shard header is absent.
    routes.push(xds_pb::Route {
        r#match: Some(xds_pb::RouteMatch {
            prefix: "/".to_string(),
            headers: Vec::new(),
        }),
        route: Some(xds_pb::RouteAction {
            cluster: "scheduler_node_fallback".to_string(),
            timeout: Some(ProtoDuration {
                seconds: 5,
                nanos: 0,
            }),
        }),
        request_headers_to_add: Vec::new(),
    });

    let route_cfg = xds_pb::RouteConfiguration {
        name: "scheduler_shard_routes".to_string(),
        virtual_hosts: vec![xds_pb::VirtualHost {
            name: "scheduler_shards".to_string(),
            domains: vec!["*".to_string()],
            routes,
        }],
    };

    (
        snap.version,
        Any {
            type_url: RDS_TYPE_URL.to_string(),
            value: route_cfg.encode_to_vec(),
        },
    )
}

/// Tonic `RouteDiscoveryService` server backed by `SchedulerCoordinator::xds`.
pub struct EnvoyRdsGrpcServer {
    pub coord: Arc<SchedulerCoordinator>,
}

type RdsStream = Pin<Box<dyn Stream<Item = Result<xds_pb::DiscoveryResponse, Status>> + Send>>;
type DeltaRdsStream =
    Pin<Box<dyn Stream<Item = Result<xds_pb::DeltaDiscoveryResponse, Status>> + Send>>;

#[tonic::async_trait]
impl RouteDiscoveryService for EnvoyRdsGrpcServer {
    type StreamRoutesStream = RdsStream;
    type DeltaRoutesStream = DeltaRdsStream;

    async fn stream_routes(
        &self,
        request: Request<Streaming<xds_pb::DiscoveryRequest>>,
    ) -> Result<Response<Self::StreamRoutesStream>, Status> {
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
                            Some(Ok(req)) => {
                                // Record Envoy ACK/NACK and push immediately on initial subscribe.
                                let envoy_id = req.node.as_ref().map(|n| n.id.as_str()).unwrap_or("envoy");
                                if let Some(err) = req.error_detail.as_ref() {
                                    if !err.message.is_empty() {
                                        let v = req.version_info.parse::<u64>().unwrap_or(0);
                                        xds.handle_nack(envoy_id, v, &err.message);
                                    }
                                } else if let Ok(v) = req.version_info.parse::<u64>() {
                                    xds.handle_ack(envoy_id, v);
                                }
                                if last_pushed_version.is_none() {
                                    let (ver, any) = build_rds_any(&xds);
                                    let resp = xds_pb::DiscoveryResponse {
                                        version_info: ver.to_string(),
                                        resources: vec![any],
                                        type_url: RDS_TYPE_URL.to_string(),
                                        nonce: format!("rds-{ver}"),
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
                        // Push updated RouteConfiguration whenever shard topology version advances.
                        let current_ver = xds.snapshot().version;
                        if last_pushed_version != Some(current_ver) {
                            let (ver, any) = build_rds_any(&xds);
                            let resp = xds_pb::DiscoveryResponse {
                                version_info: ver.to_string(),
                                resources: vec![any],
                                type_url: RDS_TYPE_URL.to_string(),
                                nonce: format!("rds-{ver}"),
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

    async fn delta_routes(
        &self,
        request: Request<Streaming<xds_pb::DeltaDiscoveryRequest>>,
    ) -> Result<Response<Self::DeltaRoutesStream>, Status> {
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
                            Some(Ok(req)) => {
                                let envoy_id = req.node.as_ref().map(|n| n.id.as_str()).unwrap_or("envoy");
                                if let Some(err) = req.error_detail.as_ref() {
                                    if !err.message.is_empty() {
                                        xds.handle_nack(envoy_id, last_pushed_version.unwrap_or(0), &err.message);
                                    }
                                } else if let Some(v) = last_pushed_version {
                                    xds.handle_ack(envoy_id, v);
                                }
                                if last_pushed_version.is_none() {
                                    let (ver, any) = build_rds_any(&xds);
                                    let resp = xds_pb::DeltaDiscoveryResponse {
                                        system_version_info: ver.to_string(),
                                        resources: vec![xds_pb::Resource {
                                            name: "scheduler_shard_routes".to_string(),
                                            version: ver.to_string(),
                                            resource: Some(any),
                                        }],
                                        type_url: RDS_TYPE_URL.to_string(),
                                        nonce: format!("delta-rds-{ver}"),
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
                            let (ver, any) = build_rds_any(&xds);
                            let resp = xds_pb::DeltaDiscoveryResponse {
                                system_version_info: ver.to_string(),
                                resources: vec![xds_pb::Resource {
                                    name: "scheduler_shard_routes".to_string(),
                                    version: ver.to_string(),
                                    resource: Some(any),
                                }],
                                type_url: RDS_TYPE_URL.to_string(),
                                nonce: format!("delta-rds-{ver}"),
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
