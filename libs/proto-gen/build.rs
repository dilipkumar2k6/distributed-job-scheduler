//! Compiles `proto/scheduler/v1/*.proto` and `proto/envoy/.../*.proto` into `tonic` + `prost` Rust code.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_root = std::path::PathBuf::from("../../proto");
    let protos = [
        proto_root.join("scheduler/v1/envelope.proto"),
        proto_root.join("scheduler/v1/lifecycle.proto"),
        proto_root.join("scheduler/v1/jobs.proto"),
        proto_root.join("scheduler/v1/internal_stage.proto"),
        proto_root.join("scheduler/v1/coordinator.proto"),
        proto_root.join("scheduler/v1/recurring.proto"),
        proto_root.join("scheduler/v1/xds_control.proto"),
        proto_root.join("envoy/service/discovery/v3/discovery.proto"),
        proto_root.join("envoy/service/route/v3/rds.proto"),
        proto_root.join("envoy/service/cluster/v3/cds.proto"),
    ];
    for p in &protos {
        println!("cargo:rerun-if-changed={}", p.display());
    }
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&protos, &[proto_root])?;
    Ok(())
}
