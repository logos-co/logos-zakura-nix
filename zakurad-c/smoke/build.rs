fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_prost_build::configure().compile_protos(
        &["../proto/compact_formats.proto", "../proto/service.proto"],
        &["../proto"],
    )?;
    Ok(())
}
