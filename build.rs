fn main() -> std::io::Result<()> {
    println!("cargo:rerun-if-changed=metroproto/listentogether.proto");
    prost_build::Config::new()
        .bytes([".listentogether.Envelope.payload"])
        .compile_protos(&["metroproto/listentogether.proto"], &["metroproto"])
}
