fn main() -> std::io::Result<()> {
    println!("cargo:rerun-if-changed=metroproto/listentogether.proto");
    prost_build::Config::new()
        .bytes([".listentogether.Envelope.payload"])
        // Saved suggestions store their tracks as JSON.
        .type_attribute(
            ".listentogether.TrackInfo",
            "#[derive(serde::Serialize, serde::Deserialize)] #[serde(default)]",
        )
        .compile_protos(&["metroproto/listentogether.proto"], &["metroproto"])
}
