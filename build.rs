fn main() {
    prost_build::compile_protos(&["proto/treechange.proto"], &["proto/"]).unwrap();
}
