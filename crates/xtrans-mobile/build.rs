fn main() {
    uniffi::generate_scaffolding("src/xtrans.udl").expect("valid UniFFI scaffolding");
}
