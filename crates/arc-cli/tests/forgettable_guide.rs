//! `docs/forgettable-payloads.md` gives owners of older generated apps the functions of today's
//! templates. The rest of that section runs in `scripts/check-forgettable-scaffold.sh`.

/// The function that starts with `signature`, without a comment before it.
fn function<'a>(text: &'a str, signature: &str) -> &'a str {
    let start = text.find(signature).expect(signature);
    let end = text[start..].find("\n}\n").unwrap();
    &text[start..start + end]
}

#[test]
fn the_guide_has_the_functions_of_the_templates() {
    let guide = include_str!("../../../docs/forgettable-payloads.md");
    for (template, signature) in [
        (
            include_str!("../templates/resource/projector.rs.tpl"),
            "fn payload_name(",
        ),
        (
            include_str!("../templates/src/domain/user/projector.rs"),
            "fn field(",
        ),
    ] {
        assert_eq!(function(guide, signature), function(template, signature));
    }
}
