use pqflow::internals::expand::expand;
use std::env::VarError;
use std::ffi::OsString;

fn run(text: &str, vars: &[(&str, &str)]) -> anyhow::Result<String> {
    expand("output_dir", text, |name| {
        Ok(vars
            .iter()
            .find(|(n, _)| *n == name)
            .map(|(_, v)| v.to_string()))
    })
}

fn error(text: &str, vars: &[(&str, &str)]) -> String {
    format!("{:#}", run(text, vars).expect_err("should fail"))
}

#[test]
fn dollar_dollar_is_one_dollar() {
    assert_eq!(run("a$$b", &[]).unwrap(), "a$b");
    assert_eq!(run("$${X}", &[("X", "no")]).unwrap(), "${X}");
}

#[test]
fn a_lone_dollar_is_kept() {
    assert_eq!(run("cost$", &[]).unwrap(), "cost$");
    assert_eq!(run("a$b", &[]).unwrap(), "a$b");
    assert_eq!(run("$1", &[]).unwrap(), "$1");
}

#[test]
fn a_variable_is_replaced_by_its_value() {
    assert_eq!(
        run("${A}/x/${B}", &[("A", "one"), ("B", "two")]).unwrap(),
        "one/x/two"
    );
    assert_eq!(run("${_a1}", &[("_a1", "v")]).unwrap(), "v");
}

#[test]
fn a_set_but_empty_variable_is_empty() {
    assert_eq!(run("a${A}b", &[("A", "")]).unwrap(), "ab");
}

#[test]
fn a_default_applies_when_unset_or_empty() {
    assert_eq!(run("${A:-d}", &[]).unwrap(), "d");
    assert_eq!(run("${A:-d}", &[("A", "")]).unwrap(), "d");
    assert_eq!(run("${A:-d}", &[("A", "v")]).unwrap(), "v");
    assert_eq!(run("${A:-}", &[]).unwrap(), "");
}

#[test]
fn a_default_is_literal_up_to_the_first_brace() {
    assert_eq!(run("${A:-a$$b:-c}", &[]).unwrap(), "a$$b:-c");
    assert_eq!(run("${A:-x}y}", &[]).unwrap(), "xy}");
}

#[test]
fn a_value_is_never_scanned_again() {
    let vars = [("A", "${B}$$"), ("B", "no")];
    assert_eq!(run("${A}", &vars).unwrap(), "${B}$$");
}

#[test]
fn unset_names_the_key_and_variable() {
    assert_eq!(
        error("${OUT}", &[]),
        "output_dir uses ${OUT}, which is not set"
    );
    let err = expand("source 'orders' path", "${OUT}", |_| Ok(None)).unwrap_err();
    assert_eq!(
        err.to_string(),
        "source 'orders' path uses ${OUT}, which is not set"
    );
}

#[test]
fn bad_names_are_errors() {
    assert_eq!(
        error("${1A}", &[]),
        "output_dir has an invalid variable name in ${1A}"
    );
    assert_eq!(
        error("${A-B}", &[]),
        "output_dir has an invalid variable name in ${A-B}"
    );
    assert_eq!(
        error("${}", &[]),
        "output_dir has an empty variable name in ${}"
    );
    assert!(error("${:-x}", &[]).contains("empty variable name"));
}

#[test]
fn an_unclosed_brace_is_an_error() {
    assert_eq!(error("${A", &[]), "output_dir has an unclosed ${ in ${A");
    assert!(error("x${A:-d", &[]).contains("unclosed"));
}

#[test]
fn a_nested_variable_in_a_default_is_an_error() {
    let message = error("${A:-${B}}", &[]);
    assert!(
        message.starts_with("output_dir has a ${ inside a default"),
        "{message}"
    );
}

#[test]
fn a_non_unicode_value_is_not_reported_as_unset() {
    let err = expand("output_dir", "${A}", |_| {
        Err(VarError::NotUnicode(OsString::from("x")))
    })
    .unwrap_err()
    .to_string();
    assert_eq!(
        err,
        "output_dir uses ${A}, whose value is not valid Unicode"
    );
    assert!(!err.contains("not set"));
}
