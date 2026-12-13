//! Native test CLI for the two isolated Codex operations used by Windows Setup.
use std::io::{self, BufRead, Write};

fn main() {
    let marker = std::env::current_exe().unwrap().with_extension("signed-in");
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("login") => {
            assert!(args.next().is_none());
            std::fs::File::create_new(marker).unwrap();
            return;
        }
        Some("app-server") => {}
        _ => panic!("unexpected Codex command"),
    }
    let signed_in = marker.is_file();
    let account = if signed_in {
        r#"{"account":{"type":"chatgpt","planType":"plus","email":null},"requiresOpenaiAuth":true}"#
    } else {
        r#"{"account":null,"requiresOpenaiAuth":true}"#
    };
    // Synthetic, unsigned claims: exp=4102444800 and account ID fixture-account.
    let auth = r#"{"requiresOpenaiAuth":true,"authMethod":"chatgpt","authToken":"a.eyJleHAiOjQxMDI0NDQ4MDAsImh0dHBzOi8vYXBpLm9wZW5haS5jb20vYXV0aCI6eyJjaGF0Z3B0X2FjY291bnRfaWQiOiJmaXh0dXJlLWFjY291bnQifX0.b"}"#;
    let mut input = io::stdin().lock().lines();
    for (id, method, reply) in [
        (1, "initialize", "{}"),
        (0, "initialized", ""),
        (2, "account/read", account),
        (3, "getAuthStatus", auth),
        (4, "account/read", account),
    ] {
        let line = input.next().unwrap().unwrap();
        assert!(line.contains(method));
        if id != 0 {
            println!(r#"{{"id":{id},"result":{reply}}}"#);
            io::stdout().flush().unwrap();
        }
        if !signed_in && id == 2 {
            break;
        }
    }
    assert!(input.next().is_none());
}
