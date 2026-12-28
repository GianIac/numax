use std::{fmt::Write, str};

use nx_sdk::{
    crdt::lww_map,
    crypto,
    http::{Request, Response},
};

const KEY: &str = "collaborative-todo:items";
const MAX_TITLE_BYTES: usize = 256;
const BUILD: &str = if cfg!(feature = "alternate-ui") {
    "v2"
} else {
    "v1"
};

#[unsafe(no_mangle)]
pub extern "C" fn init() {}

#[unsafe(no_mangle)]
pub extern "C" fn shutdown() {}

nx_sdk::on_request!(route);

fn route(request: Request<'_>) -> Response {
    let response =
        match (request.method(), request.path()) {
            ("GET", "/") => Response::html(include_str!("index.html").replace("@BUILD@", BUILD)),
            ("GET", "/todos") => list(),
            ("POST", "/todos") => {
                if request.headers().iter().any(|(name, value)| {
                    name.eq_ignore_ascii_case("x-numax-demo") && *value == b"1"
                }) {
                    create(request.body())
                } else {
                    text(403, "Missing demo request header.")
                }
            }
            (_, "/") => Response::new(405, "").header("allow", "GET"),
            (_, "/todos") => Response::new(405, "").header("allow", "GET, POST"),
            _ => Response::not_found(),
        };
    response.header("cache-control", "no-store")
}

fn list() -> Response {
    let result = (|| -> nx_sdk::Result<String> {
        let mut lines = String::new();
        for (id, value) in lww_map::entries(KEY)? {
            let title = str::from_utf8(&value).map_err(|_| nx_sdk::NxError::Internal)?;
            lines.push_str(&id);
            lines.push('\t');
            lines.push_str(title);
            lines.push('\n');
        }
        Ok(lines)
    })();
    match result {
        Ok(lines) => Response::text(lines),
        Err(error) => failed("read todos", error),
    }
}

fn create(body: &[u8]) -> Response {
    if body.len() > MAX_TITLE_BYTES {
        return text(413, "Titles must be at most 256 UTF-8 bytes.");
    }
    let Ok(title) = str::from_utf8(body) else {
        return text(400, "Titles must be UTF-8.");
    };
    let title = title.trim();
    if title.is_empty() || title.chars().any(char::is_control) {
        return text(400, "Enter a non-empty title without control characters.");
    }
    let random = match crypto::random_bytes(16) {
        Ok(random) => random,
        Err(error) => return failed("generate todo ID", error),
    };
    let mut id = String::with_capacity(32);
    for byte in random {
        write!(id, "{byte:02x}").expect("writing to a String cannot fail");
    }
    match lww_map::set(KEY, &id, title.as_bytes()) {
        Ok(()) => text(201, id),
        Err(error) => failed("save todo", error),
    }
}

fn text(status: u16, body: impl Into<Vec<u8>>) -> Response {
    Response::new(status, body).header("content-type", "text/plain; charset=utf-8")
}

fn failed(action: &str, error: nx_sdk::NxError) -> Response {
    nx_sdk::log(&format!("collaborative todo: could not {action}: {error}"));
    text(500, format!("Could not {action}. Check the node log."))
}
