//! A complete offline document with the trace embedded as escaped JSON.

use crate::json;
use crate::sim::Trace;
use std::io::{self, Write};

const TEMPLATE: &str = include_str!("viewer.html.in");

pub fn write(trace: &Trace, w: &mut impl Write) -> io::Result<()> {
    let (head, tail) = TEMPLATE
        .split_once("<!--TRACE_DATA-->")
        .expect("trace insertion point");
    w.write_all(
        head.replace("{{SEED}}", &trace.config.seed.to_string())
            .as_bytes(),
    )?;
    json::write(trace, w)?;
    w.write_all(tail.as_bytes())
}
