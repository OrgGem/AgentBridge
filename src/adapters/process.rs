use super::{DispatchResult, Failure, remaining};
use crate::sessions::process::Reader;
use std::{process::Command, time::Instant};

pub(super) fn capture(cmd: &mut Command, deadline: Instant) -> DispatchResult<Vec<u8>> {
    remaining(deadline).map_err(|_| Failure::Before("Provider command deadline expired"))?;
    let mut reader = Reader::spawn_command(cmd, false)
        .map_err(|_| Failure::Before("Provider executable unavailable"))?;
    let left =
        remaining(deadline).map_err(|_| Failure::Uncertain("Provider command deadline expired"))?;
    reader.finish(left).map_err(|_| {
        Failure::Uncertain("Provider command did not return a successful bounded response")
    })
}
