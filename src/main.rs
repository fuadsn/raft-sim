use raft_sim::cli;
use std::io;
use std::process::ExitCode;

fn main() -> ExitCode {
    match cli::parse(std::env::args_os().skip(1)) {
        Ok(cli) => match cli::execute(cli, &mut io::stdout().lock()) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("raft-sim: {e}");
                ExitCode::FAILURE
            }
        },
        Err(e) => {
            eprintln!("raft-sim: {e}");
            ExitCode::from(2)
        }
    }
}
