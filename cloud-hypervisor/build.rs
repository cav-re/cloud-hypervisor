// Copyright © 2020 Intel Corporation
//
// SPDX-License-Identifier: Apache-2.0
//

use std::process::Command;
use std::{env, fs};

/// The number of commits the Cav series adds on top of the upstream release
/// (CAV.md).
const CAV_COMMITS: u32 = 38;

/// The format of the saved state this build writes and reads (CAV.md).
const SNAPSHOT_FORMAT: u32 = 1;

fn main() {
    let mut version = "v".to_owned() + env!("CARGO_PKG_VERSION");

    if let Ok(git_out) = Command::new("git").args(["describe", "--dirty"]).output()
        && git_out.status.success()
        && let Ok(git_out_str) = String::from_utf8(git_out.stdout)
    {
        version = git_out_str;
        // Pop the trailing newline.
        version.pop();
    }

    // Append CH_EXTRA_VERSION to version if it is set, and otherwise the Cav
    // series this build carries and its snapshot format.
    let extra_version = match env::var("CH_EXTRA_VERSION") {
        Ok(extra_version) => {
            println!("cargo:rerun-if-env-changed=CH_EXTRA_VERSION");
            extra_version
        }
        Err(_) => format!(
            "burrow.{CAV_COMMITS}+{}.snapshot.{SNAPSHOT_FORMAT}",
            cav_commit()
        ),
    };
    version.push_str(&format!("-{extra_version}"));

    // This println!() has a special behavior, as it will set the environment
    // variable BUILD_VERSION, so that it can be reused from the binary.
    // Particularly, this is used from src/main.rs to display the exact
    // version.
    println!("cargo:rustc-env=BUILD_VERSION={version}");
}

/// The first 8 hex digits of the commit this source was taken from: written
/// into `cav-commit` by `git archive` (export-subst), and otherwise asked of
/// the git checkout the build runs in.
fn cav_commit() -> String {
    let archived = fs::read_to_string("cav-commit").expect("cav-commit is missing");
    let commit = match archived.trim() {
        placeholder if placeholder.starts_with("$Format") => {
            let out = Command::new("git")
                .args(["rev-parse", "HEAD"])
                .output()
                .ok()
                .filter(|out| out.status.success())
                .expect(
                    "the source is neither a git archive nor a git checkout: set CH_EXTRA_VERSION",
                );
            String::from_utf8(out.stdout).unwrap()
        }
        commit => commit.to_owned(),
    };
    commit.trim()[..8].to_owned()
}
