# Cav branch

This fork carries the Cloud Hypervisor changes that Cav Silo nodes run. Each
`cav/<release>` branch is the upstream release tag with the Cav series on
top. The default branch is the one current nodes build.

The series on `cav/v54.2` adds:

- the `burrow-display` virtio-gpu and virtio-input devices, and `--display`
  to attach them;
- separate receive and transmit rate limiters on each NIC, shared by all of
  its queue pairs, and token buckets that keep the part of a token a refill
  computes;
- API calls that change the rate limiter of a running disk or NIC;
- CPUID bits that a VM config hides from its guest
  (`cpus.features.cpuid_masks`);
- an on-demand memory restore that fills memory in runs and huge pages, leaves
  out memory the guest gave back, and lets a snapshot wait for it to finish;
- a disk option, `poll_us`, for which each disk queue polls for the guest's
  next requests after completing some;
- snapshots that write only the guest memory resident in the host, leaving
  the rest of the memory file as holes;
- seccomp rules that let the GPU thread create only sealable close-on-exec
  memfds and the display socket thread set only its send timeout.

It also carries fixes from later upstream releases that apply to this one.
Each is a cherry-pick (`git cherry-pick -x`) that keeps its upstream author and
message and names the upstream commit, and each counts towards `CAV_COMMITS`.
A rebase onto a release that already contains one drops it from the series.

## Version

A build reports the upstream release followed by `-burrow.<count>+<commit>`,
for example `v54.2.0-burrow.35+0123abcd`:

- `count` is the number of commits on this branch on top of the upstream tag,
  `CAV_COMMITS` in `cloud-hypervisor/build.rs`. It counts from the upstream
  tag the branch starts at, so a rebase onto a new release sets it to the
  length of the new series;
- `commit` is the first 8 hex digits of the commit the source was taken from.
  `git archive`, and so a GitHub source tarball, writes it into
  `cloud-hypervisor/cav-commit`; a build in a git checkout asks git for
  `HEAD`.

Setting `CH_EXTRA_VERSION` replaces the suffix. A snapshot restores only under
the version that wrote it, and nodes read the count to tell which features the
binary has, so `CAV_COMMITS` must equal the number of commits in the series.

## Tags

Each release of the branch is an annotated tag `<release>-cav.<count>`, for
example `v54.2-cav.35`, on the last commit of the series. Nodes build from that
tag's source tarball and pin its checksum. A published tag is never moved: a
change is a new commit, a new count and a new tag.

## The burrow-display dependency

`burrow-display` is the display device model and the display socket protocol
shared with burrowd. It is a git dependency on
[cav-re/silo](https://github.com/cav-re/silo) pinned by `rev` in
`virtio-devices/Cargo.toml`. When the display protocol or the device model
changes in Cav Silo, bump the `rev` to a pushed commit of it, run
`cargo update -p burrow-display`, and tag a new release of the branch.

## Rebasing onto a new upstream release

1. Fetch the upstream tag and create `cav/<new release>` from it.
2. Cherry-pick the series from the current `cav/` branch in order, resolving
   conflicts commit by commit so that each commit builds.
3. Update `CAV_COMMITS` if the number of commits changed.
4. Build with `cargo build --release --locked --target <arch>-unknown-linux-musl
   --bin cloud-hypervisor` and check that `cloud-hypervisor --version` reports
   the expected suffix.
5. Push the branch, tag it `<new release>-cav.<count>`, push the tag, and make
   the new branch the default.
6. In Burrow, bump the tag and the tarball checksum in `deploy/node.Dockerfile`.
