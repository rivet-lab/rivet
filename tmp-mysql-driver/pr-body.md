<!-- claude-projects-attribution: {"github_login":"panchenkoai"} -->
_Requested by **Andrii** · [project thread](https://claude.ai/code/project/chan_013LCnQZTyEXJYgPVdHjpEW9?thread=cmsg_013LCnQZTyEXJYgPVdHjpEW98aWE4L2XgWp8zJLx1DLNnv)_

`root_cert_path` adds a certificate to the built-in roots (the platform store for `native-tls`, `webpki-roots` for `rustls`). A client that wants to trust only its private CA cannot say so: a server certificate signed by any CA in the built-in roots is accepted too.

This adds `SslOpts::with_disable_built_in_roots` and the URL parameter `built_in_roots=true|false`, with the same names as in `mysql_async`. It works with both TLS backends. The default is unchanged, so existing users are not affected.

**Size:** 97 lines added, 21 removed. The logic is one builder call for `native-tls` and one condition for `rustls`; the rest is the option itself, docs and tests. In `rustls_io.rs` the code that builds the root store moved into a function, so a test can check it.

The branch is based on `v28.0.x`, because the `SslOpts` URL parameters are only there. I can port it to `master` if you want it there too.

## What was tested

"Before" is `v28.0.x` at 31171dd, "after" is this commit. No failure was traced to the change.

### 1. The test suite, before and after

Six configurations on each server: `native-tls`, `native-tls` + compression, `rustls-tls`, `rustls-tls-ring` + compression, no TLS, no TLS + compression. Cells are passed / failed. The change adds 2 tests, and 3 with `rustls`.

| Server | OS | native-tls and no TLS, before → after | rustls, before → after |
|---|---|---|---|
| MySQL 5.6.51, 5.7.42, 8.0.46, 8.4.13, 9.0.1, 9.1.0, 9.7.4 (same numbers on each) | Linux, Docker | 101 / 1 → 103 / 1 [a, b] | 115 / 1 → 118 / 1 [a] |
| MariaDB 12.3.4, with TLS | Linux, Docker | 99 / 4 → 101 / 4 [a, c] | 113 / 4 → 116 / 4 [a, c, d] |
| MariaDB 12.3.4, no TLS | Linux, Docker | 102 / 1 → 104 / 1 [a] | |
| MySQL from Homebrew (reports 26.10.0) | macOS 26 arm64 | 102 / 0 → 104 / 0 | 116 / 0 → 119 / 0 |
| MySQL 8.4.13, with TLS | Windows Server 2025 | 102 / 0 → 104 / 0 | 116 / 0 → 119 / 0 [e] |
| MySQL 8.4.13, no TLS | Windows Server 2025 | 101 / 1 → 103 / 1 [f] | |
| TiDB 5.0.6, 5.3.4, 6.5.8, 7.5.1: only `should_reuse_connections`, as in your CI | Linux, Docker | 1 / 0 → 1 / 0 (`native-tls`) | 1 / 0 → 1 / 0 |

Failures seen:

- [a] `should_handle_tcp_connect_timeout`, before and after: the network of my container. It passes on macOS and Windows.
- [b] `should_bind_before_connect` failed once after the change (MySQL 8.0, no TLS + compression) with "Address already in use": the test binds a random port. A full repeat on 8.0 was clean.
- [c] `test_exec_batch`, `test_exec_batch_large` (server error 1295) and the doctest in `src/lib.rs`, before and after.
- [d] `should_change_user` failed once, before the change (`rustls-tls`).
- [e] `issue_306` failed once after the change (`rustls-tls-ring` + compression). It is a timing test with a 2 s limit; I did not capture its message. I then ran that configuration 6 more times before and 6 after: all 12 passed.
- [f] `should_change_user`, before and after: access denied for `__mats`.

Windows and macOS ran on GitHub Actions: [before and after](https://github.com/rivet-lab/rivet/actions/runs/51793060990) (both jobs are marked failed: Windows because of [e] and [f], macOS because of a log-collecting step after the tests), [Windows repeats](https://github.com/rivet-lab/rivet/actions/runs/51794852123). The [workflow](https://github.com/rivet-lab/rivet/blob/1c2cfec6e1dc404e628c3d5e963d0fabaaed6a2b/.github/workflows/tmp-mysql-driver.yml) and the [suite script](https://github.com/rivet-lab/rivet/blob/1c2cfec6e1dc404e628c3d5e963d0fabaaed6a2b/tmp-mysql-driver/suite.sh) show the exact server flags and cargo features.

### 2. The option against live servers

A [small program](https://github.com/rivet-lab/rivet/blob/1c2cfec6e1dc404e628c3d5e963d0fabaaed6a2b/tmp-mysql-driver/live/src/main.rs) connects to a server whose certificate is signed by a private CA. "Another CA" is a CA that did not sign it. Host name validation is off in this check.

| `root_cert_path` | `built_in_roots` | Server CA not in the system store | Server CA in the system store (`native-tls`) |
|---|---|---|---|
| the server's CA | default | connects | connects |
| the server's CA | `false` | connects | connects |
| another CA | default | refused | **connects** |
| another CA | `false` | refused | **refused** |
| none | `false` | refused | refused |

- Third column: the same result with `native-tls` and `rustls` on MySQL 5.6, 5.7, 8.0, 8.4, 9.0, 9.1, 9.7, MariaDB 12.3 and TiDB 5.0, 5.3, 6.5, 7.5 on Linux, and on Windows and macOS.
- Fourth column: the same result with OpenSSL (Linux, MySQL 8.4), SChannel (Windows) and Security Framework (macOS). This is the case the option is for.
- For `rustls` the built-in roots are compiled in, so the fourth column cannot be made with a private CA. A unit test checks the root store with and without the option instead.

Runs: [Windows](https://github.com/rivet-lab/rivet/actions/runs/51795566137), [macOS](https://github.com/rivet-lab/rivet/actions/runs/51797092863). In the first of them macOS `native-tls` refused every connection, because the test certificate was valid for too long; the second uses a 90-day one.

### 3. Not tested

- A certificate from a public CA with `rustls`, against a live server.
- 32-bit targets, and Linux outside Docker.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

https://claude.ai/code/session_01CETQZ6pNNm49aoGRZt2u3K
