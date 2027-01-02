# Security Policy

This policy covers the MCAP libraries and the MCAP CLI published from this repository.

## Reporting a vulnerability

Please do not report security vulnerabilities in public issues, discussions, or pull requests.

Report them privately through GitHub: open the [Security tab](https://github.com/foxglove/mcap/security) of this repository and click **Report a vulnerability**. See GitHub's [documentation on privately reporting a security vulnerability](https://docs.github.com/en/code-security/security-advisories/guidance-on-reporting-and-writing-information-about-vulnerabilities/privately-reporting-a-security-vulnerability) for details.

A useful report includes:

- The affected package and version, for example the `mcap` Python package 1.6.0 or the C++ library 2.2.0.
- What an attacker can do, and what they need in order to do it.
- A minimal MCAP file or program that reproduces the problem.
- The platform and toolchain you reproduced it on.

If one problem affects several language implementations, a single report listing all of them is preferred.

## What to expect

- We will acknowledge your report within 5 business days.
- We will tell you whether we consider it a vulnerability, and keep you informed of progress on a fix.
- We aim to release a fix and publish an advisory within 90 days of the report. If we need longer, we will explain why and agree on a date with you.
- We ask that you keep the details private until the advisory is published.

Fixes are announced as [GitHub Security Advisories](https://github.com/foxglove/mcap/security/advisories) on this repository, with a CVE where appropriate. We credit reporters in the advisory unless you ask us not to.

## Supported versions

Each library and the CLI are versioned and released independently. Security fixes are made to the latest release of each package and published as a new release. We do not backport fixes to older release lines.

## Scope

MCAP files are frequently read from sources the reader does not control. A reader is expected to handle any file, however malformed, without corrupting memory or executing any of the file's contents as code.

We treat these as vulnerabilities:

- Memory unsafety when reading a file, such as out-of-bounds reads or writes and use after free.
- Arbitrary code execution: a reader executing any part of a file's contents as code or commands. Schemas and other file contents are data. A reader may use them to decide how to decode messages, but nothing in a file should be able to run as code.
- The CLI reading or writing files other than the ones it was asked to operate on.

We treat these as ordinary bugs. Please report them in a [public issue](https://github.com/foxglove/mcap/issues):

- A malformed file causing an error, exception, or panic that does not corrupt memory.
- A file causing excessive memory or CPU use, such as a reader allocating a buffer from a length declared in the file without checking it against the data available.
- A reader accepting a file that does not conform to the specification, or rejecting one that does.
- A writer producing a non-conforming file.

These are outside this policy:

- Vulnerabilities in third-party dependencies that are not reachable through MCAP. Please report those to the dependency's maintainers.
- Example programs, benchmarks, tests, and the source of the mcap.dev website.
- Behavior that requires the attacker to already control the program calling the library, such as passing invalid arguments to the API.

If you are not sure which category a problem falls into, report it privately and we will sort it out.
