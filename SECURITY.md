# Goyla security policy

**[Report a vulnerability privately on GitHub](https://github.com/akdilsiz/goyla/security/advisories/new)**

You can also open the **Security and quality** tab in the Goyla repository
and select **Report a vulnerability**.

Please do not disclose a suspected vulnerability in a public issue, pull
request, discussion or CI log. If you are unsure whether a bug has security
implications, use the private reporting channel.

## What to report

Examples include a request reaching an unintended host, credentials being
forwarded to the wrong peer, TLS verification or pinning being bypassed,
sensitive data appearing in logs, or a response limit failing to stop an
unbounded read.

For ordinary bugs and feature requests, see [Contributing](CONTRIBUTING.md).

## What to include

- **Affected version:** the module path and version or commit, Go version
  and operating system. Include the versions you actually tested.
- **Conditions:** the request method and the relevant client options, such as
  proxy routing, certificate verification, response format or streaming mode.
- **Reproduction:** minimal steps or a small Go test using a local server and
  synthetic data. Explain the expected and observed behavior.
- **Impact:** who could be affected, what an attacker would need to control
  and what could be exposed or changed. Include a workaround if known.

Never include real credentials, private keys, session cookies, customer data or
unredacted logs. Use only systems you own or have explicit permission to test.
Do not access another person's data to demonstrate impact.

## Versions and disclosure

Reports for `github.com/akdilsiz/go-http-client` (through v0.4.1) should use
this same private channel. Starting with v0.5.0, the module path is
`github.com/akdilsiz/goyla`. If possible, indicate whether the issue also
occurs on the [latest release](https://github.com/akdilsiz/goyla/releases/latest).
You do not need to delay a report to test another version.

Keep follow-up details in the private report and coordinate public disclosure
with the maintainers. If the form is unavailable, follow
[GitHub's private reporting guide](https://docs.github.com/en/code-security/how-tos/report-and-fix-vulnerabilities/report-privately).
If you still cannot reach the maintainers, ask only for a private contact
method in a public issue, without describing the vulnerability.
