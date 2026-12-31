# Contributing to Psycopg

Contributions are welcome. To build the code and run the tests, see the
[Hacking](README.rst#hacking) section of the README.

## Submitting a pull request

- If the change is not trivial and might need a discussion, open an
  issue first to agree on the approach.
- A pull request fixes one thing and comes with tests.
- The project includes some [pre-commit](https://pre-commit.com/) hooks
  to check that the code follows the project coding conventions. Please
  install them by running:

      pre-commit install

- Please follow the [conventional
  commits](https://www.conventionalcommits.org/en/v1.0.0/) specification
  for your commit messages.
- A change visible to users should have an entry in `docs/news.rst`
  (or `docs/news_pool.rst` for the pool), under the next unreleased
  version.
- If your change may affect the performance, for instance in the code
  waiting for the network, the COPY, or the adaptation of the data,
  please measure it, comparing it with the master branch:

      python tests/scripts/bench_compare.py --tree base=master --tree head=. \
          --check warn

  and report the results in your pull request. Run the script with
  `--help` for the details, for instance how to measure the C
  implementation. The `tests/scripts/bench.yml` workflow runs the same
  comparison on Linux, macOS and Windows.

## Policy on automated and low-effort submissions

You are welcome to use any tool you like, AI included, to investigate
problems and to write code. This policy is not about tools. It is about
submissions sent without human judgement behind them.

This project is maintained by people, and every report and pull request
is read by a person. The time spent triaging machine-generated
submissions is taken away from the users and contributors who engage
with us directly, and who deserve that attention.

The rule of thumb: if you put less effort into a submission than it
takes us to review it, do not submit it.

### What we expect

- You have verified the problem yourself: you reproduced it on a
  supported version and can provide a minimal reproducer.
- You understand what you are submitting and can explain it, and
  answer follow-up questions, in your own words.
- Reports and pull request descriptions are written by you and are
  short and to the point. Do not paste generated text: it is verbose,
  it hides the relevant facts, and it is slower to read than to write.
- A pull request fixes one thing, follows the project conventions and
  comes with tests, like any other contribution.

### What we will close

- Issues and pull requests created by autonomous agents, or by people
  relaying tool output without checking it.
- Speculative reports of bugs found by scanning the code, with no
  evidence that the problem occurs in practice.
- Long generated reports, whether or not there is a real issue
  somewhere inside them.

These submissions may be closed without review or explanation.
Accounts that keep sending them will be blocked.

### No credit for unverified submissions

If a submission closed under this policy turns out to point at a real
problem, the maintainers may fix it independently. No credit,
attribution or co-authorship will be given. By submitting generated
content you accept that it may be used, in whole or in part, without
credit.

The maintainers' judgement on whether a submission falls under this
policy is final.
