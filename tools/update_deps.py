#!/usr/bin/env python
"""Update the versions of the libraries bundled in the binary packages.

Look for the latest releases of libpq, OpenSSL, Kerberos and OpenLDAP and
update the files where their versions are specified.

By default a library is only updated within its current release series: newer
ones are reported, and can be chosen using --series, e.g. '--series krb5=1.23'.

On Windows the libraries are built by vcpkg: use the latest versions, in the
same series, known by the vcpkg installed in the GitHub runner image.

Use the token in the GITHUB_TOKEN or GH_TOKEN env var, if available, to query
the GitHub API.
"""

from __future__ import annotations

import os
import re
import sys
import json
import logging
import subprocess as sp
import urllib.error
import urllib.request
from typing import Any
from pathlib import Path
from argparse import ArgumentParser, ArgumentTypeError, Namespace
from argparse import RawDescriptionHelpFormatter
from dataclasses import dataclass

PROJECT_DIR = Path(__file__).parent.parent
VERSIONS_FILE = PROJECT_DIR / "tools/ci/libpq.env"
VCPKG_MANIFEST = PROJECT_DIR / "tools/ci/vcpkg.json"

# The image of the runner used to build the Windows packages, as in the tags of
# https://github.com/actions/runner-images/releases. Update it when the image
# used by windows-latest changes.
RUNNER_IMAGE = "win25-vs2026"
RUNNER_README = "images/windows/Windows2025-VS2026-Readme.md"

GITHUB = "https://github.com"
GITHUB_API = "https://api.github.com"
GITHUB_RAW = "https://raw.githubusercontent.com"

Version = tuple[int, ...]

logger = logging.getLogger()
logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")


class ScriptError(Exception):
    """Controlled exception raised by the script."""


@dataclass
class Library:
    name: str

    # Where to find the releases: groups in the regexp are the version parts.
    repo: str
    tag_regex: str

    # Must exist for a version to be considered released: a tag may be pushed
    # before the release is available.
    release_url: str

    # A page for humans, to decide if it is a good idea to change series
    info_url: str

    # How many parts of the version make a release series
    series_len: int

    # The variable with the version in the VERSIONS_FILE
    variable: str

    # Newer series we don't want to be told about
    ignore_series: tuple[Version, ...] = ()

    def __post_init__(self) -> None:
        libraries[self.name] = self


libraries: dict[str, Library] = {}

Library(
    name="libpq",
    repo="postgres/postgres",
    tag_regex=r"REL_(\d+)_(\d+)",
    release_url="https://ftp.postgresql.org/pub/source/v{version}/",
    info_url="https://www.postgresql.org/support/versioning/",
    series_len=1,
    variable="LIBPQ_VERSION",
)

Library(
    name="openssl",
    repo="openssl/openssl",
    tag_regex=r"openssl-(\d+)\.(\d+)\.(\d+)",
    release_url=GITHUB + "/openssl/openssl/releases/tag/openssl-{version}",
    info_url="https://openssl-library.org/policies/releasestrat/",
    series_len=2,
    variable="OPENSSL_VERSION",
    ignore_series=((3, 6), (4, 0), (4, 1)),  # stay on 3.5 LTS
)

Library(
    name="krb5",
    repo="krb5/krb5",
    # The first release of a series has only two parts, e.g. 1.22.
    tag_regex=r"krb5-(\d+)\.(\d+)(?:\.(\d+))?-final",
    release_url="https://kerberos.org/dist/krb5/{series}/krb5-{version}.tar.gz",
    info_url="https://kerberos.org/dist/",
    series_len=2,
    variable="KRB5_VERSION",
)

Library(
    name="openldap",
    repo="openldap/openldap",
    tag_regex=r"OPENLDAP_REL_ENG_(\d+)_(\d+)_(\d+)",
    release_url="https://www.openldap.org/software/download/OpenLDAP"
    "/openldap-release/openldap-{version}.tgz",
    info_url="https://openldap.org/software/download/",
    series_len=2,
    variable="OPENLDAP_VERSION",
    ignore_series=((2, 7),),  # stay on 2.6 LTS
)


class Updater:
    """Collect the changes to make to the files, to write them all at the end."""

    def __init__(self, series: dict[str, Version]) -> None:
        self.series = series
        self.changes: list[str] = []
        self._content: dict[Path, str] = {}

    def update(self) -> None:
        versions: dict[str, Version] = {}
        for lib in libraries.values():
            current = parse_version(self.get_value(lib.variable))
            latest = self.find_latest(lib, current)
            versions[lib.name] = latest
            if latest != current:
                self.set_value(lib.variable, format_version(latest))
                self.add_change(lib.name, current, latest)
            else:
                logger.info("%s %s is up to date", lib.name, format_version(current))

        self.update_vcpkg(versions)

    def write(self) -> None:
        for path, content in self._content.items():
            if content != path.read_text():
                logger.info("updating %s", path.relative_to(PROJECT_DIR))
                path.write_text(content)

    def find_latest(self, lib: Library, current: Version) -> Version:
        """Return the latest version of a library in the series wanted."""
        versions = list_versions(lib)
        series = self.series.get(lib.name, current[: lib.series_len])
        if len(series) != lib.series_len:
            raise ScriptError(
                f"bad {lib.name} series: {format_version(series)};"
                f" expected something like {format_version(current[:lib.series_len])}"
            )

        newest = max({v[: lib.series_len] for v in versions} - {*lib.ignore_series})
        if newest > series:
            logger.warning(
                "%s: there is a newer series: %s (see %s)",
                lib.name,
                format_version(newest),
                lib.info_url,
            )

        for version in versions:
            if version[: lib.series_len] != series:
                continue
            if version == current or is_released(lib, version):
                break
            logger.warning(
                "%s %s is tagged but not released", lib.name, format_version(version)
            )
        else:
            raise ScriptError(
                f"no {lib.name} release found in the series {format_version(series)}"
            )

        # Don't go back, unless we were asked for an older series.
        return version if lib.name in self.series else max(version, current)

    def update_vcpkg(self, versions: dict[str, Version]) -> None:
        """Update the versions used on Windows."""
        manifest = json.loads(self.read(VCPKG_MANIFEST))
        changed = False
        commit = find_vcpkg_commit()
        for item in manifest["overrides"]:
            name = item["name"]
            lib = libraries[name]
            wanted = versions[name]
            series = wanted[: lib.series_len]
            current = (parse_version(item["version"]), item.get("port-version", 0))
            found = [
                (version, port)
                for version, port in list_vcpkg_versions(name, commit)
                if version[: lib.series_len] == series
            ]
            if not found:
                logger.warning(
                    "%s: no version %s in vcpkg: not updated on Windows",
                    name,
                    format_version(series),
                )
                continue

            latest = max(found)
            if latest[0] < wanted:
                logger.warning(
                    "%s: the last version in vcpkg is %s: Windows will be behind",
                    name,
                    format_version(latest[0]),
                )
            if latest < current and name not in self.series:
                raise ScriptError(
                    f"the {name} version pinned in {VCPKG_MANIFEST.name} is newer than"
                    f" the one in the vcpkg in the runner image (commit {commit})"
                )
            if latest != current:
                item["version"] = format_version(latest[0])
                item.pop("port-version", None)
                if latest[1]:
                    item["port-version"] = latest[1]
                self.add_change(f"{name} (Windows)", *current, *latest)
                changed = True

        # Changing the file causes a new build: don't do it only for the baseline.
        if not changed:
            return

        if manifest["builtin-baseline"] != commit:
            self.changes.append(
                f"vcpkg baseline: {manifest['builtin-baseline'][:10]} -> {commit[:10]}"
            )
            manifest["builtin-baseline"] = commit
        self._content[VCPKG_MANIFEST] = json.dumps(manifest, indent=2) + "\n"

    def add_change(self, name: str, *args: Any) -> None:
        if len(args) == 2:
            old, new = map(format_version, args)
        else:
            old, new = (
                format_version(v) + (f"#{port}" if port else "")
                for v, port in (args[:2], args[2:])
            )
        self.changes.append(f"{name}: {old} -> {new}")

    def read(self, path: Path) -> str:
        if path not in self._content:
            self._content[path] = path.read_text()
        return self._content[path]

    def get_value(self, variable: str) -> str:
        """Return the value of a variable in the versions file."""
        values = re.findall(rf"(?m)^{variable}=(.*)$", self.read(VERSIONS_FILE))
        if len(values) != 1:
            raise ScriptError(
                f"expected one {variable} in {VERSIONS_FILE.name}, got {len(values)}"
            )
        return str(values[0])

    def set_value(self, variable: str, value: str) -> None:
        self._content[VERSIONS_FILE] = re.sub(
            rf"(?m)^{variable}=.*$", f"{variable}={value}", self.read(VERSIONS_FILE)
        )


def parse_version(s: str) -> Version:
    if not re.fullmatch(r"\d+(\.\d+)*", s):
        raise ScriptError(f"bad version: {s!r}")
    return tuple(map(int, s.split(".")))


def format_version(version: Version) -> str:
    return ".".join(map(str, version))


def list_versions(lib: Library) -> list[Version]:
    """Return the versions of a library tagged in its repository, last first."""
    cmdline = ["git", "ls-remote", "--tags", "--refs", f"{GITHUB}/{lib.repo}"]
    out = sp.check_output(cmdline, text=True)
    rex = re.compile(r"\S+\s+refs/tags/" + lib.tag_regex)
    versions = {
        tuple(int(part) for part in m.groups() if part)
        for line in out.splitlines()
        if (m := rex.fullmatch(line))
    }
    if not versions:
        raise ScriptError(f"no version found in the {lib.repo} tags")
    return sorted(versions, reverse=True)


def is_released(lib: Library, version: Version) -> bool:
    url = lib.release_url.format(
        version=format_version(version),
        series=format_version(version[: lib.series_len]),
    )
    try:
        http_get(url, method="HEAD")
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return False
        raise
    return True


def find_vcpkg_commit() -> str:
    """Return the vcpkg commit in the last runner image released.

    A release is marked as pre-release until the image is deployed everywhere.
    """
    releases = http_get_json(
        f"{GITHUB_API}/repos/actions/runner-images/releases?per_page=100"
    )
    for release in releases:
        tag = release["tag_name"]
        if tag.startswith(f"{RUNNER_IMAGE}/") and not release["prerelease"]:
            break
    else:
        raise ScriptError(f"no release of the runner image {RUNNER_IMAGE} found")

    readme = http_get(f"{GITHUB_RAW}/actions/runner-images/{tag}/{RUNNER_README}")
    if not (m := re.search(r"Vcpkg \(build from commit (\w+)\)", readme.decode())):
        raise ScriptError(f"vcpkg commit not found in the readme of the image {tag}")

    # The commit in the readme is abbreviated.
    commit = http_get_json(f"{GITHUB_API}/repos/microsoft/vcpkg/commits/{m.group(1)}")
    logger.info("vcpkg in the runner image %s: %s", tag, commit["sha"][:10])
    return str(commit["sha"])


def list_vcpkg_versions(name: str, commit: str) -> list[tuple[Version, int]]:
    """Return the (version, port version) of a library known by vcpkg."""
    url = f"{GITHUB_RAW}/microsoft/vcpkg/{commit}/versions/{name[0]}-/{name}.json"
    rv = []
    for item in http_get_json(url)["versions"]:
        # Older ports use other keys, and versions such as '1.1.1n'
        version = item.get("version", "")
        if re.fullmatch(r"\d+(\.\d+)*", version):
            rv.append((parse_version(version), item["port-version"]))
    return rv


def http_get(url: str, method: str = "GET") -> bytes:
    req = urllib.request.Request(url, method=method)
    req.add_header("User-Agent", "update-deps")
    token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    if token and url.startswith(f"{GITHUB_API}/"):
        # Unredirected: don't send the token to other hosts.
        req.add_unredirected_header("Authorization", f"Bearer {token}")
    logger.debug("%s %s", method, url)
    with urllib.request.urlopen(req, timeout=30) as resp:
        data: bytes = resp.read()
    return data


def http_get_json(url: str) -> Any:
    return json.loads(http_get(url))


def main() -> int:
    opt = parse_cmdline()
    logger.setLevel(opt.loglevel)
    updater = Updater(dict(opt.series))
    updater.update()
    if not opt.dry_run:
        updater.write()

    for change in updater.changes:
        print(change)
    if not updater.changes:
        print("nothing to update")
    return 0


def parse_series(s: str) -> tuple[str, Version]:
    name, _, series = s.partition("=")
    if name not in libraries:
        raise ArgumentTypeError(f"unknown library: {name}")
    if not re.fullmatch(r"\d+(\.\d+)*", series):
        raise ArgumentTypeError(f"bad series: {series}")
    return name, parse_version(series)


def parse_cmdline() -> Namespace:
    parser = ArgumentParser(
        description=__doc__, formatter_class=RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "-n",
        "--dry-run",
        action="store_true",
        help="only show what would change",
    )
    parser.add_argument(
        "--series",
        metavar="LIB=SERIES",
        action="append",
        default=[],
        type=parse_series,
        help="use the latest version of a specific release series of a library"
        f" (among {', '.join(libraries)}). Can be used more than once",
    )

    g = parser.add_mutually_exclusive_group()
    g.add_argument(
        "-q",
        "--quiet",
        help="Talk less",
        dest="loglevel",
        action="store_const",
        const=logging.WARN,
        default=logging.INFO,
    )
    g.add_argument(
        "-v",
        "--verbose",
        help="Talk more",
        dest="loglevel",
        action="store_const",
        const=logging.DEBUG,
        default=logging.INFO,
    )
    return parser.parse_args()


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ScriptError, urllib.error.URLError, sp.CalledProcessError) as e:
        logger.error("%s", e)
        sys.exit(1)
