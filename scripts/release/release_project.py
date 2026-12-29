"""Version metadata of this Maven project, matching what maven-release-plugin writes."""

import re

REPOSITORY = "scylladb/java-driver"
BRANCH = "scylla-4.x"
VERSION = r"(?:0|[1-9][0-9]*)(?:[.](?:0|[1-9][0-9]*)){3}"
TAG_PREFIX = ""


class VersionError(ValueError):
    pass


def numbers(version):
    return tuple(int(part) for part in re.findall(r"[0-9]+", version))


def tags(version):
    return [TAG_PREFIX + version]


def release_version(source):
    """Return the version released at source, or None during development."""
    version = current_version(source)
    return None if version.endswith("-SNAPSHOT") else version


def mask(text):
    # Same-length blanks keep offsets valid while hiding commented-out markup.
    return re.sub(r"<!--.*?-->", lambda match: " " * len(match[0]), text, flags=re.S)


def current_version(source):
    text = mask(source.read("pom.xml").decode())
    head = re.split(r"<(?:properties|modules|build|dependencies|profiles)>", text, maxsplit=1)[0]
    head = re.sub(r"<parent>.*?</parent>", "", head, flags=re.S)
    found = re.findall(r"<version>([^<]+)</version>", head)
    if len(found) != 1:
        raise VersionError("Expected exactly one project version in pom.xml.")
    return found[0]


def replace(source, old, new, old_tag, new_tag):
    edits = {}
    for path in source.paths():
        if path != "pom.xml" and not path.endswith("/pom.xml"):
            continue
        text = source.read(path).decode()
        if re.search(r"<project(?=\s)[^>]*[\r\n]", mask(text)):
            # maven-release-plugin joins this tag, which would change the released source.
            raise VersionError(f"Put the <project> tag of {path} on one line.")
        changes = [(match.span(1), new) for match in
                   re.finditer(r"<version>(" + re.escape(old) + r")</version>", mask(text))]
        if path == "pom.xml":
            scm = [match.span(1) for match in
                   re.finditer(r"<scm>(?:(?!</scm>).)*?<tag>(" + re.escape(old_tag) + r")</tag>",
                               mask(text), re.S)]
            if len(scm) != 1:
                raise VersionError(f"Expected one <scm> tag {old_tag} in pom.xml.")
            changes.append((scm[0], new_tag))
        for (start, end), value in sorted(changes, reverse=True):
            text = text[:start] + value + text[end:]
        if changes:
            edits[path] = text.encode()
    return edits


def release_edits(source, version):
    current = current_version(source)
    if not current.endswith("-SNAPSHOT"):
        raise VersionError("Merge the next -SNAPSHOT version before preparing another release.")
    if numbers(version) < numbers(current):
        raise VersionError(f"Release version must not be below {current}.")
    return replace(source, current, version, "HEAD", TAG_PREFIX + version)


def development_edits(source, version):
    current = current_version(source)
    if not re.fullmatch(VERSION + "-SNAPSHOT", version) or numbers(version) <= numbers(current):
        raise VersionError(f"Use a -SNAPSHOT version above {current}.")
    return replace(source, current, version, TAG_PREFIX + current, "HEAD")
